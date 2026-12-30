//go:build test && dynamic

package sqscheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSQSchedulerCompatibility(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	owner, other := indexedSearch(t, 1), indexedSearch(t, 1)
	batch := func() bool { return canBatch([]*stageTask{owner.entries[0]}, other, 1, 1, 1) }
	require.True(t, batch())
	deadlineCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	other.ctx = deadlineCtx
	require.False(t, batch())
	temporaryConfig(t, &cfg.MaxDeadlineMergeGap, "-1ms")
	require.True(t, batch())
	temporaryConfig(t, &cfg.MaxGroupNQ, "1")
	require.False(t, batch())
	temporaryConfig(t, &cfg.MaxGroupNQ, "10")
	temporaryConfig(t, &cfg.NQMergeRatio, "1")
	require.False(t, batch())
	temporaryConfig(t, &cfg.NQMergeRatio, "0")
	require.True(t, batch())
	temporaryConfig(t, &cfg.TopKMergeRatio, "2")
	other.search.req.Req.Topk = 3
	require.False(t, batch())
	temporaryConfig(t, &cfg.TopKMergeRatio, "10")
	require.True(t, batch())
}

func TestSQSearchMergeEligibility(t *testing.T) {
	r := indexedSearch(t, 1)
	check := func(want bool, req *querypb.SearchRequest, reads *PinnedSegments) {
		t.Helper()
		s := &scheduledSearch{req: req, reads: reads}
		s.prepare()
		require.Equal(t, want, s.compat != nil)
	}
	check(false, r.search.req, &PinnedSegments{Segments: []PinnedSegment{{}}})
	req := proto.CloneOf(r.search.req)
	req.DmlChannels = nil
	check(true, req, r.search.reads)
	req.Req.Nq = paramtable.Get().QueryNodeCfg.MaxGroupNQ.GetAsInt64()
	check(false, req, r.search.reads)
	req.Req.Nq = 1
	req.Req.SerializedExprPlan = []byte{255}
	check(false, req, r.search.reads)
	plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{{}}}
	var err error
	req.Req.SerializedExprPlan, err = proto.Marshal(plan)
	require.NoError(t, err)
	check(false, req, r.search.reads)
	req.FilterOnly = true
	check(true, req, r.search.reads)

	info := &planpb.QueryInfo{GroupByFieldId: 100, GroupSize: 2, StrictGroupSize: true}
	plan = &planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{QueryInfo: info}}}
	checkPlan := func(want bool) {
		t.Helper()
		req.Req.SerializedExprPlan, err = proto.Marshal(plan)
		require.NoError(t, err)
		check(want, req, r.search.reads)
	}
	checkPlan(true) // FilterOnly counts rows without running the grouping operator.
	req.FilterOnly = false
	checkPlan(false)
	req.Req.Nq = 2
	checkPlan(true) // Already using the multi-query grouping strategy.
	req.Req.Nq = 1
	info.GroupSize = 1
	checkPlan(true)
}

func TestSQSchedulerCanBatchUsesPreParsedClusterHintsWithoutReUnmarshal(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxGroupNQ, "64")

	makeHinted := func(ver int64) *stageRequest {
		r := indexedSearch(t, 1)
		r.search.req.Req.FieldId = 101
		r.search.req.VectorClusterHints = map[int64]*clusteringpb.VectorSegmentSearchHints{
			1: {
				SnapshotVersion: ver,
				ClusterGroupId:  10,
				FieldId:         101,
				NumRows:         100,
				Nq:              uint32(r.search.req.GetReq().GetNq()),
				QueryIndices:    []uint32{0},
				ClusterCounts:   []uint32{1},
				ClusterIds:      []int32{3},
			},
		}
		r.search.clusterHints = nil
		r.search.prepare()
		// Corrupt raw PlaceholderGroup bytes after prepare() to guarantee canBatch does not re-unmarshal.
		r.search.req.Req.PlaceholderGroup = []byte{0xff}
		return r
	}

	headReq := makeHinted(5)
	c1 := makeHinted(5)
	c2Bad := makeHinted(6)
	c3 := makeHinted(5)

	members := []*stageTask{headReq.entries[0]}
	require.True(t, canBatch(members, c1, 1, 1, headReq.search.req.GetReq().GetTopk()))
	members = append(members, c1.entries[0])

	require.False(t, canBatch(members, c2Bad, 2, 1, headReq.search.req.GetReq().GetTopk()))
	require.True(t, canBatch(members, c3, 2, 1, headReq.search.req.GetReq().GetTopk()))
}
