//go:build test && dynamic

package sqscheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/views/sqscheduler/schedulertest"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSQSchedulerCompatibility(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	schema := schedulertest.VectorSchema()
	makeReq := func() *stageRequest {
		r := newStageRequest(t.Context(), "search", 1)
		req := &querypb.SearchRequest{Req: schedulertest.FloatANN(t, 1), DmlChannels: []string{"v1"}}
		r.search = &scheduledSearch{req: req, mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 10}}
		r.search.prepare(schema)
		return r
	}
	owner, other := makeReq(), makeReq()
	batch := func() bool { return canBatch([]*stageTask{owner.entries[0]}, other, 1, 1) }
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
	for _, mutate := range []func(*querypb.SearchRequest){
		func(r *querypb.SearchRequest) { r.DmlChannels = nil },
		func(r *querypb.SearchRequest) { r.FilterOnly = true },
		func(r *querypb.SearchRequest) { r.Req.SerializedExprPlan = []byte{255} },
		func(r *querypb.SearchRequest) { r.Req.Nq = 2 },
		func(r *querypb.SearchRequest) { r.Req.PlaceholderGroup = []byte{255} },
		func(r *querypb.SearchRequest) { r.Req.IsIterator = true },
	} {
		req := proto.CloneOf(owner.search.req)
		mutate(req)
		search := &scheduledSearch{req: req}
		search.prepare(schema)
		require.Nil(t, search.compat)
	}
	t.Run("request identity belongs to the member", func(t *testing.T) {
		req := proto.CloneOf(owner.search.req)
		req.Req.Base = &commonpb.MsgBase{MsgID: 42, Timestamp: 123}
		req.SegmentIDs = []int64{1, 2}
		req.Req.ProtoReflect().SetUnknown([]byte{0xf8, 0x07, 1})
		original := proto.CloneOf(req)
		search := &scheduledSearch{req: req}
		search.prepare(schema)
		require.NotNil(t, search.compat)
		require.True(t, proto.Equal(original, req))
		var metadata querypb.SearchRequest
		require.NoError(t, proto.Unmarshal(search.compat.options, &metadata))
		require.Empty(t, metadata.SegmentIDs)
		require.Nil(t, metadata.Req.PlaceholderGroup)
		require.Equal(t, req.Req.ProtoReflect().GetUnknown(), metadata.Req.ProtoReflect().GetUnknown())
		require.Same(t, &req.Req.SerializedExprPlan[0], &search.compat.plan[0])
		require.Zero(t, metadata.Req.Base.MsgID)
		require.Zero(t, metadata.Req.Base.Timestamp)
		require.EqualValues(t, 42, req.Req.Base.MsgID)
		require.EqualValues(t, 123, req.Req.Base.Timestamp)
	})
	t.Run("vector layout must match the pinned schema", func(t *testing.T) {
		for _, dim := range []string{"0", "3"} {
			otherSchema := proto.CloneOf(schema)
			otherSchema.Fields[1].TypeParams[0].Value = dim
			search := &scheduledSearch{req: owner.search.req}
			search.prepare(otherSchema)
			require.Nil(t, search.compat, "schema dimension %s", dim)
		}
	})
}
