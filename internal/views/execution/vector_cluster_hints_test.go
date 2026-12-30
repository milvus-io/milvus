// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package execution

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func buildHintedSearchRequest(t *testing.T, segID int64, topk, nq int64, hint *clusteringpb.VectorSegmentSearchHints) *querypb.SearchRequest {
	t.Helper()
	values := make([][]byte, nq)
	for i := range values {
		values[i] = []byte{0, 0, 0, 0}
	}
	ph, err := proto.Marshal(&commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{{
			Tag:    "$0",
			Type:   commonpb.PlaceholderType_FloatVector,
			Values: values,
		}},
	})
	require.NoError(t, err)
	req := &querypb.SearchRequest{
		Scope:      querypb.DataScope_Historical,
		SegmentIDs: []int64{segID},
		Req: &internalpb.SearchRequest{
			Nq:                      nq,
			Topk:                    topk,
			FieldId:                 100,
			MetricType:              "L2",
			PlaceholderGroup:        ph,
			CollectionTtlTimestamps: 1000,
			EntityTtlPhysicalTime:   5000,
			ConsistencyLevel:        commonpb.ConsistencyLevel_Strong,
		},
		VectorClusterHints: map[int64]*clusteringpb.VectorSegmentSearchHints{
			segID: hint,
		},
	}
	return req
}

func compatibleSegmentClusterHintsForTest(segmentID int64, existing []*querypb.SearchRequest, next *querypb.SearchRequest) bool {
	if len(existing) == 0 {
		if next == nil {
			return true
		}
		state := NewSegmentClusterBatchState(segmentID, next, ParseSearchClusterHintMeta(next))
		return !state.poisoned
	}
	state := NewSegmentClusterBatchState(segmentID, existing[0], ParseSearchClusterHintMeta(existing[0]))
	for _, req := range existing[1:] {
		if !state.Add(segmentID, req, ParseSearchClusterHintMeta(req)) {
			return false
		}
	}
	return state.CanAdd(segmentID, next, ParseSearchClusterHintMeta(next))
}

func TestCompatibleSegmentClusterHintsAndConcatenation(t *testing.T) {
	const segID = int64(1)
	// r1 (nq=1): CLUSTER_LIST [17], topk=10, budget=128
	r1 := buildHintedSearchRequest(t, segID, 10, 1, &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 7,
		ClusterGroupId:  19,
		FieldId:         100,
		NumRows:         80,
		Nq:              1,
		QueryIndices:    []uint32{0},
		ClusterCounts:   []uint32{1},
		ClusterIds:      []int32{17},
		Topks:           []int32{10},
		SearchBudgets:   []int32{128},
	})
	// r2 (nq=1): PRUNED_EMPTY (0 active queries)
	r2 := buildHintedSearchRequest(t, segID, 10, 1, &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 7,
		ClusterGroupId:  19,
		FieldId:         100,
		NumRows:         80,
		Nq:              1,
	})
	// r3 (nq=2): q0 UNCONSTRAINED_FALLBACK (count=0), q1 CLUSTER_LIST [99, 12] (topk=2, budget=24)
	r3 := buildHintedSearchRequest(t, segID, 10, 2, &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 7,
		ClusterGroupId:  19,
		FieldId:         100,
		NumRows:         80,
		Nq:              2,
		QueryIndices:    []uint32{0, 1},
		ClusterCounts:   []uint32{0, 2},
		ClusterIds:      []int32{99, 12},
		Topks:           []int32{0, 2},
		SearchBudgets:   []int32{0, 24},
	})

	require.True(t, compatibleSegmentClusterHintsForTest(segID, []*querypb.SearchRequest{r1}, r2))
	require.True(t, compatibleSegmentClusterHintsForTest(segID, []*querypb.SearchRequest{r1, r2}, r3))

	merged := NewSearch(context.Background(), nil, r1, 1)
	merged.AddMember(NewSearch(context.Background(), nil, r2, 1))
	merged.AddMember(NewSearch(context.Background(), nil, r3, 1))
	require.NoError(t, merged.combinePlaceHolderGroups())

	hints := merged.combinedSegmentClusterHints(segID)[segID]
	require.NotNil(t, hints)
	require.EqualValues(t, 4, hints.GetNq())
	require.Equal(t, []uint32{0, 2, 3}, hints.GetQueryIndices())
	require.Equal(t, []uint32{1, 0, 2}, hints.GetClusterCounts())
	require.Equal(t, []int32{17, 99, 12}, hints.GetClusterIds())
	require.Equal(t, []int32{10, 0, 2}, hints.GetTopks())
	require.Equal(t, []int32{128, 0, 24}, hints.GetSearchBudgets())

	// Reject SnapshotVersion mismatch
	diffVer := proto.Clone(r2).(*querypb.SearchRequest)
	diffVer.VectorClusterHints[segID].SnapshotVersion++
	require.False(t, compatibleSegmentClusterHintsForTest(segID, []*querypb.SearchRequest{r1}, diffVer))

	// Reject strict Topk mismatch when hints are present
	diffTopK := buildHintedSearchRequest(t, segID, 20, 1, &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 7,
		ClusterGroupId:  19,
		FieldId:         100,
		NumRows:         80,
		Nq:              1,
	})
	require.False(t, compatibleSegmentClusterHintsForTest(segID, []*querypb.SearchRequest{r1}, diffTopK))

	// Reject TTL / Consistency mismatch
	diffTTL := proto.Clone(r2).(*querypb.SearchRequest)
	diffTTL.Req.CollectionTtlTimestamps = 2000
	require.False(t, compatibleSegmentClusterHintsForTest(segID, []*querypb.SearchRequest{r1}, diffTTL))
}

func TestSegmentClusterBatchStatePreParsesPlaceholderOnceAndZeroAllocCanAdd(t *testing.T) {
	const segID = int64(7)
	const batchSize = 16

	reqs := make([]*querypb.SearchRequest, batchSize)
	metas := make([]*SearchClusterHintMeta, batchSize)
	for i := 0; i < batchSize; i++ {
		reqs[i] = buildHintedSearchRequest(t, segID, 10, 2, &clusteringpb.VectorSegmentSearchHints{
			SnapshotVersion: 3,
			ClusterGroupId:  11,
			FieldId:         100,
			NumRows:         500,
			Nq:              2,
			QueryIndices:    []uint32{0, 1},
			ClusterCounts:   []uint32{1, 1},
			ClusterIds:      []int32{1, 2},
		})
		metas[i] = ParseSearchClusterHintMeta(reqs[i])
		// Corrupt raw PlaceholderGroup and CSR slices AFTER pre-parsing: incremental batch checks
		// must rely exclusively on pre-parsed metadata without re-unmarshaling PlaceholderGroup
		// or re-running clusterquery.Count under SQScheduler.mu.
		reqs[i].Req.PlaceholderGroup = []byte{0xff, 0x00, 0xfe}
		reqs[i].VectorClusterHints[segID].ClusterIds = []int32{-1}
	}

	state := NewSegmentClusterBatchState(segID, reqs[0], metas[0])
	for i := 1; i < batchSize-1; i++ {
		require.True(t, state.Add(segID, reqs[i], metas[i]))
	}
	lastIdx := batchSize - 1
	require.True(t, state.CanAdd(segID, reqs[lastIdx], metas[lastIdx]))

	allocs := testing.AllocsPerRun(100, func() {
		if !state.CanAdd(segID, reqs[lastIdx], metas[lastIdx]) {
			t.Fatal("expected compatible candidate")
		}
	})
	require.Zero(t, allocs, "O(1) pre-parsed CanAdd must perform zero heap allocations")

	// Also verify unhinted-prefix -> hinted candidate transition enforces homogeneous prefix.
	u1 := buildHintedSearchRequest(t, segID, 10, 1, nil)
	u1.VectorClusterHints = nil
	u2DiffTopK := buildHintedSearchRequest(t, segID, 20, 1, nil)
	u2DiffTopK.VectorClusterHints = nil
	h3 := buildHintedSearchRequest(t, segID, 10, 1, &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 3, ClusterGroupId: 11, FieldId: 100, NumRows: 500, Nq: 1,
	})
	require.False(t, compatibleSegmentClusterHintsForTest(segID, []*querypb.SearchRequest{u1, u2DiffTopK}, h3),
		"hinted candidate must reject an unhinted batch whose members already diverged on Topk")

	u2Same := buildHintedSearchRequest(t, segID, 10, 1, nil)
	u2Same.VectorClusterHints = nil
	require.True(t, compatibleSegmentClusterHintsForTest(segID, []*querypb.SearchRequest{u1, u2Same}, h3),
		"hinted candidate must join a homogeneous unhinted batch")
}

func TestCGOAsyncNilCFutureFailsSafelyWithoutSIGSEGV(t *testing.T) {
	fut := cgo.Async(context.Background(), func() cgo.CFuturePtr {
		return nil
	})
	defer fut.Release()

	fut.BlockUntilReady()
	ptr, err := fut.BlockAndLeakyGet()
	require.Nil(t, ptr)
	require.Error(t, err)
	require.True(t, merr.IsSegcoreAllocationFailure(err))
	require.Contains(t, err.Error(), "nil CFuture returned by CGO")

	_, secondErr := fut.BlockAndLeakyGet()
	require.ErrorIs(t, secondErr, merr.ErrServiceInternal)
}

func TestParseSearchClusterHintMetaZeroCopyPlaceholderScan(t *testing.T) {
	const (
		nq  = 32
		dim = 1536
	)
	vals := make([][]byte, nq)
	for i := range vals {
		vals[i] = make([]byte, dim*4)
	}
	raw, err := proto.Marshal(&commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{{
			Tag:    "$0",
			Type:   commonpb.PlaceholderType_FloatVector,
			Values: vals,
		}},
	})
	require.NoError(t, err)

	req := &querypb.SearchRequest{
		Req: &internalpb.SearchRequest{
			Nq:               nq,
			Topk:             10,
			FieldId:          100,
			MetricType:       "L2",
			PlaceholderGroup: raw,
		},
	}

	var parsed *SearchClusterHintMeta
	allocs := testing.AllocsPerRun(50, func() {
		parsed = ParseSearchClusterHintMeta(req)
	})
	require.NotNil(t, parsed)
	require.True(t, parsed.validPlaceholder)
	require.Equal(t, "$0", parsed.placeholder.tag)
	require.Equal(t, commonpb.PlaceholderType_FloatVector, parsed.placeholder.kind)
	require.Equal(t, dim*4, parsed.placeholder.width)
	require.LessOrEqual(t, allocs, float64(2), "unhinted placeholder scan must not allocate or copy vector tensor slices")
}
