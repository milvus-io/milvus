//go:build test && dynamic

package qnview

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestQNHandler_RetainedQueryKeepsSchemaAndMVCC(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version int32
	}{{"schema zero", 0}, {"versioned schema", 3}} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newMockSegmentManager()
			segment := readableSealedHandle(1000, 10)
			mgr.queryHandles = []SealedSegmentHandle{segment}
			h := NewQNQueryViewHandler(mgr)
			meta := buildHandlerTestMeta(1)
			meta.SchemaVersion = tc.version
			view := qviews.NewQueryViewAtQueryNode(meta, buildHandlerTestQNView(1))
			key := view.QueryViewKey()
			rc := &reportCollector{}
			h.ApplyViews([]handler.ApplyView{{View: view, OnReport: rc.onReport}})
			preparation, ok := mgr.getAcquired(key)
			require.True(t, ok)
			preparation.OnReady(map[int64][]int64{10: {1000, 1001}, 20: {2000}})
			mvcc := &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 10}

			scope := viewquery.ReadScope{ShardID: view.ShardID(), Version: key.QueryViewVersion, MVCC: mvcc, SchemaVersion: &tc.version}
			opened, err := h.OpenScope(t.Context(), scope)
			require.NoError(t, err)
			reads, err := opened.Pin(t.Context(), nil)
			opened.Release()
			require.NoError(t, err)
			require.Equal(t, key, mgr.queryKey)
			require.EqualValues(t, 10, mgr.waitTimetick)
			reads.Release()
			require.Equal(t, 1, segment.releaseCount)
			mgr.waitCalled = false
			wrong := tc.version + 1
			scope.SchemaVersion = &wrong
			_, err = h.OpenScope(t.Context(), scope)
			require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
			require.False(t, mgr.waitCalled, "schema mismatch must fail before acquiring resources")
		})
	}
}

type mockSealedSegmentHandle struct {
	segment      TransformSegment
	id           int64
	partitionID  int64
	releaseCount int
}

func (h *mockSealedSegmentHandle) ID() int64 {
	return h.id
}

func (h *mockSealedSegmentHandle) PartitionID() int64 {
	return h.partitionID
}

func (h *mockSealedSegmentHandle) Segment() TransformSegment {
	return h.segment
}

func readableSealedHandle(id, partitionID int64) *mockSealedSegmentHandle {
	return &mockSealedSegmentHandle{id: id, partitionID: partitionID, segment: &fakeReadableTransformSegment{querySegment: pinnedTestSegment{id: id}}}
}

type pinnedTestSegment struct {
	segments.Segment
	id int64
}

func (s pinnedTestSegment) ID() int64 { return s.id }

func (h *mockSealedSegmentHandle) Release() {
	h.releaseCount++
}

type fakeLocalOptimizer struct {
	selection    *viewpb.SegmentSelection
	searchCalled bool
	queryCalled  bool
}

func (o *fakeLocalOptimizer) OptimizeSearch(context.Context, *internalpb.SearchRequest, optimizer.LocalSegmentScope) (optimizer.LocalOptimization, error) {
	o.searchCalled = true
	return optimizer.LocalOptimization{SegmentSelection: o.selection}, nil
}

func (o *fakeLocalOptimizer) OptimizeRetrieve(context.Context, *internalpb.RetrieveRequest, optimizer.LocalSegmentScope) (optimizer.LocalOptimization, error) {
	o.queryCalled = true
	return optimizer.LocalOptimization{SegmentSelection: o.selection}, nil
}

func TestLocalScopePrunedSegmentIDs(t *testing.T) {
	partitions := []*viewpb.QueryViewOfPartition{{SegmentIds: []int64{10, 20}}, {SegmentIds: []int64{30}}}
	for _, tc := range []struct {
		name      string
		selection *viewpb.SegmentSelection
		pruned    []int64
	}{
		{"no local pruning", nil, nil},
		{"PK exclusion", &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Exclude, SegmentIds: []int64{20}}, []int64{20}},
		{"include only one", &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Include, SegmentIds: []int64{10}}, []int64{20, 30}},
		{"none", &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_None}, []int64{10, 20, 30}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scope := optimizer.LocalSegmentScope{Partitions: partitions}
			require.Equal(t, tc.pruned, scope.PrunedSegmentIDs(tc.selection))
		})
	}
}
