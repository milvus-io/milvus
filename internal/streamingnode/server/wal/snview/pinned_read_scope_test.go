//go:build test && dynamic

package snview

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type mockGrowingSegmentHandle struct {
	id           int64
	partitionID  int64
	releaseCount int
}

func (h *mockGrowingSegmentHandle) ID() int64 {
	return h.id
}

func (h *mockGrowingSegmentHandle) PartitionID() int64 {
	return h.partitionID
}

func (h *mockGrowingSegmentHandle) Collection() *segcore.CCollection {
	return &segcore.CCollection{}
}

func (h *mockGrowingSegmentHandle) Segment() segcore.CSegment {
	return nil
}

func (h *mockGrowingSegmentHandle) Release() {
	h.releaseCount++
}

type mockQueryRuntime struct {
	dataVersion          qviews.DataVersion
	growingTimetick      uint64
	transformingTimetick uint64
	partitionIDs         []int64
	handles              []GrowingSegmentHandle
	waitErr              error
	handleErr            error
}

func (r *mockQueryRuntime) WaitMVCCVisible(_ context.Context, growingTimetick uint64, transformingTimetick uint64) error {
	r.growingTimetick = growingTimetick
	r.transformingTimetick = transformingTimetick
	return r.waitErr
}

func (r *mockQueryRuntime) AcquireGrowingSegmentHandles(_ context.Context, dataVersion qviews.DataVersion, partitionIDs []int64) ([]GrowingSegmentHandle, error) {
	r.dataVersion = dataVersion
	r.partitionIDs = append([]int64(nil), partitionIDs...)
	return r.handles, r.handleErr
}

func (*mockQueryRuntime) ResolvePartitions(uint64, []int64) ([]int64, error) {
	panic("mock with Mockey")
}

func mockResolvePartitions(t *testing.T) {
	t.Helper()
	patch := mockey.Mock((*mockQueryRuntime).ResolvePartitions).To(func(_ *mockQueryRuntime, _ uint64, partitions []int64) ([]int64, error) {
		return partitions, nil
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
}

func TestScopeResolvesPartitionsBeforePin(t *testing.T) {
	for _, reject := range []bool{false, true} {
		mockey.PatchConvey("resolve the leased scope before handle acquisition", t, func() {
			mgr := newMockResourceManager()
			runtime := &mockQueryRuntime{}
			mgr.runtime = runtime
			h := recoverSNQueryViewHandler(context.Background(), testPChannel, newMockCatalog(), mgr, nil)

			meta := buildHandlerTestMeta(1)
			meta.LoadInfoVersion = 42
			view := qviews.NewQueryViewAtStreamingNode(meta, &viewpb.QueryViewOfStreamingNode{})
			h.ApplyViews([]handler.ApplyView{{View: view}})
			resource, ok := mgr.getAcquired(view.QueryViewKey())
			require.True(t, ok)
			resource.OnReady()
			meta.State = viewpb.QueryViewState_QueryViewStateUp
			up := qviews.NewQueryViewAtStreamingNode(meta, &viewpb.QueryViewOfStreamingNode{})
			h.ApplyViews([]handler.ApplyView{{View: up}})
			resolved, acquired := false, false
			resolveErr := merr.WrapErrPartitionNotLoaded(int64(20))
			mockey.Mock((*mockQueryRuntime).ResolvePartitions).To(func(_ *mockQueryRuntime, version uint64, requested []int64) ([]int64, error) {
				require.Equal(t, up.IntoProto().GetMeta().GetLoadInfoVersion(), version)
				require.Equal(t, uint64(11), runtime.growingTimetick)
				require.Empty(t, requested)
				resolved = true
				if reject {
					return nil, resolveErr
				}
				return []int64{10}, nil
			}).Build()
			mockey.Mock((*mockQueryRuntime).AcquireGrowingSegmentHandles).To(func(_ *mockQueryRuntime, _ context.Context, _ qviews.DataVersion, partitions []int64) ([]GrowingSegmentHandle, error) {
				require.True(t, resolved)
				require.Equal(t, []int64{10}, partitions)
				acquired = true
				return nil, nil
			}).Build()
			mvcc := &viewpb.QueryPlanMVCC{GrowingTimetick: 11, TransformingTimetick: 10}
			opened, err := h.OpenScope(t.Context(), viewquery.ReadScope{ShardID: view.ShardID(), Version: view.QueryViewKey().QueryViewVersion, MVCC: mvcc})
			if err == nil {
				defer opened.Release()
				reads, pinErr := opened.Pin(t.Context(), nil)
				err = pinErr
				if reads != nil {
					reads.Release()
				}
			}
			require.True(t, resolved)
			require.Equal(t, !reject, acquired)
			if reject {
				require.ErrorIs(t, err, resolveErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestScopeRetainsPinnedHandlesAfterDown(t *testing.T) {
	mgr := newMockResourceManager()
	handle := &mockGrowingSegmentHandle{id: 100, partitionID: 10}
	runtime := &mockQueryRuntime{handles: []GrowingSegmentHandle{handle}}
	mgr.runtime = runtime
	mockResolvePartitions(t)
	h := recoverSNQueryViewHandler(t.Context(), testPChannel, newMockCatalog(), mgr, nil)
	h.leaseDuration = 0
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{{View: view}})
	resource, ok := mgr.getAcquired(view.QueryViewKey())
	require.True(t, ok)
	resource.OnReady()
	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp)}})
	scope := viewquery.ReadScope{
		ShardID: view.ShardID(), Version: view.QueryViewKey().QueryViewVersion,
		MVCC: &viewpb.QueryPlanMVCC{GrowingTimetick: 11, TransformingTimetick: 10}, PartitionIDs: []int64{10},
	}
	opened, err := h.OpenScope(t.Context(), scope)
	require.NoError(t, err)
	reads, err := opened.Pin(t.Context(), nil)
	opened.Release()
	require.NoError(t, err)
	require.Len(t, reads.Segments, 1)
	require.Equal(t, scope.Version.DataVersion, runtime.dataVersion)
	require.Equal(t, scope.PartitionIDs, runtime.partitionIDs)
	require.Equal(t, scope.MVCC.GrowingTimetick, runtime.growingTimetick)
	require.Equal(t, scope.MVCC.TransformingTimetick, runtime.transformingTimetick)

	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown)}})
	_, err = h.OpenScope(t.Context(), scope)
	require.Error(t, err)
	require.Zero(t, handle.releaseCount)
	reads.Release()
	require.Equal(t, 1, handle.releaseCount)
}

func TestSkipGrowingScopeNeedsNoView(t *testing.T) {
	opened, err := (&SNQueryViewHandler{}).OpenScope(t.Context(), viewquery.ReadScope{SkipGrowing: true})
	require.NoError(t, err)
	defer opened.Release()
	reads, err := opened.Pin(t.Context(), nil)
	require.NoError(t, err)
	defer reads.Release()
	require.Empty(t, reads.Segments)
}
