//go:build test && dynamic

package snview

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var _ viewquery.QuerySegmentTask = (*SNQuerySegmentTask)(nil)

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

func TestSNTransferOnlySearchHitHandles(t *testing.T) {
	hit := &mockGrowingSegmentHandle{id: 7}
	miss := &mockGrowingSegmentHandle{id: 9}
	tasks := NewSNSearchSegmentTasks([]SNSearchSegmentTask{{Handle: hit}, {Handle: miss}})
	owned := tasks.TakeHitHandles(map[int64]struct{}{7: {}})
	require.Len(t, owned, 1)
	tasks.Release()
	tasks.Release()
	require.Zero(t, hit.releaseCount)
	require.Equal(t, 1, miss.releaseCount)
	owned[0].Release()
	require.Equal(t, 1, hit.releaseCount)
}

func TestSNHandler_AcquireSearchSegmentTasksWaitsRuntimeAndReleasesViewRef(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	handle := &mockGrowingSegmentHandle{id: 1000, partitionID: 10}
	runtime := &mockQueryRuntime{handles: []GrowingSegmentHandle{handle}}
	mockResolvePartitions(t)
	mgr.runtime = runtime
	optimizer := &fakeSNLocalOptimizer{}
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)
	h.localOptimizer = optimizer

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{{View: view, OnReport: rc.onReport}})
	acquired, ok := mgr.getAcquired(view.QueryViewKey())
	require.True(t, ok)
	acquired.OnReady()
	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp), OnReport: rc.onReport}})

	tasks, err := h.AcquireSearchSegmentTasks(
		context.Background(),
		view.ShardID(),
		view.QueryViewKey().QueryViewVersion,
		&viewpb.QueryPlanMVCC{GrowingTimetick: 11, TransformingTimetick: 10},
		&internalpb.SearchRequest{CollectionID: testCollectionID, PartitionIDs: []int64{10}},
		nil,
	)

	require.NoError(t, err)
	assert.True(t, optimizer.searchCalled)
	assert.Equal(t, view.QueryViewKey().QueryViewVersion.DataVersion, runtime.dataVersion)
	assert.Equal(t, uint64(11), runtime.growingTimetick)
	assert.Equal(t, uint64(10), runtime.transformingTimetick)
	assert.Equal(t, []int64{10}, runtime.partitionIDs)
	require.Len(t, tasks.Tasks(), 1)

	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped), OnReport: rc.onReport}})
	assert.Equal(t, 1, mgr.releasedCount())
	assert.Equal(t, 0, handle.releaseCount)

	tasks.Release()
	assert.Equal(t, 1, handle.releaseCount)
}

func TestSNHandler_AcquireSearchSegmentTasksSkipsIgnoreGrowingSubSearch(t *testing.T) {
	h := &SNQueryViewHandler{}
	tasks, err := h.AcquireSearchSegmentTasks(
		context.Background(),
		qviews.ShardID{},
		qviews.QueryViewVersion{},
		&viewpb.QueryPlanMVCC{},
		&internalpb.SearchRequest{IgnoreGrowing: true},
		nil,
	)

	require.NoError(t, err)
	require.NotNil(t, tasks)
	assert.Empty(t, tasks.Tasks())
}

func TestSNHandler_AcquireQuerySegmentTasksWaitsRuntimeAndReleasesViewRef(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	handle := &mockGrowingSegmentHandle{id: 2000, partitionID: 20}
	runtime := &mockQueryRuntime{handles: []GrowingSegmentHandle{handle}}
	mockResolvePartitions(t)
	mgr.runtime = runtime
	optimizer := &fakeSNLocalOptimizer{}
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)
	h.localOptimizer = optimizer

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{{View: view, OnReport: rc.onReport}})
	acquired, ok := mgr.getAcquired(view.QueryViewKey())
	require.True(t, ok)
	acquired.OnReady()
	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp), OnReport: rc.onReport}})

	tasks, err := h.AcquireQuerySegmentTasks(
		context.Background(),
		view.ShardID(),
		view.QueryViewKey().QueryViewVersion,
		&viewpb.QueryPlanMVCC{GrowingTimetick: 11, TransformingTimetick: 10},
		&internalpb.RetrieveRequest{CollectionID: testCollectionID, PartitionIDs: []int64{20}},
		nil,
	)

	require.NoError(t, err)
	assert.True(t, optimizer.queryCalled)
	assert.Equal(t, view.QueryViewKey().QueryViewVersion.DataVersion, runtime.dataVersion)
	assert.Equal(t, uint64(11), runtime.growingTimetick)
	assert.Equal(t, uint64(10), runtime.transformingTimetick)
	assert.Equal(t, []int64{20}, runtime.partitionIDs)
	require.Len(t, tasks.Tasks(), 1)

	tasks.Release()
	assert.Equal(t, 1, handle.releaseCount)
}

func TestSNHandler_AcquireSearchSegmentTasksReleasesViewRefOnRuntimeError(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	runtimeErr := errors.New("runtime not ready")
	mgr.runtime = &mockQueryRuntime{waitErr: runtimeErr}
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{{View: view, OnReport: rc.onReport}})
	acquired, ok := mgr.getAcquired(view.QueryViewKey())
	require.True(t, ok)
	acquired.OnReady()
	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp), OnReport: rc.onReport}})

	_, err := h.AcquireSearchSegmentTasks(
		context.Background(),
		view.ShardID(),
		view.QueryViewKey().QueryViewVersion,
		&viewpb.QueryPlanMVCC{GrowingTimetick: 11, TransformingTimetick: 10},
		&internalpb.SearchRequest{CollectionID: testCollectionID},
		nil,
	)
	require.ErrorIs(t, err, runtimeErr)

	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped), OnReport: rc.onReport}})
	assert.Equal(t, 1, mgr.releasedCount())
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

type fakeSNLocalOptimizer struct {
	searchCalled bool
	queryCalled  bool
	searchErr    error
	queryErr     error
}

func (o *fakeSNLocalOptimizer) OptimizeSearch(context.Context, *internalpb.SearchRequest, optimizer.LocalSegmentScope) (optimizer.LocalOptimization, error) {
	o.searchCalled = true
	return optimizer.LocalOptimization{}, o.searchErr
}

func (o *fakeSNLocalOptimizer) OptimizeRetrieve(context.Context, *internalpb.RetrieveRequest, optimizer.LocalSegmentScope) (optimizer.LocalOptimization, error) {
	o.queryCalled = true
	return optimizer.LocalOptimization{}, o.queryErr
}

func TestSNHandlerDownRejectsNewTasksButRetainsAcquiredHandles(t *testing.T) {
	mgr := newMockResourceManager()
	held := &mockGrowingSegmentHandle{id: 100, partitionID: 10}
	mgr.runtime = &mockQueryRuntime{handles: []GrowingSegmentHandle{held}}
	mockResolvePartitions(t)
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, newMockCatalog(), mgr, nil)
	h.leaseDuration = 0 // Exercise admission after immediate Down with timed retention disabled.
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{{View: view}})
	resource, ok := mgr.getAcquired(view.QueryViewKey())
	require.True(t, ok)
	resource.OnReady()
	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp)}})
	req := &internalpb.RetrieveRequest{CollectionID: testCollectionID}
	tasks, err := h.AcquireQuerySegmentTasks(context.Background(), view.ShardID(), view.QueryViewKey().QueryViewVersion, &viewpb.QueryPlanMVCC{}, req, nil)
	require.NoError(t, err)
	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown)}})
	_, err = h.AcquireQuerySegmentTasks(context.Background(), view.ShardID(), view.QueryViewKey().QueryViewVersion, &viewpb.QueryPlanMVCC{}, req, nil)
	require.Error(t, err)
	require.Zero(t, held.releaseCount, "Down must not invalidate handles already owned by execution")
	require.Len(t, tasks.Tasks(), 1)
	tasks.Release()
	require.Equal(t, 1, held.releaseCount)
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

func TestSNTasksRequirePartitionResolutionBeforeAcquiringHandles(t *testing.T) {
	for _, search := range []bool{true, false} {
		for _, reject := range []bool{false, true} {
			mockey.PatchConvey("resolve the leased scope before handle acquisition", t, func() {
				mgr := newMockResourceManager()
				runtime := &mockQueryRuntime{}
				mgr.runtime = runtime
				h := recoverSNQueryViewHandler(context.Background(), testPChannel, newMockCatalog(), mgr, nil)
				h.localOptimizer = &fakeSNLocalOptimizer{}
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
				var err error
				if search {
					_, err = h.AcquireSearchSegmentTasks(context.Background(), view.ShardID(), view.QueryViewKey().QueryViewVersion, mvcc, &internalpb.SearchRequest{}, nil)
				} else {
					_, err = h.AcquireQuerySegmentTasks(context.Background(), view.ShardID(), view.QueryViewKey().QueryViewVersion, mvcc, &internalpb.RetrieveRequest{}, nil)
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
}
