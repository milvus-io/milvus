package balancer

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Real registry, scheduler, cache, planner and state machines; only catalog I/O
// and worker acknowledgements use the existing mockey boundary fixture.
func TestFailedOptimizationCleanupHandover(t *testing.T) {
	for _, reason := range []viewpb.SegmentPerparingFailure_Reason{
		viewpb.SegmentPerparingFailure_MemoryLimitExceeded,
		viewpb.SegmentPerparingFailure_UnsupportedCapability,
	} {
		t.Run(reason.String(), func(t *testing.T) { testFailedOptimizationCleanupHandover(t, reason) })
	}
}

func testFailedOptimizationCleanupHandover(t *testing.T, reason viewpb.SegmentPerparingFailure_Reason) {
	pending := make(chan syncer.SyncView, 8)
	ack := func(v syncer.SyncView) {
		response := v.View.IntoProto()
		if v.View.State() == qviews.QueryViewStatePreparing {
			response.Meta.State = viewpb.QueryViewState_QueryViewStateReady
			for _, node := range response.QueryNode {
				for _, part := range node.Partitions {
					part.ReadySegmentIds = part.SegmentIds
				}
			}
		}
		v.OnSyncResponse(qviews.NewQueryViewAtWorkNodeFromProto(response))
	}
	registry := emptyRegistry(t, func(_ context.Context, group syncer.SyncGroup) error {
		for _, views := range group.ViewsByNode {
			for _, v := range views {
				if _, qn := v.View.WorkNode().(qviews.QueryNode); qn && v.View.State() == qviews.QueryViewStatePreparing && v.View.IntoProto().Meta.Version.QueryVersion > 1 {
					pending <- v
				} else {
					ack(v)
				}
			}
		}
		return nil
	})
	c := replicaCache(1, 2)
	id := cacheShard(1, 10)
	c.PublishDataView(1, cacheData(1, id.VChannel, 100, 100))
	config := *c.GetBalanceConfig()
	config.OptimizationEnabled = false
	c.UpdateBalanceConfig(&config)
	t.Cleanup(registry.RegisterPublicationListener(c.PublishShard))
	mgr := registry.Ensure(id)
	builder := qviews.NewQueryViewAtCoordBuilderFromMetadata(id, qviews.QueryViewBuilderMetadata{
		CollectionID: 1, DataVersion: qviews.DataVersion{StreamingVersion: 1},
	}).SetAssignments(map[int64]map[int64][]int64{1: {1: {1000, 1001}}}).SetLoadInfoVersion(1)
	require.NoError(t, mgr.AddPreparing(t.Context(), builder))
	require.Eventually(t, func() bool { return mgr.Stats().UpVersion != nil }, 5*time.Second, time.Millisecond)
	old := *mgr.Stats().UpVersion
	builder.SetAssignments(map[int64]map[int64][]int64{2: {1: {1000, 1001}}})
	require.NoError(t, mgr.AddPreparing(t.Context(), builder))
	take := func() syncer.SyncView {
		t.Helper()
		select {
		case v := <-pending:
			return v
		case <-time.After(5 * time.Second):
			t.Fatal("missing QN preparation")
			return syncer.SyncView{}
		}
	}
	failed := take()
	response := failed.View.IntoProto()
	response.QueryNode[0].Partitions[0].ReadySegmentIds = []int64{1000}
	response.QueryNode[0].FailedSegments = []*viewpb.SegmentPerparingFailure{{SegmentId: 1001, Reason: reason}}
	response.Meta.State = viewpb.QueryViewState_QueryViewStateUnrecoverable
	failed.OnSyncResponse(qviews.NewQueryViewAtWorkNodeFromProto(response))
	require.True(t, mgr.Stats().HasUnrecoverable)
	require.NotEmpty(t, mgr.Stats().Resources[2], "partial success is protected until replacement")
	c.MarkReady()
	controller := NewDefaultBalancer(c, registry, nil, nil)
	controller.Trigger()
	require.NoError(t, controller.Reconcile(t.Context()))
	replacement := take()
	require.Equal(t, qviews.QueryNode{ID: 1}, replacement.View.WorkNode())
	require.Greater(t, replacement.View.IntoProto().Meta.Version.QueryVersion, response.Meta.Version.QueryVersion)
	require.Equal(t, &old, mgr.Stats().UpVersion, "cleanup must retain old serving coverage")
	require.Eventually(t, func() bool {
		stats := mgr.Stats()
		return !stats.HasUnrecoverable && len(stats.ResidentNodes) == 1
	}, 5*time.Second, time.Millisecond, "failed destination must complete teardown")
	require.NotEmpty(t, mgr.Stats().FailedResources[2], "cleanup must preserve rejected destination history")
	ack(replacement)
	require.Eventually(t, func() bool {
		stats := mgr.Stats()
		return stats.UpVersion != nil && stats.UpVersion.GT(old) && stats.PreparingVersion == nil
	}, 5*time.Second, time.Millisecond)
	require.NotEmpty(t, mgr.Stats().FailedResources[2], "success elsewhere is not capacity recovery")
	up := *mgr.Stats().UpVersion
	for range 3 {
		controller.Trigger()
		require.NoError(t, controller.Reconcile(t.Context()))
		require.Equal(t, &up, mgr.Stats().UpVersion)
		require.Nil(t, mgr.Stats().PreparingVersion)
	}
}
