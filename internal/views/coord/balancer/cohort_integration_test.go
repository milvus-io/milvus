package balancer

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/internal/views/coord/loadstatus"
	"github.com/milvus-io/milvus/internal/views/coord/readiness"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Exercise production replay and publication, including the first layout
// with no suspended replicas. Only transport and storage are patched.
func TestCohortLayoutAndSchemaWait(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store, err := loadmgr.RecoverLoadConfigStore(ctx, loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	require.NoError(t, store.Put(ctx, &loadmgr.LoadConfig{CollectionID: 1, PartitionIDs: []int64{1}, Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 10, ResourceGroup: "rg1"}, {ReplicaID: 11, ResourceGroup: "rg1"}}}))
	commands := make(chan syncer.SyncView, 32)
	registry := emptyRegistry(t, func(_ context.Context, group syncer.SyncGroup) error {
		for _, views := range group.ViewsByNode {
			for _, sv := range views {
				commands <- sv
			}
		}
		return nil
	})
	nodes := &testNodePublisher{}
	nodePatch := mockey.Mock((*testNodePublisher).RegisterNodeListener).To(func(_ *testNodePublisher, listener cache.NodeListener) func() {
		for i := int64(1); i <= 2; i++ {
			listener(i, &NodeInfo{NodeID: i, Alive: true, ResourceGroup: "rg1"})
		}
		return func() {}
	}).Build()
	t.Cleanup(func() { nodePatch.UnPatch() })
	c := cache.NewFromSources(policyTestConfig(), store, feedbackDataViews{}, registry, nodes)
	t.Cleanup(c.Close)
	ids := []qviews.ShardID{cacheShard(1, 10), cacheShard(1, 11)}
	channels := []string{ids[0].VChannel}
	changes := readiness.NewNotifications()
	t.Cleanup(changes.Close)
	registry.RegisterStatsObserver(func(qviews.ShardID, *coordview.ShardStats) { changes.Notify(1) })
	c.PublishReplicaActivity(c.GetCollection(1), map[int64]bool{10: true, 11: true})
	next := func(state qviews.QueryViewState) syncer.SyncView {
		t.Helper()
		select {
		case sv := <-commands:
			require.Equal(t, state, sv.View.State())
			return sv
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return syncer.SyncView{}
		}
	}
	ack := func(sv syncer.SyncView) {
		t.Helper()
		pb := sv.View.IntoProto()
		if sv.View.State() == qviews.QueryViewStatePreparing {
			pb.Meta.State = viewpb.QueryViewState_QueryViewStateReady
		}
		require.True(t, sv.OnSyncResponse(qviews.NewQueryViewAtWorkNodeFromProto(pb)))
	}
	prepare := func(schema int32) map[int64][]syncer.SyncView {
		t.Helper()
		for i, id := range ids {
			b := qviews.NewQueryViewAtCoordBuilderFromMetadata(id, qviews.QueryViewBuilderMetadata{CollectionID: 1, DataVersion: qviews.DataVersion{StreamingVersion: 1, CompactVersion: int64(schema)}, SchemaVersion: schema})
			b.SetLoadInfoVersion(store.GetConfigVersion(1)).SetAssignments(map[int64]map[int64][]int64{int64(i + 1): {1: {100}}})
			require.NoError(t, registry.Ensure(id).AddPreparing(ctx, b))
		}
		reports := make(map[int64][]syncer.SyncView)
		for range 4 {
			sv := next(qviews.QueryViewStatePreparing)
			id := sv.View.QueryViewKey().ShardID.ReplicaID
			reports[id] = append(reports[id], sv)
		}
		return reports
	}
	for _, views := range prepare(1) {
		for _, sv := range views {
			ack(sv)
		}
	}
	for range 2 {
		ack(next(qviews.QueryViewStateUp))
	}
	require.NoError(t, loadstatus.WaitAtSchema(ctx, store, registry, changes, 1, channels, 1))
	reports := prepare(2)
	for _, sv := range reports[10] {
		ack(sv)
	}
	// The first Ready is held. Losing capacity disrupts even without
	// pending QN entries. The old serving view remains available.
	select {
	case <-commands:
		t.Fatal("unexpected immediate promotion")
	case <-time.After(20 * time.Millisecond):
	}
	c.PublishReplicaActivity(c.GetCollection(1), map[int64]bool{10: true, 11: false})
	ack(next(qviews.QueryViewStateUp))
	require.False(t, loadstatus.GetAtSchemaVersion(store, registry, 1, channels, 2).Ready())
	require.NoError(t, loadstatus.WaitAtSchema(ctx, store, registry, changes, 1, channels, 1))
	for _, sv := range reports[11] {
		ack(sv)
	}
	ack(next(qviews.QueryViewStateUp))
	require.NoError(t, loadstatus.WaitAtSchema(ctx, store, registry, changes, 1, channels, 2))
	require.NoError(t, loadstatus.Wait(ctx, store, registry, changes, 1, channels, 0, qviews.DataVersion{StreamingVersion: 1, CompactVersion: 2}))

	// Stopping reaches the barrier even after the Ready response has
	// completed the QN sync. The invalid target cannot reach the SN.
	c.PublishReplicaActivity(c.GetCollection(1), map[int64]bool{10: true, 11: true})
	reports = prepare(3)
	for _, sv := range reports[10] {
		ack(sv)
	}
	c.PublishNode(1, &NodeInfo{NodeID: 1, ResourceGroup: "rg1", Alive: true, Stopping: true})
	require.Eventually(t, func() bool { return registry.Get(ids[0]).Stats().HasUnrecoverable }, time.Second, time.Millisecond)
	require.Empty(t, commands)
}
