package querycoordv2

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/internal/views/coord/readiness"
	"github.com/milvus-io/milvus/internal/views/coord/viewfeedback"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func newReleaseTestServer(t *testing.T) *Server {
	t.Helper()
	registry, err := coordview.RecoverShardViewRegistry(t.Context(), &fakeQueryViewCatalog{}, nil)
	require.NoError(t, err)
	t.Cleanup(registry.Close)
	changes := readiness.NewNotifications()
	t.Cleanup(changes.Close)
	return &Server{qviewsRuntime: &qviewsRuntime{
		shardViewRegistry: registry, balancer: &fakeRuntimeBalancer{}, loadManager: &loadmgr.CollectionLoadManager{}, readyChanges: changes,
	}}
}

func TestQueryViewReleaseWaitsForFinalRemoval(t *testing.T) {
	s := newReleaseTestServer(t)
	registry := s.qviewsRuntime.shardViewRegistry
	first := registry.Ensure(qviews.ShardID{ReplicaID: 1, VChannel: "p_100v0"})
	second := registry.Ensure(qviews.ShardID{ReplicaID: 2, VChannel: "p_100v0"})
	other := qviews.ShardID{ReplicaID: 3, VChannel: "p_200v0"}
	registry.Ensure(other)
	// Empty stats are not completion: resident managers must be removed.
	require.Nil(t, first.Stats().UpVersion)
	require.Empty(t, first.Stats().Segments)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.waitForFinalShardRemoval(ctx, 100) }()
	select {
	case err := <-done:
		t.Fatalf("release completed before cleanup: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	require.NoError(t, first.RequestRelease(ctx))
	select {
	case err := <-done:
		t.Fatalf("release completed with a resident replica: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	require.NoError(t, second.RequestRelease(ctx))
	require.NoError(t, <-done)
	require.NotNil(t, registry.Get(other), "other collections do not block release")
	require.NoError(t, s.waitQueryViewsReleased(ctx, 100), "repeated release is idempotent")
}

func TestQueryViewReleaseRemovalSubscriptionLifecycle(t *testing.T) {
	for _, scenario := range []string{"before subscription", "after subscription", "during initial check", "cancel"} {
		t.Run(scenario, func(t *testing.T) {
			s := newReleaseTestServer(t)
			registry := s.qviewsRuntime.shardViewRegistry
			manager := registry.Ensure(qviews.ShardID{ReplicaID: 1, VChannel: "p_100v0"})
			other := qviews.ShardID{ReplicaID: 2, VChannel: "p_200v0"}
			registry.Ensure(other)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			registered, unregistered := 0, 0
			var register func(*coordview.ShardViewRegistry, int64, func()) func()
			var collectionShards func(*coordview.ShardViewRegistry, int64) bool
			patches := []*mockey.Mocker{
				mockey.Mock((*coordview.ShardViewRegistry).RegisterPublicationListener).To(func(*coordview.ShardViewRegistry, coordview.ShardPublicationListener) func() {
					t.Error("release must not subscribe to global publications or replay")
					return func() {}
				}).Build(),
				mockey.Mock((*coordview.ShardViewRegistry).RegisterShardRemovalListener).To(func(reg *coordview.ShardViewRegistry, collectionID int64, listener func()) func() {
					require.Equal(t, int64(100), collectionID)
					stop := register(reg, collectionID, listener)
					registered++
					switch scenario {
					case "after subscription":
						require.NoError(t, manager.RequestRelease(ctx))
					case "cancel":
						cancel()
					}
					return func() {
						stop()
						unregistered++
					}
				}).Origin(&register).Build(),
				mockey.Mock((*coordview.ShardViewRegistry).HasCollectionShards).To(func(reg *coordview.ShardViewRegistry, collectionID int64) bool {
					shards := collectionShards(reg, collectionID)
					if scenario == "during initial check" && shards {
						// Return the stale nonempty result after final removal. The
						// queued notification must wake the subsequent wait.
						require.NoError(t, manager.RequestRelease(ctx))
					}
					return shards
				}).Origin(&collectionShards).Build(),
			}
			defer func() {
				for _, patch := range patches {
					patch.UnPatch()
				}
			}()

			if scenario == "before subscription" {
				require.NoError(t, manager.RequestRelease(ctx))
			}
			err := s.waitForFinalShardRemoval(ctx, 100)
			if scenario == "cancel" {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, 1, registered)
			require.Equal(t, 1, unregistered, "success and cancellation must both unsubscribe")
			require.NotNil(t, registry.Get(other), "other collections must remain untouched")
		})
	}
}

func TestQueryViewReleaseConcurrentWaiters(t *testing.T) {
	s := newReleaseTestServer(t)
	registry := s.qviewsRuntime.shardViewRegistry
	first := registry.Ensure(qviews.ShardID{ReplicaID: 1, VChannel: "p_100v0"})
	second := registry.Ensure(qviews.ShardID{ReplicaID: 2, VChannel: "p_200v0"})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	firstDone, repeatedDone, secondDone := make(chan error, 1), make(chan error, 1), make(chan error, 1)
	go func() { firstDone <- s.waitForFinalShardRemoval(ctx, 100) }()
	go func() { repeatedDone <- s.waitForFinalShardRemoval(ctx, 100) }()
	go func() { secondDone <- s.waitForFinalShardRemoval(ctx, 200) }()
	canceledCtx, cancelWaiter := context.WithCancel(ctx)
	defer cancelWaiter()
	canceledDone := make(chan error, 1)
	go func() { canceledDone <- s.waitForFinalShardRemoval(canceledCtx, 100) }()
	assertReadinessBlocked(t, canceledDone)
	cancelWaiter()
	require.ErrorIs(t, <-canceledDone, context.Canceled)
	assertReadinessBlocked(t, firstDone)
	assertReadinessBlocked(t, repeatedDone)
	assertReadinessBlocked(t, secondDone)
	require.NoError(t, first.RequestRelease(ctx))
	require.NoError(t, <-firstDone)
	require.NoError(t, <-repeatedDone, "all waiters of the same collection must complete")
	assertReadinessBlocked(t, secondDone)
	require.NoError(t, second.RequestRelease(ctx))
	require.NoError(t, <-secondDone)
}

func TestQueryViewReleaseRuntimeShutdown(t *testing.T) {
	for _, phase := range []string{"final removal", "already stopped"} {
		t.Run(phase, func(t *testing.T) {
			s := newReleaseTestServer(t)
			runtime := s.qviewsRuntime
			runtime.viewFeedback = viewfeedback.New(&loadmgr.LoadConfigStore{}, &fakeRuntimeDataViewProvider{})
			t.Cleanup(runtime.viewFeedback.Close)
			runtime.shardViewRegistry.Ensure(qviews.ShardID{ReplicaID: 1, VChannel: "p_100v0"})
			runtime.syncer = &readinessSyncer{}
			runtime.viewFeedback = viewfeedback.New(&loadmgr.LoadConfigStore{}, newRuntimeDataViewProvider(t))
			t.Cleanup(runtime.viewFeedback.Close)
			if phase == "already stopped" {
				runtime.stop()
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- s.waitForFinalShardRemoval(ctx, 100) }()
			if phase != "already stopped" {
				assertReadinessBlocked(t, done)
				runtime.stop()
			}
			require.ErrorIs(t, <-done, merr.ErrServiceUnavailable)
			require.NoError(t, ctx.Err(), "shutdown must wake the waiter without canceling its request")
		})
	}
}

func TestDropLoadConfigAckWaitsAfterDesiredStateRemoval(t *testing.T) {
	s := newReleaseTestServer(t)
	// Delay the manager's teardown to model outstanding node cleanup.
	patch := mockey.Mock((*coordview.ShardViewRegistry).RequestCollectionRelease).Return(nil).Build()
	t.Cleanup(func() { patch.UnPatch() })

	deps := loadmgrtest.Dependencies(t)
	store, err := loadmgr.RecoverLoadConfigStore(t.Context(), deps)
	require.NoError(t, err)
	require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{CollectionID: 100, PartitionIDs: []int64{10}, Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 1}}}))
	version := store.GetConfigVersion(100)
	s.qviewsRuntime.loadConfigStore = store
	removed := make(chan struct{}, 1)
	store.RegisterObserver(func(_ int64, released bool) {
		if released {
			removed <- struct{}{}
		}
	})
	s.qviewsRuntime.loadManager = loadmgr.NewCollectionLoadManager(store, nil, nil)
	manager := s.qviewsRuntime.shardViewRegistry.Ensure(qviews.ShardID{ReplicaID: 1, VChannel: "p_100v0"})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.dropLoadConfigV2AckCallback(ctx, buildDropLoadConfigBroadcastResult(100)) }()
	<-removed
	require.False(t, store.Contains(100), "release must stop planning before waiting for cleanup")
	_, err = store.GetLoadInfo(ctx, 100, version)
	require.NoError(t, err, "node cleanup still needs the historical load requirements")
	records, err := deps.Catalog.List(ctx)
	require.NoError(t, err)
	require.Len(t, records, 1)
	select {
	case err := <-done:
		t.Fatalf("ack completed before node cleanup: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	require.NoError(t, manager.RequestRelease(ctx))
	require.NoError(t, <-done)
	records, err = deps.Catalog.List(ctx)
	require.NoError(t, err)
	require.Empty(t, records, "ACK must follow durable removal of all load versions")
	_, err = store.GetLoadInfo(ctx, 100, version)
	require.Error(t, err)
}

func TestQueryViewRepeatedReleaseWaitsWithoutLoadConfig(t *testing.T) {
	s := newReleaseTestServer(t)
	// Delay the manager's teardown to model outstanding node cleanup.
	patch := mockey.Mock((*coordview.ShardViewRegistry).RequestCollectionRelease).Return(nil).Build()
	t.Cleanup(func() { patch.UnPatch() })

	s.meta = newViewMeta(&metacache.CollectionInfo{ID: 100})
	s.qviewsRuntime.loadConfigStore = &loadmgr.LoadConfigStore{}
	manager := s.qviewsRuntime.shardViewRegistry.Ensure(qviews.ShardID{ReplicaID: 1, VChannel: "p_100v0"})
	lock := mockey.Mock((*Server).startBroadcastWithCollectionIDLock).Return(stubBroadcaster{}, nil).Build()
	t.Cleanup(func() { lock.UnPatch() })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := s.broadcastDropLoadConfigCollectionV2ForReleaseCollection(ctx, &querypb.ReleaseCollectionRequest{CollectionID: 100}, false)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("repeated release completed before cleanup: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	require.NoError(t, manager.RequestRelease(ctx))
	require.ErrorIs(t, <-done, errReleaseCollectionNotLoaded)
}

func TestQueryViewReleaseIsolatesCollectionErrors(t *testing.T) {
	s := newReleaseTestServer(t)
	registry := s.qviewsRuntime.shardViewRegistry
	first := registry.Ensure(qviews.ShardID{ReplicaID: 1, VChannel: "p_100v0"})
	registry.Ensure(qviews.ShardID{ReplicaID: 2, VChannel: "p_200v0"})
	var release func(*coordview.ShardViewManager, context.Context, *viewpb.QueryViewControl) error
	patch := mockey.Mock((*coordview.ShardViewManager).RequestReleaseWithControl).Origin(&release).To(func(m *coordview.ShardViewManager, ctx context.Context, control *viewpb.QueryViewControl) error {
		require.True(t, control.GetPreemptServingLease())
		if m == first {
			return merr.ErrServiceUnavailable
		}
		return release(m, ctx, control)
	}).Build()
	defer patch.UnPatch()
	require.ErrorIs(t, s.waitQueryViewsReleased(t.Context(), 100), merr.ErrServiceUnavailable)
	require.NoError(t, s.waitQueryViewsReleased(t.Context(), 200))
	require.True(t, registry.HasCollectionShards(100))
	require.False(t, registry.HasCollectionShards(200))
}

func TestSplitShardReleaseOnlyRetiresRequestedChannel(t *testing.T) {
	server := newReleaseTestServer(t)
	reg := server.qviewsRuntime.shardViewRegistry
	for _, replica := range []int64{1, 2} {
		reg.Ensure(qviews.ShardID{ReplicaID: replica, VChannel: "p_100v0"})
		reg.Ensure(qviews.ShardID{ReplicaID: replica, VChannel: "p_100v1"})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	require.NoError(t, server.ReleaseSplitShard(ctx, 100, "p_100v0"))
	require.NoError(t, server.ReleaseSplitShard(ctx, 100, "p_100v0"))
	for _, replica := range []int64{1, 2} {
		require.Nil(t, reg.Get(qviews.ShardID{ReplicaID: replica, VChannel: "p_100v0"}))
		require.NotNil(t, reg.Get(qviews.ShardID{ReplicaID: replica, VChannel: "p_100v1"}))
	}
}

func TestSplitShardReleaseWaitsForLastSourceReplica(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	source := qviews.ShardID{ReplicaID: 1, VChannel: "p_100v0"}
	source2 := qviews.ShardID{ReplicaID: 2, VChannel: source.VChannel}
	other := qviews.ShardID{ReplicaID: 1, VChannel: "p_200v1"}
	views := []*viewpb.QueryViewOfShard{
		testPersistedQueryView(100, source),
		testPersistedQueryView(100, source2),
		testPersistedQueryView(200, other),
	}
	for _, v := range views {
		v.QueryNode = []*viewpb.QueryViewOfQueryNode{{NodeId: 7}}
		v.StreamingNode = &viewpb.QueryViewOfStreamingNode{}
	}
	pending := make(releaseWorkerSync, 16)
	registry, err := coordview.RecoverShardViewRegistry(ctx, &fakeQueryViewCatalog{views: views}, pending)
	require.NoError(t, err)
	defer registry.Close()
	server := &Server{qviewsRuntime: &qviewsRuntime{shardViewRegistry: registry}}
	second := registry.Get(source2)
	require.NotNil(t, second)

	// Hold the source replicas' QN teardown ACKs until each reader drains.
	done := make(chan error, 1)
	go func() { done <- server.ReleaseSplitShard(ctx, 100, source.VChannel) }()
	qnByShard := make(map[qviews.ShardID]syncer.SyncView)
	for len(qnByShard) < 2 {
		select {
		case op := <-pending:
			if op.View.State() == qviews.QueryViewStateDown {
				op.OnSyncResponse(op.View)
				continue
			}
			if _, ok := op.View.(*qviews.QueryViewAtQueryNode); ok {
				qnByShard[op.View.ShardID()] = op
			} else {
				op.OnSyncResponse(op.View)
			}
		case <-ctx.Done():
			t.Fatal("release was not requested on both source replicas")
		}
	}

	// Releasing an unrelated collection completes independently while source replicas remain held.
	otherDone := make(chan error, 1)
	go func() { otherDone <- server.ReleaseSplitShard(ctx, 200, other.VChannel) }()
	for {
		select {
		case op := <-pending:
			op.OnSyncResponse(op.View)
		case err := <-otherDone:
			require.NoError(t, err)
			goto otherReleased
		case <-ctx.Done():
			t.Fatal("other collection release did not finish")
		}
	}
otherReleased:
	require.Nil(t, registry.Get(other))

	qnByShard[source].OnSyncResponse(qnByShard[source].View)
	assertReadinessBlocked(t, done)
	require.Same(t, second, registry.Get(source2))

	qnByShard[source2].OnSyncResponse(qnByShard[source2].View)
	require.NoError(t, <-done)
	require.Nil(t, registry.Get(source))
	require.Nil(t, registry.Get(source2))
}

type releaseWorkerSync chan syncer.SyncView

func (pending releaseWorkerSync) SyncViews(_ context.Context, group syncer.SyncGroup) error {
	for _, views := range group.ViewsByNode {
		for _, view := range views {
			pending <- view
		}
	}
	return nil
}

func (releaseWorkerSync) Close() error { return nil }

func TestSplitReleaseResumesAfterCancellationWithOutstandingWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	source := qviews.ShardID{ReplicaID: 1, VChannel: "p_100v0"}
	old := testPersistedQueryView(100, source)
	old.QueryNode = []*viewpb.QueryViewOfQueryNode{{NodeId: 7}}
	old.StreamingNode = &viewpb.QueryViewOfStreamingNode{}
	pending := make(releaseWorkerSync, 8)
	registry, err := coordview.RecoverShardViewRegistry(ctx, &fakeQueryViewCatalog{views: []*viewpb.QueryViewOfShard{old}}, pending)
	require.NoError(t, err)
	defer registry.Close()
	server := &Server{qviewsRuntime: &qviewsRuntime{shardViewRegistry: registry}}
	next := func() syncer.SyncView {
		t.Helper()
		select {
		case op := <-pending:
			return op
		case <-ctx.Done():
			t.Fatal("source teardown did not reach worker")
			return syncer.SyncView{}
		}
	}
	result := make(chan error, 1)
	first, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	go func() { result <- server.ReleaseSplitShard(first, 100, source.VChannel) }()
	down := next()
	require.Equal(t, qviews.QueryViewStateDown, down.View.State())
	down.OnSyncResponse(down.View)
	var worker syncer.SyncView
	for i := 0; i < 2; i++ {
		op := next()
		require.Equal(t, qviews.QueryViewStateDropped, op.View.State())
		if _, ok := op.View.(*qviews.QueryViewAtQueryNode); ok {
			worker = op
		} else {
			op.OnSyncResponse(op.View)
		}
	}
	require.NotNil(t, worker.View)
	stop(merr.ErrServiceNotReady)
	require.ErrorIs(t, <-result, merr.ErrServiceNotReady)
	require.NotNil(t, registry.Get(source))
	go func() { result <- server.ReleaseSplitShard(ctx, 100, source.VChannel) }()
	assertReadinessBlocked(t, result)
	worker.OnSyncResponse(worker.View)
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("last worker ACK did not release the source")
	}
	require.Nil(t, registry.Get(source))
}
