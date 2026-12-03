package querycoordv2

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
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
	previousCache := meta.GlobalFailedLoadCache
	meta.GlobalFailedLoadCache = meta.NewFailedLoadCache()
	t.Cleanup(func() { meta.GlobalFailedLoadCache = previousCache })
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

func TestPartitionDropChecksOldServingAndPreparingScopes(t *testing.T) {
	s := newReleaseTestServer(t)
	_, err := s.PartitionInUse(100, 10)
	require.Error(t, err)
	s.UpdateStateCode(commonpb.StateCode_Healthy)
	store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	s.qviewsRuntime.loadConfigStore = store
	put := func(ids ...int64) uint64 {
		require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{CollectionID: 100, PartitionIDs: ids, Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 1}}}))
		return store.GetConfigVersion(100)
	}
	assertUse := func(id int64, want bool) {
		t.Helper()
		got, err := s.PartitionInUse(100, id)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	old := put(10, 11)
	assertUse(10, true)
	release, err := store.AcquireLoadInfo(t.Context(), 100, old)
	require.NoError(t, err)
	defer release()
	current := put(11)
	stats := &coordview.ShardStats{}
	patch := mockey.Mock((*coordview.ShardViewSnapshot).StatsMap).Return(map[qviews.ShardID]*coordview.ShardStats{{ReplicaID: 1, VChannel: "p_100v0"}: stats}).Build()
	defer patch.UnPatch()
	stats.UpBySchema = map[int32]coordview.SchemaUpView{1: {LoadInfoVersion: old}, 2: {LoadInfoVersion: current}}
	assertUse(10, true)
	delete(stats.UpBySchema, 1)
	stats.PreparingVersion = &qviews.QueryViewVersion{}
	stats.PreparingLoadInfoVersion = old
	assertUse(10, true)
	stats.PreparingVersion = nil
	assertUse(10, false)
	assertUse(11, true)
}
