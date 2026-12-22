package coordview

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type stubLoadInfoRefs struct {
	currentVersion atomic.Uint64
}

func (*stubLoadInfoRefs) AcquireLoadInfo(context.Context, int64, uint64) (func(), error) {
	panic("patch with mockey")
}

func (s *stubLoadInfoRefs) GetConfigVersion(int64) uint64 {
	return s.currentVersion.Load()
}

func TestLoadInfoReferenceUntilDurableRemoval(t *testing.T) {
	var refs atomic.Int32
	patch := mockey.Mock((*stubLoadInfoRefs).AcquireLoadInfo).To(func(_ context.Context, id int64, version uint64) (func(), error) {
		require.EqualValues(t, testCollectionID, id)
		require.EqualValues(t, 55, version)
		refs.Add(1)
		return sync.OnceFunc(func() { refs.Add(-1) }), nil
	}).Build()
	defer patch.UnPatch()
	catalog, transport := newMockCatalog(), newMockSyncer()
	registry := newTestRegistry(t, catalog, transport)
	loadInfoRefs := &stubLoadInfoRefs{}
	loadInfoRefs.currentVersion.Store(55)
	registry.loadInfoRefs = loadInfoRefs
	manager := registry.Ensure(testShardID)
	builder := testBuilder(1, 1, 1).SetLoadInfoVersion(55)
	require.NoError(t, manager.AddPreparing(t.Context(), builder))
	require.EqualValues(t, 1, refs.Load())
	version := testVersion(1, 1, 1)
	require.NoError(t, registry.flushScheduler.Flush(t.Context()))
	simulateNodeResponse(t, transport, testQN1, version, qviews.QueryViewStateReady)
	simulateNodeResponse(t, transport, testSN, version, qviews.QueryViewStateReady)
	require.NoError(t, registry.flushScheduler.Flush(t.Context()))
	simulateNodeResponse(t, transport, testSN, version, qviews.QueryViewStateUp)
	require.NoError(t, registry.flushScheduler.Flush(t.Context()))
	require.NoError(t, manager.RequestRelease(t.Context()))
	require.NoError(t, registry.flushScheduler.Flush(t.Context()))
	require.EqualValues(t, 1, refs.Load(), "Down still owns loading metadata")
	simulateNodeResponse(t, transport, testSN, version, qviews.QueryViewStateDown)
	require.NoError(t, registry.flushScheduler.Flush(t.Context()))
	simulateNodeResponse(t, transport, testSN, version, qviews.QueryViewStateDropped)
	require.NoError(t, registry.flushScheduler.Flush(t.Context()))
	require.EqualValues(t, 1, refs.Load(), "the QN has not cleaned up yet")
	batch := registry.Begin()
	defer batch.Commit()
	simulateNodeResponse(t, transport, testQN1, version, qviews.QueryViewStateDropped)
	require.EqualValues(t, 1, refs.Load(), "node ACKs are not durable View removal")
	batch.Commit()
	require.NoError(t, registry.flushScheduler.Flush(t.Context()))
	require.Zero(t, refs.Load())
	manager.abortRecovery()
	require.Zero(t, refs.Load(), "shutdown cannot release twice")
}

func TestLoadInfoReferenceRollbackAfterReleaseDuringAcquire(t *testing.T) {
	started, unblock := make(chan struct{}), make(chan struct{})
	var refs atomic.Int32
	patch := mockey.Mock((*stubLoadInfoRefs).AcquireLoadInfo).To(func(context.Context, int64, uint64) (func(), error) {
		refs.Add(1)
		close(started)
		<-unblock
		return sync.OnceFunc(func() { refs.Add(-1) }), nil
	}).Build()
	defer patch.UnPatch()
	loadInfoRefs := &stubLoadInfoRefs{}
	loadInfoRefs.currentVersion.Store(55)
	manager := newShardViewManager(t.Context(), testShardID, &capturedDirtyViewEventSubmitter{}, nil, nil, loadInfoRefs)
	done := make(chan error, 1)
	go func() { done <- manager.AddPreparing(t.Context(), testBuilder(1, 1, 1).SetLoadInfoVersion(55)) }()
	awaitReferenceOperation(t, started)
	require.NoError(t, manager.RequestRelease(t.Context()), "acquisition must not hold the manager lock")
	close(unblock)
	require.Error(t, awaitReferenceOperation(t, done))
	require.Zero(t, refs.Load())
}

func TestLoadInfoReferenceRecoveredBeforeNodeSync(t *testing.T) {
	var refs atomic.Int32
	patch := mockey.Mock((*stubLoadInfoRefs).AcquireLoadInfo).To(func(context.Context, int64, uint64) (func(), error) {
		refs.Add(1)
		return sync.OnceFunc(func() { refs.Add(-1) }), nil
	}).Build()
	defer patch.UnPatch()
	// The existing DataView provider is patched by the registry fixture; use
	// that same production recovery path with an additional LoadInfo owner.
	catalog, transport := newMockCatalog(), newMockSyncer()
	registry := newTestRegistry(t, catalog, transport)
	registry.Close()
	view := testBuilder(1, 1, 1).SetLoadInfoVersion(55).Build()
	view.Meta.State = viewpb.QueryViewState_QueryViewStateUnrecoverable
	manager, err := RecoverShardViewManager(t.Context(), testShardID, &capturedDirtyViewEventSubmitter{}, stubDataViewRefProvider{}, []*viewpb.QueryViewOfShard{view}, &stubLoadInfoRefs{})
	require.NoError(t, err)
	require.EqualValues(t, 1, refs.Load(), "Unrecoverable is still a live metadata owner")
	manager.abortRecovery()
	require.Zero(t, refs.Load())
}

func TestLoadInfoStaleVersionRejectedAfterAcquire(t *testing.T) {
	started, unblock := make(chan struct{}), make(chan struct{})
	var refs atomic.Int32
	patch := mockey.Mock((*stubLoadInfoRefs).AcquireLoadInfo).To(func(_ context.Context, _ int64, version uint64) (func(), error) {
		require.EqualValues(t, 55, version)
		refs.Add(1)
		close(started)
		<-unblock
		return sync.OnceFunc(func() { refs.Add(-1) }), nil
	}).Build()
	defer patch.UnPatch()

	loadInfoRefs := &stubLoadInfoRefs{}
	loadInfoRefs.currentVersion.Store(55)
	catalog, transport := newMockCatalog(), newMockSyncer()
	reg := newTestRegistry(t, catalog, transport)
	reg.loadInfoRefs = loadInfoRefs
	manager := reg.Ensure(testShardID)

	done := make(chan error, 1)
	go func() {
		done <- manager.AddPreparing(t.Context(), testBuilder(1, 1, 1).SetLoadInfoVersion(55))
	}()
	awaitReferenceOperation(t, started)

	// Simulate partial ReleasePartitions publishing V2 (56) while V1's Prepare
	// is paused after AcquireLoadInfo and before registering in manager.views.
	loadInfoRefs.currentVersion.Store(56)
	require.False(t, reg.HasActiveViewForPartition(testCollectionID, 1, func(v uint64) bool { return v == 55 }))

	close(unblock)
	err := awaitReferenceOperation(t, done)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Zero(t, refs.Load(), "rejected stale Prepare must release acquired LoadInfoRef")
	require.Empty(t, manager.views, "stale V1 must never register after LoadConfig moved to V2")
	require.Nil(t, reg.Get(testShardID), "empty manager must be removed after failed initial Prepare")
}

func TestLoadInfoStaleVersionBeforeAcquireRemovesEmptyManager(t *testing.T) {
	var acquireCalls atomic.Int32
	patch := mockey.Mock((*stubLoadInfoRefs).AcquireLoadInfo).To(func(context.Context, int64, uint64) (func(), error) {
		acquireCalls.Add(1)
		return func() {}, nil
	}).Build()
	defer patch.UnPatch()

	loadInfoRefs := &stubLoadInfoRefs{}
	loadInfoRefs.currentVersion.Store(55)
	catalog, transport := newMockCatalog(), newMockSyncer()
	reg := newTestRegistry(t, catalog, transport)
	reg.loadInfoRefs = loadInfoRefs

	// Track publication notifications (the exact mechanism Balancer cache subscribes to).
	var pubMu sync.Mutex
	var publications []*ShardStats
	stop := reg.RegisterPublicationListener(func(id qviews.ShardID, stats *ShardStats) {
		if id != testShardID {
			return
		}
		pubMu.Lock()
		publications = append(publications, stats)
		pubMu.Unlock()
	})
	defer stop()

	// EnsureIf publishes an empty manager (non-nil publication), then LoadConfig
	// advances to V2 (56) before AddPreparing runs its first validation check.
	manager := reg.EnsureIf(testShardID, func() bool { return true })
	require.NotNil(t, manager)
	pubMu.Lock()
	require.Len(t, publications, 1, "EnsureIf must publish initial ShardStats")
	require.NotNil(t, publications[0])
	pubMu.Unlock()

	loadInfoRefs.currentVersion.Store(56)

	err := manager.AddPreparing(t.Context(), testBuilder(1, 1, 1).SetLoadInfoVersion(55))
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Zero(t, acquireCalls.Load(), "stale Prepare should fail before AcquireLoadInfo")
	require.Nil(t, reg.Get(testShardID), "registry must not retain an empty manager after first-check failure")
	require.False(t, reg.HasCollectionShards(testCollectionID), "collection shard index must not retain an empty manager")
	require.Empty(t, reg.Snapshot().StatsMap(), "snapshot must not contain an empty entry")
	pubMu.Lock()
	require.Len(t, publications, 2, "failed initial Prepare must publish nil deletion")
	require.Nil(t, publications[1])
	pubMu.Unlock()

	// Non-empty manager must remain usable when a subsequent stale Prepare fails its first check.
	mgr2 := reg.EnsureIf(testShardID, func() bool { return true })
	require.NotNil(t, mgr2)
	require.NoError(t, mgr2.AddPreparing(t.Context(), testBuilder(1, 1, 1).SetLoadInfoVersion(56)))
	loadInfoRefs.currentVersion.Store(57)
	err = mgr2.AddPreparing(t.Context(), testBuilder(2, 1, 1).SetLoadInfoVersion(56))
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Same(t, mgr2, reg.Get(testShardID), "non-empty manager must remain registered after stale Prepare failure")
}
