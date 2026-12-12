package broadcaster

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func acquireForTest(t *testing.T, bm *broadcastTaskManager, keys ...message.ResourceKey) (Guard, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	return bm.AcquireResourceKeys(ctx, keys...)
}

func TestResourceAcquisitionConflictsAndDDLPrecedence(t *testing.T) {
	locker := newResourceKeyLocker()
	one, two := message.NewSharedCollectionNameResourceKey("db", "c1"), message.NewSharedCollectionNameResourceKey("db", "c2")
	exclusive := message.NewExclusiveCollectionNameResourceKey("db", "c1")
	prior, err := locker.acquire(t.Context(), localLock, exclusive)
	require.NoError(t, err)
	pending := locker.reserve([]message.ResourceKey{one, one})
	defer pending.Release()
	require.False(t, locker.canAcquire(pending))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, pending.Wait(ctx), context.Canceled)
	done := make(chan error, 1)
	go func() { done <- pending.Wait(t.Context()) }()
	select {
	case <-done:
		t.Fatal("DDL overtook an acquired guard")
	case <-time.After(10 * time.Millisecond):
	}
	prior.Release()
	prior.Release()
	require.NoError(t, <-done)
	require.True(t, locker.canAcquire(pending))
	timeout, stop := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer stop()
	_, err = locker.acquire(timeout, localLock, exclusive)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	shared, err := locker.acquire(t.Context(), localLock, one)
	require.NoError(t, err)
	disjoint, err := locker.acquire(t.Context(), localLock, two)
	require.NoError(t, err)
	disjoint.Release()
	shared.Release()
	pending.Release()
	pending.Release()
	require.Empty(t, locker.requests)
}

func TestResourceAcquireConflictsWithOrdinaryDDLLocks(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	bm := &broadcastTaskManager{ctx: ctx, lifetime: typeutil.NewLifetime(), resourceKeyLocker: newResourceKeyLocker()}
	key := message.NewExclusiveCollectionNameResourceKey("db", "coll")
	ddl := bm.resourceKeyLocker.Lock(key)
	_, err := bm.TryAcquireResourceKeys(t.Context(), key)
	require.ErrorIs(t, err, errFastLockFailed)
	require.Len(t, bm.resourceKeyLocker.requests, 1)
	_, err = acquireForTest(t, bm, key)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	ddl.Unlock()
	guard, err := bm.AcquireResourceKeys(t.Context(), key)
	require.NoError(t, err)
	_, err = bm.resourceKeyLocker.FastLock(key)
	require.ErrorIs(t, err, errFastLockFailed)
	done := make(chan *lockGuards, 1)
	go func() { done <- bm.resourceKeyLocker.Lock(key) }()
	require.Eventually(t, func() bool {
		a := bm.resourceKeyLocker
		a.mu.Lock()
		defer a.mu.Unlock()
		return len(a.requests) == 2
	}, time.Second, time.Millisecond)
	guard.Release()
	next := <-done
	_, err = acquireForTest(t, bm, key)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	next.Unlock()
	// An exclusive cluster guard conflicts with every DDL's shared cluster key.
	ddl = bm.resourceKeyLocker.Lock(message.NewSharedClusterResourceKey())
	_, err = acquireForTest(t, bm, message.NewExclusiveClusterResourceKey())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	ddl.Unlock()
	global, err := bm.TryAcquireResourceKeys(t.Context(), message.NewExclusiveClusterResourceKey())
	require.NoError(t, err)
	_, err = acquireForTest(t, bm, message.NewExclusiveCollectionNameResourceKey("db", "c2"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	global.Release()
}

func TestAcquireLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	bm := &broadcastTaskManager{ctx: ctx, lifetime: typeutil.NewLifetime(), resourceKeyLocker: newResourceKeyLocker()}
	canceled, c := context.WithCancel(t.Context())
	c()
	_, err := bm.AcquireResourceKeys(canceled)
	require.ErrorIs(t, err, context.Canceled)
	key := message.NewExclusiveCollectionNameResourceKey("db", "c1")
	guard, err := bm.AcquireResourceKeys(t.Context(), key)
	require.NoError(t, err)
	waiting := make(chan error, 1)
	go func() { _, e := bm.AcquireResourceKeys(t.Context(), key); waiting <- e }()
	cancel()
	require.ErrorIs(t, <-waiting, context.Canceled)
	done := make(chan struct{})
	go func() { bm.lifetime.SetState(typeutil.LifetimeStateStopped); bm.lifetime.Wait(); close(done) }()
	select {
	case <-done:
		t.Fatal("shutdown did not wait for guard")
	case <-time.After(10 * time.Millisecond):
	}
	guard.Release()
	guard.Release()
	<-done
	_, err = bm.AcquireResourceKeys(t.Context(), key)
	require.Error(t, err)
}

func TestResourceKeysExclusiveDominatesDuplicateShared(t *testing.T) {
	locker := newResourceKeyLocker()
	shared := message.NewSharedCollectionNameResourceKey("db", "c1")
	exclusive := message.NewExclusiveCollectionNameResourceKey("db", "c1")
	for _, keys := range [][]message.ResourceKey{{shared, exclusive}, {exclusive, shared}} {
		guard := locker.Lock(keys...)
		require.Equal(t, []message.ResourceKey{exclusive}, guard.ResourceKeys())
		guard.Unlock()
	}
}

func TestGCAssertionRestoredAndReleasedOnlyAfterDurableCompletion(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	key := message.NewSharedCollectionNameResourceKey("db", "c7")
	msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 7, SnapshotId: 42}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"v1"}, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().OverwriteBroadcastHeader(42, key, message.NewSharedClusterResourceKey())
	row := &streamingpb.BroadcastTask{Message: msg.IntoMessageProto(), State: streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED}
	bm := newBroadcastTaskManager([]*streamingpb.BroadcastTask{row})
	defer bm.Close()
	permit, err := acquireForTest(t, bm, message.NewExclusiveCollectionNameResourceKey("db", "c7"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, permit)
	task := bm.tasks[42]
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	patch := mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(context.Canceled).Build()
	t.Cleanup(func() { patch.UnPatch() })
	require.ErrorIs(t, task.MarkAckCallbackDone(canceled), context.Canceled)
	permit, err = acquireForTest(t, bm, message.NewExclusiveCollectionNameResourceKey("db", "c7"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, permit)
	patch.UnPatch()
	success := mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build()
	t.Cleanup(func() { success.UnPatch() })
	require.NoError(t, task.MarkAckCallbackDone(t.Context()))
	permit, err = acquireForTest(t, bm, message.NewExclusiveCollectionNameResourceKey("db", "c7"))
	require.NoError(t, err)
	require.NotNil(t, permit)
	permit.Release()
}

func TestReplicatedTaskInstallsAssertionBeforeAckOnce(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	key := message.NewSharedCollectionNameResourceKey("db", "c7")
	msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 7, SnapshotId: 42}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"v1"}).MustBuildBroadcast().OverwriteBroadcastHeader(42, key, message.NewSharedClusterResourceKey())
	bm := newBroadcastTaskManager(nil)
	defer bm.Close()
	prior, err := acquireForTest(t, bm, message.NewExclusiveCollectionNameResourceKey("db", "c7"))
	require.NoError(t, err)
	task, ok := bm.getOrCreateBroadcastTask(schemaTestAck(msg, "v1", 100))
	require.True(t, ok)
	permit, err := acquireForTest(t, bm, message.NewExclusiveCollectionNameResourceKey("db", "c7"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, permit)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, task.waitResourceAcquisition(canceled), context.Canceled)
	prior.Release()
	require.NoError(t, task.waitResourceAcquisition(t.Context()))
}

func TestTaskGuardsRetainResourcesWithoutReorderingCallbacks(t *testing.T) {
	r := newResourceKeyLocker()
	key := message.NewExclusiveCollectionNameResourceKey("db", "coll")
	first, second := r.reserve([]message.ResourceKey{key}), r.reserve([]message.ResourceKey{key})
	require.NoError(t, first.Wait(t.Context()))
	require.NoError(t, second.Wait(t.Context()))
	execution, err := r.FastLock(key)
	require.NoError(t, err, "CChannel scheduler decides which Task executes")
	execution.Release()
	first.Release()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	_, err = r.acquire(ctx, localLock, key)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Len(t, r.requests, 1, "cancel must withdraw only the local waiter")
	second.Release()
	g, err := r.acquire(t.Context(), localLock, key)
	require.NoError(t, err)
	g.Release()
	require.Empty(t, r.requests)
}
