package broadcaster

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestAckCallbackRejectionSurvivesRecovery(t *testing.T) {
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	attempts := 0
	registry.RegisterDropCollectionV1AckCallback(func(context.Context, message.BroadcastResultDropCollectionMessageV1) error {
		attempts++
		if attempts == 1 {
			return merr.ErrServiceUnavailable
		}
		return registry.RejectAckCallback(merr.Wrap(merr.ErrServiceUnimplemented, "explicit test rejection"))
	})

	var persisted *streamingpb.BroadcastTask
	catalog := mock_metastore.NewMockStreamingCoordCataLog(t)
	catalog.EXPECT().SaveBroadcastTask(mock.Anything, uint64(1), mock.Anything).
		RunAndReturn(func(_ context.Context, _ uint64, task *streamingpb.BroadcastTask) error {
			persisted = proto.Clone(task).(*streamingpb.BroadcastTask)
			return nil
		}).Once()
	resource.InitForTest(resource.OptStreamingCatalog(catalog))

	s := newAckCallbackScheduler(mlog.With())
	rk := message.NewExclusiveCollectionNameResourceKey("db", "collection")
	metrics := newBroadcasterMetrics()
	task := newBroadcastTaskFromProto(createNewWaitAckBroadcastTaskFromMessage(
		createNewBroadcastMsg([]string{"v1"}, rk).WithBroadcastID(1),
		streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, []byte{1}), metrics, s)
	task.SetLogger(mlog.With())
	require.NoError(t, s.executeAckCallback(task, s.rkLocker.Lock(rk)))
	require.Equal(t, 2, attempts)
	require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, persisted.GetState())

	recovered := newBroadcastTaskFromProto(persisted, metrics, s)
	for _, entry := range []*broadcastTask{task, recovered} {
		result, err := entry.BlockUntilDone(t.Context())
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		require.ErrorContains(t, err, "explicit test rejection")
	}
}

func TestAckCallbackUnlocksAfterPersistenceBeforeGCHandoff(t *testing.T) {
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	registerDropCollectionNoopCallbacks()
	s := newAckCallbackScheduler(mlog.With())
	rk := message.NewExclusiveCollectionNameResourceKey("db", "collection")
	meta := mock_metastore.NewMockStreamingCoordCataLog(t)
	meta.EXPECT().SaveBroadcastTask(mock.Anything, uint64(1), mock.Anything).
		RunAndReturn(func(ctx context.Context, id uint64, task *streamingpb.BroadcastTask) error {
			assert.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, task.GetState())
			guards, err := s.rkLocker.FastLock(rk)
			if err == nil {
				guards.Unlock()
				t.Error("ACK resource lock was released before TOMBSTONE persistence")
			}
			return nil
		}).Once()
	resource.InitForTest(resource.OptStreamingCatalog(meta))
	task := newBroadcastTaskFromProto(createNewWaitAckBroadcastTaskFromMessage(
		createNewBroadcastMsg([]string{"v1"}, rk).WithBroadcastID(1),
		streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, []byte{1}), newBroadcasterMetrics(), s)
	task.SetLogger(mlog.With())
	guards := s.rkLocker.Lock(rk)

	// Hold the enqueue lock to verify the resource lock's lifetime independently
	// of whether GC handoff normally completes quickly.
	s.tombstoneScheduler.pendingMu.Lock()
	unlockPending := sync.OnceFunc(s.tombstoneScheduler.pendingMu.Unlock)
	var worker sync.WaitGroup
	defer func() {
		s.notifier.Cancel()
		unlockPending()
		worker.Wait()
	}()
	completed := make(chan error, 1)
	worker.Add(1)
	go func() {
		defer worker.Done()
		completed <- s.doAckCallback(task, guards)
	}()
	select {
	case <-s.triggerChan:
	case <-time.After(5 * time.Second):
		t.Fatal("ACK lock release waited for GC handoff")
	}
	nextGuards, err := s.rkLocker.FastLock(rk)
	require.NoError(t, err)
	nextGuards.Unlock()
	requireNoResult(t, completed, 10*time.Millisecond, "GC handoff should still be blocked")
	unlockPending()
	select {
	case err := <-completed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("ACK callback did not finish GC handoff")
	}
}

func TestAckCallbackCancellationDoesNotEnqueueTombstone(t *testing.T) {
	for _, phase := range []string{"waiting_for_ack", "retrying_callback", "persisting_tombstone"} {
		t.Run(phase, func(t *testing.T) {
			registry.ResetRegistration()
			t.Cleanup(registry.ResetRegistration)
			s := newAckCallbackScheduler(mlog.With())
			defer s.notifier.Cancel()
			meta := mock_metastore.NewMockStreamingCoordCataLog(t)
			bitmap := []byte{0}
			switch phase {
			case "waiting_for_ack":
				registerDropCollectionNoopCallbacks()
				s.notifier.Cancel()
			case "retrying_callback":
				bitmap[0] = 1
				registry.RegisterDropCollectionV1AckCallback(func(ctx context.Context, _ message.BroadcastResultDropCollectionMessageV1) error {
					s.notifier.Cancel()
					return ctx.Err()
				})
			case "persisting_tombstone":
				registerDropCollectionNoopCallbacks()
				bitmap[0] = 1
				meta.EXPECT().SaveBroadcastTask(mock.Anything, uint64(1), mock.Anything).
					RunAndReturn(func(ctx context.Context, id uint64, task *streamingpb.BroadcastTask) error {
						s.notifier.Cancel()
						return ctx.Err()
					}).Once()
			}
			resource.InitForTest(resource.OptStreamingCatalog(meta))
			rk := message.NewExclusiveCollectionNameResourceKey("db", "collection")
			task := newBroadcastTaskFromProto(createNewWaitAckBroadcastTaskFromMessage(
				createNewBroadcastMsg([]string{"v1"}, rk).WithBroadcastID(1),
				streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, bitmap), newBroadcasterMetrics(), s)
			task.SetLogger(mlog.With())
			require.ErrorIs(t, s.doAckCallback(task, s.rkLocker.Lock(rk)), context.Canceled)
			require.Zero(t, s.tombstoneScheduler.pending.Len())
			nextGuards, err := s.rkLocker.FastLock(rk)
			require.NoError(t, err)
			nextGuards.Unlock()
		})
	}
}

func registerDropCollectionNoopCallbacks() {
	registry.RegisterDropCollectionV1AckCallback(func(ctx context.Context, msg message.BroadcastResultDropCollectionMessageV1) error {
		return nil
	})
}
