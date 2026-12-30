package recovery

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

func newBroadcastAckMessageWith(t testing.TB, builder interface {
	MustBuildBroadcast() message.BroadcastMutableMessage
}, broadcastID, timeTick uint64, resourceKeys ...message.ResourceKey,
) message.ImmutableMessage {
	t.Helper()
	msgs := builder.MustBuildBroadcast().
		OverwriteBroadcastHeader(broadcastID, resourceKeys...).
		SplitIntoMutableMessage()
	require.Len(t, msgs, 1)
	return msgs[0].
		WithTimeTick(timeTick).
		WithLastConfirmed(walimplstest.NewTestMessageID(9)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(10))
}

func ackLaneMessage(t testing.TB, channel string, tick uint64, opts ...message.OptBuildBroadcast) message.ImmutableMessage {
	return newBroadcastAckMessageWith(t, message.NewCreateCollectionMessageBuilderV1().WithBroadcast([]string{channel}, opts...).WithHeader(&message.CreateCollectionMessageHeader{CollectionId: 1}).WithBody(&msgpb.CreateCollectionRequest{}), tick, tick)
}

func awaitAckEvent(t *testing.T, events <-chan uint64) uint64 {
	t.Helper()
	select {
	case event := <-events:
		return event
	case <-time.After(5 * time.Second):
		t.Fatal("ACK did not progress")
		return 0
	}
}

func TestBroadcastAckIndependentLanesDoNotOccupyNodeWorker(t *testing.T) {
	scheduler := nodescheduler.New(1)
	t.Cleanup(scheduler.Close)
	m := newBroadcastAckModule(moduleapi.Runtime{Scheduler: scheduler})
	release := make(chan struct{})
	events := make(chan uint64, 4)
	m.ack = func(ctx context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
		events <- msg.TimeTick()
		if msg.TimeTick() == 10 {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	t.Cleanup(m.Close)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	m.Accept(tracker.Track(ackLaneMessage(t, "p_1v0", 10)), nil)
	require.EqualValues(t, 10, awaitAckEvent(t, events))
	// Same shard waits; the control copy and another shard can proceed even
	// when the first shard's RPC is blocked. The physical WAL order is data first.
	m.Accept(tracker.Track(ackLaneMessage(t, "p_1v0", 20)), nil)
	m.Accept(tracker.Track(ackLaneMessage(t, funcutil.GetControlChannel("p"), 30)), nil)
	m.Accept(tracker.Track(ackLaneMessage(t, "p_2v0", 40)), nil)
	got := []uint64{awaitAckEvent(t, events), awaitAckEvent(t, events)}
	require.ElementsMatch(t, []uint64{30, 40}, got)
	ran := make(chan struct{})
	scheduler.Submit(ackProgressTask{ran})
	select {
	case <-ran:
	case <-time.After(time.Second):
		t.Fatal("ACK occupied the data worker")
	}
	close(release)
	require.EqualValues(t, 20, awaitAckEvent(t, events))
	require.Eventually(t, func() bool { return tracker.CompletedPoint().TimeTick == 40 }, time.Second, time.Millisecond)
}

type ackProgressTask struct{ done chan struct{} }

func (t ackProgressTask) Execute(context.Context) error { close(t.done); return nil }

func TestBroadcastAckOwnerReadinessPoisonAndClose(t *testing.T) {
	for _, poison := range []bool{false, true} {
		t.Run(map[bool]string{false: "ready", true: "poison"}[poison], func(t *testing.T) {
			b := &moduleapi.FlushBarrier{}
			m := newBroadcastAckModule(moduleapi.Runtime{FlushBarrier: b})
			t.Cleanup(m.Close)
			events := make(chan uint64, 3)
			m.ack = func(_ context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
				events <- msg.TimeTick()
				return nil
			}
			tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			b.BlockAfter("v1", 10, 10)
			owner := tracker.Track(ackLaneMessage(t, "v1", 10, message.OptBuildBroadcastAckBarrier()))
			consumer := owner.Clone()
			m.Accept(owner, nil)
			m.Accept(tracker.Track(ackLaneMessage(t, "v1", 20)), nil)
			m.Accept(tracker.Track(ackLaneMessage(t, "v2", 30)), nil)
			require.EqualValues(t, 30, awaitAckEvent(t, events))
			require.Zero(t, tracker.CompletedPoint().TimeTick)
			if poison {
				consumer.PoisonedRelease()
				m.Accept(tracker.Track(ackLaneMessage(t, "v2", 40)), nil)
				require.EqualValues(t, 40, awaitAckEvent(t, events))
				require.False(t, b.Allows("v1", 11))
				require.True(t, b.Allows("v2", 40))
				m.Close()
				require.Empty(t, events)
				require.Zero(t, tracker.CompletedPoint().TimeTick)
			} else {
				consumer.Release()
				require.EqualValues(t, 10, awaitAckEvent(t, events))
				require.EqualValues(t, 20, awaitAckEvent(t, events))
				require.Eventually(t, func() bool { return tracker.CompletedPoint().TimeTick == 30 }, time.Second, time.Millisecond)
			}
		})
	}
	m := newBroadcastAckModule(moduleapi.Runtime{})
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	owner := tracker.Track(ackLaneMessage(t, "v1", 10))
	consumer := owner.Clone()
	m.Accept(owner, nil)
	m.Close()
	consumer.Release()
	require.Zero(t, tracker.CompletedPoint().TimeTick)
}

func TestBroadcastAckRetryRetainsBarrierAndCancels(t *testing.T) {
	m := newBroadcastAckModule(moduleapi.Runtime{FlushBarrier: &moduleapi.FlushBarrier{}})
	t.Cleanup(m.Close)
	m.retryDelay = time.Millisecond
	events := make(chan uint64, 4)
	release := make(chan struct{})
	var attempts atomic.Int32
	m.ack = func(ctx context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
		events <- msg.TimeTick()
		if attempts.Add(1) == 1 {
			return merr.ErrServiceNotReady
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	m.runtime.FlushBarrier.BlockAfter("v1", 10, 10)
	m.Accept(tracker.Track(ackLaneMessage(t, "v1", 10, message.OptBuildBroadcastAckBarrier())), nil)
	awaitAckEvent(t, events)
	awaitAckEvent(t, events)
	require.False(t, m.runtime.FlushBarrier.Allows("v1", 11))
	require.True(t, m.runtime.FlushBarrier.Allows("v2", 11))
	require.Zero(t, tracker.CompletedPoint().TimeTick)
	close(release)
	require.Eventually(t, func() bool { return tracker.CompletedPoint().TimeTick == 10 }, time.Second, time.Millisecond)
	require.True(t, m.runtime.FlushBarrier.Allows("v1", 11))
	// An unfinished call canceled at close must not acknowledge or release its fence.
	m.Close()
	m = newBroadcastAckModule(moduleapi.Runtime{FlushBarrier: &moduleapi.FlushBarrier{}})
	m.ack = func(ctx context.Context, _ message.ImmutableMessage, _ *anypb.Any) error {
		events <- 20
		<-ctx.Done()
		return nil // A late success must leave the canceled task for replay.
	}
	m.runtime.FlushBarrier.BlockAfter("v1", 20, 20)
	m.Accept(tracker.Track(ackLaneMessage(t, "v1", 20, message.OptBuildBroadcastAckBarrier())), nil)
	awaitAckEvent(t, events)
	m.Close()
	require.False(t, m.runtime.FlushBarrier.Allows("v1", 21))
	require.EqualValues(t, 10, tracker.CompletedPoint().TimeTick)
}

func TestBroadcastAckShardConflict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newBroadcastAckModule(moduleapi.Runtime{})
		defer m.Close()
		events := make(chan uint64, 8)
		m.ack = func(_ context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
			events <- msg.TimeTick()
			return nil
		}
		control := funcutil.GetControlChannel("p")
		first := message.NewOwnedImmutableMessage(ackLaneMessage(t, "v1", 1), nil)
		hold := first.Clone()
		m.Accept(first, nil)
		for i, ch := range []string{"v1", "v2", control} {
			m.Accept(message.NewOwnedImmutableMessage(ackLaneMessage(t, ch, uint64(i+2)), nil), nil)
		}
		flush := newBroadcastAckMessageWith(t, message.NewFlushAllMessageBuilderV2().
			WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).
			WithClusterLevelBroadcast(message.ClusterChannels{Channels: []string{"p"}, ControlChannel: control}), 5, 5)
		m.Accept(message.NewOwnedImmutableMessage(flush, nil), nil)
		m.Accept(message.NewOwnedImmutableMessage(ackLaneMessage(t, control, 6), nil), nil)
		synctest.Wait()
		require.Len(t, events, 2)
		require.ElementsMatch(t, []uint64{3, 4}, []uint64{<-events, <-events})
		hold.Release()
		synctest.Wait()
		require.Len(t, events, 4)
		require.Equal(t, []uint64{1, 2, 5, 6}, []uint64{<-events, <-events, <-events, <-events})
		require.Empty(t, m.lanes)
		require.Nil(t, m.allList.front)
	})
}

func TestBroadcastAckLegacyImport(t *testing.T) {
	var calls atomic.Int32
	patch := mockey.Mock(commitLegacyImportVChannel).To(func(_ context.Context, req *datapb.HandleCommitVchannelRequest) error {
		if req.GetJobId() != 42 || req.GetCommitTimestamp() != 100 {
			return merr.ErrDataIntegrity
		}
		if calls.Add(1) == 1 {
			return retry.Unrecoverable(merr.ErrServiceNotReady)
		}
		return nil
	}).Build()
	defer patch.UnPatch()
	m := newBroadcastAckModule(moduleapi.Runtime{})
	t.Cleanup(m.Close)
	m.retryDelay = time.Millisecond
	m.ack = func(context.Context, message.ImmutableMessage, *anypb.Any) error { return nil }
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	msg := newBroadcastAckMessageWith(t, message.NewCommitImportMessageBuilderV2().WithHeader(&message.CommitImportMessageHeader{JobId: 42}).WithBody(&message.CommitImportMessageBody{}).WithBroadcast([]string{"v1"}), 1, 100)
	m.Accept(tracker.Track(msg), nil)
	require.Eventually(t, func() bool { return tracker.CompletedPoint().TimeTick == 100 }, time.Second, time.Millisecond)
	require.EqualValues(t, 2, calls.Load())
	for _, tc := range []struct {
		channel     string
		coordinator bool
	}{{"v1", true}, {funcutil.GetControlChannel("p"), false}} {
		msg := newBroadcastAckMessageWith(t, message.NewCommitImportMessageBuilderV2().WithHeader(&message.CommitImportMessageHeader{JobId: 42, CommitByCoordinator: tc.coordinator}).WithBody(&message.CommitImportMessageBody{}).WithBroadcast([]string{tc.channel}), 1, 100)
		require.NoError(t, ackLegacyCommitImport(t.Context(), msg))
	}
	require.EqualValues(t, 2, calls.Load())
}

func TestBroadcastAckNonBroadcast(t *testing.T) {
	m := newBroadcastAckModule(moduleapi.Runtime{})
	defer m.Close()
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	msg := message.CreateTestTimeTickSyncMessage(t, 1, 20, walimplstest.NewTestMessageID(10)).IntoImmutableMessage(walimplstest.NewTestMessageID(11))
	m.Accept(tracker.Track(msg), nil)
	require.EqualValues(t, 20, tracker.CompletedPoint().TimeTick)
}

func TestDropThenEmptyManualFlushPreservesShardOrderAcrossRename(t *testing.T) {
	m := newBroadcastAckModule(moduleapi.Runtime{})
	t.Cleanup(m.Close)
	events := make(chan uint64, 3)
	m.ack = func(_ context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
		events <- msg.TimeTick()
		return nil
	}
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	drop := newBroadcastAckMessageWith(t, message.NewDropCollectionMessageBuilderV1().
		WithHeader(&message.DropCollectionMessageHeader{CollectionId: 1}).WithBody(&msgpb.DropCollectionRequest{}).
		WithBroadcast([]string{"v1"}), 1, 10, message.NewExclusiveCollectionNameResourceKey("db", "old"))
	flush := newBroadcastAckMessageWith(t, message.NewManualFlushMessageBuilderV2().WithUnreplicable().
		WithHeader(&message.ManualFlushMessageHeader{CollectionId: 1}).WithBody(&message.ManualFlushMessageBody{}).
		WithBroadcast([]string{"v1"}, message.OptBuildBroadcastAckSyncUp()), 2, 20, message.NewExclusiveCollectionNameResourceKey("db", "new"))
	owner := tracker.Track(drop)
	consumer := owner.Clone()
	m.Accept(owner, nil)
	m.Accept(tracker.Track(flush), nil)
	// An independent ACK proves the dispatcher has examined the blocked flush.
	m.Accept(tracker.Track(ackLaneMessage(t, "v2", 30)), nil)
	require.EqualValues(t, 30, awaitAckEvent(t, events))
	consumer.Release()
	require.EqualValues(t, 10, awaitAckEvent(t, events))
	require.EqualValues(t, 20, awaitAckEvent(t, events))
}

func TestPChannelAckOrdersControlAndBusinessLanes(t *testing.T) {
	barrier := &moduleapi.FlushBarrier{}
	m := newBroadcastAckModule(moduleapi.Runtime{FlushBarrier: barrier})
	t.Cleanup(m.Close)
	events := make(chan uint64, 4)
	m.ack = func(_ context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
		events <- msg.TimeTick()
		return nil
	}
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	control := funcutil.GetControlChannel("p")
	first := tracker.Track(ackLaneMessage(t, control, 10))
	predecessor := first.Clone()
	m.Accept(first, nil)
	wide := newBroadcastAckMessageWith(t, message.NewFlushAllMessageBuilderV2().
		WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).
		WithClusterLevelBroadcast(message.ClusterChannels{Channels: []string{"p"}, ControlChannel: control}, message.OptBuildBroadcastAckBarrier()), 2, 20)
	barrier.BlockPChannelAfter(20, 20)
	m.Accept(tracker.Track(wide), nil)
	m.Accept(tracker.Track(ackLaneMessage(t, "p_1v0", 30)), nil)
	m.Accept(tracker.Track(ackLaneMessage(t, control, 40)), nil)
	m.dispatchReadyTasks()
	require.Empty(t, events)
	require.False(t, barrier.Allows("p_1v0", 30))
	predecessor.Release()
	require.EqualValues(t, 10, awaitAckEvent(t, events))
	require.EqualValues(t, 20, awaitAckEvent(t, events))
	require.ElementsMatch(t, []uint64{30, 40}, []uint64{awaitAckEvent(t, events), awaitAckEvent(t, events)})
	require.True(t, barrier.Allows("p_1v0", 30))
}

func TestForcePromoteObservesReplicatedDDLAndOrdersLaterAcks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		barrier := &moduleapi.FlushBarrier{}
		m := newBroadcastAckModule(moduleapi.Runtime{FlushBarrier: barrier})
		defer m.Close()
		m.retryDelay = time.Millisecond
		tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
		events := make(chan uint64, 3)
		promoted := make(chan struct{})
		var attempts atomic.Int32
		observations := make(chan uint64, 2)
		m.observe = func(_ context.Context, msgs ...message.ImmutableMessage) error {
			observations <- msgs[0].TimeTick()
			if len(observations) == 1 {
				return merr.ErrServiceNotReady
			}
			return nil
		}
		m.ack = func(ctx context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
			if msg.TimeTick() == 10 && attempts.Add(1) == 1 {
				return merr.ErrServiceNotReady
			}
			events <- msg.TimeTick()
			if msg.TimeTick() == 20 {
				select {
				case <-promoted:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}
		barrier.BlockAfter("p_1v0", 10, 10)
		ddl := message.NewCreateCollectionMessageBuilderV1().
			WithHeader(&message.CreateCollectionMessageHeader{CollectionId: 1}).
			WithBody(&msgpb.CreateCollectionRequest{}).
			WithBroadcast([]string{"p_1v0"}, message.OptBuildBroadcastAckBarrier()).
			MustBuildBroadcast().WithBroadcastID(1).SplitIntoMutableMessage()[0].
			WithReplicateHeader(&message.ReplicateHeader{
				ClusterID: "source", MessageID: walimplstest.NewTestMessageID(2),
				LastConfirmedMessageID: walimplstest.NewTestMessageID(1), TimeTick: 5,
			}).WithTimeTick(10).WithLastConfirmed(walimplstest.NewTestMessageID(9)).
			IntoImmutableMessage(walimplstest.NewTestMessageID(10))
		owner := tracker.Track(ddl)
		retained := owner.Clone()
		m.Accept(owner, nil)

		promote := newBroadcastAckMessageWith(t, message.NewAlterReplicateConfigMessageBuilderV2().
			WithHeader(&message.AlterReplicateConfigMessageHeader{ForcePromote: true}).
			WithBody(&message.AlterReplicateConfigMessageBody{}).
			WithClusterLevelBroadcast(message.ClusterChannels{Channels: []string{"p"}, ControlChannel: funcutil.GetControlChannel("p")}, message.OptBuildBroadcastAckSyncUp()), 2, 20)
		m.Accept(tracker.Track(promote), nil)
		m.Accept(tracker.Track(ackLaneMessage(t, "p_2v0", 30)), nil)
		synctest.Wait()
		require.Len(t, observations, 1)
		require.Empty(t, events, "failed observation must block promotion")
		require.EqualValues(t, 20, awaitAckEvent(t, events))
		require.EqualValues(t, 10, <-observations)
		require.EqualValues(t, 10, <-observations)
		retained.Release()
		synctest.Wait()
		require.EqualValues(t, 1, attempts.Load())
		require.Empty(t, events, "later copies must wait for promotion ACK")
		require.False(t, barrier.Allows("p_1v0", 30))
		close(promoted)
		synctest.Wait()
		require.EqualValues(t, 30, awaitAckEvent(t, events))
		require.False(t, barrier.Allows("p_1v0", 30))
		require.EqualValues(t, 10, awaitAckEvent(t, events))
		synctest.Wait()
		require.True(t, barrier.Allows("p_1v0", 30))
		require.EqualValues(t, 30, tracker.CompletedPoint().TimeTick)
	})
}

func TestBroadcastAckStagedRetryOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		barrier := &moduleapi.FlushBarrier{}
		m := newBroadcastAckModule(moduleapi.Runtime{FlushBarrier: barrier})
		defer m.Close()
		m.setStaging(true)
		m.retryDelay = time.Millisecond
		tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
		calls := make(chan uint64, 8)
		var attempts int
		m.ack = func(_ context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
			calls <- msg.TimeTick()
			attempts++
			switch attempts {
			case 1:
				return merr.WrapErrParameterInvalidMsg("invalid ACK response")
			case 2:
				return retry.Unrecoverable(merr.ErrServiceNotReady)
			}
			return nil
		}
		barrier.BlockAfter("v1", 10, 10)
		m.Accept(tracker.Track(ackLaneMessage(t, "v1", 10, message.OptBuildBroadcastAckBarrier())), nil)
		m.Accept(tracker.Track(ackLaneMessage(t, "v1", 20)), nil)
		synctest.Wait()
		require.Empty(t, calls)
		require.False(t, barrier.Allows("v1", 20))
		m.setStaging(false)
		synctest.Wait()
		require.EqualValues(t, 10, awaitAckEvent(t, calls))
		require.False(t, barrier.Allows("v1", 20))
		require.Zero(t, tracker.CompletedPoint().TimeTick)
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, []uint64{10, 10, 20}, []uint64{awaitAckEvent(t, calls), awaitAckEvent(t, calls), awaitAckEvent(t, calls)})
		require.Empty(t, calls)
		require.EqualValues(t, 20, tracker.CompletedPoint().TimeTick)
		require.True(t, barrier.Allows("v1", 20))
	})
}

func TestBroadcastAckPersistenceDrain(t *testing.T) {
	for _, outcome := range []string{"success", "retry", "forced late success"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gate := replica.NewPersistenceAdmission(t.Context())
				barrier := &moduleapi.FlushBarrier{}
				m := newBroadcastAckModule(moduleapi.Runtime{FlushBarrier: barrier})
				defer m.Close()
				m.setAdmission(gate)
				m.retryDelay = time.Millisecond
				tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
				calls := make(chan context.Context, 4)
				reply := make(chan struct{})
				finish := sync.OnceFunc(func() { close(reply) })
				defer finish()
				m.ack = func(ctx context.Context, _ message.ImmutableMessage, _ *anypb.Any) error {
					calls <- ctx
					<-reply
					if outcome == "retry" {
						return merr.ErrServiceNotReady
					}
					return nil
				}
				barrier.BlockAfter("v1", 10, 10)
				m.Accept(tracker.Track(ackLaneMessage(t, "v1", 10, message.OptBuildBroadcastAckBarrier())), nil)
				synctest.Wait()
				require.Len(t, calls, 1)
				runCtx := <-calls

				drained := make(chan error, 1)
				go func() { drained <- gate.Drain(t.Context(), time.Second) }()
				synctest.Wait()
				require.Empty(t, drained)
				if outcome == "forced late success" {
					time.Sleep(2 * time.Second)
					synctest.Wait()
					require.ErrorIs(t, runCtx.Err(), context.Canceled)
					require.Empty(t, drained)
				}
				finish()
				err := <-drained
				if outcome == "forced late success" {
					require.True(t, status.IsHandoffForced(err))
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, outcome == "success", barrier.Allows("v1", 11))
				if outcome == "success" {
					require.EqualValues(t, 10, tracker.CompletedPoint().TimeTick)
				} else {
					require.Zero(t, tracker.CompletedPoint().TimeTick)
				}

				barrier.BlockAfter("v2", 20, 20)
				m.Accept(tracker.Track(ackLaneMessage(t, "v2", 20, message.OptBuildBroadcastAckBarrier())), nil)
				time.Sleep(time.Second)
				synctest.Wait()
				require.Empty(t, calls)
				require.False(t, barrier.Allows("v2", 21))
			})
		})
	}
}

func TestForcePromoteObservationOrderAndShutdown(t *testing.T) {
	for _, mode := range []string{"replay", "poison", "poison_before_exclusive", "close", "drain"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fence := &moduleapi.FlushBarrier{}
				m := newBroadcastAckModule(moduleapi.Runtime{FlushBarrier: fence})
				defer m.Close()
				gate := replica.NewPersistenceAdmission(t.Context())
				m.setAdmission(gate)
				tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
				events := make(chan uint64, 12)
				m.observe = func(ctx context.Context, msgs ...message.ImmutableMessage) error {
					for _, msg := range msgs {
						events <- msg.TimeTick()
					}
					if mode == "close" || mode == "drain" {
						<-ctx.Done()
					}
					return nil // Even a late success must leave the promotion for replay.
				}
				m.ack = func(ctx context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
					events <- 100 + msg.TimeTick()
					return nil
				}
				replicate := func(tt int64) message.ImmutableMessage {
					id := walimplstest.NewTestMessageID(tt)
					return message.NewCreateSnapshotMessageBuilderV2().
						WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 1}).
						WithBody(&message.CreateSnapshotMessageBody{}).
						WithBroadcast([]string{"p_1v0"}, message.OptBuildBroadcastAckBarrier()).
						MustBuildBroadcast().WithBroadcastID(uint64(tt)).SplitIntoMutableMessage()[0].
						WithReplicateHeader(&message.ReplicateHeader{ClusterID: "source", MessageID: id, LastConfirmedMessageID: id}).
						WithTimeTick(uint64(tt)).WithLastConfirmed(id).IntoImmutableMessage(id)
				}
				fence.BlockAfter("p_1v0", 10, 10)
				first := tracker.Track(replicate(10))
				retained := first.Clone()
				if mode == "poison_before_exclusive" {
					first.Clone().PoisonedRelease()
				}
				m.Accept(first, nil)
				if mode == "poison" {
					retained.PoisonedRelease()
				}
				m.Accept(tracker.Track(replicate(20)), nil)
				channels := message.ClusterChannels{Channels: []string{"p"}, ControlChannel: funcutil.GetControlChannel("p")}
				flush := newBroadcastAckMessageWith(t, message.NewFlushAllMessageBuilderV2().
					WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).
					WithClusterLevelBroadcast(channels, message.OptBuildBroadcastAckSyncUp()), 30, 30)
				m.Accept(tracker.Track(flush), nil)
				m.Accept(tracker.Track(ackLaneMessage(t, "p_2v0", 35)), nil)
				for _, tt := range []uint64{40, 50} {
					promote := newBroadcastAckMessageWith(t, message.NewAlterReplicateConfigMessageBuilderV2().
						WithHeader(&message.AlterReplicateConfigMessageHeader{ForcePromote: true, Ignore: tt == 40}).
						WithBody(&message.AlterReplicateConfigMessageBody{}).
						WithClusterLevelBroadcast(channels, message.OptBuildBroadcastAckSyncUp()), tt, tt)
					m.Accept(tracker.Track(promote), nil)
				}
				synctest.Wait()
				switch mode {
				case "replay":
					require.Len(t, events, 3)
					require.Equal(t, []uint64{10, 20, 150}, []uint64{<-events, <-events, <-events})
					require.False(t, fence.Allows("p_1v0", 60))
					// The replayed FlushAll gates all ordinary lanes even after
					// the promotion has been unlinked.
					require.Nil(t, m.forcePromoteList.front)
					require.EqualValues(t, 30, m.pchannelWideList.front.msg.TimeTick())
					require.EqualValues(t, 40, m.allList.back.msg.TimeTick())
					m.Accept(tracker.Track(ackLaneMessage(t, "p_3v0", 60)), nil)
					m.Accept(tracker.Track(ackLaneMessage(t, "p_2v0", 70)), nil)
					synctest.Wait()
					require.Empty(t, events)
					require.False(t, fence.Allows("p_1v0", 60))
					retained.Release()
					synctest.Wait()
					require.Len(t, events, 7)
					require.Equal(t, []uint64{110, 120, 130, 135}, []uint64{<-events, <-events, <-events, <-events})
					require.EqualValues(t, 140, <-events)
					require.ElementsMatch(t, []uint64{160, 170}, []uint64{<-events, <-events})
					require.True(t, fence.Allows("p_1v0", 60))
					require.EqualValues(t, 70, tracker.CompletedPoint().TimeTick)
					return
				case "poison_before_exclusive":
					firstTask := m.allList.front
					require.False(t, firstTask.exclusive.Load())
					require.Empty(t, events)
					retained.Release()
					synctest.Wait()
					require.Same(t, firstTask, m.allList.front)
					require.Same(t, firstTask, m.replicatedList.front)
					require.Same(t, firstTask, m.lanes["p_1v0"].front)
					require.True(t, firstTask.poisoned)
					require.Nil(t, firstTask.msg)
				case "poison":
					require.Empty(t, events)
				case "close", "drain":
					require.Len(t, events, 2)
					require.Equal(t, []uint64{10, 20}, []uint64{<-events, <-events})
					if mode == "drain" {
						require.True(t, status.IsHandoffForced(gate.Drain(t.Context(), time.Second)))
					}
					m.Close()
					retained.Release()
				}
				require.Empty(t, events)
				require.Zero(t, tracker.CompletedPoint().TimeTick)
				require.False(t, fence.Allows("p_1v0", 60))
			})
		})
	}
}

func promotionAckMessage(t *testing.T, id uint64) message.ImmutableMessage {
	t.Helper()
	channels := message.ClusterChannels{Channels: []string{"p"}, ControlChannel: funcutil.GetControlChannel("p")}
	return newBroadcastAckMessageWith(t, message.NewAlterReplicateConfigMessageBuilderV2().
		WithHeader(&message.AlterReplicateConfigMessageHeader{ForcePromote: true}).
		WithBody(&message.AlterReplicateConfigMessageBody{}).
		WithClusterLevelBroadcast(channels, message.OptBuildBroadcastAckSyncUp()), id, id)
}

func TestForcePromoteSerializesConsecutivePromotions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newBroadcastAckModule(moduleapi.Runtime{})
		defer m.Close()
		events := make(chan uint64, 3)
		m.ack = func(_ context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
			events <- msg.TimeTick()
			return nil
		}
		tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
		first := tracker.Track(promotionAckMessage(t, 10))
		retained := first.Clone()
		m.Accept(first, nil)
		m.Accept(tracker.Track(promotionAckMessage(t, 20)), nil)
		old := promotionAckMessage(t, 30)
		wire := old.IntoImmutableMessageProto()
		wire.Properties["_v"] = message.VersionV1.String()
		m.Accept(tracker.Track(message.NewImmutableMesasge(old.MessageID(), wire.Payload, wire.Properties)), nil)
		synctest.Wait()
		require.Empty(t, events)
		require.False(t, m.allList.back.isForcePromote)
		retained.Release()
		synctest.Wait()
		require.Len(t, events, 3)
		require.Equal(t, []uint64{10, 20, 30}, []uint64{<-events, <-events, <-events})
	})
}

func replicatedPartitionCopy(tt int64, channel string, name string) message.ImmutableMessage {
	id := walimplstest.NewTestMessageID(tt)
	return message.NewCreatePartitionMessageBuilderV1().
		WithHeader(&message.CreatePartitionMessageHeader{CollectionId: 1}).
		WithBody(&msgpb.CreatePartitionRequest{PartitionName: name}).WithBroadcast([]string{channel}).
		MustBuildBroadcast().WithBroadcastID(uint64(tt)).SplitIntoMutableMessage()[0].
		WithReplicateHeader(&message.ReplicateHeader{ClusterID: "primary", MessageID: id, LastConfirmedMessageID: id}).
		WithTimeTick(uint64(tt)).WithLastConfirmed(id).IntoImmutableMessage(id)
}

func TestForcePromoteObservationRetainsInFlightOwners(t *testing.T) {
	for _, outcome := range []string{"success", "error", "cancel"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newBroadcastAckModule(moduleapi.Runtime{})
				defer m.Close()
				consuming := make(chan struct{}, 2)
				observing := make(chan []message.ImmutableMessage, 1)
				allowAck, allowObservation := make(chan struct{}), make(chan struct{})
				finalized := make(chan int, 2)
				promoted := make(chan struct{}, 1)
				m.observe = func(ctx context.Context, msgs ...message.ImmutableMessage) error {
					observing <- msgs
					select {
					case <-allowObservation:
						if outcome == "error" {
							return merr.ErrServiceUnavailable
						}
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				m.ack = func(ctx context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
					if msg.TimeTick() == 30 {
						promoted <- struct{}{}
						return nil
					}
					consuming <- struct{}{}
					select {
					case <-allowAck:
					case <-ctx.Done():
					}
					return ctx.Err()
				}
				for i, ch := range []string{"p_1v0", "p_2v0"} {
					part := replicatedPartitionCopy(int64(i+1)*10, ch, "")
					m.Accept(message.NewOwnedImmutableMessage(part, func() { finalized <- i }), nil)
				}
				<-consuming
				<-consuming
				m.Accept(message.NewOwnedImmutableMessage(promotionAckMessage(t, 30), nil), nil)
				batch := <-observing
				require.Len(t, batch, 2)
				require.Equal(t, []uint64{10, 20}, []uint64{batch[0].TimeTick(), batch[1].TimeTick()})
				close(allowAck)
				synctest.Wait()
				require.Same(t, m.forcePromoteList.front, m.allList.front)
				require.Same(t, m.allList.front, m.allList.back)
				require.Nil(t, m.replicatedList.front)
				require.Empty(t, finalized, "both copies must remain pinned during Observe")
				if outcome == "cancel" {
					m.Close()
				} else {
					close(allowObservation)
				}
				synctest.Wait()
				require.Len(t, finalized, 2, "all guards must be released before retry backoff")
				require.ElementsMatch(t, []int{0, 1}, []int{<-finalized, <-finalized})
				if outcome == "error" {
					require.Empty(t, promoted)
					time.Sleep(time.Second)
					synctest.Wait()
					require.Empty(t, observing, "completed copies must be skipped on retry")
				}
				require.Equal(t, outcome != "cancel", len(promoted) == 1)
			})
		})
	}
}

func TestForcePromoteObserveChunkRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newBroadcastAckModule(moduleapi.Runtime{})
		defer m.Close()
		var batches [][]uint64
		var acks int
		m.observe = func(_ context.Context, msgs ...message.ImmutableMessage) error {
			var ticks []uint64
			for _, msg := range msgs {
				ticks = append(ticks, msg.TimeTick())
			}
			batches = append(batches, ticks)
			if len(batches) == 2 {
				return merr.ErrServiceUnavailable
			}
			return nil
		}
		m.ack = func(_ context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
			acks++
			if acks == 1 {
				return merr.ErrServiceUnavailable
			}
			return nil
		}
		large := strings.Repeat("a", maxObserveBatchBytes/2)
		for i, name := range []string{large, "", large, "", large} {
			msg := replicatedPartitionCopy(int64(i+1), "p_1v0", name)
			owner := message.NewOwnedImmutableMessage(msg, nil)
			defer owner.Clone().Release()
			m.Accept(owner, nil)
		}
		done := make(chan struct{})
		m.Accept(message.NewOwnedImmutableMessage(promotionAckMessage(t, 6), func() { close(done) }), nil)
		<-done
		require.Equal(t, [][]uint64{{1, 2}, {3, 4}, {3, 4}, {5}}, batches)
		require.Equal(t, 2, acks)
	})
}

func TestForcePromoteReleasesPartialBatchOnPoison(t *testing.T) {
	m := newBroadcastAckModule(moduleapi.Runtime{})
	defer m.Close()
	m.observe = func(context.Context, ...message.ImmutableMessage) error {
		t.Fatal("a partially collected batch must not be sent")
		return nil
	}
	m.ack = func(context.Context, message.ImmutableMessage, *anypb.Any) error {
		t.Fatal("a poisoned predecessor must block promotion")
		return nil
	}
	var pending []pendingObservation
	finalized := 0
	for i := int64(1); i <= 3; i++ {
		msg := replicatedPartitionCopy(i, "p_1v0", "")
		owner := message.NewOwnedImmutableMessage(msg, func() { finalized++ })
		pending = append(pending, pendingObservation{task: &broadcastAckTask{owner: owner}, msg: msg})
	}
	// Poison after the dispatch snapshot, before collecting the last guard.
	pending[2].task.owner.Clone().PoisonedRelease()
	promotion := &broadcastAckTask{module: m, msg: promotionAckMessage(t, 4)}
	promotion.execute(t.Context(), pending)
	for _, entry := range pending {
		entry.task.owner.Release()
	}
	require.Equal(t, 3, finalized)
}

func TestForcePromoteStopsWhenPredecessorPoisonedAfterDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newBroadcastAckModule(moduleapi.Runtime{})
		defer m.Close()
		firstObserved := make(chan struct{})
		allowFirst := make(chan struct{})
		promoted := make(chan struct{}, 1)
		m.observe = func(ctx context.Context, msgs ...message.ImmutableMessage) error {
			close(firstObserved)
			select {
			case <-allowFirst:
			case <-ctx.Done():
			}
			return ctx.Err()
		}
		m.ack = func(ctx context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
			if msg.TimeTick() == 30 {
				promoted <- struct{}{}
			}
			return nil
		}
		finalized := make(chan struct{}, 2)
		first := message.NewOwnedImmutableMessage(replicatedPartitionCopy(10, "p_1v0", ""), func() { finalized <- struct{}{} })
		firstHold := first.Clone()
		second := message.NewOwnedImmutableMessage(replicatedPartitionCopy(20, "p_1v0", ""), func() { finalized <- struct{}{} })
		secondHold := second.Clone()
		m.Accept(first, nil)
		m.Accept(second, nil)
		m.Accept(message.NewOwnedImmutableMessage(promotionAckMessage(t, 30), nil), nil)
		<-firstObserved
		secondHold.PoisonedRelease()
		close(allowFirst)
		firstHold.Release()
		synctest.Wait()
		require.Len(t, finalized, 2)
		require.Empty(t, promoted, "promotion must not ACK past a predecessor poisoned after dispatch")
	})
}

func TestForcePromoteRechecksPredecessorsPoisonedBeforeConsumingAck(t *testing.T) {
	for _, mode := range []string{"observed_on_ack_retry", "non_replicated_after_dispatch"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newBroadcastAckModule(moduleapi.Runtime{})
				m.retryDelay = time.Millisecond
				defer m.Close()

				ackEntered := make(chan struct{})
				allowRetry := make(chan struct{})
				ackCalls := 0
				m.observe = func(_ context.Context, _ ...message.ImmutableMessage) error {
					return nil
				}
				m.ack = func(ctx context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
					if msg.TimeTick() != 30 {
						return nil
					}
					ackCalls++
					if ackCalls == 1 {
						close(ackEntered)
						select {
						case <-allowRetry:
						case <-ctx.Done():
							return ctx.Err()
						}
						return merr.ErrServiceUnavailable
					}
					return nil
				}

				var pred message.OwnedImmutableMessage
				if mode == "observed_on_ack_retry" {
					pred = message.NewOwnedImmutableMessage(replicatedPartitionCopy(10, "p_1v0", ""), nil)
				} else {
					pred = message.NewOwnedImmutableMessage(ackLaneMessage(t, "p_1v0", 10), nil)
				}
				predHold := pred.Clone()
				m.Accept(pred, nil)
				m.Accept(message.NewOwnedImmutableMessage(promotionAckMessage(t, 30), nil), nil)

				<-ackEntered
				predHold.PoisonedRelease()
				close(allowRetry)
				synctest.Wait()
				time.Sleep(2 * m.retryDelay)
				synctest.Wait()

				require.Equal(t, 1, ackCalls, "promotion must not retry consuming ACK after predecessor is poisoned")
				require.False(t, m.allList.back.completed)
			})
		})
	}
}

func TestBroadcastAckPromotionGateScope(t *testing.T) {
	for _, wide := range []bool{false, true} {
		t.Run(fmt.Sprintf("wide=%t", wide), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newBroadcastAckModule(moduleapi.Runtime{})
				defer m.Close()
				m.setStaging(true)
				events := make(chan uint64, 4)
				resume := make(chan struct{})
				m.ack = func(ctx context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
					events <- msg.TimeTick()
					if msg.TimeTick() == 2 {
						select {
						case <-resume:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					return nil
				}
				control := funcutil.GetControlChannel("p")
				first := message.NewOwnedImmutableMessage(ackLaneMessage(t, control, 1), nil)
				hold := first.Clone()
				m.Accept(first, nil)
				promotion := promotionAckMessage(t, 2)
				if !wide {
					promotion = newBroadcastAckMessageWith(t, message.NewAlterReplicateConfigMessageBuilderV2().
						WithHeader(&message.AlterReplicateConfigMessageHeader{ForcePromote: true}).
						WithBody(&message.AlterReplicateConfigMessageBody{}).
						WithBroadcast([]string{control}), 2, 2)
				}
				m.Accept(message.NewOwnedImmutableMessage(promotion, nil), nil)
				m.Accept(message.NewOwnedImmutableMessage(ackLaneMessage(t, control, 3), nil), nil)
				m.Accept(message.NewOwnedImmutableMessage(ackLaneMessage(t, "p_1v0", 4), nil), nil)
				m.setStaging(false)
				synctest.Wait()
				if wide {
					require.Len(t, events, 1)
					require.EqualValues(t, 2, <-events)
					require.Same(t, m.forcePromoteList.front, m.pchannelWideList.front)
				} else {
					require.Len(t, events, 2)
					require.ElementsMatch(t, []uint64{2, 4}, []uint64{<-events, <-events})
					require.Nil(t, m.pchannelWideList.front)
				}
				close(resume)
				synctest.Wait()
				require.Nil(t, m.forcePromoteList.front)
				if wide {
					require.Len(t, events, 1)
					require.EqualValues(t, 4, <-events)
				}
				require.Empty(t, events, "removing the promotion must preserve its lane predecessor")
				hold.Release()
				synctest.Wait()
				require.Len(t, events, 2)
				require.Equal(t, []uint64{1, 3}, []uint64{<-events, <-events})
				require.Empty(t, m.lanes)
				require.Nil(t, m.allList.front)
			})
		})
	}
}

func TestBroadcastAckPromotionUnblocksFlushAll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const lanes = 16
		m := newBroadcastAckModule(moduleapi.Runtime{})
		defer m.Close()
		m.setStaging(true)
		events := make(chan uint64, lanes+2)
		m.ack = func(_ context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
			events <- msg.TimeTick()
			return nil
		}
		m.observe = func(context.Context, ...message.ImmutableMessage) error {
			t.Error("promotion must not observe replicated copies behind it")
			return nil
		}
		control := funcutil.GetControlChannel("p")
		promotion := newBroadcastAckMessageWith(t, message.NewAlterReplicateConfigMessageBuilderV2().
			WithHeader(&message.AlterReplicateConfigMessageHeader{ForcePromote: true}).
			WithBody(&message.AlterReplicateConfigMessageBody{}).
			WithBroadcast([]string{control}), 1, 1)
		first := message.NewOwnedImmutableMessage(promotion, nil)
		hold := first.Clone()
		m.Accept(first, nil)
		flush := newBroadcastAckMessageWith(t, message.NewFlushAllMessageBuilderV2().
			WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).
			WithClusterLevelBroadcast(message.ClusterChannels{Channels: []string{"p"}, ControlChannel: control}), 2, 2)
		m.Accept(message.NewOwnedImmutableMessage(flush, nil), nil)
		for i := range lanes {
			copyMsg := replicatedPartitionCopy(int64(i+3), fmt.Sprintf("p_%dv0", i+1), "")
			m.Accept(message.NewOwnedImmutableMessage(copyMsg, nil), nil)
		}
		m.setStaging(false)
		synctest.Wait()
		require.Empty(t, events)
		hold.Release()
		synctest.Wait()
		require.Len(t, events, lanes+2)
		require.EqualValues(t, 1, <-events)
		require.EqualValues(t, 2, <-events)
		require.Empty(t, m.lanes)
		require.Nil(t, m.allList.front)
		require.Nil(t, m.replicatedList.back)
	})
}

func TestBroadcastAckCChannelBacklog(t *testing.T) {
	const count = 100_001
	m := newBroadcastAckModule(moduleapi.Runtime{})
	defer m.Close()
	m.setStaging(true)
	var calls, released atomic.Int64
	done := make(chan struct{})
	m.ack = func(context.Context, message.ImmutableMessage, *anypb.Any) error {
		calls.Add(1)
		return nil
	}
	msg := ackLaneMessage(t, funcutil.GetControlChannel("p"), 1)
	for range count {
		m.Accept(message.NewOwnedImmutableMessage(msg, func() {
			if released.Add(1) == count {
				close(done)
			}
		}), nil)
	}
	require.EqualValues(t, count, m.allList.back.seq)
	require.Zero(t, calls.Load())
	m.setStaging(false)
	select {
	case <-done:
	case <-time.After(time.Minute):
		t.Fatalf("only %d/%d owners released", released.Load(), count)
	}
	m.Close()
	require.EqualValues(t, count, calls.Load())
	require.EqualValues(t, count, released.Load())
	require.Nil(t, m.allList.front)
	require.Nil(t, m.allList.back)
	require.Empty(t, m.lanes)
	require.Empty(t, m.readyLanes)
}

// One benchmark operation drains an entire staged backlog. Reuse one immutable
// payload per lane, with independent owners. Time dispatch through the last
// owner release, excluding construction, Accept and shutdown.
func BenchmarkBroadcastAck(b *testing.B) {
	for _, size := range []int{10_000, 100_000} {
		b.Run(fmt.Sprintf("CChannel/backlog=%d", size), func(b *testing.B) {
			benchmarkBroadcastAck(b, 1, size, 0)
		})
	}
	for _, lanes := range []int{1, 16, 64} {
		for _, delay := range []int{200, 500, 1000, 2000} {
			if lanes > 1 && delay != 500 && delay != 1000 {
				continue
			}
			b.Run(fmt.Sprintf("lanes=%d/rtt=%dus", lanes, delay), func(b *testing.B) {
				benchmarkBroadcastAck(b, lanes, 256*lanes, time.Duration(delay)*time.Microsecond)
			})
		}
	}
}

func benchmarkBroadcastAck(b *testing.B, lanes, size int, rtt time.Duration) {
	msgs := make([]message.ImmutableMessage, lanes)
	for i := range msgs {
		ch := funcutil.GetControlChannel("p")
		if lanes > 1 {
			ch = fmt.Sprintf("p_%dv0", i+1)
		}
		msgs[i] = ackLaneMessage(b, ch, uint64(i+1))
	}
	var sleepNanos atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer()
	for range b.N {
		m := newBroadcastAckModule(moduleapi.Runtime{})
		m.setStaging(true)
		m.ack = func(context.Context, message.ImmutableMessage, *anypb.Any) error {
			if rtt > 0 {
				start := time.Now()
				time.Sleep(rtt)
				sleepNanos.Add(time.Since(start).Nanoseconds())
			}
			return nil
		}
		var released sync.WaitGroup
		released.Add(size)
		for i := range size {
			m.Accept(message.NewOwnedImmutableMessage(msgs[i%lanes], released.Done), nil)
		}
		b.StartTimer()
		m.setStaging(false)
		released.Wait()
		b.StopTimer()
		m.Close()
	}
	n := float64(b.N) * float64(size)
	b.ReportMetric(n/b.Elapsed().Seconds(), "acks/s")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/n, "ns/ack")
	if rtt > 0 {
		b.ReportMetric(float64(sleepNanos.Load())/n, "ns/sleep")
	}
}
