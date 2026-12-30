package recovery

import (
	"context"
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

func newBroadcastAckMessageWith(t *testing.T, builder interface {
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

func ackLaneMessage(t *testing.T, channel string, tick uint64, opts ...message.OptBuildBroadcast) message.ImmutableMessage {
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
	first := &broadcastAckTask{vchannel: "v1"}
	require.True(t, hasEarlierBroadcastAckConflict([]*broadcastAckTask{first}, &broadcastAckTask{vchannel: "v1"}))
	require.False(t, hasEarlierBroadcastAckConflict([]*broadcastAckTask{first}, &broadcastAckTask{vchannel: "v2"}))
	require.True(t, hasEarlierBroadcastAckConflict([]*broadcastAckTask{first}, &broadcastAckTask{vchannel: "p", pchannelWide: true}))
	require.False(t, hasEarlierBroadcastAckConflict([]*broadcastAckTask{first}, &broadcastAckTask{vchannel: funcutil.GetControlChannel("p")}))
	control := &broadcastAckTask{vchannel: funcutil.GetControlChannel("p")}
	flushAllControl := &broadcastAckTask{vchannel: control.vchannel, pchannelWide: true}
	require.True(t, hasEarlierBroadcastAckConflict([]*broadcastAckTask{control}, flushAllControl))
	require.True(t, hasEarlierBroadcastAckConflict([]*broadcastAckTask{flushAllControl}, control))
	require.True(t, hasEarlierBroadcastAckConflict([]*broadcastAckTask{first}, flushAllControl))
	require.True(t, hasEarlierBroadcastAckConflict([]*broadcastAckTask{flushAllControl}, first))

	first.completed = true
	require.False(t, hasEarlierBroadcastAckConflict([]*broadcastAckTask{first}, &broadcastAckTask{vchannel: "v1"}))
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
					// the promotion has been compacted.
					require.Len(t, m.ackTasks, 5)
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
					require.False(t, m.ackTasks[0].exclusive.Load())
					require.Empty(t, events)
					retained.Release()
					synctest.Wait()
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
		require.False(t, m.ackTasks[2].isForcePromote)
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
				require.Len(t, m.ackTasks, 1)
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
				require.False(t, m.ackTasks[len(m.ackTasks)-1].completed)
			})
		})
	}
}

func TestSourceSwitchShardSplitRetainsOwnerUntilSourceSwitchPersisted(t *testing.T) {
	module := newBroadcastAckModule(moduleapi.Runtime{})
	module.retryDelay = time.Millisecond
	t.Cleanup(module.Close)
	var acked atomic.Int32
	module.ack = func(context.Context, message.ImmutableMessage, *anypb.Any) error {
		acked.Add(1)
		return nil
	}
	var prepared atomic.Int32
	firstAttempt := make(chan struct{})
	releaseFirst := make(chan struct{})
	module.prepareSwitch = func(context.Context, message.ImmutableMessage) error {
		if prepared.Add(1) == 1 {
			close(firstAttempt)
			<-releaseFirst
			return nodescheduler.ErrDelay
		}
		return nil
	}
	id := walimplstest.NewTestMessageID(3)
	copies := message.NewSwitchShardSplitMessageBuilderV2().WithBroadcast([]string{"s", "a", "b"}).
		WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, SwitchTimeTick: 4}).
		WithBody(&message.SwitchShardSplitMessageBody{}).MustBuildBroadcast().
		WithBroadcastID(7).SplitIntoMutableMessage()
	var sourceCopy message.MutableMessage
	for _, copy := range copies {
		if copy.VChannel() == "s" {
			sourceCopy = copy
			break
		}
	}
	require.NotNil(t, sourceCopy)
	raw := sourceCopy.WithTimeTick(4).WithLastConfirmed(id).IntoImmutableMessage(id)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	tracked := tracker.Track(raw)
	residualL0 := tracked.Clone()
	module.Accept(tracked, nil)
	<-firstAttempt
	require.Zero(t, tracker.CompletedPoint().TimeTick)
	require.Zero(t, acked.Load())
	close(releaseFirst)
	require.Eventually(t, func() bool { return acked.Load() == 1 }, time.Second, time.Millisecond)
	require.EqualValues(t, 2, prepared.Load())
	// ACK succeeds without waiting for residual L0/L1 handle release, while WAL
	// checkpoint stays pinned until residualL0 finishes.
	require.Zero(t, tracker.CompletedPoint().TimeTick)
	residualL0.Release()
	require.Eventually(t, func() bool { return tracker.CompletedPoint().TimeTick == 4 }, time.Second, time.Millisecond)
}

func TestSourceSwitchShardSplitPoisonedAcceptClearsPayloadAndRaceFree(t *testing.T) {
	module := newBroadcastAckModule(moduleapi.Runtime{})
	module.retryDelay = time.Millisecond
	t.Cleanup(module.Close)
	var acked atomic.Int32
	module.ack = func(context.Context, message.ImmutableMessage, *anypb.Any) error {
		acked.Add(1)
		return nil
	}
	module.prepareSwitch = func(context.Context, message.ImmutableMessage) error {
		return nil
	}

	buildSourceSwitch := func(tick uint64) message.ImmutableMessage {
		id := walimplstest.NewTestMessageID(int64(tick))
		copies := message.NewSwitchShardSplitMessageBuilderV2().WithBroadcast([]string{"s", "a", "b"}).
			WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, SwitchTimeTick: tick}).
			WithBody(&message.SwitchShardSplitMessageBody{}).MustBuildBroadcast().
			WithBroadcastID(tick).SplitIntoMutableMessage()
		for _, cp := range copies {
			if cp.VChannel() == "s" {
				return cp.WithTimeTick(tick).WithLastConfirmed(id).IntoImmutableMessage(id)
			}
		}
		t.Fatal("source copy not found")
		return nil
	}

	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	// First trigger background dispatch on another vchannel to race with Accept.
	module.Accept(tracker.Track(ackLaneMessage(t, "other", 1)), nil)
	require.Eventually(t, func() bool { return acked.Load() == 1 }, time.Second, time.Millisecond)

	poisonedOwner := tracker.Track(buildSourceSwitch(10))
	clone := poisonedOwner.Clone()
	clone.PoisonedRelease()
	module.Accept(poisonedOwner, nil)
	// A subsequent message on the same shard must stay blocked behind the poisoned entry.
	module.Accept(tracker.Track(ackLaneMessage(t, "s", 11)), nil)
	// Another shard continues unhindered.
	module.Accept(tracker.Track(ackLaneMessage(t, "other2", 12)), nil)
	require.Eventually(t, func() bool { return acked.Load() == 2 }, time.Second, time.Millisecond)

	module.ackTaskMu.Lock()
	var foundPoisoned bool
	for _, task := range module.ackTasks {
		if task.vchannel == "s" && task.poisoned {
			foundPoisoned = true
			require.Nil(t, task.msg, "poisoned source switch task must release message payload")
		}
	}
	module.ackTaskMu.Unlock()
	require.True(t, foundPoisoned)
	require.EqualValues(t, 2, acked.Load())
}

func TestSourceSwitchShardSplitLatePoisonSkipsAck(t *testing.T) {
	module := newBroadcastAckModule(moduleapi.Runtime{})
	module.retryDelay = time.Millisecond
	t.Cleanup(module.Close)

	var acked atomic.Int32
	module.ack = func(context.Context, message.ImmutableMessage, *anypb.Any) error {
		acked.Add(1)
		return nil
	}
	inPrepare := make(chan struct{})
	releasePrepare := make(chan struct{})
	module.prepareSwitch = func(context.Context, message.ImmutableMessage) error {
		close(inPrepare)
		<-releasePrepare
		return nil
	}

	id := walimplstest.NewTestMessageID(20)
	copies := message.NewSwitchShardSplitMessageBuilderV2().WithBroadcast([]string{"s", "a", "b"}).
		WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, SwitchTimeTick: 20}).
		WithBody(&message.SwitchShardSplitMessageBody{}).MustBuildBroadcast().
		WithBroadcastID(20).SplitIntoMutableMessage()
	var srcCopy message.MutableMessage
	for _, cp := range copies {
		if cp.VChannel() == "s" {
			srcCopy = cp
			break
		}
	}
	require.NotNil(t, srcCopy)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	owner := tracker.Track(srcCopy.WithTimeTick(20).WithLastConfirmed(id).IntoImmutableMessage(id))
	clone := owner.Clone()
	module.Accept(owner, nil)

	<-inPrepare
	clone.PoisonedRelease()
	close(releasePrepare)

	// Confirm the execute goroutine finishes without calling module.ack.
	module.Close()
	require.Zero(t, acked.Load())
	require.Zero(t, tracker.CompletedPoint().TimeTick)
}
