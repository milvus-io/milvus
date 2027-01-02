package timetick

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/mock_wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/ack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

// barrierFixture runs the real inspector and sync operator of a replica writer
// with the periodic heartbeat disabled: a wait that only the heartbeat could
// finish times out instead of merely being slow.
type barrierFixture struct {
	op      *timeTickSyncOperator
	manager *mvcc.MVCCManager
	durable *atomic.Int64      // confirmations that reached the physical WAL
	entered chan struct{}      // one signal for each durable confirmation
	gate    chan chan struct{} // holds the next durable confirmation until closed
	nextID  int64
}

func newBarrierFixture(t *testing.T) *barrierFixture {
	paramtable.Init()
	interval := &paramtable.Get().ProxyCfg.TimeTickInterval
	old := interval.SwapTempValue("3600000")
	t.Cleanup(func() { interval.SwapTempValue(old) })
	resource.InitForTest(t)
	inspector := resource.Resource().TimeTickInspector()
	t.Cleanup(inspector.Close)

	ts, err := resource.Resource().TSOAllocator().Allocate(t.Context())
	require.NoError(t, err)
	id := walimplstest.NewTestMessageID(1)
	initial := NewTimeTickMsg(ts, id, 0, true).IntoImmutableMessage(id)
	buffer := wab.NewWriteAheadBuffer("wait", resource.Resource().Logger(), 1<<20, time.Minute, initial)
	t.Cleanup(buffer.Close)
	f := &barrierFixture{
		manager: mvcc.NewMVCCManager(ts), durable: atomic.NewInt64(0),
		entered: make(chan struct{}, 16), gate: make(chan chan struct{}, 1), nextID: 1,
	}
	f.manager.ApplyRecoveryBarrier("v", ts)
	future := syncutil.NewFuture[wal.WAL]()
	future.Set(&mock_wal.MockWAL{})
	patch := mockey.Mock((*mock_wal.MockWAL).Append).To(func(_ *mock_wal.MockWAL, _ context.Context, msg message.MutableMessage) (*types.AppendResult, error) {
		if msg.IsPersisted() {
			f.durable.Inc()
			f.entered <- struct{}{}
			select {
			case release := <-f.gate:
				<-release
			default:
			}
		}
		return &types.AppendResult{MessageID: walimplstest.NewTestMessageID(1000), TimeTick: msg.TimeTick()}, nil
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	f.op = newTimeTickSyncOperator(&interceptors.InterceptorBuildParam{
		MVCCManager: f.manager, ChannelInfo: types.PChannelInfo{Name: "wait", Term: 1, WALReplicaID: 7},
		WAL: future, LastTimeTickMessage: initial, LastConfirmedMessageID: id, WriteAheadBuffer: buffer,
	})
	t.Cleanup(f.op.Close)
	inspector.RegisterSyncOperator(f.op)
	return f
}

func (f *barrierFixture) begin(t *testing.T) *ack.Acker {
	acker, err := f.op.AckManager().Allocate(t.Context())
	require.NoError(t, err)
	return acker
}

func (f *barrierFixture) finish(acker *ack.Acker) {
	f.nextID++
	id := walimplstest.NewTestMessageID(f.nextID)
	acker.Ack(ack.OptImmutableMessage(message.NewInsertMessageBuilderV1().
		WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).WithVChannel("v").
		MustBuildMutable().WithTimeTick(acker.Timestamp()).WithLastConfirmed(id).IntoImmutableMessage(id)))
}

func (f *barrierFixture) wait(ctx context.Context, target uint64) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- resource.Resource().TimeTickInspector().EnsureBarrier(ctx, f.op.Channel(), "v", target)
	}()
	return done
}

func requireBlocked(t *testing.T, done <-chan error) {
	select {
	case err := <-done:
		t.Fatalf("returned before the prefix was complete: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
}

func requireReturns(t *testing.T, done <-chan error) error {
	select {
	case err := <-done:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("still waiting for the disabled heartbeat")
		return nil
	}
}

func TestEnsureBarrierWakesWhenEarlierAppendFinishes(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(map[bool]string{false: "succeeds", true: "fails"}[failed], func(t *testing.T) {
			f := newBarrierFixture(t)
			f.finish(f.begin(t)) // a sync now could only confirm this one
			earlier, latest := f.begin(t), f.begin(t)
			f.finish(latest)
			done := f.wait(t.Context(), latest.Timestamp())
			requireBlocked(t, done)
			require.Zero(t, f.durable.Load(), "an incomplete prefix is not worth a confirmation")
			if failed {
				earlier.Ack(ack.OptError(errors.New("rejected before the WAL")))
			} else {
				f.finish(earlier)
			}
			require.NoError(t, requireReturns(t, done))
			_, covered := f.manager.QueryMVCC().SnapshotAt("v", latest.Timestamp())
			require.True(t, covered)
			require.EqualValues(t, 1, f.durable.Load(), "one confirmation covers every append")
		})
	}
}

func TestEnsureBarrierWakesWhenLaterAppendFinishes(t *testing.T) {
	// The confirmed prefix ends at a finished append, so a fixed timestamp
	// between it and the next append waits for that append too.
	f := newBarrierFixture(t)
	f.finish(f.begin(t))
	target, err := resource.Resource().TSOAllocator().Allocate(t.Context())
	require.NoError(t, err)
	later := f.begin(t)
	done := f.wait(t.Context(), target)
	requireBlocked(t, done)
	f.finish(later)
	require.NoError(t, requireReturns(t, done))
}

func TestEnsureBarrierOnIdleChannel(t *testing.T) {
	f := newBarrierFixture(t)
	target, err := resource.Resource().TSOAllocator().Allocate(t.Context())
	require.NoError(t, err)
	require.NoError(t, requireReturns(t, f.wait(t.Context(), target)))
	require.Zero(t, f.durable.Load(), "an idle prefix is confirmed in memory")
}

func TestEnsureBarrierRetriesAfterUncoveredSync(t *testing.T) {
	// No append has reached the target yet, so the first sync has to allocate
	// past it. The outstanding append still holds the prefix below the target.
	f := newBarrierFixture(t)
	outstanding := f.begin(t)
	target, err := resource.Resource().TSOAllocator().Allocate(t.Context())
	require.NoError(t, err)
	done := f.wait(t.Context(), target)
	requireBlocked(t, done)
	f.finish(outstanding)
	require.NoError(t, requireReturns(t, done))
}

func TestEnsureBarrierSharesRunningSync(t *testing.T) {
	f := newBarrierFixture(t)
	first := f.begin(t)
	f.finish(first)
	release := make(chan struct{})
	f.gate <- release
	resource.Resource().TimeTickInspector().TriggerSync(f.op.Channel(), false)
	<-f.entered
	covered := f.wait(t.Context(), first.Timestamp())
	second := f.begin(t) // finishes after the running sync fixed its prefix
	f.finish(second)
	uncovered := f.wait(t.Context(), second.Timestamp())
	requireBlocked(t, covered)
	close(release)
	require.NoError(t, requireReturns(t, covered))
	require.NoError(t, requireReturns(t, uncovered))
	require.EqualValues(t, 2, f.durable.Load(), "only the append missed by the running sync needs another confirmation")
}

func TestEnsureBarrierIgnoresAppendsPastTarget(t *testing.T) {
	// The running sync covers the target. A later append then blocks the next
	// prefix, so no further sync could report progress to this waiter.
	f := newBarrierFixture(t)
	first := f.begin(t)
	f.finish(first)
	release := make(chan struct{})
	f.gate <- release
	resource.Resource().TimeTickInspector().TriggerSync(f.op.Channel(), false)
	<-f.entered
	f.begin(t)
	done := f.wait(t.Context(), first.Timestamp())
	requireBlocked(t, done)
	close(release)
	require.NoError(t, requireReturns(t, done))
	require.EqualValues(t, 1, f.durable.Load())
}

func TestEnsureBarrierStopsWaitingForAppends(t *testing.T) {
	t.Run("caller", func(t *testing.T) {
		f := newBarrierFixture(t)
		f.begin(t)
		latest := f.begin(t)
		f.finish(latest)
		ctx, cancel := context.WithCancel(t.Context())
		done := f.wait(ctx, latest.Timestamp())
		requireBlocked(t, done)
		cancel()
		require.ErrorIs(t, requireReturns(t, done), context.Canceled)
	})
	t.Run("owner", func(t *testing.T) {
		f := newBarrierFixture(t)
		f.begin(t)
		latest := f.begin(t)
		f.finish(latest)
		done := f.wait(t.Context(), latest.Timestamp())
		requireBlocked(t, done)
		resource.Resource().TimeTickInspector().UnregisterSyncOperator(f.op)
		require.True(t, status.AsStreamingError(requireReturns(t, done)).IsOnShutdown())
	})
}
