package transformlogbuffer

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestDispatchPagesYieldAndPreserveConcurrentSuffix(t *testing.T) {
	mockey.PatchConvey("paged replay yields to other instances without losing the live suffix", t, func() {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		streams := newFakeStreamManager()
		buffer := New(streams, 1)
		guard, err := buffer.Acquire(ctx, newTestQueryView("v", 0))
		require.NoError(t, err)
		defer guard.Release()
		stream := streams.stream("v")
		for tick := uint64(1); tick <= 600; tick++ {
			stream.emit(wal.TransformLogStreamEvent{VChannel: "v", Entry: &streamingpb.TransformLogEntry{TimeTick: tick}})
		}
		stream.emit(wal.TransformLogStreamEvent{VChannel: "v", SyncUp: &wal.TransformLogSyncUp{TimeTick: 600}})
		first := &fakeSegment{id: 1, vchannel: "v"}
		second := &fakeSegment{id: 2, vchannel: "v", startAfter: 550}
		entered, resume := make(chan struct{}), make(chan struct{})
		var release sync.Once
		var firstProgressAtSecondStart atomic.Int64
		var original func(*fakeSegment, context.Context, *streamingpb.TransformLogEntry) error
		mockey.Mock((*fakeSegment).ApplyTransform).Origin(&original).To(func(s *fakeSegment, ctx context.Context, entry *streamingpb.TransformLogEntry) error {
			if s == first && entry.GetTimeTick() == 1 {
				close(entered)
				select {
				case <-resume:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			if s == second && entry.GetTimeTick() == 551 {
				firstProgressAtSecondStart.Store(int64(first.AppliedTransformTimeTick()))
			}
			return original(s, ctx, entry)
		}).Build()
		a, err := buffer.RegisterSegment(ctx, first.VChannel(), first)
		require.NoError(t, err)
		defer a.Unregister()
		defer release.Do(func() { close(resume) })
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("first replay did not start")
		}
		b, err := buffer.RegisterSegment(ctx, second.VChannel(), second)
		require.NoError(t, err)
		defer b.Unregister()
		for tick := uint64(601); tick <= 700; tick++ {
			stream.emit(wal.TransformLogStreamEvent{VChannel: "v", Entry: &streamingpb.TransformLogEntry{TimeTick: tick}})
		}
		stream.emit(wal.TransformLogStreamEvent{VChannel: "v", SyncUp: &wal.TransformLogSyncUp{TimeTick: 701}})
		release.Do(func() { close(resume) })
		require.NoError(t, a.WaitCatchup(ctx))
		require.NoError(t, b.WaitCatchup(ctx))
		require.NoError(t, a.WaitTransformVisible(ctx, 701))
		require.NoError(t, b.WaitTransformVisible(ctx, 701))
		require.Positive(t, firstProgressAtSecondStart.Load())
		require.Less(t, firstProgressAtSecondStart.Load(), int64(600), "one history must not monopolize the worker")
		stream.emit(wal.TransformLogStreamEvent{VChannel: "v", Entry: &streamingpb.TransformLogEntry{TimeTick: 702}})
		for _, tc := range []struct {
			segment *fakeSegment
			reg     qnview.TransformRegistration
			start   uint64
		}{{first, a, 1}, {second, b, 551}} {
			require.NoError(t, tc.reg.WaitTransformVisible(ctx, 702))
			var want []uint64
			for tick := tc.start; tick <= 702; tick++ {
				if tick != 701 {
					want = append(want, tick)
				}
			}
			require.Equal(t, want, tc.segment.appliedTicks())
		}
	})
}

func TestDispatchUnregisterWakesParkedCatchup(t *testing.T) {
	streams := newFakeStreamManager()
	buffer := New(streams, 1)
	guard, err := buffer.Acquire(t.Context(), newTestQueryView("v", 50))
	require.NoError(t, err)
	defer guard.Release()
	reg, err := buffer.RegisterSegment(t.Context(), "v", &fakeSegment{id: 1, vchannel: "v", startAfter: 50})
	require.NoError(t, err)
	reg.Unregister()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.ErrorIs(t, reg.WaitCatchup(ctx), context.Canceled)
	require.ErrorIs(t, reg.WaitTransformVisible(ctx, 50), context.Canceled)
}

func TestDispatchWaitingChannelDoesNotOccupyCatchupWorker(t *testing.T) {
	streams := newFakeStreamManager()
	buffer := New(streams, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, vc := range []string{"p_1v0", "p_2v0"} {
		guard, err := buffer.Acquire(ctx, newTestQueryView(vc, 50))
		require.NoError(t, err)
		defer guard.Release()
	}
	// Register more than a worker's capacity before either channel has SyncUp.
	var waiting []qnview.TransformRegistration
	for i := 0; i < 20; i++ {
		reg, err := buffer.RegisterSegment(ctx, "p_1v0", &fakeSegment{id: int64(i), vchannel: "p_1v0", startAfter: 50})
		require.NoError(t, err)
		waiting = append(waiting, reg)
		defer reg.Unregister()
	}
	ready, err := buffer.RegisterSegment(ctx, "p_2v0", &fakeSegment{id: 100, vchannel: "p_2v0", startAfter: 50})
	require.NoError(t, err)
	defer ready.Unregister()
	stream := streams.stream("p")
	stream.emit(wal.TransformLogStreamEvent{VChannel: "p_2v0", Entry: &streamingpb.TransformLogEntry{TimeTick: 60}})
	stream.emit(wal.TransformLogStreamEvent{VChannel: "p_2v0", SyncUp: &wal.TransformLogSyncUp{TimeTick: 70}})
	require.NoError(t, ready.WaitCatchup(ctx), "another channel waiting for SyncUp must not starve this one")
	stream.emit(wal.TransformLogStreamEvent{VChannel: "p_1v0", SyncUp: &wal.TransformLogSyncUp{TimeTick: 80}})
	for _, reg := range waiting {
		require.NoError(t, reg.WaitCatchup(ctx), "arrival must wake every parked registration")
	}
}

func TestDispatchIdleSegmentsHaveNoWorkers(t *testing.T) {
	streams := newFakeStreamManager()
	buffer := New(streams, 2)
	defer buffer.Close()
	guard, err := buffer.Acquire(t.Context(), newTestQueryView("v", 50))
	require.NoError(t, err)
	defer guard.Release()
	streams.stream("v").emit(wal.TransformLogStreamEvent{VChannel: "v", SyncUp: &wal.TransformLogSyncUp{TimeTick: 50}})
	before := runtime.NumGoroutine()
	const n = 10000
	regs := make([]qnview.TransformRegistration, 0, n)
	defer func() {
		for _, reg := range regs {
			reg.Unregister()
		}
	}()
	// Measure the steady-state goroutine count with all registrations alive.
	// Catch up in batches so setup does not impose a bulk-replay throughput
	// requirement on race/coverage builds running on busy CI workers.
	const batchSize = 100
	for i := 0; i < n; i++ {
		reg, err := buffer.RegisterSegment(t.Context(), "v", &fakeSegment{id: int64(i), vchannel: "v", startAfter: 50})
		require.NoError(t, err)
		regs = append(regs, reg)
		if len(regs)%batchSize == 0 {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			for _, pending := range regs[len(regs)-batchSize:] {
				err := pending.WaitCatchup(ctx)
				if err != nil {
					cancel()
					require.NoError(t, err)
				}
			}
			cancel()
		}
	}
	require.Less(t, runtime.NumGoroutine()-before, 20, "live registrations must not own waiting goroutines")
}

func TestDispatchFailureCallbackCatchesAlreadyFailedRegistration(t *testing.T) {
	buffer := newVChannelBuffer(nil, "p", "v", 0)
	for _, failFirst := range []bool{false, true} {
		reg := newRegistration(buffer, &fakeSegment{id: 1, vchannel: "v"})
		failure := merr.WrapErrServiceInternalMsg("application failed")
		if failFirst {
			reg.finish(failure)
		}
		called := 0
		reg.OnFailure(func(err error) {
			// Callback is outside errMu, so reconciliation can inspect state.
			require.ErrorIs(t, reg.WaitTransformVisible(t.Context(), 0), failure)
			require.ErrorIs(t, err, failure)
			called++
		})
		reg.finish(failure)
		reg.finish(context.Canceled)
		require.Equal(t, 1, called)
		reg.cancel()
	}
}

func TestDispatchHonorsExclusiveSegmentCursor(t *testing.T) {
	streams := newFakeStreamManager()
	buffer := New(streams, 1)
	guard, err := buffer.Acquire(t.Context(), newTestQueryView("v", 50))
	require.NoError(t, err)
	defer guard.Release()
	stream := streams.stream("v")
	stream.emit(wal.TransformLogStreamEvent{VChannel: "v", SyncUp: &wal.TransformLogSyncUp{TimeTick: 50}})
	segment := &fakeSegment{id: 1, vchannel: "v", startAfter: 100}
	reg, err := buffer.RegisterSegment(t.Context(), segment.VChannel(), segment)
	require.NoError(t, err)
	defer reg.Unregister()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, reg.WaitCatchup(ctx))
	for _, tick := range []uint64{60, 100, 110} {
		stream.emit(wal.TransformLogStreamEvent{VChannel: "v", Entry: &streamingpb.TransformLogEntry{TimeTick: tick}})
	}
	require.NoError(t, reg.WaitTransformVisible(ctx, 110))
	require.Equal(t, []uint64{110}, segment.appliedTicks())
}

func TestDispatchReplaysTransformPayload(t *testing.T) {
	mockey.PatchConvey("retained entry payload reaches apply unchanged", t, func() {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		streams := newFakeStreamManager()
		buffer := New(streams, 1)
		defer buffer.Close()
		guard, err := buffer.Acquire(ctx, newTestQueryView("v", 0))
		require.NoError(t, err)
		defer guard.Release()
		entry := &streamingpb.TransformLogEntry{TimeTick: 20, Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{Blocks: []*streamingpb.TransformDeleteBlock{{PartitionId: 2, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7, 9}}}}}}}}}
		stream := streams.stream("v")
		stream.emit(wal.TransformLogStreamEvent{VChannel: "v", Entry: entry})
		stream.emit(wal.TransformLogStreamEvent{VChannel: "v", SyncUp: &wal.TransformLogSyncUp{TimeTick: 20}})
		var got *streamingpb.TransformLogEntry
		var original func(*fakeSegment, context.Context, *streamingpb.TransformLogEntry) error
		mockey.Mock((*fakeSegment).ApplyTransform).Origin(&original).To(func(s *fakeSegment, ctx context.Context, entry *streamingpb.TransformLogEntry) error {
			got = proto.Clone(entry).(*streamingpb.TransformLogEntry)
			return original(s, ctx, entry)
		}).Build()
		registration, err := buffer.RegisterSegment(ctx, "v", &fakeSegment{id: 1, vchannel: "v"})
		require.NoError(t, err)
		defer registration.Unregister()
		require.NoError(t, registration.WaitCatchup(ctx))
		require.True(t, proto.Equal(entry, got))
	})
}

func TestTransformTargetWaitsIndependentOfOwnerLocks(t *testing.T) {
	b := newVChannelBuffer(nil, "p", "v", 10)
	r := newRegistration(b, &fakeSegment{id: 1, vchannel: "v", startAfter: 10})
	defer r.Unregister()
	for _, tc := range []struct {
		name    string
		mu      *sync.Mutex
		wait    func(context.Context, uint64) error
		count   func() int64
		advance func(uint64)
	}{
		{"buffer", &b.mu, b.waitTransformVisible, b.visibility.WaiterCount, b.onSyncUp},
		{"registration", &r.errMu, r.WaitTransformVisible, r.progress.WaiterCount, r.publishProgress},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			near, far := make(chan error, 1), make(chan error, 1)
			func() {
				tc.mu.Lock()
				defer tc.mu.Unlock()
				go func() { near <- tc.wait(ctx, 20) }()
				go func() { far <- tc.wait(ctx, 30) }()
				require.Eventually(t, func() bool { return tc.count() == 2 }, time.Second, time.Millisecond)
			}()
			tc.advance(20)
			require.NoError(t, <-near)
			require.EqualValues(t, 1, tc.count())
			tc.advance(30)
			require.NoError(t, <-far)
		})
	}
	failure := merr.WrapErrServiceInternalMsg("stream failed")
	b.fail(failure)
	require.NoError(t, b.waitTransformVisible(t.Context(), 30))
	require.ErrorIs(t, b.waitTransformVisible(t.Context(), 31), failure)
	r.finish(failure)
	require.ErrorIs(t, r.WaitTransformVisible(t.Context(), 0), failure)
}

func TestUnregisterWakesVisibilityBeforeApplyDrains(t *testing.T) {
	b := newVChannelBuffer(nil, "p", "v", 0)
	r := newRegistration(b, &fakeSegment{id: 1, vchannel: "v"})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	wait := make(chan error, 1)
	go func() { wait <- r.WaitTransformVisible(ctx, 10) }()
	require.Eventually(t, func() bool { return r.progress.WaiterCount() == 1 }, time.Second, time.Millisecond)
	unregistered := make(chan struct{})
	func() {
		r.applyMu.Lock()
		defer r.applyMu.Unlock()
		go func() { r.Unregister(); close(unregistered) }()
		require.ErrorIs(t, <-wait, context.Canceled)
	}()
	<-unregistered
}

func TestVisibilityFailureAndAdmission(t *testing.T) {
	b := newVChannelBuffer(nil, "p", "v", 10)
	require.Error(t, b.acquireLocked(9))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	segment := &fakeSegment{id: 1, vchannel: "v", startAfter: 10}
	_, err := b.registerSegment(ctx, segment)
	require.ErrorIs(t, err, context.Canceled)
	r := newRegistration(b, segment)
	defer r.Unregister()
	done := make(chan error, 1)
	go func() { done <- r.WaitTransformVisible(t.Context(), 11) }()
	require.Eventually(t, func() bool { return r.progress.WaiterCount() == 1 }, time.Second, time.Millisecond)
	failure := merr.WrapErrServiceInternalMsg("transport failed")
	r.finish(failure)
	require.ErrorIs(t, <-done, failure)
	b.fail(failure)
	require.ErrorIs(t, b.ensureSubscribed(t.Context(), nil), failure)
	require.ErrorIs(t, b.acquireLocked(10), failure)
}
