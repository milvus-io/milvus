//go:build test && dynamic

package growingruntime

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestRuntimeWaitMVCCVisibleBlocksUntilBothFrontiersReachTarget(t *testing.T) {
	runtime := newRuntime()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- runtime.WaitMVCCVisible(ctx, 20, 10)
	}()

	require.Eventually(t, func() bool { return runtime.growingWatermark.WaiterCount() == 1 }, time.Second, time.Millisecond)

	runtime.markGrowingTimeTick(20)
	require.Eventually(t, func() bool { return runtime.transformWatermark.WaiterCount() == 1 }, time.Second, time.Millisecond)

	runtime.markTransformTimeTick(10)
	require.NoError(t, <-done)
}

func TestRuntimeWaitMVCCVisibleLocalDeadline(t *testing.T) {
	r := newRuntime()
	expired := time.Now()
	expiredCaller, cancel := context.WithDeadline(t.Context(), expired)
	defer cancel()
	r.markTimeTicks(20, 9)
	require.ErrorIs(t, r.WaitMVCCVisibleUntil(t.Context(), expired, 20, 10), context.DeadlineExceeded)
	r.markTimeTicks(20, 10)
	require.NoError(t, r.WaitMVCCVisibleUntil(t.Context(), expired, 20, 10))
	require.ErrorIs(t, r.WaitMVCCVisibleUntil(t.Context(), expired, 21, 10), context.DeadlineExceeded)

	caller, stop := context.WithCancel(t.Context())
	wait := time.Now().Add(time.Minute)
	stop()
	require.ErrorIs(t, r.WaitMVCCVisibleUntil(caller, wait, 20, 10), context.Canceled)
	require.ErrorIs(t, r.WaitMVCCVisibleUntil(caller, expired, 20, 10), context.Canceled)
	require.ErrorIs(t, r.WaitMVCCVisible(expiredCaller, 20, 10), context.DeadlineExceeded)
	r.Close()
	require.True(t, viewerror.AsViewError(r.WaitMVCCVisibleUntil(t.Context(), expired, 20, 10)).IsViewInvalidated())
}

func TestRuntimeWaitMVCCVisibleProbeAllocations(t *testing.T) {
	r := newRuntime()
	defer r.Close()
	r.markTimeTicks(20, 10)
	ctx := t.Context()
	for _, deadline := range []time.Time{{}, time.Now(), time.Now().Add(time.Minute)} {
		allocs := testing.AllocsPerRun(100, func() {
			if err := r.WaitMVCCVisibleUntil(ctx, deadline, 20, 10); err != nil {
				t.Fatal(err)
			}
		})
		require.Zero(t, allocs)
	}
}

func TestRuntimeWaitMVCCVisibleLocalDeadlineRace(t *testing.T) {
	for _, tc := range []struct {
		name    string
		target  uint64
		waitErr error
	}{
		{"growing", 20, context.DeadlineExceeded},
		{"transform", 10, context.DeadlineExceeded},
		{"after both waits", 10, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRuntime()
				deadline := time.Now().Add(time.Second)
				// Arrange both possible select outcomes when progress and the
				// local deadline arrive together, after the initial context check.
				defer mockey.Mock((*syncutil.WatermarkNotifier).Wait).To(func(ctx context.Context, target uint64) (uint64, error) {
					if target == tc.target {
						<-ctx.Done()
						r.markTimeTicks(20, 10)
						return target, tc.waitErr
					}
					r.markGrowingTimeTick(target)
					return target, nil
				}).Build().UnPatch()
				require.NoError(t, r.WaitMVCCVisibleUntil(t.Context(), deadline, 20, 10))
				require.Equal(t, deadline, time.Now())
			})
		})
	}
}

func TestRuntimeCloseInvalidatesWaitingQueries(t *testing.T) {
	runtime := newRuntime()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runtime.WaitMVCCVisible(ctx, 100, 100) }()
	require.Eventually(t, func() bool { return runtime.growingWatermark.WaiterCount() == 1 }, time.Second, time.Millisecond)
	runtime.Close()
	err := <-done
	require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
	wire := viewerror.NewGRPCStatusFromViewError(viewerror.AsViewError(err)).Err()
	require.True(t, viewerror.AsViewError(viewerror.ConvertViewError("SearchOnView", wire)).IsRetryable())
	_, err = runtime.AcquireGrowingSegmentHandles(ctx, qviews.DataVersion{}, nil)
	require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
}

func TestRuntimeWaitMVCCVisibleReturnsContextError(t *testing.T) {
	runtime := newRuntime()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := runtime.WaitMVCCVisible(ctx, 1, 1)

	require.ErrorIs(t, err, context.Canceled)
}

func TestRuntimeWatermarksProgressWhileMetadataLocked(t *testing.T) {
	r := newRuntime()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	const count = 128
	near, far := make(chan error, count), make(chan error, count)
	r.mu.Lock()
	defer r.mu.Unlock()
	for range count {
		go func() { near <- r.WaitMVCCVisible(ctx, 50, 50) }()
		go func() { far <- r.WaitMVCCVisible(ctx, 100, 100) }()
	}
	require.Eventually(t, func() bool { return r.growingWatermark.WaiterCount() == 2*count }, time.Second, time.Millisecond)
	done := make(chan struct{})
	go func() {
		for tick := uint64(1); tick <= 50; tick++ {
			r.markTimeTicks(tick, tick)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("watermark producer blocked on runtime metadata")
	}
	for range count {
		require.NoError(t, <-near)
	}
	require.EqualValues(t, count, r.growingWatermark.WaiterCount())
	require.Zero(t, r.transformWatermark.WaiterCount())
	cancel()
	for range count {
		require.ErrorIs(t, <-far, context.Canceled)
	}
}

func TestRuntimeTransformWaitClosed(t *testing.T) {
	r := newRuntime()
	done := make(chan error, 1)
	go func() { done <- r.WaitMVCCVisible(t.Context(), 0, 1) }()
	require.Eventually(t, func() bool { return r.transformWatermark.WaiterCount() == 1 }, time.Second, time.Millisecond)
	r.Close()
	require.True(t, viewerror.AsViewError(<-done).IsViewInvalidated())
}

func TestNilRuntimeWatermarks(t *testing.T) {
	var r *Runtime
	require.Zero(t, r.AppliedGrowingTimeTick())
	require.Zero(t, r.AppliedTransformTimeTick())
	require.Error(t, r.WaitMVCCVisible(t.Context(), 0, 0))
}

func TestPrepareSegmentsDoesNotPublishIncompleteSnapshot(t *testing.T) {
	visible := walview.VisibleSegmentSnapshot{Segments: []walview.VisibleSegment{{SegmentID: 1}}}
	flushed := walview.VisibleSegmentSnapshot{FlushedSegments: []walview.FlushedSegment{{SegmentID: 1}}}
	for _, snapshot := range []walview.VisibleSegmentSnapshot{visible, flushed} {
		r := newRuntime()
		view := walview.VChannelWALView{BaseGrowingTimeTick: 40, SegmentSnapshot: snapshot}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, r.prepareSegments(ctx, view), context.Canceled)
		r.Close()
		require.ErrorIs(t, r.prepareSegments(t.Context(), view), context.Canceled)
		require.Zero(t, r.AppliedGrowingTimeTick())
	}
	r := newRuntime()
	defer r.Close()
	r.loadedPartitions = map[int64]struct{}{2: {}}
	err := r.prepareSegments(t.Context(), walview.VChannelWALView{
		BaseGrowingTimeTick: 40, BaseTransformTimeTick: 20, SegmentSnapshot: flushed,
	})
	require.Error(t, err)
	require.Empty(t, r.SegmentIDs())
	require.Zero(t, r.AppliedGrowingTimeTick())
}

func TestTrackSealedSegmentAfterTruncate(t *testing.T) {
	r := newRuntime()
	defer r.Close()
	version := qviews.DataVersion{StreamingVersion: 3}
	r.Truncate(version)
	s := newGrowingSegment(nil, 1, 1)
	s.markFlushed(10)
	s.markSealed(version)
	require.True(t, r.addSegment(s))
	require.True(t, r.hasPendingRelease.Load())
	require.Panics(t, func() { r.addSegment(s) })
	r.markTimeTicks(10, 20)
	require.True(t, r.hasPendingRelease.Load())
	r.markTimeTicks(11, 20)
	require.False(t, r.hasPendingRelease.Load())
	require.Empty(t, r.SegmentIDs())
	require.False(t, r.addSegment(nil))
}
