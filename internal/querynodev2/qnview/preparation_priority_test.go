package qnview

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func TestSegmentResourcePreparationPriorityAndEligibility(t *testing.T) {
	runResourceSchedulingTest(t, "only eligible unmet bindings compete", func(t *testing.T, f *resourceSchedulingFixture) {
		low := f.r.bindings[0]
		low.view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: -20}
		high := f.addBinding(2)
		high.view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: -10}
		require.EqualValues(t, -10, f.r.pendingPriorityLocked())
		var order []int32
		f.onPrepare = func(b *segmentBinding) error { order = append(order, b.view.req.Meta.SchemaVersion); return nil }
		f.wake()
		f.runNext()
		require.True(t, high.reported)
		require.False(t, low.reported)
		require.EqualValues(t, -20, f.r.pendingPriorityLocked(), "ready high binding no longer contributes")
		f.runNext()
		require.Equal(t, []int32{2, 1}, order)
		require.Zero(t, f.r.pendingPriorityLocked())

		delayed := f.addBinding(3)
		delayed.view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: 20}
		delayed.retryAfter = time.Now().Add(time.Hour)
		other := f.addBinding(4)
		other.view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: -15}
		require.EqualValues(t, -15, f.r.pendingPriorityLocked())
		f.wake()
		f.runNext()
		require.True(t, other.reported)
		require.False(t, delayed.reported)
	})
}

func TestSegmentResourceCatchupPublishesReadyWithFullScheduler(t *testing.T) {
	runResourceSchedulingTest(t, "catch-up publishes Ready while preparation waits for capacity", func(t *testing.T, f *resourceSchedulingFixture) {
		binding := f.r.bindings[0]
		binding.view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: 12}
		reported := make(chan struct{})
		binding.view.req.OnReady = func(map[int64][]int64) { close(reported) }
		f.caughtUp = false
		f.wake()
		f.runNext()
		require.Len(t, f.r.reads, 1)
		require.Zero(t, f.r.pendingPriorityLocked(), "catch-up is still pending")
		require.False(t, binding.reported)
		ordinary := f.addBinding(2)
		f.caughtUp = true

		scheduler := nodescheduler.New(2)
		defer scheduler.Close()
		occupy := func(priority int32) chan struct{} {
			started, release := make(chan struct{}), make(chan struct{})
			scheduler.Submit(schedulerTaskFunc(func(ctx context.Context) error {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
				}
				return nil
			}), nodescheduler.WithPriority(priority))
			<-started
			return release
		}
		releaseOrdinary, releaseHigh := occupy(0), occupy(12)
		mockey.Mock((*fakeTransformLogBuffer).RegisterSegment).Return(instantTransformRegistration{}, nil).Build()

		f.r.manager.mu.Lock()
		f.r.manager.scheduler = scheduler
		f.r.manager.buffer = &fakeTransformLogBuffer{}
		binding.transform = &bindingTransform{done: make(chan struct{}), catchupRunning: true}
		f.r.operations.Add(1)
		f.r.wakeLocked()
		load := f.r.taskHandle
		f.r.manager.mu.Unlock()
		f.r.catchupBinding(binding, binding.prepared, binding.transform)
		synctest.Wait()
		require.True(t, binding.reported)
		select {
		case <-reported:
		default:
			t.Fatal("Ready did not reach the View while all scheduler slots were occupied")
		}
		require.Equal(t, 1, f.prepares, "ordinary preparation must wait for scheduler capacity")
		require.False(t, ordinary.reported)

		close(releaseHigh)
		require.NoError(t, load.Wait(t.Context()))
		require.True(t, ordinary.reported)
		require.Equal(t, 2, f.prepares)
		close(releaseOrdinary)
	})
}

func TestSegmentResourcePriorityBindingFairness(t *testing.T) {
	runResourceSchedulingTest(t, "a low binding eventually receives a turn", func(t *testing.T, f *resourceSchedulingFixture) {
		low := f.r.bindings[0]
		low.view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: -20}
		high := f.addBinding(2)
		high.view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: 10}
		found := false
		for range 9 {
			selected, _ := f.r.nextBindingLocked()
			if selected == low {
				found = true
				break
			}
		}
		require.True(t, found)
	})
}

func TestSegmentResourceQueuedPriorityWithdrawal(t *testing.T) {
	runResourceSchedulingTest(t, "queued resource follows remaining dependencies", func(t *testing.T, f *resourceSchedulingFixture) {
		scheduler := nodescheduler.New(1)
		defer scheduler.Close()
		started, release := make(chan struct{}), make(chan struct{})
		scheduler.Submit(schedulerTaskFunc(func(ctx context.Context) error {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		}))
		<-started
		f.r.manager.scheduler = scheduler
		low := f.r.bindings[0]
		low.view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: -20}
		high := f.addBinding(2)
		high.view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: 10}
		order := make(chan string, 2)
		f.onPrepare = func(*segmentBinding) error { order <- "resource"; return nil }
		f.wake()
		other := scheduler.Submit(schedulerTaskFunc(func(context.Context) error { order <- "other"; return nil }), nodescheduler.WithPriority(-15))
		f.r.manager.mu.Lock()
		high.view.failed = true
		f.r.wakeLocked()
		handle := f.r.taskHandle
		f.r.manager.mu.Unlock()
		close(release)
		require.NoError(t, other.Wait(t.Context()))
		require.NoError(t, handle.Wait(t.Context()))
		require.Equal(t, "other", <-order)
		require.Equal(t, "resource", <-order)
	})
}
