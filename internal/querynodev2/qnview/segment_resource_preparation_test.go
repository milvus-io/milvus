//go:build test && dynamic

package qnview

import (
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type asyncResourcePreparer struct {
	resourceTestLoader
	readResult                     func() segments.ReadState
	bases, reads, closes, releases atomic.Int32
	basePrepare                    func(context.Context) error
	baseExecute                    func(context.Context) error
	readExecute                    func(context.Context) error
}
type asyncResourceAdmission struct{ releases *atomic.Int32 }

func (asyncResourceAdmission) InflightAtAdmission() scheduler.InflightHint {
	return scheduler.InflightHint{}
}

func (a asyncResourceAdmission) Release() scheduler.InflightHint {
	a.releases.Add(1)
	return scheduler.InflightHint{}
}

type asyncResourcePlan struct {
	owner   *asyncResourcePreparer
	execute func() error
}

func (p *asyncResourcePlan) Admit(context.Context) (scheduler.Admission, bool, error) {
	return asyncResourceAdmission{&p.owner.releases}, false, nil
}

func (p *asyncResourcePlan) Execute(context.Context) error { return p.execute() }
func (p *asyncResourcePlan) Close()                        { p.owner.closes.Add(1) }

func (p *asyncResourcePreparer) PrepareLoad(ctx context.Context, req LoadRequest, result *LoadResult) (scheduler.Prepared, error) {
	execute := p.readExecute
	if req.Base == nil {
		p.bases.Add(1)
		if p.basePrepare != nil {
			if err := p.basePrepare(ctx); err != nil {
				return nil, err
			}
		}
		execute = p.baseExecute
	} else {
		p.reads.Add(1)
	}
	return &asyncResourcePlan{owner: p, execute: func() error {
		if execute != nil {
			if err := execute(ctx); err != nil {
				return err
			}
		}
		if req.Base == nil {
			result.Base = &fakeTransformSegment{id: req.LoadInfo.SegmentID}
		}
		if p.readResult != nil {
			result.Read = p.readResult()
		} else {
			result.Read = &resourceTestRead{}
		}
		return nil
	}}, nil
}

// Occupy the shared worker without consuming the manager's preparation window.
func occupyLoadPool(t *testing.T, pool *scheduler.Pool) func() {
	t.Helper()
	s := scheduler.New(pool, func() int { return 1 })
	t.Cleanup(s.Close)
	permit, ok := s.TryPrepare(t.Context())
	require.True(t, ok)
	defer permit.Release(nil)
	started := make(chan struct{})
	_, err := permit.Submit(0, &resourceTestPlan{execute: func() error {
		close(started)
		<-permit.Context().Done()
		return nil
	}}, nil)
	require.NoError(t, err)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("competing load did not start")
	}
	return s.Close
}

func setupAsyncResourceTest(t *testing.T, p *asyncResourcePreparer, window int) (*resourceTestFixture, *scheduler.Pool) {
	pool := scheduler.NewPool(1)
	t.Cleanup(pool.Release)
	scheduler := scheduler.New(pool, func() int { return window })
	f := setupResourceManager(t, nil, p, scheduler)
	t.Cleanup(func() {
		f.manager.Close()
		require.Zero(t, testutil.ToFloat64(metrics.QueryStageInflight.WithLabelValues("queryNode", "physical_load_prepare", "total")))
		require.Zero(t, testutil.ToFloat64(metrics.QueryStageInflight.WithLabelValues("queryNode", "physical_load", "total")))
	})
	return f, pool
}

func awaitAsyncCondition(t *testing.T, fn func() bool) {
	t.Helper()
	require.Eventually(t, fn, 5*time.Second, time.Millisecond)
}

func asyncResourceState(f *resourceTestFixture, fn func(*segmentResource) bool) bool {
	f.manager.mu.Lock()
	defer f.manager.mu.Unlock()
	r := f.manager.resources[1000]
	return r != nil && fn(r)
}

func TestAsyncResourceInitialReadAndWorkerHandoff(t *testing.T) {
	mockey.PatchConvey("NodeScheduler returns while initial load waits", t, func() {
		started, finish := make(chan struct{}), make(chan struct{})
		p := &asyncResourcePreparer{baseExecute: func(ctx context.Context) error {
			close(started)
			select {
			case <-finish:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}}
		f, _ := setupAsyncResourceTest(t, p, 4)
		req := f.acquire(1, 1, 1)
		<-started
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool { return !r.scheduled && r.preparing != nil })
		})
		require.Zero(t, p.reads.Load())
		close(finish)
		f.await(t, 1)
		require.Equal(t, int32(1), p.bases.Load())
		require.Zero(t, p.reads.Load())
		require.Zero(t, f.loads.Load())
		require.Zero(t, f.prepares.Load())
		f.drop(t, req)
		awaitAsyncCondition(t, func() bool { return p.closes.Load() == 1 && p.releases.Load() == 1 })
	})
}

func TestAsyncResourceCompatibleBindingSurvivesOriginalRelease(t *testing.T) {
	mockey.PatchConvey("compatible consumer owns queued work after original exits", t, func() {
		order := make(chan string, 4)
		p := &asyncResourcePreparer{baseExecute: func(context.Context) error { order <- "base"; return nil }}
		f, pool := setupAsyncResourceTest(t, p, 4)
		release := occupyLoadPool(t, pool)
		first := f.request(1, 1, 1)
		first.Meta.TransformStartAfterTimetick = 10
		f.manager.Acquire(first)
		buffer := f.manager.buffer.(*fakeTransformLogBuffer)
		original := buffer.guard
		buffer.guard = nil
		var attempt *segmentPreparation
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool { attempt = r.preparing; return attempt != nil && attempt.handle != nil })
		})
		covering := f.request(2, 1, 1)
		covering.Meta.TransformStartAfterTimetick = 50
		f.manager.Acquire(covering)
		replay := buffer.guard
		buffer.guard = nil // The successor binds its own, later range.
		rangeReleased := func() bool {
			replay.mu.Lock()
			defer replay.mu.Unlock()
			return replay.released
		}
		registered := make(chan bool, 1)
		f.registerMock.UnPatch()
		mockey.Mock((*fakeTransformLogBuffer).RegisterSegment).To(func(_ *fakeTransformLogBuffer, _ context.Context, segment TransformSegment) (TransformRegistration, error) {
			registered <- !rangeReleased() && segment.TransformStartAfterTimeTick() == 50
			return instantTransformRegistration{}, nil
		}).Build()
		other, ok := f.manager.physicalLoadScheduler.TryPrepare(context.Background())
		require.True(t, ok)
		_, err := other.Submit(10, &asyncPriorityTask{order: order}, nil)
		require.NoError(t, err)
		second := f.request(3, 1, 1)
		second.Meta.TransformStartAfterTimetick = 30 // Covered by the new base, but wider than the retained range.
		second.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: 20}
		f.manager.Acquire(second)
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool { return len(attempt.consumersLocked()) == 3 })
		})
		guard := attempt.collection.(*fakeCollectionRuntimeGuard)
		dropped := f.beginDrop(first)
		awaitShutdown(t, dropped)
		original.mu.Lock()
		trimmed := original.released
		original.mu.Unlock()
		require.True(t, trimmed, "the view at 50 covers the certified cursor without retaining history from 10")
		f.drop(t, covering)
		guard.mu.Lock()
		released := guard.released
		guard.mu.Unlock()
		require.False(t, released, "the queued load still needs the collection")
		require.False(t, rangeReleased(), "the queued base still needs replay from 50")
		require.NoError(t, attempt.permit.Context().Err())
		require.Equal(t, int32(1), p.bases.Load())
		release()
		select {
		case first := <-order:
			require.Equal(t, "base", first)
		case <-time.After(5 * time.Second):
			t.Fatal("priority task not executed")
		}
		f.await(t, 1)
		require.True(t, <-registered, "registration must take over the original replay range")
		require.True(t, rangeReleased(), "registration now owns replay")
		awaitAsyncCondition(t, func() bool {
			guard.mu.Lock()
			defer guard.mu.Unlock()
			return guard.released
		})
		f.drop(t, second)
		require.Equal(t, int32(1), p.bases.Load())
		require.Zero(t, p.reads.Load())
	})
}

func TestReplacementWhileResolvingLoadInfo(t *testing.T) {
	mockey.PatchConvey("base selection uses the surviving view after manifest I/O", t, func() {
		p := &asyncResourcePreparer{}
		f, _ := setupAsyncResourceTest(t, p, 2)
		entered, resume := make(chan struct{}), make(chan struct{})
		var opens atomic.Int32
		f.manager.openManifest = func(ctx context.Context, _ string, _ *indexpb.StorageConfig) (*packed.LoadManifest, error) {
			if opens.Add(1) == 1 {
				close(entered)
				select {
				case <-resume:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return nil, nil
		}
		first := f.acquire(1, 1, 1)
		awaitShutdown(t, entered)
		next := f.acquire(2, 1, 1)
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool {
				return r.preparing != nil && len(r.preparing.consumersLocked()) == 2
			})
		})
		f.drop(t, first)
		close(resume)
		f.await(t, 1)
		require.EqualValues(t, 1, opens.Load(), "a detached binding must not force another attempt")
		f.drop(t, next)
	})
}

func TestSharedPreparationDropsOriginalViewBeforeHandoff(t *testing.T) {
	mockey.PatchConvey("canceling the last consumer releases the detached collection pin", t, func() {
		started := make(chan struct{})
		p := &asyncResourcePreparer{basePrepare: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}}
		f, _ := setupAsyncResourceTest(t, p, 2)
		first := f.acquire(1, 1, 1)
		awaitShutdown(t, started)
		buffer := f.manager.buffer.(*fakeTransformLogBuffer)
		replay := buffer.guard
		buffer.guard = nil
		second := f.acquire(2, 1, 1)
		var guard *fakeCollectionRuntimeGuard
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool {
				guard = r.preparing.collection.(*fakeCollectionRuntimeGuard)
				return len(r.preparing.consumersLocked()) == 2
			})
		})
		f.drop(t, first)
		guard.mu.Lock()
		retained := !guard.released
		guard.mu.Unlock()
		require.True(t, retained)
		f.drop(t, second)
		replay.mu.Lock()
		released := replay.released
		replay.mu.Unlock()
		require.True(t, released, "cancellation must release the original replay range")
		guard.mu.Lock()
		defer guard.mu.Unlock()
		require.True(t, guard.released)
		require.Zero(t, p.closes.Load())
	})
}

func TestReplacementDuringDependencyPreparation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		manifest int64
		err      error
	}{
		{"success", 1, nil},
		{"failure", 1, merr.WrapErrServiceNotReadyMsg("storage unavailable")},
		{"different revision", 2, nil},
		{"unversioned", 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runResourceSchedulingTest(t, "only exact versioned demand can retain an ongoing load", func(t *testing.T, f *resourceSchedulingFixture) {
				first := f.r.bindings[0]
				first.manifest = 1
				var next *segmentBinding
				f.onPrepare = func(*segmentBinding) error {
					next = f.addBinding(1)
					next.view.collection = nil
					next.manifest = tc.manifest
					first.view.released = true
					f.r.bindings = f.r.bindings[1:]
					f.wake()
					require.Empty(t, f.r.preparing.consumersLocked())
					return tc.err
				}
				f.wake()
				f.runNext()
				f.runNext()
				require.False(t, next.reported || next.view.failed || next.refreshSnapshot)
				require.Zero(t, next.retryAfter)
				if tc.err != nil || tc.manifest != first.manifest {
					require.Empty(t, f.r.reads)
					return
				}
				require.Len(t, f.r.reads, 1)
				next.view.collection = &fakeCollectionRuntimeGuard{schemaVersion: 1}
				f.wake()
				f.runNext()
				require.True(t, next.reported)
				require.Equal(t, 1, f.prepares)
			})
		})
	}
}

func TestPendingReplacementRetainsReadOnBoundBase(t *testing.T) {
	runResourceSchedulingTest(t, "two versions can use different reads on one base", func(t *testing.T, f *resourceSchedulingFixture) {
		base := &segmentBase{caughtUp: true}
		old := &preparedSegmentRead{base: base, schema: 1, load: 1, manifest: 1}
		next := &preparedSegmentRead{base: base, schema: 1, load: 1, manifest: 2}
		f.r.reads = []*preparedSegmentRead{old, next}
		f.r.bindings[0].prepared = old
		pending := f.addBinding(1)
		pending.view.collection, pending.manifest = nil, 2
		require.Empty(t, f.r.pruneReadsLocked())
		require.Len(t, f.r.reads, 2)
		pending.view.failed = true
		require.Len(t, f.r.pruneReadsLocked(), 1)
		require.Same(t, old, f.r.reads[0])
	})
}

func TestAsyncResourceIncompatibleBindingsSerialize(t *testing.T) {
	mockey.PatchConvey("one outstanding prepare per segment and reuse retained", t, func() {
		firstStarted, finish := make(chan struct{}), make(chan struct{})
		var once sync.Once
		p := &asyncResourcePreparer{baseExecute: func(ctx context.Context) error {
			once.Do(func() { close(firstStarted) })
			select {
			case <-finish:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}}
		f, _ := setupAsyncResourceTest(t, p, 4)
		first := f.acquire(1, 1, 1)
		<-firstStarted
		second := f.acquire(2, 2, 1)
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool { return len(r.bindings) == 2 && r.bindings[1].view.collection != nil })
		})
		require.Equal(t, int32(1), p.bases.Load())
		require.Zero(t, p.reads.Load())
		close(finish)
		versions := []int32{}
		for range 2 {
			select {
			case version := <-f.ready:
				versions = append(versions, version)
			case <-time.After(5 * time.Second):
				t.Fatal("read did not become ready")
			}
		}
		require.ElementsMatch(t, []int32{1, 2}, versions)
		require.Equal(t, int32(1), p.bases.Load())
		require.Equal(t, int32(1), p.reads.Load())
		f.drop(t, first)
		f.drop(t, second)
	})
}

func TestPreparationWindowReleaseWakesReconcile(t *testing.T) {
	runResourceSchedulingTest(t, "capacity waits leave the failure budget alone", func(t *testing.T, f *resourceSchedulingFixture) {
		s := f.r.manager.physicalLoadScheduler
		held, ok := s.TryPrepare(t.Context())
		require.True(t, ok)
		defer held.Release(nil)
		other := make(chan struct{}, 1)
		defer s.OnPreparationAvailable(10, func() { other <- struct{}{} }).Stop(false)
		f.wake()
		f.runNext()
		require.Nil(t, f.r.bindings[0].retryBackoff)
		require.Empty(t, f.queue)
		require.Empty(t, f.timers, "no per-segment timer for capacity")
		// A higher-priority binding arrives while the resource is still waiting.
		f.addBinding(2).view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: 20}
		f.wake()
		f.runNext()
		held.Release(nil)
		synctest.Wait()
		require.Len(t, f.queue, 1)
		require.Empty(t, other)
		f.runNext()
		synctest.Wait()
		require.Equal(t, 1, f.prepares)
		require.Len(t, other, 1)
	})
}

func TestPreparationWindowKeepsAgeAcrossReconciles(t *testing.T) {
	runResourceSchedulingTest(t, "refreshing priority keeps the original place among peers", func(t *testing.T, f *resourceSchedulingFixture) {
		s := f.r.manager.physicalLoadScheduler
		held, ok := s.TryPrepare(t.Context())
		require.True(t, ok)
		defer held.Release(nil)
		f.wake()
		f.runNext()
		peer := make(chan struct{}, 1)
		defer s.OnPreparationAvailable(10, func() { peer <- struct{}{} }).Stop(false)
		f.addBinding(2).view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: 10}
		for range 3 {
			f.wake()
			f.runNext()
		}
		held.Release(nil)
		synctest.Wait()
		require.Empty(t, peer)
		require.Len(t, f.queue, 1)
		f.runNext()
		synctest.Wait()
		require.Len(t, peer, 1)
	})
}

func TestUnusedPreparationWakeMovesToNextResource(t *testing.T) {
	for _, name := range []string{"before callback", "before reconcile", "shutdown"} {
		t.Run(name, func(t *testing.T) {
			runResourceSchedulingTest(t, "unused capacity moves on without waiting for the timer", func(t *testing.T, f *resourceSchedulingFixture) {
				s := f.r.manager.physicalLoadScheduler
				held, ok := s.TryPrepare(t.Context())
				require.True(t, ok)
				defer held.Release(nil)
				f.wake()
				f.runNext()
				next := make(chan struct{}, 1)
				defer s.OnPreparationAvailable(0, func() { next <- struct{}{} }).Stop(false)
				f.r.manager.mu.Lock()
				held.Release(nil)
				switch name {
				case "before callback":
					f.r.bindings = nil
					f.r.closeLocked()
				case "shutdown":
					f.r.manager.closed = true
					f.r.cancel()
				}
				f.r.manager.mu.Unlock()
				synctest.Wait()
				if name == "before reconcile" {
					f.r.bindings[0].view.failed = true
					f.runNext()
					synctest.Wait()
				}
				if name == "shutdown" {
					require.Empty(t, next)
				} else {
					require.Len(t, next, 1)
				}
				require.Zero(t, f.prepares)
			})
		})
	}
}

func TestCanceledResourceDoesNotWaitForPreparation(t *testing.T) {
	runResourceSchedulingTest(t, "cancellation is not preparation contention", func(t *testing.T, f *resourceSchedulingFixture) {
		f.r.cancel()
		f.wake()
		f.runNext()
		synctest.Wait()
		require.Empty(t, f.queue)
		require.Empty(t, f.timers)
		require.Nil(t, f.r.retry)
	})
}

func TestAsyncResourceWindowFullBackoffKeepsSnapshot(t *testing.T) {
	mockey.PatchConvey("bounded preparation refuses without metadata retry storm", t, func() {
		p := &asyncResourcePreparer{}
		f, _ := setupAsyncResourceTest(t, p, 1)
		held, ok := f.manager.physicalLoadScheduler.TryPrepare(context.Background())
		require.True(t, ok)
		defer held.Release(nil)
		req := f.acquire(1, 1, 1)
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool {
				return r.snapshot == nil && r.preparing == nil && r.retry != nil && r.retry.permitWait != nil && !r.scheduled
			})
		})
		require.Zero(t, f.gets.Load())
		require.Zero(t, p.bases.Load())
		require.True(t, asyncResourceState(f, func(r *segmentResource) bool { return !r.bindings[0].refreshSnapshot && !r.dirty }))
		held.Release(nil)
		f.await(t, 1)
		f.drop(t, req)
		require.Equal(t, int32(1), f.gets.Load())
	})
}

func TestAsyncResourceReleaseCancelsQueuedAndRunning(t *testing.T) {
	for _, queued := range []bool{true, false} {
		t.Run(map[bool]string{true: "queued", false: "running"}[queued], func(t *testing.T) {
			mockey.PatchConvey("release joins physical ownership", t, func() {
				started := make(chan struct{})
				p := &asyncResourcePreparer{baseExecute: func(ctx context.Context) error { close(started); <-ctx.Done(); return ctx.Err() }}
				f, pool := setupAsyncResourceTest(t, p, 2)
				if queued {
					occupyLoadPool(t, pool)
				}
				req := f.acquire(1, 1, 1)
				if queued {
					awaitAsyncCondition(t, func() bool {
						return asyncResourceState(f, func(r *segmentResource) bool { return r.preparing != nil && r.preparing.handle != nil })
					})
				} else {
					<-started
				}
				f.drop(t, req)
				require.Equal(t, int32(1), p.closes.Load())
				if !queued {
					awaitAsyncCondition(t, func() bool { return p.releases.Load() == 1 })
				}
				require.Zero(t, p.reads.Load())
			})
		})
	}
}

func TestAsyncResourcePrepareFailureRefreshesSnapshot(t *testing.T) {
	mockey.PatchConvey("preparation failure refreshes stale metadata before retry", t, func() {
		failures := metrics.QueryStageDuration.WithLabelValues("queryNode", "physical_load", "total", "error").(prometheus.Metric)
		var before, after dto.Metric
		require.NoError(t, failures.Write(&before))
		var calls atomic.Int32
		var f *resourceTestFixture
		p := &asyncResourcePreparer{basePrepare: func(context.Context) error {
			if calls.Add(1) == 1 {
				f.manifest.Store(2)
				return merr.WrapErrServiceNotReadyMsg("artifact referenced by stale manifest was removed")
			}
			return nil
		}}
		f, _ = setupAsyncResourceTest(t, p, 2)
		req := f.acquire(1, 1, 1)
		f.await(t, 1)
		require.True(t, asyncResourceState(f, func(r *segmentResource) bool {
			return len(r.bases) == 1 && snapshotManifestVersion(r.bases[0].snapshot) == 2
		}))
		f.drop(t, req)
		require.NoError(t, failures.Write(&after))
		require.Equal(t, before.GetHistogram().GetSampleCount()+1, after.GetHistogram().GetSampleCount())
		require.Equal(t, int32(2), calls.Load())
		require.Equal(t, int32(2), f.gets.Load())
	})
}

type asyncPinnedRead struct {
	resourceTestRead
	retained, unretained atomic.Int32
}

func (r *asyncPinnedRead) RetainReadState() func() {
	r.retained.Add(1)
	return func() { r.unretained.Add(1) }
}
func (r *asyncPinnedRead) ReleaseReadState() {}

func TestAsyncResourceReadReleasesSourceBeforeQueueing(t *testing.T) {
	mockey.PatchConvey("queued read holds the base and owns its fork", t, func() {
		source := &asyncPinnedRead{}
		p := &asyncResourcePreparer{readResult: func() segments.ReadState { return source }}
		f, pool := setupAsyncResourceTest(t, p, 4)
		first := f.acquire(1, 1, 1)
		f.await(t, 1)
		awaitAsyncCondition(t, func() bool { return asyncResourceState(f, func(r *segmentResource) bool { return r.preparing == nil }) })
		release := occupyLoadPool(t, pool)
		second := f.acquire(2, 2, 1)
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool {
				return r.preparing != nil && r.preparing.handle != nil && r.preparing.target.base != nil && r.preparing.target.base.operationRefs == 1
			})
		})
		require.Equal(t, int32(1), source.retained.Load())
		require.Equal(t, int32(1), source.unretained.Load())
		f.drop(t, first)
		release()
		f.await(t, 2)
		f.drop(t, second)
		require.Equal(t, int32(1), source.unretained.Load())
	})
}

func TestAsyncResourceCloseJoinsRunningCleanup(t *testing.T) {
	mockey.PatchConvey("manager Close owns scheduler drain", t, func() {
		started, canceled, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
		p := &asyncResourcePreparer{baseExecute: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			close(canceled)
			<-finish
			return ctx.Err()
		}}
		f, _ := setupAsyncResourceTest(t, p, 2)
		f.acquire(1, 1, 1)
		<-started
		closed := make(chan struct{})
		go func() { f.manager.Close(); close(closed) }()
		<-canceled
		select {
		case <-closed:
			t.Fatal("Close returned while execution still owns resources")
		default:
		}
		close(finish)
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatal("Close did not drain")
		}
		require.Equal(t, int32(1), p.closes.Load())
		awaitAsyncCondition(t, func() bool { return p.releases.Load() == 1 })
	})
}

func TestAsyncResourceManifestOwnedAcrossQueueAndExecution(t *testing.T) {
	mockey.PatchConvey("manifest remains open until completion cleanup", t, func() {
		dir := t.TempDir()
		config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
		path, err := packed.CreateManifestForSegment(filepath.Join(dir, "segment"), []string{"100"}, "parquet", []packed.Fragment{{FilePath: filepath.Join(dir, "data.parquet"), EndRow: 10}}, config)
		require.NoError(t, err)
		_, version, err := packed.UnmarshalManifestPath(path)
		require.NoError(t, err)
		var mu sync.Mutex
		var manifests []*packed.LoadManifest
		started, finish := make(chan struct{}), make(chan struct{})
		p := &asyncResourcePreparer{basePrepare: func(ctx context.Context) error {
			manifest := packed.LoadManifestFromContext(ctx, path)
			require.NotNil(t, manifest)
			require.NotNil(t, manifest.Native())
			return nil
		}, baseExecute: func(ctx context.Context) error {
			manifest := packed.LoadManifestFromContext(ctx, path)
			require.NotNil(t, manifest)
			require.NotNil(t, manifest.Native())
			close(started)
			select {
			case <-finish:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}}
		f, _ := setupAsyncResourceTest(t, p, 2)
		f.getMock.To(func(_ *resourceTestMetadata, _ context.Context, cid, sid int64) (SegmentLoadInfoSnapshot, error) {
			snapshot := resourceSnapshot(cid, sid, version)
			snapshot.LoadInfo.ManifestPath = path
			return snapshot, nil
		})
		f.manager.openManifest = func(ctx context.Context, path string, _ *indexpb.StorageConfig) (*packed.LoadManifest, error) {
			manifest, err := packed.OpenLoadManifest(ctx, path, config)
			mu.Lock()
			manifests = append(manifests, manifest)
			mu.Unlock()
			return manifest, err
		}
		req := f.request(1, 1, 1)
		req.View.Partitions[0].SegmentManifestVersions = []int64{version}
		f.manager.Acquire(req)
		<-started
		mu.Lock()
		require.Len(t, manifests, 1)
		require.NotNil(t, manifests[0].Native())
		mu.Unlock()
		close(finish)
		f.await(t, 1)
		f.drop(t, req)
		mu.Lock()
		defer mu.Unlock()
		require.Len(t, manifests, 1)
		for _, manifest := range manifests {
			require.Nil(t, manifest.Native())
		}
	})
}

func TestAsyncResourceStaleCompletionDoesNotReplaceAttempt(t *testing.T) {
	mockey.PatchConvey("late completion only cleans its own references", t, func() {
		var destroyed atomic.Int32
		mockey.Mock((*fakeTransformSegment).Release).To(func(*fakeTransformSegment, context.Context) error { destroyed.Add(1); return nil }).Build()
		pool := scheduler.NewPool(1)
		defer pool.Release()
		s := scheduler.New(pool, func() int { return 1 })
		defer s.Close()
		permit, ok := s.TryPrepare(t.Context())
		require.True(t, ok)
		defer permit.Release(nil)
		manager := &SegmentResourceManager{}
		view := &viewResources{operationRefs: 1, dependenciesDone: make(chan struct{})}
		r := &segmentResource{manager: manager, ctx: t.Context()}
		current := &segmentPreparation{}
		r.preparing = current
		r.operations.Add(1)
		attempt := &segmentPreparation{resource: r, binding: &segmentBinding{view: view}, permit: permit, result: LoadResult{Base: &fakeTransformSegment{}}}
		attempt.complete(nil)
		attempt.complete(nil)
		require.NoError(t, permit.Context().Err())
		permit.Release(nil)
		require.ErrorIs(t, permit.Context().Err(), context.Canceled)
		require.Same(t, current, r.preparing)
		require.Equal(t, int32(1), destroyed.Load())
		require.Zero(t, view.operationRefs)
		r.operations.Wait()
	})
}

type asyncPriorityTask struct{ order chan string }

func (*asyncPriorityTask) Admit(context.Context) (scheduler.Admission, bool, error) {
	return nil, false, nil
}
func (p *asyncPriorityTask) Execute(context.Context) error { p.order <- "other"; return nil }
func (*asyncPriorityTask) Close()                          {}

func TestAsyncResourceReplansWithoutMetadataRefresh(t *testing.T) {
	mockey.PatchConvey("a local resize only invalidates the resource estimate", t, func() {
		p := &asyncResourcePreparer{}
		var calls atomic.Int32
		mockey.Mock((*asyncResourcePlan).Admit).To(func(_ *asyncResourcePlan, _ context.Context) (scheduler.Admission, bool, error) {
			if calls.Add(1) == 1 {
				return nil, false, merr.Wrap(&scheduler.StaleEstimateError{}, "executor grew")
			}
			return asyncResourceAdmission{&p.releases}, false, nil
		}).Build()
		backoff := mockey.Mock((*segmentBinding).backoffLocked).Return().Build()
		f, _ := setupAsyncResourceTest(t, p, 1)
		req := f.acquire(1, 1, 1)
		f.await(t, 1)
		f.drop(t, req)
		require.EqualValues(t, 2, p.bases.Load())
		require.EqualValues(t, 2, p.closes.Load())
		require.EqualValues(t, 1, f.gets.Load())
		require.Zero(t, backoff.Times())
	})
}

func TestAsyncResourceExecutionFailureRefreshesMetadata(t *testing.T) {
	mockey.PatchConvey("execution failure follows the existing metadata retry path", t, func() {
		var calls atomic.Int32
		p := &asyncResourcePreparer{baseExecute: func(context.Context) error {
			if calls.Add(1) == 1 {
				return merr.WrapErrServiceInternalMsg("artifact unavailable")
			}
			return nil
		}}
		f, _ := setupAsyncResourceTest(t, p, 2)
		req := f.acquire(1, 1, 1)
		f.await(t, 1)
		f.drop(t, req)
		require.Equal(t, int32(2), f.gets.Load())
		require.Equal(t, int32(2), p.bases.Load())
		awaitAsyncCondition(t, func() bool { return p.releases.Load() == 2 })
	})
}

func TestAsyncResourceReleaseDuringPlanPreparation(t *testing.T) {
	mockey.PatchConvey("unsubmitted permit and view are joined on cancellation", t, func() {
		started := make(chan struct{})
		p := &asyncResourcePreparer{basePrepare: func(ctx context.Context) error { close(started); <-ctx.Done(); return ctx.Err() }}
		f, _ := setupAsyncResourceTest(t, p, 1)
		req := f.acquire(1, 1, 1)
		<-started
		require.Equal(t, float64(1), testutil.ToFloat64(metrics.QueryStageInflight.WithLabelValues("queryNode", "physical_load", "total")))
		f.drop(t, req)
		require.Zero(t, p.closes.Load())
		require.Zero(t, p.releases.Load())
		permit, ok := f.manager.physicalLoadScheduler.TryPrepare(context.Background())
		require.True(t, ok)
		permit.Release(nil)
	})
}

func TestAsyncResourceWindowCoversMetadataAndPlanIO(t *testing.T) {
	mockey.PatchConvey("one permit spans metadata fetch and plan preparation", t, func() {
		fetching, finishFetch, preparing, finishPrepare := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
		var gets, prepares atomic.Int32
		p := &asyncResourcePreparer{basePrepare: func(ctx context.Context) error {
			if prepares.Add(1) == 1 {
				close(preparing)
				select {
				case <-finishPrepare:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}}
		f, _ := setupAsyncResourceTest(t, p, 1)
		f.getMock.To(func(_ *resourceTestMetadata, ctx context.Context, cid, sid int64) (SegmentLoadInfoSnapshot, error) {
			if gets.Add(1) == 1 {
				close(fetching)
				select {
				case <-finishFetch:
				case <-ctx.Done():
					return SegmentLoadInfoSnapshot{}, ctx.Err()
				}
			}
			return resourceSnapshot(cid, sid, 1), nil
		})
		first := f.acquire(1, 1, 1)
		<-fetching
		second := f.request(2, 1, 1)
		second.View.Partitions[0].SegmentIds = []int64{1001}
		f.manager.Acquire(second)
		awaitAsyncCondition(t, func() bool {
			f.manager.mu.Lock()
			defer f.manager.mu.Unlock()
			r := f.manager.resources[1001]
			return r != nil && r.retry != nil && r.retry.permitWait != nil
		})
		require.Equal(t, int32(1), gets.Load())
		require.Zero(t, prepares.Load())
		close(finishFetch)
		<-preparing
		require.Equal(t, int32(1), gets.Load())
		denied, ok := f.manager.physicalLoadScheduler.TryPrepare(context.Background())
		require.False(t, ok)
		require.Nil(t, denied)
		close(finishPrepare)
		f.await(t, 1)
		f.await(t, 1)
		f.drop(t, first)
		f.drop(t, second)
		require.Equal(t, int32(2), gets.Load())
	})
}

func TestAsyncResourceWindowDoesNotBlockReadyPublication(t *testing.T) {
	mockey.PatchConvey("ready bindings and cleanup do not consume preparation permits", t, func() {
		p := &asyncResourcePreparer{}
		f, _ := setupAsyncResourceTest(t, p, 1)
		first := f.acquire(1, 1, 1)
		f.await(t, 1)
		var held *scheduler.Permit
		awaitAsyncCondition(t, func() bool {
			var ok bool
			held, ok = f.manager.physicalLoadScheduler.TryPrepare(context.Background())
			return ok
		})
		defer held.Release(nil)
		second := f.acquire(2, 1, 1)
		f.await(t, 1)
		require.Equal(t, int32(1), f.gets.Load())
		require.Zero(t, p.reads.Load())
		f.drop(t, first)
		f.drop(t, second)
		require.Equal(t, int32(1), f.releases.Load())
	})
}

func TestAsyncResourceNodeTaskCancellationBoundary(t *testing.T) {
	for _, duringPrepare := range []bool{true, false} {
		t.Run(map[bool]string{true: "preparing", false: "handed_off"}[duringPrepare], func(t *testing.T) {
			mockey.PatchConvey("NodeScheduler cancellation ends at handoff", t, func() {
				entered := make(chan struct{})
				p := &asyncResourcePreparer{}
				if duringPrepare {
					// Native preparation can succeed after cancellation. The caller
					// still owns the unsubmitted plan and must close it.
					p.basePrepare = func(ctx context.Context) error { close(entered); <-ctx.Done(); return nil }
				} else {
					p.baseExecute = func(ctx context.Context) error { close(entered); return ctx.Err() }
				}
				f, pool := setupAsyncResourceTest(t, p, 2)
				queue := make(chan nodescheduler.Task, 10)
				mockey.Mock((*resourceSchedulingTestScheduler).Submit).To(func(_ *resourceSchedulingTestScheduler, task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
					queue <- task
					return nil
				}).Build()
				f.manager.nodeScheduler = &resourceSchedulingTestScheduler{}
				var release func()
				if !duringPrepare {
					release = occupyLoadPool(t, pool)
				}
				req := f.acquire(1, 1, 1)
				awaitAsyncCondition(t, func() bool {
					return asyncResourceState(f, func(r *segmentResource) bool { return r.bindings[0].view.collection != nil })
				})
				task := <-queue
				nodeCtx, cancel := context.WithCancel(context.Background())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- task.Execute(nodeCtx) }()
				if duringPrepare {
					<-entered
					cancel()
					require.NoError(t, <-done)
					require.EqualValues(t, 1, p.closes.Load())
					require.Zero(t, p.releases.Load())
					require.True(t, asyncResourceState(f, func(r *segmentResource) bool { return r.preparing == nil }))
				} else {
					require.NoError(t, <-done)
					cancel()
					require.True(t, asyncResourceState(f, func(r *segmentResource) bool { return r.preparing != nil && r.preparing.permit.Context().Err() == nil }))
					release()
					select {
					case <-entered:
					case <-time.After(5 * time.Second):
						t.Fatal("handoff canceled with NodeScheduler task")
					}
				}
				f.drop(t, req)
			})
		})
	}
}

func TestQueuedLoadRequiresViewDeleteCoverage(t *testing.T) {
	req := (&resourceTestFixture{}).request(2, 1, 1)
	b := &segmentBinding{manifest: 1, view: &viewResources{req: req, collection: &fakeCollectionRuntimeGuard{}}}
	snapshot := resourceSnapshot(1, 1000, 1)
	a := &segmentPreparation{resource: &segmentResource{}, target: preparedSegmentRead{schema: 1, load: 1, manifest: 1, snapshot: &snapshot}}

	req.Meta.TransformStartAfterTimetick = 200
	require.False(t, a.needsAttemptLocked(b), "a new base only certifies deletes through 50")
	req.Meta.TransformStartAfterTimetick = 50
	require.True(t, a.needsAttemptLocked(b))

	// An incremental plan shares the selected base's deletes, even if
	// the manifest used to prepare the plan certifies a later cursor.
	reg := newFakeTransformRegistration()
	a.target.base = &segmentBase{segment: &fakeTransformSegment{startAfter: 10}, caughtUp: true, registration: reg}
	reg.appliedTimeTick.Store(49)
	require.False(t, a.needsAttemptLocked(b))
	reg.appliedTimeTick.Store(50)
	require.True(t, a.needsAttemptLocked(b))
}

func TestNewerAttemptExcludesViewWaitingForCatchup(t *testing.T) {
	binding := func(version int64) *segmentBinding {
		return &segmentBinding{manifest: version, view: &viewResources{
			req:        (&resourceTestFixture{}).request(version, 1, 1),
			collection: &fakeCollectionRuntimeGuard{schemaVersion: 1},
			buffer:     shareReplayRange(&fakeTransformLogGuard{}),
		}}
	}
	older, newer := binding(1), binding(2)
	r := &segmentResource{bindings: []*segmentBinding{older, newer}}
	a := &segmentPreparation{resource: r, target: preparedSegmentRead{schema: 1, load: 1, manifest: 2}}
	require.Len(t, a.consumersLocked(), 2)
	r.reads = []*preparedSegmentRead{{schema: 1, load: 1, manifest: 1, base: &segmentBase{catchupRunning: true}}}
	consumers := a.consumersLocked()
	require.Len(t, consumers, 1)
	require.Same(t, newer, consumers[0])

	pending := binding(2)
	pending.view.collection = nil
	r.bindings = append(r.bindings, pending)
	retry := time.Now().Add(time.Second)
	older.retryAfter, newer.retryAfter, pending.retryAfter = retry, retry, retry
	require.True(t, a.acceptReadLocked())
	require.Equal(t, retry, older.retryAfter)
	require.Zero(t, newer.retryAfter)
	require.Equal(t, retry, pending.retryAfter)
	newer.view.released = true
	require.True(t, a.acceptReadLocked())
	pending.view.released = true
	require.False(t, a.acceptReadLocked())
}

func TestPublishDuringPreparationPrefersReadyReadOverFailedCatchup(t *testing.T) {
	failed := make(chan struct{})
	v := &viewResources{
		ctx: t.Context(), req: (&resourceTestFixture{}).request(1, 1, 1),
		collection: &fakeCollectionRuntimeGuard{schemaVersion: 1}, buffer: shareReplayRange(&fakeTransformLogGuard{}),
	}
	v.req.OnUnrecoverable = func() { close(failed) }
	v.req.OnReady = nil
	b := &segmentBinding{manifest: 1, view: v}
	bad := &preparedSegmentRead{schema: 1, load: 1, manifest: 1, base: &segmentBase{catchupErr: context.Canceled}}
	ready := &preparedSegmentRead{schema: 1, load: 1, manifest: 2, base: &segmentBase{caughtUp: true}}
	r := &segmentResource{manager: &SegmentResourceManager{}, bindings: []*segmentBinding{b}, reads: []*preparedSegmentRead{bad, ready}}
	r.publishReadyLocked()
	require.Same(t, ready, b.prepared)
	b.prepared = nil
	r.reads = r.reads[:1]
	r.publishReadyLocked()
	select {
	case <-failed:
	case <-time.After(5 * time.Second):
		t.Fatal("failed catch-up was not reported")
	}
}

func TestInvalidManifestDoesNotFailViewUsingNewerSnapshot(t *testing.T) {
	runResourceSchedulingTest(t, "a reusable read can come from a different snapshot", func(t *testing.T, f *resourceSchedulingFixture) {
		old, latest := f.snapshot(1), f.snapshot(2)
		f.r.snapshot = &latest
		exact, minimum := f.r.bindings[0], f.addBinding(1)
		exact.snapshot = &old
		minimum.manifest = 1
		f.onPrepare = func(b *segmentBinding) error {
			if b == exact {
				return &invalidManifestIndexesError{merr.ErrDataIntegrity}
			}
			return nil
		}
		f.wake()
		f.runNext()
		require.True(t, exact.view.failed)
		require.False(t, minimum.view.failed)
		f.runNext()
		f.runNext()
		require.NotNil(t, minimum.prepared)
		require.EqualValues(t, 2, minimum.prepared.manifest)
	})
}

func TestAsyncInvalidManifestFailsMatchingViewsTogether(t *testing.T) {
	mockey.PatchConvey("missing index manifest fails both consumers in one attempt", t, func() {
		f, _ := setupAsyncResourceTest(t, &asyncResourcePreparer{}, 2)
		f.getMock.To(func(_ *resourceTestMetadata, _ context.Context, cid, sid int64) (SegmentLoadInfoSnapshot, error) {
			f.gets.Add(1)
			snapshot := resourceSnapshot(cid, sid, 1)
			snapshot.ManifestIndexes = &querypb.QueryViewManifestIndexes{}
			return snapshot, nil
		})
		resume := make(chan struct{})
		f.manager.openManifest = func(ctx context.Context, _ string, _ *indexpb.StorageConfig) (*packed.LoadManifest, error) {
			select {
			case <-resume:
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		var failed atomic.Int32
		first, second := f.request(1, 1, 1), f.request(2, 1, 1)
		first.OnUnrecoverable = func() { failed.Add(1) }
		second.OnUnrecoverable = first.OnUnrecoverable
		f.manager.Acquire(first)
		f.manager.Acquire(second)
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool {
				return r.preparing != nil && len(r.preparing.consumersLocked()) == 2
			})
		})
		close(resume)
		awaitAsyncCondition(t, func() bool { return failed.Load() == 2 })
		require.EqualValues(t, 1, f.gets.Load())
		f.drop(t, first)
		f.drop(t, second)
	})
}

func TestAsyncSharedFailureRefreshesCompatibleBindingsOnce(t *testing.T) {
	mockey.PatchConvey("one fresh snapshot satisfies both retries", t, func() {
		started, resume := make(chan struct{}), make(chan struct{})
		var attempts atomic.Int32
		p := &asyncResourcePreparer{basePrepare: func(ctx context.Context) error {
			if attempts.Add(1) != 1 {
				return nil
			}
			close(started)
			select {
			case <-resume:
				return merr.WrapErrServiceNotReadyMsg("stale metadata")
			case <-ctx.Done():
				return ctx.Err()
			}
		}}
		f, _ := setupAsyncResourceTest(t, p, 2)
		first := f.acquire(1, 1, 1)
		<-started
		second := f.acquire(2, 1, 1)
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool {
				return r.preparing != nil && len(r.preparing.consumersLocked()) == 2
			})
		})
		close(resume)
		f.await(t, 1)
		f.await(t, 1)
		require.True(t, asyncResourceState(f, func(r *segmentResource) bool {
			return !r.bindings[0].refreshSnapshot && !r.bindings[1].refreshSnapshot
		}))
		require.EqualValues(t, 2, f.gets.Load())
		f.drop(t, first)
		f.drop(t, second)
	})
}

func TestMetadataFailureYieldsPreparationPermit(t *testing.T) {
	runResourceSchedulingTest(t, "failed metadata fetch releases its permit and backs off all consumers", func(t *testing.T, f *resourceSchedulingFixture) {
		scheduler := f.r.manager.physicalLoadScheduler
		first, second := f.r.bindings[0], f.addBinding(2)
		gets := 0
		f.getMock.To(func(*resourceTestMetadata, context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
			gets++
			return SegmentLoadInfoSnapshot{}, merr.WrapErrServiceNotReadyMsg("metadata unavailable")
		})
		f.wake()
		f.runNext()
		require.Equal(t, 1, gets)
		require.Empty(t, f.queue)
		require.Len(t, f.timers, 1)
		requireResourceRetryDelay(t, time.Until(first.retryAfter), 200*time.Millisecond)
		require.Equal(t, first.retryAfter, second.retryAfter)
		permit, ok := scheduler.TryPrepare(t.Context())
		require.True(t, ok)
		permit.Release(nil)
		time.Sleep(time.Until(first.retryAfter))
		f.timers[0]()
		f.runNext()
		require.Equal(t, 2, gets)
		requireResourceRetryDelay(t, time.Until(second.retryAfter), 400*time.Millisecond)
		require.Equal(t, first.retryAfter, second.retryAfter)
	})
}

func TestMetadataFetchSharesManifestVersion(t *testing.T) {
	runResourceSchedulingTest(t, "one descriptor decode for a shared fetch", func(t *testing.T, f *resourceSchedulingFixture) {
		current := f.snapshot(1)
		f.r.snapshot = &current
		f.r.bindings[0].manifest = 2
		for i := int32(2); i <= 64; i++ {
			f.addBinding(i).manifest = 2
		}
		decode := mockey.Mock(snapshotManifestVersion).IncludeCurrentGoRoutine().Return(int64(1)).Build()
		f.getMock.To(func(*resourceTestMetadata, context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
			return SegmentLoadInfoSnapshot{}, merr.WrapErrServiceNotReadyMsg("metadata unavailable")
		})
		f.wake()
		f.runNext()
		require.Equal(t, 1, f.getMock.Times())
		require.Equal(t, 1, decode.Times())
		require.NotZero(t, f.r.bindings[63].retryAfter)
	})
}

func TestMetadataFetchBackoffScope(t *testing.T) {
	for _, tc := range []struct {
		name          string
		current       uint64
		minimum       int64
		refresh, late bool
		cursor        uint64
	}{
		{name: "unversioned waiter rejects a manifest regression", current: 3},
		{name: "versioned refresh rejects a manifest regression", current: 3, minimum: 2, refresh: true},
		{name: "lower minimum version refresh", current: 2, minimum: 2, refresh: true},
		{name: "first request for a newer version", current: 1, minimum: 2},
		{name: "same revision with newer replay cursor", current: 2, minimum: 2, cursor: 200},
		{name: "late request for a newer version", current: 1, minimum: 2, late: true},
	} {
		runResourceSchedulingTest(t, tc.name, func(t *testing.T, f *resourceSchedulingFixture) {
			current := f.snapshot(tc.current)
			f.r.snapshot = &current
			first := f.r.bindings[0]
			first.manifest, first.refreshSnapshot = 3, true
			var second *segmentBinding
			if !tc.late {
				second = f.addBinding(2)
				second.manifest, second.refreshSnapshot = tc.minimum, tc.refresh
				second.view.req.Meta.TransformStartAfterTimetick = tc.cursor
			}
			f.getMock.To(func(*resourceTestMetadata, context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
				if tc.late && second == nil {
					second = f.addBinding(2)
					second.manifest = tc.minimum
					f.wake()
				}
				response := f.snapshot(2)
				if tc.cursor != 0 {
					response.LoadInfo.TransformStartAfterTimetick = tc.cursor
				}
				return response, nil
			})
			f.wake()
			f.runNext()
			require.True(t, first.retryAfter.After(time.Now()))
			require.True(t, first.refreshSnapshot)
			if tc.current > 2 {
				require.Same(t, &current, f.r.snapshot)
				require.Equal(t, first.retryAfter, second.retryAfter)
				require.Nil(t, second.snapshot)
				require.Nil(t, second.prepared)
				require.Empty(t, f.queue)
				return
			}
			f.runNext()
			require.True(t, second.reported)
			require.EqualValues(t, 2, second.prepared.manifest)
			require.Equal(t, 1, f.getMock.Times())
		})
	}
	runResourceSchedulingTest(t, "missing replay cursor affects original consumers only", func(t *testing.T, f *resourceSchedulingFixture) {
		first, second := f.r.bindings[0], f.addBinding(2)
		second.manifest = 1
		var late *segmentBinding
		f.getMock.To(func(*resourceTestMetadata, context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
			late = f.addBinding(3)
			snapshot := f.snapshot(1)
			snapshot.LoadInfo.TransformStartAfterTimetick = 0
			return snapshot, nil
		})
		f.wake()
		f.runNext()
		require.True(t, first.retryAfter.After(time.Now()))
		require.Equal(t, first.retryAfter, second.retryAfter)
		require.Zero(t, late.retryAfter)
	})
	runResourceSchedulingTest(t, "cursor lag does not delay a covered binding", func(t *testing.T, f *resourceSchedulingFixture) {
		first, second := f.r.bindings[0], f.addBinding(2)
		first.manifest, second.manifest = 1, 1
		first.view.req.Meta.TransformStartAfterTimetick = 80
		second.view.req.Meta.TransformStartAfterTimetick = 50
		f.wake()
		f.runNext()
		require.True(t, first.retryAfter.After(time.Now()))
		require.Zero(t, second.retryAfter)
		f.runNext()
		require.True(t, second.reported)
		require.Equal(t, 1, f.getMock.Times())
	})
	runResourceSchedulingTest(t, "manifest lag does not delay a satisfied binding", func(t *testing.T, f *resourceSchedulingFixture) {
		first, second, third := f.r.bindings[0], f.addBinding(2), f.addBinding(3)
		first.manifest, second.manifest, third.manifest = 2, 1, 3
		f.wake()
		f.runNext()
		require.True(t, first.retryAfter.After(time.Now()))
		require.Equal(t, first.retryAfter, third.retryAfter)
		require.Zero(t, second.retryAfter)
		f.runNext()
		require.True(t, second.reported)
	})
	runResourceSchedulingTest(t, "selected binding is satisfied but other consumers need a newer manifest", func(t *testing.T, f *resourceSchedulingFixture) {
		first, second, third := f.r.bindings[0], f.addBinding(2), f.addBinding(3)
		first.manifest, second.manifest, third.manifest = 1, 2, 2
		f.wake()
		f.runNext()
		require.True(t, first.reported)
		require.True(t, second.retryAfter.After(time.Now()))
		require.Equal(t, second.retryAfter, third.retryAfter)
		f.runNext()
		require.Equal(t, 1, f.getMock.Times())
	})
}

func TestSharedPhysicalFailurePreservesPendingRefresh(t *testing.T) {
	runResourceSchedulingTest(t, "a new binding cannot defer an existing refresh of the failed revision", func(t *testing.T, f *resourceSchedulingFixture) {
		first := f.r.bindings[0]
		first.manifest = 1
		f.onPrepare = func(*segmentBinding) error { return merr.WrapErrServiceNotReadyMsg("artifact removed") }
		f.wake()
		f.runNext()
		f.runNext()
		deadline := first.retryAfter
		require.True(t, first.refreshSnapshot)

		second := f.addBinding(1)
		second.manifest = 1
		time.Sleep(time.Until(deadline) / 2)
		f.wake()
		f.runNext()
		f.runNext()
		require.Equal(t, deadline, first.retryAfter)
		require.True(t, second.refreshSnapshot)
		require.Equal(t, 1, f.getMock.Times())

		f.onPrepare = nil
		f.getMock.To(func(*resourceTestMetadata, context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
			return f.snapshot(2), nil
		})
		time.Sleep(time.Until(deadline))
		f.timers[len(f.timers)-1]()
		f.runNext()
		require.True(t, first.reported && second.reported)
		require.EqualValues(t, 2, first.prepared.manifest)
	})
}

func TestSharedFailureSkipsLaterReplayRange(t *testing.T) {
	runResourceSchedulingTest(t, "a successor can share a result but needs newer metadata on failure", func(t *testing.T, f *resourceSchedulingFixture) {
		first := f.r.bindings[0]
		first.manifest = 1
		var next *segmentBinding
		f.onPrepare = func(*segmentBinding) error {
			next = f.addBinding(1)
			next.manifest = 1
			next.view.req.Meta.TransformStartAfterTimetick = 200
			return merr.WrapErrServiceNotReadyMsg("old revision failed")
		}
		f.wake()
		f.runNext()
		require.True(t, first.refreshSnapshot)
		require.False(t, next.refreshSnapshot)
		require.Zero(t, next.retryAfter)
	})
}

func TestSharedPhysicalFailureRetriesUnversionedBindingsTogether(t *testing.T) {
	runResourceSchedulingTest(t, "one fresh snapshot after a shared failure", func(t *testing.T, f *resourceSchedulingFixture) {
		first, second := f.r.bindings[0], f.addBinding(1)
		f.onPrepare = func(*segmentBinding) error { return merr.WrapErrServiceNotReadyMsg("storage pending") }
		f.wake()
		f.runNext()
		require.True(t, first.retryAfter.After(time.Now()))
		require.Equal(t, first.retryAfter, second.retryAfter)
		f.runNext()
		f.onPrepare = nil
		time.Sleep(time.Until(first.retryAfter))
		f.timers[0]()
		f.runNext()
		require.True(t, first.reported && second.reported)
		require.Equal(t, 2, f.getMock.Times())
	})
}

func TestVersionedReadSnapshotLifetime(t *testing.T) {
	runResourceSchedulingTest(t, "late unversioned binding reuses the current read", func(t *testing.T, f *resourceSchedulingFixture) {
		first := f.r.bindings[0]
		first.manifest = 1
		f.wake()
		f.runNext()
		late := f.addBinding(1)
		f.wake()
		f.runNext()
		require.Equal(t, 1, f.prepares)
		require.NotNil(t, first.prepared)
		require.Same(t, first.prepared, late.prepared)
		require.Nil(t, late.snapshot)
		require.NotNil(t, first.prepared.snapshot)
	})
	runResourceSchedulingTest(t, "new manifest releases historical read metadata", func(t *testing.T, f *resourceSchedulingFixture) {
		first := f.r.bindings[0]
		first.manifest = 1
		f.wake()
		f.runNext()
		require.NotNil(t, first.prepared)
		f.getMock.To(func(*resourceTestMetadata, context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
			return f.snapshot(2), nil
		})
		next := f.addBinding(2)
		next.manifest = 2
		f.wake()
		f.runNext()
		require.NotNil(t, next.prepared)
		require.NotNil(t, next.prepared.snapshot)
		require.Nil(t, first.prepared.snapshot)
	})
	runResourceSchedulingTest(t, "mixed bindings release only obsolete snapshots", func(t *testing.T, f *resourceSchedulingFixture) {
		first := f.r.bindings[0]
		first.manifest = 1
		f.wake()
		f.runNext()
		exact := f.addBinding(1)
		f.wake()
		f.runNext()
		require.Same(t, first.prepared, exact.prepared)
		f.getMock.To(func(*resourceTestMetadata, context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
			return f.snapshot(2), nil
		})
		current := f.addBinding(2)
		f.wake()
		f.runNext()
		require.Nil(t, exact.snapshot)
		require.Same(t, first.prepared, exact.prepared)
		require.Nil(t, first.prepared.snapshot)
		require.NotNil(t, current.prepared)
		f.r.manager.Release(ReleaseSegments{Key: exact.view.req.Key})
		f.runNext()
		require.Nil(t, first.prepared.snapshot)
		require.NotNil(t, current.prepared.snapshot)
		require.Equal(t, 2, f.prepares)
	})
}

func TestMetadataFetchSharesOnlySegmentFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		shared bool
	}{
		{"missing segment", merr.Error(merr.Status(merr.WrapErrSegmentNotFound(1000))), true},
		{"mismatched identity", nil, true},
		{"batch failure", merr.WrapErrServiceInternalMsg("unexpected result"), false},
	} {
		runResourceSchedulingTest(t, tc.name, func(t *testing.T, f *resourceSchedulingFixture) {
			first, second, versioned := f.r.bindings[0], f.addBinding(2), f.addBinding(3)
			versioned.manifest = 1
			waiting := f.addBinding(4)
			waiting.retryAfter = time.Now().Add(time.Hour)
			var late *segmentBinding
			f.getMock.To(func(*resourceTestMetadata, context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
				late = f.addBinding(5)
				snapshot := f.snapshot(1)
				snapshot.LoadInfo.SegmentID++
				return snapshot, tc.err
			})
			f.wake()
			f.runNext()
			require.True(t, first.view.failed)
			require.Equal(t, tc.shared, second.view.failed)
			require.Equal(t, tc.shared, versioned.view.failed)
			require.False(t, waiting.view.failed)
			require.False(t, late.view.failed)
		})
	}
}

func TestMetadataFetchSharesExistingUnversionedBindings(t *testing.T) {
	runResourceSchedulingTest(t, "one snapshot for bindings already waiting", func(t *testing.T, f *resourceSchedulingFixture) {
		first, second := f.r.bindings[0], f.addBinding(2)
		gets := 0
		f.getMock.To(func(*resourceTestMetadata, context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
			gets++
			return f.snapshot(1), nil
		})
		f.wake()
		f.runNext()
		require.Equal(t, 1, gets)
		require.True(t, first.reported)
		require.Nil(t, first.snapshot)
		require.NotNil(t, second.snapshot)
		require.Same(t, first.prepared.snapshot, second.snapshot)
		require.False(t, second.reported)
		f.runNext()
		require.True(t, second.reported)
		require.Nil(t, second.snapshot)
		require.Equal(t, 2, f.prepares)
		require.Equal(t, 1, gets)
	})
}

func TestLateUnversionedBindingNeedsFreshPermit(t *testing.T) {
	for _, release := range []bool{false, true} {
		name := map[bool]string{false: "arrival", true: "arrival and departure"}[release]
		runResourceSchedulingTest(t, name, func(t *testing.T, f *resourceSchedulingFixture) {
			first := f.r.bindings[0]
			var late *segmentBinding
			var canceled error
			gets := 0
			f.getMock.To(func(_ *resourceTestMetadata, ctx context.Context, _, _ int64) (SegmentLoadInfoSnapshot, error) {
				gets++
				if gets == 1 {
					late = f.addBinding(2)
					late.view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: 10}
					f.wake()
					if release {
						f.r.manager.Release(ReleaseSegments{Key: first.view.req.Key})
					}
					canceled = ctx.Err()
				}
				return f.snapshot(uint64(gets)), nil
			})
			f.wake()
			f.runNext()
			if release {
				require.ErrorIs(t, canceled, context.Canceled)
			} else {
				require.NoError(t, canceled)
			}
			require.Equal(t, 1, gets)
			require.Nil(t, late.snapshot)
			permit, ok := f.r.manager.physicalLoadScheduler.TryPrepare(t.Context())
			require.True(t, ok)
			permit.Release(nil)
			f.runNext()
			require.Equal(t, 2, gets)
			require.True(t, late.reported)
		})
	}
}

func TestMetadataFetchSurvivesPendingVersionedBinding(t *testing.T) {
	runResourceSchedulingTest(t, "a registered view can reuse the fetch once dependencies finish", func(t *testing.T, f *resourceSchedulingFixture) {
		first := f.r.bindings[0]
		first.manifest = 1
		next := f.addBinding(2)
		next.manifest = 1
		collection := next.view.collection
		next.view.collection = nil
		gets := 0
		f.getMock.To(func(_ *resourceTestMetadata, ctx context.Context, _, _ int64) (SegmentLoadInfoSnapshot, error) {
			gets++
			f.r.manager.Release(ReleaseSegments{Key: first.view.req.Key})
			return f.snapshot(1), ctx.Err()
		})
		f.wake()
		f.runNext()
		require.Zero(t, f.prepares)
		require.NotNil(t, f.r.snapshot)
		next.view.collection = collection
		f.wake()
		f.runNext()
		require.Equal(t, 1, gets)
		require.Equal(t, 1, f.prepares)
	})
}

func TestMetadataFetchRequiresReplayCoverage(t *testing.T) {
	for _, manifest := range []int64{0, 1} {
		name := map[int64]string{0: "unversioned replay", 1: "versioned replay"}[manifest]
		runResourceSchedulingTest(t, name, func(t *testing.T, f *resourceSchedulingFixture) {
			b := f.r.bindings[0]
			b.manifest = manifest
			b.view.req.Meta.TransformStartAfterTimetick = 200
			previous := f.snapshot(1)
			f.r.snapshot = &previous // The previous attempt dropped its pin at 50.
			gets := 0
			f.getMock.To(func(*resourceTestMetadata, context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
				gets++
				snapshot := f.snapshot(1)
				if gets > 1 {
					snapshot.LoadInfo.TransformStartAfterTimetick = 200
				}
				return snapshot, nil
			})
			f.wake()
			f.runNext()
			require.Zero(t, f.prepares)
			require.Equal(t, 1, gets)
			require.Len(t, f.timers, 1)
			time.Sleep(time.Until(b.retryAfter))
			f.timers[0]()
			f.runNext()
			require.Equal(t, 2, gets)
			require.Equal(t, 1, f.prepares)
		})
	}
}

func TestMetadataFetchTracksLiveDemand(t *testing.T) {
	for _, shared := range []bool{false, true} {
		name := map[bool]string{false: "unrelated binding", true: "shared request"}[shared]
		runResourceSchedulingTest(t, name, func(t *testing.T, f *resourceSchedulingFixture) {
			first := f.r.bindings[0]
			first.manifest = 2
			second := f.addBinding(2)
			second.manifest = 1
			if shared {
				second.manifest = 2
			}
			current := f.snapshot(1)
			f.r.snapshot = &current
			var canceled error
			f.getMock.To(func(_ *resourceTestMetadata, ctx context.Context, _, _ int64) (SegmentLoadInfoSnapshot, error) {
				f.r.manager.Release(ReleaseSegments{Key: first.view.req.Key})
				canceled = ctx.Err()
				// A response racing cancellation must not replace a live snapshot.
				return f.snapshot(2), nil
			})
			f.wake()
			f.runNext()
			if shared {
				require.NoError(t, canceled)
			} else {
				require.ErrorIs(t, canceled, context.Canceled)
				require.Same(t, &current, f.r.snapshot)
				require.Zero(t, f.prepares)
				permit, ok := f.r.manager.physicalLoadScheduler.TryPrepare(t.Context())
				require.True(t, ok)
				permit.Release(nil)
				f.runNext()
			}
			require.Equal(t, 1, f.prepares)
			require.Nil(t, second.retryBackoff)
		})
	}
}
