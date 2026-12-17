package qnview

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type resourceSchedulingTestScheduler struct{ nodescheduler.Scheduler }

func (*resourceSchedulingTestScheduler) Submit(nodescheduler.Task, ...nodescheduler.Option) nodescheduler.TaskHandle {
	panic("unpatched")
}

// The scheduler and retry clock advance only when the test asks. In particular,
// returning ErrDelay fails runNext instead of silently waiting out the regression.
type resourceSchedulingFixture struct {
	t         *testing.T
	r         *segmentResource
	queue     chan nodescheduler.Task
	timers    []func()
	prepares  int
	getMock   *mockey.Mocker
	caughtUp  bool
	onPrepare func(*segmentBinding) error
	onAdopt   func()
	onRelease func()
}

func runResourceSchedulingTest(t *testing.T, description string, test func(*testing.T, *resourceSchedulingFixture)) {
	t.Helper()
	// Use the bubble clock instead of globally patching time.Now while other
	// package workers may be running. Each test advances time deterministically.
	synctest.Test(t, func(t *testing.T) {
		mockey.PatchConvey(description, t, func() {
			test(t, setupResourceSchedulingTest(t))
		})
	})
}

func setupResourceSchedulingTest(t *testing.T) *resourceSchedulingFixture {
	f := &resourceSchedulingFixture{t: t, queue: make(chan nodescheduler.Task, 20), caughtUp: true}
	// Reconcile runs on the test goroutine; background timers stay independent.
	mockey.Mock(time.AfterFunc).IncludeCurrentGoRoutine().To(func(_ time.Duration, callback func()) *time.Timer {
		timer := time.NewTimer(time.Hour)
		timer.Stop()
		f.timers = append(f.timers, callback)
		return timer
	}).Build()
	mockey.Mock((*resourceSchedulingTestScheduler).Submit).To(func(_ *resourceSchedulingTestScheduler, task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		f.queue <- task
		return nil
	}).Build()
	f.getMock = mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, _, _ int64) (SegmentLoadInfoSnapshot, error) {
		return f.snapshot(1), nil
	}).Build()
	mockey.Mock((*resourceTestLoader).AdoptReadState).To(func(*resourceTestLoader, TransformSegment, segments.ReadState) error {
		if f.onAdopt != nil {
			f.onAdopt()
		}
		return nil
	}).Build()
	mockey.Mock((*resourceTestRead).ReleaseReadState).To(func(*resourceTestRead) {
		if f.onRelease != nil {
			f.onRelease()
		}
	}).Build()
	// Complete inline so the test can step through each follow-up reconcile.
	mockey.Mock((*segmentPreparation).prepare).To(func(a *segmentPreparation, _ context.Context) {
		defer a.permit.Release(nil)
		f.prepares++
		var err error
		if f.onPrepare != nil {
			err = f.onPrepare(a.binding)
		}
		if err == nil {
			a.target.base = &segmentBase{segment: &fakeTransformSegment{id: a.resource.id}, vchannel: a.target.vchannel, operationRefs: 1, caughtUp: f.caughtUp, registration: instantTransformRegistration{}}
			a.result.Read = &resourceTestRead{}
		}
		a.complete(err)
	}).Build()
	pool := scheduler.NewPool(1)
	t.Cleanup(pool.Release)
	physical := scheduler.New(pool, func() int { return 1 })
	t.Cleanup(physical.Close)
	m := NewSegmentResourceManager(t.Context(), &resourceSchedulingTestScheduler{}, physical, &resourceTestLoader{}, &resourceTestMetadata{}, nil, nil, nil)
	f.r = m.newResourceLocked(1000, 1)
	f.addBinding(1)
	t.Cleanup(func() {
		m.mu.Lock()
		f.r.stopRetryLocked(false)
		f.r.cancel()
		m.mu.Unlock()
	})
	return f
}

func (f *resourceSchedulingFixture) addBinding(schema int32) *segmentBinding {
	req := (&resourceTestFixture{}).request(int64(schema), schema, 1)
	req.OnReady = nil
	ctx, cancel := context.WithCancel(f.r.ctx)
	f.t.Cleanup(cancel)
	v := &viewResources{
		ctx: ctx, cancel: cancel, req: req, dependenciesDone: make(chan struct{}), cleanupDone: make(chan struct{}),
		collection: &fakeCollectionRuntimeGuard{schemaVersion: int64(schema), schema: &schemapb.CollectionSchema{Version: schema}}, buffer: shareReplayRange(&fakeTransformLogGuard{}),
	}
	close(v.dependenciesDone)
	b := &segmentBinding{resource: f.r, view: v, partitionID: 10}
	v.bindings = map[int64]*segmentBinding{f.r.id: b}
	f.r.manager.drain.Add(1) // This fixture directly admits a prepared View.
	f.r.manager.views[req.Key] = v
	f.r.bindings = append(f.r.bindings, b)
	return b
}

func (f *resourceSchedulingFixture) snapshot(version uint64) SegmentLoadInfoSnapshot {
	return resourceSnapshot(1, 1000, int64(version))
}

func (f *resourceSchedulingFixture) wake() {
	f.r.manager.mu.Lock()
	f.r.wakeLocked()
	f.r.manager.mu.Unlock()
}

func (f *resourceSchedulingFixture) runNext() {
	f.t.Helper()
	select {
	case task := <-f.queue:
		require.NoError(f.t, task.Execute(f.t.Context()), "normal progress must not enter scheduler backoff")
	default:
		f.t.Fatal("expected an immediately queued reconcile")
	}
}

func TestSegmentResourceSnapshotWithoutSchedulerDelay(t *testing.T) {
	runResourceSchedulingTest(t, "Get completion immediately drives preparation", func(t *testing.T, f *resourceSchedulingFixture) {
		f.wake()
		f.runNext()
		f.runNext()
		require.Equal(t, 1, f.prepares)
		require.True(t, f.r.bindings[0].reported)
		require.Empty(t, f.queue)
		require.Empty(t, f.timers)
	})
}

func TestSegmentResourceTimerMockStaysInSchedulingGoroutine(t *testing.T) {
	runResourceSchedulingTest(t, "background timers remain independent", func(t *testing.T, f *resourceSchedulingFixture) {
		fired := make(chan struct{})
		go func() { time.AfterFunc(0, func() { close(fired) }) }()
		synctest.Wait()
		select {
		case <-fired:
		default:
			t.Fatal("background timer was intercepted by the scheduling fixture")
		}
		require.Empty(t, f.timers)
	})
}

func TestSegmentResourceCatchupWakeWithoutPolling(t *testing.T) {
	runResourceSchedulingTest(t, "prepare waits for catch-up and its event publishes ready", func(t *testing.T, f *resourceSchedulingFixture) {
		f.caughtUp = false
		f.wake()
		f.runNext()
		f.runNext()
		require.False(t, f.r.bindings[0].reported)
		require.Empty(t, f.queue)
		require.Empty(t, f.timers)
		f.r.manager.mu.Lock()
		f.r.reads[0].base.caughtUp = true
		f.r.wakeLocked()
		f.r.manager.mu.Unlock()
		f.runNext()
		require.True(t, f.r.bindings[0].reported)
		require.Equal(t, 1, f.prepares)
		require.Empty(t, f.queue)
	})
}

func TestSegmentResourceCatchupWaitsForEachBaseFailureCallback(t *testing.T) {
	runResourceSchedulingTest(t, "only bases with an installed failure callback can report Ready", func(t *testing.T, f *resourceSchedulingFixture) {
		first := f.r.bindings[0]
		second := f.addBinding(2)
		firstReady, secondReady, firstFailed := make(chan struct{}, 1), make(chan struct{}, 1), make(chan struct{}, 1)
		first.view.req.OnReady = func(map[int64][]int64) { firstReady <- struct{}{} }
		second.view.req.OnReady = func(map[int64][]int64) { secondReady <- struct{}{} }
		first.view.req.OnUnrecoverable = func(...*viewpb.SegmentPerparingFailure) { firstFailed <- struct{}{} }

		f.caughtUp = false
		f.wake()
		f.runNext()
		f.runNext()
		require.Len(t, f.r.reads, 2)
		firstBase, secondBase := f.r.reads[0].base, f.r.reads[1].base
		require.NotSame(t, firstBase, secondBase)
		f.r.bases = []*segmentBase{firstBase, secondBase}
		for _, base := range f.r.bases {
			ctx, cancel := context.WithCancel(f.r.ctx)
			t.Cleanup(cancel)
			base.ctx, base.cancel = ctx, cancel
			base.catchupRunning = true
		}

		firstRegistration := newFakeTransformRegistration()
		close(firstRegistration.waitCh)
		installing, installed := make(chan struct{}), make(chan struct{})
		finishInstallation := sync.OnceFunc(func() { close(installed) })
		defer finishInstallation()
		mockey.Mock((*fakeTransformRegistration).OnFailure).To(func(_ *fakeTransformRegistration, callback func(error)) {
			close(installing)
			<-installed
			callback(merr.ErrServiceInternal)
		}).Build()
		mockey.Mock((*fakeTransformLogBuffer).RegisterSegment).To(func(_ *fakeTransformLogBuffer, _ context.Context, _ string, segment TransformSegment) (TransformRegistration, error) {
			if segment == firstBase.segment {
				return firstRegistration, nil
			}
			return instantTransformRegistration{}, nil
		}).Build()
		f.r.manager.buffer = &fakeTransformLogBuffer{}
		f.r.operations.Add(2)

		go f.r.catchup(firstBase, first.view.buffer.Clone())
		<-installing
		f.r.catchup(secondBase, second.view.buffer.Clone())
		synctest.Wait()
		require.Len(t, secondReady, 1, "the second base should report Ready")
		require.Empty(t, firstReady, "another base must not publish Ready while the failure callback is being installed")

		finishInstallation()
		synctest.Wait()
		f.runNext()
		synctest.Wait()
		require.ErrorIs(t, firstBase.catchupErr, merr.ErrServiceInternal)
		require.Len(t, firstFailed, 1)
		require.Empty(t, firstReady)
	})
}

func TestSegmentResourceWakeDuringReconcile(t *testing.T) {
	for _, duringPrepare := range []bool{true, false} {
		name := "during cleanup"
		if duringPrepare {
			name = "during prepare"
		}
		t.Run(name, func(t *testing.T) {
			runResourceSchedulingTest(t, "events during work transfer to one immediate successor", func(t *testing.T, f *resourceSchedulingFixture) {
				published := false
				publish := func() {
					if published {
						return
					}
					published = true
					f.r.manager.mu.Lock()
					f.addBinding(2)
					f.r.manager.mu.Unlock()
					for range 2 {
						f.r.manager.mu.Lock()
						f.r.wakeLocked()
						f.r.manager.mu.Unlock()
					}
					require.Empty(t, f.queue, "running owner must not admit a concurrent mutation")
				}
				if duringPrepare {
					f.onPrepare = func(*segmentBinding) error { publish(); return nil }
				} else {
					f.onAdopt = publish
				}
				f.wake()
				f.runNext()
				if !duringPrepare {
					f.runNext()
				}
				require.Equal(t, 1, f.prepares, "one physical preparation per turn")
				require.Len(t, f.queue, 1)
				f.onPrepare, f.onAdopt = nil, nil
				f.runNext()
				require.Equal(t, 2, f.prepares, "new binding must prepare without polling")
				require.True(t, f.r.bindings[1].reported)
				f.runNext()
				require.Empty(t, f.queue)
			})
		})
	}
}

func TestSegmentResourceRetryDoesNotBlockEvents(t *testing.T) {
	runResourceSchedulingTest(t, "failed bindings back off while another binding prepares", func(t *testing.T, f *resourceSchedulingFixture) {
		failed := f.r.bindings[0]
		f.onPrepare = func(b *segmentBinding) error {
			if b == failed {
				return merr.WrapErrServiceNotReadyMsg("materialization pending")
			}
			return nil
		}
		f.wake()
		f.runNext()
		f.runNext()
		require.False(t, f.r.scheduled)
		require.Empty(t, f.queue)
		require.Len(t, f.timers, 1)
		requireResourceRetryDelay(t, time.Until(failed.retryAfter), 200*time.Millisecond)
		stale := f.timers[0]
		other := f.addBinding(2)
		f.wake()
		f.runNext()
		f.runNext()
		require.True(t, other.reported)
		require.False(t, failed.reported)
		require.Equal(t, 2, f.prepares, "event does not bypass failed binding backoff")
		require.Empty(t, f.queue)
		stale()
		require.Empty(t, f.queue, "replaced timer must not wake the resource")
		time.Sleep(time.Until(failed.retryAfter))
		f.onPrepare = nil
		f.timers[len(f.timers)-1]()
		f.runNext()
		f.runNext()
		require.True(t, failed.reported)
		require.Equal(t, 3, f.prepares)
		require.Empty(t, f.queue)
		require.Nil(t, f.r.retry)
	})
}

func TestSegmentResourceReleaseCancelsRetry(t *testing.T) {
	runResourceSchedulingTest(t, "late retry callback cannot wake a released or replacement owner", func(t *testing.T, f *resourceSchedulingFixture) {
		f.onPrepare = func(*segmentBinding) error { return merr.WrapErrServiceNotReadyMsg("storage pending") }
		f.wake()
		f.runNext()
		f.runNext()
		callback := f.timers[0]
		dropped := make(chan struct{})
		f.r.manager.Release(ReleaseSegments{Key: f.r.bindings[0].view.req.Key, OnDropped: func() { close(dropped) }})
		require.Nil(t, f.r.retry)
		callback()
		require.Empty(t, f.queue, "an idle resource closes without a scheduler task")
		select {
		case <-dropped:
		case <-time.After(5 * time.Second):
			t.Fatal("release did not complete")
		}
		m := f.r.manager
		m.mu.Lock()
		next := m.newResourceLocked(f.r.id, f.r.collectionID)
		m.mu.Unlock()
		defer next.cancel()
		callback()
		require.Empty(t, f.queue)
		require.False(t, next.scheduled)
	})
}

func TestSegmentResourceLastQueryClosesWithoutScheduler(t *testing.T) {
	runResourceSchedulingTest(t, "the last query handle finishes closing a released resource without a scheduler task", func(t *testing.T, f *resourceSchedulingFixture) {
		mockey.Mock((*resourceTestRead).RetainReadState).Return(func() {}).Build()
		f.wake()
		f.runNext()
		f.runNext()
		req := f.r.bindings[0].view.req
		handles, err := f.r.manager.AcquireSealedSegmentHandles(t.Context(), req.Key, req.View, 0)
		require.NoError(t, err)
		f.r.manager.Release(ReleaseSegments{Key: req.Key})
		require.Empty(t, f.queue, "closing takes no scheduler task")
		synctest.Wait()
		select {
		case <-f.r.done:
			t.Fatal("the executing query keeps the resource open")
		default:
		}
		handles[0].Release()
		<-f.r.done
		require.Empty(t, f.queue)
	})
}

func TestSegmentResourceReleaseDuringPreparation(t *testing.T) {
	runResourceSchedulingTest(t, "release during physical work closes only after that work returns", func(t *testing.T, f *resourceSchedulingFixture) {
		dropped := make(chan struct{})
		f.onPrepare = func(b *segmentBinding) error {
			f.r.manager.Release(ReleaseSegments{Key: b.view.req.Key, OnDropped: func() { close(dropped) }})
			require.Empty(t, f.queue, "close cannot run concurrently with preparation")
			select {
			case <-f.r.done:
				t.Fatal("resource closed before preparation completed")
			default:
			}
			return nil
		}
		f.wake()
		f.runNext()
		select {
		case <-dropped:
		case <-time.After(5 * time.Second):
			t.Fatal("release did not complete after preparation")
		}
		require.Empty(t, f.queue)
		require.Empty(t, f.timers)
	})
}

func TestSegmentResourceGetDoesNotLoseRetiredReads(t *testing.T) {
	runResourceSchedulingTest(t, "metadata acquisition cannot discard deferred read releases", func(t *testing.T, f *resourceSchedulingFixture) {
		base := &segmentBase{segment: &fakeTransformSegment{id: f.r.id}, vchannel: testVChannel, caughtUp: true}
		// Two old scopes share a base. The latest can anchor pending work, but the
		// older read must be released even when this pass first needs a metadata Get.
		f.r.reads = []*preparedSegmentRead{
			{schema: 9, load: 1, manifest: 1, base: base, read: &resourceTestRead{}},
			{schema: 10, load: 1, manifest: 1, base: base, read: &resourceTestRead{}},
		}
		released := 0
		f.onRelease = func() { released++ }
		f.wake()
		f.runNext()
		f.runNext()
		require.Equal(t, 1, f.prepares)
		require.Equal(t, 2, released, "both obsolete scopes must be released after the new binding is ready")
	})
}

func TestSegmentResourceZeroManifestRefreshBeforeReuse(t *testing.T) {
	runResourceSchedulingTest(t, "each zero-manifest binding validates current metadata before reuse", func(t *testing.T, f *resourceSchedulingFixture) {
		calls := 0
		rows := int64(10)
		indexed := false
		f.getMock.UnPatch()
		mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, _, _ int64) (SegmentLoadInfoSnapshot, error) {
			calls++
			snapshot := f.snapshot(1)
			snapshot.LoadInfo.ManifestPath = ""
			snapshot.LoadInfo.StorageVersion = storage.StorageV2
			snapshot.LoadInfo.NumOfRows = rows
			if indexed {
				snapshot.LoadInfo.IndexInfos = []*querypb.FieldIndexInfo{{IndexID: 42, IndexFilePaths: []string{"index/file"}}}
			}
			return snapshot, nil
		}).Build()
		f.wake()
		f.runNext()
		f.runNext()
		require.Equal(t, 1, calls)
		require.Equal(t, 1, f.prepares)
		same := f.addBinding(1)
		f.wake()
		f.runNext()
		require.Equal(t, 2, calls)
		require.Equal(t, 1, f.prepares, "unchanged metadata reuses the read")
		require.True(t, same.reported)
		rows++
		changed := f.addBinding(1)
		f.wake()
		f.runNext()
		f.runNext()
		require.Equal(t, 3, calls)
		require.Equal(t, 2, f.prepares, "changed metadata must prepare a successor")
		require.True(t, changed.reported)
		indexed = true
		withIndex := f.addBinding(1)
		f.wake()
		f.runNext()
		f.runNext()
		require.Equal(t, 4, calls)
		require.Equal(t, 3, f.prepares, "new index files require a successor despite identical row count")
		require.True(t, withIndex.reported)
		f.wake()
		f.runNext()
		require.Equal(t, 4, calls, "ready views do not poll metadata")
	})
}

func TestSegmentResourceZeroManifestRefreshAfterPreparationFailure(t *testing.T) {
	runResourceSchedulingTest(t, "retry obtains artifacts published after a failed preparation", func(t *testing.T, f *resourceSchedulingFixture) {
		calls := 0
		f.getMock.UnPatch()
		mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, _, _ int64) (SegmentLoadInfoSnapshot, error) {
			calls++
			snapshot := f.snapshot(1)
			snapshot.LoadInfo.ManifestPath = ""
			snapshot.LoadInfo.StorageVersion = storage.StorageV2
			return snapshot, nil
		}).Build()
		f.onPrepare = func(*segmentBinding) error {
			if f.prepares == 1 {
				return merr.WrapErrServiceNotReadyMsg("artifact not published")
			}
			return nil
		}
		f.wake()
		f.runNext()
		require.Equal(t, 1, calls)
		require.False(t, f.r.bindings[0].reported)
		time.Sleep(10 * time.Second)
		f.wake()
		f.runNext()
		require.Equal(t, 2, calls)
		require.True(t, f.r.bindings[0].reported)
	})
}

func TestSegmentResourceStorageValidation(t *testing.T) {
	r := &segmentResource{id: 1000, collectionID: 1}
	snapshot := resourceSnapshot(1, 1000, 1)
	require.NoError(t, r.validateSnapshot(snapshot))
	snapshot.LoadInfo.ManifestPath = ""
	require.Error(t, r.validateSnapshot(snapshot), "V3 still requires a committed manifest")
	snapshot.LoadInfo.StorageVersion = storage.StorageV2
	require.NoError(t, r.validateSnapshot(snapshot))
	snapshot.LoadInfo.TransformStartAfterTimetick = 0
	require.Error(t, r.validateSnapshot(snapshot), "V2 still requires a certified replay cursor")
	snapshot.LoadInfo = &querypb.SegmentLoadInfo{}
	require.Error(t, r.validateSnapshot(snapshot))
}
