package qnview

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (f *resourceTestFixture) acquireWithFailureSignal(version int64) (AcquireSegments, <-chan struct{}) {
	req := f.request(version, 1, 1)
	failed := make(chan struct{})
	req.OnUnrecoverable = func() { close(failed) }
	f.manager.Acquire(req)
	return req, failed
}

func TestSegmentResourceReplacementAfterCatchupFailure(t *testing.T) {
	for _, stage := range []string{"RegisterSegment", "WaitCatchup", "OnFailureReplay"} {
		t.Run(stage, func(t *testing.T) {
			mockey.PatchConvey("replacement binds before the failed View is dropped", t, func() {
				f := setupResourceTest(t, nil)
				defer f.manager.Close()
				reg := newFakeTransformRegistration()
				close(reg.waitCh)
				if stage == "WaitCatchup" {
					reg.waitErr = merr.ErrServiceInternal
				}
				installed := make(chan struct{})
				finishInstallation := sync.OnceFunc(func() { close(installed) })
				defer finishInstallation()
				if stage == "OnFailureReplay" {
					mockey.Mock((*fakeTransformRegistration).OnFailure).To(func(_ *fakeTransformRegistration, callback func(error)) {
						callback(merr.ErrServiceInternal)
						// Let a replacement bind while OnFailure is still returning.
						<-installed
					}).Build()
				}
				var registrations atomic.Int32
				f.registerMock.To(func(_ *fakeTransformLogBuffer, _ context.Context, _ TransformSegment) (TransformRegistration, error) {
					if registrations.Add(1) > 1 {
						return instantTransformRegistration{}, nil
					}
					if stage == "RegisterSegment" {
						return nil, merr.ErrServiceInternal
					}
					return reg, nil
				})
				first, failed := f.acquireWithFailureSignal(1)
				awaitShutdown(t, failed)
				require.Empty(t, f.ready)

				f.manifest.Store(2)
				second, inherited := f.acquireWithFailureSignal(2)
				select {
				case <-inherited:
					t.Fatal("replacement inherited the previous registration failure")
				case <-f.ready:
				case <-time.After(5 * time.Second):
					t.Fatal("replacement did not converge")
				}
				finishInstallation()
				f.manager.mu.Lock()
				read := f.manager.views[second.Key].bindings[1000].prepared
				f.manager.mu.Unlock()
				require.EqualValues(t, 2, read.manifest)
				require.EqualValues(t, 2, f.gets.Load())
				require.EqualValues(t, 2, f.loads.Load())
				require.EqualValues(t, 2, registrations.Load())
				f.drop(t, first)

				third := f.acquire(3, 1, 1)
				f.await(t, 1)
				require.EqualValues(t, 2, f.prepares.Load())
				require.EqualValues(t, 2, registrations.Load())
				f.drop(t, second)
				f.drop(t, third)
				require.EqualValues(t, 2, f.releases.Load())
			})
		})
	}
}

func TestSegmentResourceFailedReadSchedulingAndPruning(t *testing.T) {
	runResourceSchedulingTest(t, "failed reads cannot mask or retain pending work", func(t *testing.T, f *resourceSchedulingFixture) {
		r := f.r
		b := r.bindings[0]
		b.manifest = 1
		b.view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: 12}
		base := &segmentBase{catchupErr: merr.ErrServiceInternal}
		r.bases = []*segmentBase{base}
		r.reads = []*preparedSegmentRead{{base: base, schema: 1, load: 1, manifest: 1, read: &resourceTestRead{}}}
		require.EqualValues(t, 12, r.pendingPriorityLocked())
		selected, _ := r.nextBindingLocked()
		require.Same(t, b, selected)
		require.Len(t, r.pruneReadsLocked(), 1)
		require.Empty(t, r.reads)
		require.Equal(t, []*segmentBase{base}, r.pruneBasesLocked())
		require.Empty(t, r.bases)

		b.view.failed = true
		r.reads = []*preparedSegmentRead{{base: &segmentBase{}, schema: 1, load: 1, manifest: 1, read: &resourceTestRead{}}}
		require.Len(t, r.pruneReadsLocked(), 1, "a failed View cannot retain pending catch-up work")
	})
}

// Gate only the first physical instance of segment 1000. Sibling segments and
// replacements complete catch-up independently.
func (f *resourceTestFixture) firstRegistration(reg *fakeTransformRegistration) <-chan struct{} {
	started := make(chan struct{})
	var first atomic.Bool
	f.registerMock.To(func(_ *fakeTransformLogBuffer, _ context.Context, segment TransformSegment) (TransformRegistration, error) {
		if segment.ID() == 1000 && first.CompareAndSwap(false, true) {
			close(started)
			return reg, nil
		}
		return instantTransformRegistration{}, nil
	})
	return started
}

func TestSegmentResourceReplacementWhileFailedBasePinned(t *testing.T) {
	mockey.PatchConvey("a query pin delays retirement while a replacement prepares", t, func() {
		f := setupResourceTest(t, nil)
		defer f.manager.Close()
		reg := newFakeTransformRegistration()
		close(reg.waitCh)
		f.firstRegistration(reg)
		first, failed := f.acquireWithFailureSignal(1)
		f.await(t, 1)
		held, err := f.manager.AcquireSealedSegmentHandles(t.Context(), first.Key, first.View, 50)
		require.NoError(t, err)
		defer held[0].Release()

		reg.onFailure(merr.ErrServiceInternal)
		awaitShutdown(t, failed)
		f.manager.mu.Lock()
		oldRead := f.manager.views[first.Key].bindings[1000].prepared
		f.manager.mu.Unlock()
		require.Nil(t, oldRead)
		_, err = f.manager.AcquireSealedSegmentHandles(t.Context(), first.Key, first.View, 0)
		require.Error(t, err)

		second := f.acquire(2, 1, 1)
		f.await(t, 1)
		require.EqualValues(t, 2, f.gets.Load())
		require.EqualValues(t, 2, f.loads.Load())
		require.Zero(t, f.releases.Load())
		held[0].Release()
		require.Eventually(t, func() bool { return f.releases.Load() == 1 }, 5*time.Second, time.Millisecond)
		require.True(t, reg.unregistered)
		query, err := f.manager.AcquireSealedSegmentHandles(t.Context(), second.Key, second.View, 50)
		require.NoError(t, err)
		query[0].Release()
		f.drop(t, first)
		f.drop(t, second)
		require.EqualValues(t, 2, f.releases.Load())
	})
}

func TestSegmentResourceFailureOnlyAffectsCurrentWaiters(t *testing.T) {
	mockey.PatchConvey("both waiters fail together and a later View can reload", t, func() {
		f := setupResourceTest(t, nil)
		defer f.manager.Close()
		reg := newFakeTransformRegistration()
		reg.waitErr = merr.ErrServiceInternal
		started := f.firstRegistration(reg)
		first, firstFailed := f.acquireWithFailureSignal(1)
		awaitShutdown(t, started)
		second, secondFailed := f.acquireWithFailureSignal(2)
		f.manager.mu.Lock()
		resolved := f.manager.views[second.Key].dependenciesDone
		f.manager.mu.Unlock()
		awaitShutdown(t, resolved)
		require.EqualValues(t, 1, f.loads.Load())
		close(reg.waitCh)
		awaitShutdown(t, firstFailed)
		awaitShutdown(t, secondFailed)
		require.Empty(t, f.ready)
		third := f.acquire(3, 1, 1)
		f.await(t, 1)
		require.EqualValues(t, 2, f.loads.Load())
		f.drop(t, first)
		f.drop(t, second)
		f.drop(t, third)
	})
}

func TestSegmentResourceFailureDuringPrepareReadState(t *testing.T) {
	mockey.PatchConvey("a new scope discards a read prepared on a base that failed during I/O", t, func() {
		f := setupResourceTest(t, nil)
		defer f.manager.Close()
		reg := newFakeTransformRegistration()
		close(reg.waitCh)
		f.firstRegistration(reg)
		entered, resume := make(chan struct{}), make(chan struct{})
		discarded := &resourceTestRead{}
		var releases atomic.Int32
		f.freeReadMock.To(func(read *resourceTestRead) {
			if read == discarded {
				releases.Add(1)
			}
		})
		f.prepareMock.To(func(_ *resourceTestLoader, ctx context.Context, _ TransformSegment, reuse segments.ReadState, _ CollectionRuntime, _ SegmentLoadInfoSnapshot) (segments.ReadState, error) {
			if reuse == nil {
				return &resourceTestRead{}, nil
			}
			close(entered)
			select {
			case <-resume:
				return discarded, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		first, failed := f.acquireWithFailureSignal(1)
		f.await(t, 1)
		second := f.acquire(2, 2, 1)
		awaitShutdown(t, entered)
		reg.onFailure(merr.ErrServiceInternal)
		awaitShutdown(t, failed)
		close(resume)
		f.await(t, 2)
		require.EqualValues(t, 2, f.loads.Load())
		require.EqualValues(t, 2, f.gets.Load())
		require.EqualValues(t, 1, releases.Load())
		f.drop(t, first)
		f.drop(t, second)
		require.EqualValues(t, 1, releases.Load())
	})
}

func TestSegmentResourceReplacementRetainsHealthySibling(t *testing.T) {
	mockey.PatchConvey("partial success survives the failed View until takeover", t, func() {
		f := setupResourceTest(t, nil)
		defer f.manager.Close()
		reg := newFakeTransformRegistration()
		reg.waitErr = merr.ErrServiceInternal
		started := f.firstRegistration(reg)
		first := f.request(1, 1, 1)
		first.View.Partitions[0].SegmentIds = []int64{1000, 2000}
		first.View.Partitions[0].SegmentManifestVersions = []int64{1, 1}
		failed := make(chan struct{})
		first.OnUnrecoverable = func() { close(failed) }
		f.manager.Acquire(first)
		awaitShutdown(t, started)
		f.await(t, 1) // Only segment 2000 can be ready.
		close(reg.waitCh)
		awaitShutdown(t, failed)
		f.manager.mu.Lock()
		sibling := f.manager.views[first.Key].bindings[2000].prepared
		f.manager.mu.Unlock()
		require.NotNil(t, sibling)

		second := f.request(2, 1, 1)
		second.View = first.View
		f.manager.Acquire(second)
		f.drop(t, first)
		f.await(t, 1)
		f.await(t, 1)
		f.manager.mu.Lock()
		retained := f.manager.views[second.Key].bindings[2000].prepared
		f.manager.mu.Unlock()
		require.Same(t, sibling, retained)
		require.EqualValues(t, 3, f.loads.Load())
		require.EqualValues(t, 3, f.prepares.Load())
		f.drop(t, second)
		require.EqualValues(t, 3, f.releases.Load())
	})
}

func TestSegmentResourceFailureWithAlternativeRead(t *testing.T) {
	runResourceSchedulingTest(t, "only an existing binding depends on the failed instance when another read matches", func(t *testing.T, f *resourceSchedulingFixture) {
		r := f.r
		bound := r.bindings[0]
		waiter := f.addBinding(2)
		pending := f.addBinding(3)
		waiter.view.req.Meta.SchemaVersion, pending.view.req.Meta.SchemaVersion = 1, 1
		pending.view.collection = nil
		bound.manifest, waiter.manifest, pending.manifest = 1, 1, 1
		base := &segmentBase{ctx: r.ctx, caughtUp: true}
		bound.prepared = &preparedSegmentRead{base: base, schema: 1, load: 1, manifest: 1}
		healthy := &preparedSegmentRead{base: &segmentBase{caughtUp: true}, schema: 1, load: 1, manifest: 1}
		r.reads = []*preparedSegmentRead{bound.prepared, healthy}

		r.manager.mu.Lock()
		r.failBaseDependentsLocked(base, merr.ErrServiceInternal)
		r.publishReadyLocked()
		r.manager.mu.Unlock()
		require.True(t, bound.view.failed)
		require.Nil(t, bound.prepared)
		require.False(t, waiter.view.failed)
		require.Same(t, healthy, waiter.prepared)
		require.False(t, pending.view.failed)
		require.Nil(t, pending.prepared)
	})
}

func TestSegmentResourcePublishRejectsFailedRead(t *testing.T) {
	runResourceSchedulingTest(t, "publishing clears a previously bound failed read", func(t *testing.T, f *resourceSchedulingFixture) {
		b := f.r.bindings[0]
		b.prepared = &preparedSegmentRead{base: &segmentBase{catchupErr: merr.ErrServiceInternal}}
		failed := make(chan struct{})
		b.view.req.OnUnrecoverable = func() { close(failed) }
		f.r.manager.mu.Lock()
		f.r.publishReadyLocked()
		f.r.manager.mu.Unlock()
		require.True(t, b.view.failed)
		require.Nil(t, b.prepared)
		require.False(t, b.reported)
		awaitShutdown(t, failed)
	})
}

func TestSegmentResourceClosingCatchupDoesNotFailSuccessor(t *testing.T) {
	mockey.PatchConvey("canceled catch-up cannot fail a binding queued on the closing owner", t, func() {
		f := setupResourceTest(t, nil)
		defer f.manager.Close()
		reg := newFakeTransformRegistration()
		started := f.firstRegistration(reg)
		resume := make(chan struct{})
		finish := sync.OnceFunc(func() { close(resume) })
		defer finish()
		mockey.Mock((*fakeTransformRegistration).WaitCatchup).To(func(_ *fakeTransformRegistration, ctx context.Context) error {
			<-ctx.Done()
			<-resume
			return ctx.Err()
		}).Build()
		first := f.acquire(1, 1, 1)
		awaitShutdown(t, started)
		f.manager.mu.Lock()
		base := f.manager.resources[1000].bases[0]
		f.manager.mu.Unlock()
		dropped := f.beginDrop(first)
		second := f.acquire(2, 1, 1)
		finish()
		awaitShutdown(t, dropped)
		require.NoError(t, base.catchupErr)
		f.await(t, 1)
		require.EqualValues(t, 2, f.loads.Load())
		f.drop(t, second)
	})
}
