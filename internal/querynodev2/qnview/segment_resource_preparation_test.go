//go:build test && dynamic

package qnview

import (
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/loadscheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type asyncResourcePreparer struct {
	readResult                     func() segments.ReadState
	bases, reads, closes, releases atomic.Int32
	basePrepare                    func(context.Context) error
	baseExecute                    func(context.Context) error
	readExecute                    func(context.Context) error
}
type asyncResourceAdmission struct{ releases *atomic.Int32 }

func (a asyncResourceAdmission) Release() { a.releases.Add(1) }

type asyncResourceBase struct {
	owner *asyncResourcePreparer
	id    int64
}

func (p *asyncResourceBase) Admit(context.Context) (loadscheduler.Admission, bool, error) {
	return asyncResourceAdmission{&p.owner.releases}, false, nil
}

func (p *asyncResourceBase) Execute(ctx context.Context) (TransformSegment, segments.ReadState, error) {
	if p.owner.baseExecute != nil {
		if err := p.owner.baseExecute(ctx); err != nil {
			return nil, nil, err
		}
	}
	var initial segments.ReadState = &resourceTestRead{}
	if p.owner.readResult != nil {
		initial = p.owner.readResult()
	}
	return &fakeTransformSegment{id: p.id}, initial, nil
}
func (p *asyncResourceBase) Close() { p.owner.closes.Add(1) }

type asyncResourceRead struct{ owner *asyncResourcePreparer }

func (p *asyncResourceRead) Admit(context.Context) (segments.LoadResourceReservation, bool, error) {
	return asyncResourceAdmission{&p.owner.releases}, false, nil
}

func (p *asyncResourceRead) Execute(ctx context.Context) (segments.ReadState, error) {
	if p.owner.readExecute != nil {
		if err := p.owner.readExecute(ctx); err != nil {
			return nil, err
		}
	}
	if p.owner.readResult != nil {
		return p.owner.readResult(), nil
	}
	return &resourceTestRead{}, nil
}
func (p *asyncResourceRead) Close() { p.owner.closes.Add(1) }
func (p *asyncResourcePreparer) PrepareBase(ctx context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (PreparedBaseLoad, error) {
	p.bases.Add(1)
	if p.basePrepare != nil {
		if err := p.basePrepare(ctx); err != nil {
			return nil, err
		}
	}
	return &asyncResourceBase{owner: p, id: info.SegmentID}, nil
}

func (p *asyncResourcePreparer) PrepareRead(context.Context, TransformSegment, segments.ReadState, CollectionRuntime, SegmentLoadInfoSnapshot) (PreparedReadLoad, error) {
	p.reads.Add(1)
	return &asyncResourceRead{owner: p}, nil
}

func setupAsyncResourceTest(t *testing.T, p *asyncResourcePreparer, window int) (*resourceTestFixture, *conc.Pool[any]) {
	f := setupResourceTest(t, nil)
	pool := conc.NewPool[any](1, conc.WithReservation(true))
	scheduler := loadscheduler.New(pool, func() int { return window })
	old := f.manager
	f.manager = NewSegmentResourceManager(t.Context(), old.nodeScheduler, old.loader, old.metadata, old.buffer, old.collections, old.openManifest, WithPhysicalLoadScheduler(scheduler, p))
	t.Cleanup(func() {
		f.manager.Close()
		pool.Release()
		require.Zero(t, testutil.ToFloat64(metrics.QueryStageInflight.WithLabelValues("queryNode", "physical_load_prepare", "total")))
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
		slot, ok := pool.TryAcquireSlot()
		require.True(t, ok)
		first := f.acquire(1, 1, 1)
		var attempt *physicalPreparation
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool { attempt = r.preparing; return attempt != nil && attempt.handle != nil })
		})
		other, ok := f.manager.physicalLoadScheduler.TryPrepare(context.Background())
		require.True(t, ok)
		_, err := other.Submit(10, &asyncPriorityTask{order: order}, nil)
		require.NoError(t, err)
		second := f.request(2, 1, 1)
		second.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: 20}
		f.manager.Acquire(second)
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool { return len(attempt.consumersLocked()) == 2 })
		})
		dropped := f.beginDrop(first)
		require.NoError(t, attempt.ctx.Err())
		require.Equal(t, int32(1), p.bases.Load())
		slot.Release()
		select {
		case first := <-order:
			require.Equal(t, "base", first)
		case <-time.After(5 * time.Second):
			t.Fatal("priority task not executed")
		}
		f.await(t, 1)
		select {
		case <-dropped:
		case <-time.After(5 * time.Second):
			t.Fatal("origin collection reference not released")
		}
		f.drop(t, second)
		require.Equal(t, int32(1), p.bases.Load())
		require.Zero(t, p.reads.Load())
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

func TestAsyncResourceWindowFullBackoffKeepsSnapshot(t *testing.T) {
	mockey.PatchConvey("bounded preparation refuses without metadata retry storm", t, func() {
		p := &asyncResourcePreparer{}
		f, _ := setupAsyncResourceTest(t, p, 1)
		held, ok := f.manager.physicalLoadScheduler.TryPrepare(context.Background())
		require.True(t, ok)
		defer held.Release()
		req := f.acquire(1, 1, 1)
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool {
				return r.snapshot == nil && r.preparing == nil && !r.bindings[0].retryAfter.IsZero() && !r.scheduled
			})
		})
		require.Zero(t, f.gets.Load())
		require.Zero(t, p.bases.Load())
		require.True(t, asyncResourceState(f, func(r *segmentResource) bool { return !r.bindings[0].refreshSnapshot && !r.dirty }))
		held.Release()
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
				var slot *conc.PoolSlot[any]
				if queued {
					var ok bool
					slot, ok = pool.TryAcquireSlot()
					require.True(t, ok)
					defer slot.Release()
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

func TestAsyncResourceReadPinsSourceUntilCompletion(t *testing.T) {
	mockey.PatchConvey("queued read holds both base and reuse", t, func() {
		source := &asyncPinnedRead{}
		p := &asyncResourcePreparer{readResult: func() segments.ReadState { return source }}
		f, pool := setupAsyncResourceTest(t, p, 4)
		first := f.acquire(1, 1, 1)
		f.await(t, 1)
		awaitAsyncCondition(t, func() bool { return asyncResourceState(f, func(r *segmentResource) bool { return r.preparing == nil }) })
		slot, ok := pool.TryAcquireSlot()
		require.True(t, ok)
		defer slot.Release()
		second := f.acquire(2, 2, 1)
		awaitAsyncCondition(t, func() bool {
			return asyncResourceState(f, func(r *segmentResource) bool {
				return r.preparing != nil && r.preparing.handle != nil && r.preparing.base != nil && r.preparing.base.operationRefs == 1
			})
		})
		require.Equal(t, int32(1), source.retained.Load())
		require.Zero(t, source.unretained.Load())
		f.drop(t, first)
		require.Zero(t, source.unretained.Load())
		slot.Release()
		f.await(t, 2)
		awaitAsyncCondition(t, func() bool { return source.unretained.Load() == 1 })
		f.drop(t, second)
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
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		manager := &SegmentResourceManager{}
		view := &viewResources{operationRefs: 1, dependenciesDone: make(chan struct{})}
		r := &segmentResource{manager: manager, ctx: ctx}
		current := &physicalPreparation{}
		r.preparing = current
		r.operations.Add(1)
		attempt := &physicalPreparation{resource: r, binding: &segmentBinding{view: view}, ctx: ctx, cancel: cancel, loadedBase: &fakeTransformSegment{}}
		attempt.complete(nil)
		attempt.complete(nil)
		require.Same(t, current, r.preparing)
		require.Equal(t, int32(1), destroyed.Load())
		require.Zero(t, view.operationRefs)
		r.operations.Wait()
	})
}

type asyncPriorityTask struct{ order chan string }

func (*asyncPriorityTask) Admit(context.Context) (loadscheduler.Admission, bool, error) {
	return nil, false, nil
}
func (p *asyncPriorityTask) Execute(context.Context) error { p.order <- "other"; return nil }
func (*asyncPriorityTask) Close()                          {}

func TestAsyncResourceExecutionFailureRefreshesMetadata(t *testing.T) {
	mockey.PatchConvey("execution failure follows the existing metadata retry path", t, func() {
		var calls atomic.Int32
		p := &asyncResourcePreparer{baseExecute: func(context.Context) error {
			if calls.Add(1) == 1 {
				return merr.WrapErrServiceNotReadyMsg("artifact unavailable")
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
		f.drop(t, req)
		require.Zero(t, p.closes.Load())
		require.Zero(t, p.releases.Load())
		permit, ok := f.manager.physicalLoadScheduler.TryPrepare(context.Background())
		require.True(t, ok)
		permit.Release()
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
			return r != nil && !r.bindings[0].retryAfter.IsZero()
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
		var held *loadscheduler.Permit
		awaitAsyncCondition(t, func() bool {
			var ok bool
			held, ok = f.manager.physicalLoadScheduler.TryPrepare(context.Background())
			return ok
		})
		defer held.Release()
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
					p.basePrepare = func(ctx context.Context) error { close(entered); <-ctx.Done(); return ctx.Err() }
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
				var slot *conc.PoolSlot[any]
				if !duringPrepare {
					var ok bool
					slot, ok = pool.TryAcquireSlot()
					require.True(t, ok)
					defer slot.Release()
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
					require.True(t, asyncResourceState(f, func(r *segmentResource) bool { return r.preparing == nil }))
				} else {
					require.NoError(t, <-done)
					cancel()
					require.True(t, asyncResourceState(f, func(r *segmentResource) bool { return r.preparing != nil && r.preparing.ctx.Err() == nil }))
					slot.Release()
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

func TestNewerAttemptExcludesViewWaitingForCatchup(t *testing.T) {
	binding := func(version int64) *segmentBinding {
		return &segmentBinding{manifest: version, view: &viewResources{
			req:        (&resourceTestFixture{}).request(version, 1, 1),
			collection: &fakeCollectionRuntimeGuard{schemaVersion: 1},
			buffer:     &fakeTransformLogGuard{},
		}}
	}
	older, newer := binding(1), binding(2)
	r := &segmentResource{bindings: []*segmentBinding{older, newer}}
	a := &physicalPreparation{resource: r, target: preparedSegmentRead{schema: 1, load: 1, manifest: 2}}
	require.Len(t, a.consumersLocked(), 2)
	r.reads = []*preparedSegmentRead{{schema: 1, load: 1, manifest: 1, base: &segmentBase{catchupRunning: true}}}
	consumers := a.consumersLocked()
	require.Len(t, consumers, 1)
	require.Same(t, newer, consumers[0])
}

func TestPublishDuringPreparationPrefersReadyReadOverFailedCatchup(t *testing.T) {
	failed := make(chan struct{})
	v := &viewResources{
		ctx: t.Context(), req: (&resourceTestFixture{}).request(1, 1, 1),
		collection: &fakeCollectionRuntimeGuard{schemaVersion: 1}, buffer: &fakeTransformLogGuard{},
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
	runResourceSchedulingTest(t, "failed metadata fetch yields before another binding", func(t *testing.T, f *resourceSchedulingFixture) {
		pool := conc.NewPool[any](1, conc.WithReservation(true))
		defer pool.Release()
		scheduler := loadscheduler.New(pool, func() int { return 1 })
		defer scheduler.Close()
		f.r.manager.physicalLoadScheduler = scheduler
		f.addBinding(2)
		gets := 0
		f.getMock.To(func(*resourceTestMetadata, context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
			gets++
			return SegmentLoadInfoSnapshot{}, merr.WrapErrServiceNotReadyMsg("metadata unavailable")
		})
		f.wake()
		f.runNext()
		require.Equal(t, 1, gets)
		require.Len(t, f.queue, 1)
		permit, ok := scheduler.TryPrepare(t.Context())
		require.True(t, ok)
		permit.Release()
	})
}
