package qnview

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type resourceTestLoader struct{}

type resourceTestPlan struct {
	ctx     context.Context
	execute func() error
}

func (*resourceTestPlan) Admit(context.Context) (scheduler.Admission, bool, error) {
	return nil, false, nil
}
func (p *resourceTestPlan) Execute(context.Context) error { return p.execute() }
func (*resourceTestPlan) Close()                          {}

func (*resourceTestLoader) AdoptReadState(TransformSegment, segments.ReadState) error {
	panic("unpatched")
}

func (l *resourceTestLoader) PrepareLoad(ctx context.Context, req LoadRequest, result *LoadResult) (scheduler.Prepared, error) {
	return &resourceTestPlan{ctx: ctx, execute: func() error {
		base := req.Base
		var err error
		if base == nil {
			base, err = l.Load(ctx, req.LoadInfo, req.Collection)
			if err != nil {
				return err
			}
		}
		read, err := l.PrepareReadState(ctx, base, req.Reuse, req.Collection, SegmentLoadInfoSnapshot{LoadInfo: req.LoadInfo})
		if err != nil {
			if req.Base == nil {
				_ = base.Release(ctx)
			}
			return err
		}
		if req.Base == nil {
			result.Base = base
		}
		result.Read = read
		return nil
	}}, nil
}

func (*resourceTestLoader) Load(context.Context, *querypb.SegmentLoadInfo, CollectionRuntime) (TransformSegment, error) {
	panic("unpatched")
}

func (*resourceTestLoader) PrepareReadState(context.Context, TransformSegment, segments.ReadState, CollectionRuntime, SegmentLoadInfoSnapshot) (segments.ReadState, error) {
	panic("unpatched")
}

type resourceTestRead struct{ segments.Segment }

func (*resourceTestRead) PKCandidate() pkoracle.Candidate { return nil }
func (*resourceTestRead) RetainReadState() func()         { panic("unpatched") }
func (*resourceTestRead) ReleaseReadState()               { panic("unpatched") }

type resourceTestMetadata struct{}

func (*resourceTestMetadata) GetQueryViewSegmentLoadInfo(context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
	panic("unpatched")
}

type resourceTestFixture struct {
	dependencyMock *mockey.Mocker
	loadMock       *mockey.Mocker
	prepareMock    *mockey.Mocker
	releaseMock    *mockey.Mocker
	registerMock   *mockey.Mocker
	manager        *SegmentResourceManager
	ready          chan int32
	getMock        *mockey.Mocker
	gets           atomic.Int32
	manifest       atomic.Int64
	loads          atomic.Int32
	prepares       atomic.Int32
	releases       atomic.Int32
}

func setupResourceTest(t *testing.T, prepare func(CollectionRuntime) error) *resourceTestFixture {
	pool := scheduler.NewPool(2)
	t.Cleanup(pool.Release)
	return setupResourceManager(t, prepare, &resourceTestLoader{}, scheduler.New(pool, func() int { return -1 }))
}

func setupResourceManager(t *testing.T, prepare func(CollectionRuntime) error, loader PhysicalSegmentLoader, physical *scheduler.Scheduler) *resourceTestFixture {
	adoptMock := mockey.Mock((*resourceTestLoader).AdoptReadState).Return(nil).Build()
	t.Cleanup(func() { adoptMock.UnPatch() })
	f := &resourceTestFixture{ready: make(chan int32, 20)}
	f.manifest.Store(1)
	f.loadMock = mockey.Mock((*resourceTestLoader).Load).To(func(_ *resourceTestLoader, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
		f.loads.Add(1)
		return &fakeTransformSegment{id: info.SegmentID, partitionID: info.PartitionID}, nil
	}).Build()
	t.Cleanup(func() { f.loadMock.UnPatch() })
	f.prepareMock = mockey.Mock((*resourceTestLoader).PrepareReadState).To(func(_ *resourceTestLoader, _ context.Context, _ TransformSegment, _ segments.ReadState, c CollectionRuntime, _ SegmentLoadInfoSnapshot) (segments.ReadState, error) {
		f.prepares.Add(1)
		if prepare != nil {
			if err := prepare(c); err != nil {
				return nil, err
			}
		}
		return &resourceTestRead{}, nil
	}).Build()
	t.Cleanup(func() { f.prepareMock.UnPatch() })
	retainMock := mockey.Mock((*resourceTestRead).RetainReadState).Return(func() {}).Build()
	t.Cleanup(func() { retainMock.UnPatch() })
	releaseReadMock := mockey.Mock((*resourceTestRead).ReleaseReadState).Return().Build()
	t.Cleanup(func() { releaseReadMock.UnPatch() })
	f.releaseMock = mockey.Mock((*fakeTransformSegment).Release).To(func(*fakeTransformSegment, context.Context) error { f.releases.Add(1); return nil }).Build()
	t.Cleanup(func() { f.releaseMock.UnPatch() })
	f.getMock = mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
		f.gets.Add(1)
		return resourceSnapshot(collectionID, segmentID, f.manifest.Load()), nil
	}).Build()
	t.Cleanup(func() { f.getMock.UnPatch() })
	f.dependencyMock = mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).To(func(_ *fakeQueryViewCollectionRuntimeManager, _ context.Context, view *qviews.QueryViewAtQueryNode) (CollectionRuntimeGuard, bool, error) {
		version := view.IntoProto().Meta.SchemaVersion
		return &fakeCollectionRuntimeGuard{schemaVersion: int64(version), schema: &schemapb.CollectionSchema{Version: version}}, false, nil
	}).Build()
	t.Cleanup(func() { f.dependencyMock.UnPatch() })
	f.registerMock = mockey.Mock((*fakeTransformLogBuffer).RegisterSegment).Return(instantTransformRegistration{}, nil).Build()
	t.Cleanup(func() { f.registerMock.UnPatch() })
	scheduler := nodescheduler.New(2)
	t.Cleanup(scheduler.Close)
	f.manager = NewSegmentResourceManager(t.Context(), scheduler, physical, loader, &resourceTestMetadata{}, &fakeTransformLogBuffer{}, &fakeQueryViewCollectionRuntimeManager{}, nil)
	t.Cleanup(physical.Close)
	return f
}

func (f *resourceTestFixture) request(version int64, schema int32, load uint64) AcquireSegments {
	meta := buildHandlerTestMeta(version)
	meta.SchemaVersion, meta.LoadInfoVersion = schema, load
	view := &viewpb.QueryViewOfQueryNode{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 10, SegmentIds: []int64{1000}, SegmentManifestVersions: []int64{1}}}}
	req := AcquireSegments{Meta: meta, View: view, Key: qviews.NewQueryViewAtQueryNode(meta, view).QueryViewKey(), OnReady: func(map[int64][]int64) { f.ready <- schema }}
	return req
}

func (f *resourceTestFixture) acquire(version int64, schema int32, load uint64) AcquireSegments {
	req := f.request(version, schema, load)
	f.manager.Acquire(req)
	return req
}

func (f *resourceTestFixture) beginDrop(req AcquireSegments) <-chan struct{} {
	done := make(chan struct{})
	f.manager.Release(ReleaseSegments{Key: req.Key, OnDropped: func() { close(done) }})
	return done
}

func (f *resourceTestFixture) drop(t *testing.T, req AcquireSegments) {
	done := f.beginDrop(req)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("release did not complete")
	}
}

func (f *resourceTestFixture) await(t *testing.T, schema int32) {
	select {
	case got := <-f.ready:
		require.Equal(t, schema, got)
	case <-time.After(5 * time.Second):
		t.Fatal("resource did not converge")
	}
}

func TestSegmentResourceOutOfOrderSchemasAndQueryLifetime(t *testing.T) {
	mockey.PatchConvey("older schema prepares after newer schema without reloading shared rows", t, func() {
		f := setupResourceTest(t, nil)
		var retiredCollections atomic.Int32
		mockey.Mock((*fakeCollectionRuntimeGuard).Release).To(func(*fakeCollectionRuntimeGuard) { retiredCollections.Add(1) }).Build()
		newer := f.acquire(2, 2, 99)
		f.await(t, 2)
		older := f.acquire(3, 1, 2)
		f.await(t, 1)
		require.EqualValues(t, 1, f.loads.Load())
		handles, err := f.manager.AcquireSealedSegmentHandles(t.Context(), older.Key, older.View, 0)
		require.NoError(t, err)
		require.EqualValues(t, 1000, handles[0].ID())
		require.EqualValues(t, 10, handles[0].PartitionID())
		require.NotNil(t, handles[0].Segment())
		f.drop(t, newer)
		dropped := f.beginDrop(older)
		requireDropPending(t, dropped)
		require.EqualValues(t, 1, retiredCollections.Load(), "the executing query retains its View's collection")
		require.Zero(t, f.releases.Load(), "executing query owns the concrete resource")
		handles[0].Release()
		handles[0].Release()
		awaitShutdown(t, dropped)
		require.Eventually(t, func() bool { return f.releases.Load() == 1 }, 5*time.Second, time.Millisecond)
		require.Eventually(t, func() bool { return retiredCollections.Load() == 2 }, 5*time.Second, time.Millisecond)
	})
}

func TestSegmentResourceBlockedRequirementDoesNotStarveOthers(t *testing.T) {
	mockey.PatchConvey("unavailable materialization does not block another binding", t, func() {
		var materialized atomic.Bool
		f := setupResourceTest(t, func(c CollectionRuntime) error {
			if c.SchemaVersion() == 2 && !materialized.Load() {
				return merr.WrapErrServiceNotReadyMsg("materialization pending")
			}
			return nil
		})
		pending := f.acquire(1, 2, 99)
		require.Eventually(t, func() bool { return f.prepares.Load() > 0 }, 5*time.Second, time.Millisecond)
		serving := f.acquire(2, 1, 2)
		f.await(t, 1)
		materialized.Store(true)
		f.await(t, 2) // no repeated coordinator push or metadata change
		f.drop(t, pending)
		f.drop(t, serving)
		require.GreaterOrEqual(t, f.loads.Load(), int32(2))
		require.Equal(t, f.loads.Load(), f.releases.Load(), "failed first reads and the serving base must all be released")
	})
}

func TestSegmentResourceFetchesAfterDependencies(t *testing.T) {
	mockey.PatchConvey("metadata is fetched only after dependencies resolve", t, func() {
		f := setupResourceTest(t, nil)
		gate := make(chan struct{})
		f.dependencyMock.UnPatch()
		mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).To(func(_ *fakeQueryViewCollectionRuntimeManager, ctx context.Context, _ *qviews.QueryViewAtQueryNode) (CollectionRuntimeGuard, bool, error) {
			select {
			case <-gate:
				return &fakeCollectionRuntimeGuard{schema: &schemapb.CollectionSchema{Version: 1}}, false, nil
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		}).Build()
		req := f.acquire(1, 1, 1)
		require.Never(t, func() bool { return f.gets.Load() != 0 }, 50*time.Millisecond, time.Millisecond)
		require.Zero(t, f.loads.Load())
		close(gate)
		f.await(t, 1)
		f.drop(t, req)
	})
}

func TestSegmentResourceReleaseSerializesReconstruction(t *testing.T) {
	mockey.PatchConvey("a late load cannot publish into its same-ID replacement", t, func() {
		entered, resume := make(chan struct{}), make(chan struct{})
		var attempts atomic.Int32
		f := setupResourceTest(t, func(CollectionRuntime) error {
			if attempts.Add(1) == 1 {
				close(entered)
				<-resume
			}
			return nil
		})
		first := f.acquire(1, 1, 1)
		<-entered
		dropped := make(chan struct{})
		f.manager.Release(ReleaseSegments{Key: first.Key, OnDropped: func() { close(dropped) }})
		next := f.acquire(2, 2, 2)
		require.EqualValues(t, 1, f.loads.Load())
		close(resume)
		f.await(t, 2)
		select {
		case <-dropped:
		case <-time.After(5 * time.Second):
			t.Fatal("old release stalled")
		}
		require.EqualValues(t, 2, f.loads.Load())
		require.EqualValues(t, 1, f.releases.Load())
		f.drop(t, next)
		require.EqualValues(t, 2, f.releases.Load())
	})
}

func TestSegmentResourceSameSchemaDifferentScopeAndManifest(t *testing.T) {
	mockey.PatchConvey("new View prepares new manifest while retained Views keep their reads", t, func() {
		f := setupResourceTest(t, nil)
		a := f.acquire(1, 1, 99)
		f.await(t, 1)
		b := f.acquire(2, 1, 2)
		f.await(t, 1)
		require.EqualValues(t, 1, f.loads.Load())
		require.EqualValues(t, 1, f.gets.Load())
		f.manifest.Store(2)
		next := f.request(3, 1, 2)
		next.View.Partitions[0].SegmentManifestVersions = []int64{2}
		f.manager.Acquire(next)
		f.await(t, 1)
		f.manager.mu.Lock()
		require.EqualValues(t, 1, f.manager.views[a.Key].bindings[1000].prepared.manifest)
		require.EqualValues(t, 1, f.manager.views[b.Key].bindings[1000].prepared.manifest)
		require.EqualValues(t, 2, f.manager.views[next.Key].bindings[1000].prepared.manifest)
		f.manager.mu.Unlock()
		require.EqualValues(t, 2, f.gets.Load())
		require.EqualValues(t, 1, f.loads.Load(), "compatible rows share their physical base")
		f.drop(t, a)
		f.drop(t, b)
		f.drop(t, next)
	})
}

func resourceSnapshot(collectionID, segmentID, manifest int64) SegmentLoadInfoSnapshot {
	return SegmentLoadInfoSnapshot{CollectionID: collectionID, SegmentID: segmentID, LoadInfo: &querypb.SegmentLoadInfo{
		CollectionID: collectionID, SegmentID: segmentID, PartitionID: 10, NumOfRows: 10,
		ManifestPath: packed.MarshalManifestPath("test", manifest), StorageVersion: storage.StorageV3, TransformStartAfterTimetick: 50,
	}}
}

func TestSegmentResourceBaseReuseCoverage(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		viewCursor, cursor, applied        uint64
		pending, poisoned, external, reuse bool
	}{
		{name: "equal cursor during catchup", viewCursor: 50, cursor: 50, pending: true, reuse: true},
		{name: "gap during catchup", viewCursor: 80, cursor: 80, pending: true, applied: 90},
		{name: "gap after catchup", viewCursor: 80, cursor: 80, applied: 79},
		{name: "covered through cursor", viewCursor: 80, cursor: 80, applied: 80, reuse: true},
		{name: "covered beyond cursor", viewCursor: 80, cursor: 80, applied: 90, reuse: true},
		{name: "base ahead of frontier during catchup", viewCursor: 40, cursor: 80, pending: true, reuse: true},
		{name: "base at frontier during catchup", viewCursor: 50, cursor: 80, pending: true, reuse: true},
		{name: "applied through frontier", viewCursor: 65, cursor: 80, applied: 65, reuse: true},
		{name: "behind frontier", viewCursor: 65, cursor: 80, applied: 64},
		{name: "frontier gap during catchup", viewCursor: 65, cursor: 80, pending: true, applied: 90},
		{name: "missing frontier falls back to cursor", viewCursor: 0, cursor: 80, applied: 79},
		{name: "external refresh", viewCursor: 80, cursor: 80, applied: 90, external: true},
		{name: "poisoned at equal cursor", viewCursor: 50, cursor: 50, applied: 90, poisoned: true},
		{name: "earlier cursor", viewCursor: 40, cursor: 40, applied: 90},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey("a replacement View keeps only a compatible base", t, func() {
				f := setupResourceTest(t, nil)
				defer f.manager.Close()
				f.getMock.UnPatch()
				mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
					snapshot := resourceSnapshot(collectionID, segmentID, f.manifest.Load())
					snapshot.LoadInfo.Level = datapb.SegmentLevel_L1
					if snapshotManifestVersion(snapshot) == 2 {
						snapshot.LoadInfo.TransformStartAfterTimetick = tc.cursor
					}
					return snapshot, nil
				}).Build()
				if tc.external {
					f.dependencyMock.UnPatch()
					schema := &schemapb.CollectionSchema{
						ExternalSpec: `{"format":"milvus-table"}`,
						Fields:       []*schemapb.FieldSchema{{FieldID: 100, ExternalField: "id"}},
					}
					mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).Return(&fakeCollectionRuntimeGuard{schema: schema}, false, nil).Build()
				}
				first := newFakeTransformRegistration()
				first.appliedTimeTick.Store(tc.applied)
				if !tc.pending {
					close(first.waitCh)
				}
				f.registerMock.UnPatch()
				var registrations atomic.Int32
				mockey.Mock((*fakeTransformLogBuffer).RegisterSegment).To(func(_ *fakeTransformLogBuffer, _ context.Context, _ TransformSegment) (TransformRegistration, error) {
					if registrations.Add(1) == 1 {
						return first, nil
					}
					return instantTransformRegistration{}, nil
				}).Build()
				old := f.acquire(1, 1, 1)
				if tc.pending {
					require.Eventually(t, func() bool { return registrations.Load() == 1 }, time.Second, time.Millisecond)
				} else {
					f.await(t, 1)
				}
				if tc.poisoned {
					first.onFailure(merr.ErrServiceInternal)
				}

				f.manifest.Store(2)
				next := f.request(2, 2, 1)
				next.Meta.TransformStartAfterTimetick = tc.viewCursor
				next.View.Partitions[0].SegmentManifestVersions[0] = 2
				f.manager.Acquire(next)
				if tc.pending && tc.reuse {
					require.Eventually(t, func() bool { return f.prepares.Load() == 2 }, time.Second, time.Millisecond)
					require.Empty(t, f.ready)
					f.drop(t, old)
					close(first.waitCh)
					f.await(t, 2)
				} else {
					// A fresh base can become Ready even while the old one is blocked.
					f.await(t, 2)
					f.drop(t, old)
					if tc.pending {
						close(first.waitCh)
					}
				}
				wantLoads, wantCursor := 2, tc.cursor
				if tc.reuse {
					wantLoads, wantCursor = 1, 50
				}
				require.EqualValues(t, wantLoads, f.loads.Load())
				require.EqualValues(t, 2, f.prepares.Load())
				handles, err := f.manager.AcquireSealedSegmentHandles(t.Context(), next.Key, next.View, 0)
				require.NoError(t, err)
				gotCursor := handles[0].Segment().TransformStartAfterTimeTick()
				handles[0].Release()
				require.Equal(t, wantCursor, gotCursor)
				f.drop(t, next)
				require.True(t, first.unregistered)
				require.EqualValues(t, wantLoads, f.releases.Load())
			})
		})
	}
}

func TestSegmentResourceReadReuseRequiresViewCursor(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pending bool
		applied uint64
		reuse   bool
	}{
		{name: "catchup pending", pending: true, applied: 80},
		{name: "application behind", applied: 79},
		{name: "covered", applied: 80, reuse: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey("a no-match compaction advances F without changing the manifest", t, func() {
				f := setupResourceTest(t, nil)
				defer f.manager.Close()
				f.getMock.To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
					snapshot := resourceSnapshot(collectionID, segmentID, 1)
					if f.gets.Add(1) > 1 {
						snapshot.LoadInfo.TransformStartAfterTimetick = 80
					}
					return snapshot, nil
				})
				first := newFakeTransformRegistration()
				first.appliedTimeTick.Store(tc.applied)
				registered := make(chan struct{})
				f.registerMock.To(func(_ *fakeTransformLogBuffer, _ context.Context, segment TransformSegment) (TransformRegistration, error) {
					if segment.TransformStartAfterTimeTick() == 50 {
						close(registered)
						return first, nil
					}
					return instantTransformRegistration{}, nil
				})
				old := f.request(1, 1, 1)
				old.Meta.TransformStartAfterTimetick = 50
				if tc.pending {
					// The new read could also satisfy the older binding.
					old.OnReady = nil
				} else {
					close(first.waitCh)
				}
				f.manager.Acquire(old)
				awaitShutdown(t, registered)
				if !tc.pending {
					f.await(t, 1)
				}
				next := f.request(2, 1, 1)
				next.Meta.TransformStartAfterTimetick = 80
				f.manager.Acquire(next)
				f.await(t, 1)
				f.manager.mu.Lock()
				read := f.manager.views[next.Key].bindings[1000].prepared
				original := f.manager.views[old.Key].bindings[1000].prepared
				f.manager.mu.Unlock()
				if tc.reuse {
					require.Same(t, original, read)
					require.EqualValues(t, 1, f.gets.Load())
					require.EqualValues(t, 1, f.loads.Load())
					require.EqualValues(t, 1, f.prepares.Load())
				} else {
					require.EqualValues(t, 2, f.gets.Load())
					require.EqualValues(t, 2, f.loads.Load())
					require.EqualValues(t, 80, read.base.segment.TransformStartAfterTimeTick())
				}
			})
		})
	}
}

func TestSegmentResourceCursorAdvancesDuringSelection(t *testing.T) {
	runResourceSchedulingTest(t, "a newly reusable read cannot strand a binding", func(t *testing.T, f *resourceSchedulingFixture) {
		b := f.r.bindings[0]
		b.manifest = 1
		b.view.req.Meta.TransformStartAfterTimetick = 80
		reg := newFakeTransformRegistration()
		reg.appliedTimeTick.Store(79)
		base := &segmentBase{segment: &fakeTransformSegment{startAfter: 50}, registration: reg, caughtUp: true}
		read := &preparedSegmentRead{schema: 1, load: 1, manifest: 1, base: base, read: &resourceTestRead{}}
		f.r.reads = []*preparedSegmentRead{read}
		snapshot := f.snapshot(1)
		snapshot.LoadInfo.TransformStartAfterTimetick = 80
		f.getMock.Return(snapshot, nil)
		f.wake()
		mockey.Mock((*fakeTransformRegistration).AppliedTimeTick).To(func() uint64 {
			return reg.appliedTimeTick.Swap(80)
		}).Build()
		f.runNext()
		require.True(t, b.reported)
		require.Same(t, read, b.prepared)
		require.Zero(t, f.prepares)
	})
}

func TestSegmentResourceRotationStillPublishesLaterReads(t *testing.T) {
	runResourceSchedulingTest(t, "a rotating turn publishes reads beyond the selected binding", func(t *testing.T, f *resourceSchedulingFixture) {
		ready := f.addBinding(2)
		ready.manifest = 1
		f.r.reads = []*preparedSegmentRead{{schema: 2, load: 1, manifest: 1, base: &segmentBase{caughtUp: true}}}
		f.r.prioritySelections = 8
		selected, _ := f.r.nextBindingLocked()
		require.Same(t, f.r.bindings[0], selected)
		require.True(t, ready.reported)
	})
}

func TestSegmentResourceRefreshesBehindViewCursor(t *testing.T) {
	mockey.PatchConvey("a new schema refreshes a matching manifest before registering above the retention floor", t, func() {
		f := setupResourceTest(t, nil)
		defer f.manager.Close()
		refresh, dropped := make(chan struct{}), make(chan struct{})
		var retentionStart atomic.Uint64
		var registered atomic.Uint64
		first := newFakeTransformRegistration()
		first.appliedTimeTick.Store(50)
		close(first.waitCh)
		f.registerMock.To(func(_ *fakeTransformLogBuffer, _ context.Context, segment TransformSegment) (TransformRegistration, error) {
			start := segment.TransformStartAfterTimeTick()
			if start < retentionStart.Load() {
				return nil, merr.ErrServiceInternal
			}
			if registered.Swap(start) == 0 {
				return first, nil
			}
			return instantTransformRegistration{}, nil
		})
		var staleAt, retryAt time.Time
		f.getMock.To(func(_ *resourceTestMetadata, ctx context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
			snapshot := resourceSnapshot(collectionID, segmentID, 1)
			switch f.gets.Add(1) {
			case 2:
				close(refresh)
				select {
				case <-dropped:
				case <-ctx.Done():
					return SegmentLoadInfoSnapshot{}, ctx.Err()
				}
				staleAt = time.Now()
				snapshot.LoadInfo.TransformStartAfterTimetick = 79
			case 3:
				retryAt = time.Now()
				snapshot.LoadInfo.TransformStartAfterTimetick = 80
			}
			return snapshot, nil
		})
		old := f.acquire(1, 1, 1)
		f.await(t, 1)
		next := f.request(2, 2, 1)
		next.Meta.TransformStartAfterTimetick = 80
		f.manager.Acquire(next)
		awaitShutdown(t, refresh)
		f.drop(t, old)
		retentionStart.Store(80)
		close(dropped)
		f.await(t, 2)
		require.EqualValues(t, 3, f.gets.Load())
		require.GreaterOrEqual(t, retryAt.Sub(staleAt), 160*time.Millisecond)
		require.EqualValues(t, 2, f.loads.Load())
		require.EqualValues(t, 80, registered.Load())
	})
}

func TestSegmentResourceRejectsStaleBindingSnapshot(t *testing.T) {
	runResourceSchedulingTest(t, "zero-manifest retries preserve the shared snapshot", func(t *testing.T, f *resourceSchedulingFixture) {
		b := f.r.bindings[0]
		b.view.req.Meta.TransformStartAfterTimetick = 80
		cached := f.snapshot(2)
		cached.LoadInfo.TransformStartAfterTimetick = 90
		f.r.snapshot = &cached
		for _, tc := range []struct {
			version uint64
			cursor  uint64
		}{
			{3, 79}, // Newer manifest, still behind the View.
			{2, 85}, // Same manifest, behind cached coverage.
			{1, 95}, // Older manifest despite a later cursor.
		} {
			stale := f.snapshot(tc.version)
			stale.LoadInfo.TransformStartAfterTimetick = tc.cursor
			f.getMock.Return(stale, nil)
			f.wake()
			f.runNext()
			require.Same(t, &cached, f.r.snapshot)
			require.Nil(t, b.snapshot)
			require.Zero(t, f.prepares)
			require.True(t, b.retryAfter.After(time.Now()))
			time.Sleep(time.Until(b.retryAfter))
		}
		f.getMock.Return(cached, nil)
		f.wake()
		f.runNext()
		require.True(t, b.reported)
		require.Nil(t, b.snapshot)
		require.Same(t, f.r.snapshot, b.prepared.snapshot)
		require.Equal(t, 1, f.prepares)
	})
}

func TestSegmentResourceSharesLaggingSnapshotByManifest(t *testing.T) {
	for _, tc := range []struct {
		name           string
		external       bool
		requested      int64
		requiredCursor uint64
		wantManifest   int64
	}{
		{"external view keeps its exact revision", true, 8, 300, 7},
		{"ordinary view can use a newer revision", false, 8, 300, 8},
		{"only the view missing its revision fails", true, 7, 200, 7},
		{"an unavailable revision cannot catch up by retrying", true, 7, 300, 7},
	} {
		runResourceSchedulingTest(t, tc.name, func(t *testing.T, f *resourceSchedulingFixture) {
			older, newer, future := f.r.bindings[0], f.addBinding(2), f.addBinding(3)
			older.manifest, newer.manifest, future.manifest = 7, tc.requested, 9
			older.view.req.Meta.TransformStartAfterTimetick = 100
			newer.view.req.Meta.TransformStartAfterTimetick = tc.requiredCursor
			newer.view.req.Meta.Control = &viewpb.QueryViewControl{PreparationPriority: 10}
			if tc.external {
				for _, b := range f.r.bindings {
					b.view.collection.Schema().Fields = []*schemapb.FieldSchema{{ExternalField: "external_id"}}
				}
			}
			cached, response := f.snapshot(7), f.snapshot(8)
			cached.LoadInfo.TransformStartAfterTimetick = 100
			response.LoadInfo.TransformStartAfterTimetick = 200
			f.r.snapshot = &cached
			f.getMock.Return(response, nil)

			f.wake()
			f.runNext()
			require.True(t, future.retryAfter.After(time.Now()))
			if tc.requested == 7 {
				require.True(t, newer.view.failed)
			} else {
				require.Equal(t, future.retryAfter, newer.retryAfter)
			}
			require.Equal(t, tc.wantManifest, snapshotManifestVersion(*f.r.snapshot))
			f.runNext()
			require.True(t, older.reported)
			require.Equal(t, tc.wantManifest, older.prepared.manifest)
			require.Equal(t, 1, f.getMock.Times())
		})
	}
}

func TestMetadataFetchDoesNotFailCaughtUpExternalRead(t *testing.T) {
	for _, tc := range []struct {
		name    string
		publish bool
		err     error
	}{
		{"cursor advanced", false, nil},
		{"read already published", true, nil},
		{"missing segment after publication", true, merr.WrapErrSegmentNotFound(1000)},
		{"missing segment after cursor advance", false, merr.WrapErrSegmentNotFound(1000)},
		{"batch failure after publication", true, merr.WrapErrServiceInternalMsg("unexpected result")},
	} {
		runResourceSchedulingTest(t, tc.name, func(t *testing.T, f *resourceSchedulingFixture) {
			b := f.r.bindings[0]
			b.manifest = 7
			b.view.collection.Schema().Fields = []*schemapb.FieldSchema{{ExternalField: "external_id"}}
			b.view.req.Meta.TransformStartAfterTimetick = 200
			future := f.addBinding(2)
			future.manifest = 9 // Keep the shared RPC live when the first read becomes ready.
			cached := f.snapshot(7)
			cached.LoadInfo.TransformStartAfterTimetick = 100
			f.r.snapshot = &cached
			reg := newFakeTransformRegistration()
			base := &segmentBase{segment: &fakeTransformSegment{startAfter: 100}, registration: reg, caughtUp: !tc.publish}
			read := &preparedSegmentRead{schema: 1, load: 1, manifest: 7, snapshot: &cached, base: base, read: &resourceTestRead{}}
			f.r.reads = []*preparedSegmentRead{read}
			f.getMock.To(func(*resourceTestMetadata, context.Context, int64, int64) (SegmentLoadInfoSnapshot, error) {
				reg.appliedTimeTick.Store(200)
				if tc.publish {
					f.r.manager.mu.Lock()
					base.caughtUp = true
					f.r.publishReadyLocked()
					f.r.wakeLocked()
					f.r.manager.mu.Unlock()
				}
				return f.snapshot(8), tc.err
			})

			f.wake()
			f.runNext()
			require.False(t, b.view.failed)
			require.True(t, b.reported)
			require.Same(t, read, b.prepared)
			require.Nil(t, b.retryBackoff)
			if tc.err == nil {
				require.True(t, future.retryAfter.After(time.Now()))
			} else {
				require.Equal(t, errors.Is(tc.err, merr.ErrSegmentNotFound), future.view.failed)
			}
			require.Zero(t, f.prepares)
			close(reg.waitCh)
			mockey.Mock((*resourceTestRead).RetainReadState).Return(func() {}).Build()
			handles, err := f.r.manager.AcquireSealedSegmentHandles(t.Context(), b.view.req.Key, b.view.req.View, 200)
			require.NoError(t, err)
			require.Len(t, handles, 1)
			handles[0].Release()
		})
	}
}

func TestSegmentResourceReleaseWhileDependenciesPending(t *testing.T) {
	mockey.PatchConvey("release cancels dependency work and finishes without creating native state", t, func() {
		f := setupResourceTest(t, nil)
		entered := make(chan struct{})
		f.dependencyMock.UnPatch()
		mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).To(func(_ *fakeQueryViewCollectionRuntimeManager, ctx context.Context, _ *qviews.QueryViewAtQueryNode) (CollectionRuntimeGuard, bool, error) {
			close(entered)
			<-ctx.Done()
			return nil, false, ctx.Err()
		}).Build()
		req := f.acquire(1, 1, 1)
		<-entered
		f.drop(t, req)
		require.Empty(t, f.ready)
		require.Zero(t, f.loads.Load())
	})
}

func TestSegmentResourceRetriesDependencies(t *testing.T) {
	mockey.PatchConvey("dependency retry wakes the complete binding without another snapshot", t, func() {
		f := setupResourceTest(t, nil)
		f.dependencyMock.UnPatch()
		var calls atomic.Int32
		mockey.Mock((*fakeQueryViewCollectionRuntimeManager).Acquire).To(func(_ *fakeQueryViewCollectionRuntimeManager, _ context.Context, _ *qviews.QueryViewAtQueryNode) (CollectionRuntimeGuard, bool, error) {
			if calls.Add(1) == 1 {
				return nil, true, merr.WrapErrServiceNotReadyMsg("schema pending")
			}
			return &fakeCollectionRuntimeGuard{schema: &schemapb.CollectionSchema{Version: 1}}, false, nil
		}).Build()
		req := f.acquire(1, 1, 1)
		f.await(t, 1)
		require.EqualValues(t, 2, calls.Load())
		f.drop(t, req)
	})
}

func TestSegmentResourceEmptyAssignmentPreparesDependencies(t *testing.T) {
	mockey.PatchConvey("an empty assignment still prepares schema and buffer", t, func() {
		f := setupResourceTest(t, nil)
		meta := buildHandlerTestMeta(1)
		view := &viewpb.QueryViewOfQueryNode{NodeId: 1}
		ready := make(chan map[int64][]int64, 1)
		req := AcquireSegments{Meta: meta, View: view, Key: qviews.NewQueryViewAtQueryNode(meta, view).QueryViewKey(), OnReady: func(ids map[int64][]int64) { ready <- ids }}
		f.manager.Acquire(req)
		select {
		case ids := <-ready:
			require.Empty(t, ids)
		case <-time.After(time.Second):
			t.Fatal("empty view stalled")
		}
		f.manager.mu.Lock()
		require.NotNil(t, f.manager.views[req.Key].collection)
		require.NotNil(t, f.manager.views[req.Key].buffer)
		f.manager.mu.Unlock()
		f.drop(t, req)
		require.Zero(t, f.loads.Load())
	})
}

func TestSegmentResourceSharedPreparationSurvivesInitiatorRelease(t *testing.T) {
	mockey.PatchConvey("releasing the initiating view leaves a shared preparation alive", t, func() {
		entered, resume := make(chan struct{}), make(chan struct{})
		var calls atomic.Int32
		f := setupResourceTest(t, func(CollectionRuntime) error {
			if calls.Add(1) == 1 {
				close(entered)
				<-resume
			}
			return nil
		})
		var retiredCollections atomic.Int32
		mockey.Mock((*fakeCollectionRuntimeGuard).Release).To(func(*fakeCollectionRuntimeGuard) { retiredCollections.Add(1) }).Build()
		first := f.acquire(1, 1, 1)
		<-entered
		next := f.acquire(2, 1, 1)
		// Acquire starts dependency preparation asynchronously. Only a ready
		// consumer can keep the shared attempt alive after the initiator leaves.
		f.manager.mu.Lock()
		dependenciesDone := f.manager.views[next.Key].dependenciesDone
		f.manager.mu.Unlock()
		awaitShutdown(t, dependenciesDone)
		dropped := f.beginDrop(first)
		requireDropPending(t, dropped)
		require.Zero(t, retiredCollections.Load(), "native preparation still borrows the released View's schema")
		require.Zero(t, f.releases.Load())
		close(resume)
		f.await(t, 1)
		awaitShutdown(t, dropped)
		require.Eventually(t, func() bool { return retiredCollections.Load() == 1 }, 5*time.Second, time.Millisecond)
		require.EqualValues(t, 1, f.loads.Load())
		f.drop(t, next)
	})
}

func TestPrunedResourceSlicesReleaseBackingReferences(t *testing.T) {
	first := &segmentBase{caughtUp: true}
	second := &segmentBase{caughtUp: true}
	retired := &preparedSegmentRead{base: first, read: &resourceTestRead{}}
	live := &preparedSegmentRead{base: second, read: &resourceTestRead{}}
	r := &segmentResource{
		reads:    []*preparedSegmentRead{retired, live},
		bases:    []*segmentBase{first, second},
		bindings: []*segmentBinding{{prepared: live}},
	}
	readBacking, baseBacking := r.reads[:], r.bases[:]
	require.Len(t, r.pruneReadsLocked(), 1)
	require.Equal(t, []*preparedSegmentRead{live}, r.reads)
	require.Nil(t, readBacking[1])
	require.Equal(t, []*segmentBase{first}, r.pruneBasesLocked())
	require.Equal(t, []*segmentBase{second}, r.bases)
	require.Nil(t, baseBacking[1])
}

func TestSegmentResourceManagerListsQueryViewCollections(t *testing.T) {
	mockey.PatchConvey("collections are listed while a QueryView holds them", t, func() {
		f := setupResourceTest(t, nil)
		require.Empty(t, f.manager.CollectionIDs())
		first := f.acquire(1, 1, 1)
		second := f.acquire(2, 1, 1)
		require.Equal(t, []int64{testCollectionID}, f.manager.CollectionIDs())
		f.await(t, 1)
		f.await(t, 1)
		f.drop(t, first)
		require.Equal(t, []int64{testCollectionID}, f.manager.CollectionIDs())
		f.drop(t, second)
		require.Empty(t, f.manager.CollectionIDs())
	})
}

func (f *resourceTestFixture) awaitPreparationCleanup(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		f.manager.mu.Lock()
		defer f.manager.mu.Unlock()
		return f.manager.resources[1000].preparing == nil
	}, 5*time.Second, time.Millisecond)
}

func TestSegmentResourceSharesManifestWithinPreparation(t *testing.T) {
	mockey.PatchConvey("each preparation shares one opened revision", t, func() {
		dir := t.TempDir()
		config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
		first, err := packed.CreateManifestForSegment(filepath.Join(dir, "segment"), []string{"100"}, "parquet",
			[]packed.Fragment{{FilePath: filepath.Join(dir, "segment", "data.parquet"), EndRow: 10}}, config)
		require.NoError(t, err)
		artifact := packed.ManifestIndexInfo{
			ColumnName: "100", IndexName: "vector", IndexType: "HNSW", FieldID: 100, IndexID: 5,
			BuildID: 30, IndexVersion: 1, Path: "30/1", IndexFileKeys: []string{"index.bin"},
			IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
		}
		first, err = packed.CommitManifestUpdates(first, config, &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{artifact}})
		require.NoError(t, err)
		artifact.BuildID, artifact.Path = 31, "31/1"
		second, err := packed.CommitManifestUpdates(first, config, &packed.ManifestUpdates{
			Indexes:   []packed.ManifestIndexInfo{artifact},
			DeltaLogs: []packed.DeltaLogEntry{{Path: "delta.parquet", NumEntries: 1}},
		})
		require.NoError(t, err)
		_, firstVersion, err := packed.UnmarshalManifestPath(first)
		require.NoError(t, err)
		_, secondVersion, err := packed.UnmarshalManifestPath(second)
		require.NoError(t, err)

		withPK, err := packed.CommitManifestUpdates(second, config, &packed.ManifestUpdates{
			Indexes: []packed.ManifestIndexInfo{{
				ColumnName: "104", IndexName: "__milvus_pk_lookup", IndexType: "STL_SORT", FieldID: 104, IndexID: -104,
				BuildID: 32, IndexVersion: 1, Path: "32/1", IndexFileKeys: []string{"pk.bin"},
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
			}},
		})
		require.NoError(t, err)
		_, pkVersion, err := packed.UnmarshalManifestPath(withPK)
		require.NoError(t, err)

		f := setupResourceTest(t, nil)
		defer f.manager.Close()
		f.dependencyMock.To(func(_ *fakeQueryViewCollectionRuntimeManager, _ context.Context, view *qviews.QueryViewAtQueryNode) (CollectionRuntimeGuard, bool, error) {
			version := view.IntoProto().Meta.SchemaVersion
			return &fakeCollectionRuntimeGuard{
				schemaVersion: int64(version), schema: &schemapb.CollectionSchema{Version: version, Fields: []*schemapb.FieldSchema{
					{FieldID: 104, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				}},
				updatedIndexes: []*indexpb.IndexInfo{{IndexID: 5, FieldID: 100}},
			}, false, nil
		})
		var prepared []*querypb.SegmentLoadInfo
		var prepareManifests []*packed.LoadManifest
		f.prepareMock.To(func(_ *resourceTestLoader, ctx context.Context, _ TransformSegment, _ segments.ReadState, _ CollectionRuntime, snapshot SegmentLoadInfoSnapshot) (segments.ReadState, error) {
			prepared = append(prepared, snapshot.LoadInfo)
			prepareManifests = append(prepareManifests, packed.LoadManifestFromContext(ctx, snapshot.LoadInfo.GetManifestPath()))
			return &resourceTestRead{}, nil
		})
		f.getMock.UnPatch()
		mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
			snapshot := resourceSnapshot(collectionID, segmentID, f.manifest.Load())
			snapshot.LoadInfo.ManifestPath = first
			if f.manifest.Load() >= secondVersion {
				snapshot.LoadInfo.ManifestPath = second
				snapshot.LoadInfo.TransformStartAfterTimetick = 55
			}
			snapshot.ManifestIndexes = &querypb.QueryViewManifestIndexes{}
			snapshot.LiveIndexIDs = typeutil.NewUniqueSet(5, -104)
			if f.manifest.Load() == pkVersion {
				snapshot.LoadInfo.ManifestPath = withPK
			}
			return snapshot, nil
		}).Build()

		var opened []*packed.LoadManifest
		var failedOnce bool
		failed := make(chan struct{})
		retryOpen := make(chan struct{})
		f.manager.openManifest = func(ctx context.Context, path string, _ *indexpb.StorageConfig) (*packed.LoadManifest, error) {
			if packed.SameManifestPath(path, second) {
				if !failedOnce {
					failedOnce = true
					close(failed)
					return nil, merr.ErrServiceUnavailable
				}
				select {
				case <-retryOpen:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			manifest, err := packed.OpenLoadManifest(ctx, path, config)
			opened = append(opened, manifest)
			return manifest, err
		}
		f.manifest.Store(firstVersion)
		one := f.request(1, 1, 1)
		one.View.Partitions[0].SegmentManifestVersions = []int64{firstVersion}
		f.manager.Acquire(one)
		f.await(t, 1)
		f.awaitPreparationCleanup(t)
		require.Len(t, opened, 1)
		require.Len(t, prepared, 1)
		require.EqualValues(t, 30, prepared[0].GetIndexInfos()[0].GetBuildID())
		require.Same(t, opened[0], prepareManifests[0])
		require.Nil(t, opened[0].Native())

		two := f.request(2, 2, 2)
		two.View.Partitions[0].SegmentManifestVersions = []int64{firstVersion}
		f.manager.Acquire(two)
		f.await(t, 2)
		f.awaitPreparationCleanup(t)
		require.Len(t, opened, 2)
		require.Len(t, prepared, 2)
		require.EqualValues(t, 30, prepared[1].GetIndexInfos()[0].GetBuildID())
		require.Same(t, opened[1], prepareManifests[1])
		require.Nil(t, opened[1].Native())

		f.manifest.Store(secondVersion)
		three := f.request(3, 3, 3)
		three.View.Partitions[0].SegmentManifestVersions = []int64{secondVersion}
		f.manager.Acquire(three)
		select {
		case <-failed:
		case <-time.After(5 * time.Second):
			t.Fatal("new revision was not prepared")
		}
		require.Empty(t, f.ready)
		f.manager.mu.Lock()
		previousRead := f.manager.views[one.Key].bindings[1000].prepared
		f.manager.mu.Unlock()
		require.NotNil(t, previousRead)
		require.Equal(t, firstVersion, previousRead.manifest)

		close(retryOpen)
		f.await(t, 3)
		f.awaitPreparationCleanup(t)
		require.Len(t, opened, 3)
		require.Len(t, prepared, 3)
		require.EqualValues(t, 31, prepared[2].GetIndexInfos()[0].GetBuildID())
		require.EqualValues(t, 55, prepared[2].GetTransformStartAfterTimetick())
		require.Same(t, opened[2], prepareManifests[2])
		require.Nil(t, opened[2].Native())
		require.Len(t, opened[2].DeltaPaths(), 1)

		// The vector index arrived first. A later PK build alone must cause
		// a new read on the same base, with no schema or load config change.
		require.Len(t, prepared[2].GetIndexInfos(), 1)
		f.manifest.Store(pkVersion)
		four := f.request(4, 3, 3)
		four.View.Partitions[0].SegmentManifestVersions = []int64{pkVersion}
		f.manager.Acquire(four)
		f.await(t, 3)
		require.Len(t, prepared, 4)
		require.Len(t, prepared[3].GetIndexInfos(), 2)
		require.EqualValues(t, 1, f.loads.Load())
		var pk *querypb.FieldIndexInfo
		for _, idx := range prepared[3].GetIndexInfos() {
			if idx.GetIndexID() == -104 {
				pk = idx
			}
		}
		require.EqualValues(t, 32, pk.GetBuildID())
		require.Contains(t, pk.GetIndexParams(), &commonpb.KeyValuePair{Key: "pk_index_type", Value: "STL_SORT"})
		require.Len(t, prepared[2].GetIndexInfos(), 1)

		f.drop(t, four)
		f.drop(t, three)
		f.drop(t, two)
		f.drop(t, one)
	})
}

func TestSegmentResourceLoadsStorageV3WithoutIndexSummaries(t *testing.T) {
	mockey.PatchConvey("legacy index metadata and a shared StorageV3 manifest", t, func() {
		params := paramtable.Get()
		require.True(t, params.CommonCfg.UseLoonFFI.GetAsBool())
		dir := t.TempDir()
		base := filepath.Join(dir, "segment")
		config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
		path, err := packed.CreateManifestForSegment(base, []string{"100"}, "parquet",
			[]packed.Fragment{{FilePath: filepath.Join(base, "data.parquet"), EndRow: 10}}, config)
		require.NoError(t, err)
		delta := filepath.Join(base, "delta.parquet")
		path, err = packed.CommitManifestUpdates(path, config, &packed.ManifestUpdates{
			DeltaLogs: []packed.DeltaLogEntry{{Path: delta, NumEntries: 1}},
		})
		require.NoError(t, err)
		_, version, err := packed.UnmarshalManifestPath(path)
		require.NoError(t, err)

		f := setupResourceTest(t, nil)
		defer f.manager.Close()
		f.manifest.Store(version)
		legacyIndex := &querypb.FieldIndexInfo{IndexID: 5, FieldID: 100, BuildID: 30, IndexFilePaths: []string{"index_v1/legacy"}}
		f.dependencyMock.To(func(_ *fakeQueryViewCollectionRuntimeManager, _ context.Context, view *qviews.QueryViewAtQueryNode) (CollectionRuntimeGuard, bool, error) {
			version := view.IntoProto().Meta.SchemaVersion
			return &fakeCollectionRuntimeGuard{
				schemaVersion: int64(version), schema: &schemapb.CollectionSchema{Version: version},
				updatedIndexes: []*indexpb.IndexInfo{{IndexID: 5, FieldID: 100}},
			}, false, nil
		})
		f.getMock.To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
			snapshot := resourceSnapshot(collectionID, segmentID, version)
			snapshot.LoadInfo.ManifestPath = path
			snapshot.LoadInfo.IndexInfos = []*querypb.FieldIndexInfo{legacyIndex}
			return snapshot, nil
		})
		var opened, loadManifest, readManifest *packed.LoadManifest
		var openCount int
		var loadIndexes, readIndexes []*querypb.FieldIndexInfo
		f.manager.openManifest = func(ctx context.Context, path string, _ *indexpb.StorageConfig) (*packed.LoadManifest, error) {
			openCount++
			var err error
			opened, err = packed.OpenLoadManifest(ctx, path, config)
			return opened, err
		}
		f.loadMock.To(func(_ *resourceTestLoader, ctx context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
			loadManifest = packed.LoadManifestFromContext(ctx, info.GetManifestPath())
			loadIndexes = info.GetIndexInfos()
			return &fakeTransformSegment{id: info.SegmentID, partitionID: info.PartitionID}, nil
		})
		f.prepareMock.To(func(_ *resourceTestLoader, ctx context.Context, _ TransformSegment, _ segments.ReadState, _ CollectionRuntime, snapshot SegmentLoadInfoSnapshot) (segments.ReadState, error) {
			readManifest = packed.LoadManifestFromContext(ctx, snapshot.LoadInfo.GetManifestPath())
			readIndexes = snapshot.LoadInfo.GetIndexInfos()
			return &resourceTestRead{}, nil
		})
		req := f.request(1, 1, 1)
		req.View.Partitions[0].SegmentManifestVersions = []int64{version}
		f.manager.Acquire(req)
		f.await(t, 1)
		f.awaitPreparationCleanup(t)
		require.Equal(t, 1, openCount)
		require.NotNil(t, opened)
		require.Same(t, opened, loadManifest)
		require.Same(t, opened, readManifest)
		require.Equal(t, []string{delta}, opened.DeltaPaths())
		require.Len(t, loadIndexes, 1)
		require.Equal(t, legacyIndex.GetIndexFilePaths(), loadIndexes[0].GetIndexFilePaths())
		require.Len(t, readIndexes, 1)
		require.Equal(t, legacyIndex.GetBuildID(), readIndexes[0].GetBuildID())
		require.Nil(t, opened.Native())
		f.drop(t, req)
	})
}

func TestSegmentResourceClosesManifestOnRejectedReservation(t *testing.T) {
	mockey.PatchConvey("rejected reservation closes the attempt's manifest", t, func() {
		dir := t.TempDir()
		config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
		basePath := filepath.Join(dir, "segment")
		path, err := packed.CreateManifestForSegment(basePath, []string{"100"}, "parquet",
			[]packed.Fragment{{FilePath: filepath.Join(basePath, "data.parquet"), EndRow: 10}}, config)
		require.NoError(t, err)
		_, version, err := packed.UnmarshalManifestPath(path)
		require.NoError(t, err)

		f := setupResourceTest(t, nil)
		var opened []*packed.LoadManifest
		f.manager.openManifest = func(ctx context.Context, path string, _ *indexpb.StorageConfig) (*packed.LoadManifest, error) {
			manifest, err := packed.OpenLoadManifest(ctx, path, config)
			opened = append(opened, manifest)
			return manifest, err
		}
		f.getMock.To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
			snapshot := resourceSnapshot(collectionID, segmentID, version)
			snapshot.LoadInfo.ManifestPath = path
			snapshot.ManifestIndexes = &querypb.QueryViewManifestIndexes{}
			return snapshot, nil
		})
		var admitted []*packed.LoadManifest
		mockey.Mock((*resourceTestPlan).Admit).To(func(a *resourceTestPlan, _ context.Context) (scheduler.Admission, bool, error) {
			admitted = append(admitted, packed.LoadManifestFromContext(a.ctx, path))
			if len(admitted) == 1 {
				return nil, false, merr.ErrServiceUnavailable
			}
			return nil, false, nil
		}).Build()
		req := f.acquire(1, 1, 1)
		f.await(t, 1)
		f.awaitPreparationCleanup(t)
		f.drop(t, req)
		require.Len(t, opened, 2)
		require.Len(t, admitted, 2)
		for i, manifest := range opened {
			require.Same(t, manifest, admitted[i])
			require.Nil(t, manifest.Native())
		}
	})
}

func TestSegmentResourceLocalIndexesRequireLiveDefinitions(t *testing.T) {
	mockey.PatchConvey("prepare filters removed definitions in the pinned manifest and catalog tasks", t, func() {
		root := t.TempDir()
		config := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
		base := filepath.Join(root, "insert_log/1/2/3")
		path, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), config, &packed.ManifestUpdates{
			Indexes: []packed.ManifestIndexInfo{{
				IndexID: -104, FieldID: 104, ColumnName: "104", IndexName: "__milvus_pk_lookup",
				IndexType: "STL_SORT", BuildID: 35, IndexVersion: 1, Path: "35/1", IndexFileKeys: []string{"pk.bin"},
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
			}, {
				IndexID: 5, FieldID: 100, ColumnName: "100", IndexName: "dropped",
				IndexType: "HNSW", BuildID: 30, IndexVersion: 1, Path: "30/1", IndexFileKeys: []string{"removed.bin"},
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
			}},
		})
		require.NoError(t, err)
		manager := &SegmentResourceManager{
			loader: &resourceTestLoader{},
			openManifest: func(ctx context.Context, path string, _ *indexpb.StorageConfig) (*packed.LoadManifest, error) {
				return packed.OpenLoadManifest(ctx, path, config)
			},
		}
		resource := &segmentResource{manager: manager, id: 3, collectionID: 1}
		snapshot := resourceSnapshot(1, 3, 1)
		snapshot.LoadInfo.PartitionID = 2
		snapshot.LoadInfo.ManifestPath = path
		snapshot.ManifestIndexes = &querypb.QueryViewManifestIndexes{FinishedTasks: []*indexpb.IndexFilePathInfo{
			{IndexID: 6, FieldID: 101, SegmentID: 3, BuildID: 31, IndexFilePaths: []string{"live.bin"}},
			{IndexID: 7, FieldID: 102, SegmentID: 3, BuildID: 32, IndexFilePaths: []string{"unselected.bin"}},
			{IndexID: 8, FieldID: 103, SegmentID: 3, BuildID: 33, IndexFilePaths: []string{"removed-task.bin"}},
		}}
		viewParam := &commonpb.KeyValuePair{Key: "ef", Value: "77"}
		collection := &fakeCollectionRuntimeGuard{
			schema: &schemapb.CollectionSchema{},
			updatedIndexes: []*indexpb.IndexInfo{
				{IndexID: 5, FieldID: 100},
				{IndexID: 6, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{viewParam}},
				{IndexID: 8, FieldID: 103},
			},
		}
		collection.schema.Fields = []*schemapb.FieldSchema{{FieldID: 104, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}
		snapshot.LiveIndexIDs = typeutil.NewUniqueSet(6, 7)
		info, manifest, err := resource.resolveLoadInfo(t.Context(), collection, snapshot)
		require.NoError(t, err)
		manifest.Close()
		indexes := info.GetIndexInfos()
		require.Len(t, indexes, 1)
		require.EqualValues(t, 6, indexes[0].GetIndexID())
		require.Equal(t, []string{"live.bin"}, indexes[0].GetIndexFilePaths())
		require.Contains(t, indexes[0].GetIndexParams(), viewParam)

		// A live system index loads without a user index selection.
		snapshot.LiveIndexIDs = typeutil.NewUniqueSet(-104)
		info, manifest, err = resource.resolveLoadInfo(t.Context(), collection, snapshot)
		require.NoError(t, err)
		manifest.Close()
		indexes = info.GetIndexInfos()
		require.Len(t, indexes, 1)
		require.EqualValues(t, -104, indexes[0].GetIndexID())
		require.Contains(t, indexes[0].GetIndexParams(), &commonpb.KeyValuePair{Key: "pk_index_type", Value: "STL_SORT"})

		snapshot.LiveIndexIDs = typeutil.NewUniqueSet()
		info, manifest, err = resource.resolveLoadInfo(t.Context(), collection, snapshot)
		require.NoError(t, err)
		manifest.Close()
		require.Empty(t, info.GetIndexInfos())

		snapshot.LiveIndexIDs = typeutil.NewUniqueSet(6)
		snapshot.ManifestIndexes.FinishedTasks[0].BuildID = 0
		_, _, err = resource.resolveLoadInfo(t.Context(), collection, snapshot)
		var invalid *invalidManifestIndexesError
		require.ErrorAs(t, err, &invalid)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	})
}

func TestSegmentResourceRetriesWithCurrentManifestAfterArtifactRemoval(t *testing.T) {
	for _, tc := range []struct {
		name      string
		objectErr func(string) error
	}{
		{
			name: "os_not_exist",
			objectErr: func(file string) error {
				_, err := os.ReadFile(file)
				return err
			},
		},
		{
			name: "segcore_object_not_exist",
			objectErr: func(file string) error {
				return merr.SegcoreError(int32(merr.CodeObjectNotExist), "object removed: "+file)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			base := filepath.Join(root, "segment")
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
			manifest, err := packed.CreateManifestForSegment(base, []string{"100"}, "parquet",
				[]packed.Fragment{{FilePath: filepath.Join(base, "old.parquet"), EndRow: 10}}, cfg)
			require.NoError(t, err)
			artifact := packed.ManifestIndexInfo{
				FieldID: 100, ColumnName: "100", IndexID: 5, IndexName: "idx", IndexType: "HNSW",
				BuildID: 30, IndexVersion: 1, Path: "30/1", IndexFileKeys: []string{"index.bin"},
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
			}
			old, err := packed.CommitManifestUpdates(manifest, cfg, &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{artifact}})
			require.NoError(t, err)
			_, oldVersion, err := packed.UnmarshalManifestPath(old)
			require.NoError(t, err)
			file := filepath.Join(base, "_index/30/1/index.bin")
			require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o755))
			require.NoError(t, os.WriteFile(file, []byte("artifact"), 0o600))

			f := setupResourceTest(t, nil)
			defer f.manager.Close()
			f.manager.openManifest = func(ctx context.Context, manifest string, _ *indexpb.StorageConfig) (*packed.LoadManifest, error) {
				return packed.OpenLoadManifest(ctx, manifest, cfg)
			}
			f.dependencyMock.To(func(_ *fakeQueryViewCollectionRuntimeManager, _ context.Context, view *qviews.QueryViewAtQueryNode) (CollectionRuntimeGuard, bool, error) {
				version := view.IntoProto().Meta.SchemaVersion
				return &fakeCollectionRuntimeGuard{
					schemaVersion: int64(version), schema: &schemapb.CollectionSchema{Version: version},
					updatedIndexes: []*indexpb.IndexInfo{{IndexID: 5, FieldID: 100}},
				}, false, nil
			})
			f.getMock.To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
				snapshot := resourceSnapshot(collectionID, segmentID, oldVersion)
				snapshot.ManifestIndexes = &querypb.QueryViewManifestIndexes{}
				snapshot.LiveIndexIDs = typeutil.NewUniqueSet(5)
				if f.gets.Add(1) == 1 {
					snapshot.LoadInfo.ManifestPath = old
				} else {
					snapshot.LoadInfo.ManifestPath = manifest
					snapshot.LoadInfo.TransformStartAfterTimetick = 55
				}
				return snapshot, nil
			})
			started := make(chan *querypb.SegmentLoadInfo, 1)
			resume := make(chan struct{})
			retried := make(chan *querypb.SegmentLoadInfo, 1)
			missing := make(chan error, 1)
			f.loadMock.To(func(_ *resourceTestLoader, ctx context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
				if f.loads.Add(1) == 1 {
					started <- info
					select {
					case <-resume:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				if info.GetManifestPath() == old {
					err := tc.objectErr(file)
					select {
					case missing <- err:
					default:
					}
					return nil, err
				}
				retried <- info
				return &fakeTransformSegment{id: info.GetSegmentID(), partitionID: info.GetPartitionID()}, nil
			})

			req := f.request(1, 1, 1)
			req.View.Partitions[0].SegmentManifestVersions = []int64{oldVersion}
			unrecoverable := atomic.Bool{}
			req.OnUnrecoverable = func(...*viewpb.SegmentPerparingFailure) { unrecoverable.Store(true) }
			f.manager.Acquire(req)
			select {
			case info := <-started:
				require.Equal(t, old, info.GetManifestPath())
				require.Equal(t, []string{file}, info.GetIndexInfos()[0].GetIndexFilePaths())
			case <-time.After(5 * time.Second):
				t.Fatal("load did not receive the original manifest")
			}

			// The GC test exercises this removal through the real orphan scan.
			manifest, err = packed.CommitManifestUpdates(old, cfg, &packed.ManifestUpdates{
				DropColumns: []string{"100"},
				ColumnGroups: []packed.ColumnGroupEntry{{Columns: []string{"100"}, Format: "parquet", Files: []packed.ColumnGroupFileEntry{{
					Path: filepath.Join(base, "new.parquet"), StartIndex: 0, EndIndex: 10,
				}}}},
			})
			require.NoError(t, err)
			require.NoError(t, os.Remove(file))
			close(resume)
			f.await(t, 1)
			require.False(t, unrecoverable.Load(), "CodeObjectNotExist must refresh manifest instead of failing the view immediately")
			require.Error(t, <-missing)
			info := <-retried
			require.Equal(t, manifest, info.GetManifestPath())
			require.Empty(t, info.GetIndexInfos(), "the definition stays live, but the retracted build is absent")
			require.EqualValues(t, 55, info.GetTransformStartAfterTimetick())
			require.EqualValues(t, 2, f.gets.Load())
			f.drop(t, req)
		})
	}
}

func TestSegmentResourceReleaseDuringFailedPreparationPreservesSiblingSnapshot(t *testing.T) {
	mockey.PatchConvey("a released binding's failed load leaves the accepted metadata available", t, func() {
		const manifestVersion = 7
		f := setupResourceTest(t, nil)
		defer f.manager.Close()
		started, resume := make(chan struct{}), make(chan struct{})
		defer func() {
			select {
			case <-resume:
			default:
				close(resume)
			}
		}()
		f.getMock.UnPatch()
		mockey.Mock((*resourceTestMetadata).GetQueryViewSegmentLoadInfo).To(func(_ *resourceTestMetadata, _ context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error) {
			if f.gets.Add(1) == 1 {
				return resourceSnapshot(collectionID, segmentID, manifestVersion), nil
			}
			return SegmentLoadInfoSnapshot{}, merr.WrapErrServiceNotReadyMsg("coordinator unavailable")
		}).Build()
		loaded := make(chan *querypb.SegmentLoadInfo, 1)
		f.loadMock.UnPatch()
		mockey.Mock((*resourceTestLoader).Load).To(func(_ *resourceTestLoader, ctx context.Context, info *querypb.SegmentLoadInfo, collection CollectionRuntime) (TransformSegment, error) {
			f.loads.Add(1)
			if collection.SchemaVersion() == 1 {
				close(started)
				select {
				case <-resume:
					return nil, os.ErrNotExist
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			loaded <- info
			return &fakeTransformSegment{id: info.GetSegmentID(), partitionID: info.GetPartitionID()}, nil
		}).Build()
		first := f.request(1, 1, 1)
		first.View.Partitions[0].SegmentManifestVersions[0] = manifestVersion
		f.manager.Acquire(first)
		awaitShutdown(t, started)
		sibling := f.request(2, 2, 2)
		sibling.View.Partitions[0].SegmentManifestVersions[0] = manifestVersion
		f.manager.Acquire(sibling)
		dropped := f.beginDrop(first)
		close(resume)
		awaitShutdown(t, dropped)
		f.await(t, 2)
		info := <-loaded
		require.Equal(t, packed.MarshalManifestPath("test", manifestVersion), info.GetManifestPath())
		require.EqualValues(t, 50, info.GetTransformStartAfterTimetick())
		require.EqualValues(t, 1, f.gets.Load())
		require.EqualValues(t, 2, f.loads.Load())
		f.drop(t, sibling)
	})
}

func TestMergedSearchBorrowOutlivesViewAndOwner(t *testing.T) {
	mockey.PatchConvey("only the last borrower releases the pinned read", t, func() {
		f := setupResourceTest(t, nil)
		old := f.acquire(1, 1, 1)
		f.await(t, 1)
		first, err := f.manager.AcquireSealedSegmentHandles(t.Context(), old.Key, old.View, 0)
		require.NoError(t, err)
		second, err := f.manager.AcquireSealedSegmentHandles(t.Context(), old.Key, old.View, 0)
		require.NoError(t, err)
		require.NotZero(t, SearchReadIdentity(first[0]))
		require.Equal(t, SearchReadIdentity(first[0]), SearchReadIdentity(second[0]))
		next := f.acquire(2, 2, 2)
		f.await(t, 2)
		newer, err := f.manager.AcquireSealedSegmentHandles(t.Context(), next.Key, next.View, 0)
		require.NoError(t, err)
		require.NotEqual(t, SearchReadIdentity(first[0]), SearchReadIdentity(newer[0]))
		release := BorrowSearchHandle(first[0])
		secondBorrow := BorrowSearchHandle(first[0])
		dropped := f.beginDrop(old)
		first[0].Release()
		first[0].Release()
		second[0].Release()
		requireDropPending(t, dropped)
		release()
		release()
		requireDropPending(t, dropped)
		secondBorrow()
		awaitShutdown(t, dropped)
		newer[0].Release()
		f.drop(t, next)
	})
}

func TestSearchHitReacquireOriginalManifest(t *testing.T) {
	mockey.PatchConvey("retained QN view after another manifest becomes ready", t, func() {
		f := setupResourceTest(t, nil)
		a := f.acquire(1, 1, 99)
		f.await(t, 1)
		get := func(r AcquireSegments) SegmentReadIdentity {
			hs, err := f.manager.AcquireSealedSegmentHandles(t.Context(), r.Key, r.View, 0)
			require.NoError(t, err)
			require.Len(t, hs, 1)
			id := SearchReadIdentity(hs[0])
			hs[0].Release()
			return id
		}
		first := get(a)
		f.manifest.Store(2)
		b := f.request(2, 1, 2)
		b.View.Partitions[0].SegmentManifestVersions = []int64{2}
		f.manager.Acquire(b)
		f.await(t, 1)
		require.Same(t, first.read, get(a).read)
		require.NotSame(t, first.read, get(b).read)
		f.drop(t, a)
		_, err := f.manager.AcquireSealedSegmentHandles(t.Context(), a.Key, a.View, 0)
		require.Error(t, err)
		f.drop(t, b)
	})
}
