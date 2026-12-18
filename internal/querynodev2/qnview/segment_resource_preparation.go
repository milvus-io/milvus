package qnview

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/internal/querynodev2/loadscheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SegmentResourceManagerOption func(*SegmentResourceManager)

// WithPhysicalLoadScheduler transfers scheduler ownership to the manager. Close
// cancels and joins it, while the shared LoadPool remains owned by its caller.
// Without this option the manager retains its synchronous preparation behavior.
func WithPhysicalLoadScheduler(scheduler *loadscheduler.Scheduler, preparer PhysicalSegmentPreparer) SegmentResourceManagerOption {
	if scheduler == nil || preparer == nil {
		panic(merr.WrapErrServiceInternalMsg("physical scheduling requires a scheduler and preparer"))
	}
	return func(m *SegmentResourceManager) { m.physicalLoadScheduler, m.preparer = scheduler, preparer }
}

// physicalPreparation is one resource incarnation's outstanding physical work.
// manager.mu protects its demand, handle and source references. Prepared objects
// and result fields pass from the preparing goroutine to scheduler execution and
// then completion; no other goroutine accesses them during that ownership.
type physicalPreparation struct {
	resource     *segmentResource
	binding      *segmentBinding
	collection   CollectionRuntime
	target       preparedSegmentRead
	ctx          context.Context
	cancel       context.CancelFunc
	permit       *loadscheduler.Permit
	handle       *loadscheduler.Handle
	manifest     *packed.LoadManifest
	base         *segmentBase
	reuse        segments.ReadState
	releaseReuse func()
	baseLoad     PreparedBaseLoad
	readLoad     PreparedReadLoad
	loadedBase   TransformSegment
	loadedRead   segments.ReadState
	finishOnce   sync.Once
}

func (r *segmentResource) beginPhysicalPreparationLocked(b *segmentBinding, collection CollectionRuntime, snapshot SegmentLoadInfoSnapshot, permit *loadscheduler.Permit) *physicalPreparation {
	ctx := permit.Context()
	a := &physicalPreparation{resource: r, binding: b, collection: collection, ctx: ctx, cancel: permit.Cancel, permit: permit}
	// Published reads may outlive the attempt and its original binding.
	a.target = preparedSegmentRead{schema: b.view.req.Meta.GetSchemaVersion(), load: b.view.req.Meta.GetLoadInfoVersion(), manifest: snapshotManifestVersion(snapshot), snapshot: &snapshot}
	r.preparing = a
	b.view.operationRefs++
	r.operations.Add(1)
	return a
}

// Demand is evaluated against the captured target, not against whichever new
// binding currently has the highest priority for this segment.
func (a *physicalPreparation) needsAttemptLocked(b *segmentBinding) bool {
	// An older read catching up independently must not inherit this attempt's failure.
	return b.prepared == nil && !b.view.failed && !b.view.released && b.view.collection != nil &&
		readMatchesBinding(&a.target, b) && !a.resource.hasMatchingReadLocked(b)
}

func (a *physicalPreparation) consumersLocked() []*segmentBinding {
	var consumers []*segmentBinding
	for _, b := range a.resource.bindings {
		if a.needsAttemptLocked(b) {
			consumers = append(consumers, b)
		}
	}
	return consumers
}

func (a *physicalPreparation) updateDemandLocked() int {
	var priority int
	found := false
	for _, b := range a.resource.bindings {
		if a.needsAttemptLocked(b) {
			value := int(b.view.req.Meta.GetControl().GetPreparationPriority())
			if !found || value > priority {
				priority = value
			}
			found = true
		}
	}
	if a.resource.closing || !found {
		if a.handle != nil {
			a.handle.Cancel()
		} else {
			a.cancel()
		}
		return 0
	}
	if a.handle != nil {
		a.handle.UpdatePriority(priority)
	}
	return priority
}

var physicalPrepareStage = stage.New("queryNode", "physical_load_prepare", "total")

// prepare runs on the NodeScheduler worker. It owns the permit until Submit
// succeeds and never executes payload loading or waits for admission.
func (a *physicalPreparation) prepare(schedulerCtx context.Context) {
	timer := physicalPrepareStage.Begin()
	// NodeScheduler shutdown interrupts preparation I/O, but after handoff the
	// physical task is owned by the resource and physical scheduler instead.
	stopSchedulerCancel := context.AfterFunc(schedulerCtx, a.cancel)
	defer stopSchedulerCancel()
	r, m := a.resource, a.resource.manager
	var err error
	transferred := false
	defer func() {
		if value := recover(); value != nil {
			err = merr.WrapErrServiceInternalMsg("physical preparation panicked: %v", value)
		}
		timer.End(err)
		if !transferred {
			defer a.permit.Release()
			defer func() {
				if value := recover(); value != nil {
					err = merr.WrapErrServiceInternalMsg("physical preparation cleanup panicked: %v", value)
				}
				a.complete(err)
			}()
			a.Close()
		}
	}()
	ctx := a.permit.Context()
	if err = ctx.Err(); err != nil {
		return
	}
	infoSnapshot := *a.target.snapshot
	infoSnapshot.LoadInfo, a.manifest, err = r.resolveLoadInfo(ctx, a.binding, a.collection, infoSnapshot)
	if err != nil {
		return
	}
	if a.manifest != nil {
		ctx = packed.WithLoadManifest(ctx, a.manifest)
	}
	// Keep the same manifest-bearing context for Execute and its companion reads.
	a.ctx = ctx
	m.mu.Lock()
	a.updateDemandLocked()
	if err = ctx.Err(); err == nil {
		a.base, a.reuse = r.findCompatibleBaseLocked(infoSnapshot.LoadInfo, a.collection)
		if a.base != nil {
			a.base.operationRefs++
		}
		if a.reuse != nil {
			a.releaseReuse = a.reuse.RetainReadState()
		}
	}
	m.mu.Unlock()
	if err != nil {
		return
	}
	if a.base == nil {
		a.baseLoad, err = m.preparer.PrepareBase(ctx, infoSnapshot.LoadInfo, a.collection)
	} else {
		a.readLoad, err = m.preparer.PrepareRead(ctx, a.base.segment, a.reuse, a.collection, infoSnapshot)
	}
	if err != nil {
		return
	}
	stopSchedulerCancel()
	if schedulerCtx.Err() != nil {
		a.cancel()
	}
	m.mu.Lock()
	priority := a.updateDemandLocked()
	if err = ctx.Err(); err == nil {
		a.handle, err = a.permit.Submit(priority, a, a.complete)
		transferred = err == nil
	}
	m.mu.Unlock()
}

func (a *physicalPreparation) Admit(ctx context.Context) (loadscheduler.Admission, bool, error) {
	if a.baseLoad != nil {
		return a.baseLoad.Admit(ctx)
	}
	return a.readLoad.Admit(ctx)
}

func (a *physicalPreparation) Execute(context.Context) (err error) {
	ctx := a.ctx
	if a.baseLoad != nil {
		a.loadedBase, a.loadedRead, err = a.baseLoad.Execute(ctx)
	} else {
		a.loadedRead, err = a.readLoad.Execute(ctx)
	}
	return err
}

func (a *physicalPreparation) Close() {
	if a.baseLoad != nil {
		a.baseLoad.Close()
	}
	if a.readLoad != nil {
		a.readLoad.Close()
	}
}

// complete runs after Prepared.Close and before admission release. It must
// destroy obsolete results and release every borrowed reference before Done;
// no native destruction or external callback runs under manager.mu.
func (a *physicalPreparation) complete(err error) {
	a.finishOnce.Do(func() { a.completeOnce(err) })
}

func (a *physicalPreparation) completeOnce(err error) {
	r, m := a.resource, a.resource.manager
	defer r.operations.Done()
	defer a.cancel()
	defer func() {
		m.mu.Lock()
		if a.base != nil {
			a.base.operationRefs--
		}
		a.binding.view.operationRefs--
		if r.preparing == a {
			r.preparing = nil
			r.wakeLocked()
		}
		m.mu.Unlock()
		m.cleanupView(a.binding.view)
	}()
	defer func() {
		if a.releaseReuse != nil {
			a.releaseReuse()
		}
	}()
	defer func() {
		if a.manifest != nil {
			a.manifest.Close()
		}
	}()
	var catchup *segmentBase
	var failedViews []*viewResources
	m.mu.Lock()
	current := r.preparing == a
	consumers := a.consumersLocked()
	keep := current && !r.closing && len(consumers) > 0 && a.ctx.Err() == nil
	if keep && err == nil {
		if a.loadedBase != nil {
			segment := &transformStartSegment{TransformSegment: a.loadedBase, startAfter: a.target.snapshot.LoadInfo.GetTransformStartAfterTimetick()}
			ctx, cancel := context.WithCancel(r.ctx) // #nosec G118 -- The base owns cancellation until retirement or resource shutdown.
			catchup = &segmentBase{segment: segment, snapshot: *a.target.snapshot, ctx: ctx, cancel: cancel, catchupRunning: true}
			r.bases = append(r.bases, catchup)
			r.operations.Add(1)
			a.loadedBase = nil
		}
		if a.loadedRead != nil {
			result := a.target
			result.base, result.read = a.base, a.loadedRead
			if catchup != nil {
				result.base = catchup
			}
			r.reads = append(r.reads, &result)
			a.loadedRead = nil
			if a.base != nil && a.base.caughtUp {
				r.publishReadyLocked()
			}
		}
		for _, b := range consumers {
			b.resetRetryLocked()
		}
	} else if keep && err != nil {
		for _, b := range consumers {
			// A terminal refusal or exhausted admission retries release the plan.
			// Let manager backoff refresh stale metadata before the next attempt.
			b.snapshot = nil
			b.refreshSnapshot = b.manifest != 0 && !typeutil.IsExternalCollection(b.view.collection.Schema())
			b.backoffLocked()
			if merr.GetErrorType(err) == merr.InputError {
				failedViews = append(failedViews, b.view)
			}
		}
	}
	m.mu.Unlock()
	if catchup != nil {
		go r.catchup(catchup)
	}
	if a.loadedRead != nil {
		a.loadedRead.ReleaseReadState()
	}
	if a.loadedBase != nil {
		_ = a.loadedBase.Release(context.WithoutCancel(r.ctx))
	}
	for _, view := range failedViews {
		m.failView(view, err)
	}
	if err != nil && keep {
		mlog.RatedWarn(r.ctx, 0.2, "asynchronous segment preparation will retry", mlog.FieldSegmentID(r.id), mlog.Err(err))
	}
}
