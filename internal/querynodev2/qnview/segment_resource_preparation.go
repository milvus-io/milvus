package qnview

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// segmentPreparation is one resource incarnation's outstanding physical work.
// manager.mu protects its demand, handle and source references. Only the task
// writes result, and only completion reads it after task cleanup.
type segmentPreparation struct {
	resource   *segmentResource
	binding    *segmentBinding // nil after a queued load takes its own collection pin.
	collection CollectionRuntimeGuard
	replay     *typeutil.SharedReference[replayRange]
	target     preparedSegmentRead
	permit     *scheduler.Permit
	handle     *scheduler.Handle
	manifest   *packed.LoadManifest
	result     LoadResult
	finishOnce sync.Once
}

func (r *segmentResource) beginPreparationLocked(b *segmentBinding, snapshot *SegmentLoadInfoSnapshot, permit *scheduler.Permit) *segmentPreparation {
	a := &segmentPreparation{resource: r, binding: b, collection: b.view.collection, permit: permit}
	a.replay = b.view.buffer.Clone()
	// Published reads may outlive the attempt and its original binding.
	a.target = preparedSegmentRead{schema: b.view.req.Meta.GetSchemaVersion(), load: b.view.req.Meta.GetLoadInfoVersion(), manifest: snapshotManifestVersion(*snapshot), snapshot: snapshot}
	r.preparing = a
	b.view.operationRefs++
	r.operations.Add(1)
	return a
}

// Demand is evaluated against the captured target, not against whichever new
// binding currently has the highest priority for this segment.
func (a *segmentPreparation) needsAttemptLocked(b *segmentBinding) bool {
	// An older read catching up independently must not inherit this attempt's failure.
	return b.prepared == nil && !b.view.failed && !b.view.released &&
		readMatchesBinding(&a.target, b) && a.resource.matchingReadLocked(b) == nil
}

// The departing view still owns its buffer until Release drops manager.mu.
// Take the narrowest surviving range that covers the base's certified cursor.
func (a *segmentPreparation) handoffReplayLocked(departing *viewResources) {
	if a.replay == nil || a.replay != departing.buffer {
		return
	}
	cursor := a.target.snapshot.LoadInfo.GetTransformStartAfterTimetick()
	best := departing
	for _, b := range a.resource.bindings {
		start := b.view.req.Meta.GetTransformStartAfterTimetick()
		if start >= best.req.Meta.GetTransformStartAfterTimetick() && start <= cursor &&
			b.view.buffer != nil && b.view.req.Meta.GetVchannel() == departing.req.Meta.GetVchannel() &&
			a.needsAttemptLocked(b) {
			best = b.view
		}
	}
	if best != departing {
		old := a.replay
		a.replay = best.buffer.Clone()
		old.Close() // Only drop the task's pin. The view still owns another.
	}
}

func (a *segmentPreparation) consumersLocked() []*segmentBinding {
	var consumers []*segmentBinding
	for _, b := range a.resource.bindings {
		if b.view.collection != nil && a.needsAttemptLocked(b) {
			consumers = append(consumers, b)
		}
	}
	return consumers
}

// A replacement awaiting its collection can retain the read, but only
// bindings with ready dependencies participate in retry handling.
func (a *segmentPreparation) acceptReadLocked() bool {
	needed := false
	for _, b := range a.resource.bindings {
		if !a.needsAttemptLocked(b) {
			continue
		}
		needed = true
		if b.view.collection != nil {
			b.resetRetryLocked()
		}
	}
	return needed
}

// The original binding may have been released during manifest I/O. Use
// the highest-priority live consumer for both scheduling and base selection.
func (a *segmentPreparation) updateDemandLocked() (priority int, viewCursor uint64) {
	found := false
	for _, b := range a.resource.bindings {
		if a.needsAttemptLocked(b) {
			value := int(b.view.req.Meta.GetControl().GetPreparationPriority())
			if !found || value > priority {
				priority = value
				viewCursor = b.view.req.Meta.GetTransformStartAfterTimetick()
			}
			found = true
		}
	}
	if a.resource.closing || !found {
		if a.handle != nil {
			a.handle.Cancel()
		} else {
			a.permit.Cancel()
		}
		return 0, 0
	}
	if a.handle != nil {
		a.handle.UpdatePriority(priority)
	}
	return priority, viewCursor
}

var physicalPrepareStage = stage.New("queryNode", "physical_load_prepare", "total")

// prepare runs on the NodeScheduler worker. It owns the permit until Submit
// succeeds and never executes payload loading or waits for admission.
func (a *segmentPreparation) prepare(schedulerCtx context.Context) {
	a.permit.BeginPhysicalLoad()
	timer := physicalPrepareStage.Begin()
	// NodeScheduler shutdown interrupts preparation I/O, but after handoff the
	// physical task is owned by the resource and physical scheduler instead.
	stopSchedulerCancel := context.AfterFunc(schedulerCtx, a.permit.Cancel)
	defer stopSchedulerCancel()
	r, m := a.resource, a.resource.manager
	var err error
	var plan scheduler.Prepared
	transferred := false
	defer func() {
		if value := recover(); value != nil {
			err = merr.WrapErrServiceInternalMsg("physical preparation panicked: %v", value)
		}
		timer.End(err)
		if !transferred {
			defer func() { a.permit.Release(err) }()
			defer func() {
				if value := recover(); value != nil {
					err = merr.WrapErrServiceInternalMsg("physical preparation cleanup panicked: %v", value)
				}
				a.complete(err)
			}()
			if plan != nil {
				plan.Close()
			}
		}
	}()
	ctx := a.permit.Context()
	if err = ctx.Err(); err != nil {
		return
	}
	req := LoadRequest{Collection: a.collection}
	req.LoadInfo, a.manifest, err = r.resolveLoadInfo(ctx, a.collection, *a.target.snapshot)
	if err != nil {
		return
	}
	if a.manifest != nil {
		ctx = packed.WithLoadManifest(ctx, a.manifest)
	}
	var releaseReuse func()
	var replay *typeutil.SharedReference[replayRange]
	m.mu.Lock()
	_, viewCursor := a.updateDemandLocked()
	if err = ctx.Err(); err == nil {
		a.target.base, req.Reuse = r.findCompatibleBaseLocked(req.LoadInfo, a.collection, viewCursor)
		if a.target.base != nil {
			a.target.base.operationRefs++
			req.Base = a.target.base.segment
			replay, a.replay = a.replay, nil
		}
		if req.Reuse != nil {
			releaseReuse = req.Reuse.RetainReadState()
		}
	}
	m.mu.Unlock()
	if err != nil {
		return
	}
	if replay != nil {
		// An existing base already has its own registration.
		replay.Close()
	}
	func() {
		if releaseReuse != nil {
			defer releaseReuse()
		}
		plan, err = m.loader.PrepareLoad(ctx, req, &a.result)
	}()
	if err != nil {
		return
	}
	stopSchedulerCancel()
	if schedulerCtx.Err() != nil {
		a.permit.Cancel()
	}
	m.mu.Lock()
	priority, _ := a.updateDemandLocked()
	if err = ctx.Err(); err == nil {
		a.handle, err = a.permit.Submit(priority, plan, a.complete)
		transferred = err == nil
	}
	m.mu.Unlock()
}

// complete runs after Prepared.Close and before admission release. It must
// destroy obsolete results and release every borrowed reference before Done;
// no native destruction or external callback runs under manager.mu.
func (a *segmentPreparation) complete(err error) {
	a.finishOnce.Do(func() { a.completeOnce(err) })
}

func (a *segmentPreparation) completeOnce(err error) {
	r, m := a.resource, a.resource.manager
	defer r.operations.Done()
	defer func() {
		m.mu.Lock()
		if a.target.base != nil {
			a.target.base.operationRefs--
		}
		owner := a.binding
		if owner != nil {
			owner.view.operationRefs--
		}
		if r.preparing == a {
			r.preparing = nil
			r.wakeLocked()
		}
		m.mu.Unlock()
		if owner != nil {
			m.cleanupView(owner.view)
		} else {
			a.collection.Release()
		}
	}()
	var replay *typeutil.SharedReference[replayRange]
	defer func() {
		if replay != nil {
			replay.Close()
		}
	}()
	defer func() {
		if a.manifest != nil {
			a.manifest.Close()
		}
	}()
	var catchup *segmentBase
	var invalidIndexes *invalidManifestIndexesError
	unsupported := errors.Is(err, merr.ErrSegcoreUnsupported)
	// Do not include CodeObjectNotExist (part of IsPermanentSegcoreErr) here:
	// a newer manifest revision may have GC'd artifacts from the stale
	// snapshot, and retry must refresh metadata before failing.
	terminal := err != nil && (unsupported || merr.GetErrorType(err) == merr.InputError || errors.As(err, &invalidIndexes) || merr.IsSegcoreDataFormatBroken(err) || errors.Is(err, merr.ErrDataIntegrity))
	type capacityReplan struct {
		view     *viewResources
		failures []*viewpb.SegmentPerparingFailure
	}
	var replans []capacityReplan
	now := time.Now()
	competing := reservationHasCompeting(err)
	m.mu.Lock()
	replay, a.replay = a.replay, nil
	keep := r.preparing == a && !r.closing && a.permit.Context().Err() == nil
	var consumers []*segmentBinding
	if keep && err == nil {
		keep = a.acceptReadLocked()
	} else if keep {
		// A compatible read may satisfy a binding waiting for a refresh, but
		// another failure of the old snapshot must not postpone its refresh.
		consumers = slices.DeleteFunc(a.consumersLocked(), func(b *segmentBinding) bool {
			return b.manifest != 0 && (r.snapshot != a.target.snapshot || r.needsSnapshotLocked(b, a.target.manifest))
		})
		keep = len(consumers) != 0
	}
	if keep && err == nil {
		if a.result.Base != nil {
			// TODO: Drop this wrapper once the loader contract guarantees the certified transform cursor.
			segment := &transformStartSegment{TransformSegment: a.result.Base, startAfter: a.target.snapshot.LoadInfo.GetTransformStartAfterTimetick()}
			ctx, cancel := context.WithCancel(r.ctx) // #nosec G118 -- The base owns cancellation until retirement or resource shutdown.
			catchup = &segmentBase{segment: segment, snapshot: *a.target.snapshot, ctx: ctx, cancel: cancel, catchupRunning: true}
			r.bases = append(r.bases, catchup)
			r.operations.Add(1)
			a.result.Base = nil
		}
		if a.result.Read != nil {
			prepared := a.target
			prepared.read = a.result.Read
			if catchup != nil {
				prepared.base = catchup
			}
			r.reads = append(r.reads, &prepared)
			a.result.Read = nil
			if a.target.base != nil && a.target.base.caughtUp {
				r.publishReadyLocked()
			}
		}
	} else if keep {
		// A newer revision can remove files referenced by a failed load.
		// TODO: Distinguish local admission refusals from artifact failures
		// to avoid a metadata fetch per segment under sustained node pressure.
		for _, b := range consumers {
			b.snapshot = nil
			if terminal {
				continue
			}
			// Physical loading performs admission through segmentLoadPacer and may
			// also perform inner checks without a competing-reservation snapshot
			// (for example eager Bloom-filter memory). Only a completed attempt
			// can clear the rejection window; inner checks without a snapshot use
			// the bounded contention window rather than assuming the node is quiet.
			if b.reservationNeedsReplanLocked(now, competing, err) && b.view.ctx.Err() == nil && b.view.markFailedLocked() {
				replans = append(replans, capacityReplan{
					view:     b.view,
					failures: b.view.capacityFailuresLocked(),
				})
				continue
			}
			// A no-raw-data segment cannot serve without persisted ANN indexes;
			// refresh cached metadata on retry so transient/stale metadata snapshots
			// converge once the complete segment load info is visible.
			b.refreshSnapshot = b.manifest != 0 &&
				(!typeutil.IsExternalCollection(b.view.collection.Schema()) ||
					(!b.view.failed && typeutil.IsExternalCollectionNoRawDataMode(b.view.collection.Schema())))
		}
		if !terminal {
			backoffBindingsLocked(consumers)
		}
	}
	m.mu.Unlock()
	if catchup != nil {
		go r.catchup(catchup, replay)
		replay = nil
	}
	if a.result.Read != nil {
		a.result.Read.ReleaseReadState()
	}
	if a.result.Base != nil {
		_ = a.result.Base.Release(context.WithoutCancel(r.ctx))
	}
	if keep && unsupported {
		for _, b := range consumers {
			m.failView(b.view, err, &viewpb.SegmentPerparingFailure{
				SegmentId: r.id, Reason: viewpb.SegmentPerparingFailure_UnsupportedCapability,
			})
		}
	} else if keep && terminal {
		for _, b := range consumers {
			m.failView(b.view, err)
		}
	} else if len(replans) > 0 {
		for _, replan := range replans {
			replan.view.notifyFailure(err, replan.failures...)
		}
	}
	if err != nil && keep && !terminal && len(replans) < len(consumers) {
		mlog.RatedWarn(r.ctx, 0.2, "asynchronous segment preparation will retry", mlog.FieldSegmentID(r.id), mlog.Err(err))
	}
}
