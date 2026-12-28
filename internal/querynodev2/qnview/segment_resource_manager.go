package qnview

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/cockroachdb/errors"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type LoadManifestOpener func(context.Context, string, *indexpb.StorageConfig) (*packed.LoadManifest, error)

// SegmentResourceManager owns view bindings and every physical segment they use.
// All decisions are serialized by mu; I/O and callbacks never run under it.
type SegmentResourceManager struct {
	ctx                   context.Context
	nodeScheduler         nodescheduler.Scheduler
	loader                PhysicalSegmentLoader
	physicalLoadScheduler *scheduler.Scheduler
	openManifest          LoadManifestOpener
	metadata              SegmentLoadInfoProvider
	buffer                TransformLogBuffer
	collections           QueryViewCollectionRuntimeManager
	mu                    sync.Mutex
	views                 map[qviews.QueryViewKey]*viewResources
	resources             map[int64]*segmentResource
	closed                bool
	closeOnce             sync.Once
	// Tracks owners through actual cleanup, including views removed from the map.
	drain sync.WaitGroup

	// viewsByCollection counts the views of each collection for quota metrics.
	viewsByCollection map[int64]int
}

// A queued base can need an earlier replay range than its surviving views.
type replayRange struct{ TransformLogGuard }

func (r replayRange) Close() { r.Release() }

func shareReplayRange(guard TransformLogGuard) *typeutil.SharedReference[replayRange] {
	if guard == nil {
		return nil
	}
	return typeutil.NewSharedReference(replayRange{guard})
}

type viewResources struct {
	req              AcquireSegments
	ctx              context.Context
	cancel           context.CancelFunc
	dependenciesDone chan struct{}
	collection       CollectionRuntimeGuard
	buffer           *typeutil.SharedReference[replayRange]
	bindings         map[int64]*segmentBinding
	failed           bool
	released         bool
	operationRefs    int // queries and physical preparation borrowing the View collection
	cleanupOnce      sync.Once
	cleanupDone      chan struct{} // dependencies and this View's segment operations have finished
}

type segmentBinding struct {
	view        *viewResources
	resource    *segmentResource
	partitionID int64
	manifest    int64
	// Zero-manifest requirements validate fresh metadata before reusing a read.
	snapshot *SegmentLoadInfoSnapshot
	// An ordinary minimum-version binding refreshes metadata after a failed preparation.
	refreshSnapshot       bool
	prepared              *preparedSegmentRead
	reported              bool
	retryAfter            time.Time
	retryBackoff          *backoff.ExponentialBackOff
	capacityRejectedSince time.Time
	capacityFirstRejected time.Time
	lastCapacityReason    viewpb.SegmentPerparingFailure_Reason
}

type preparedSegmentRead struct {
	schema   int32
	load     uint64
	manifest int64
	snapshot *SegmentLoadInfoSnapshot
	base     *segmentBase
	read     segments.ReadState
}

type segmentMetadataFetch struct {
	permit    *scheduler.Permit
	consumers []*segmentBinding // Bindings waiting for this segment when the RPC started.
}

type segmentBase struct {
	ctx            context.Context
	cancel         context.CancelFunc
	anchor         *preparedSegmentRead
	operationRefs  int // Query handles and metrics pins that prevent base pruning.
	segment        TransformSegment
	snapshot       SegmentLoadInfoSnapshot
	registration   TransformRegistration
	caughtUp       bool
	catchupRunning bool
	catchupErr     error
}

// A resource remains in the registry through Closing. Bindings arriving during
// closure wait for its done channel before installing a replacement owner.
type segmentResource struct {
	manager      *SegmentResourceManager
	id           int64
	collectionID int64
	ctx          context.Context
	cancel       context.CancelFunc
	bindings     []*segmentBinding
	snapshot     *SegmentLoadInfoSnapshot
	bases        []*segmentBase
	reads        []*preparedSegmentRead
	// scheduled covers only running or immediately queued work, never backoff.
	taskHandle         nodescheduler.TaskHandle
	prioritySelections int
	scheduled          bool
	fetching           *segmentMetadataFetch
	preparing          *segmentPreparation
	retry              *resourceRetry
	dirty              bool
	closing            bool
	done               chan struct{}
	cursor             int
	// Query handles, metrics sampling and catch-up pin this incarnation until
	// completion. Only bindings determine whether it can admit new consumers.
	operations sync.WaitGroup
}

// NewSegmentResourceManager takes ownership of physicalLoadScheduler. The node
// scheduler and the shared load pool remain owned by the caller.
func NewSegmentResourceManager(ctx context.Context, nodeScheduler nodescheduler.Scheduler, physicalLoadScheduler *scheduler.Scheduler, loader PhysicalSegmentLoader, metadata SegmentLoadInfoProvider, buffer TransformLogBuffer, collections QueryViewCollectionRuntimeManager, openManifest LoadManifestOpener) *SegmentResourceManager {
	if physicalLoadScheduler == nil || loader == nil {
		panic(merr.WrapErrServiceInternalMsg("physical scheduling requires a scheduler and loader"))
	}
	return &SegmentResourceManager{
		ctx: ctx, nodeScheduler: nodeScheduler, physicalLoadScheduler: physicalLoadScheduler,
		loader: loader, metadata: metadata, buffer: buffer, collections: collections, openManifest: openManifest,
		views: make(map[qviews.QueryViewKey]*viewResources), viewsByCollection: make(map[int64]int),
		resources: make(map[int64]*segmentResource),
	}
}

func (m *SegmentResourceManager) Acquire(req AcquireSegments) {
	req = cloneAcquireSegments(req)
	ctx, cancel := context.WithCancel(m.ctx)
	v := &viewResources{req: req, ctx: ctx, cancel: cancel, dependenciesDone: make(chan struct{}), cleanupDone: make(chan struct{}), bindings: make(map[int64]*segmentBinding)}
	m.mu.Lock()
	if m.closed || m.views[req.Key] != nil {
		closed := m.closed
		m.mu.Unlock()
		cancel()
		if closed && req.OnUnrecoverable != nil {
			go req.OnUnrecoverable()
		}
		return
	}
	// Bind only registers in-memory range ownership; it never performs I/O.
	// Admission and ownership accounting must precede Close's drain.
	guard, bindErr := m.buffer.Bind(qviews.NewQueryViewAtQueryNode(req.Meta, req.View).(*qviews.QueryViewAtQueryNode))
	v.buffer = shareReplayRange(guard)
	m.drain.Add(1)
	m.views[req.Key] = v
	m.viewsByCollection[req.Meta.GetCollectionId()]++
	for _, partition := range req.View.GetPartitions() {
		for i, id := range partition.GetSegmentIds() {
			r := m.resources[id]
			if r == nil {
				r = m.newResourceLocked(id, req.Meta.GetCollectionId())
			}
			b := &segmentBinding{view: v, resource: r, partitionID: partition.GetPartitionId()}
			if i < len(partition.GetSegmentManifestVersions()) {
				b.manifest = partition.GetSegmentManifestVersions()[i]
			}
			v.bindings[id] = b
			r.bindings = append(r.bindings, b)
			r.wakeLocked()
		}
	}
	m.mu.Unlock()
	// Dependency work never occupies the handler's shard lock. The complete
	// bindings above already protect shared resources while dependencies resolve.
	go func() {
		if bindErr != nil {
			m.failView(v, bindErr)
			close(v.dependenciesDone)
			return
		}
		m.prepareView(v)
	}()
}

func (m *SegmentResourceManager) newResourceLocked(id, collection int64) *segmentResource {
	ctx, cancel := context.WithCancel(m.ctx) // #nosec G118 -- Ownership transfers to the resource; Release or reconciliation cancels it.
	r := &segmentResource{manager: m, id: id, collectionID: collection, ctx: ctx, cancel: cancel, done: make(chan struct{})}
	m.drain.Add(1)
	m.resources[id] = r
	return r
}

func (m *SegmentResourceManager) prepareView(v *viewResources) {
	defer close(v.dependenciesDone)
	view := qviews.NewQueryViewAtQueryNode(v.req.Meta, v.req.View).(*qviews.QueryViewAtQueryNode)
	retryBackoff := newResourceRetryBackoff(100 * time.Millisecond)
	for v.ctx.Err() == nil {
		collection, retryable, err := m.collections.Acquire(v.ctx, view)
		if err != nil {
			if !retryable {
				m.failView(v, err)
				return
			}
			if !waitResourceRetry(v.ctx, nextResourceRetryDelay(retryBackoff)) {
				return
			}
			continue
		}
		retryable, err = v.buffer.Deref().Prepare(v.ctx)
		if err != nil {
			collection.Release()
			if v.ctx.Err() != nil {
				return
			}
			if !retryable {
				m.failView(v, err)
				return
			}
			if !waitResourceRetry(v.ctx, nextResourceRetryDelay(retryBackoff)) {
				return
			}
			continue
		}
		m.mu.Lock()
		if v.released {
			m.mu.Unlock()
			collection.Release()
			return
		}
		v.collection = collection
		for _, b := range v.bindings {
			b.resource.wakeLocked()
		}
		empty := len(v.bindings) == 0
		m.mu.Unlock()
		if empty && v.req.OnReady != nil {
			v.req.OnReady(map[int64][]int64{})
		}
		return
	}
}

func waitResourceRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (m *SegmentResourceManager) failView(v *viewResources, err error, failures ...*viewpb.SegmentPerparingFailure) {
	m.mu.Lock()
	notify := v.markFailedLocked()
	m.mu.Unlock()
	if notify {
		v.notifyFailure(err, failures...)
	}
}

func (v *viewResources) markFailedLocked() bool {
	if v.failed || v.released {
		return false
	}
	v.failed = true
	for _, binding := range v.bindings {
		binding.resource.wakeLocked()
	}
	return true
}

func (v *viewResources) notifyFailure(err error, failures ...*viewpb.SegmentPerparingFailure) {
	mlog.Warn(v.ctx, "query view resource preparation failed", mlog.FieldCollectionID(v.req.Meta.GetCollectionId()), mlog.Err(err))
	if v.req.OnUnrecoverable != nil {
		v.req.OnUnrecoverable(failures...)
	}
}

func (r *segmentResource) wakeLocked() {
	if r.fetching != nil && !r.hasFetchDemandLocked() {
		r.fetching.permit.Cancel()
	}
	if r.preparing != nil {
		r.preparing.updateDemandLocked()
	}
	r.dirty = true
	if r.closing {
		return
	}
	if r.scheduled {
		if handle, ok := r.taskHandle.(nodescheduler.PriorityTaskHandle); ok {
			handle.SetPriority(r.pendingPriorityLocked())
		}
		return
	}
	r.submitLocked()
}

func (r *segmentResource) hasFetchDemandLocked() bool {
	for _, b := range r.fetching.consumers {
		if b.isPendingLocked() {
			return true
		}
	}
	// A versioned binding can also use an RPC that began before it arrived.
	version := r.sharedManifestVersionLocked()
	return slices.ContainsFunc(r.bindings, func(b *segmentBinding) bool {
		return b.manifest != 0 && r.canUseFetchLocked(b, version)
	})
}

func (b *segmentBinding) isPendingLocked() bool {
	return b.prepared == nil && !b.view.released && !b.view.failed
}

func (r *segmentResource) canUseFetchLocked(b *segmentBinding, version int64) bool {
	if !b.isPendingLocked() || b.view.buffer == nil ||
		time.Now().Before(b.retryAfter) || !r.needsSnapshotLocked(b, version) {
		return false
	}
	if b.view.collection == nil {
		// Acquire registers the manifest version before prepareView finishes.
		return b.manifest != 0
	}
	return r.matchingReadLocked(b) == nil
}

func (r *segmentResource) sharedManifestVersionLocked() int64 {
	if r.snapshot == nil {
		return 0
	}
	return snapshotManifestVersion(*r.snapshot)
}

// A new attempt only owns its view's replay range. An earlier attempt may
// have released a wider range even if the manifest version did not change.
func (b *segmentBinding) canPlanFrom(snapshot *SegmentLoadInfoSnapshot, version int64) bool {
	return snapshot != nil && snapshot.LoadInfo.GetTransformStartAfterTimetick() >= b.view.req.Meta.GetTransformStartAfterTimetick() &&
		b.acceptsManifest(version)
}

// A newer external manifest can describe different rows. Until the schema
// arrives, only an exact revision is safe for a versioned binding.
func (b *segmentBinding) requiresExactManifest() bool {
	return b.manifest != 0 && (b.view.collection == nil || typeutil.IsExternalCollection(b.view.collection.Schema()))
}

func (b *segmentBinding) acceptsManifest(version int64) bool {
	return version == b.manifest || (version > b.manifest && !b.requiresExactManifest())
}

func (b *segmentBinding) failUnavailableManifestLocked() error {
	err := merr.WrapErrServiceNotReadyMsg("required external segment %d manifest %d is unavailable in current metadata", b.resource.id, b.manifest)
	if b.view.markFailedLocked() {
		go b.view.notifyFailure(err)
	}
	return err
}

func (r *segmentResource) needsSnapshotLocked(b *segmentBinding, version int64) bool {
	if b.manifest == 0 {
		return !b.canPlanFrom(b.snapshot, 0)
	}
	return b.refreshSnapshot || !b.canPlanFrom(r.snapshot, version)
}

func (r *segmentResource) submitLocked() {
	r.scheduled = true
	r.taskHandle = r.manager.nodeScheduler.Submit(schedulerTaskFunc(func(ctx context.Context) error { return r.reconcile(ctx) }), nodescheduler.WithPriority(r.pendingPriorityLocked()))
}

type resourceRetry struct {
	timer      *time.Timer
	permitWait *scheduler.PreparationWait
}

func (r *segmentResource) stopRetryLocked(acquired bool) {
	if r.retry == nil {
		return
	}
	if r.retry.permitWait != nil {
		// This manager owns the scheduler. At shutdown all its waiters are obsolete.
		r.retry.permitWait.Stop(!acquired && !r.manager.closed && r.manager.ctx.Err() == nil)
	}
	if r.retry.timer != nil {
		r.retry.timer.Stop()
	}
	r.retry = nil
}

func (r *segmentResource) retryAtLocked(at time.Time, waiting *segmentBinding) {
	if (at.IsZero() && waiting == nil) || r.closing || r.manager.closed || r.ctx.Err() != nil {
		r.stopRetryLocked(false)
		return
	}
	retry := &resourceRetry{}
	if prev := r.retry; prev != nil {
		// Keep the queue position but invalidate callbacks for the old deadline.
		retry.permitWait = prev.permitWait
		if prev.timer != nil {
			prev.timer.Stop()
		}
	}
	r.retry = retry
	wake := func() {
		r.manager.mu.Lock()
		defer r.manager.mu.Unlock()
		// A timer and a permit release can race with each other or a newer wait.
		if r.retry != retry || r.closing {
			return
		}
		if r.manager.closed || r.ctx.Err() != nil {
			r.stopRetryLocked(false)
			return
		}
		r.wakeLocked()
	}
	if !at.IsZero() {
		retry.timer = time.AfterFunc(time.Until(at), wake)
	}
	if waiting != nil {
		priority := waiting.view.req.Meta.GetControl().GetPreparationPriority()
		if !retry.permitWait.Refresh(priority, wake) {
			retry.permitWait = r.manager.physicalLoadScheduler.OnPreparationAvailable(priority, wake)
		}
	}
}

func (r *segmentResource) reconcile(schedulerCtx context.Context) error {
	m := r.manager
	m.mu.Lock()
	if r.closing {
		// Close has already started; a closing resource takes no new work.
		r.taskHandle = nil
		r.scheduled = false
		m.mu.Unlock()
		return nil
	}
	// close() waits for a running reconcile, like catch-ups.
	r.operations.Add(1)
	defer r.operations.Done()
	// A permit covers at most one metadata fetch and one plan preparation.
	var permit *scheduler.Permit
	// Every return holds mu. Events arriving during I/O either get consumed
	// by the next iteration or transfer to a successor under this same lock.
	defer func() {
		if permit != nil {
			permit.Release(nil)
		}
		r.taskHandle = nil
		r.scheduled = false
		if r.dirty && !r.closing {
			r.submitLocked()
		}
		m.mu.Unlock()
	}()
	yieldPreparation := false
	for {
		r.dirty = false
		if r.closing || len(r.bindings) == 0 {
			r.closeLocked()
			return nil
		}
		cursor, selections := r.cursor, r.prioritySelections
		var b *segmentBinding
		var retryAt time.Time
		if r.preparing != nil {
			r.publishReadyLocked()
			r.preparing.updateDemandLocked()
		} else {
			b, retryAt = r.nextBindingLocked()
		}
		var currentVersion int64
		if b != nil {
			currentVersion = r.sharedManifestVersionLocked()
		}
		needsFetch := b != nil && r.needsSnapshotLocked(b, currentVersion)
		if b != nil && (yieldPreparation || (permit != nil && needsFetch)) {
			// Publish ready reads immediately, but yield further physical work
			// to the queue tail so one resource cannot monopolize a worker.
			r.cursor, r.prioritySelections = cursor, selections
			r.dirty = true
			b = nil
		}
		var waiting *segmentBinding
		if b != nil && permit == nil {
			var ok bool
			permit, ok = m.physicalLoadScheduler.TryPrepare(r.ctx)
			if !ok {
				// Capacity contention does not consume a turn or failure backoff.
				r.cursor, r.prioritySelections = cursor, selections
				waiting, b = b, nil
			}
		}
		// A notification can become obsolete before this reconcile runs.
		if waiting == nil {
			r.stopRetryLocked(permit != nil)
		}
		if b != nil && needsFetch {
			fetch := &segmentMetadataFetch{permit: permit}
			for _, pending := range r.bindings {
				if pending == b || (pending.view.collection != nil && r.canUseFetchLocked(pending, currentVersion)) {
					fetch.consumers = append(fetch.consumers, pending)
				}
			}
			r.fetching = fetch
			m.mu.Unlock()
			ctx, cancel := mergeTaskContext(schedulerCtx, permit.Context())
			fetchTimer := loadInfoFetch.Begin()
			snapshot, err := m.metadata.GetQueryViewSegmentLoadInfo(ctx, r.collectionID, r.id)
			fetchTimer.End(err)
			cancel()
			if err == nil {
				err = r.validateSnapshot(snapshot)
			}
			var invalidSegment, terminal bool
			if err != nil {
				var mismatch *segmentIdentityError
				invalidSegment = errors.Is(err, merr.ErrSegmentNotFound) || errors.As(err, &mismatch)
				terminal = invalidSegment || merr.GetErrorType(err) == merr.InputError ||
					errors.Is(err, merr.ErrServiceInternal) || errors.Is(err, merr.ErrDataIntegrity)
			}
			m.mu.Lock()
			r.fetching = nil
			if r.closing {
				continue
			}
			if canceled := permit.Context().Err(); canceled != nil {
				// Demand vanished during the RPC. Discard even a successful response.
				permit.Release(canceled)
				permit = nil
				yieldPreparation = true
				continue
			}
			var version int64
			if err == nil {
				version = snapshotManifestVersion(snapshot)
				// A new manifest has its own cursor. Within a revision, never
				// replace the shared snapshot with an earlier replay point.
				if r.snapshot != nil && (version < currentVersion ||
					(version == currentVersion && snapshot.LoadInfo.GetTransformStartAfterTimetick() < r.snapshot.LoadInfo.GetTransformStartAfterTimetick())) {
					err = merr.WrapErrServiceNotReadyMsg("segment %d loading metadata is behind the cached snapshot", r.id)
				}
			}
			if err == nil {
				if version < b.manifest {
					err = merr.WrapErrServiceNotReadyMsg("segment %d manifest is behind required version %d", r.id, b.manifest)
				} else if b.isPendingLocked() && !b.acceptsManifest(version) && r.matchingReadLocked(b) == nil {
					// A matching read may have caught up during the RPC. Decide
					// under the same lock as publication before failing the view.
					err = b.failUnavailableManifestLocked()
				} else if snapshot.LoadInfo.GetTransformStartAfterTimetick() < b.view.req.Meta.GetTransformStartAfterTimetick() {
					err = merr.WrapErrServiceNotReadyMsg("segment %d replay cursor %d is behind view start %d",
						r.id, snapshot.LoadInfo.GetTransformStartAfterTimetick(), b.view.req.Meta.GetTransformStartAfterTimetick())
				}
				// Only original consumers can take an unversioned response.
				share := false
				for _, pending := range fetch.consumers {
					if pending.manifest == 0 && pending.isPendingLocked() && pending.canPlanFrom(&snapshot, version) {
						pending.snapshot = &snapshot
						share = true
					}
				}
				// A lagging response may still cover another view, including one
				// that arrived during the RPC. Keep the cache if it covers none.
				for _, pending := range r.bindings {
					if pending.manifest != 0 && pending.isPendingLocked() && pending.canPlanFrom(&snapshot, version) {
						pending.refreshSnapshot = false
						share = true
					}
				}
				if share {
					snapshot.LoadInfo = proto.Clone(snapshot.LoadInfo).(*querypb.SegmentLoadInfo)
					snapshot.ManifestIndexes = typeutil.Clone(snapshot.ManifestIndexes)
					snapshot.LiveIndexIDs = maps.Clone(snapshot.LiveIndexIDs)
					r.snapshot = &snapshot
				}
				// The selected binding may already be satisfied while others need a newer revision.
				fetch.consumers = slices.DeleteFunc(fetch.consumers, func(pending *segmentBinding) bool {
					return !pending.isPendingLocked() || pending.canPlanFrom(&snapshot, version)
				})
			}
			var failed []*viewResources
			if terminal {
				// Catch-up may have satisfied an original consumer during the RPC.
				for _, pending := range fetch.consumers {
					if !invalidSegment && pending != b {
						continue
					}
					if r.canUseFetchLocked(pending, currentVersion) && pending.view.markFailedLocked() {
						failed = append(failed, pending.view)
					}
				}
			} else if len(fetch.consumers) != 0 {
				backoffBindingsLocked(fetch.consumers)
			}
			if err != nil {
				m.mu.Unlock()
				// Slow failures across bindings must not monopolize a preparation slot.
				permit.Release(err)
				permit = nil
				yieldPreparation = true
				for _, view := range failed {
					view.notifyFailure(err)
				}
				mlog.RatedWarn(r.ctx, rate.Limit(0.2), "query view segment metadata acquisition failed", mlog.FieldSegmentID(r.id), mlog.Err(err))
				m.mu.Lock()
			} else {
				// A shared fetch is not a separate turn in the preparation rotation.
				r.cursor, r.prioritySelections = cursor, selections
			}
			// Re-evaluate all bindings, including ones released or added during Get.
			continue
		}
		obsolete := r.pruneReadsLocked()
		anchors := append([]*preparedSegmentRead(nil), r.reads...)
		retired := r.pruneBasesLocked()
		var attempt *segmentPreparation
		if b == nil {
			r.retryAtLocked(retryAt, waiting)
		} else {
			snapshot := r.snapshot
			if b.manifest == 0 {
				snapshot = b.snapshot
			}
			attempt = r.beginPreparationLocked(b, snapshot, permit)
			permit = nil
		}
		m.mu.Unlock()
		r.retainBaseReads(anchors)
		for _, read := range obsolete {
			read.ReleaseReadState()
		}
		r.releaseBases(retired)
		if attempt != nil {
			attempt.prepare(schedulerCtx)
		}
		m.mu.Lock()
		return nil
	}
}

// Publish compatible reads once both preparation and catch-up are complete.
func (r *segmentResource) publishReadyLocked() {
	if r.closing {
		return
	}
	for _, b := range r.bindings {
		r.reconcileBindingLocked(b)
	}
}

// Decide whether to load from the same read scan that publishes readiness.
// AppliedTimeTick can advance even while the manager lock is held.
func (r *segmentResource) reconcileBindingLocked(b *segmentBinding) (needsLoad bool) {
	if b.view.collection == nil || b.view.buffer == nil || b.view.failed {
		return false
	}
	if b.prepared != nil && b.prepared.base.catchupErr != nil {
		go r.manager.failView(b.view, b.prepared.base.catchupErr)
		return false
	}
	if b.prepared == nil {
		var catchupErr error
		matched := false
		for _, read := range r.reads {
			if !readMatchesBinding(read, b) {
				continue
			}
			matched = true
			if read.base.catchupErr != nil {
				catchupErr = read.base.catchupErr
				continue
			}
			if read.base.caughtUp {
				b.prepared = read
				b.snapshot = nil // Only a pending unversioned binding needs an exact match.
				b.resetRetryLocked()
				break
			}
		}
		if b.prepared == nil {
			if catchupErr != nil {
				go r.manager.failView(b.view, catchupErr)
			}
			return !matched
		}
	}
	if !b.reported {
		b.reported = true
		if cb := b.view.req.OnReady; cb != nil {
			go cb(map[int64][]int64{b.partitionID: {r.id}})
		}
	}
	return false
}

func (r *segmentResource) matchingReadLocked(b *segmentBinding) *preparedSegmentRead {
	for _, read := range r.reads {
		if readMatchesBinding(read, b) {
			return read
		}
	}
	return nil
}

// Publish all compatible reads even when the rotating cursor gets the first eligible binding.
func (r *segmentResource) nextBindingLocked() (*segmentBinding, time.Time) {
	var retryAt time.Time
	selected := -1
	rotate := r.prioritySelections >= 8
	for n := 0; n < len(r.bindings); n++ {
		i := (r.cursor + n) % len(r.bindings)
		b := r.bindings[i]
		if !r.reconcileBindingLocked(b) {
			continue
		}
		if rotate && selected >= 0 {
			continue
		}
		if time.Now().Before(b.retryAfter) {
			if retryAt.IsZero() || b.retryAfter.Before(retryAt) {
				retryAt = b.retryAfter
			}
			continue
		}
		// External manifests may change the row domain. Never replace a required
		// historical external base with the current one or retry that mismatch forever.
		// TODO: Decode the shared revision once when selecting among external bindings.
		if r.snapshot != nil && b.requiresExactManifest() && snapshotManifestVersion(*r.snapshot) > b.manifest {
			b.failUnavailableManifestLocked()
			continue
		}
		if selected < 0 || b.view.req.Meta.GetControl().GetPreparationPriority() > r.bindings[selected].view.req.Meta.GetControl().GetPreparationPriority() {
			selected = i
		}
	}
	if selected < 0 {
		return nil, retryAt
	}
	if rotate {
		r.prioritySelections = 0
	} else {
		r.prioritySelections++
	}
	r.cursor = (selected + 1) % len(r.bindings)
	return r.bindings[selected], retryAt
}

func readMatchesBinding(read *preparedSegmentRead, b *segmentBinding) bool {
	// TODO: Reject schema and load version mismatches before comparing full snapshots under the manager lock.
	if b.manifest == 0 {
		if read.snapshot == nil || b.snapshot == nil ||
			!proto.Equal(read.snapshot.LoadInfo, b.snapshot.LoadInfo) ||
			!proto.Equal(read.snapshot.ManifestIndexes, b.snapshot.ManifestIndexes) ||
			!maps.Equal(read.snapshot.LiveIndexIDs, b.snapshot.LiveIndexIDs) {
			return false
		}
	}
	if read.schema != b.view.req.Meta.GetSchemaVersion() || read.load != b.view.req.Meta.GetLoadInfoVersion() {
		return false
	}
	// Before base selection the target has only the snapshot's certified cursor.
	required := b.view.req.Meta.GetTransformStartAfterTimetick()
	if read.base != nil {
		if !read.base.coversViewCursorLocked(required) {
			return false
		}
	} else if required != 0 && (read.snapshot == nil || read.snapshot.LoadInfo.GetTransformStartAfterTimetick() < required) {
		return false
	}
	if b.view.collection == nil {
		// Until the schema is available, require an exact revision even for internal collections.
		return b.view.buffer != nil && b.manifest != 0 && read.manifest == b.manifest
	}
	return b.acceptsManifest(read.manifest)
}

// A View can advance its retention frontier without changing the Manifest.
func (base *segmentBase) coversViewCursorLocked(required uint64) bool {
	if required == 0 {
		return true
	}
	start := base.segment.TransformStartAfterTimeTick()
	return start >= required || (base.caughtUp && base.registration != nil && base.registration.AppliedTimeTick() >= required)
}

type segmentIdentityError struct{ error }

func (e *segmentIdentityError) Unwrap() error { return e.error }

// ValidateIdentity distinguishes a bad segment result from an error affecting the RPC batch.
func (s SegmentLoadInfoSnapshot) ValidateIdentity(collectionID, segmentID int64) error {
	if s.LoadInfo == nil || s.CollectionID != collectionID || s.SegmentID != segmentID ||
		s.LoadInfo.GetCollectionID() != collectionID || s.LoadInfo.GetSegmentID() != segmentID {
		return &segmentIdentityError{merr.WrapErrServiceInternalMsg("mismatched metadata snapshot for segment %d", segmentID)}
	}
	return nil
}

func (r *segmentResource) validateSnapshot(snapshot SegmentLoadInfoSnapshot) error {
	if err := snapshot.ValidateIdentity(r.collectionID, r.id); err != nil {
		return err
	}
	info := snapshot.LoadInfo
	_, version, err := packed.UnmarshalManifestPath(info.GetManifestPath())
	legacyV2 := info.GetStorageVersion() == storage.StorageV2 && info.GetManifestPath() == ""
	if !legacyV2 && (err != nil || version <= 0 || info.GetStorageVersion() != storage.StorageV3) {
		return merr.WrapErrServiceInternalMsg("segment %d requires a committed StorageV3 manifest", r.id)
	}
	if snapshot.ManifestIndexes != nil && (legacyV2 || info.GetLevel() == datapb.SegmentLevel_L0) {
		return merr.WrapErrDataIntegrityMsg("segment %d does not support local manifest index resolution", r.id)
	}
	if info.GetTransformStartAfterTimetick() == 0 {
		return merr.WrapErrServiceNotReadyMsg("segment %d has no certified transform replay cursor", r.id)
	}
	return nil
}

// canReuseLocked checks the physical row domain and the transform prefix
// that will remain covered when the old View releases its retention pin.
func (base *segmentBase) canReuseLocked(info *querypb.SegmentLoadInfo, external bool, viewCursor uint64) bool {
	start, next := base.segment.TransformStartAfterTimeTick(), info.GetTransformStartAfterTimetick()
	if base.catchupErr != nil || start > next {
		return false
	}
	sameManifest := info.GetManifestPath() != "" && packed.SameManifestPath(base.snapshot.LoadInfo.GetManifestPath(), info.GetManifestPath())
	if !sameManifest && (external || base.snapshot.LoadInfo.GetNumOfRows() != info.GetNumOfRows()) {
		return false
	}
	// The incoming View retains the suffix after its frontier, even when
	// the fetched snapshot has a later cursor.
	required := viewCursor
	if required == 0 {
		required = next
	}
	return base.coversViewCursorLocked(required)
}

// Invalid index metadata affects all consumers of this snapshot. Opening the manifest can still be retried.
type invalidManifestIndexesError struct{ error }

func (e *invalidManifestIndexesError) Unwrap() error { return e.error }

// resolveLoadInfo returns a filtered copy and an owned manifest, if opened here.
// Failure closes that manifest. On success the caller closes it after all users
// finish and installs it in the context passed to physical loading. A manifest
// already present in ctx remains borrowed.
func (r *segmentResource) resolveLoadInfo(ctx context.Context, collection CollectionRuntime, snapshot SegmentLoadInfoSnapshot) (*querypb.SegmentLoadInfo, *packed.LoadManifest, error) {
	m := r.manager
	var ownedManifest *packed.LoadManifest
	transferred := false
	defer func() {
		if !transferred && ownedManifest != nil {
			ownedManifest.Close()
		}
	}()
	info := proto.Clone(snapshot.LoadInfo).(*querypb.SegmentLoadInfo)
	external := typeutil.IsExternalCollection(collection.Schema())
	var storageConfig *indexpb.StorageConfig
	if m.openManifest != nil && info.GetStorageVersion() == storage.StorageV3 &&
		info.GetLevel() != datapb.SegmentLevel_L0 && !external {
		storageConfig = packed.CreateStorageConfig()
		manifest, err := m.openManifest(ctx, info.GetManifestPath(), storageConfig)
		if err != nil {
			return nil, nil, err
		}
		ownedManifest = manifest
		ctx = packed.WithLoadManifest(ctx, manifest)
	}
	selected := make(map[int64]*indexpb.IndexInfo, len(collection.IndexInfos()))
	for _, index := range collection.IndexInfos() {
		if snapshot.ManifestIndexes != nil && !snapshot.LiveIndexIDs.Contain(index.GetIndexID()) {
			continue
		}
		selected[index.GetIndexID()] = index
	}
	// The system lookup is part of the physical segment, never a user
	// selection in LoadCollection. Local resolution still requires a live ID
	// from this exact metadata response.
	if pk := indexparams.PKLookupFieldID(collection.Schema()); pk != 0 &&
		(snapshot.ManifestIndexes == nil || snapshot.LiveIndexIDs.Contain(-pk)) {
		selected[-pk] = indexparams.PKLookupIndex(info.GetCollectionID(), pk)
	}
	if snapshot.ManifestIndexes != nil {
		manifest := packed.LoadManifestFromContext(ctx, info.GetManifestPath())
		if manifest == nil {
			err := merr.WrapErrServiceInternalMsg("segment %d has no opened manifest for local index resolution", r.id)
			return nil, nil, &invalidManifestIndexesError{err}
		}
		indexes, err := resolveQueryViewManifestIndexes(info, snapshot.ManifestIndexes, selected, manifest, storageConfig.GetRootPath())
		if err != nil {
			if errors.Is(err, merr.ErrDataIntegrity) || errors.Is(err, merr.ErrServiceInternal) {
				return nil, nil, &invalidManifestIndexesError{err}
			}
			return nil, nil, err
		}
		info.IndexInfos = indexes
	} else {
		info.IndexInfos = slices.DeleteFunc(info.IndexInfos, func(index *querypb.FieldIndexInfo) bool {
			return selected[index.GetIndexID()] == nil
		})
	}
	if schema := collection.Schema(); typeutil.IsExternalCollectionNoRawDataMode(schema) {
		if info.GetNumOfRows() <= 0 {
			return nil, nil, merr.WrapErrDataIntegrityMsg("no-raw-data segment %d has non-positive row count %d", r.id, info.GetNumOfRows())
		}
		presentWithArtifact := make(map[int64]bool, len(info.IndexInfos))
		for _, segIdx := range info.IndexInfos {
			if len(segIdx.GetIndexFilePaths()) > 0 {
				presentWithArtifact[segIdx.GetIndexID()] = true
			}
		}
		indexByField := make(map[int64][]*indexpb.IndexInfo, len(collection.IndexInfos()))
		for _, colIdx := range collection.IndexInfos() {
			if colIdx != nil {
				indexByField[colIdx.GetFieldID()] = append(indexByField[colIdx.GetFieldID()], colIdx)
			}
		}
		required := indexparamcheck.ResolveNoRawDataRequiredArtifacts(schema)
		for _, field := range required.ANNFields {
			colIndexes := indexByField[field.GetFieldID()]
			if len(colIndexes) == 0 {
				return nil, nil, merr.WrapErrDataIntegrityMsg("no-raw-data segment %d missing ANN index definition for vector field %d (%s)", r.id, field.GetFieldID(), field.GetName())
			}
			for _, colIdx := range colIndexes {
				if err := indexparamcheck.ValidateNoRawDataPersistedIndexDefinition(schema, field, colIdx.GetIndexParams(), colIdx.GetTypeParams()); err != nil {
					return nil, nil, merr.WrapErrDataIntegrityMsg("unsupported no-raw-data ANN index for field %d index %d: %v", colIdx.GetFieldID(), colIdx.GetIndexID(), err)
				}
				if !presentWithArtifact[colIdx.GetIndexID()] {
					return nil, nil, merr.WrapErrServiceNotReadyMsg("segment %d missing finished no-raw-data ANN index %d for field %d", r.id, colIdx.GetIndexID(), colIdx.GetFieldID())
				}
			}
		}
		if required.HasTTLField {
			ttlField := required.TTLField
			if ttlField.GetDataType() != schemapb.DataType_Timestamptz {
				return nil, nil, merr.WrapErrDataIntegrityMsg("no-raw-data segment %d ttl_field %q does not reference a TIMESTAMPTZ field", r.id, required.TTLFieldName)
			}
			var eligible []*indexpb.IndexInfo
			for _, colIdx := range indexByField[ttlField.GetFieldID()] {
				if indexparamcheck.IsEligibleNoRawDataTTLIndex(colIdx.GetIndexParams(), colIdx.GetTypeParams()) {
					eligible = append(eligible, colIdx)
				}
			}
			if len(eligible) == 0 {
				return nil, nil, merr.WrapErrDataIntegrityMsg("no-raw-data segment %d missing visible STL_SORT index definition for ttl_field %d (%s)", r.id, ttlField.GetFieldID(), ttlField.GetName())
			}
			hasArtifact := false
			for _, colIdx := range eligible {
				if presentWithArtifact[colIdx.GetIndexID()] {
					hasArtifact = true
					break
				}
			}
			if !hasArtifact {
				return nil, nil, merr.WrapErrServiceNotReadyMsg("segment %d missing finished STL_SORT index artifact for ttl_field %d (%s)", r.id, ttlField.GetFieldID(), ttlField.GetName())
			}
		}
		// Legacy/V2 segments carry TextStatsLogs directly in SegmentLoadInfo;
		// StorageV3 segments resolve _stats/text_index.<fieldID> from the
		// manifest in segcore.convertToSegcoreSegmentLoadInfo and validate in
		// ValidateRequiredServingArtifactMetadata.
		if info.GetManifestPath() == "" {
			for _, field := range required.TextMatchFields {
				stats := info.GetTextStatsLogs()[field.GetFieldID()]
				if stats == nil || len(stats.GetFiles()) == 0 {
					return nil, nil, merr.WrapErrServiceNotReadyMsg("segment %d missing finished text index stats for enable_match field %d (%s)", r.id, field.GetFieldID(), field.GetName())
				}
			}
		}
	}
	transferred = true
	return info, ownedManifest, nil
}

// findCompatibleBaseLocked selects without retaining. The caller holds
// manager.mu and must establish any needed operation/read references before
// unlocking if another reconcile can run while the result is in use.
func (r *segmentResource) findCompatibleBaseLocked(info *querypb.SegmentLoadInfo, collection CollectionRuntime, viewCursor uint64) (*segmentBase, segments.ReadState) {
	var base *segmentBase
	var reuse segments.ReadState
	external := typeutil.IsExternalCollection(collection.Schema())
	for _, candidate := range r.bases {
		if candidate.canReuseLocked(info, external, viewCursor) {
			base = candidate
			break
		}
	}
	if base != nil {
		for _, read := range r.reads {
			if read.base == base {
				reuse = read.read
			}
		}
	}
	return base, reuse
}

func (r *segmentResource) catchup(base *segmentBase, replay *typeutil.SharedReference[replayRange]) {
	defer r.operations.Done()
	reg, err := r.manager.buffer.RegisterSegment(base.ctx, base.segment)
	replay.Close() // A successful registration now pins its own replay cursor.
	if err == nil {
		err = reg.WaitCatchup(base.ctx)
	}
	m := r.manager
	if err == nil {
		// OnFailure can replay a terminal error before returning.
		reg.OnFailure(func(err error) {
			m.mu.Lock()
			if base.ctx.Err() == nil {
				base.catchupErr = err
				if !base.catchupRunning {
					r.wakeLocked()
				}
			}
			m.mu.Unlock()
		})
	}
	m.mu.Lock()
	base.registration = reg
	if err != nil {
		base.catchupErr = err
	}
	base.caughtUp = base.catchupErr == nil && base.ctx.Err() == nil
	base.catchupRunning = false
	if base.caughtUp {
		// Catch-up can publish an already prepared read without waiting for a worker.
		r.publishReadyLocked()
	}
	r.wakeLocked()
	m.mu.Unlock()
}

// closeLocked closes a resource nothing binds or queries any more. It does not
// wait for a scheduler worker: loads waiting for the memory this close frees
// may hold all of them. close() itself waits for a running reconcile.
func (r *segmentResource) closeLocked() {
	if r.closing {
		return
	}
	r.closing = true
	r.stopRetryLocked(false)
	r.cancel()
	go r.close()
}

func (r *segmentResource) close() {
	m := r.manager
	defer m.drain.Done()
	// Closing fences query/metrics admission and new reconciles under mu. A
	// running reconcile holds an operation while it admits catch-up goroutines,
	// so no operation can be added once Wait has seen zero.
	r.operations.Wait()
	for _, base := range r.bases {
		if base.registration != nil {
			base.registration.Unregister()
		}
	}
	for _, read := range r.reads {
		read.read.ReleaseReadState()
	}
	for _, base := range r.bases {
		_ = base.segment.Release(context.WithoutCancel(r.ctx))
	}
	m.mu.Lock()
	delete(m.resources, r.id)
	if len(r.bindings) > 0 {
		next := m.newResourceLocked(r.id, r.collectionID)
		next.bindings = r.bindings
		for _, b := range next.bindings {
			b.resource = next
			b.prepared = nil
		}
		next.wakeLocked()
	}
	close(r.done)
	m.mu.Unlock()
}

// closeIfUnusedLocked fences an incarnation when its final View binding leaves.
// Existing operations delay destruction, not Closing or its completion promise.
// The caller holds manager.mu; closing itself runs asynchronously.
func (r *segmentResource) closeIfUnusedLocked() bool {
	if r.closing {
		return true
	}
	if len(r.bindings) != 0 {
		return false
	}
	r.closeLocked()
	return true
}

// CollectionIDs returns the collections this node holds QueryViews for.
func (m *SegmentResourceManager) CollectionIDs() []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Collect(maps.Keys(m.viewsByCollection))
}

func (m *SegmentResourceManager) Release(req ReleaseSegments) {
	m.mu.Lock()
	v := m.views[req.Key]
	delete(m.views, req.Key)
	var resources []*segmentResource
	if v != nil {
		m.drain.Add(1) // Join the release callback as well as the resource owners.
		if id := v.req.Meta.GetCollectionId(); m.viewsByCollection[id] > 1 {
			m.viewsByCollection[id]--
		} else {
			delete(m.viewsByCollection, id)
		}
		v.released = true
		v.cancel()
		for _, b := range v.bindings {
			r := b.resource
			resources = append(resources, r)
			for i, candidate := range r.bindings {
				if candidate == b {
					r.bindings = slices.Delete(r.bindings, i, i+1)
					break
				}
			}
			if !r.closeIfUnusedLocked() {
				r.wakeLocked()
				if a := r.preparing; a != nil {
					a.handoffReplayLocked(v)
				}
				// A compatible successor can keep this load queued indefinitely.
				// The load already owns its replay range. Detach the collection too.
				if a := r.preparing; a != nil && a.binding == b && a.permit.AwaitingExecution() {
					a.collection.Retain()
					a.binding = nil
					v.operationRefs--
				}
			}
		}
	}
	m.mu.Unlock()
	go func() {
		if v != nil {
			defer m.drain.Done()
			<-v.dependenciesDone
			m.cleanupView(v)
			// Dropped includes queries and preparation that borrowed this View.
			// Their final operation release completes cleanup without blocking a worker.
			<-v.cleanupDone
			m.mu.Lock()
			var closed []<-chan struct{}
			for _, r := range resources {
				// Other View bindings may still own the segment. Do not wait for
				// those bindings or a later takeover. An already-closing
				// incarnation must finish even if successor bindings now wait on it.
				if r.closeIfUnusedLocked() {
					closed = append(closed, r.done)
				}
			}
			m.mu.Unlock()
			for _, done := range closed {
				<-done
			}
		}
		if req.OnDropped != nil {
			req.OnDropped()
		}
	}()
}

// Close stops admission and joins physical release, preparation, and existing
// query handles. The shared node scheduler remains alive throughout draining.
func (m *SegmentResourceManager) Close() {
	m.closeOnce.Do(func() {
		m.mu.Lock()
		m.closed = true
		keys := make([]qviews.QueryViewKey, 0, len(m.views))
		for key := range m.views {
			keys = append(keys, key)
		}
		m.mu.Unlock()
		for _, key := range keys {
			m.Release(ReleaseSegments{Key: key})
		}
		m.physicalLoadScheduler.Close()
		m.drain.Wait()
		m.buffer.Close()
	})
}

func (m *SegmentResourceManager) cleanupView(v *viewResources) {
	// Preparation may still be installing or releasing dependency guards.
	// Release's waiter retries cleanup once this phase has finished.
	select {
	case <-v.dependenciesDone:
	default:
		return
	}
	m.mu.Lock()
	cleanup := v.released && v.operationRefs == 0
	m.mu.Unlock()
	if cleanup {
		v.cleanupOnce.Do(func() {
			defer m.drain.Done()
			defer close(v.cleanupDone)
			if v.buffer != nil {
				v.buffer.Close()
			}
			if v.collection != nil {
				v.collection.Release()
			}
		})
	}
}

// WaitTransformVisible waits for the View buffer frontier.
// AcquireSealedSegmentHandles additionally waits for each acquired physical base.
func (m *SegmentResourceManager) WaitTransformVisible(ctx context.Context, key qviews.QueryViewKey, timetick uint64) error {
	m.mu.Lock()
	v := m.views[key]
	if v == nil {
		m.mu.Unlock()
		return viewerror.NewViewNotFound("query view %s is not found", key.String())
	}
	if v.buffer == nil {
		m.mu.Unlock()
		return viewerror.NewViewInvalidated("query view %s is not ready", key.String())
	}
	guard := v.buffer.Deref()
	m.mu.Unlock()
	return guard.WaitTransformVisible(ctx, timetick)
}

// Retain bound results and work awaiting catch-up. Keep one reusable snapshot
// only for bases with no published binding while dependencies are pending.
// Queries independently pin their selected ReadState, so replacing a binding
// releases only the resource cache's reference.
func (r *segmentResource) pruneReadsLocked() []segments.ReadState {
	keep := make(map[*preparedSegmentRead]bool)
	bound := make(map[*segmentBase]bool)
	// Exact matches require identical manifest descriptors. Keep the current
	// descriptor for late arrivals even if no unversioned binding needs it yet.
	keepManifest := make(map[string]bool)
	if r.snapshot != nil {
		keepManifest[r.snapshot.LoadInfo.GetManifestPath()] = true
	}
	for _, b := range r.bindings {
		if b.prepared != nil {
			keep[b.prepared] = true
			bound[b.prepared.base] = true
			continue
		}
		if b.view.collection == nil && !b.view.failed && b.manifest != 0 {
			// A different read may already be bound to the same base.
			if read := r.matchingReadLocked(b); read != nil {
				keep[read] = true
			}
		}
		if b.manifest == 0 && b.snapshot != nil {
			keepManifest[b.snapshot.LoadInfo.GetManifestPath()] = true
		}
	}
	latest := make(map[*segmentBase]*preparedSegmentRead)
	for _, read := range r.reads {
		latest[read.base] = read
	}
	for base, read := range latest {
		if bound[base] {
			continue
		}
		for _, b := range r.bindings {
			if b.prepared == nil && !b.view.failed && (b.view.collection == nil || !typeutil.IsExternalCollection(b.view.collection.Schema()) || b.manifest == 0 || b.manifest == read.manifest) {
				keep[read] = true
				break
			}
		}
	}
	// A result awaiting catch-up is still the outcome of a live demand.
	for _, read := range r.reads {
		if read.base.caughtUp {
			continue
		}
		for _, b := range r.bindings {
			if read.schema == b.view.req.Meta.GetSchemaVersion() && read.load == b.view.req.Meta.GetLoadInfoVersion() {
				keep[read] = true
			}
		}
	}
	var obsolete []segments.ReadState
	var currentVersion int64 = -1
	retained := r.reads[:0]
	for _, read := range r.reads {
		if !keep[read] {
			obsolete = append(obsolete, read.read)
			continue
		}
		retained = append(retained, read)
		s := read.snapshot
		if s == nil || r.snapshot == nil || s.LoadInfo == read.base.snapshot.LoadInfo || keepManifest[s.LoadInfo.GetManifestPath()] {
			continue
		}
		// Parse the current descriptor once, only when a read might be historical.
		if currentVersion < 0 {
			currentVersion = snapshotManifestVersion(*r.snapshot)
		}
		if read.manifest < currentVersion {
			read.snapshot = nil
		}
	}
	clear(r.reads[len(retained):])
	r.reads = retained
	return obsolete
}

// The transform base shares one live read's columns. It must not retain the
// initial load scope after its last View exits. Only Reconcile changes anchors.
func (r *segmentResource) retainBaseReads(reads []*preparedSegmentRead) {
	anchors := make(map[*segmentBase]*preparedSegmentRead)
	for _, read := range reads {
		anchors[read.base] = read
	}
	for base, read := range anchors {
		if base.anchor == read {
			continue
		}
		if err := r.manager.loader.AdoptReadState(base.segment, read.read); err != nil {
			mlog.Warn(r.ctx, "failed to adopt live segment read state", mlog.FieldSegmentID(r.id), mlog.Err(err))
			continue
		}
		base.anchor = read
	}
}

func cloneAcquireSegments(req AcquireSegments) AcquireSegments {
	out := req
	if req.Meta != nil {
		out.Meta = proto.Clone(req.Meta).(*viewpb.QueryViewMeta)
	}
	if req.View != nil {
		out.View = proto.Clone(req.View).(*viewpb.QueryViewOfQueryNode)
	}
	return out
}

func snapshotManifestVersion(snapshot SegmentLoadInfoSnapshot) int64 {
	_, version, _ := packed.UnmarshalManifestPath(snapshot.LoadInfo.GetManifestPath())
	return version
}

// Only the reconciler retires physical bases, after their cached read references
// have been released. Queries hold a separate reference to the concrete base.
func (r *segmentResource) pruneBasesLocked() []*segmentBase {
	used := make(map[*segmentBase]bool)
	for _, read := range r.reads {
		used[read.base] = true
	}
	var retired []*segmentBase
	kept := r.bases[:0]
	for _, base := range r.bases {
		pending := false
		for _, b := range r.bindings {
			if b.prepared == nil && !b.view.failed {
				pending = true
				break
			}
		}
		if used[base] || base.operationRefs > 0 || base.catchupRunning || pending {
			kept = append(kept, base)
		} else {
			retired = append(retired, base)
		}
	}
	clear(r.bases[len(kept):])
	r.bases = kept
	return retired
}

func (r *segmentResource) releaseBases(bases []*segmentBase) {
	for _, base := range bases {
		base.cancel()
		if base.registration != nil {
			base.registration.Unregister()
		}
		_ = base.segment.Release(context.WithoutCancel(r.ctx))
	}
}

var loadInfoFetch = stage.New("queryNode", "load_info", "fetch")

// Pending priority excludes already satisfied, blocked and delayed bindings.
// A resource's bookkeeping passes still run with default priority when no
// physical preparation is currently eligible.
func (r *segmentResource) pendingPriorityLocked() int32 {
	var priority int32
	found := false
	now := time.Now()
	for _, b := range r.bindings {
		if b.view.collection == nil || b.view.buffer == nil || b.view.failed || b.prepared != nil || now.Before(b.retryAfter) {
			continue
		}
		if r.matchingReadLocked(b) != nil {
			continue
		}
		value := b.view.req.Meta.GetControl().GetPreparationPriority()
		if !found || value > priority {
			priority, found = value, true
		}
	}
	return priority
}
