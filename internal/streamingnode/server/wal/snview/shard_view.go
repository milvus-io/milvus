package snview

import (
	"context"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	qvobserve "github.com/milvus-io/milvus/internal/views/qviews/observe"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// snShardView manages all query view state machines for a single shard on a StreamingNode.
// All public methods are concurrent-safe via the internal mutex.
//
// All StreamingNodeResourceManager operations (Acquire, Release) are
// invoked while holding the shard mutex. The ResourceManager's liveness
// contracts require that all callbacks are asynchronous, so this does not
// cause deadlocks.
type snShardView struct {
	replicas        *replicaDirectory
	maxUpVersion    *qviews.QueryViewVersion
	preparingViews  int
	mu              sync.Mutex
	recoveryChanged chan struct{}
	// queriesStopped fails acquisitions with a shutdown error; set by WAL
	// shutdown before it waits for in-flight queries.
	queriesStopped    bool
	closed            bool
	detached          bool
	ctx               context.Context
	pchannel          string
	shardID           qviews.ShardID
	collectionID      int64
	hasCollectionID   bool
	views             map[qviews.QueryViewVersion]*snViewEntry
	committedUpFences map[qviews.QueryViewVersion]*viewpb.QueryViewOfShard
	catalog           metastore.StreamingNodeCataLog
	resMgr            StreamingNodeResourceManager
	leaseDuration     time.Duration
	onEmpty           func(*snShardView) // called (under mu) when the last view entry is removed
}

// snViewEntry pairs an ApplyView (carrying the OnReport callback) with its state machine.
type snViewEntry struct {
	handoff       *linearHandoff
	recovered     bool                     // Reconstructed from a persisted Up, even if recovery fails.
	leaseDisabled bool                     // Explicit Down control permanently closes this View's lease.
	servingView   *viewpb.QueryViewOfShard // Published Up snapshot shared by lease admission and replica discovery.
	preparing     bool
	handler.ApplyView
	sm             *snQueryViewStateMachine
	queryRefs      int
	leaseExpireAt  time.Time
	pendingDown    bool
	downTimer      *time.Timer
	releasePending bool
	releaseStarted bool
	releaseDone    chan struct{}
}

// recoverSnShardView constructs an snShardView from pre-built recovered state machines.
// Recovery starts only after the handler publishes the shard.
func recoverSnShardView(
	ctx context.Context,
	pchannel string,
	shardID qviews.ShardID,
	views map[qviews.QueryViewVersion]*snQueryViewStateMachine,
	catalog metastore.StreamingNodeCataLog,
	resMgr StreamingNodeResourceManager,
) *snShardView {
	entries := make(map[qviews.QueryViewVersion]*snViewEntry, len(views))
	for version, sm := range views {
		// Populate ApplyView.View from SM's meta+snView so that
		// consumeAndRelease can safely call entry.View.QueryViewKey().
		view := qviews.NewQueryViewAtWorkNodeFromProto(&viewpb.QueryViewOfShard{
			Meta:          sm.Meta(),
			QueryNode:     sm.QueryNodes(),
			StreamingNode: sm.SNView(),
		})
		entries[version] = &snViewEntry{
			ApplyView: handler.ApplyView{View: view},
			sm:        sm,
			recovered: true,
		}
	}
	s := &snShardView{
		ctx:      ctx,
		pchannel: pchannel,
		shardID:  shardID,
		views:    entries,
		catalog:  catalog,
		resMgr:   resMgr,
	}
	for _, sm := range views {
		s.setCollectionIDLocked(sm.Meta().GetCollectionId())
		break
	}

	return s
}

// startRecoveryVersions registers recovered views after all shards are published.
func (s *snShardView) startRecoveryVersions(versions []qviews.QueryViewVersion) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, version := range versions {
		key := qviews.QueryViewKey{ShardID: s.shardID, QueryViewVersion: version}
		entry := s.views[version]
		qvobserve.Observe(s.ctx, qvobserve.StreamingNodeRecoverAcquireResourceEvent{View: key})
		s.resMgr.Acquire(AcquireResource{
			Key:            key,
			Meta:           entry.sm.Meta(),
			PartitionStats: entry.sm.SNView().GetPartitionStats(),
			OnReady: func() {
				s.notifyRecoveringDone(version, entry)
			},
			OnUnrecoverable: func() {
				s.notifyUnrecoverable(version, entry)
			},
		})
	}
}

// ApplyViews applies a batch of coord-pushed views atomically.
func (s *snShardView) ApplyViews(views []handler.ApplyView) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.detached {
		return false
	}

	for i := range views {
		state := views[i].View.State()
		if state == qviews.QueryViewStatePreparing || state == qviews.QueryViewStateUp {
			s.applyOneLocked(&views[i])
		}
	}
	for i := range views {
		state := views[i].View.State()
		if state != qviews.QueryViewStatePreparing && state != qviews.QueryViewStateUp {
			s.applyOneLocked(&views[i])
		}
	}
	s.detachIfEmptyLocked()
	return true
}

func (s *snShardView) CloseForHandoff() {
	s.mu.Lock()
	s.closed = true
	s.committedUpFences = nil
	if s.replicas != nil {
		s.replicas.Set(s.shardID.VChannel, s.shardID.ReplicaID, nil, false)
	}
	s.maxUpVersion = nil
	s.notifyRecoveryChangedLocked()
	s.detached = true
	releases := make([]<-chan struct{}, 0, len(s.views))
	canceled := make([]qviews.QueryViewKey, 0, len(s.views))
	for version, entry := range s.views {
		entry.cancelPendingDown()
		canceled = append(canceled, entry.View.QueryViewKey())
		releases = append(releases, s.startReleaseLocked(version, entry))
	}
	s.views = make(map[qviews.QueryViewVersion]*snViewEntry)
	if s.onEmpty != nil {
		s.onEmpty(s)
	}
	s.mu.Unlock()

	for _, key := range canceled {
		qvobserve.CancelView("streamingNode", key)
	}
	for _, releaseDone := range releases {
		<-releaseDone
	}
}

// applyOneLocked applies a single view. Caller must hold s.mu.
func (s *snShardView) applyOneLocked(av *handler.ApplyView) {
	key := av.View.QueryViewKey()
	s.setCollectionIDLocked(av.View.IntoProto().GetMeta().GetCollectionId())
	entry, exists := s.views[key.QueryViewVersion]
	pushedState := av.View.State()

	if exists && pushedState == qviews.QueryViewStatePreparing &&
		entry.sm.State() == qviews.QueryViewStateUnrecoverable && s.retryFailedPreparation() {
		// The current writer still needs the version that failed on this node
		// during its previous term.
		s.startPreparingLocked(av, entry)
		return
	}
	if !exists {
		switch pushedState {
		case qviews.QueryViewStatePreparing:
			s.startPreparingLocked(av, nil)
		case qviews.QueryViewStateDown, qviews.QueryViewStateDropped:
			// A missing teardown view means the SN has already lost its local
			// state and resources. Report Dropped so Coord can finish cleanup
			// and notify all QueryNodes.
			if av.OnReport != nil {
				pb := av.View.IntoProto()
				pb.Meta.State = viewpb.QueryViewState(qviews.QueryViewStateDropped)
				av.OnReport(qviews.NewQueryViewAtWorkNodeFromProto(pb))
			}
		default:
			// View unknown to this node (e.g., state lost after restart).
			// Report Unrecoverable so Coord can generate a replacement view.
			if av.OnReport != nil {
				pb := av.View.IntoProto()
				pb.Meta.State = viewpb.QueryViewState(qviews.QueryViewStateUnrecoverable)
				av.OnReport(qviews.NewQueryViewAtWorkNodeFromProto(pb))
			}
		}
		return
	}

	// Reject stale activation without replacing the real drain callback.
	if entry.sm.State() == qviews.QueryViewStateUp && (entry.pendingDown || entry.leaseDisabled) &&
		(pushedState == qviews.QueryViewStatePreparing || pushedState == qviews.QueryViewStateUp) {
		if av.OnReport != nil {
			report := entry.sm.buildReport()
			report.Meta.State = viewpb.QueryViewState_QueryViewStateDown
			av.OnReport(qviews.NewQueryViewAtWorkNodeFromProto(report))
		}
		return
	}

	// Existing view: replace callback and deliver coord push.
	entry.ApplyView = *av
	entry.sm.UpdateView(av.View.IntoProto())
	if pushedState == qviews.QueryViewStateDown && entry.servingView != nil && av.View.IntoProto().GetMeta().GetControl().GetPreemptServingLease() {
		entry.disableServingLease()
		s.publishReplicaLocked(entry)
	}
	if pushedState == qviews.QueryViewStateDown && entry.sm.State() == qviews.QueryViewStateUp {
		entry.pendingDown = true
		s.advancePendingDownLocked(key.QueryViewVersion, entry)
		return
	}
	if pushedState == qviews.QueryViewStateDropped {
		entry.cancelPendingDown()
	}
	before := entry.sm.State()
	entry.sm.OnCoordStateDelivered(pushedState)
	qvobserve.Observe(s.ctx, qvobserve.StreamingNodeApplyCoordViewEvent{
		ViewStateTransition: qvobserve.ViewStateTransition{
			CollectionID: collectionIDForEntry(entry),
			View:         key,
			From:         before,
			To:           entry.sm.State(),
		},
	})
	s.consumeReportPersistAndCleanup(key.QueryViewVersion, entry)
	if before == qviews.QueryViewStateReady && entry.sm.State() == qviews.QueryViewStateUp && entry.servingView != nil {
		s.startHandoffLocked(key.QueryViewVersion, entry)
	}
}

// A replica's resource manager owns the local retry policy across role changes.
func (s *snShardView) retryFailedPreparation() bool {
	manager, ok := s.resMgr.(interface{ RetryFailedPreparation() bool })
	return ok && manager.RetryFailedPreparation()
}

func (s *snShardView) startPreparingLocked(av *handler.ApplyView, failed *snViewEntry) {
	key := av.View.QueryViewKey()
	pb := av.View.IntoProto()
	sm := newSNQueryViewStateMachine(pb.Meta, pb.StreamingNode, pb.QueryNode)
	entry := &snViewEntry{ApplyView: *av, sm: sm, recovered: s.committedUpFences[key.QueryViewVersion] != nil}
	if failed != nil {
		// Keep its DataVersion pinned even if a newer version is already ready.
		entry.preparing = failed.preparing
		entry.recovered = failed.recovered
		s.notifyRecoveryChangedLocked()
	}
	s.views[key.QueryViewVersion] = entry
	s.publishReplicaLocked(entry)
	qvobserve.Observe(s.ctx, qvobserve.StreamingNodeAcquireResourceEvent{View: key})
	s.consumeReport(entry)
	s.resMgr.Acquire(AcquireResource{
		Retry:           failed != nil,
		Key:             key,
		Meta:            sm.Meta(),
		PartitionStats:  sm.SNView().GetPartitionStats(),
		OnReady:         func() { s.notifyReady(key.QueryViewVersion, entry) },
		OnUnrecoverable: func() { s.notifyUnrecoverable(key.QueryViewVersion, entry) },
	})
}

func (s *snShardView) setCollectionIDLocked(collectionID int64) {
	if collectionID == 0 {
		return
	}
	if s.hasCollectionID {
		return
	}
	s.collectionID = collectionID
	s.hasCollectionID = true
}

// notifyReady is called by ResourceManager callback when resource preparation
// completes. Drives the SM from Preparing → Ready.
func (s *snShardView) notifyReady(version qviews.QueryViewVersion, entry *snViewEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.views[version] != entry {
		return
	}

	key := entry.View.QueryViewKey()
	before := entry.sm.State()
	entry.sm.OnReady()
	qvobserve.Observe(s.ctx, qvobserve.StreamingNodeResourceReadyEvent{
		ViewStateTransition: qvobserve.ViewStateTransition{
			CollectionID: collectionIDForEntry(entry),
			View:         key,
			From:         before,
			To:           entry.sm.State(),
		},
	})
	s.consumeReportPersistAndCleanup(version, entry)
}

// notifyUnrecoverable is called by ResourceManager when the requested
// resources can no longer be reconstructed at the QueryView DataVersion.
func (s *snShardView) notifyUnrecoverable(version qviews.QueryViewVersion, entry *snViewEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.views[version] != entry {
		return
	}
	entry.sm.OnUnrecoverable()
	if entry.sm.State() == qviews.QueryViewStateUnrecoverable && entry.View.State() == qviews.QueryViewStatePreparing && s.retryFailedPreparation() {
		// An asynchronous failure classified under the old writer can arrive
		// after demotion. Continue preparing against the current intent.
		s.startPreparingLocked(&entry.ApplyView, entry)
		return
	}
	s.consumeReportPersistAndCleanup(version, entry)
}

// notifyRecoveringDone is called by ResourceManager callback when WAL catch-up
// completes. Drives the SM from UpRecovering → Up.
func (s *snShardView) notifyRecoveringDone(version qviews.QueryViewVersion, entry *snViewEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.views[version] != entry {
		return
	}

	key := entry.View.QueryViewKey()
	before := entry.sm.State()
	entry.sm.OnRecoveringDone()
	qvobserve.Observe(s.ctx, qvobserve.StreamingNodeRecoveringDoneEvent{
		ViewStateTransition: qvobserve.ViewStateTransition{
			CollectionID: collectionIDForEntry(entry),
			View:         key,
			From:         before,
			To:           entry.sm.State(),
		},
	})
	s.consumeReportPersistAndCleanup(version, entry)
}

// consumeReport drains pending report and invokes callback.
// Caller must hold s.mu.
func (s *snShardView) consumeReport(entry *snViewEntry) {
	report := entry.sm.ConsumeReport()
	if report != nil && entry.OnReport != nil {
		qvobserve.Observe(s.ctx, qvobserve.StreamingNodeReportViewEvent{View: entry.View.QueryViewKey(), State: qviews.QueryViewState(report.Meta.State)})
		entry.OnReport(qviews.NewQueryViewAtWorkNodeFromProto(report))
	}
}

// notifyDropped is called by ResourceManager callback when resource release
// completes. Drives the SM from Dropping → Dropped.
func (s *snShardView) notifyDropped(version qviews.QueryViewVersion) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, exists := s.views[version]
	if !exists {
		return
	}

	key := entry.View.QueryViewKey()
	before := entry.sm.State()
	entry.sm.OnDropped()
	qvobserve.Observe(s.ctx, qvobserve.StreamingNodeReleaseDoneEvent{
		ViewStateTransition: qvobserve.ViewStateTransition{
			CollectionID: collectionIDForEntry(entry),
			View:         key,
			From:         before,
			To:           entry.sm.State(),
		},
	})
	s.consumeReportPersistAndCleanup(version, entry)
}

// consumeReportPersistAndCleanup drains pending persist, report, and release,
// invokes callbacks, and removes the entry if it has reached Dropped state.
// Persist is done BEFORE report: if SN crashes after reporting but before
// persisting, Coord would believe the state advanced while SN lost it.
// Caller must hold s.mu.
func (s *snShardView) consumeReportPersistAndCleanup(version qviews.QueryViewVersion, entry *snViewEntry) {
	s.notifyRecoveryChangedLocked()
	if !s.consumeAndPersist(entry) {
		return
	}
	s.publishReplicaLocked(entry)
	s.consumeReport(entry)
	s.consumeAndRelease(version, entry)
	s.cleanupIfDropped(version, entry)
}

// cleanupIfDropped removes the entry if it has reached Dropped state,
// and fires the onEmpty callback if the shard has no more entries.
// Caller must hold s.mu.
func (s *snShardView) cleanupIfDropped(version qviews.QueryViewVersion, entry *snViewEntry) {
	if entry.sm.State() != qviews.QueryViewStateDropped {
		return
	}
	delete(s.views, version)
	s.detachIfEmptyLocked()
}

func (s *snShardView) detachIfEmptyLocked() {
	if len(s.views) == 0 && len(s.committedUpFences) == 0 && s.onEmpty != nil {
		s.detached = true
		s.onEmpty(s)
	}
}

// consumeAndPersist drains pending persist and writes to catalog.
// The catalog handles save vs delete based on the view's state.
// Caller must hold s.mu.
func (s *snShardView) consumeAndPersist(entry *snViewEntry) bool {
	persist := entry.sm.pendingPersist
	if persist == nil {
		return true
	}
	if s.catalog == nil {
		entry.sm.ConsumePersist()
		return true
	}
	qvobserve.Observe(s.ctx, qvobserve.StreamingNodePersistViewEvent{View: entry.View.QueryViewKey(), State: qviews.QueryViewState(persist.Meta.State)})
	persistTimer := snCatalogSave.Begin()
	persistErr := s.catalog.SaveQueryViews(s.ctx, s.pchannel, []*viewpb.QueryViewOfShard{persist})
	persistTimer.End(persistErr)
	if err := persistErr; err != nil {
		if s.ctx.Err() != nil || errors.Is(err, metastore.ErrRecoveryWriterFenced) {
			return false
		}
		panic(merr.Wrapf(err, "persist query view %s failed", persist.GetMeta().GetVchannel()))
	}
	// A re-push must pass the same persistence gate before it can report or release.
	entry.sm.ConsumePersist()
	return true
}

// consumeAndRelease drains pending release and calls ResourceManager.Release.
// Caller must hold s.mu.
func (s *snShardView) consumeAndRelease(version qviews.QueryViewVersion, entry *snViewEntry) {
	if !entry.sm.ConsumeRelease() {
		return
	}
	if entry.queryRefs > 0 {
		entry.releasePending = true
		return
	}
	s.startReleaseLocked(version, entry)
}

// startReleaseLocked starts exactly one resource release for an entry and
// returns the completion channel shared by normal dropping and handoff.
// Caller must hold s.mu.
func (s *snShardView) startReleaseLocked(version qviews.QueryViewVersion, entry *snViewEntry) <-chan struct{} {
	if entry.releaseStarted {
		return entry.releaseDone
	}
	entry.releaseStarted = true
	entry.releaseDone = make(chan struct{})
	key := entry.View.QueryViewKey()
	if key.QueryViewVersion == (qviews.QueryViewVersion{}) {
		key = qviews.QueryViewKey{ShardID: s.shardID, QueryViewVersion: version}
	}
	qvobserve.Observe(s.ctx, qvobserve.StreamingNodeReleaseResourceEvent{View: key})
	s.resMgr.Release(ReleaseResource{
		Key: key,
		OnDropped: func() {
			defer close(entry.releaseDone)
			s.notifyDropped(version)
		},
	})
	return entry.releaseDone
}

func (s *snShardView) acquireLatestUpView(ctx context.Context) (*QueryViewLease, error) {
	return s.acquireUpViewForSchema(ctx, nil)
}

// Capture the notification with its predicate under the shard mutex.
type planningWait struct {
	changed    <-chan struct{}
	recovering bool
}

func (e *snViewEntry) isRecoveringUp() bool {
	state := e.sm.State()
	return e.sm.IsRecovering() || (e.recovered && (state == qviews.QueryViewStatePreparing || state == qviews.QueryViewStateReady))
}

func (s *snShardView) fenceCommittedUp(view *viewpb.QueryViewOfShard) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.detached || s.closed {
		return false
	}
	version := qviews.FromProtoQueryViewVersion(view.Meta.Version)
	if entry := s.views[version]; entry != nil {
		if entry.servingView != nil && !entry.pendingDown {
			return true
		}
		entry.recovered = true
	}
	if s.committedUpFences == nil {
		s.committedUpFences = make(map[qviews.QueryViewVersion]*viewpb.QueryViewOfShard)
	}
	s.committedUpFences[version] = proto.CloneOf(view)
	s.notifyRecoveryChangedLocked()
	return true
}

func (s *snShardView) isNonEquivalentReplacement(candidate *viewpb.QueryViewOfShard) bool {
	meta := candidate.GetMeta()
	if meta == nil || meta.GetVersion() == nil {
		return false
	}
	candVer := qviews.FromProtoQueryViewVersion(meta.GetVersion())
	minDV := qviews.EffectiveHandoffMinimum(candVer.DataVersion, qviews.FromProtoDataVersion(meta.GetMinimumHandoffDataVersion()))
	s.mu.Lock()
	defer s.mu.Unlock()
	replaces := func(ver qviews.QueryViewVersion, old *viewpb.QueryViewMeta) bool {
		return candVer.GT(ver) && (old.GetSchemaVersion() != meta.GetSchemaVersion() ||
			old.GetLoadInfoVersion() != meta.GetLoadInfoVersion() || minDV.GT(ver.DataVersion))
	}
	for ver, entry := range s.views {
		if (entry.servingView != nil || entry.isRecoveringUp()) && replaces(ver, planningMeta(entry)) {
			return true
		}
	}
	for ver, view := range s.committedUpFences {
		if replaces(ver, view.Meta) {
			return true
		}
	}
	return false
}

func (s *snShardView) tryAcquireUpViewForSchema(ctx context.Context, schema *int32, opts PlanningOptions) (*QueryViewLease, *planningWait, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.queriesStopped {
		return nil, nil, viewerror.NewOnShutdownError("query view %s is shutting down", s.shardID.String())
	}

	var generation *viewpb.QueryViewMeta
	var generationVersion qviews.QueryViewVersion
	consider := func(version qviews.QueryViewVersion, meta *viewpb.QueryViewMeta) {
		if schema != nil && meta.SchemaVersion != *schema {
			return
		}
		// Same ordering as newerPlanningCandidate, including schema-less reads.
		if generation == nil || meta.SchemaVersion > generation.SchemaVersion ||
			(meta.SchemaVersion == generation.SchemaVersion && (meta.LoadInfoVersion > generation.LoadInfoVersion ||
				(meta.LoadInfoVersion == generation.LoadInfoVersion && version.GT(generationVersion)))) {
			generation, generationVersion = meta, version
		}
	}
	for version, view := range s.committedUpFences {
		consider(version, view.Meta)
	}
	for version, entry := range s.views {
		s.advancePendingDownLocked(version, entry)
		// A fenced (unpersisted) Up transition has servingView == nil and must
		// not advance the planning generation; a fenced Down/Dropped retains
		// its persisted servingView until deletion commits. Recovering (or
		// failed recovery of) a persisted Up also fences older LoadInfoVersions.
		state := entry.sm.State()
		wasUp := entry.servingView != nil ||
			(entry.leaseDisabled && state == qviews.QueryViewStateUp) ||
			entry.isRecoveringUp() ||
			(entry.recovered && state == qviews.QueryViewStateUnrecoverable)
		if wasUp {
			consider(version, planningMeta(entry))
		}
	}
	minDV := qviews.EffectiveHandoffMinimum(generationVersion.DataVersion, qviews.FromProtoDataVersion(generation.GetMinimumHandoffDataVersion()))
	eligible := func(version qviews.QueryViewVersion, meta *viewpb.QueryViewMeta) bool {
		return generation != nil && version.DataVersion.GTE(minDV) &&
			meta.SchemaVersion == generation.SchemaVersion && meta.LoadInfoVersion == generation.LoadInfoVersion
	}
	var selected *snViewEntry
	var selectedVersion qviews.QueryViewVersion
	recovering := false
	for version, entry := range s.views {
		if !eligible(version, planningMeta(entry)) {
			continue
		}
		if entry.isRecoveringUp() {
			recovering = true
		}
		if entry.servingView == nil || entry.leaseDisabled {
			continue
		}
		if selected == nil || newerPlanningCandidate(entry, selected) {
			selected = entry
			selectedVersion = version
		}
	}
	if selected != nil {
		// An equivalent serving view may still have a handoff window from
		// before the committed generation raised the visibility minimum.
		if selected.handoff != nil && minDV.GT(selected.handoff.source.DataVersion) {
			opts.BypassHandoff = true
		}
		primaryVersion, primary, mirrorVersion, mirror := s.selectHandoffLocked(selectedVersion, selected, opts)
		lease := s.newQueryViewLeaseLocked(primaryVersion, primary, snapshotLease)
		if mirror != nil {
			shadow := s.newQueryViewLeaseLocked(mirrorVersion, mirror, snapshotLease)
			lease.Mirror = shadow
			release := lease.Release
			lease.Release = func() {
				release()
				shadow.Release()
			}
		}
		return lease, nil, nil
	}
	// Failed recovery still fences older generations but has no completion
	// to wait for. A missing or retiring instance can be rebuilt.
	for version, view := range s.committedUpFences {
		entry := s.views[version]
		if eligible(version, view.Meta) && (entry == nil || (entry.servingView == nil && entry.sm.State() != qviews.QueryViewStateUnrecoverable)) {
			recovering = true
			break
		}
	}
	if recovering {
		return nil, &planningWait{changed: s.recoveryChangedLocked(), recovering: true}, nil
	}
	if opts.WaitForReady {
		for _, entry := range s.views {
			if entry.sm.State() == qviews.QueryViewStateReady && !entry.leaseDisabled && (schema == nil || planningMeta(entry).GetSchemaVersion() == *schema) {
				return nil, &planningWait{changed: s.recoveryChangedLocked()}, nil
			}
		}
	}
	return nil, nil, viewerror.NewViewNotFound("latest up query view %s is not found", s.shardID.String())
}

func (s *snShardView) acquireUpViewForSchema(ctx context.Context, schema *int32) (*QueryViewLease, error) {
	for {
		lease, wait, err := s.tryAcquireUpViewForSchema(ctx, schema, PlanningOptions{})
		if wait == nil {
			return lease, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-wait.changed:
		}
	}
}

func (s *snShardView) watchRecovery() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recoveryChangedLocked()
}

// Caller holds the shard mutex. Notifications carry no references to resources.
func (s *snShardView) recoveryChangedLocked() <-chan struct{} {
	if s.recoveryChanged == nil {
		s.recoveryChanged = make(chan struct{})
	}
	return s.recoveryChanged
}

// stopQueryAcquisition fails current and future acquisitions with a shutdown
// error and wakes recovery waiters. Leases already handed out keep their
// resources until CloseForHandoff releases the views.
func (s *snShardView) stopQueryAcquisition() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queriesStopped = true
	s.notifyRecoveryChangedLocked()
}

func (s *snShardView) notifyRecoveryChangedLocked() {
	if s.recoveryChanged != nil {
		close(s.recoveryChanged)
		s.recoveryChanged = nil
	}
}

func (s *snShardView) releaseQueryViewLease(version qviews.QueryViewVersion) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, exists := s.views[version]
	if !exists || entry.queryRefs == 0 {
		return
	}
	entry.queryRefs--
	s.advancePendingDownLocked(version, entry)
	if entry.queryRefs == 0 && entry.releasePending {
		entry.releasePending = false
		s.startReleaseLocked(version, entry)
	}
}

// publishReplicaLocked advertises local serving eligibility. State transitions
// publish after persistence; lease closure can withdraw admission while calls drain.
func (s *snShardView) publishReplicaLocked(entry *snViewEntry) {
	state := entry.sm.State()
	preparing := state == qviews.QueryViewStatePreparing || state == qviews.QueryViewStateReady || state == qviews.QueryViewStateUpRecovering
	preparingChanged := entry.preparing != preparing
	if preparingChanged {
		if preparing {
			s.preparingViews++
		} else {
			s.preparingViews--
		}
		entry.preparing = preparing
	}
	up := state == qviews.QueryViewStateUp && !entry.leaseDisabled
	wasUp := entry.servingView != nil
	if wasUp == up && !preparingChanged {
		return
	}
	if wasUp != up {
		entry.servingView = nil
		version := entry.View.QueryViewKey().QueryViewVersion
		if up {
			entry.servingView = entry.sm.buildReport()
			delete(s.committedUpFences, version)
			if s.maxUpVersion == nil || version.GT(*s.maxUpVersion) {
				s.maxUpVersion = &version
			}
		} else if s.maxUpVersion != nil && version.EQ(*s.maxUpVersion) {
			s.maxUpVersion = nil
			// Only retirement of the advertised maximum scans retained versions.
			for candidate, other := range s.views {
				if other.servingView != nil && (s.maxUpVersion == nil || candidate.GT(*s.maxUpVersion)) {
					v := candidate
					s.maxUpVersion = &v
				}
			}
		}
	}
	if s.replicas != nil {
		s.replicas.Set(s.shardID.VChannel, s.shardID.ReplicaID, s.maxUpVersion, s.preparingViews > 0)
	}
}

func collectionIDForEntry(entry *snViewEntry) int64 {
	return entry.sm.Meta().GetCollectionId()
}

var snCatalogSave = stage.New("streamingNode", "view_load", "catalog_save")
