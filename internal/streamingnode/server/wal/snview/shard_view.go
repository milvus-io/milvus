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
	replicas              *replicaDirectory
	maxUpVersion          *qviews.QueryViewVersion
	maxUpLoadInfoBySchema map[int32]uint64
	persistedUpBySchema   map[int32]map[qviews.QueryViewVersion]*viewpb.QueryViewMeta
	preparingViews        int
	mu                    sync.Mutex
	recoveryChanged       chan struct{}
	// queriesStopped fails acquisitions with a shutdown error; set by WAL
	// shutdown before it waits for in-flight queries.
	queriesStopped  bool
	closed          bool
	detached        bool
	ctx             context.Context
	pchannel        string
	shardID         qviews.ShardID
	collectionID    int64
	hasCollectionID bool
	views           map[qviews.QueryViewVersion]*snViewEntry
	catalog         metastore.StreamingNodeCataLog
	resMgr          StreamingNodeResourceManager
	leaseDuration   time.Duration
	onEmpty         func(*snShardView) // called (under mu) when the last view entry is removed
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
	for version, sm := range views {
		s.setCollectionIDLocked(sm.Meta().GetCollectionId())
		s.recordUpLoadInfoLocked(sm.Meta())
		s.trackPersistedUpLocked(version, sm.Meta())
	}

	return s
}

func (s *snShardView) trackPersistedUpLocked(version qviews.QueryViewVersion, meta *viewpb.QueryViewMeta) {
	if meta == nil {
		return
	}
	schema := meta.GetSchemaVersion()
	if s.persistedUpBySchema == nil {
		s.persistedUpBySchema = make(map[int32]map[qviews.QueryViewVersion]*viewpb.QueryViewMeta)
	}
	bucket := s.persistedUpBySchema[schema]
	if bucket == nil {
		bucket = make(map[qviews.QueryViewVersion]*viewpb.QueryViewMeta)
		s.persistedUpBySchema[schema] = bucket
	}
	bucket[version] = proto.CloneOf(meta)
}

// recordUpLoadInfoLocked advances the monotonic persisted-Up LoadInfoVersion
// floor for meta's schema. Caller must hold s.mu.
func (s *snShardView) recordUpLoadInfoLocked(meta *viewpb.QueryViewMeta) {
	if meta == nil {
		return
	}
	schema := meta.GetSchemaVersion()
	loadInfo := meta.GetLoadInfoVersion()
	if s.maxUpLoadInfoBySchema == nil {
		s.maxUpLoadInfoBySchema = make(map[int32]uint64)
	}
	if loadInfo > s.maxUpLoadInfoBySchema[schema] {
		s.maxUpLoadInfoBySchema[schema] = loadInfo
	}
}

// isSupersededByLoadInfoLocked reports whether a strictly higher LoadInfoVersion
// has already persisted Up for entry's schema on this shard. Caller must hold s.mu.
func (s *snShardView) isSupersededByLoadInfoLocked(entry *snViewEntry) bool {
	if len(s.maxUpLoadInfoBySchema) == 0 {
		return false
	}
	meta := planningMeta(entry)
	return meta.GetLoadInfoVersion() < s.maxUpLoadInfoBySchema[meta.GetSchemaVersion()]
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
	entry := &snViewEntry{ApplyView: *av, sm: sm}
	if failed != nil {
		// Keep its DataVersion pinned even if a newer version is already ready.
		entry.preparing = failed.preparing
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
	if len(s.views) == 0 && s.onEmpty != nil {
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
	schema := persist.Meta.GetSchemaVersion()
	loadInfo := persist.Meta.GetLoadInfoVersion()
	version := entry.View.QueryViewKey().QueryViewVersion
	isUp := qviews.QueryViewState(persist.Meta.GetState()) == qviews.QueryViewStateUp

	// Never write a superseded LoadInfoVersion back to KV after a higher
	// same-schema LoadInfoVersion has already persisted Up.
	if isUp && loadInfo < s.maxUpLoadInfoBySchema[schema] {
		entry.sm.ConsumePersist()
		return true
	}

	viewsToPersist := []*viewpb.QueryViewOfShard{persist}
	var deletedVersions []qviews.QueryViewVersion
	// On both Up and non-Up (Down/Dropped) commits, atomically remove any
	// potentially-persisted older same-schema LoadInfoVersion records in the
	// same transaction. This closes both legacy dual-Up recovery (where V2
	// completes Down before V1 drains) and ambiguous/failed earlier Up writes.
	if bucket := s.persistedUpBySchema[schema]; len(bucket) > 0 {
		for oldVer, oldMeta := range bucket {
			if oldVer == version {
				continue
			}
			if oldMeta.GetLoadInfoVersion() < loadInfo {
				downMeta := proto.CloneOf(oldMeta)
				downMeta.State = viewpb.QueryViewState_QueryViewStateDown
				viewsToPersist = append(viewsToPersist, &viewpb.QueryViewOfShard{Meta: downMeta})
				deletedVersions = append(deletedVersions, oldVer)
			}
		}
	}

	// Track before attempting an Up write so an ambiguous/fenced failure keeps
	// this key tracked for deletion by subsequent higher-version commits.
	if isUp {
		s.trackPersistedUpLocked(version, persist.Meta)
	}

	qvobserve.Observe(s.ctx, qvobserve.StreamingNodePersistViewEvent{View: entry.View.QueryViewKey(), State: qviews.QueryViewState(persist.Meta.State)})
	persistTimer := snCatalogSave.Begin()
	persistErr := s.catalog.SaveQueryViews(s.ctx, s.pchannel, viewsToPersist)
	persistTimer.End(persistErr)
	if err := persistErr; err != nil {
		if s.ctx.Err() != nil || errors.Is(err, metastore.ErrRecoveryWriterFenced) {
			return false
		}
		panic(merr.Wrapf(err, "persist query view %s failed", persist.GetMeta().GetVchannel()))
	}

	if !isUp {
		deletedVersions = append(deletedVersions, version)
	}
	if bucket := s.persistedUpBySchema[schema]; bucket != nil {
		for _, v := range deletedVersions {
			delete(bucket, v)
		}
		if len(bucket) == 0 {
			delete(s.persistedUpBySchema, schema)
		}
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

// tryAcquireUpViewForSchema returns a notification only when a matching view
// is recovering and no matching Up view can serve. Inspecting state and taking
// the notification under the same mutex prevents a lost recovery wakeup.
func (s *snShardView) tryAcquireUpViewForSchema(ctx context.Context, schema *int32, opts PlanningOptions) (*QueryViewLease, <-chan struct{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.queriesStopped {
		return nil, nil, viewerror.NewOnShutdownError("query view %s is shutting down", s.shardID.String())
	}

	var generation *snViewEntry
	for version, entry := range s.views {
		s.advancePendingDownLocked(version, entry)
		if schema != nil && planningMeta(entry).GetSchemaVersion() != *schema {
			continue
		}
		if s.isSupersededByLoadInfoLocked(entry) {
			continue
		}
		// A fenced (unpersisted) Up transition has servingView == nil and must
		// not advance the planning generation; a fenced Down/Dropped retains
		// its persisted servingView until deletion commits. Recovering (or
		// failed recovery of) a persisted Up also fences older LoadInfoVersions.
		state := entry.sm.State()
		wasUp := entry.servingView != nil ||
			(entry.leaseDisabled && state == qviews.QueryViewStateUp) ||
			(entry.recovered && (entry.sm.IsRecovering() || state == qviews.QueryViewStateUnrecoverable))
		if !wasUp {
			continue
		}
		if generation == nil || newerPlanningCandidate(entry, generation) {
			generation = entry
		}
	}
	var minDV qviews.DataVersion
	if generation != nil {
		minDV = handoffMinimumDataVersion(generation)
	}
	var selected *snViewEntry
	var selectedVersion qviews.QueryViewVersion
	recovering := false
	for version, entry := range s.views {
		if generation == nil || !version.DataVersion.GTE(minDV) || planningMeta(entry).GetSchemaVersion() != planningMeta(generation).GetSchemaVersion() || planningMeta(entry).GetLoadInfoVersion() != planningMeta(generation).GetLoadInfoVersion() {
			continue
		}
		if entry.sm.IsRecovering() {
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
		primaryVersion, primary, mirrorVersion, mirror := s.selectHandoffLocked(selectedVersion, selected, opts)
		lease := s.newQueryViewLeaseLocked(primaryVersion, primary, true)
		if mirror != nil {
			shadow := s.newQueryViewLeaseLocked(mirrorVersion, mirror, true)
			lease.Mirror = shadow
			release := lease.Release
			lease.Release = func() {
				release()
				shadow.Release()
			}
		}
		return lease, nil, nil
	}
	if recovering {
		return nil, s.recoveryChangedLocked(), nil
	}
	return nil, nil, viewerror.NewViewNotFound("latest up query view %s is not found", s.shardID.String())
}

func (s *snShardView) acquireUpViewForSchema(ctx context.Context, schema *int32) (*QueryViewLease, error) {
	for {
		lease, changed, err := s.tryAcquireUpViewForSchema(ctx, schema, PlanningOptions{})
		if changed == nil {
			return lease, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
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
	if state == qviews.QueryViewStateUp {
		s.recordUpLoadInfoLocked(entry.sm.Meta())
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
			if !s.isSupersededByLoadInfoLocked(entry) && (s.maxUpVersion == nil || version.GT(*s.maxUpVersion)) {
				s.maxUpVersion = &version
			}
		} else if s.maxUpVersion != nil && version.EQ(*s.maxUpVersion) {
			s.maxUpVersion = nil
			// Only retirement of the advertised maximum scans retained versions.
			for candidate, other := range s.views {
				if other.servingView != nil && !s.isSupersededByLoadInfoLocked(other) && (s.maxUpVersion == nil || candidate.GT(*s.maxUpVersion)) {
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
