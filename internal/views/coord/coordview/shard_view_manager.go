package coordview

import (
	"context"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	qvobserve "github.com/milvus-io/milvus/internal/views/qviews/observe"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// DataViewRefProvider acquires DataViewRefs for QueryViews. The DataView
// Manager (internal/dataview.Manager) satisfies it directly, so the wiring
// layer injects the Manager as-is.
type DataViewRefProvider = qviews.DataViewRefProvider

// LoadInfoRefProvider protects immutable requirements until final durable View
// removal and exposes the authoritative live requirements version. Acquisition
// may perform synchronization and runs outside manager locks; GetConfigVersion
// is an O(1) read of the store's leaf RWMutex (never acquiring collectionLocks,
// referenceLocks, or calling back into coordview) so it is safe under m.mu.
type LoadInfoRefProvider interface {
	AcquireLoadInfo(context.Context, int64, uint64) (func(), error)
	GetConfigVersion(int64) uint64
}

// ShardViewManager manages multiple QueryViews for a single shard (vchannel)
// within a single replica on the Coord side.
//
// It orchestrates CoordQueryViewStateMachine instances and their cross-view
// interactions. After each operation it emits one immutable shard-scoped dirty
// event; DirtyViewFlushScheduler owns all cross-shard batching and I/O.
//
// Invariants (maintained by all methods):
//   - At most one Preparing or Ready, regardless of SchemaVersion.
//   - At most one Up view per SchemaVersion; published and target schemas may coexist.
//
// Thread-safety: All methods are thread-safe.
type ShardViewManager struct {
	ctx              context.Context // lifecycle context used by callbacks and event observation
	mu               sync.Mutex
	shardID          qviews.ShardID
	eventSubmitter   dirtyViewEventSubmitter
	observe          func(qviews.ShardID, *ShardViewManager, *ShardStats)
	onReleasedEmpty  func(qviews.ShardID, *ShardViewManager)
	maybeUped        bool // Sticky after observing Up or recovering evidence of a past Up.
	prepareBackoff   preparationBackoff
	releaseRequested bool
	closed           bool // Failed recovery: ignore late sync callbacks.

	// All active views keyed by version for O(1) lookup.
	views map[qviews.QueryViewVersion]*CoordQueryViewStateMachine

	// Fast pointers to the Preparing/Ready view and the newest Up view.
	// Older schemas remain Up until read-schema publication retires them.
	preparingView   *CoordQueryViewStateMachine // Preparing or Ready state; nil if none
	upView          *CoordQueryViewStateMachine // newest Up across schemas; nil if none
	publishedSchema *int32                      // nil until public metadata has been recovered

	// Accumulates persist and sync operations within a single lock-hold scope.
	// The accumulated effects are moved into one immutable dirtyViewEvent before
	// the manager releases the lock.
	// Must only be accessed under m.mu.
	pendingPersists []*viewpb.QueryViewOfShard
	pendingSyncs    []syncEntry
	pendingRemovals []*CoordQueryViewStateMachine

	// dataViewRefs acquires DataViewRefs for resident QueryViews so the
	// published per-segment LogicalSize footprint stays visible while a view is
	// alive (lifetime(QueryView) < lifetime(DataView)).
	//
	// Non-nil for the DataView-backed registry. The original standalone registry
	// leaves this nil and does not participate in DataView GC/reference ownership.
	// A non-nil provider returning a nil ref means the version was collected.
	dataViewRefs DataViewRefProvider
	loadInfoRefs LoadInfoRefProvider
}

// syncEntry pairs a state machine with its per-node views for deferred event submission.
type syncEntry struct {
	sm    *CoordQueryViewStateMachine
	views []qviews.QueryViewAtWorkNode
}

var (
	prepareDuration      = stage.New("coord", "apply", "prepare")
	preparePin           = stage.New("coord", "apply", "pin_dataview")
	prepareLock          = stage.New("coord", "apply", "shard_lock_wait")
	publishStatsDuration = stage.New("coord", "apply", "publish_stats")
	reportDuration       = stage.New("coord", "sync", "apply_report")
)

// newShardViewManager creates a new ShardViewManager for the given shard.
//
// ctx is the lifecycle context used by callbacks and event observation.
// recoveredViews are views loaded from ETCD during crash recovery.
// Unrecoverable views remain Unrecoverable after construction, waiting for
// AddPreparing or RequestRelease to advance them to Dropping.
// Active views in other states are emitted through eventSubmitter for the
// DirtyViewFlushScheduler to persist and push to their target nodes.
func newShardViewManager(
	ctx context.Context,
	shardID qviews.ShardID,
	eventSubmitter dirtyViewEventSubmitter,
	recoveredViews []*viewpb.QueryViewOfShard,
	dataViewRefs DataViewRefProvider,
	loadInfoRefs ...LoadInfoRefProvider,
) *ShardViewManager {
	m := &ShardViewManager{
		ctx:            ctx,
		shardID:        shardID,
		eventSubmitter: eventSubmitter,
		views:          make(map[qviews.QueryViewVersion]*CoordQueryViewStateMachine, len(recoveredViews)),
		dataViewRefs:   dataViewRefs,
		maybeUped:      recoveredMaybeUped(recoveredViews),
	}

	// Recover state machines from persisted views. Unlike
	// RecoverShardViewManager, this simple path does not re-acquire DataView
	// refs (used by Ensure with no recovered views, and by tests).
	recovered := make([]*CoordQueryViewStateMachine, 0, len(recoveredViews))
	if len(loadInfoRefs) > 0 {
		m.loadInfoRefs = loadInfoRefs[0]
	}
	for _, view := range recoveredViews {
		sm := RecoverCoordQueryViewStateMachineWithRef(view, nil)
		recovered = append(recovered, sm)
		m.views[sm.Version()] = sm
	}

	// Sort by version ascending (older versions first) so that
	// processStateMachine sees older views before newer ones,
	// correctly setting preparingView/upView pointers.
	sort.Slice(recovered, func(i, j int) bool {
		return recovered[j].Version().GT(recovered[i].Version())
	})

	// Process each recovered view: handle Unrecoverable and push initial syncs.
	// processStateMachine sets preparingView/upView as views are processed.
	for _, sm := range recovered {
		m.processStateMachine(sm)
	}
	m.submitDirtyEvent(m.consumeDirtyEventLocked())
	return m
}

// A persisted Unrecoverable can follow either Preparing or Up. Without the
// transition history, treat it as possibly Up for AutoLoad scheduling.
func recoveredMaybeUped(views []*viewpb.QueryViewOfShard) bool {
	for _, view := range views {
		switch qviews.QueryViewState(view.GetMeta().GetState()) {
		case qviews.QueryViewStateUp, qviews.QueryViewStateDown, qviews.QueryViewStateUnrecoverable:
			return true
		}
	}
	return false
}

// RecoverShardViewManager restores a shard manager and rebuilds every durable
// QueryView's DataView reference before the view can become active again.
func RecoverShardViewManager(
	ctx context.Context,
	shardID qviews.ShardID,
	eventSubmitter dirtyViewEventSubmitter,
	dataViewRefs DataViewRefProvider,
	recoveredViews []*viewpb.QueryViewOfShard,
	loadInfoRefs ...LoadInfoRefProvider,
) (*ShardViewManager, error) {
	m := &ShardViewManager{
		ctx:            ctx,
		shardID:        shardID,
		eventSubmitter: eventSubmitter,
		views:          make(map[qviews.QueryViewVersion]*CoordQueryViewStateMachine, len(recoveredViews)),
		dataViewRefs:   dataViewRefs,
		maybeUped:      recoveredMaybeUped(recoveredViews),
	}

	if len(loadInfoRefs) > 0 {
		m.loadInfoRefs = loadInfoRefs[0]
	}
	allMissing := len(recoveredViews) > 0
	recovered := make([]*CoordQueryViewStateMachine, 0, len(recoveredViews))
	for _, view := range recoveredViews {
		version := qviews.FromProtoQueryViewVersion(view.GetMeta().GetVersion())

		// Re-acquire the ref the crashed process held (the DataView version
		// outlives the QueryView) and bind it at construction. nil ref = the
		// version no longer exists (already GC'd) -> prepare terminal
		// recovery; error = provider failure -> abort recovery.
		ref, err := m.dataViewRefs.Get(ctx, view.GetMeta().GetCollectionId(), version.DataVersion.IntoProto())
		if err != nil {
			m.abortRecovery()
			return nil, err
		}

		sm := RecoverCoordQueryViewStateMachineWithRef(view, ref)
		if m.loadInfoRefs != nil {
			sm.releaseLoadInfo, err = m.loadInfoRefs.AcquireLoadInfo(ctx, view.GetMeta().GetCollectionId(), view.GetMeta().GetLoadInfoVersion())
			if err != nil {
				sm.ReleaseRef()
				m.abortRecovery()
				return nil, err
			}
		}
		if ref != nil {
			allMissing = false
		}
		if ref == nil {
			m.prepareTerminalRecovery(sm)
			if sm.State() == qviews.QueryViewStateUnrecoverable {
				sm.EnterDropping()
			}
		}
		recovered = append(recovered, sm)
		m.views[version] = sm
	}

	m.releaseRequested = allMissing
	sort.Slice(recovered, func(i, j int) bool {
		return recovered[j].Version().GT(recovered[i].Version())
	})
	for _, sm := range recovered {
		m.processStateMachine(sm)
	}
	m.submitDirtyEvent(m.consumeDirtyEventLocked())
	return m, nil
}

// SetStatsObserver runs synchronously under m.mu. The observer must not re-enter
// the manager, perform I/O, or wait for work requiring the manager lock.
func (m *ShardViewManager) SetStatsObserver(observer func(qviews.ShardID, *ShardViewManager, *ShardStats)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.observe = observer
}

// setOnReleasedEmpty installs the callback invoked after the manager's last
// QueryView has completed durable removal.
func (m *ShardViewManager) setOnReleasedEmpty(callback func(qviews.ShardID, *ShardViewManager)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onReleasedEmpty = callback
}

// Stats returns an atomic snapshot of this shard's current placement state.
//
// The returned snapshot includes placements from the Up view, any in-flight
// Preparing/Ready view, and Unrecoverable views that still need to be accounted
// as live placement until cleanup reaches Dropping.
//
// The returned maps/slices are freshly allocated; callers may retain and
// inspect them without holding the manager's lock.
func (m *ShardViewManager) Stats() *ShardStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.statsLocked()
}

func (m *ShardViewManager) statsLocked() *ShardStats {
	stats := &ShardStats{
		MaybeUped:       m.maybeUped,
		PublishedSchema: m.publishedSchema,
		Segments:        make(map[int64]*SegmentStats),
		Resources:       make(map[int64]map[ResourceKey]struct{}),
		UpBySchema:      make(map[int32]SchemaUpView),
	}
	resident := make(map[int64]struct{})

	for _, sm := range m.views {
		for _, node := range sm.View().GetQueryNode() {
			resident[node.GetNodeId()] = struct{}{}
		}
		baseState, ok := segmentStateFromViewState(sm.State())
		if !ok {
			continue
		}

		version := sm.Version()
		switch sm.State() {
		case qviews.QueryViewStateUp:
			schema := sm.View().GetMeta().GetSchemaVersion()
			if old, ok := stats.UpBySchema[schema]; !ok || version.GT(old.Version) {
				stats.UpBySchema[schema] = SchemaUpView{Version: version, LoadInfoVersion: sm.View().GetMeta().GetLoadInfoVersion()}
			}
			if stats.UpVersion == nil || version.GT(*stats.UpVersion) {
				stats.UpVersion = &version
				stats.UpLoadInfoVersion = sm.View().GetMeta().GetLoadInfoVersion()
				stats.UpSchemaVersion = sm.View().GetMeta().GetSchemaVersion()
				stats.UpNodes = viewNodeIDs(sm.View())
				stats.UpPlacement = viewPlacement(sm)
			}
		case qviews.QueryViewStatePreparing, qviews.QueryViewStateReady:
			if stats.PreparingVersion == nil || version.GT(*stats.PreparingVersion) {
				stats.PreparingVersion = &version
				stats.PreparingSchemaVersion = sm.View().GetMeta().GetSchemaVersion()
				stats.PreparingNodes = viewNodeIDs(sm.View())
				stats.PreparingPlacement = viewPlacement(sm)
			}
		}

		fillSegments(stats.Segments, sm.View().GetQueryNode(), baseState, sm.QNReadySegments())
		// A failed view still protects successfully loaded segments until
		// replacement acquires them. Never infer readiness for unfinished loads.
		if sm.State() != qviews.QueryViewStateDown && sm.View().GetMeta().GetLoadInfoVersion() != 0 {
			for _, node := range sm.View().GetQueryNode() {
				ready := segmentSet(sm.QNReadySegments()[node.GetNodeId()])
				resources := stats.Resources[node.GetNodeId()]
				if resources == nil {
					resources = make(map[ResourceKey]struct{})
					stats.Resources[node.GetNodeId()] = resources
				}
				for _, partition := range node.GetPartitions() {
					for _, id := range partition.GetSegmentIds() {
						if sm.State() != qviews.QueryViewStateUp && sm.State() != qviews.QueryViewStateReady && !ready[id] {
							continue
						}
						resources[ResourceKey{PartitionID: partition.GetPartitionId(), SegmentID: id, DataVersion: version.DataVersion, LoadInfoVersion: sm.View().GetMeta().GetLoadInfoVersion()}] = struct{}{}
					}
				}
			}
		}
	}
	for node := range resident {
		stats.ResidentNodes = append(stats.ResidentNodes, node)
	}
	sort.Slice(stats.ResidentNodes, func(i, j int) bool { return stats.ResidentNodes[i] < stats.ResidentNodes[j] })

	m.fillShardStats(stats)
	return stats
}

func viewPlacement(sm *CoordQueryViewStateMachine) *ViewPlacement {
	p := &ViewPlacement{Assignments: make(map[int64]int64), PartitionSizes: make(map[int64]map[int64]int64)}
	for _, node := range sm.View().GetQueryNode() {
		for _, part := range node.GetPartitions() {
			rows := p.PartitionSizes[part.GetPartitionId()]
			if rows == nil {
				rows = make(map[int64]int64)
				p.PartitionSizes[part.GetPartitionId()] = rows
			}
			for _, id := range part.GetSegmentIds() {
				p.Assignments[id] = node.GetNodeId()
				if sm.Ref() != nil {
					if stats, ok := sm.Ref().Stats(id); ok {
						rows[node.GetNodeId()] += stats.LogicalSize
						continue
					}
				}
				p.LostStats = append(p.LostStats, id)
			}
		}
	}
	return p
}

func viewNodeIDs(view *viewpb.QueryViewOfShard) []int64 {
	nodes := make([]int64, 0, len(view.GetQueryNode()))
	for _, node := range view.GetQueryNode() {
		nodes = append(nodes, node.GetNodeId())
	}
	return nodes
}

// fillShardStats attaches the complete published footprint of each placed segment, read
// lock-free from the retained DataViewRefs. Each version has its own segment
// membership and stats. Prefer the newest contributing view with known stats,
// falling back to older views for segments no longer in the latest version.
// Recovered versions may have no stats; preserve that distinction from zero.
func (m *ShardViewManager) fillShardStats(stats *ShardStats) {
	views := make([]*CoordQueryViewStateMachine, 0, len(m.views))
	for _, sm := range m.views {
		if _, contributes := segmentStateFromViewState(sm.State()); contributes && sm.Ref() != nil {
			views = append(views, sm)
		}
	}
	sort.Slice(views, func(i, j int) bool {
		return views[i].Version().GT(views[j].Version())
	})
	for segmentID, segment := range stats.Segments {
		for _, sm := range views {
			if segmentStats, ok := sm.Ref().Stats(segmentID); ok {
				segment.RowNum = segmentStats.RowNum
				segment.LogicalSize = segmentStats.LogicalSize
				segment.LostStats = false
				break
			}
		}
	}
}

func segmentStateFromViewState(state qviews.QueryViewState) (SegmentState, bool) {
	switch state {
	case qviews.QueryViewStatePreparing:
		return SegmentStatePreparing, true
	case qviews.QueryViewStateReady:
		return SegmentStatePreparing, true
	case qviews.QueryViewStateDown:
		return SegmentStateReady, true
	case qviews.QueryViewStateUp:
		return SegmentStateUp, true
	case qviews.QueryViewStateUnrecoverable:
		return SegmentStateUnrecoverable, true
	default:
		return 0, false
	}
}

// fillSegments merges placements from one view's QueryNode list into the
// segmentID-keyed map. When multiple views mention the same segment on the
// same node, the most reusable state wins: Up > Ready > Preparing >
// Unrecoverable.
func fillSegments(segments map[int64]*SegmentStats, queryNodes []*viewpb.QueryViewOfQueryNode, baseState SegmentState, readySegments map[int64][]int64) {
	for _, qn := range queryNodes {
		nodeID := qn.GetNodeId()
		readySet := segmentSet(readySegments[nodeID])
		for _, p := range qn.GetPartitions() {
			partID := p.GetPartitionId()
			for _, segID := range p.GetSegmentIds() {
				state := baseState
				if state != SegmentStateUp && readySet[segID] {
					state = SegmentStateReady
				}
				segment := segments[segID]
				if segment == nil {
					segment = &SegmentStats{
						LostStats:   true,
						SegmentID:   segID,
						PartitionID: partID,
						Nodes:       make(map[int64]SegmentState),
					}
					segments[segID] = segment
				}
				mergeSegmentState(segment, nodeID, state)
			}
		}
	}
}

func mergeSegmentState(segment *SegmentStats, nodeID int64, state SegmentState) {
	current, ok := segment.Nodes[nodeID]
	if !ok || state > current {
		segment.Nodes[nodeID] = state
	}
}

func segmentSet(segments []int64) map[int64]bool {
	if len(segments) == 0 {
		return nil
	}
	out := make(map[int64]bool, len(segments))
	for _, segment := range segments {
		out[segment] = true
	}
	return out
}

// AddPreparing adds a new view in Preparing state from a builder.
//
// The manager assigns the QueryVersion automatically:
//   - If the DataVersion matches existing views, QV = max(existing QV for same DV) + 1.
//   - Otherwise, QV = 1.
//
// Preemption replaces the previous Preparing or Ready, including recovery.
//
// Validation: The new DataVersion must not be lower than any existing view's DataVersion.
func (m *ShardViewManager) AddPreparing(ctx context.Context, builder *qviews.QueryViewAtCoordBuilder) error {
	return m.addPreparing(ctx, builder, nil, nil)
}

// AddPublishedRecovery changes placement of the latest view while the target
// schema's data is not ready. It preserves the exact data and load identities,
// and cannot run behind a newer view or bypass the DataVersion rollback check.
func (m *ShardViewManager) AddPublishedRecovery(ctx context.Context, builder *qviews.QueryViewAtCoordBuilder, source qviews.QueryViewVersion) error {
	return m.addPreparing(ctx, builder, &source, nil)
}

func (m *ShardViewManager) addPreparing(ctx context.Context, builder *qviews.QueryViewAtCoordBuilder, source *qviews.QueryViewVersion, preparation *Preparation) (retErr error) {
	timer := prepareDuration.Begin()
	defer timer.EndError(&retErr)
	newDV := builder.DataVersion()
	view := builder.Build()
	m.mu.Lock()
	err := m.validateManualPreparationLocked(view, source, preparation)
	if err != nil {
		m.releaseEmptyAfterFailedPrepareLocked()
		return err
	}
	m.mu.Unlock()

	// Get pins the exact version against GC, but may wait for collection I/O.
	// Keep both construction and acquisition outside the manager lock so node
	// callbacks, Stats and RequestRelease can continue while it waits.
	var ref qviews.DataViewRef
	if m.dataViewRefs != nil {
		pinTimer := preparePin.Begin()
		ref, err = m.dataViewRefs.Get(ctx, view.GetMeta().GetCollectionId(), newDV.IntoProto())
		if err == nil && ref == nil {
			err = merr.WrapErrServiceUnavailableMsg("DataView %s of collection %d is no longer available; replan the QueryView", newDV.String(), view.GetMeta().GetCollectionId())
		}
		pinTimer.End(err)
	}
	var releaseLoadInfo func()
	if err == nil && m.loadInfoRefs != nil {
		releaseLoadInfo, err = m.loadInfoRefs.AcquireLoadInfo(ctx, view.GetMeta().GetCollectionId(), view.GetMeta().GetLoadInfoVersion())
		if err != nil && ref != nil {
			ref.Deref()
			ref = nil
		}
	}
	lockTimer := prepareLock.Begin()
	m.mu.Lock()
	lockTimer.End(nil)
	holdTimer := prepareHold.Begin()
	if err != nil {
		holdTimer.End(nil)
		m.releaseEmptyAfterFailedPrepareLocked()
		return err
	}
	// The manager may have been retired, or a newer view accepted, during Get.
	// QueryVersion must also be assigned from the state observed after Get.
	err = m.validateManualPreparationLocked(view, source, preparation)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		holdTimer.End(nil)
		m.releaseEmptyAfterFailedPrepareLocked()
		if ref != nil {
			ref.Deref()
		}
		if releaseLoadInfo != nil {
			releaseLoadInfo()
		}
		return err
	}
	if source != nil {
		// Recover the latest placement without waiting for its failed nodes.
		m.prepareBackoff.notBefore = time.Time{}
	}
	qv := m.nextQueryVersion(newDV)
	builder.SetQueryVersion(qv)
	view.Meta.Version.QueryVersion = qv
	if source != nil {
		view.Meta.TransformStartAfterTimetick = m.views[*source].View().GetMeta().GetTransformStartAfterTimetick()
	}
	sm := NewCoordQueryViewStateMachineWithRef(view, ref)
	sm.releaseLoadInfo = releaseLoadInfo
	sm.preparation = preparation
	if preparation != nil {
		preparation.Version = sm.Version()
	}

	// All schemas and recovery share one preparation slot.
	for _, preparing := range m.views {
		if preparing.State() != qviews.QueryViewStatePreparing && preparing.State() != qviews.QueryViewStateReady {
			continue
		}
		// A delayed target has not registered sync callbacks yet. Node loss or
		// evacuation can therefore arrive as a replacement placement first.
		// Let a changed worker set proceed without the old placement's wait.
		if preparationNodesChanged(preparing, view) {
			m.prepareBackoff.notBefore = time.Time{}
		}
		key := m.keyForStateMachine(preparing)
		before := preparing.State()
		preparing.EnterUnrecoverable()
		qvobserve.Observe(ctx, qvobserve.CoordViewPreemptedEvent{
			ViewStateTransition: qvobserve.ViewStateTransition{
				CollectionID: m.collectionIDForStateMachine(preparing),
				View:         key,
				From:         before,
				To:           preparing.State(),
			},
			PreemptingDataVersion: newDV,
		})
		m.processStateMachine(preparing)
	}

	// Advance all Unrecoverable views (preempted or naturally failed) to
	// Dropping so their Dropped sync is batched with the new Preparing sync.
	m.views[sm.Version()] = sm
	m.advanceUnrecoverableToDropping()
	qvobserve.Observe(ctx, qvobserve.CoordViewCreatedEvent{CollectionID: m.collectionIDForStateMachine(sm), View: m.keyForStateMachine(sm), State: sm.State()})

	// Process: collect persist, sync, and post-persist effects.
	m.processStateMachine(sm)

	// Move all accumulated effects into one shard-scoped event.
	event := m.consumeDirtyEventLocked()
	m.publishStatsLocked()
	m.submitDirtyEvent(event)
	holdTimer.End(nil)
	m.mu.Unlock()
	return nil
}

// RequestRelease initiates teardown of all views in this shard.
//
// - Up views: transition to Down (normal teardown via SN confirmation).
// - Preparing/Ready views: force Unrecoverable → Dropping (abort immediately).
// - Down/Dropping views: already tearing down, no-op.
//
// An explicit release, or a failed initial Prepare leaving an empty manager,
// makes it eligible for registry removal. Resident views complete teardown
// asynchronously through callbacks.
func (m *ShardViewManager) RequestRelease(ctx context.Context) error {
	return m.RequestReleaseWithControl(ctx, nil)
}

// RequestReleaseWithControl adds explicit collection teardown policy without
// changing the ordinary balancer retirement contract.
func (m *ShardViewManager) RequestReleaseWithControl(ctx context.Context, control *viewpb.QueryViewControl) error {
	return m.requestRelease(ctx, control, nil)
}

// RequestReplicaRetirement keeps the old view until its replacement can serve
// the public read schema. The readiness predicate only reads published snapshots.
func (m *ShardViewManager) RequestReplicaRetirement(ctx context.Context, schema int32, ready func() bool) error {
	return m.requestRelease(ctx, nil, func() bool {
		return m.publishedSchema != nil && *m.publishedSchema == schema && ready()
	})
}

func (m *ShardViewManager) requestRelease(ctx context.Context, control *viewpb.QueryViewControl, allowed func() bool) (retErr error) {
	timer := releaseDuration.Begin()
	defer timer.EndError(&retErr)
	m.mu.Lock()
	if allowed != nil && !allowed() {
		m.mu.Unlock()
		return nil
	}
	m.releaseRequested = true

	for _, sm := range m.views {
		key, before := m.keyForStateMachine(sm), sm.State()
		changed := true
		switch before {
		case qviews.QueryViewStateUp, qviews.QueryViewStateDown:
			changed = sm.EnterDownWithControl(control)
		case qviews.QueryViewStatePreparing, qviews.QueryViewStateReady:
			sm.EnterUnrecoverable()
		default:
			continue
		}
		if changed {
			qvobserve.Observe(ctx, qvobserve.CoordViewReleaseRequestedEvent{
				ViewStateTransition: qvobserve.ViewStateTransition{
					CollectionID: m.collectionIDForStateMachine(sm), View: key, From: before, To: sm.State(),
				},
			})
		}
		m.processStateMachine(sm)
	}

	// Advance all Unrecoverable views (preempted or naturally failed) to Dropping.
	m.advanceUnrecoverableToDropping()

	event := m.consumeDirtyEventLocked()
	m.publishStatsLocked()
	m.submitDirtyEvent(event)
	empty, onEmpty := len(m.views) == 0, m.onReleasedEmpty
	m.mu.Unlock()
	if empty && onEmpty != nil {
		onEmpty(m.shardID, m)
	}
	return nil
}

// processStateMachine consumes pending I/O from a state machine and handles
// cascading effects (Up-then-Down, Unrecoverable→Dropping, Dropped removal).
// I/O is collected into pendingPersists/pendingSyncs for deferred event
// submission.
//
// Also maintains preparingView/upView pointers on state transitions.
//
// Must be called under m.mu.
func (m *ShardViewManager) processStateMachine(sm *CoordQueryViewStateMachine) {
	// 1. ConsumeFlush persist effect → collect into pending batch.
	flush := sm.ConsumeFlush()
	if flush.Persist != nil {
		m.pendingPersists = append(m.pendingPersists, flush.Persist)
	}

	// 2. ConsumeFlush sync effects → collect into pending batch.
	if len(flush.Sync) > 0 {
		m.pendingSyncs = append(m.pendingSyncs, syncEntry{sm: sm, views: flush.Sync})
	}

	// 3. Handle cascading effects based on current state.
	switch sm.State() {
	case qviews.QueryViewStatePreparing, qviews.QueryViewStateReady:
		m.refreshNewestPreparingLocked()

	case qviews.QueryViewStateUp:
		m.maybeUped = true
		if m.preparingView == sm {
			m.refreshNewestPreparingLocked()
		}
		if m.publishedSchema != nil && sm.View().GetMeta().GetSchemaVersion() < *m.publishedSchema {
			sm.EnterDown()
			m.processStateMachine(sm)
			return
		}
		sm.completePreparation(nil)
		m.prepareBackoff.onUp(sm.Version())
		m.downOlderUpView(sm)
		m.refreshNewestUpLocked()
		m.advanceUnrecoverableToDropping()

	case qviews.QueryViewStateDown:
		sm.failPreparation("manual view retired before becoming serving")
		if m.upView == sm {
			m.refreshNewestUpLocked()
		}

	case qviews.QueryViewStateUnrecoverable:
		sm.failPreparation("manual view became unrecoverable")
		if m.preparingView == sm {
			m.refreshNewestPreparingLocked()
		}
		if m.upView == sm {
			m.refreshNewestUpLocked()
		}
		// A late failure must not strand an explicitly released view.
		// Loaded shards retain Unrecoverable views until AddPreparing can
		// batch their cleanup with the replacement.
		if m.releaseRequested {
			m.advanceUnrecoverableToDropping()
		}

	case qviews.QueryViewStateDropping:

	case qviews.QueryViewStateDropped:
		if !m.hasPendingRemoval(sm) {
			m.pendingRemovals = append(m.pendingRemovals, sm)
		}

	default:
	}
}

// advanceUnrecoverableToDropping advances all Unrecoverable views to Dropping.
// This batches the Dropped sync with whatever operation triggered it
// (AddPreparing or RequestRelease), reducing the number of sync round-trips.
//
// Must be called under m.mu.
func (m *ShardViewManager) advanceUnrecoverableToDropping() {
	latest := m.latestViewLocked()
	for _, sm := range m.views {
		if sm.State() == qviews.QueryViewStateUnrecoverable {
			// Keep the latest failed version until its replacement is registered.
			// A delayed Up report for an older view must not discard this base.
			if !m.releaseRequested && sm == latest {
				continue
			}
			key := m.keyForStateMachine(sm)
			before := sm.State()
			sm.EnterDropping()
			qvobserve.Observe(m.ctx, qvobserve.CoordViewAdvancedFromUnrecoverableEvent{
				ViewStateTransition: qvobserve.ViewStateTransition{
					CollectionID: m.collectionIDForStateMachine(sm),
					View:         key,
					From:         before,
					To:           sm.State(),
				},
			})
			m.processStateMachine(sm)
		}
	}
}

// downOlderUpView replaces only the Up view of the same schema. Target
// preparation must not remove the public schema's last serving view.
func (m *ShardViewManager) downOlderUpView(newUp *CoordQueryViewStateMachine) {
	for _, old := range m.views {
		if old == newUp || old.State() != qviews.QueryViewStateUp ||
			old.View().GetMeta().GetSchemaVersion() != newUp.View().GetMeta().GetSchemaVersion() {
			continue
		}
		// Recovery and delayed node reports can reach this path out of order.
		retiring, replacement := old, newUp
		if old.Version().GT(newUp.Version()) {
			retiring, replacement = newUp, old
		}
		key, before := m.keyForStateMachine(retiring), retiring.State()
		retiring.EnterDown()
		qvobserve.Observe(m.ctx, qvobserve.CoordViewHandoffToNewUpEvent{
			ViewStateTransition: qvobserve.ViewStateTransition{
				CollectionID: m.collectionIDForStateMachine(retiring), View: key, From: before, To: retiring.State(),
			},
			NewUpView: m.keyForStateMachine(replacement),
		})
		m.processStateMachine(retiring)
		if retiring == newUp {
			return
		}
	}
}

func (m *ShardViewManager) refreshNewestUpLocked() {
	m.upView = nil
	for _, sm := range m.views {
		if sm.State() == qviews.QueryViewStateUp && (m.upView == nil || sm.Version().GT(m.upView.Version())) {
			m.upView = sm
		}
	}
}

// PublishSchema retires prior read generations after RootCoord has durably
// published this version. Replays cannot regress the publication fence.
func (m *ShardViewManager) PublishSchema(version int32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.publishedSchema != nil && version < *m.publishedSchema {
		return
	}
	m.publishedSchema = &version
	for _, sm := range m.views {
		if sm.View().GetMeta().GetSchemaVersion() < version {
			switch sm.State() {
			case qviews.QueryViewStateUp:
				sm.EnterDown()
				m.processStateMachine(sm)
			case qviews.QueryViewStatePreparing, qviews.QueryViewStateReady:
				sm.EnterUnrecoverable()
				m.processStateMachine(sm)
			}
		}
	}
	m.refreshNewestUpLocked()
	m.advanceUnrecoverableToDropping()
	event := m.consumeDirtyEventLocked()
	m.publishStatsLocked()
	m.submitDirtyEvent(event)
}

// consumeDirtyEventLocked moves the current operation's accumulated effects
// into an immutable shard event. Cross-shard merging and batch execution belong
// to DirtyViewFlushScheduler.
func (m *ShardViewManager) consumeDirtyEventLocked() dirtyViewEvent {
	event := dirtyViewEvent{
		shardID:  m.shardID,
		persists: m.pendingPersists,
	}
	if !m.releaseRequested && m.preparingView != nil {
		event.notBefore = m.prepareBackoff.notBefore
	}
	for _, entry := range m.pendingSyncs {
		version := entry.sm.Version()
		for _, view := range entry.views {
			var onQueryNodeLost func(qviews.QueryNode)
			if _, ok := view.WorkNode().(qviews.QueryNode); ok {
				onQueryNodeLost = m.makeOnQueryNodeLost(version)
			}
			event.syncs = append(event.syncs, syncer.SyncView{
				View:            view,
				OnSyncResponse:  m.makeOnSyncResponse(version, view),
				OnQueryNodeLost: onQueryNodeLost,
			})
		}
	}
	for _, sm := range m.pendingRemovals {
		target := sm
		event.afterPersist = append(event.afterPersist, func() {
			m.finalizeRemoval(target)
		})
	}
	m.pendingPersists = nil
	m.pendingSyncs = nil
	m.pendingRemovals = nil
	return event
}

// makeOnSyncResponse creates a callback that processes node responses for a view sync.
//
// The callback acquires m.mu, calls sm.OnNodeStateReported, calls processStateMachine.
// Returns true when this node has completed the sync represented by target.
func (m *ShardViewManager) makeOnSyncResponse(version qviews.QueryViewVersion, target qviews.QueryViewAtWorkNode) func(resp qviews.QueryViewAtWorkNode) bool {
	return func(resp qviews.QueryViewAtWorkNode) bool {
		timer := reportDuration.Begin()
		defer timer.End(nil)
		m.mu.Lock()

		sm, ok := m.views[version]
		if !ok || m.closed {
			m.mu.Unlock()
			return true // view already removed, stop tracking
		}

		before := sm.State()
		resourceProgress := sm.reportMakesProgress(resp)
		sm.OnNodeStateReported(resp)
		if (before == qviews.QueryViewStatePreparing || before == qviews.QueryViewStateReady) &&
			sm.State() == qviews.QueryViewStateUnrecoverable {
			m.prepareBackoff.onFailure(version, time.Now())
		}
		qvobserve.Observe(m.ctx, qvobserve.CoordViewReportAppliedEvent{
			ViewStateTransition: qvobserve.ViewStateTransition{
				CollectionID: m.collectionIDForStateMachine(sm),
				View:         m.keyForStateMachine(sm),
				From:         before,
				To:           sm.State(),
			},
			Node:                 target.WorkNode(),
			ReportedState:        resp.State(),
			ResourceReadyPercent: resourceReadyPercent(resp),
			ResourceProgress:     resourceProgress,
		})
		m.processStateMachine(sm)
		event := m.consumeDirtyEventLocked()
		m.publishStatsLocked()

		_, exists := m.views[version]
		completed := !exists || syncResponseCompletesTarget(target.State(), resp.State())
		m.submitDirtyEvent(event)
		m.mu.Unlock()
		return completed
	}
}

func syncResponseCompletesTarget(target, reported qviews.QueryViewState) bool {
	if reported == qviews.QueryViewStateUnrecoverable {
		return true
	}

	switch target {
	case qviews.QueryViewStatePreparing:
		return reported == qviews.QueryViewStateReady || reported == qviews.QueryViewStateUp
	case qviews.QueryViewStateUp:
		return reported == qviews.QueryViewStateUp
	case qviews.QueryViewStateDown:
		return reported == qviews.QueryViewStateDown || reported == qviews.QueryViewStateDropped
	case qviews.QueryViewStateDropped:
		return reported == qviews.QueryViewStateDropped
	default:
		return false
	}
}

func (m *ShardViewManager) makeOnQueryNodeLost(version qviews.QueryViewVersion) func(qviews.QueryNode) {
	return func(node qviews.QueryNode) {
		m.mu.Lock()

		sm, ok := m.views[version]
		if !ok || m.closed {
			m.mu.Unlock()
			return // view already removed
		}

		key := m.keyForStateMachine(sm)
		before := sm.State()
		qvobserve.Observe(m.ctx, qvobserve.CoordQueryNodeLostDetectedEvent{Node: node})
		sm.OnQueryNodeLost(node)
		preparingOnLostNode := false
		if m.preparingView != nil {
			_, preparingOnLostNode = m.preparingView.qnStates[node.ID]
		}
		if preparingOnLostNode || (before != sm.State() && sm.State() == qviews.QueryViewStateUnrecoverable) {
			// A failed node requires immediate placement recovery. Preserve the
			// failure history, but do not wait on the previous placement's delay.
			m.prepareBackoff.notBefore = time.Time{}
		}
		qvobserve.Observe(m.ctx, qvobserve.CoordViewQueryNodeLostAppliedEvent{
			ViewStateTransition: qvobserve.ViewStateTransition{
				CollectionID: m.collectionIDForStateMachine(sm),
				View:         key,
				From:         before,
				To:           sm.State(),
			},
			Node: node,
		})
		m.processStateMachine(sm)
		event := m.consumeDirtyEventLocked()
		m.publishStatsLocked()
		m.submitDirtyEvent(event)
		m.mu.Unlock()
	}
}

func (m *ShardViewManager) submitDirtyEvent(event dirtyViewEvent) {
	if !event.empty() {
		m.eventSubmitter.Submit(event)
	}
}

func (m *ShardViewManager) publishStatsLocked() {
	timer := publishStatsDuration.Begin()
	defer timer.End(nil)
	if m.observe != nil {
		m.observe(m.shardID, m, m.statsLocked())
	}
}

// removeView removes the state machine from the views map and clears any
// fast pointers that reference it.
//
// Must be called under m.mu.
func (m *ShardViewManager) removeView(target *CoordQueryViewStateMachine) {
	if m.preparingView == target {
		m.preparingView = nil
	}
	if m.upView == target {
		m.upView = nil
	}
	delete(m.views, target.Version())
}

// finalizeRemoval releases a DataView reference only after the corresponding
// Dropped QueryView state has been persisted by DirtyViewFlushScheduler.
func (m *ShardViewManager) finalizeRemoval(target *CoordQueryViewStateMachine) {
	m.mu.Lock()
	if m.views[target.Version()] != target {
		m.mu.Unlock()
		return
	}
	m.removeView(target)
	ref := target.takeRef()
	releaseLoadInfo := target.takeLoadInfoRef()
	m.publishStatsLocked()
	empty := m.releaseRequested && len(m.views) == 0
	onEmpty := m.onReleasedEmpty
	m.mu.Unlock()

	if releaseLoadInfo != nil {
		releaseLoadInfo()
	}
	if empty && onEmpty != nil {
		onEmpty(m.shardID, m)
	}
	if ref != nil {
		ref.Deref()
	}
}

func (m *ShardViewManager) hasPendingRemoval(target *CoordQueryViewStateMachine) bool {
	for _, sm := range m.pendingRemovals {
		if sm == target {
			return true
		}
	}
	return false
}

func (m *ShardViewManager) prepareTerminalRecovery(sm *CoordQueryViewStateMachine) {
	switch sm.State() {
	case qviews.QueryViewStatePreparing, qviews.QueryViewStateReady:
		sm.EnterUnrecoverable()
	case qviews.QueryViewStateUp:
		sm.EnterDown()
	}
}

// validateDataVersionLocked checks that the new DataVersion is not lower than
// any existing view's DataVersion.
//
// Must be called under m.mu.
func (m *ShardViewManager) validateDataVersionLocked(newDV qviews.DataVersion) error {
	for _, sm := range m.views {
		if sm.Version().DataVersion.GT(newDV) {
			return errDataVersionRollback
		}
	}
	return nil
}

// validatePreparingLocked must be checked again after an unlocked acquisition.
func (m *ShardViewManager) validatePreparingLocked(newDV qviews.DataVersion) error {
	if m.releaseRequested || m.closed {
		return merr.WrapErrServiceUnavailableMsg("shard %s is being released; retry with its current manager", m.shardID.String())
	}
	return m.validateDataVersionLocked(newDV)
}

// nextQueryVersion computes the next QueryVersion for a given DataVersion.
// Returns max(QV for views with same DV) + 1, or 1 if no matching DV exists.
//
// Must be called under m.mu.
func (m *ShardViewManager) nextQueryVersion(newDV qviews.DataVersion) int64 {
	var maxQV int64
	for _, sm := range m.views {
		v := sm.Version()
		if v.DataVersion.EQ(newDV) && v.QueryVersion > maxQV {
			maxQV = v.QueryVersion
		}
	}
	return maxQV + 1
}

func (m *ShardViewManager) keyForStateMachine(sm *CoordQueryViewStateMachine) qviews.QueryViewKey {
	return qviews.QueryViewKey{
		ShardID:          m.shardID,
		QueryViewVersion: sm.Version(),
	}
}

func (m *ShardViewManager) collectionIDForStateMachine(sm *CoordQueryViewStateMachine) int64 {
	return sm.View().GetMeta().GetCollectionId()
}

func resourceReadyPercent(report qviews.QueryViewAtWorkNode) int64 {
	if _, ok := report.WorkNode().(qviews.StreamingNode); !ok {
		return 0
	}
	switch report.State() {
	case qviews.QueryViewStateReady, qviews.QueryViewStateUp, qviews.QueryViewStateDown, qviews.QueryViewStateDropped:
		return 100
	default:
		return 0
	}
}

// releaseEmptyAfterFailedPrepareLocked retires an unpublished empty manager.
// It consumes m.mu; a manager with existing views remains usable on retry.
func (m *ShardViewManager) releaseEmptyAfterFailedPrepareLocked() {
	empty := len(m.views) == 0
	if empty {
		m.releaseRequested = true
	}
	onEmpty := m.onReleasedEmpty
	m.mu.Unlock()
	if empty && onEmpty != nil {
		onEmpty(m.shardID, m)
	}
}

// activeViewPartitionCheck returns the distinct non-zero LoadInfoVersions of
// views on this shard whose StreamingNode serving has not yet been confirmed
// stopped, and reports whether any legacy version-0 such view directly
// references any partition in partitionIDs. Callers resolve version partition
// membership after m.mu is released to avoid lock nesting with LoadConfigStore.
//
// A view is excluded only when:
//   - it has reached Dropped (all nodes, including SN, confirmed Dropped), or
//   - it is Down or Dropping AND StreamingNode has already confirmed Down or
//     Dropped (sm.snConfirmedStopped, reset to false on Coord recovery).
//
// When limitVersion is true, non-zero LoadInfoVersions >= beforeVersion are
// ignored so ReleasePartitions waiting on targetVersion cannot be blocked by a
// subsequent LoadPartitions publishing a higher LoadInfoVersion.
func (m *ShardViewManager) activeViewPartitionCheck(partitionIDs []int64, beforeVersion uint64, limitVersion bool) (versions []uint64, legacyMatch bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, sm := range m.views {
		switch sm.State() {
		case qviews.QueryViewStateDropped:
			continue
		case qviews.QueryViewStateDown, qviews.QueryViewStateDropping:
			if sm.snConfirmedStopped {
				continue
			}
		case qviews.QueryViewStatePreparing, qviews.QueryViewStateReady, qviews.QueryViewStateUp, qviews.QueryViewStateUnrecoverable:
		default:
			continue
		}
		version := sm.View().GetMeta().GetLoadInfoVersion()
		if limitVersion && version != 0 && version >= beforeVersion {
			continue
		}
		if version != 0 {
			if !slices.Contains(versions, version) {
				versions = append(versions, version)
			}
			continue
		}
		for _, node := range sm.View().GetQueryNode() {
			for _, part := range node.GetPartitions() {
				if slices.Contains(partitionIDs, part.GetPartitionId()) {
					return versions, true
				}
			}
		}
	}
	return versions, false
}

type preemptDownCandidate struct {
	version         qviews.QueryViewVersion
	loadInfoVersion uint64
	legacyMatch     bool
}

// collectPreemptableDownCandidates returns already-Down views on this shard
// that have not yet received SN stop confirmation or PreemptServingLease
// control and whose LoadInfoVersion precedes beforeVersion (or is legacy 0).
func (m *ShardViewManager) collectPreemptableDownCandidates(partitionIDs []int64, beforeVersion uint64) []preemptDownCandidate {
	m.mu.Lock()
	defer m.mu.Unlock()

	var candidates []preemptDownCandidate
	for ver, sm := range m.views {
		if sm.State() != qviews.QueryViewStateDown || sm.snConfirmedStopped {
			continue
		}
		meta := sm.View().GetMeta()
		if meta.GetControl().GetPreemptServingLease() {
			continue
		}
		loadVer := meta.GetLoadInfoVersion()
		if loadVer != 0 && loadVer >= beforeVersion {
			continue
		}
		if loadVer != 0 {
			candidates = append(candidates, preemptDownCandidate{version: ver, loadInfoVersion: loadVer})
			continue
		}
		matched := false
		for _, node := range sm.View().GetQueryNode() {
			for _, part := range node.GetPartitions() {
				if slices.Contains(partitionIDs, part.GetPartitionId()) {
					matched = true
					break
				}
			}
			if matched {
				break
			}
		}
		if matched {
			candidates = append(candidates, preemptDownCandidate{version: ver, legacyMatch: true})
		}
	}
	return candidates
}

// preemptDownViews strengthens already-Down views with PreemptServingLease so
// StreamingNode bypasses timed LeaseDuration retention while still draining
// active queryRefs.
func (m *ShardViewManager) preemptDownViews(ctx context.Context, targets []qviews.QueryViewVersion) {
	if len(targets) == 0 {
		return
	}
	control := &viewpb.QueryViewControl{PreemptServingLease: true}
	m.mu.Lock()
	changed := false
	for _, ver := range targets {
		sm, ok := m.views[ver]
		if !ok || sm.State() != qviews.QueryViewStateDown || sm.snConfirmedStopped {
			continue
		}
		key, before := m.keyForStateMachine(sm), sm.State()
		if !sm.EnterDownWithControl(control) {
			continue
		}
		changed = true
		qvobserve.Observe(ctx, qvobserve.CoordViewReleaseRequestedEvent{
			ViewStateTransition: qvobserve.ViewStateTransition{
				CollectionID: m.collectionIDForStateMachine(sm), View: key, From: before, To: sm.State(),
			},
		})
		m.processStateMachine(sm)
	}
	if changed {
		event := m.consumeDirtyEventLocked()
		m.publishStatsLocked()
		m.submitDirtyEvent(event)
	}
	m.mu.Unlock()
}

// abortRecovery prevents late sync callbacks from touching a failed instance.
func (m *ShardViewManager) abortRecovery() {
	m.mu.Lock()
	m.closed = true
	refs := make([]qviews.DataViewRef, 0, len(m.views))
	loadRefs := make([]func(), 0, len(m.views))
	for _, sm := range m.views {
		if release := sm.takeLoadInfoRef(); release != nil {
			loadRefs = append(loadRefs, release)
		}
		sm.failPreparation("shard manager closed")
		if ref := sm.takeRef(); ref != nil {
			refs = append(refs, ref)
		}
	}
	m.mu.Unlock()
	for _, release := range loadRefs {
		release()
	}
	for _, ref := range refs {
		ref.Deref()
	}
}

var (
	prepareHold     = stage.New("coord", "apply", "shard_lock_hold")
	releaseDuration = stage.New("coord", "apply", "release")
)
