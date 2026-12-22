package coordview

import (
	"context"
	"sync"

	"golang.org/x/exp/maps"

	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	qvobserve "github.com/milvus-io/milvus/internal/views/qviews/observe"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// ShardViewRegistry owns the lifecycle of every ShardViewManager on this Coord
// and exposes the immutable per-shard stats snapshot consumed by Balancer.
//
// The registry does not interpret views itself; it is a thin container around
// per-shard ShardViewManagers. Each manager holds its own mutex, so per-shard
// operations (AddPreparing, Stats) can run concurrently with registry lookups.
//
// All methods are safe for concurrent use.
type ShardViewRegistry struct {
	mu             sync.RWMutex
	ctx            context.Context
	flushScheduler *DirtyViewFlushScheduler
	dataViewRefs   DataViewRefProvider
	loadInfoRefs   LoadInfoRefProvider

	version  uint64
	shards   map[qviews.ShardID]*ShardViewManager
	stats    map[qviews.ShardID]*ShardStats
	snapshot *ShardViewSnapshot

	// Reverse indexes cover resident shards. The collection index changes with
	// shard lifecycle, while the node index tracks current Stats placements.
	collectionShards  map[int64]map[qviews.ShardID]struct{}
	publishedSchemas  map[int64]int32
	publishingSchemas map[int64]chan struct{}
	nodeShards        map[int64]map[qviews.ShardID]struct{}

	statsObservers        []func(qviews.ShardID, *ShardStats)
	publicationListeners  map[uint64]ShardPublicationListener
	shardRemovalListeners map[int64]map[uint64]func()
	nextListener          uint64
}

// RecoverShardViewRegistry retains the original standalone registry API.
// DataView-backed runtimes must use RecoverShardViewRegistryWithDataViews before
// enabling DataView GC; the standalone form does not own DataView references.
func RecoverShardViewRegistry(ctx context.Context, catalog queryview.QueryViewCatalog, s syncer.ReliableSyncer) (*ShardViewRegistry, error) {
	return recoverShardViewRegistry(ctx, catalog, s, nil)
}

// RecoverShardViewRegistryWithDataViews rebuilds exact-version references before
// publishing recovered views. A provider is required even for an empty registry.
func RecoverShardViewRegistryWithDataViews(ctx context.Context, catalog queryview.QueryViewCatalog, s syncer.ReliableSyncer, dataViewRefs DataViewRefProvider, loadInfoRefs ...LoadInfoRefProvider) (*ShardViewRegistry, error) {
	if dataViewRefs == nil {
		return nil, merr.WrapErrServiceInternalMsg("DataView-backed registry requires a reference provider")
	}
	return recoverShardViewRegistry(ctx, catalog, s, dataViewRefs, loadInfoRefs...)
}

func recoverShardViewRegistry(ctx context.Context, catalog queryview.QueryViewCatalog, s syncer.ReliableSyncer, dataViewRefs DataViewRefProvider, loadInfoRefs ...LoadInfoRefProvider) (*ShardViewRegistry, error) {
	views, err := catalog.ListQueryViews(ctx)
	if err != nil {
		return nil, err
	}

	byShardID := make(map[qviews.ShardID][]*viewpb.QueryViewOfShard)
	for _, v := range views {
		sid := qviews.ShardID{
			ReplicaID: v.GetMeta().GetReplicaId(),
			VChannel:  v.GetMeta().GetVchannel(),
		}
		byShardID[sid] = append(byShardID[sid], v)
	}

	flushScheduler := newDirtyViewFlushScheduler(
		catalog,
		s,
		paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt(),
		nodescheduler.Get(),
	)
	batch := flushScheduler.Begin()
	shards := make(map[qviews.ShardID]*ShardViewManager, len(byShardID))
	for sid, recovered := range byShardID {
		var manager *ShardViewManager
		if dataViewRefs == nil {
			manager = newShardViewManager(ctx, sid, flushScheduler, recovered, nil, loadInfoRefs...)
		} else {
			manager, err = RecoverShardViewManager(ctx, sid, flushScheduler, dataViewRefs, recovered, loadInfoRefs...)
		}
		if err != nil {
			flushScheduler.Close()
			for _, recoveredManager := range shards {
				recoveredManager.abortRecovery()
			}
			return nil, err
		}
		shards[sid] = manager
	}

	registry := &ShardViewRegistry{
		ctx:              ctx,
		flushScheduler:   flushScheduler,
		dataViewRefs:     dataViewRefs,
		version:          1,
		shards:           shards,
		stats:            make(map[qviews.ShardID]*ShardStats, len(shards)),
		collectionShards: make(map[int64]map[qviews.ShardID]struct{}),
		nodeShards:       make(map[int64]map[qviews.ShardID]struct{}),
	}
	if len(loadInfoRefs) > 0 {
		registry.loadInfoRefs = loadInfoRefs[0]
	}
	for sid, mgr := range shards {
		stats := mgr.Stats()
		registry.stats[sid] = stats
		registry.addCollectionShardLocked(sid)
		registry.addNodeShardsLocked(sid, stats)
		mgr.SetStatsObserver(registry.onShardStatsChanged)
		mgr.setOnReleasedEmpty(registry.removeReleasedManager)
	}
	// Recovery sync callbacks may update manager stats immediately. Install all
	// observers and indexes before releasing the held recovery events so those
	// updates cannot be lost between the initial Stats call and observer setup.
	batch.Commit()
	if err := flushScheduler.Flush(ctx); err != nil {
		flushScheduler.Close()
		for _, manager := range shards {
			manager.abortRecovery()
		}
		return nil, err
	}
	return registry, nil
}

var registryEnsure = stage.New("coord", "apply", "ensure")

// Ensure returns the ShardViewManager for shardID, creating a fresh one if
// none exists. Safe to call repeatedly.
func (r *ShardViewRegistry) Ensure(shardID qviews.ShardID) *ShardViewManager {
	return r.EnsureIf(shardID, nil)
}

// EnsureIf checks the immutable desired load snapshot under the same lock that
// orders registration against the release caller's resident snapshot. The
// predicate must not take a publisher lock or call back into the registry.
func (r *ShardViewRegistry) EnsureIf(shardID qviews.ShardID, current func() bool) *ShardViewManager {
	timer := registryEnsure.Begin()
	defer timer.End(nil)
	// Fast path: already present.
	r.mu.RLock()
	if mgr, ok := r.shards[shardID]; ok {
		if current != nil && !current() {
			mgr = nil
		}
		r.mu.RUnlock()
		return mgr
	}
	r.mu.RUnlock()

	mgr := newShardViewManager(r.ctx, shardID, r.flushScheduler, nil, r.dataViewRefs, r.loadInfoRefs)
	mgr.SetStatsObserver(r.onShardStatsChanged)
	mgr.setOnReleasedEmpty(r.removeReleasedManager)
	stats := emptyShardStats()

	r.mu.Lock()
	if current != nil && !current() {
		r.mu.Unlock()
		return nil
	}
	// Re-check under the write lock.
	if mgr, ok := r.shards[shardID]; ok {
		r.mu.Unlock()
		return mgr
	}
	_, collectionID, _, _ := funcutil.ParseVChannel(shardID.VChannel)
	if version, ok := r.publishedSchemas[collectionID]; ok {
		mgr.publishedSchema = &version
		stats.PublishedSchema = mgr.publishedSchema
	}
	r.shards[shardID] = mgr
	r.stats[shardID] = stats
	r.addCollectionShardLocked(shardID)
	r.publishShardLocked(shardID, stats)
	r.version++
	r.mu.Unlock()
	return mgr
}

func (r *ShardViewRegistry) Close() {
	if r == nil || r.flushScheduler == nil {
		return
	}
	r.flushScheduler.Close()
	r.mu.RLock()
	managers := make([]*ShardViewManager, 0, len(r.shards))
	for _, manager := range r.shards {
		managers = append(managers, manager)
	}
	r.mu.RUnlock()
	for _, manager := range managers {
		manager.mu.Lock()
		manager.closed = true
		for _, sm := range manager.views {
			sm.failPreparation("shard registry closed")
			qvobserve.CancelView("coord", manager.keyForStateMachine(sm))
		}
		manager.mu.Unlock()
	}
}

// Begin opens an explicit cross-shard QueryView flush batch. Existing flush
// tasks continue running; events emitted before the returned token is committed
// are held and dispatched together as disjoint ShardID-lane tasks.
func (r *ShardViewRegistry) Begin() DirtyViewBatch {
	return r.flushScheduler.Begin()
}

// Get returns the ShardViewManager for shardID, or nil if absent.
func (r *ShardViewRegistry) Get(shardID qviews.ShardID) *ShardViewManager {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.shards[shardID]
}

// removeReleasedManager reclaims a released manager after its last QueryView has
// completed durable removal. The manager owns the release and emptiness
// preconditions; the registry only verifies that it still owns this instance.
func (r *ShardViewRegistry) removeReleasedManager(shardID qviews.ShardID, manager *ShardViewManager) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.shards[shardID] != manager {
		return
	}
	r.removeNodeShardsLocked(shardID, r.stats[shardID])
	collectionID, ok := r.removeCollectionShardLocked(shardID)
	delete(r.stats, shardID)
	delete(r.shards, shardID)
	r.publishShardLocked(shardID, nil)
	r.version++
	if ok {
		for _, listener := range r.shardRemovalListeners[collectionID] {
			listener()
		}
	}
}

// Snapshot returns the current resident immutable shard-view snapshot. It
// refreshes the resident snapshot lazily when the live version has advanced.
func (r *ShardViewRegistry) Snapshot() *ShardViewSnapshot {
	r.mu.RLock()
	snapshot := r.snapshot
	if snapshot != nil && snapshot.Version() == r.version {
		r.mu.RUnlock()
		return snapshot
	}
	r.mu.RUnlock()

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.snapshot == nil || r.snapshot.Version() != r.version {
		r.publishSnapshotLocked()
	}
	return r.snapshot
}

// SnapshotForShards returns an immutable snapshot containing only the
// requested resident shards. It does not refresh the cached full snapshot.
func (r *ShardViewRegistry) SnapshotForShards(shardIDs []qviews.ShardID) *ShardViewSnapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()

	stats := make(map[qviews.ShardID]*ShardStats, len(shardIDs))
	for _, shardID := range shardIDs {
		if shardStats, ok := r.stats[shardID]; ok {
			stats[shardID] = shardStats
		}
	}
	return &ShardViewSnapshot{
		version: r.version,
		stats:   stats,
	}
}

// SnapshotForCollection reads the resident shard set and its immutable stats
// under the same lock, including shards added while the collection is loading.
func (r *ShardViewRegistry) SnapshotForCollection(collectionID int64) *ShardViewSnapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()

	stats := make(map[qviews.ShardID]*ShardStats, len(r.collectionShards[collectionID]))
	for shardID := range r.collectionShards[collectionID] {
		stats[shardID] = r.stats[shardID]
	}
	return &ShardViewSnapshot{version: r.version, stats: stats}
}

// CollectionIDs returns collections with resident shard managers, including
// released collections whose views have not finished cleanup.
func (r *ShardViewRegistry) CollectionIDs() []int64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return maps.Keys(r.collectionShards)
}

// LoadedSegmentsOnNode returns distinct segments confirmed ready by QueryView
// reports, including retained Down views. Preparing targets are not loaded
// facts; Dropping views are no longer advertised as available resources.
func (r *ShardViewRegistry) LoadedSegmentsOnNode(nodeID int64) []int64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	segments := make(map[int64]struct{})
	for shardID := range r.nodeShards[nodeID] {
		for id, segment := range r.stats[shardID].Segments {
			if segment.Nodes[nodeID] >= SegmentStateReady {
				segments[id] = struct{}{}
			}
		}
	}
	return maps.Keys(segments)
}

// CollectionShards returns the resident shards belonging to collectionID.
func (r *ShardViewRegistry) CollectionShards(collectionID int64) []qviews.ShardID {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return maps.Keys(r.collectionShards[collectionID])
}

// HasCollectionShards checks final removal without copying the remaining shard IDs.
func (r *ShardViewRegistry) HasCollectionShards(collectionID int64) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.collectionShards[collectionID]) != 0
}

// HasActiveViewForPartition reports whether any resident shard of collectionID
// still has a QueryView whose StreamingNode serving has not been confirmed
// stopped and that covers partitionID. Preparing, Ready, Up, and Unrecoverable
// views always count as active; Down and Dropping views are excluded only once
// StreamingNode has confirmed Down or Dropped.
func (r *ShardViewRegistry) HasActiveViewForPartition(collectionID, partitionID int64, versionContainsPartition func(version uint64) bool) bool {
	return r.hasActiveViewForPartitions(collectionID, []int64{partitionID}, 0, false, versionContainsPartition)
}

// HasActiveViewForPartitionsBeforeVersion reports whether any resident shard of
// collectionID still has a QueryView with LoadInfoVersion < beforeLoadInfoVersion
// (or legacy version 0) whose StreamingNode serving has not been confirmed
// stopped and that covers any partition in partitionIDs.
func (r *ShardViewRegistry) HasActiveViewForPartitionsBeforeVersion(
	collectionID int64,
	beforeLoadInfoVersion uint64,
	partitionIDs []int64,
	versionContainsAnyPartition func(version uint64) bool,
) bool {
	if len(partitionIDs) == 0 {
		return false
	}
	return r.hasActiveViewForPartitions(collectionID, partitionIDs, beforeLoadInfoVersion, true, versionContainsAnyPartition)
}

func (r *ShardViewRegistry) hasActiveViewForPartitions(
	collectionID int64,
	partitionIDs []int64,
	beforeLoadInfoVersion uint64,
	limitVersion bool,
	versionMatches func(version uint64) bool,
) bool {
	managers := r.snapshotCollectionManagers(collectionID)
	var checked map[uint64]bool
	for _, mgr := range managers {
		versions, legacyMatch := mgr.activeViewPartitionCheck(partitionIDs, beforeLoadInfoVersion, limitVersion)
		if legacyMatch {
			return true
		}
		if versionMatches == nil {
			continue
		}
		for _, version := range versions {
			if checked == nil {
				checked = make(map[uint64]bool, len(versions))
			}
			if _, seen := checked[version]; seen {
				continue
			}
			if versionMatches(version) {
				return true
			}
			checked[version] = false
		}
	}
	return false
}

// PreemptDownViewsForPartitionsBeforeVersion strengthens already-Down views on
// collectionID with LoadInfoVersion < beforeLoadInfoVersion (or legacy 0) that
// cover any partition in partitionIDs with PreemptServingLease so StreamingNode
// finishes Down promptly without waiting out LeaseDuration.
func (r *ShardViewRegistry) PreemptDownViewsForPartitionsBeforeVersion(
	ctx context.Context,
	collectionID int64,
	beforeLoadInfoVersion uint64,
	partitionIDs []int64,
	versionContainsAnyPartition func(version uint64) bool,
) {
	if len(partitionIDs) == 0 {
		return
	}
	managers := r.snapshotCollectionManagers(collectionID)
	var checked map[uint64]bool
	for _, mgr := range managers {
		candidates := mgr.collectPreemptableDownCandidates(partitionIDs, beforeLoadInfoVersion)
		if len(candidates) == 0 {
			continue
		}
		var targets []qviews.QueryViewVersion
		for _, cand := range candidates {
			if cand.legacyMatch {
				targets = append(targets, cand.version)
				continue
			}
			if versionContainsAnyPartition == nil {
				continue
			}
			if checked == nil {
				checked = make(map[uint64]bool, len(candidates))
			}
			matched, seen := checked[cand.loadInfoVersion]
			if !seen {
				matched = versionContainsAnyPartition(cand.loadInfoVersion)
				checked[cand.loadInfoVersion] = matched
			}
			if matched {
				targets = append(targets, cand.version)
			}
		}
		if len(targets) > 0 {
			mgr.preemptDownViews(ctx, targets)
		}
	}
}

func (r *ShardViewRegistry) snapshotCollectionManagers(collectionID int64) []*ShardViewManager {
	r.mu.RLock()
	managers := make([]*ShardViewManager, 0, len(r.collectionShards[collectionID]))
	for shardID := range r.collectionShards[collectionID] {
		if mgr := r.shards[shardID]; mgr != nil {
			managers = append(managers, mgr)
		}
	}
	r.mu.RUnlock()
	return managers
}

// RequestCollectionRelease captures the withdrawn collection's managers under
// the lock shared with EnsureIf. Manager transitions run outside that lock.
func (r *ShardViewRegistry) RequestCollectionRelease(ctx context.Context, collectionID int64) error {
	r.mu.Lock()
	// The next load recovers its fence from RootCoord before planning. A
	// publication already in flight owns its manager snapshot and completion.
	delete(r.publishedSchemas, collectionID)
	delete(r.publishingSchemas, collectionID)
	managers := make([]*ShardViewManager, 0, len(r.collectionShards[collectionID]))
	for id := range r.collectionShards[collectionID] {
		managers = append(managers, r.shards[id])
	}
	r.mu.Unlock()
	control := &viewpb.QueryViewControl{PreemptServingLease: true}
	for _, manager := range managers {
		if err := manager.RequestReleaseWithControl(ctx, control); err != nil {
			return err
		}
	}
	return nil
}

// NodeShards returns the resident shards with placements on nodeID.
func (r *ShardViewRegistry) NodeShards(nodeID int64) []qviews.ShardID {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return maps.Keys(r.nodeShards[nodeID])
}

// ShardIDs returns all resident shard IDs.
func (r *ShardViewRegistry) ShardIDs() []qviews.ShardID {
	r.mu.RLock()
	defer r.mu.RUnlock()

	shardIDs := make([]qviews.ShardID, 0, len(r.shards))
	for shardID := range r.shards {
		shardIDs = append(shardIDs, shardID)
	}
	return shardIDs
}

// RegisterStatsObserver registers an observer for future per-shard stats
// updates. The current snapshot is not replayed; callers that need recovery
// state should read Snapshot explicitly.
// Callbacks run under the originating manager lock and must not re-enter a
// manager, perform I/O, or wait for work requiring that lock.
func (r *ShardViewRegistry) RegisterStatsObserver(observer func(qviews.ShardID, *ShardStats)) {
	if observer == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statsObservers = append(r.statsObservers, observer)
}

type ShardViewSnapshot struct {
	version uint64
	stats   map[qviews.ShardID]*ShardStats
}

func NewShardViewSnapshot(version uint64, stats map[qviews.ShardID]*ShardStats) *ShardViewSnapshot {
	statsCopy := make(map[qviews.ShardID]*ShardStats, len(stats))
	for sid, st := range stats {
		statsCopy[sid] = st
	}
	return &ShardViewSnapshot{
		version: version,
		stats:   statsCopy,
	}
}

func (s *ShardViewSnapshot) Version() uint64 {
	if s == nil {
		return 0
	}
	return s.version
}

func (s *ShardViewSnapshot) StatsMap() map[qviews.ShardID]*ShardStats {
	if s == nil {
		return nil
	}
	return s.stats
}

func (r *ShardViewRegistry) onShardStatsChanged(shardID qviews.ShardID, manager *ShardViewManager, stats *ShardStats) {
	r.mu.Lock()
	if r.shards[shardID] != manager {
		r.mu.Unlock()
		return
	}
	r.removeNodeShardsLocked(shardID, r.stats[shardID])
	r.stats[shardID] = stats
	r.addNodeShardsLocked(shardID, stats)
	r.publishShardLocked(shardID, stats)
	r.version++
	observers := append([]func(qviews.ShardID, *ShardStats){}, r.statsObservers...)
	r.mu.Unlock()

	for _, observer := range observers {
		observer(shardID, stats)
	}
}

func (r *ShardViewRegistry) publishSnapshotLocked() {
	r.snapshot = NewShardViewSnapshot(r.version, r.stats)
}

func (r *ShardViewRegistry) addCollectionShardLocked(shardID qviews.ShardID) {
	_, collectionID, _, err := funcutil.ParseVChannel(shardID.VChannel)
	if err != nil {
		return
	}
	shards := r.collectionShards[collectionID]
	if shards == nil {
		shards = make(map[qviews.ShardID]struct{})
		r.collectionShards[collectionID] = shards
	}
	shards[shardID] = struct{}{}
}

func (r *ShardViewRegistry) removeCollectionShardLocked(shardID qviews.ShardID) (int64, bool) {
	_, collectionID, _, err := funcutil.ParseVChannel(shardID.VChannel)
	if err != nil {
		return 0, false
	}
	shards := r.collectionShards[collectionID]
	delete(shards, shardID)
	if len(shards) == 0 {
		delete(r.collectionShards, collectionID)
	}
	return collectionID, true
}

func (r *ShardViewRegistry) addNodeShardsLocked(shardID qviews.ShardID, stats *ShardStats) {
	if stats == nil {
		return
	}
	for _, segment := range stats.Segments {
		if segment == nil {
			continue
		}
		for nodeID := range segment.Nodes {
			shards := r.nodeShards[nodeID]
			if shards == nil {
				shards = make(map[qviews.ShardID]struct{})
				r.nodeShards[nodeID] = shards
			}
			shards[shardID] = struct{}{}
		}
	}
}

func (r *ShardViewRegistry) removeNodeShardsLocked(shardID qviews.ShardID, stats *ShardStats) {
	if stats == nil {
		return
	}
	for _, segment := range stats.Segments {
		if segment == nil {
			continue
		}
		for nodeID := range segment.Nodes {
			shards := r.nodeShards[nodeID]
			delete(shards, shardID)
			if len(shards) == 0 {
				delete(r.nodeShards, nodeID)
			}
		}
	}
}

func emptyShardStats() *ShardStats {
	return &ShardStats{Segments: make(map[int64]*SegmentStats)}
}

// ShardPublicationListener consumes immutable committed statistics; nil means
// final removal. It must not re-enter the registry/managers or perform I/O.
type ShardPublicationListener func(qviews.ShardID, *ShardStats)

// RegisterShardRemovalListener subscribes to final removal of resident
// shards in one collection, without replaying existing state or reporting stats
// changes. Subscribe before checking CollectionShards to avoid missing removal.
// The listener runs under the registry lock and must not re-enter the registry
// or managers, perform I/O, or block. The returned unsubscribe is idempotent.
func (r *ShardViewRegistry) RegisterShardRemovalListener(collectionID int64, listener func()) func() {
	r.mu.Lock()
	if r.shardRemovalListeners == nil {
		r.shardRemovalListeners = make(map[int64]map[uint64]func())
	}
	listeners := r.shardRemovalListeners[collectionID]
	if listeners == nil {
		listeners = make(map[uint64]func())
		r.shardRemovalListeners[collectionID] = listeners
	}
	r.nextListener++
	listenerID := r.nextListener
	listeners[listenerID] = listener
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		listeners := r.shardRemovalListeners[collectionID]
		delete(listeners, listenerID)
		if len(listeners) == 0 {
			delete(r.shardRemovalListeners, collectionID)
		}
	}
}

// RegisterPublicationListener installs and replays under the publication lock.
func (r *ShardViewRegistry) RegisterPublicationListener(listener ShardPublicationListener) func() {
	r.mu.Lock()
	if r.publicationListeners == nil {
		r.publicationListeners = make(map[uint64]ShardPublicationListener)
	}
	r.nextListener++
	id := r.nextListener
	r.publicationListeners[id] = listener
	for shardID, stats := range r.stats {
		listener(shardID, stats)
	}
	r.mu.Unlock()
	return func() { r.mu.Lock(); delete(r.publicationListeners, id); r.mu.Unlock() }
}

func (r *ShardViewRegistry) publishShardLocked(shardID qviews.ShardID, stats *ShardStats) {
	for _, listener := range r.publicationListeners {
		listener(shardID, stats)
	}
}

// PublishCollectionSchema records the public read generation recovered from or
// durably committed to RootCoord. Manager calls run without the registry lock.
func (r *ShardViewRegistry) PublishCollectionSchema(collectionID int64, version int32) {
	r.PublishCollectionSchemaIf(collectionID, version, nil)
}

// PublishCollectionSchemaIf checks load intent under the lock shared with
// RequestCollectionRelease. The predicate may only read published snapshots.
func (r *ShardViewRegistry) PublishCollectionSchemaIf(collectionID int64, version int32, current func() bool) {
	r.mu.Lock()
	if current != nil && !current() {
		r.mu.Unlock()
		return
	}
	if old, ok := r.publishedSchemas[collectionID]; ok && old >= version {
		pending := r.publishingSchemas[collectionID]
		r.mu.Unlock()
		if old == version && pending != nil {
			<-pending
		}
		return
	}
	if r.publishedSchemas == nil {
		r.publishedSchemas = make(map[int64]int32)
	}
	if r.publishingSchemas == nil {
		r.publishingSchemas = make(map[int64]chan struct{})
	}
	done := make(chan struct{})
	r.publishingSchemas[collectionID] = done
	r.publishedSchemas[collectionID] = version
	managers := make([]*ShardViewManager, 0, len(r.collectionShards[collectionID]))
	for id := range r.collectionShards[collectionID] {
		managers = append(managers, r.shards[id])
	}
	r.mu.Unlock()
	for _, manager := range managers {
		manager.PublishSchema(version)
	}
	r.mu.Lock()
	if r.publishingSchemas[collectionID] == done {
		delete(r.publishingSchemas, collectionID)
	}
	close(done)
	r.mu.Unlock()
}
