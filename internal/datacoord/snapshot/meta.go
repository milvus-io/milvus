package snapshot

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Snapshot manifest GETs share a DataCoord-wide budget across named and external
// readers. Keep this independent of DataNode copy concurrency: these operations
// prepare metadata before tasks are dispatched, and must not fan out per job.
var snapshotManifestReadPermits = make(chan struct{}, 16)

// Snapshot Metadata Management
//
// This file implements the metadata layer for collection snapshot management in DataCoord.
// Snapshots are point-in-time captures of collection state used for backup and restore operations.
//
// ARCHITECTURE:
// - snapshotMeta: Central metadata manager coordinating catalog persistence and S3 storage
// - snapshotID2Info: In-memory cache of snapshot metadata from etcd (immediately available)
// - snapshotID2RefIndex: Segment/index references from S3 (async loaded with blocking access)
// - Catalog: Persistent storage of snapshot metadata in etcd/KV store
// - Reader/Writer: S3 operations for reading/writing complete snapshot data
//
// METADATA ORGANIZATION:
// - Memory: Two maps - snapshotID2Info (etcd data) and snapshotID2RefIndex (S3 data)
// - Catalog (etcd): Collection snapshots metadata (name, ID, collection, partitions, S3 location)
// - S3: Complete snapshot data (segments, indexes, schema) at S3Location path
//
// LIFECYCLE:
// 1. Create: Save complete snapshot data to S3, then save metadata to catalog
// 2. Read: Get snapshot info from memory, read complete data from S3 if needed
// 3. List: Query memory cache with optional collection/partition filtering
// 4. Drop: Hide the name, keep the generation until its last pin expires,
//    then delete objects, catalog entry and in-memory references
// 5. Reload: Restore memory cache from catalog on DataCoord restart
//
// REFERENCE TRACKING:
// - Track which snapshots reference each segment/index ID
// - Enable safe GC by preventing deletion of segments/indexes in active snapshots
// - Support queries like "which snapshots contain this segment?"
//
// CONCURRENCY:
// - Thread-safe memory cache using ConcurrentMap
// - Catalog operations are atomic via etcd transactions
// - S3 operations use unique paths (collection_id/snapshot_id) to prevent conflicts

// RefIndexLoadState represents the loading state of a SnapshotRefIndex.
type RefIndexLoadState int

const (
	// RefIndexStatePending: Data not yet loaded from S3.
	RefIndexStatePending RefIndexLoadState = iota
	// RefIndexStateLoaded: Data successfully loaded from S3.
	RefIndexStateLoaded
	// RefIndexStateFailed: Loading from S3 failed.
	// The background loader will retry loading periodically.
	RefIndexStateFailed
)

// SnapshotRefIndex holds segment and build IDs loaded from S3.
// Loading state is managed per-snapshot to support retry on failure.
//
// CONCURRENCY: Protected by RWMutex since the async loader writes via SetLoaded/SetFailed
// while snapshotMeta.rebuildAllSegmentProtection reads via GetSegmentIDs/GetBuildIDs.
type SnapshotRefIndex struct {
	mu        sync.RWMutex
	loadState RefIndexLoadState
	// Guarded by SnapshotMeta.SegmentProtectionMu. An unsuccessful load
	// may outlive its TTL, while its unconditional GC block must remain.
	coarseTTL  bool
	segmentIDs typeutil.UniqueSet
	buildIDs   typeutil.UniqueSet
	// A segment can point at a newer manifest by the time LOB GC runs.
	manifests map[int64]string
}

// NewSnapshotRefIndex creates a new empty SnapshotRefIndex.
// Used during reload when data needs to be loaded from S3 asynchronously.
func NewSnapshotRefIndex() *SnapshotRefIndex {
	return &SnapshotRefIndex{}
}

// NewLoadedSnapshotRefIndex creates a SnapshotRefIndex with pre-loaded data.
// Used for newly created snapshots where data is already available.
func NewLoadedSnapshotRefIndex(segmentIDs, buildIDs []int64) *SnapshotRefIndex {
	return &SnapshotRefIndex{
		loadState:  RefIndexStateLoaded,
		segmentIDs: typeutil.NewUniqueSet(segmentIDs...),
		buildIDs:   typeutil.NewUniqueSet(buildIDs...),
	}
}

// SetLoaded sets the segment and build IDs and marks the RefIndex as loaded.
// This is called by the async loader after reading data from S3.
func (r *SnapshotRefIndex) SetLoaded(segmentIDs, buildIDs []int64, manifests ...*datapb.StorageV2SegmentManifest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.loadState = RefIndexStateLoaded
	r.segmentIDs = typeutil.NewUniqueSet(segmentIDs...)
	r.buildIDs = typeutil.NewUniqueSet(buildIDs...)
	r.manifests = make(map[int64]string, len(manifests))
	for _, manifest := range manifests {
		r.manifests[manifest.GetSegmentId()] = manifest.GetManifest()
	}
}

// ContainsSegment checks if segment exists.
// Used by GC to check if a segment is referenced by this snapshot.
func (r *SnapshotRefIndex) ContainsSegment(segmentID UniqueID) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.segmentIDs != nil && r.segmentIDs.Contain(segmentID)
}

// ContainsBuildID checks if build ID exists.
// Used by GC to check if a specific index build is referenced by this snapshot.
func (r *SnapshotRefIndex) ContainsBuildID(buildID UniqueID) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.buildIDs != nil && r.buildIDs.Contain(buildID)
}

// SetFailed marks the RefIndex as failed to load from S3.
// GC should skip this snapshot, and the background loader will retry loading periodically.
func (r *SnapshotRefIndex) SetFailed() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.loadState = RefIndexStateFailed
}

// IsLoaded returns true if data was successfully loaded from S3.
func (r *SnapshotRefIndex) IsLoaded() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.loadState == RefIndexStateLoaded
}

// IsFailed returns true if loading from S3 failed.
func (r *SnapshotRefIndex) IsFailed() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.loadState == RefIndexStateFailed
}

// GetSegmentIDs returns a copy of segment IDs referenced by this snapshot.
func (r *SnapshotRefIndex) GetSegmentIDs() []int64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.segmentIDs == nil {
		return nil
	}
	return r.segmentIDs.Collect()
}

// GetBuildIDs returns a copy of the index buildIDs referenced by this snapshot.
// Used by rebuildAllSegmentProtection to populate buildIDReferencedByGC.
func (r *SnapshotRefIndex) GetBuildIDs() []int64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.buildIDs == nil {
		return nil
	}
	return r.buildIDs.Collect()
}

// snapshotMeta manages snapshot metadata both in memory and persistent storage.
//
// This is the central coordinator for snapshot operations, maintaining:
//   - In-memory cache for fast lookup and reference tracking
//   - Catalog persistence for durability across restarts
//   - S3 reader/writer for complete snapshot data
//
// Data is split into two separate maps:
//   - snapshotID2Info: snapshot metadata from etcd (immediately available)
//   - snapshotID2RefIndex: segment/index references from S3 (async loaded)
type SnapshotMeta struct {
	catalog metastore.GenericCatalog // Persistent storage in etcd/KV store for snapshot metadata

	// Primary indexes: snapshot ID -> data
	// Split into two maps for different data sources and availability
	SnapshotID2Info     *typeutil.ConcurrentMap[UniqueID, *datapb.SnapshotInfo] // From etcd, immediately available
	SnapshotID2RefIndex *typeutil.ConcurrentMap[UniqueID, *SnapshotRefIndex]    // From S3, async loaded

	// Secondary indexes for O(1) lookup performance
	// snapshotName2ID: collection ID -> (snapshot name -> snapshot ID) mapping for fast per-collection name-based queries
	SnapshotName2ID *typeutil.ConcurrentMap[UniqueID, *typeutil.ConcurrentMap[string, UniqueID]]
	// collectionID2Snapshots: collection ID -> set of snapshot IDs for fast collection-based listing
	CollectionID2Snapshots *typeutil.ConcurrentMap[UniqueID, typeutil.UniqueSet]
	// collectionIndexMu protects read-modify-write operations on collectionID2Snapshots
	// and totalSnapshots since UniqueSet (map) is not thread-safe for concurrent modifications.
	// Uses RWMutex to allow concurrent reads (ListSnapshots) while blocking writes.
	collectionIndexMu        sync.RWMutex
	snapshotNameCounts       map[string]int
	BatchJobs                *BatchSnapshotMeta
	BatchCollectionCreatedAt func(int64) uint64
	totalSnapshots           int

	// Protection state, maintained by rebuildAllSegmentProtection under segmentProtectionMu.
	//
	// Compaction and GC share the same fail-closed → converge pattern (coarse collection-level
	// block at startup, progressively narrowed to precise segment/buildID sets as the loader
	// goroutine reads RefIndexes from S3). They differ in TTL semantics:
	//
	//   - Compaction protection is TTL-bound: only snapshots whose CompactionExpireTime is
	//     still in the future contribute. Once TTL expires, the segment is eligible for
	//     compaction again even if the snapshot still exists.
	//
	//   - GC protection is unconditional: any existing snapshot's referenced segments and
	//     buildIDs must not be deleted, because the snapshot needs them for PIT recovery
	//     regardless of CompactionExpireTime.
	//
	// These are therefore maintained as two independent sets of precise state under the
	// same lock, rebuilt atomically by rebuildAllSegmentProtection.
	SegmentProtectionMu sync.RWMutex
	manifestGeneration  uint64
	pendingProtections  map[int64]pendingSnapshotProtection // guarded by SegmentProtectionMu

	// In-flight index reclamation by collection, including the group for unknown
	// collections. Protected by SegmentProtectionMu.
	activeIndexGC map[int64]indexGCGroup

	// ===== Compaction protection (TTL-bound) =====
	// segmentProtectionUntil: segmentID -> latest active protection expiry (Unix seconds).
	// When multiple active-TTL snapshots reference the same segment, the latest expiry wins.
	SegmentProtectionUntil map[int64]uint64
	ttlSourcesByCollection map[int64]typeutil.UniqueSet
	// compactionBlockedCollections: collections with active compaction-protected snapshots
	// whose RefIndex hasn't been loaded yet. Fail-closed coarse block.
	CompactionBlockedCollections typeutil.UniqueSet
	// ===== GC protection (unconditional on TTL) =====
	// gcBlockedCollections: collections with any snapshot whose RefIndex hasn't been loaded.
	// Fail-closed coarse block for GC queries: we cannot know which segments/buildIDs an
	// unloaded RefIndex references, so every candidate in the collection must be kept.
	gcBlockedCollections typeutil.UniqueSet
	// The sets above cover the first unloaded generation. Only collections
	// with multiple unloaded snapshots need additional counters.
	extraGCRefs  map[int64]int
	extraTTLRefs map[int64]int
	// segmentReferencedByGC: set of segment IDs referenced by at least one loaded snapshot.
	// Precise-grained GC protection: once we know a snapshot's referenced segments, we can
	// point-query this set instead of scanning all snapshots per candidate.
	segmentReferencedByGC typeutil.UniqueSet
	// Ref-count backing maps for O(|S_dropped|) incremental eviction of loaded snapshots.
	protectionRefCountsReady bool
	segmentGCRefCount        map[int64]int
	buildIDGCRefCount        map[int64]int
	// buildIDReferencedByGC: set of index buildIDs referenced by at least one loaded snapshot.
	buildIDReferencedByGC typeutil.UniqueSet

	// snapshotPendingCollections: collections currently in the process of creating a snapshot.
	// Blocks compaction commit and index reclamation from before GenSnapshot
	// (segment list capture) until SaveSnapshot (protection setup) completes.
	// Per-collection creates are serialized by Manager.createSnapshotLocks; batch
	// protection is tracked independently in BatchJobs.
	SnapshotPendingCollections typeutil.UniqueSet

	// pinMu protects the snapshotID2Info pointer swap and pinID2SnapshotID index.
	// Critical sections are short — no etcd IO is done under this lock. Actual
	// serialization of concurrent writers on the same snapshot is done via
	// per-snapshot locks from pinLocks (see getPinLock). Readers (HasActivePins)
	// take the read lock to read the swap target; they see either the pre- or
	// post-swap pointer but never a torn state because the pointer is swapped
	// atomically under the write lock.
	pinMu sync.RWMutex
	// A failed CAS followed by a failed readback leaves the cached pins
	// unfit for a pre-broadcast drop check. Guarded by pinMu.
	pinSyncRequired map[int64]struct{}

	// pinLocks serializes concurrent Pin/Unpin/cleanExpired writers that target
	// the same snapshot. Each entry is lazily created via getPinLock and removed
	// when the snapshot is dropped. A per-snapshot lock lets etcd IO on snapshot
	// A run in parallel with etcd IO on snapshot B, which pinMu alone (a global
	// lock previously held during etcd IO) could not.
	pinLocks *typeutil.ConcurrentMap[UniqueID, *sync.Mutex]

	// pinID2SnapshotID is a reverse index for O(1) Unpin lookup. Maintained
	// alongside SnapshotInfo.PinIds under pinMu. Populated on reload from
	// persisted PinIds, and updated on every Pin/Unpin/Drop/cleanExpired.
	pinID2SnapshotID *typeutil.ConcurrentMap[int64, UniqueID]

	// pinMapsInit guards lazy initialization of pinLocks/pinID2SnapshotID so
	// tests that construct snapshotMeta literally (without NewSnapshotMeta)
	// can still exercise Pin/Unpin without panicking on nil maps.
	pinMapsInit sync.Once

	// Background RefIndex loader goroutine control
	loaderCtx    context.Context
	LoaderCancel context.CancelFunc
	loaderWg     sync.WaitGroup

	chunkManager             storage.ChunkManager
	reader                   *snapshotstorage.SnapshotReader // Reads complete snapshot data from S3
	writer                   *snapshotstorage.SnapshotWriter // Writes complete snapshot data to S3
	readManifestIndexes      snapshotstorage.ManifestIndexReader
	readManifestSnapshotMeta snapshotstorage.ManifestSnapshotMetaReader
	storeOnce                sync.Once
	store                    *hybridSnapshotStore
}

// SetManifestIndexReader installs the coordinator's shared reader before serving requests.
func (sm *SnapshotMeta) SetManifestIndexReader(read snapshotstorage.ManifestIndexReader) {
	sm.readManifestIndexes = read
}

// SetManifestSnapshotMetaReader installs the coordinator's combined index+stats
// manifest reader so restore reads each pinned inline manifest at most once.
func (sm *SnapshotMeta) SetManifestSnapshotMetaReader(read snapshotstorage.ManifestSnapshotMetaReader) {
	sm.readManifestSnapshotMeta = read
}

func (sm *SnapshotMeta) getStore() *hybridSnapshotStore {
	sm.storeOnce.Do(func() {
		if sm.store == nil {
			sm.store = newHybridSnapshotStore(sm.catalog, sm.chunkManager, sm.reader, sm.writer)
		}
	})
	return sm.store
}

// evictSnapshotFromMemoryLocked removes a snapshot from all in-memory indexes
// without releasing its MetaKV budget (used when a Deleting record still occupies
// MetaKV until DropSnapshot/GC removes it). Caller must hold the per-snapshot pin lock.
func (sm *SnapshotMeta) evictSnapshotFromMemoryLocked(current *datapb.SnapshotInfo) {
	if current == nil {
		return
	}
	// Hold SegmentProtectionMu across authoritative map removal and protection
	// accounting so a concurrent RebuildAllSegmentProtection cannot observe the
	// snapshot already absent and then have incremental eviction decrement the
	// same shared segment/build references a second time. Lock order matches
	// adoptCommittedSnapshot: SegmentProtectionMu -> (pinMu, collectionIndexMu).
	sm.SegmentProtectionMu.Lock()
	defer sm.SegmentProtectionMu.Unlock()

	refIndex, _ := sm.SnapshotID2RefIndex.Get(current.GetId())
	sm.pinMu.Lock()
	sm.SnapshotID2Info.Remove(current.GetId())
	delete(sm.pinSyncRequired, current.GetId())
	for _, pid := range current.GetPinIds() {
		sm.pinID2SnapshotID.Remove(pid)
	}
	sm.pinMu.Unlock()
	sm.SnapshotID2RefIndex.Remove(current.GetId())
	sm.removeFromSecondaryIndexes(current)

	_, hadPending := sm.pendingProtections[current.GetId()]
	delete(sm.pendingProtections, current.GetId())
	if !sm.protectionRefCountsReady || hadPending {
		sm.rebuildAllSegmentProtectionLocked()
		return
	}

	sm.evictSnapshotProtectionLocked(current, refIndex)
}

// evictSnapshotLocked removes a snapshot from all in-memory indexes and releases
// its MetaKV budget. Caller must hold the per-snapshot pin lock.
func (sm *SnapshotMeta) evictSnapshotLocked(current *datapb.SnapshotInfo) {
	if current == nil {
		return
	}
	sm.evictSnapshotFromMemoryLocked(current)
	if sm.store != nil {
		sm.store.release(current.GetId())
	}
}

// saveSnapshotInfoLocked persists updated SnapshotInfo and swaps it into memory.
// Both backends use ValueEqual CAS against current so a delayed commit
// or concurrent drop can never be overwritten or resurrected by stale memory state.
// Caller must hold the per-snapshot pin lock.
func (sm *SnapshotMeta) saveSnapshotInfoLocked(ctx context.Context, current, updated *datapb.SnapshotInfo) (*datapb.SnapshotInfo, bool, error) {
	store := sm.getStore()
	if store.payloadCatalog != nil {
		err := store.payloadCatalog.SaveSnapshotCAS(ctx, current, updated)
		if err == nil {
			sm.pinMu.Lock()
			sm.swapSnapshotInfoLocked(current, updated)
			sm.pinMu.Unlock()
			return updated, true, nil
		}
		reconcileCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), metaKVReconcileTimeout)
		defer cancel()
		persisted, exists, readErr := sm.reconcileSnapshotInfoLocked(reconcileCtx, current, updated.GetState() == datapb.SnapshotState_SnapshotStateDeleting)
		if readErr != nil {
			sm.pinMu.Lock()
			if sm.pinSyncRequired == nil {
				sm.pinSyncRequired = make(map[int64]struct{})
			}
			sm.pinSyncRequired[current.GetId()] = struct{}{}
			sm.pinMu.Unlock()
			return current, true, err
		}
		if !exists || proto.Equal(persisted, updated) || (current.GetState() != updated.GetState() && persisted.GetState() == datapb.SnapshotState_SnapshotStateDeleting) {
			return persisted, exists, nil
		}
		return persisted, true, err
	}

	if err := sm.catalog.Update(ctx, metastore.SaveSnapshot(updated)); err != nil {
		return current, true, err
	}
	sm.pinMu.Lock()
	sm.swapSnapshotInfoLocked(current, updated)
	sm.pinMu.Unlock()
	return updated, true, nil
}

// reconcileSnapshotInfoLocked refreshes both pin indexes under the per-snapshot
// writer lock. Only a drop caller may continue from a durable DELETING record.
func (sm *SnapshotMeta) reconcileSnapshotInfoLocked(ctx context.Context, current *datapb.SnapshotInfo, dropping bool) (*datapb.SnapshotInfo, bool, error) {
	persisted, exists, err := sm.getStore().payloadCatalog.LoadSnapshot(ctx, current.GetCollectionId(), current.GetId())
	if err != nil {
		return nil, false, err
	}
	if !exists {
		sm.evictSnapshotLocked(current)
		return nil, false, nil
	}
	if persisted.GetState() == datapb.SnapshotState_SnapshotStateDeleting && !dropping && countActivePins(persisted) == 0 {
		sm.evictSnapshotFromMemoryLocked(current)
		return nil, false, nil
	}
	sm.pinMu.Lock()
	sm.swapSnapshotInfoLocked(current, persisted)
	sm.pinMu.Unlock()
	return persisted, true, nil
}

// NewSnapshotMeta creates a new snapshot metadata manager and initializes it from catalog.
//
// This is called during DataCoord startup to restore snapshot metadata state.
//
// Process flow:
//  1. Create snapshotMeta instance with catalog and S3 reader/writer
//  2. Initialize empty in-memory cache
//  3. Reload all snapshots from catalog to populate cache
//  4. Verify snapshot data integrity by reading from S3
//
// Parameters:
//   - ctx: Context for cancellation and timeout control
//   - catalog: DataCoord catalog for persistent metadata storage
//   - chunkManager: S3/storage manager for reading/writing snapshot data
//
// Returns:
//   - *SnapshotMeta: Initialized snapshot manager with populated cache
//   - error: Error if catalog reload or S3 verification fails
func NewSnapshotMeta(ctx context.Context, catalog metastore.GenericCatalog, chunkManager storage.ChunkManager) (*SnapshotMeta, error) {
	loaderCtx, loaderCancel := context.WithCancel(context.Background())
	sm := &SnapshotMeta{
		catalog:                      catalog,
		SnapshotID2Info:              typeutil.NewConcurrentMap[UniqueID, *datapb.SnapshotInfo](),
		SnapshotID2RefIndex:          typeutil.NewConcurrentMap[UniqueID, *SnapshotRefIndex](),
		SnapshotName2ID:              typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[string, UniqueID]](),
		CollectionID2Snapshots:       typeutil.NewConcurrentMap[UniqueID, typeutil.UniqueSet](),
		SegmentProtectionUntil:       make(map[int64]uint64),
		CompactionBlockedCollections: typeutil.NewUniqueSet(),
		gcBlockedCollections:         typeutil.NewUniqueSet(),
		segmentReferencedByGC:        typeutil.NewUniqueSet(),
		buildIDReferencedByGC:        typeutil.NewUniqueSet(),
		SnapshotPendingCollections:   typeutil.NewUniqueSet(),
		pinLocks:                     typeutil.NewConcurrentMap[UniqueID, *sync.Mutex](),
		pinID2SnapshotID:             typeutil.NewConcurrentMap[int64, UniqueID](),
		loaderCtx:                    loaderCtx,
		LoaderCancel:                 loaderCancel,
		chunkManager:                 chunkManager,
		reader:                       snapshotstorage.NewSnapshotReader(chunkManager, snapshotstorage.WithManifestReadPermits(snapshotManifestReadPermits)),
		writer:                       snapshotstorage.NewSnapshotWriter(chunkManager, snapshotstorage.WithInlineV3MetadataProvider(inlineV3SnapshotMetadataEnabled)),
	}

	// Reload all snapshots from catalog to populate in-memory cache
	if err := sm.reload(ctx); err != nil {
		loaderCancel()
		mlog.Error(context.TODO(), "failed to reload snapshot meta from kv", mlog.Err(err))
		return nil, err
	}

	// Synchronously populate compaction protection state before exposing snapshotMeta
	// to the rest of DataCoord. This is a pure in-memory operation:
	//
	// At this point every RefIndex is in Pending state (freshly created by reload()),
	// so rebuildAllSegmentProtection will conservatively imprint a collection-level
	// block for every snapshot with an active CompactionExpireTime (fail-closed).
	// Segment-level precision is not required on startup — the coarser collection-level
	// block is a strict superset of the correct segment-level protection.
	//
	// The background loader goroutine below will then read RefIndexes from S3 and
	// progressively transition each collection from coarse collection-level block to
	// precise segment-level protection. This keeps startup O(N) in-memory instead of
	// O(N × S3_RTT) I/O-bound, while preserving fail-closed semantics.
	sm.RebuildAllSegmentProtection()

	// Start background RefIndex loader goroutine. It runs an immediate first load
	// (to narrow the coarse collection-level blocks to precise segment-level protection
	// as soon as possible) and then periodically retries any RefIndex still in Failed state.
	sm.loaderWg.Add(1)
	go sm.refIndexLoaderLoop()

	return sm, nil
}

// reload rebuilds the in-memory cache from catalog during DataCoord startup.
//
// This function is critical for recovering snapshot state after DataCoord restarts.
// It reads snapshot metadata from catalog (etcd) and builds the in-memory cache placeholders.
// The actual segment/index ID sets are loaded by the background refIndexLoaderLoop.
//
// Process flow:
//  1. List all snapshots from catalog (persistent storage)
//  2. Insert reference placeholders for committed snapshots and deleting
//     generations that still have readers.
//  3. Publish secondary indexes only for visible generations.
//
// This design allows reload() to return quickly without waiting for S3 I/O,
// significantly improving DataCoord startup time when there are many snapshots.
//
// Parameters:
//   - ctx: Context for cancellation and timeout control
//
// Returns:
//   - error: Error if catalog list fails
func (sm *SnapshotMeta) reload(ctx context.Context) error {
	snapshots, err := metastore.ListValues[*datapb.SnapshotInfo](ctx, sm.catalog, metastore.SnapshotType, nil)
	if err != nil {
		mlog.Info(ctx, "failed to list snapshots from kv", mlog.Err(err))
		return err
	}

	sm.getStore().restoreBudget(snapshots)

	for _, snapshot := range snapshots {
		deleting := snapshot.GetState() == datapb.SnapshotState_SnapshotStateDeleting
		if snapshot.GetState() == datapb.SnapshotState_SnapshotStatePending || (deleting && countActivePins(snapshot) == 0) {
			mlog.Warn(ctx, "skipping snapshot during reload, will be cleaned by GC",
				mlog.String("name", snapshot.GetName()),
				mlog.Int64("id", snapshot.GetId()),
				mlog.String("state", snapshot.GetState().String()))
			continue
		}

		// Insert snapshot info (immediately available from etcd)
		sm.SnapshotID2Info.Insert(snapshot.GetId(), snapshot)

		// Create pending RefIndex (will be loaded by background goroutine)
		sm.SnapshotID2RefIndex.Insert(snapshot.GetId(), NewSnapshotRefIndex())

		// A retired generation is addressable only by ID. Its name may
		// already belong to a different generation in this same catalog.
		if !deleting {
			sm.addToSecondaryIndexes(snapshot)
		}

		// Rebuild pin reverse index from persisted PinIds so Unpin lookups
		// are O(1) after restart.
		for _, pid := range snapshot.GetPinIds() {
			sm.pinID2SnapshotID.Insert(pid, snapshot.GetId())
		}
	}

	if metrics.IsCollectionLevelMetricsAggregateMode() {
		sm.collectionIndexMu.RLock()
		metrics.DataCoordSnapshotCount.WithLabelValues(metrics.AllLabel).Set(float64(sm.totalSnapshots))
		sm.collectionIndexMu.RUnlock()
	}

	return nil
}

// refIndexLoaderLoop loads unloaded RefIndexes in the background.
//
// NewSnapshotMeta imprints a coarse collection-level block for every protected
// snapshot before returning (fail-closed, no I/O). This loop is responsible for
// converging from that coarse state to precise segment-level protection:
//   - first tick: runs immediately, loads RefIndexes from S3, narrows the blocks
//   - subsequent ticks: periodically retry any RefIndex still in Failed state
//
// It runs until loaderCtx is canceled.
func (sm *SnapshotMeta) refIndexLoaderLoop() {
	defer sm.loaderWg.Done()

	// Note: SnapshotRefIndexLoadInterval is refreshable.
	// Re-read it after each tick to apply updates without restarting DataCoord.
	getInterval := func() time.Duration {
		interval := paramtable.Get().DataCoordCfg.SnapshotRefIndexLoadInterval.GetAsDurationByParse()
		if interval <= 0 {
			mlog.Warn(sm.loaderCtx, "invalid snapshot RefIndex load interval, fallback to 60s",
				mlog.Duration("interval", interval))
			return 60 * time.Second
		}
		return interval
	}

	// Run immediately on startup so convergence from coarse collection-level blocks
	// to precise segment-level protection does not wait a full interval.
	sm.loadUnloadedRefIndexes()

	timer := time.NewTimer(getInterval())
	defer timer.Stop()

	for {
		select {
		case <-sm.loaderCtx.Done():
			mlog.Info(sm.loaderCtx, "RefIndex loader goroutine stopped")
			return
		case <-timer.C:
			// Skip the full inventory walk at steady state. Interrupted KV
			// scans and orphan cleanup must still make progress without refs.
			store := sm.getStore()
			sm.SegmentProtectionMu.RLock()
			pending := sm.gcBlockedCollections.Len() > 0
			sm.SegmentProtectionMu.RUnlock()
			if pending || (store.payloadCatalog != nil && !store.scanned.Load()) {
				sm.loadUnloadedRefIndexes()
			} else {
				store.RetryPendingOrphanCleanup(sm.loaderCtx)
			}
			// Reset using the latest refreshable interval.
			timer.Reset(getInterval())
		}
	}
}

// loadUnloadedRefIndexes loads all RefIndexes that are Pending or Failed.
// LoadMetadataBatch bounds I/O by the caller context and per-read timeout.
// Failed reads retain their coarse protection until a later tick succeeds.
func (sm *SnapshotMeta) loadUnloadedRefIndexes() bool {
	var infos []*datapb.SnapshotInfo
	refIndexes := make(map[UniqueID]*SnapshotRefIndex)
	sm.SnapshotID2RefIndex.Range(func(id UniqueID, refIndex *SnapshotRefIndex) bool {
		if refIndex.IsLoaded() {
			return true // Already loaded, skip
		}
		info, exists := sm.SnapshotID2Info.Get(id)
		if !exists {
			return true // Snapshot deleted
		}
		infos = append(infos, info)
		refIndexes[id] = refIndex
		return true
	})
	store := sm.getStore()
	store.RetryPendingOrphanCleanup(sm.loaderCtx)
	// Startup orphan discovery must also run with no unloaded RefIndexes.
	isLive := func(key snapshotKey) bool {
		info, ok := sm.SnapshotID2Info.Get(key.snapshotID)
		return ok && info.GetCollectionId() == key.collectionID && info.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV
	}
	loaded, failed := 0, 0
	store.LoadMetadataBatch(sm.loaderCtx, infos, isLive, func(id int64, data *snapshotstorage.SnapshotData, err error) {
		if err == nil && data == nil {
			err = merr.WrapErrDataIntegrityMsg("snapshot %d has no reference metadata", id)
		}
		if !sm.finishRefLoad(id, refIndexes[id], data, err) {
			return
		}
		if err != nil {
			failed++
			mlog.Warn(sm.loaderCtx, "failed to load RefIndex", mlog.Int64("id", id), mlog.Err(err))
		} else {
			loaded++
		}
	})
	if loaded+failed > 0 {
		mlog.Info(sm.loaderCtx, "snapshot reference load pass finished",
			mlog.Int("loaded", loaded), mlog.Int("failed", failed))
	}
	return loaded+failed > 0
}

// Publish the precise references and retire their coarse block under the
// same lock as eviction, adoption and a full rebuild. Never apply a stale
// I/O completion to a replaced or already resolved generation.
func (sm *SnapshotMeta) finishRefLoad(id int64, expected *SnapshotRefIndex, data *snapshotstorage.SnapshotData, err error) bool {
	sm.SegmentProtectionMu.Lock()
	defer sm.SegmentProtectionMu.Unlock()
	current, ok := sm.SnapshotID2RefIndex.Get(id)
	if !ok || current == nil || current != expected || current.IsLoaded() {
		return false
	}
	info, ok := sm.SnapshotID2Info.Get(id)
	if !ok {
		return false
	}
	if err != nil || data == nil {
		current.SetFailed()
		if current.coarseTTL && !isProtectionActive(info.GetCompactionExpireTime(), uint64(time.Now().Unix())) {
			releaseCoarseBlock(sm.CompactionBlockedCollections, sm.extraTTLRefs, info.GetCollectionId())
			current.coarseTTL = false
		}
		return true
	}
	sm.publishLoadedRefLocked(info, current, data)
	return true
}

func (sm *SnapshotMeta) publishLoadedRefLocked(info *datapb.SnapshotInfo, current *SnapshotRefIndex, data *snapshotstorage.SnapshotData) {
	current.SetLoaded(data.SegmentIDs, data.BuildIDs, data.StorageManifests...)
	if !sm.protectionRefCountsReady || !sm.gcBlockedCollections.Contain(info.GetCollectionId()) {
		sm.rebuildAllSegmentProtectionLocked()
		return
	}
	// The persisted inventory may contain duplicate IDs. Count each once,
	// just like rebuild and eviction, using the canonical RefIndex sets.
	sm.registerSnapshotProtectionLocked(info, current.GetSegmentIDs(), current.GetBuildIDs())
	sm.releaseCoarseProtectionLocked(info, current)
}

func addCoarseBlock(blocked typeutil.UniqueSet, extra map[int64]int, collectionID int64) {
	if blocked.Contain(collectionID) {
		extra[collectionID]++
	} else {
		blocked.Insert(collectionID)
	}
}

func releaseCoarseBlock(blocked typeutil.UniqueSet, extra map[int64]int, collectionID int64) {
	if extra[collectionID] > 0 {
		extra[collectionID]--
	} else {
		delete(extra, collectionID)
		blocked.Remove(collectionID)
	}
}

func (sm *SnapshotMeta) releaseCoarseProtectionLocked(info *datapb.SnapshotInfo, ref *SnapshotRefIndex) {
	releaseCoarseBlock(sm.gcBlockedCollections, sm.extraGCRefs, info.GetCollectionId())
	if ref.coarseTTL {
		releaseCoarseBlock(sm.CompactionBlockedCollections, sm.extraTTLRefs, info.GetCollectionId())
		ref.coarseTTL = false
	}
}

// Close stops the background RefIndex loader goroutine.
// Should be called when snapshotMeta is no longer needed.
func (sm *SnapshotMeta) Close() {
	if sm.LoaderCancel != nil {
		sm.LoaderCancel()
		sm.loaderWg.Wait()
	}
}

func inlineV3SnapshotMetadataEnabled() bool {
	return Params.DataCoordCfg.SnapshotInlineV3MetadataEnabled.GetAsBool() &&
		index.WriteSegmentIndexToManifest()
}

// SaveSnapshot persists a new snapshot via hybridSnapshotStore and inserts it
// into in-memory indexes and GC/compaction protection state once committed.
//
// Persistence routes between two fixed backends chosen once per snapshot:
//   - Eligible small snapshots (MetaKV): atomic SaveSnapshotWithPayload CAS
//     (KeyNotExist on infoKey) writing COMMITTED SnapshotInfo + payload with
//     zero S3 operations.
//   - Standard / fallback snapshots (ObjectStorage 2PC): KeyNotExist PENDING
//     record in catalog -> S3 manifest/metadata writes -> COMMITTED catalog
//     update, enabling GC cleanup of orphan S3 files on partial failure.
//
// Ambiguous errors or CAS conflicts reconcile against the durable catalog on
// the same snapshotID so retries with a pre-allocated ID adopt an already
// committed snapshot with its persisted SegmentIDs/BuildIDs and exact budget.
// errAmbiguousSnapshotCommit marks an error returned by SnapshotMeta.SaveSnapshot
// when hybridSnapshotStore.Save left the catalog commit outcome unknown (e.g.
// MetaKV timeout or uncertain Phase 2 CAS) and registered pendingProtections.
var errAmbiguousSnapshotCommit = errors.New("ambiguous snapshot commit")

// HasPendingProtection reports whether snapshotID has an unresolved ambiguous
// save whose GC/compaction protection is held pending retry reconciliation.
func (sm *SnapshotMeta) HasPendingProtection(snapshotID int64) bool {
	if sm == nil || snapshotID <= 0 {
		return false
	}
	sm.SegmentProtectionMu.RLock()
	defer sm.SegmentProtectionMu.RUnlock()
	_, ok := sm.pendingProtections[snapshotID]
	return ok
}

// AdoptCommittedSnapshot checks the catalog for an already-committed
// snapshotID and adopts it into memory without fencing or releasing pending
// protection when the snapshot is not yet committed (used before retrying a
// save on the same snapshotID).
func (sm *SnapshotMeta) AdoptCommittedSnapshot(ctx context.Context, collectionID, snapshotID int64) (bool, error) {
	if sm == nil || snapshotID <= 0 {
		return false, nil
	}
	store := sm.getStore()
	if err := store.opLocks.LockContext(ctx, snapshotID); err != nil {
		return false, err
	}
	defer store.opLocks.Unlock(snapshotID)

	data := &snapshotstorage.SnapshotData{}
	persisted, _, adopted, refsLoaded, err := store.adoptCommittedFromCatalog(ctx, collectionID, snapshotID, data, nil, false)
	if err != nil || !adopted {
		return false, err
	}
	data.SnapshotInfo = persisted
	sm.adoptCommittedSnapshotWithRefState(data, refsLoaded, nil)
	sm.clearPendingProtection(snapshotID)
	return true, nil
}

// ReconcileCommittedSnapshot resolves an ambiguous snapshotID before abandoning
// retries and releasing its snapshot name. If the catalog already holds a
// COMMITTED record, it adopts it into memory; otherwise it fences any in-flight
// delayed commit via a conditional DELETING mutation before releasing MetaKV
// budget and pending GC/compaction protection.
func (sm *SnapshotMeta) ReconcileCommittedSnapshot(ctx context.Context, collectionID, snapshotID int64) (bool, error) {
	if sm == nil || snapshotID <= 0 {
		return false, nil
	}
	store := sm.getStore()
	if err := store.opLocks.LockContext(ctx, snapshotID); err != nil {
		return false, err
	}
	defer store.opLocks.Unlock(snapshotID)

	data := &snapshotstorage.SnapshotData{}
	persisted, adopted, refsLoaded, err := store.fenceAndReconcileSnapshot(ctx, collectionID, snapshotID, data)
	if err != nil {
		return false, err
	}
	if !adopted {
		store.release(snapshotID)
		sm.clearPendingProtection(snapshotID)
		return false, nil
	}
	data.SnapshotInfo = persisted
	sm.adoptCommittedSnapshotWithRefState(data, refsLoaded, nil)
	sm.clearPendingProtection(snapshotID)
	return true, nil
}

// SaveSnapshot saves a snapshot to storage and updates in-memory metadata.
//
// Process:
//  1. Extract segment IDs and build IDs from snapshotData for reference tracking
//  2. Persist snapshot via hybridSnapshotStore (MetaKV atomic MultiSave or 2PC S3)
//  3. Update in-memory maps (SnapshotID2Info, SnapshotID2RefIndex, secondary indexes)
//
// Note: Caller must ensure snapshot name uniqueness before calling this method.
// If catalog save fails with an ambiguous outcome, pending protection is kept
// until a retry on the same snapshotID reconciles the catalog state.
func (sm *SnapshotMeta) SaveSnapshot(ctx context.Context, snapshot *snapshotstorage.SnapshotData) error {
	return sm.saveSnapshot(ctx, snapshot, 0)
}

func (sm *SnapshotMeta) saveSnapshot(ctx context.Context, snapshot *snapshotstorage.SnapshotData, legacyID int64) error {
	if snapshot == nil || snapshot.SnapshotInfo == nil {
		return merr.WrapErrServiceInternalMsg("snapshot data has no identity")
	}
	store := sm.getStore()
	snapshotID := snapshot.SnapshotInfo.GetId()
	if err := store.opLocks.LockContext(ctx, snapshotID); err != nil {
		return err
	}
	defer store.opLocks.Unlock(snapshotID)

	// Step 1: Extract segment IDs and build IDs for reference tracking once.
	// Also populate snapshotstorage.SnapshotData fields so they are persisted to S3 metadata.json
	// and reused by MetaKV payload encoding without recomputing.
	segmentIDs, buildIDs := snapshotstorage.CollectSnapshotReferenceIDs(snapshot)
	snapshot.SegmentIDs = segmentIDs
	snapshot.BuildIDs = buildIDs
	snapshot.StorageManifests = nil
	for _, segment := range snapshot.Segments {
		if segment.GetManifestPath() != "" {
			snapshot.StorageManifests = append(snapshot.StorageManifests, &datapb.StorageV2SegmentManifest{SegmentId: segment.GetSegmentId(), Manifest: segment.GetManifestPath()})
		}
	}

	// Step 2: Persist via hybridSnapshotStore (MetaKV atomic MultiSave for eligible small
	// snapshots, or existing 2PC object-storage flow).
	// Creates are serialized per collection. Keep the predecessor stable
	// through the two-key CAS and memory publication. Never hold pinMu for I/O.
	var replacement *snapshotReplacement
	var cleanup *dropSnapshotPlan
	if legacyID != 0 {
		if err := store.opLocks.LockContext(ctx, legacyID); err != nil {
			return err
		}
		defer store.opLocks.Unlock(legacyID)
		defer func() {
			if cleanup != nil {
				sm.cleanupRetiredSnapshot(ctx, cleanup)
			}
		}()
		lock := sm.getPinLock(legacyID)
		lock.Lock()
		defer lock.Unlock()
		legacy, ok := sm.SnapshotID2Info.Get(legacyID)
		if !ok || legacy.GetState() != datapb.SnapshotState_SnapshotStateCommitted || legacy.GetReplicable() || legacy.GetName() != snapshot.SnapshotInfo.GetName() || legacy.GetCollectionId() != snapshot.SnapshotInfo.GetCollectionId() {
			return merr.WrapErrServiceNotReadyMsg("snapshot %d changed during replacement", legacyID)
		}
		replacement = &snapshotReplacement{legacy: legacy, retiring: deletingSnapshot(legacy)}
	}
	committed, refsLoaded, ambiguous, err := store.Save(ctx, snapshot, replacement)
	if err != nil {
		if ambiguous {
			sm.recordPendingProtection(snapshotID, snapshot.SnapshotInfo.GetCompactionExpireTime(), snapshot.SegmentIDs, snapshot.BuildIDs)
			return errors.Mark(err, errAmbiguousSnapshotCommit)
		}
		return err
	}
	snapshot.SnapshotInfo = committed
	if committed.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
		snapshotstorage.ObserveWrite(ctx, "metaKV")
	} else {
		snapshotstorage.ObserveWrite(ctx, "objectStorage")
	}

	// Catalog committed — safe to insert into in-memory cache and register protection.
	if refsLoaded && replacement == nil {
		sm.adoptCommittedSnapshot(snapshot)
	} else {
		sm.adoptCommittedSnapshotWithRefState(snapshot, refsLoaded, replacement)
	}
	sm.clearPendingProtection(snapshotID)
	if replacement != nil && len(replacement.retiring.GetPinIds()) == 0 {
		cancel, done := store.beginDropGate(legacyID)
		cleanup = &dropSnapshotPlan{deleting: replacement.retiring, cancel: cancel, done: done}
		sm.forgetSnapshot(legacyID)
	}

	if mlog.LevelEnabled(mlog.DebugLevel) {
		mlog.Debug(ctx, "snapshot saved successfully",
			mlog.String("storageMode", committed.GetStorageMode().String()),
			mlog.String("s3Location", committed.GetS3Location()),
			mlog.Int("numSegments", len(snapshot.Segments)),
			mlog.Int("numIndexes", len(snapshot.Indexes)))
	}

	return nil
}

// DropSnapshot resolves legacy name-only requests once. All later steps,
// including retries and cleanup, operate on a single generation.
func (sm *SnapshotMeta) DropSnapshot(ctx context.Context, collectionID int64, snapshotName string) error {
	snapshot, err := sm.GetSnapshot(ctx, collectionID, snapshotName)
	if err != nil {
		mlog.Error(ctx, "failed to get snapshot by name", mlog.Err(err))
		return err
	}
	_, err = sm.dropSnapshot(ctx, collectionID, snapshotName, snapshot.GetId())
	return err
}

func (sm *SnapshotMeta) dropSnapshot(ctx context.Context, collectionID int64, name string, id int64) (bool, error) {
	store := sm.getStore()
	store.opLocks.Lock(id)
	defer store.opLocks.Unlock(id)
	current, ok := sm.SnapshotID2Info.Get(id)
	if !ok || current.GetState() == datapb.SnapshotState_SnapshotStateDeleting {
		return false, nil
	}
	if current.GetCollectionId() != collectionID || current.GetName() != name {
		return false, merr.WrapErrDataIntegrityMsg("snapshot ID %d does not match %d/%s", id, collectionID, name)
	}
	plan, err := sm.prepareDropSnapshotLocked(ctx, id, store)
	if err != nil {
		store.finishDropGate(id, false)
		return false, err
	}
	if plan != nil {
		sm.cleanupRetiredSnapshot(ctx, plan)
	}
	return true, nil
}

// The caller holds opLocks. A pinned retirement leaves materialization open.
func (sm *SnapshotMeta) cleanupRetiredSnapshot(ctx context.Context, plan *dropSnapshotPlan) {
	store := sm.getStore()
	defer store.finishDropGate(plan.deleting.GetId(), true)
	updated := plan.deleting
	// Drain a materialization outside the pin lock so no late PUT can land
	// after S3 deletion. GC takes over if the request is canceled.
	if plan.done != nil {
		plan.cancel()
		select {
		case <-plan.done:
		case <-ctx.Done():
			mlog.Warn(ctx, "context canceled while waiting for snapshot materialization, will be cleaned by GC",
				mlog.Int64("snapshotID", updated.GetId()), mlog.Err(ctx.Err()))
			return
		}
	}

	// Step 5 & 6: Delete S3 data and catalog record (may fail, GC will retry)
	if err := store.Delete(ctx, updated); err != nil {
		mlog.Warn(ctx, "failed to finish snapshot deletion, will be cleaned by GC",
			mlog.Int64("snapshotID", updated.GetId()),
			mlog.Err(err))
		return
	}

	mlog.Info(ctx, "snapshot deleted successfully", mlog.Int64("snapshotID", updated.GetId()))
}

type dropSnapshotPlan struct {
	deleting *datapb.SnapshotInfo
	cancel   context.CancelFunc
	done     <-chan struct{}
}

// prepareDropSnapshotLocked executes the per-snapshot pinLock critical section
// for DropSnapshot: pin check, drop-gate acquisition, zero-S3 MetaKV fast drop
// or Deleting transition, and in-memory eviction + unconditional protection rebuild.
// Release the pin lock before S3 I/O or waiting for materialization.
func (sm *SnapshotMeta) prepareDropSnapshotLocked(
	ctx context.Context,
	snapshotID int64,
	store *hybridSnapshotStore,
) (*dropSnapshotPlan, error) {
	lock := sm.getPinLock(snapshotID)
	lock.Lock()
	defer lock.Unlock()

	// Re-read under per-snapshot lock in case a concurrent writer just swapped.
	sm.pinMu.RLock()
	current, ok := sm.SnapshotID2Info.Get(snapshotID)
	sm.pinMu.RUnlock()
	if !ok {
		return nil, nil
	}

	// Replicas may still have local readers. Hide the name now and let
	// the last reader release the generation before closing the drop gate.
	if countActivePins(current) > 0 {
		updated := deletingSnapshot(current)
		_, _, err := sm.saveSnapshotInfoLocked(ctx, current, updated)
		return nil, err
	}

	// Non-blocking barrier preventing any new S3 materialization from starting.
	gateCancel, gateDone := store.beginDropGate(current.GetId())

	// Unmaterialized MetaKV snapshots with no in-flight S3 copy need zero S3
	// operations: atomically remove SnapshotInfo and SnapshotMetaKVPayload via CAS.
	var persistedDeleting *datapb.SnapshotInfo
	if current.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV && !current.GetS3Materialized() && gateDone == nil && store.payloadCatalog != nil {
		deleted, persisted, err := store.dropUnmaterializedMetaKV(ctx, current)
		if err != nil {
			if persisted != nil {
				sm.pinMu.Lock()
				sm.swapSnapshotInfoLocked(current, persisted)
				sm.pinMu.Unlock()
			}
			return nil, err
		}
		if deleted {
			sm.evictSnapshotLocked(current)
			store.finishDropGate(snapshotID, true)
			sm.pinLocks.Remove(current.GetId())
			return nil, nil
		}
		persistedDeleting = persisted
	}

	// Clone-and-swap: drop expired pins AND mark Deleting in a single
	// persisted state so the in-memory view can never disagree with etcd
	// during the IO window.
	updated := persistedDeleting
	if updated == nil {
		updated = cloneSnapshotInfo(current)
		updated.PinIds = nil
		updated.PinExpireAtMs = nil
		updated.State = datapb.SnapshotState_SnapshotStateDeleting
		if gateDone != nil && updated.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
			updated.S3Materialized = true
		}

		persisted, stillExists, err := sm.saveSnapshotInfoLocked(ctx, current, updated)
		if err != nil {
			mlog.Error(ctx, "failed to mark snapshot as deleting", mlog.Err(err))
			return nil, err
		}
		if !stillExists {
			store.finishDropGate(snapshotID, true)
			sm.pinLocks.Remove(current.GetId())
			return nil, nil
		}
		updated = persisted
	}

	if countActivePins(updated) > 0 {
		sm.pinMu.Lock()
		sm.swapSnapshotInfoLocked(current, updated)
		sm.pinMu.Unlock()
		store.finishDropGate(snapshotID, false)
		return nil, nil
	}
	// Evict the generation and its precise or coarse protection together.
	sm.evictSnapshotFromMemoryLocked(current)
	sm.pinLocks.Remove(updated.GetId())
	return &dropSnapshotPlan{deleting: updated, cancel: gateCancel, done: gateDone}, nil
}

func deletingSnapshot(current *datapb.SnapshotInfo) *datapb.SnapshotInfo {
	updated := cloneSnapshotInfo(current)
	pruneExpiredPins(updated, time.Now().UnixMilli())
	updated.State = datapb.SnapshotState_SnapshotStateDeleting
	return updated
}

// forgetSnapshot runs under the generation lock, only after its last pin is
// gone. Never touch the name index here, it may already point to a successor.
func (sm *SnapshotMeta) forgetSnapshot(id int64) {
	sm.SegmentProtectionMu.Lock()
	defer sm.SegmentProtectionMu.Unlock()
	sm.pinMu.Lock()
	info, exists := sm.SnapshotID2Info.Get(id)
	ref, _ := sm.SnapshotID2RefIndex.Get(id)
	sm.SnapshotID2Info.Remove(id)
	sm.SnapshotID2RefIndex.Remove(id)
	sm.pinMu.Unlock()
	sm.pinLocks.Remove(id)
	if !sm.protectionRefCountsReady || !exists {
		sm.rebuildAllSegmentProtectionLocked()
		return
	}
	sm.evictSnapshotProtectionLocked(info, ref)
}

// DropSnapshotsByCollection retires the generations visible at cascade start.
// Existing pins retain exactly the same protection as for an individual drop.
func (sm *SnapshotMeta) DropSnapshotsByCollection(ctx context.Context, collectionID int64) ([]string, error) {
	sm.collectionIndexMu.RLock()
	snapshotIDs, _ := sm.CollectionID2Snapshots.Get(collectionID)
	ids := snapshotIDs.Collect()
	sm.collectionIndexMu.RUnlock()

	var errs []error
	var dropped []string
	for _, id := range ids {
		if info, ok := sm.SnapshotID2Info.Get(id); ok {
			retired, err := sm.dropSnapshot(ctx, collectionID, info.GetName(), id)
			if err != nil {
				errs = append(errs, err)
			} else if retired {
				dropped = append(dropped, info.GetName())
			}
		}
	}
	if len(errs) > 0 {
		return dropped, merr.Wrapf(merr.Combine(errs...), "failed to drop %d/%d snapshots for collection %d", len(errs), len(ids), collectionID)
	}
	return dropped, nil
}

// ListSnapshots returns detached summaries filtered by collection and/or partition.
//
// This provides fast snapshot listing by querying the in-memory cache without
// accessing catalog or S3. Supports flexible filtering:
//   - collectionID <= 0: List all collections
//   - collectionID > 0: List only this collection (uses O(M) index lookup where M=snapshots in collection)
//   - partitionID <= 0: List all partitions in the collection
//   - partitionID > 0: List only snapshots containing this partition
//
// When collectionID is specified, uses the collectionID2Snapshots index for
// efficient lookup instead of scanning all snapshots.
//
// Parameters:
//   - ctx: Context for cancellation (currently unused but reserved for future)
//   - collectionID: Filter by collection ID, or <= 0 for all collections
//   - partitionID: Filter by partition ID, or <= 0 for all partitions
//
// Returns:
//   - []*datapb.SnapshotSummary: Detached summaries matching the filter criteria
//   - error: Always returns nil (reserved for future error handling)
func (sm *SnapshotMeta) ListSnapshots(ctx context.Context, collectionID int64, partitionID int64) ([]*datapb.SnapshotSummary, error) {
	sm.pinMu.RLock()
	defer sm.pinMu.RUnlock()
	ret := make([]*datapb.SnapshotSummary, 0)

	// If collectionID is specified, use index for O(M) lookup instead of O(N)
	if collectionID > 0 {
		// Acquire read lock to protect UniqueSet iteration from concurrent modifications
		sm.collectionIndexMu.RLock()
		snapshotIDs, ok := sm.CollectionID2Snapshots.Get(collectionID)
		if !ok {
			sm.collectionIndexMu.RUnlock()
			return ret, nil // No snapshots for this collection
		}

		// Iterate only snapshots in this collection
		snapshotIDs.Range(func(snapshotID int64) bool {
			info, ok := sm.SnapshotID2Info.Get(snapshotID)
			if !ok || info.GetState() == datapb.SnapshotState_SnapshotStateDeleting {
				return true // Continue iteration (index inconsistency, skip)
			}

			// Check partition filter
			if partitionID <= 0 || slices.Contains(info.GetPartitionIds(), partitionID) {
				ret = append(ret, &datapb.SnapshotSummary{
					Name:        info.GetName(),
					CreateTs:    info.GetCreateTs(),
					Description: info.GetDescription(),
				})
			}
			return true
		})
		sm.collectionIndexMu.RUnlock()
		return ret, nil
	}

	// No collectionID filter: scan all snapshots
	sm.SnapshotID2Info.Range(func(id UniqueID, info *datapb.SnapshotInfo) bool {
		// Check partition filter (snapshot contains this partition)
		partitionMatch := partitionID <= 0 || slices.Contains(info.GetPartitionIds(), partitionID)

		if partitionMatch && info.GetState() != datapb.SnapshotState_SnapshotStateDeleting {
			ret = append(ret, &datapb.SnapshotSummary{
				Name:        info.GetName(),
				CreateTs:    info.GetCreateTs(),
				Description: info.GetDescription(),
			})
		}
		return true // Continue iteration
	})

	return ret, nil
}

// GetSnapshot returns basic snapshot metadata by name.
//
// This is a lightweight operation that only accesses the in-memory cache,
// returning the SnapshotInfo metadata without reading the complete snapshot
// data from S3. Use this when you only need snapshot metadata (ID, collection,
// partitions, S3 location) and not the full segment/index data.
//
// For complete snapshot data including segments and indexes, use ReadSnapshotData instead.
//
// Parameters:
//   - ctx: Context for cancellation (currently unused but reserved for future)
//   - snapshotName: Unique name of the snapshot to retrieve
//
// Returns:
//   - *datapb.SnapshotInfo: Basic snapshot metadata (name, ID, collection, partitions, S3 location)
//   - error: Error if snapshot not found
func (sm *SnapshotMeta) GetSnapshot(ctx context.Context, collectionID int64, snapshotName string) (*datapb.SnapshotInfo, error) {
	sm.pinMu.RLock()
	defer sm.pinMu.RUnlock()
	return sm.getSnapshotByName(ctx, collectionID, snapshotName)
}

// ReadSnapshotData reads the complete snapshot data including segments and indexes from S3.
//
// This is a heavyweight operation that:
//  1. Looks up snapshot metadata in memory cache
//  2. Reads complete snapshot data from S3 (segments, indexes, schema)
//  3. Returns the full snapshotstorage.SnapshotData structure
//
// Use this when you need the complete snapshot data for operations like restore.
// For just metadata, use GetSnapshot instead to avoid the S3 read cost.
//
// Process flow:
//  1. Lookup snapshot by name in memory cache to get S3 location
//  2. Read complete snapshot data from S3 using the location
//  3. Merge S3 location from memory into the returned data
//
// Parameters:
//   - ctx: Context for cancellation and timeout control
//   - snapshotName: Unique name of the snapshot to read
//   - includeSegments: If true, reads segment manifest files from S3; if false, only reads metadata.json
//
// Returns:
//   - *snapshotstorage.SnapshotData: Snapshot data (segments only populated when includeSegments=true;
//     SegmentIDs always populated for new format snapshots)
//   - error: Error if snapshot not found or S3 read fails
func (sm *SnapshotMeta) ReadSnapshotData(ctx context.Context, collectionID int64, snapshotName string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
	snapshotInfo, err := sm.GetSnapshot(ctx, collectionID, snapshotName)
	if err != nil {
		mlog.Error(ctx, "failed to get snapshot by name", mlog.Err(err))
		return nil, err
	}
	return sm.readSnapshotData(ctx, snapshotInfo, includeSegments)
}

// ReadSnapshotDataByID reads an exact generation. Only existing holders may
// access a retired generation while its pins still protect the source files.
func (sm *SnapshotMeta) ReadSnapshotDataByID(ctx context.Context, collectionID int64, name string, includeSegments bool, id int64) (*snapshotstorage.SnapshotData, error) {
	info, ok := sm.SnapshotID2Info.Get(id)
	if !ok || info.GetCollectionId() != collectionID || info.GetName() != name ||
		(info.GetState() == datapb.SnapshotState_SnapshotStateDeleting && countActivePins(info) == 0) {
		return nil, merr.WrapErrSnapshotNotFound(name, fmt.Sprintf("snapshot ID %d", id))
	}
	return sm.readSnapshotData(ctx, info, includeSegments)
}

// snapshotForPin never resolves a positive pin by name, even on failure.
// A legacy job without a pin retains the old name lookup.
func (sm *SnapshotMeta) snapshotForPin(ctx context.Context, collectionID int64, name string, pinID int64) (*datapb.SnapshotInfo, error) {
	if pinID == 0 {
		return sm.GetSnapshot(ctx, collectionID, name)
	}
	info := sm.activePinSnapshot(pinID)
	if info != nil && info.GetCollectionId() == collectionID && info.GetName() == name {
		return info, nil
	}
	return nil, merr.WrapErrSnapshotNotFound(name, fmt.Sprintf("snapshot pin %d is no longer active", pinID))
}

func (sm *SnapshotMeta) ReadSnapshotDataByPin(ctx context.Context, collectionID int64, name string, includeSegments bool, pinID int64) (*snapshotstorage.SnapshotData, error) {
	if pinID == 0 {
		return sm.ReadSnapshotData(ctx, collectionID, name, includeSegments)
	}
	info, err := sm.snapshotForPin(ctx, collectionID, name, pinID)
	if err != nil {
		return nil, err
	}
	return sm.readSnapshotData(ctx, info, includeSegments)
}

func (sm *SnapshotMeta) readSnapshotData(ctx context.Context, snapshotInfo *datapb.SnapshotInfo, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
	collectionID := snapshotInfo.GetCollectionId()
	mlog.Info(ctx, "got snapshot from memory before ReadSnapshot",
		mlog.String("name", snapshotInfo.GetName()),
		mlog.Int64("id", snapshotInfo.GetId()),
		mlog.String("s3_location_from_memory", snapshotstorage.RedactSnapshotObjectPath(snapshotInfo.GetS3Location())))

	// Step 2: Read snapshot data via hybridSnapshotStore (MetaKV or S3)
	snapshotData, err := sm.getStore().Load(ctx, snapshotInfo, includeSegments)
	if err != nil {
		mlog.Error(ctx, "failed to read snapshot data", mlog.Err(err))
		return nil, err
	}
	// Named, referenced snapshots point at this instance's storage. Older
	// snapshots retain relative V3 manifest bases whose files remain under the
	// legacy local prefix. Resolve only the returned view to their absolute paths;
	// the stored snapshot is immutable, and foreign/self-contained layouts use other roots.
	if local, ok := sm.chunkManager.(*storage.LocalChunkManager); ok && snapshotData.Layout == datapb.SnapshotLayout_SnapshotLayoutReferenced {
		for _, segment := range snapshotData.Segments {
			if segment.GetStorageVersion() != storage.StorageV3 || segment.GetManifestPath() == "" {
				continue
			}
			manifestPath, err := meta.NormalizeLocalManifestPath(segment.GetManifestPath(), local.RootPath(),
				Params.MinioCfg.RootPath.GetValue(), collectionID, segment.GetPartitionId(), segment.GetSegmentId())
			if err != nil {
				return nil, merr.Wrapf(err, "normalize local snapshot %d segment %d manifest", snapshotInfo.GetId(), segment.GetSegmentId())
			}
			segment.ManifestPath = manifestPath
		}
	}

	// Step 3: Merge S3 location from memory into returned data
	snapshotData.SnapshotInfo.S3Location = snapshotInfo.S3Location

	if includeSegments && snapshotData.IndexFilesFromManifest {
		if err := snapshotstorage.ResolveSnapshotIndexFilesWithStats(ctx, snapshotData, meta.CreateStorageConfig(), sm.readManifestIndexes, sm.readManifestSnapshotMeta); err != nil {
			return nil, err
		}
	}
	return snapshotData, nil
}

func (sm *SnapshotMeta) ReadExternalSnapshotDataWithChunkManager(
	ctx context.Context,
	cm storage.ChunkManager,
	snapshotS3Location string,
	includeSegments bool,
) (*snapshotstorage.SnapshotData, error) {
	if cm == nil {
		return nil, merr.WrapErrServiceInternalMsg("chunk manager cannot be nil")
	}
	if err := snapshotstorage.ValidateSnapshotObjectPathForBucket(cm, "snapshot_s3_location", snapshotS3Location, ""); err != nil {
		return nil, err
	}
	snapshotData, err := snapshotstorage.NewSnapshotReader(cm, snapshotstorage.WithManifestReadPermits(snapshotManifestReadPermits)).ReadSnapshot(ctx, snapshotS3Location, includeSegments)
	if err != nil {
		return nil, err
	}
	if err := snapshotstorage.ValidateSnapshotMetadataLocation(snapshotS3Location, snapshotData.SnapshotInfo); err != nil {
		return nil, err
	}
	snapshotData.SnapshotInfo.S3Location = snapshotS3Location
	return snapshotData, nil
}

func (sm *SnapshotMeta) ReadAndValidateExternalSnapshotDataWithChunkManager(
	ctx context.Context,
	cm storage.ChunkManager,
	storageConfig *indexpb.StorageConfig,
	snapshotS3Location string,
	includeSegments bool,
) (*snapshotstorage.SnapshotData, error) {
	snapshotData, err := sm.ReadExternalSnapshotDataWithChunkManager(ctx, cm, snapshotS3Location, includeSegments)
	if err != nil {
		return nil, err
	}
	if includeSegments {
		if err := snapshotstorage.ResolveSnapshotIndexFiles(ctx, snapshotData, storageConfig, sm.readManifestIndexes); err != nil {
			return nil, err
		}
		if err := snapshotstorage.ValidateExternalSnapshotDataFiles(
			ctx,
			snapshotS3Location,
			snapshotData,
		); err != nil {
			return nil, merr.Wrap(err, "invalid external snapshot data files")
		}
	}
	return snapshotData, nil
}

// getSnapshotByName is an internal helper that looks up snapshot metadata by name within a collection.
//
// This uses the per-collection snapshotName2ID index for O(1) lookup instead of scanning.
//
// Parameters:
//   - ctx: Context for cancellation (currently unused but reserved for future)
//   - collectionID: Collection ID to scope the name lookup
//   - snapshotName: Name of the snapshot to find (unique within collection)
//
// Returns:
//   - *datapb.SnapshotInfo: Snapshot metadata if found
//   - error: Error if snapshot not found
func (sm *SnapshotMeta) getSnapshotByName(ctx context.Context, collectionID int64, snapshotName string) (*datapb.SnapshotInfo, error) {
	// O(1) lookup using per-collection name index
	nameMap, ok := sm.SnapshotName2ID.Get(collectionID)
	if !ok {
		return nil, merr.WrapErrSnapshotNotFound(snapshotName, fmt.Sprintf("collection %d", collectionID))
	}

	snapshotID, ok := nameMap.Get(snapshotName)
	if !ok {
		return nil, merr.WrapErrSnapshotNotFound(snapshotName, fmt.Sprintf("collection %d", collectionID))
	}

	// O(1) lookup from primary index
	info, ok := sm.SnapshotID2Info.Get(snapshotID)
	if !ok || info.GetState() == datapb.SnapshotState_SnapshotStateDeleting {
		// A concurrent create may have reused the name since the first read.
		sm.collectionIndexMu.Lock()
		if id, exists := nameMap.Get(snapshotName); exists && id == snapshotID {
			nameMap.Remove(snapshotName)
		}
		sm.collectionIndexMu.Unlock()
		return nil, merr.WrapErrSnapshotNotFound(snapshotName, fmt.Sprintf("collection %d", collectionID))
	}

	return info, nil
}

// GetPendingAndDeletingSnapshots lists timed-out PENDING snapshots and all
// DELETING snapshots in a single catalog scan for GC.
func (sm *SnapshotMeta) GetPendingAndDeletingSnapshots(
	ctx context.Context,
	pendingTimeout time.Duration,
) ([]*datapb.SnapshotInfo, []*datapb.SnapshotInfo, error) {
	snapshots, err := metastore.ListValues[*datapb.SnapshotInfo](ctx, sm.catalog, metastore.SnapshotType, nil)
	if err != nil {
		return nil, nil, merr.Wrap(err, "failed to list snapshots from catalog")
	}

	now := time.Now().UnixMilli()
	pendingSnapshots := make([]*datapb.SnapshotInfo, 0)
	deletingSnapshots := make([]*datapb.SnapshotInfo, 0)
	for _, snapshot := range snapshots {
		switch snapshot.GetState() {
		case datapb.SnapshotState_SnapshotStatePending:
			if now-snapshot.GetPendingStartTime() >= pendingTimeout.Milliseconds() {
				pendingSnapshots = append(pendingSnapshots, snapshot)
			}
		case datapb.SnapshotState_SnapshotStateDeleting:
			deletingSnapshots = append(deletingSnapshots, snapshot)
		}
	}
	return pendingSnapshots, deletingSnapshots, nil
}

// GetPendingSnapshots returns all snapshots that are in PENDING state.
// This is used by GC to find orphaned snapshots that need cleanup.
// Only returns snapshots that have exceeded the pending timeout.
//
// Parameters:
//   - ctx: Context for cancellation and timeout control
//   - pendingTimeout: Duration after which a pending snapshot is considered orphaned
//
// Returns:
//   - []*datapb.SnapshotInfo: List of pending snapshots that have exceeded timeout
//   - error: Error if catalog list fails
func (sm *SnapshotMeta) GetPendingSnapshots(ctx context.Context, pendingTimeout time.Duration) ([]*datapb.SnapshotInfo, error) {
	pendingSnapshots, _, err := sm.GetPendingAndDeletingSnapshots(ctx, pendingTimeout)
	return pendingSnapshots, err
}

// TryCleanupPendingSnapshot serializes stale PENDING cleanup against concurrent
// WAL replays on the same snapshotID, claiming PENDING -> DELETING via CAS
// before deleting S3 files and dropping the catalog entry.
func (sm *SnapshotMeta) TryCleanupPendingSnapshot(
	ctx context.Context,
	snapshot *datapb.SnapshotInfo,
	pendingTimeout time.Duration,
	deleteS3 func(context.Context) error,
) (bool, error) {
	if snapshot == nil || snapshot.GetState() != datapb.SnapshotState_SnapshotStatePending {
		return false, nil
	}
	return sm.cleanupSnapshot(ctx, snapshot, pendingTimeout, deleteS3)
}

// GetDeletingSnapshots returns all snapshots in DELETING state.
//
// These are snapshots that were marked for deletion but the S3 cleanup
// was not completed (e.g., due to network failure or process crash).
// GC should clean up these snapshots by deleting S3 data and catalog records.
//
// Parameters:
//   - ctx: Context for cancellation and timeout control
//
// Returns:
//   - []*datapb.SnapshotInfo: List of snapshots in DELETING state
//   - error: Error if catalog query fails
func (sm *SnapshotMeta) GetDeletingSnapshots(ctx context.Context) ([]*datapb.SnapshotInfo, error) {
	_, deletingSnapshots, err := sm.GetPendingAndDeletingSnapshots(ctx, 0)
	return deletingSnapshots, err
}

// Serialize the durable claim with pin updates and the materialization intent.
// Once empty, a deleting generation cannot acquire new pins or start S3 I/O.
func (sm *SnapshotMeta) claimUnpinnedSnapshot(ctx context.Context, snapshot *datapb.SnapshotInfo, timeout time.Duration) (*datapb.SnapshotInfo, error) {
	id := snapshot.GetId()
	lock := sm.getPinLock(id)
	lock.Lock()
	defer lock.Unlock()
	resident, ok := sm.SnapshotID2Info.Get(id)
	if !ok {
		defer sm.pinLocks.Remove(id)
	}
	store := sm.getStore()
	current, err := store.claimCleanup(ctx, snapshot, timeout)
	if current == nil || err != nil {
		return nil, err
	}
	if ok && store.payloadCatalog == nil {
		if resident.GetState() != datapb.SnapshotState_SnapshotStateDeleting {
			return nil, nil
		}
		current = resident
	} else if ok && !proto.Equal(resident, current) {
		// GC can observe a committed retirement before a timed-out writer
		// reconciles it. Retire the stale name and pin indexes as well.
		sm.pinMu.Lock()
		sm.swapSnapshotInfoLocked(resident, current)
		sm.pinMu.Unlock()
	}
	if ok && len(current.GetPinIds()) > 0 {
		updated := deletingSnapshot(current)
		if len(updated.GetPinIds()) != len(current.GetPinIds()) {
			persisted, exists, err := sm.saveSnapshotInfoLocked(ctx, current, updated)
			if err != nil || !exists {
				return nil, err
			}
			current = persisted
		}
	}
	if countActivePins(current) > 0 {
		return nil, nil
	}
	return current, nil
}

// CancelAndCheckMaterializing evicts any stale in-memory cache for a DELETING
// snapshot under its per-snapshot lock, installs a persistent drop gate so no
// new materialization can start while GC cleans S3 and MetaKV, cancels any
// in-flight writer, and reports whether that writer is still active.
func (sm *SnapshotMeta) CancelAndCheckMaterializing(snapshotID int64) bool {
	lock := sm.getPinLock(snapshotID)
	lock.Lock()
	defer lock.Unlock()

	sm.pinMu.RLock()
	current, ok := sm.SnapshotID2Info.Get(snapshotID)
	sm.pinMu.RUnlock()
	if ok && current.GetState() != datapb.SnapshotState_SnapshotStateDeleting {
		sm.evictSnapshotFromMemoryLocked(current)
	}
	return sm.getStore().cancelAndCheckMaterializing(snapshotID)
}

// CleanupDeletingSnapshot retries a durable deletion only if the scanned
// record is still current. Even eviction must wait for this check: a replay
// may already have reused the same snapshot ID.
func (sm *SnapshotMeta) CleanupDeletingSnapshot(ctx context.Context, snapshot *datapb.SnapshotInfo, deleteS3 func(context.Context) error) (bool, error) {
	if snapshot == nil || snapshot.GetState() != datapb.SnapshotState_SnapshotStateDeleting {
		return false, nil
	}
	return sm.cleanupSnapshot(ctx, snapshot, 0, deleteS3)
}

func (sm *SnapshotMeta) cleanupSnapshot(ctx context.Context, snapshot *datapb.SnapshotInfo, pendingTimeout time.Duration, deleteS3 func(context.Context) error) (bool, error) {
	store := sm.getStore()
	id := snapshot.GetId()
	store.opLocks.Lock(id)
	defer store.opLocks.Unlock(id)
	current, err := sm.claimUnpinnedSnapshot(ctx, snapshot, pendingTimeout)
	if err != nil || current == nil {
		return false, err
	}
	sm.clearPendingProtection(id)
	isMetaKV := current.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV
	if isMetaKV && sm.CancelAndCheckMaterializing(id) {
		return false, nil
	}
	if (!isMetaKV || current.GetS3Materialized()) && deleteS3 != nil {
		if err := deleteS3(ctx); err != nil {
			return false, err
		}
	}
	if err := store.deleteRecords(ctx, current); err != nil {
		return false, err
	}
	if sm.SnapshotID2Info.Contain(id) {
		lock := sm.getPinLock(id)
		lock.Lock()
		sm.forgetSnapshot(id)
		lock.Unlock()
	}
	if isMetaKV {
		store.finishDropGate(id, true)
		sm.pinLocks.Remove(id)
	}
	return true, nil
}

// EnsureSnapshotS3Location publishes a read-only S3 copy of a MetaKV snapshot
// on demand and returns its readable S3 metadata path.
func (sm *SnapshotMeta) EnsureSnapshotS3Location(ctx context.Context, info *datapb.SnapshotInfo) (string, error) {
	lifecycle := sm.loaderCtx
	if lifecycle == nil {
		lifecycle = context.Background()
	}
	return sm.getStore().EnsureS3Location(ctx, lifecycle, info, sm.prepareMaterialization)
}

// Persist the cleanup intent under the pin lock, then release it before S3 IO.
func (sm *SnapshotMeta) prepareMaterialization(ctx context.Context, id int64) (*datapb.SnapshotInfo, bool, error) {
	lock := sm.getPinLock(id)
	lock.Lock()
	defer lock.Unlock()
	current, exists := sm.SnapshotID2Info.Get(id)
	if !exists || (current.GetState() == datapb.SnapshotState_SnapshotStateDeleting && countActivePins(current) == 0) {
		return nil, false, merr.WrapErrSnapshotNotFound(fmt.Sprint(id), "snapshot not found")
	}
	if current.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage || current.GetS3Materialized() {
		return current, true, nil
	}
	marked := cloneSnapshotInfo(current)
	marked.S3Materialized = true
	persisted, exists, err := sm.saveSnapshotInfoLocked(ctx, current, marked)
	if err != nil {
		return nil, false, merr.Wrap(err, "failed to persist snapshot S3 materialization intent")
	}
	if !exists {
		return nil, false, merr.WrapErrSnapshotNotFound(fmt.Sprint(id), "snapshot not found")
	}
	return persisted, false, nil
}

// addToSecondaryIndexes adds a snapshot to the secondary indexes (name and collection).
// This should be called after inserting into the primary indexes (snapshotID2Info and snapshotID2RefIndex).
func (sm *SnapshotMeta) addToSecondaryIndexes(snapshotInfo *datapb.SnapshotInfo) {
	// Add to name index (per-collection, thread-safe via ConcurrentMap)
	sm.collectionIndexMu.Lock()
	defer sm.collectionIndexMu.Unlock()
	collID := snapshotInfo.GetCollectionId()
	nameMap, _ := sm.SnapshotName2ID.GetOrInsert(collID, typeutil.NewConcurrentMap[string, UniqueID]())
	nameMap.Insert(snapshotInfo.GetName(), snapshotInfo.GetId())

	// Add to collection index (requires lock since UniqueSet is not thread-safe)

	collectionID := snapshotInfo.GetCollectionId()
	snapshotIDs, ok := sm.CollectionID2Snapshots.Get(collectionID)
	if !ok {
		snapshotIDs = typeutil.NewUniqueSet()
	}
	if !snapshotIDs.Contain(snapshotInfo.GetId()) {
		snapshotIDs.Insert(snapshotInfo.GetId())
		if sm.snapshotNameCounts == nil {
			sm.snapshotNameCounts = make(map[string]int)
		}
		sm.snapshotNameCounts[snapshotInfo.GetName()]++
		sm.totalSnapshots++
	}
	sm.CollectionID2Snapshots.Insert(collectionID, snapshotIDs)
	sm.updateSnapshotCountMetricLocked(collectionID, snapshotIDs.Len())
}

// removeFromSecondaryIndexes hides the name and collection listing while
// leaving the ID and reference index available to existing readers.
func (sm *SnapshotMeta) removeFromSecondaryIndexes(snapshotInfo *datapb.SnapshotInfo) {
	// Remove from name index (per-collection, thread-safe via ConcurrentMap).
	// Do NOT remove empty nameMap to avoid TOCTOU race with concurrent addToSecondaryIndexes.
	sm.collectionIndexMu.Lock()
	defer sm.collectionIndexMu.Unlock()
	collID := snapshotInfo.GetCollectionId()
	if nameMap, ok := sm.SnapshotName2ID.Get(collID); ok {
		if id, exists := nameMap.Get(snapshotInfo.GetName()); exists && id == snapshotInfo.GetId() {
			nameMap.Remove(snapshotInfo.GetName())
		}
	}

	// Remove from collection index (requires lock since UniqueSet is not thread-safe)

	collectionID := snapshotInfo.GetCollectionId()
	snapshotIDs, ok := sm.CollectionID2Snapshots.Get(collectionID)
	if !ok {
		return
	}
	if snapshotIDs.Contain(snapshotInfo.GetId()) {
		name := snapshotInfo.GetName()
		if sm.snapshotNameCounts[name] <= 1 {
			delete(sm.snapshotNameCounts, name)
		} else {
			sm.snapshotNameCounts[name]--
		}
		snapshotIDs.Remove(snapshotInfo.GetId())
		if sm.totalSnapshots > 0 {
			sm.totalSnapshots--
		}
	}
	// Clean up empty collection entry or update the map
	if snapshotIDs.Len() == 0 {
		sm.CollectionID2Snapshots.Remove(collectionID)
	} else {
		sm.CollectionID2Snapshots.Insert(collectionID, snapshotIDs)
	}
	sm.updateSnapshotCountMetricLocked(collectionID, snapshotIDs.Len())
}

func (sm *SnapshotMeta) updateSnapshotCountMetricLocked(collectionID int64, collectionCount int) {
	if metrics.IsCollectionLevelMetricsAggregateMode() {
		metrics.DataCoordSnapshotCount.WithLabelValues(metrics.AllLabel).Set(float64(sm.totalSnapshots))
		return
	}
	if collectionCount == 0 {
		metrics.DataCoordSnapshotCount.DeleteLabelValues(strconv.FormatInt(collectionID, 10))
		return
	}
	metrics.DataCoordSnapshotCount.WithLabelValues(strconv.FormatInt(collectionID, 10)).Set(float64(collectionCount))
}

func (sm *SnapshotMeta) HasSnapshotName(name string) bool {
	sm.collectionIndexMu.RLock()
	defer sm.collectionIndexMu.RUnlock()
	return sm.snapshotNameCounts[name] > 0
}

// ListCollectionIDsBySnapshotName returns the distinct collection IDs that
// currently hold a committed snapshot with the given name.
func (sm *SnapshotMeta) ListCollectionIDsBySnapshotName(name string) []int64 {
	if sm == nil || name == "" {
		return nil
	}
	var collIDs []int64
	sm.SnapshotName2ID.Range(func(collID UniqueID, names *typeutil.ConcurrentMap[string, UniqueID]) bool {
		id, ok := names.Get(name)
		if !ok {
			return true
		}
		if info, ok := sm.SnapshotID2Info.Get(id); ok && info.GetState() == datapb.SnapshotState_SnapshotStateCommitted {
			collIDs = append(collIDs, collID)
		}
		return true
	})
	return collIDs
}

func (sm *SnapshotMeta) BatchCreatedAt(id int64) uint64 {
	if sm == nil || id < 0 || sm.BatchCollectionCreatedAt == nil {
		return 0
	}
	return sm.BatchCollectionCreatedAt(id)
}

func (sm *SnapshotMeta) batchProtected(id int64) bool {
	// Read pending before active. The broadcaster forgets the barrier only
	// after AckAll publishes the job, including on a recovering secondary.
	if broadcast.HasPendingBroadcast(0, message.MessageTypeCreateAllSnapshots) {
		return true
	}
	if sm.BatchJobs == nil || sm.BatchJobs.ActiveCount() == 0 {
		return false
	}
	return sm.BatchJobs.IsCollectionProtected(id, sm.BatchCreatedAt(id))
}

func (sm *SnapshotMeta) IsCollectionL0CompactionBlocked(id int64) bool {
	sm.SegmentProtectionMu.RLock()
	defer sm.SegmentProtectionMu.RUnlock()
	// Private restore L0 materialization must finish before the replica
	// can serve the snapshot. The collection has no visible rows yet.
	return sm.SnapshotPendingCollections.Contain(id) || (sm.batchProtected(id) && sm.BatchCreatedAt(id) != math.MaxUint64)
}

// IsCollectionCompactionBlocked checks if compaction is blocked for a collection.
// Returns true if:
//   - A protected snapshot's RefIndex hasn't been loaded yet (fail-closed), OR
//   - The collection is currently in the process of creating a snapshot (intent-based blocking).
func (sm *SnapshotMeta) IsCollectionCompactionBlocked(collectionID int64) bool {
	sm.SegmentProtectionMu.RLock()
	defer sm.SegmentProtectionMu.RUnlock()
	return sm.batchProtected(collectionID) || sm.CompactionBlockedCollections.Contain(collectionID) ||
		sm.SnapshotPendingCollections.Contain(collectionID)
}

// GetActiveCollectionIDs returns the set of collection IDs that have non-Deleting snapshots.
// Used by GC for orphan snapshot detection.
func (sm *SnapshotMeta) GetActiveCollectionIDs() []int64 {
	collections := typeutil.NewSet[int64]()
	sm.SnapshotID2Info.Range(func(id UniqueID, info *datapb.SnapshotInfo) bool {
		if info.GetState() != datapb.SnapshotState_SnapshotStateDeleting {
			collections.Insert(info.GetCollectionId())
		}
		return true
	})
	return collections.Collect()
}

// GetSnapshotByBuildID returns all snapshot IDs that reference a given build ID.
//
// This is used for garbage collection safety: before deleting index files for a build,
// check if any snapshots reference it. If snapshots exist, the files cannot be deleted.
//
// BuildID identifies a specific index build task, providing precise file-level protection.
//
// Caller should check IsAllRefIndexLoaded or IsRefIndexLoadedForCollection first.
//
// Parameters:
//   - buildID: Build ID to search for in snapshots
//
// Returns:
//   - []UniqueID: List of snapshot IDs that contain this build ID (empty if none)
func (sm *SnapshotMeta) GetSnapshotByBuildID(buildID UniqueID) []UniqueID {
	snapshotIDs := make([]UniqueID, 0)

	sm.SnapshotID2RefIndex.Range(func(id UniqueID, refIndex *SnapshotRefIndex) bool {
		if refIndex.ContainsBuildID(buildID) {
			snapshotIDs = append(snapshotIDs, id)
		}
		return true
	})

	return snapshotIDs
}

type indexGCGroup struct {
	active  int
	drained chan struct{}
}

const unknownIndexGCCollectionID = -1

// TryGuardIndexGC admits a deletion only when no snapshot is pending for the
// collection. With a negative collection ID the owner is unknown, so admission
// requires no pending snapshots across all collections. The caller must still
// check the pins for the objects it deletes.
func (sm *SnapshotMeta) TryGuardIndexGC(collectionID int64) (release func(), ok bool) {
	sm.SegmentProtectionMu.Lock()
	defer sm.SegmentProtectionMu.Unlock()
	if sm.batchProtected(collectionID) {
		return nil, false
	}
	if collectionID < 0 {
		if sm.SnapshotPendingCollections.Len() != 0 {
			return nil, false
		}
		collectionID = unknownIndexGCCollectionID
	} else if sm.SnapshotPendingCollections.Contain(collectionID) {
		return nil, false
	}
	if sm.activeIndexGC == nil {
		sm.activeIndexGC = make(map[int64]indexGCGroup)
	}
	group := sm.activeIndexGC[collectionID]
	group.active++
	sm.activeIndexGC[collectionID] = group
	return func() {
		sm.SegmentProtectionMu.Lock()
		defer sm.SegmentProtectionMu.Unlock()
		group := sm.activeIndexGC[collectionID]
		group.active--
		if group.active == 0 {
			delete(sm.activeIndexGC, collectionID)
			if group.drained != nil {
				close(group.drained)
			}
		} else {
			sm.activeIndexGC[collectionID] = group
		}
	}, true
}

// SetSnapshotPending blocks compaction commit and new index reclamation until
// ClearSnapshotPending. Snapshot creation must wait for both groups of active
// deletions before selecting segments and indexes. Nil means the group is idle.
func (sm *SnapshotMeta) SetSnapshotPending(collectionID int64) (collectionGC, orphanGC <-chan struct{}) {
	sm.SegmentProtectionMu.Lock()
	defer sm.SegmentProtectionMu.Unlock()
	if sm.SnapshotPendingCollections == nil {
		sm.SnapshotPendingCollections = typeutil.NewUniqueSet()
	}
	sm.SnapshotPendingCollections.Insert(collectionID)
	return sm.indexGCDrainLocked(collectionID), sm.indexGCDrainLocked(unknownIndexGCCollectionID)
}

func (sm *SnapshotMeta) indexGCDrainLocked(collectionID int64) <-chan struct{} {
	group, active := sm.activeIndexGC[collectionID]
	if !active {
		return nil
	}
	if group.drained == nil {
		group.drained = make(chan struct{})
		sm.activeIndexGC[collectionID] = group
	}
	return group.drained
}

// ClearSnapshotPending removes the pending snapshot mark for a collection,
// unblocking compaction and index reclamation.
func (sm *SnapshotMeta) ClearSnapshotPending(collectionID int64) {
	sm.SegmentProtectionMu.Lock()
	defer sm.SegmentProtectionMu.Unlock()
	sm.SnapshotPendingCollections.Remove(collectionID)
}

// IsOrphanGCBlocked reports whether orphan GC without a collection context must
// fail closed because any collection has an unloaded RefIndex or a pending
// snapshot creation.
func (sm *SnapshotMeta) IsOrphanGCBlocked() bool {
	sm.SegmentProtectionMu.RLock()
	defer sm.SegmentProtectionMu.RUnlock()
	return sm.gcBlockedCollections.Len() > 0 || sm.SnapshotPendingCollections.Len() > 0
}

// isProtectionActive returns true if the given expiry timestamp represents
// active (non-zero and not yet expired) compaction protection.
func isProtectionActive(protectionUntil uint64, now uint64) bool {
	return protectionUntil > 0 && now < protectionUntil
}

// upsertMaxProtection sets the protection expiry for a segment to the maximum
// of the existing and new values. Must be called with segmentProtectionMu held.
func (sm *SnapshotMeta) upsertMaxProtection(segID int64, protectionUntil uint64) {
	if existing, ok := sm.SegmentProtectionUntil[segID]; !ok || protectionUntil > existing {
		sm.SegmentProtectionUntil[segID] = protectionUntil
	}
}

// IsSegmentCompactionProtected checks if a segment is protected from compaction
// by any active snapshot. Returns true if the segment should be excluded from compaction.
func (sm *SnapshotMeta) IsSegmentCompactionProtected(segmentID int64) bool {
	sm.SegmentProtectionMu.RLock()
	defer sm.SegmentProtectionMu.RUnlock()
	expiryTs, exists := sm.SegmentProtectionUntil[segmentID]
	if !exists {
		return false
	}
	return uint64(time.Now().Unix()) < expiryTs
}

// IsSegmentGCBlocked reports whether a segment must be kept by GC because of snapshot
// references, without requiring a separate "is loaded" check by the caller.
//
// Fail-closed semantics, layered from coarse to precise:
//  1. If collectionID is non-negative and that collection has a pending snapshot
//     or an unloaded RefIndex, return true — we
//     cannot know the precise referenced set, so we keep the segment.
//  2. If collectionID is negative (orphan file walk with no collection context), any
//     pending snapshot or unloaded RefIndex triggers a fail-closed return.
//  3. Otherwise, return whether the segment is in segmentReferencedByGC.
//
// collectionID == 0 takes the non-negative branch (same as any positive ID). Since
// Milvus never assigns 0 as a real collection ID, that branch will never match a real
// snapshot and simply falls through to the precise segmentReferencedByGC check. If the
// caller truly has no collection context, pass a negative value to hit branch 2.
//
// GC semantics are unconditional on TTL: snapshots whose CompactionExpireTime has
// elapsed still contribute to the precise set, because PIT recovery still needs the
// underlying files.
//
// Cost: O(1) — all state is precomputed by rebuildAllSegmentProtection.
func (sm *SnapshotMeta) IsSegmentGCBlocked(collectionID, segmentID int64) bool {
	sm.SegmentProtectionMu.RLock()
	defer sm.SegmentProtectionMu.RUnlock()
	if sm.batchProtected(collectionID) {
		return true
	}
	if collectionID < 0 {
		if sm.gcBlockedCollections.Len() > 0 || sm.SnapshotPendingCollections.Len() > 0 {
			return true
		}
	} else if sm.gcBlockedCollections.Contain(collectionID) || sm.SnapshotPendingCollections.Contain(collectionID) {
		return true
	}
	return sm.segmentReferencedByGC.Contain(segmentID)
}

// IsBuildIDGCBlocked reports whether an index buildID must be kept by GC because of
// snapshot references. Same fail-closed layering as IsSegmentGCBlocked, including
// the collectionID semantics: < 0 means "orphan walk, fail-closed globally", and any
// non-negative value (including 0) narrows the fail-closed path to that collection.
//
// BuildIDs are global (an index build is identified by its unique buildID, not scoped
// to a specific collection). Pass collectionID < 0 when the caller is walking orphan
// buildIDs without a collection context; pass a specific collectionID when the caller
// already has per-segment-index context (in which case only that collection's load
// state gates the fail-closed path).
//
// Cost: O(1).
func (sm *SnapshotMeta) IsBuildIDGCBlocked(collectionID, buildID int64) bool {
	sm.SegmentProtectionMu.RLock()
	defer sm.SegmentProtectionMu.RUnlock()
	if sm.batchProtected(collectionID) {
		return true
	}
	if collectionID < 0 {
		if sm.gcBlockedCollections.Len() > 0 || sm.SnapshotPendingCollections.Len() > 0 {
			return true
		}
	} else if sm.gcBlockedCollections.Contain(collectionID) || sm.SnapshotPendingCollections.Contain(collectionID) {
		return true
	}
	return sm.buildIDReferencedByGC.Contain(buildID)
}

// RetainedManifests returns the exact manifest paths of every published
// generation, including hidden ones with active pins. LOB files can be shared
// across segments, so an incomplete inventory blocks the entire sweep.
func (sm *SnapshotMeta) RetainedManifests() (map[int64][]string, uint64, bool) {
	sm.SegmentProtectionMu.RLock()
	defer sm.SegmentProtectionMu.RUnlock()
	if sm.gcBlockedCollections.Len() != 0 || len(sm.pendingProtections) > 0 {
		return nil, 0, false
	}
	paths := make(map[int64][]string)
	complete := true
	sm.SnapshotID2RefIndex.Range(func(_ int64, refs *SnapshotRefIndex) bool {
		refs.mu.RLock()
		defer refs.mu.RUnlock()
		if refs.loadState != RefIndexStateLoaded {
			complete = false
			return false
		}
		for segmentID, manifest := range refs.manifests {
			paths[segmentID] = append(paths[segmentID], manifest)
		}
		return true
	})
	return paths, sm.manifestGeneration, complete
}

// ManifestGenerationMatches revalidates a queued LOB deletion under the
// snapshot GC guard. Newly published snapshots require a fresh mark phase.
func (sm *SnapshotMeta) ManifestGenerationMatches(generation uint64) bool {
	sm.SegmentProtectionMu.RLock()
	defer sm.SegmentProtectionMu.RUnlock()
	return sm.manifestGeneration == generation && sm.gcBlockedCollections.Len() == 0 && len(sm.pendingProtections) == 0
}

func (sm *SnapshotMeta) adoptCommittedSnapshot(data *snapshotstorage.SnapshotData) {
	sm.adoptCommittedSnapshotWithRefState(data, true, nil)
}

func (sm *SnapshotMeta) adoptCommittedSnapshotWithRefState(data *snapshotstorage.SnapshotData, refsLoaded bool, replacement *snapshotReplacement) {
	if data == nil || data.SnapshotInfo == nil {
		return
	}
	committed, segmentIDs, buildIDs := data.SnapshotInfo, data.SegmentIDs, data.BuildIDs
	sm.SegmentProtectionMu.Lock()
	defer sm.SegmentProtectionMu.Unlock()
	sm.pinMu.Lock()
	live, alreadyPresent := sm.SnapshotID2Info.Get(committed.GetId())
	if !alreadyPresent {
		sm.SnapshotID2Info.Insert(committed.GetId(), committed)
		if sm.pinID2SnapshotID != nil {
			for _, pid := range committed.GetPinIds() {
				sm.pinID2SnapshotID.Insert(pid, committed.GetId())
			}
		}
	}
	if replacement != nil {
		deleteSnapshotActivePinsGauge(committed.GetCollectionId(), committed.GetName())
		sm.swapSnapshotInfoLocked(replacement.legacy, replacement.retiring)
	}
	sm.pinMu.Unlock()
	if alreadyPresent {
		// Preserve the live SnapshotInfo pointer (which may carry concurrent
		// PinSnapshot or EnsureS3Location updates). Only upgrade an unloaded
		// RefIndex if this adoption succeeded in loading references.
		if refsLoaded {
			if ref, ok := sm.SnapshotID2RefIndex.Get(committed.GetId()); !ok {
				ref = NewSnapshotRefIndex()
				ref.SetLoaded(segmentIDs, buildIDs, data.StorageManifests...)
				sm.SnapshotID2RefIndex.Insert(committed.GetId(), ref)
				sm.rebuildAllSegmentProtectionLocked()
			} else if !ref.IsLoaded() {
				sm.publishLoadedRefLocked(live, ref, data)
			}
		}
		return
	}
	refs := NewSnapshotRefIndex()
	if refsLoaded {
		refs.SetLoaded(segmentIDs, buildIDs, data.StorageManifests...)
	}
	sm.SnapshotID2RefIndex.Insert(committed.GetId(), refs)
	sm.addToSecondaryIndexes(committed)
	if refsLoaded {
		// Register both compaction protection (TTL-bound) and GC protection (unconditional)
		// for the referenced segments/buildIDs. Must run for ANY snapshot, including those
		// with CompactionExpireTime==0, because GC protection has no TTL.
		sm.registerSnapshotProtectionLocked(committed, segmentIDs, buildIDs)
	} else if !sm.protectionRefCountsReady {
		sm.rebuildAllSegmentProtectionLocked()
	} else {
		// A catalog readback may confirm the commit before the payload can
		// be read. Keep the same coarse protection as at startup.
		sm.manifestGeneration++
		addCoarseBlock(sm.gcBlockedCollections, sm.extraGCRefs, committed.GetCollectionId())
		refs.coarseTTL = isProtectionActive(committed.GetCompactionExpireTime(), uint64(time.Now().Unix()))
		if refs.coarseTTL {
			addCoarseBlock(sm.CompactionBlockedCollections, sm.extraTTLRefs, committed.GetCollectionId())
		}
	}
}

// pendingSnapshotProtection keeps GC and compaction protection alive across
// retries of an ambiguous save on the same snapshotID.
type pendingSnapshotProtection struct {
	compactionExpireTime uint64
	segmentIDs           []int64
	buildIDs             []int64
}

func unionInt64Slice(a, b []int64) []int64 {
	if len(a) == 0 {
		return append([]int64(nil), b...)
	}
	if len(b) == 0 {
		return append([]int64(nil), a...)
	}
	seen := make(map[int64]struct{}, len(a)+len(b))
	out := make([]int64, 0, len(a)+len(b))
	for _, v := range a {
		if _, ok := seen[v]; !ok {
			seen[v] = struct{}{}
			out = append(out, v)
		}
	}
	for _, v := range b {
		if _, ok := seen[v]; !ok {
			seen[v] = struct{}{}
			out = append(out, v)
		}
	}
	return out
}

func (sm *SnapshotMeta) recordPendingProtection(id int64, expiry uint64, segmentIDs, buildIDs []int64) {
	sm.SegmentProtectionMu.Lock()
	defer sm.SegmentProtectionMu.Unlock()
	if sm.pendingProtections == nil {
		sm.pendingProtections = make(map[int64]pendingSnapshotProtection)
	}
	old := sm.pendingProtections[id]
	merged := pendingSnapshotProtection{
		compactionExpireTime: max(old.compactionExpireTime, expiry),
		segmentIDs:           unionInt64Slice(old.segmentIDs, segmentIDs),
		buildIDs:             unionInt64Slice(old.buildIDs, buildIDs),
	}
	sm.pendingProtections[id] = merged
	newSegs := diffInt64Slice(merged.segmentIDs, old.segmentIDs)
	newBuilds := diffInt64Slice(merged.buildIDs, old.buildIDs)
	sm.registerReferencesLocked(merged.compactionExpireTime, newSegs, newBuilds)
	if isProtectionActive(merged.compactionExpireTime, uint64(time.Now().Unix())) {
		for _, segID := range old.segmentIDs {
			sm.upsertMaxProtection(segID, merged.compactionExpireTime)
		}
	}
}

func diffInt64Slice(all, existing []int64) []int64 {
	if len(existing) == 0 {
		return all
	}
	seen := make(map[int64]struct{}, len(existing))
	for _, v := range existing {
		seen[v] = struct{}{}
	}
	var added []int64
	for _, v := range all {
		if _, ok := seen[v]; !ok {
			added = append(added, v)
		}
	}
	return added
}

// Drop speculative references only after the committed RefIndex is visible
// or a durable DELETING record has fenced the pending commit.
func (sm *SnapshotMeta) clearPendingProtection(id int64) {
	sm.SegmentProtectionMu.Lock()
	_, pending := sm.pendingProtections[id]
	delete(sm.pendingProtections, id)
	sm.SegmentProtectionMu.Unlock()
	if pending {
		sm.RebuildAllSegmentProtection()
	}
}

// registerSnapshotProtection incrementally registers a newly saved snapshot into both
// protection dimensions under a single lock:
//
//   - GC protection (unconditional on TTL): the snapshot's segments and buildIDs are
//     inserted into segmentReferencedByGC / buildIDReferencedByGC so the underlying
//     files are pinned against GC, regardless of CompactionExpireTime.
//   - Compaction protection (TTL-bound): if CompactionExpireTime is still active, the
//     segments' entries in segmentProtectionUntil are upserted to the max expiry.
//
// This is the incremental counterpart to rebuildAllSegmentProtection — we use it on
// the SaveSnapshot success path to avoid a full O(N) rebuild for a single new snapshot
// while still keeping both dimensions in sync. rebuildAllSegmentProtection remains the
// canonical path at startup and when reconciling speculative protections.
func (sm *SnapshotMeta) RegisterSnapshotProtection(
	info *datapb.SnapshotInfo, segmentIDs, buildIDs []int64,
) {
	sm.SegmentProtectionMu.Lock()
	defer sm.SegmentProtectionMu.Unlock()

	sm.registerSnapshotProtectionLocked(info, segmentIDs, buildIDs)
}

func (sm *SnapshotMeta) registerReferencesLocked(protectionUntil uint64, segmentIDs, buildIDs []int64) (activeTTL bool) {
	if sm.segmentGCRefCount == nil {
		sm.segmentGCRefCount = make(map[int64]int)
	}
	if sm.buildIDGCRefCount == nil {
		sm.buildIDGCRefCount = make(map[int64]int)
	}
	// GC protection (unconditional) — runs for every snapshot, TTL=0 included.
	sm.manifestGeneration++
	for _, segID := range segmentIDs {
		sm.segmentGCRefCount[segID]++
		sm.segmentReferencedByGC.Insert(segID)
	}
	for _, buildID := range buildIDs {
		sm.buildIDGCRefCount[buildID]++
		sm.buildIDReferencedByGC.Insert(buildID)
	}

	// Compaction protection (TTL-bound) — only snapshots with active CompactionExpireTime.
	activeTTL = isProtectionActive(protectionUntil, uint64(time.Now().Unix()))
	if activeTTL {
		for _, segID := range segmentIDs {
			sm.upsertMaxProtection(segID, protectionUntil)
		}
	}
	return activeTTL
}

// evictSnapshotProtectionLocked incrementally removes a dropped snapshot's
// contribution from GC and compaction protection state under SegmentProtectionMu,
// avoiding O(N_cluster_snapshots) full rebuilds on every DropSnapshot.
func (sm *SnapshotMeta) evictSnapshotProtectionLocked(
	current *datapb.SnapshotInfo,
	refIndex *SnapshotRefIndex,
) {
	expireTime := current.GetCompactionExpireTime()
	now := uint64(time.Now().Unix())

	if refIndex == nil {
		sm.rebuildAllSegmentProtectionLocked()
		return
	}
	sm.manifestGeneration++
	if !refIndex.IsLoaded() {
		sm.releaseCoarseProtectionLocked(current, refIndex)
		return
	}

	segIDs := refIndex.GetSegmentIDs()
	buildIDs := refIndex.GetBuildIDs()
	for _, segID := range segIDs {
		if sm.segmentGCRefCount[segID] <= 1 {
			delete(sm.segmentGCRefCount, segID)
			sm.segmentReferencedByGC.Remove(segID)
		} else {
			sm.segmentGCRefCount[segID]--
		}
	}
	for _, bid := range buildIDs {
		if sm.buildIDGCRefCount[bid] <= 1 {
			delete(sm.buildIDGCRefCount, bid)
			sm.buildIDReferencedByGC.Remove(bid)
		} else {
			sm.buildIDGCRefCount[bid]--
		}
	}

	remaining := sm.ttlSourcesByCollection[current.GetCollectionId()]
	remaining.Remove(current.GetId())
	if remaining.Len() == 0 {
		delete(sm.ttlSourcesByCollection, current.GetCollectionId())
	}
	if expireTime == 0 || len(segIDs) == 0 {
		return
	}
	if !isProtectionActive(expireTime, now) {
		// Evict expired segment entries so rotating snapshots do not leak stale
		// keys in SegmentProtectionUntil, while preserving any longer active
		// protection contributed by another snapshot on shared segments.
		for _, segID := range segIDs {
			if cur, ok := sm.SegmentProtectionUntil[segID]; ok && !isProtectionActive(cur, now) {
				delete(sm.SegmentProtectionUntil, segID)
			}
		}
		return
	}
	var needRecompute []int64
	for _, segID := range segIDs {
		if cur, ok := sm.SegmentProtectionUntil[segID]; ok && cur <= expireTime {
			needRecompute = append(needRecompute, segID)
		}
	}
	if len(needRecompute) == 0 {
		return
	}
	targets := make(map[int64]uint64, len(needRecompute))
	for _, segID := range needRecompute {
		targets[segID] = 0
	}
	// Segments belong to a single collection, so only remaining snapshots of
	// collID (plus any pendingProtections) can contribute to targets.
	for otherID := range remaining {
		otherInfo, ok := sm.SnapshotID2Info.Get(otherID)
		if !ok {
			continue
		}
		otherExpire := otherInfo.GetCompactionExpireTime()
		if !isProtectionActive(otherExpire, now) {
			continue
		}
		otherRef, exists := sm.SnapshotID2RefIndex.Get(otherID)
		if !exists || !otherRef.IsLoaded() {
			continue
		}
		for _, segID := range otherRef.GetSegmentIDs() {
			if cur, tracked := targets[segID]; tracked && otherExpire > cur {
				targets[segID] = otherExpire
			}
		}
	}
	for _, entry := range sm.pendingProtections {
		if !isProtectionActive(entry.compactionExpireTime, now) {
			continue
		}
		for _, segID := range entry.segmentIDs {
			if cur, tracked := targets[segID]; tracked && entry.compactionExpireTime > cur {
				targets[segID] = entry.compactionExpireTime
			}
		}
	}
	for segID, maxExpire := range targets {
		if maxExpire == 0 {
			delete(sm.SegmentProtectionUntil, segID)
		} else {
			sm.SegmentProtectionUntil[segID] = maxExpire
		}
	}
}

func (sm *SnapshotMeta) trackTTLSourceLocked(info *datapb.SnapshotInfo) {
	if sm.ttlSourcesByCollection == nil {
		sm.ttlSourcesByCollection = make(map[int64]typeutil.UniqueSet)
	}
	collID := info.GetCollectionId()
	if sm.ttlSourcesByCollection[collID] == nil {
		sm.ttlSourcesByCollection[collID] = typeutil.NewUniqueSet()
	}
	sm.ttlSourcesByCollection[collID].Insert(info.GetId())
}

func (sm *SnapshotMeta) registerSnapshotProtectionLocked(info *datapb.SnapshotInfo, segmentIDs, buildIDs []int64) {
	protectionUntil := info.GetCompactionExpireTime()
	if sm.registerReferencesLocked(protectionUntil, segmentIDs, buildIDs) {
		sm.trackTTLSourceLocked(info)
	}
}

// rebuildAllSegmentProtection atomically rebuilds BOTH compaction protection and GC
// protection state from all snapshots on startup or when incremental
// accounting lacks a reference index or must reconcile pending protection.
//
// A single Range over snapshotID2Info produces 5 pieces of state under one lock,
// keeping the two protection dimensions consistent:
//
//  1. segmentProtectionUntil — TTL-bound segment compaction protection
//  2. compactionBlockedCollections — fail-closed coarse block for compaction
//  3. segmentReferencedByGC — precise segment GC protection (no TTL)
//  4. buildIDReferencedByGC — precise buildID GC protection (no TTL)
//  5. gcBlockedCollections — fail-closed coarse block for GC
//
// Fail-closed design (both dimensions): if a snapshot's RefIndex hasn't been loaded,
// we don't know which segments/buildIDs it references. In that case the entire
// collection is coarsely blocked until the loader goroutine finishes, at which point
// the next rebuild will narrow the coarse block to precise per-segment/buildID sets.
//
// TTL asymmetry between the two dimensions:
//   - Compaction only protects snapshots whose CompactionExpireTime is still active.
//     Expired-TTL snapshots contribute nothing to segmentProtectionUntil /
//     compactionBlockedCollections.
//   - GC protects segments/buildIDs referenced by ANY existing snapshot, regardless
//     of TTL, because a snapshot always needs its underlying files to serve PIT
//     recovery. Expired-TTL snapshots still contribute to the GC sets.
func (sm *SnapshotMeta) RebuildAllSegmentProtection() {
	sm.SegmentProtectionMu.Lock()
	defer sm.SegmentProtectionMu.Unlock()
	sm.rebuildAllSegmentProtectionLocked()
}

func (sm *SnapshotMeta) rebuildAllSegmentProtectionLocked() {
	sm.manifestGeneration++
	// Reset all protection state — the rebuild produces a complete, consistent snapshot.
	// NOTE: snapshotPendingCollections is intentionally NOT reset here. It is a short-lived
	// intent flag owned by SetSnapshotPending/ClearSnapshotPending (scoped to a single
	// CreateSnapshot call), independent from the snapshot→collection state that this
	// rebuild derives from snapshotID2Info. Clearing it here would let a concurrent
	// compaction slip through the GenSnapshot→SaveSnapshot window.
	sm.SegmentProtectionUntil = make(map[int64]uint64)
	sm.ttlSourcesByCollection = nil
	compactionBlocked := typeutil.NewUniqueSet()
	gcBlocked := typeutil.NewUniqueSet()
	segRefGC := typeutil.NewUniqueSet()
	buildRefGC := typeutil.NewUniqueSet()
	segRefCount := make(map[int64]int)
	buildRefCount := make(map[int64]int)

	now := uint64(time.Now().Unix())
	sm.extraGCRefs = make(map[int64]int)
	sm.extraTTLRefs = make(map[int64]int)
	sm.SnapshotID2Info.Range(func(id UniqueID, info *datapb.SnapshotInfo) bool {
		refIndex, exists := sm.SnapshotID2RefIndex.Get(id)
		loaded := exists && refIndex.IsLoaded()

		// ===== GC protection (unconditional on TTL) =====
		if !loaded {
			if refIndex != nil {
				refIndex.coarseTTL = isProtectionActive(info.GetCompactionExpireTime(), now)
			}
			// Fail-closed: we don't know which segments/buildIDs this snapshot references.
			// Coarse-block the entire collection for GC until the RefIndex loads.
			addCoarseBlock(gcBlocked, sm.extraGCRefs, info.GetCollectionId())
		} else {
			// Precise: record every referenced segment/buildID for O(1) lookups.
			for _, segID := range refIndex.GetSegmentIDs() {
				segRefGC.Insert(segID)
				segRefCount[segID]++
			}
			for _, buildID := range refIndex.GetBuildIDs() {
				buildRefGC.Insert(buildID)
				buildRefCount[buildID]++
			}
		}

		// ===== Compaction protection (TTL-bound) =====
		protectionUntil := info.GetCompactionExpireTime()
		if !isProtectionActive(protectionUntil, now) {
			// TTL expired or never set — no compaction protection contribution.
			return true
		}

		if !loaded {
			// Fail-closed: active TTL but RefIndex not loaded.
			addCoarseBlock(compactionBlocked, sm.extraTTLRefs, info.GetCollectionId())
			return true
		}

		sm.trackTTLSourceLocked(info)
		for _, segID := range refIndex.GetSegmentIDs() {
			sm.upsertMaxProtection(segID, protectionUntil)
		}
		return true
	})

	sm.CompactionBlockedCollections = compactionBlocked
	sm.gcBlockedCollections = gcBlocked
	sm.segmentReferencedByGC = segRefGC
	sm.buildIDReferencedByGC = buildRefGC
	sm.segmentGCRefCount = segRefCount
	sm.buildIDGCRefCount = buildRefCount
	sm.protectionRefCountsReady = true
	for _, entry := range sm.pendingProtections {
		sm.registerReferencesLocked(entry.compactionExpireTime, entry.segmentIDs, entry.buildIDs)
	}
	mlog.Info(context.TODO(), "rebuilt all snapshot protection state",
		mlog.Int("compactionProtectedSegments", len(sm.SegmentProtectionUntil)),
		mlog.Int("compactionBlockedCollections", sm.CompactionBlockedCollections.Len()),
		mlog.Int("gcReferencedSegments", sm.segmentReferencedByGC.Len()),
		mlog.Int("gcReferencedBuildIDs", sm.buildIDReferencedByGC.Len()),
		mlog.Int("gcBlockedCollections", sm.gcBlockedCollections.Len()))
}

// PinCleanupResult summarizes the per-snapshot outcome of a pin-modifying
// meta operation. It carries the information the manager layer needs to emit
// the active-pins gauge without itself touching pinMu or SnapshotInfo.
type PinCleanupResult struct {
	CollectionID int64
	SnapshotName string
	ActivePins   int // pins remaining after the operation completes
}

// cloneSnapshotInfo deep-copies a SnapshotInfo so the caller can mutate the
// clone without racing against readers holding the original pointer. Needed
// for the clone-and-swap pattern: Pin/Unpin/cleanExpired/DropSnapshot mutate
// the clone, persist it to etcd OUTSIDE of pinMu, then swap the pointer back
// into snapshotID2Info atomically.
func cloneSnapshotInfo(s *datapb.SnapshotInfo) *datapb.SnapshotInfo {
	if s == nil {
		return nil
	}
	return proto.Clone(s).(*datapb.SnapshotInfo)
}

// ensurePinMaps lazily initializes pinLocks/pinID2SnapshotID for tests that
// construct snapshotMeta via struct-literal. NewSnapshotMeta always pre-seeds
// them; in that case this is a no-op.
func (sm *SnapshotMeta) ensurePinMaps() {
	sm.pinMapsInit.Do(func() {
		if sm.pinLocks == nil {
			sm.pinLocks = typeutil.NewConcurrentMap[UniqueID, *sync.Mutex]()
		}
		if sm.pinID2SnapshotID == nil {
			sm.pinID2SnapshotID = typeutil.NewConcurrentMap[int64, UniqueID]()
		}
	})
}

// getPinLock returns (creating if needed) the per-snapshot serialization
// lock. The lock gates concurrent writers on the same snapshot so clone-and-
// swap remains linearizable, while letting writers on different snapshots
// proceed in parallel. Cleaned up on DropSnapshot.
func (sm *SnapshotMeta) getPinLock(snapshotID UniqueID) *sync.Mutex {
	sm.ensurePinMaps()
	if l, ok := sm.pinLocks.Get(snapshotID); ok {
		return l
	}
	actual, _ := sm.pinLocks.GetOrInsert(snapshotID, &sync.Mutex{})
	return actual
}

// swapSnapshotInfoLocked atomically replaces the live snapshot pointer and
// reconciles the pinID2SnapshotID reverse index with the new PinIds. Caller
// must hold pinMu.Lock.
func (sm *SnapshotMeta) swapSnapshotInfoLocked(old, updated *datapb.SnapshotInfo) {
	sm.ensurePinMaps()
	sm.SnapshotID2Info.Insert(updated.GetId(), updated)
	if updated.GetState() == datapb.SnapshotState_SnapshotStateDeleting && old.GetState() != updated.GetState() {
		sm.removeFromSecondaryIndexes(updated)
	}
	delete(sm.pinSyncRequired, updated.GetId())
	// Reconcile reverse index: any pinID present in old but not in new is removed,
	// any pinID present in new is inserted. Small lists — linear diff is fine.
	oldPins := make(map[int64]struct{}, len(old.GetPinIds()))
	for _, p := range old.GetPinIds() {
		oldPins[p] = struct{}{}
	}
	newPins := make(map[int64]struct{}, len(updated.GetPinIds()))
	for _, p := range updated.GetPinIds() {
		newPins[p] = struct{}{}
	}
	for p := range oldPins {
		if _, ok := newPins[p]; !ok {
			sm.pinID2SnapshotID.Remove(p)
		}
	}
	for p := range newPins {
		sm.pinID2SnapshotID.Insert(p, updated.GetId())
	}
}

// PinSnapshot generates a crypto-random pin ID, appends it to the snapshot's
// pin_ids list with optional TTL, and persists to catalog. Returns the pin ID
// for later Unpin along with the resulting active-pin count (for metric
// emission at the caller layer).
//
// Uses the clone-and-swap pattern: per-snapshot lock serializes writers on
// the same snapshot; etcd IO runs OUTSIDE pinMu so Pin/Unpin on other
// snapshots are not blocked on this write.
func (sm *SnapshotMeta) PinSnapshot(ctx context.Context, collectionID int64, name string, ttlSeconds int64) (int64, int, error) {
	sm.pinMu.RLock()
	snapshot, err := sm.getSnapshotByName(ctx, collectionID, name)
	sm.pinMu.RUnlock()
	if err != nil {
		return 0, 0, err
	}

	return sm.pinSnapshot(ctx, collectionID, snapshot.GetId(), name, ttlSeconds, 0)
}

// PinSnapshotWithID binds a durable restore job to one exact local generation.
// A retry after catalog persistence reuses the same pin without extending its TTL.
func (sm *SnapshotMeta) PinSnapshotWithID(ctx context.Context, collectionID, snapshotID int64, name string, ttlSeconds, pinID int64) (int64, int, error) {
	if pinID <= 0 {
		return 0, 0, merr.WrapErrDataIntegrityMsg("invalid restore pin ID %d", pinID)
	}
	return sm.pinSnapshot(ctx, collectionID, snapshotID, name, ttlSeconds, pinID)
}

func (sm *SnapshotMeta) pinSnapshot(ctx context.Context, collectionID, snapshotID int64, name string, ttlSeconds, pinID int64) (int64, int, error) {
	lock := sm.getPinLock(snapshotID)
	lock.Lock()
	defer lock.Unlock()

	// Re-read the current pointer under the per-snapshot lock — another
	// writer may have just swapped it.
	sm.pinMu.RLock()
	current, ok := sm.SnapshotID2Info.Get(snapshotID)
	sm.pinMu.RUnlock()
	if !ok || current.GetCollectionId() != collectionID || current.GetName() != name {
		return 0, 0, merr.WrapErrSnapshotNotFound(name, "snapshot removed before pin")
	}
	if current.GetState() == datapb.SnapshotState_SnapshotStateDeleting {
		return 0, 0, merr.WrapErrSnapshotNotFound(name, "snapshot is being deleted")
	}

	if pinID == 0 {
		var err error
		pinID, err = sm.generatePinID(current)
		if err != nil {
			return 0, 0, err
		}
	} else if slices.Contains(current.GetPinIds(), pinID) {
		return pinID, countActivePins(current), nil
	} else if owner, ok := sm.pinID2SnapshotID.Get(pinID); ok && owner != snapshotID {
		return 0, 0, merr.WrapErrDataIntegrityMsg("restore pin %d already belongs to snapshot %d", pinID, owner)
	}

	updated := cloneSnapshotInfo(current)
	updated.PinIds = append(updated.PinIds, pinID)
	if updated.PinExpireAtMs == nil {
		updated.PinExpireAtMs = make(map[int64]int64)
	}
	if ttlSeconds > 0 {
		updated.PinExpireAtMs[pinID] = time.Now().UnixMilli() + ttlSeconds*1000
	}

	persisted, stillExists, err := sm.saveSnapshotInfoLocked(ctx, current, updated)
	if err != nil {
		return 0, 0, err
	}
	if !stillExists {
		return 0, 0, merr.WrapErrSnapshotNotFound(name, "snapshot removed before pin")
	}
	updated = persisted

	active := countActivePins(updated)
	mlog.Info(ctx, "pinned snapshot",
		mlog.String("name", name),
		mlog.Int64("collectionID", collectionID),
		mlog.Int64("pinID", pinID),
		mlog.Int64("ttlSeconds", ttlSeconds),
		mlog.Int("pinCount", len(updated.GetPinIds())),
		mlog.Int("activePins", active))
	return pinID, active, nil
}

// HasActivePins reports whether the named snapshot currently has any
// non-expired pins. After an ambiguous write, reload under the per-snapshot
// writer lock and fail the pre-broadcast check if the catalog is unavailable.
// The shared pinMu is never held during catalog I/O.
//
// Used by service-layer DropSnapshot as a pre-broadcast pin check. Combined
// with PinSnapshotData acquiring the shared (collectionID, snapshotName)
// resource key lock, this gives DropSnapshot an authoritative view of active
// pins at the moment the exclusive broadcast lock is held — preventing a
// concurrent Pin from slipping in between the check and the callback.
func (sm *SnapshotMeta) HasActivePins(ctx context.Context, collectionID int64, snapshotName string) (bool, error) {
	sm.pinMu.RLock()
	snapshot, err := sm.getSnapshotByName(ctx, collectionID, snapshotName)
	_, syncRequired := sm.pinSyncRequired[snapshot.GetId()]
	sm.pinMu.RUnlock()
	if err != nil || !syncRequired {
		return countActivePins(snapshot) > 0, err
	}

	id := snapshot.GetId()
	lock := sm.getPinLock(id)
	lock.Lock()
	defer lock.Unlock()
	sm.pinMu.RLock()
	current, ok := sm.SnapshotID2Info.Get(id)
	_, syncRequired = sm.pinSyncRequired[id]
	sm.pinMu.RUnlock()
	if !ok {
		return false, merr.WrapErrSnapshotNotFound(snapshotName, "snapshot removed before pin check")
	}
	if syncRequired {
		current, ok, err = sm.reconcileSnapshotInfoLocked(ctx, current, false)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, merr.WrapErrSnapshotNotFound(snapshotName, "snapshot removed during pin check")
		}
	}
	return countActivePins(current) > 0, nil
}

// IsPinActive reports whether pinID is currently present on a snapshot and not
// yet expired. Takes pinMu.RLock just long enough to read the SnapshotInfo
// pointer — no etcd IO under lock.
func (sm *SnapshotMeta) IsPinActive(pinID int64) bool {
	return sm.activePinSnapshot(pinID) != nil
}

// PinExpireAtMs returns the persisted expiration timestamp (Unix milliseconds)
// for pinID if it is currently present on a snapshot. A zero timestamp means
// the pin has no expiry.
func (sm *SnapshotMeta) PinExpireAtMs(pinID int64) (int64, bool) {
	current := sm.lookupPinSnapshot(pinID)
	if current == nil {
		return 0, false
	}
	return current.GetPinExpireAtMs()[pinID], true
}

// Resolve the reverse index and immutable snapshot pointer under the same
// lock. This also covers Deleting generations retained during reload.
func (sm *SnapshotMeta) activePinSnapshot(pinID int64) *datapb.SnapshotInfo {
	current := sm.lookupPinSnapshot(pinID)
	if current == nil {
		return nil
	}
	if expireAt := current.GetPinExpireAtMs()[pinID]; expireAt > 0 && expireAt < time.Now().UnixMilli() {
		return nil
	}
	return current
}

func (sm *SnapshotMeta) lookupPinSnapshot(pinID int64) *datapb.SnapshotInfo {
	if pinID <= 0 {
		return nil
	}
	sm.ensurePinMaps()
	sm.pinMu.RLock()
	defer sm.pinMu.RUnlock()
	snapshotID, ok := sm.pinID2SnapshotID.Get(pinID)
	if !ok {
		return nil
	}
	current, exists := sm.SnapshotID2Info.Get(snapshotID)
	if !exists || !slices.Contains(current.GetPinIds(), pinID) {
		return nil
	}
	return current
}

// countActivePins returns the number of non-expired pins on a snapshot.
// A pin is active if it has no expiry (permanent) or its expiry is in the
// future. Pure function over the passed-in SnapshotInfo — the caller is
// responsible for ensuring the SnapshotInfo pointer is stable (typically by
// either holding a clone, or operating under pinMu).
func countActivePins(snapshot *datapb.SnapshotInfo) int {
	if len(snapshot.GetPinIds()) == 0 {
		return 0
	}
	count := 0
	now := time.Now().UnixMilli()
	for _, pid := range snapshot.GetPinIds() {
		expireAt, ok := snapshot.GetPinExpireAtMs()[pid]
		if !ok || expireAt <= 0 || expireAt >= now {
			count++ // permanent pin or not yet expired
		}
	}
	return count
}

// UnpinSnapshot removes a pin ID from the snapshot's pin_ids list and
// persists. O(1) lookup via the pinID2SnapshotID reverse index; idempotent
// if pinID is not found (already unpinned or TTL-expired).
//
// Returns (collectionID, snapshotName, activePinCount, err) so the caller
// layer can emit metrics without touching SnapshotInfo directly.
func (sm *SnapshotMeta) UnpinSnapshot(ctx context.Context, pinID int64) (int64, string, int, error) {
	sm.ensurePinMaps()
	snapshotID, ok := sm.pinID2SnapshotID.Get(pinID)
	if !ok {
		return 0, "", 0, nil // idempotent
	}

	lock := sm.getPinLock(snapshotID)
	lock.Lock()
	defer lock.Unlock()

	sm.pinMu.RLock()
	current, ok := sm.SnapshotID2Info.Get(snapshotID)
	sm.pinMu.RUnlock()
	if !ok {
		// Snapshot was dropped underneath us; reverse index will have been
		// cleaned by DropSnapshot. Idempotent.
		sm.pinID2SnapshotID.Remove(pinID)
		return 0, "", 0, nil
	}

	// A retired name may already label a successor's gauge. This includes
	// an idempotent unpin that lost the race for the generation lock.
	name := current.GetName()
	if current.GetState() == datapb.SnapshotState_SnapshotStateDeleting {
		name = ""
	}
	// Pin may have been removed by a concurrent cleanExpired / Drop between
	// the reverse index lookup and the per-snapshot lock acquisition.
	if !slices.Contains(current.GetPinIds(), pinID) {
		sm.pinID2SnapshotID.Remove(pinID)
		return current.GetCollectionId(), name, countActivePins(current), nil
	}

	updated := cloneSnapshotInfo(current)
	newPinIds := make([]int64, 0, len(updated.PinIds)-1)
	for _, pid := range updated.PinIds {
		if pid != pinID {
			newPinIds = append(newPinIds, pid)
		}
	}
	updated.PinIds = newPinIds
	delete(updated.PinExpireAtMs, pinID)

	persisted, stillExists, err := sm.saveSnapshotInfoLocked(ctx, current, updated)
	if err != nil {
		return current.GetCollectionId(), current.GetName(), 0, err
	}
	if !stillExists {
		sm.pinID2SnapshotID.Remove(pinID)
		return 0, "", 0, nil
	}
	updated = persisted

	active := countActivePins(updated)
	mlog.Info(ctx, "unpinned snapshot",
		mlog.String("name", updated.GetName()),
		mlog.Int64("collectionID", updated.GetCollectionId()),
		mlog.Int64("pinID", pinID),
		mlog.Int("pinCount", len(updated.GetPinIds())),
		mlog.Int("activePins", active))
	return updated.GetCollectionId(), name, active, nil
}

// cleanExpiredPinsForCollection removes expired pins from snapshots of a
// collection. Only removes pins whose TTL has expired; permanent pins (no
// TTL) are left untouched. Returns per-snapshot outcomes so the caller can
// update metric gauges without re-reading SnapshotInfo.
//
// Uses the same clone-and-swap pattern as Pin/Unpin: one per-snapshot lock
// + one etcd write per snapshot, no global pinMu held across snapshots.
func (sm *SnapshotMeta) CleanExpiredPinsForCollection(ctx context.Context, collectionID int64) []PinCleanupResult {
	sm.collectionIndexMu.RLock()
	snapshotIDs, ok := sm.CollectionID2Snapshots.Get(collectionID)
	var ids []int64
	if ok {
		ids = snapshotIDs.Collect()
	}
	sm.collectionIndexMu.RUnlock()
	if len(ids) == 0 {
		return nil
	}

	var results []PinCleanupResult
	now := time.Now().UnixMilli()
	for _, snapshotID := range ids {
		updatedInfo, changed := sm.cleanExpiredPinsForSnapshot(ctx, snapshotID, now)
		if changed {
			results = append(results, PinCleanupResult{
				CollectionID: updatedInfo.GetCollectionId(),
				SnapshotName: updatedInfo.GetName(),
				ActivePins:   countActivePins(updatedInfo),
			})
		}
	}
	return results
}

// cleanExpiredPinsForSnapshot applies clone-and-swap to a single snapshot.
// Returns the (possibly new) SnapshotInfo pointer and whether any state
// actually changed.
func (sm *SnapshotMeta) cleanExpiredPinsForSnapshot(ctx context.Context, snapshotID UniqueID, now int64) (*datapb.SnapshotInfo, bool) {
	lock := sm.getPinLock(snapshotID)
	lock.Lock()
	defer lock.Unlock()

	current, exists := sm.SnapshotID2Info.Get(snapshotID)
	if !exists || len(current.GetPinIds()) == 0 || current.GetState() == datapb.SnapshotState_SnapshotStateDeleting {
		return current, false
	}
	updated := cloneSnapshotInfo(current)
	expired := pruneExpiredPins(updated, now)
	if expired == 0 {
		return current, false
	}

	persisted, stillExists, err := sm.saveSnapshotInfoLocked(ctx, current, updated)
	if err != nil {
		mlog.Warn(ctx, "failed to persist expired pin cleanup, will retry",
			mlog.String("name", current.GetName()), mlog.Err(err))
		return current, false
	}
	if !stillExists {
		return nil, false
	}
	updated = persisted

	mlog.Info(ctx, "cleaned expired pins from snapshot",
		mlog.String("name", updated.GetName()),
		mlog.Int64("collectionID", updated.GetCollectionId()),
		mlog.Int("expiredCount", expired),
		mlog.Int("remainingPins", len(updated.GetPinIds())))
	return updated, true
}

// pruneExpiredPins mutates only a private clone. Expiry zero is permanent.
func pruneExpiredPins(info *datapb.SnapshotInfo, now int64) int {
	before := len(info.PinIds)
	info.PinIds = slices.DeleteFunc(info.PinIds, func(id int64) bool {
		if expires := info.PinExpireAtMs[id]; expires > 0 && expires < now {
			delete(info.PinExpireAtMs, id)
			return true
		}
		return false
	})
	return before - len(info.PinIds)
}

// generatePinID generates a cryptographically random positive int64 that
// doesn't collide with any existing pin ID in the snapshot.
func (sm *SnapshotMeta) generatePinID(snapshot *datapb.SnapshotInfo) (int64, error) {
	existing := make(map[int64]struct{}, len(snapshot.GetPinIds()))
	for _, pid := range snapshot.GetPinIds() {
		existing[pid] = struct{}{}
	}
	for i := 0; i < 3; i++ {
		var b [8]byte
		if _, err := cryptorand.Read(b[:]); err != nil {
			return 0, merr.WrapErrServiceInternalErr(err, "failed to generate random pin ID")
		}
		id := int64(binary.BigEndian.Uint64(b[:]) >> 1)
		if id == 0 {
			id = 1
		}
		if _, exists := existing[id]; !exists {
			return id, nil
		}
	}
	return 0, merr.WrapErrServiceInternalMsg("failed to generate unique pin ID after 3 attempts")
}

var _ meta.CompactionProtection = (*SnapshotMeta)(nil)

var _ copysegment.SnapshotSource = (*SnapshotMeta)(nil)
