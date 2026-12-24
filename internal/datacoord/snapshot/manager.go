// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package snapshot

import (
	"context"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ============================================================================
// Type Definitions
// ============================================================================

// StartBroadcasterFunc creates a broadcaster for restore operations.
// Used by RestoreSnapshot to delegate broadcaster creation to the caller (Server).
type StartBroadcasterFunc func(ctx context.Context, collectionID int64, snapshotName string) (broadcaster.BroadcastAPI, error)

// StartRestoreLockFunc acquires the full restore lock set before any snapshot data
// is read or any target resources are created. The returned broadcaster is used
// only to hold the locks — Close() releases them without broadcasting.
//
// The lock set is:
//   - Shared lock on target database
//   - Exclusive lock on target collection name during admission validation
//   - Exclusive lock on (sourceCollectionID, snapshotName) — serializes against
//     DropSnapshot of the same source snapshot
//
// This closes the TOCTOU window where a concurrent DropSnapshot could delete the
// source snapshot between Phase 1 (ReadSnapshotData) and Phase 4 (broadcast restore).
type StartRestoreLockFunc func(ctx context.Context, sourceCollectionID int64, snapshotName, targetDbName, targetCollectionName string) (broadcaster.BroadcastAPI, error)

type StartExternalRestoreLockFunc func(ctx context.Context, targetDbName, targetCollectionName string) (broadcaster.BroadcastAPI, error)

// RollbackFunc performs rollback on restore failure.
// Used by RestoreSnapshot to delegate collection cleanup to the caller (Server).
type RollbackFunc func(ctx context.Context, dbName, collectionName string) error

// ValidateResourcesFunc validates that all required resources exist.
// Used by RestoreSnapshot to validate snapshot, collection, partitions, and indexes.
type ValidateResourcesFunc func(ctx context.Context, collectionID int64, snapshotData *snapshotstorage.SnapshotData) error

const snapshotPinCleanupTimeout = 5 * time.Second

// ============================================================================
// Interface Definition
// ============================================================================

// SnapshotManager centralizes all snapshot-related business logic.
// It provides a unified interface for snapshot lifecycle management (create, drop, describe, list)
// and restore operations (restore, query restore state, list restore jobs).
//
// Design principles:
// - Encapsulates business logic from RPC handlers
// - Manages dependencies through constructor injection
// - Eliminates code duplication (state conversion, progress calculation)
// - Maintains separation from background services (Checker/Inspector)
//
// Related components (independent):
// - copySegmentChecker: Job state machine driver (runs as background service)
// - copySegmentInspector: Task scheduler (runs as background service)
// - snapshotMeta: Snapshot metadata storage (used as dependency)
// - copySegmentMeta: Restore job/task metadata storage (used as dependency)
type SnapshotManager interface {
	// Snapshot lifecycle management

	// CreateSnapshot creates a new snapshot for the specified collection.
	// It allocates a unique snapshot ID, generates snapshot data (segments, indexes, schema),
	// and persists it in MetaKV or object storage.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - collectionID: ID of the collection to snapshot
	//   - name: Unique snapshot name within the collection
	//   - description: Optional description of the snapshot
	//   - positions: Acknowledged CreateSnapshot boundaries for the business VChannels
	//
	// Returns:
	//   - snapshotID: Allocated snapshot ID (0 on error)
	//   - error: If name already exists, allocation fails, or save fails
	CreateSnapshot(ctx context.Context, collectionID int64, name, description string, compactionProtectionSeconds int64, positions []*msgpb.MsgPosition) (int64, error)
	CreateSnapshotIdempotent(ctx context.Context, snapshotID, collectionID int64, name, description string, compactionProtectionSeconds int64, positions []*msgpb.MsgPosition) (int64, error)

	// CreateSnapshotWithID reuses the stable WAL snapshot ID across replays.
	// Legacy messages pass zero to allocate an ID in the manager.
	CreateSnapshotWithID(ctx context.Context, snapshotID, collectionID int64, name, description string, compactionProtectionSeconds int64, positions []*msgpb.MsgPosition) (int64, error)

	// DropSnapshot deletes an existing snapshot by name within a collection.
	// It removes the snapshot from memory cache, etcd, and S3 storage.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - collectionID: Collection ID to scope the snapshot lookup
	//   - name: Name of the snapshot to delete (unique within collection)
	//
	// Returns:
	//   - error: If snapshot not found or deletion fails
	DropSnapshot(ctx context.Context, collectionID int64, name string) error

	// DropSnapshotsByCollection deletes all snapshots for a collection.
	// Used during drop collection cascade cleanup.
	DropSnapshotsByCollection(ctx context.Context, collectionID int64) error

	// GetSnapshot retrieves basic snapshot metadata by name within a collection.
	// This is a lightweight operation that only reads from memory cache.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - collectionID: Collection ID to scope the snapshot lookup
	//   - name: Name of the snapshot (unique within collection)
	//
	// Returns:
	//   - snapshotInfo: Basic snapshot metadata (id, name, collection_id, etc.)
	//   - error: If snapshot not found
	GetSnapshot(ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error)

	// DescribeSnapshot retrieves detailed information about a snapshot within a collection.
	// It reads the complete snapshot data from S3, including segments, indexes, and schema.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - collectionID: Collection ID to scope the snapshot lookup
	//   - name: Name of the snapshot to describe (unique within collection)
	//
	// Returns:
	//   - snapshotData: Complete snapshot data with collection info and index info
	//   - error: If snapshot not found or read fails
	DescribeSnapshot(ctx context.Context, collectionID int64, name string) (*snapshotstorage.SnapshotData, error)

	// MaterializeSnapshot ensures a readable S3 metadata copy exists for a snapshot
	// and returns its object-storage metadata path.
	MaterializeSnapshot(ctx context.Context, info *datapb.SnapshotInfo) (string, error)

	// ListSnapshots returns lightweight snapshot summaries for the specified collection/partition.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - collectionID: Filter by collection ID (0 = all collections)
	//   - partitionID: Filter by partition ID (0 = all partitions)
	//
	// Returns:
	//   - snapshots: Summaries ordered by create_ts descending, then name ascending
	//   - error: If listing fails
	ListSnapshots(ctx context.Context, collectionID, partitionID, dbID int64) ([]*datapb.SnapshotSummary, error)

	// Restore operations

	// RestoreSnapshot orchestrates the complete snapshot restoration process.
	// It reads snapshot data, creates collection/partitions/indexes, acquires a broadcast lock,
	// validates resources under the lock, and broadcasts the restore message.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - collectionID: Source collection ID for per-collection snapshot name lookup
	//   - snapshotName: Name of the snapshot to restore (unique within collection)
	//   - targetCollectionName: Name for the restored collection
	//   - targetDbName: Database name for the restored collection
	//   - startRestoreLock: Function to acquire the Phase 0 restore lock set
	//   - startBroadcaster: Function to start a broadcaster for DDL operations
	//   - rollback: Function to rollback on failure (drops collection)
	//   - validateResources: Function to validate that all resources exist
	//
	// Returns:
	//   - jobID: ID of the restore job (can be used for progress tracking)
	//   - error: If any step fails
	RestoreSnapshot(
		ctx context.Context,
		sourceCollectionID int64,
		snapshotName string,
		targetCollectionName string,
		targetDbName string,
		startRestoreLock StartRestoreLockFunc,
		startBroadcaster StartBroadcasterFunc,
		rollback RollbackFunc,
		validateResources ValidateResourcesFunc,
	) (int64, error)

	RestoreExternalSnapshot(
		ctx context.Context,
		snapshotS3Location string,
		targetCollectionName string,
		targetDbName string,
		externalSpec string,
		startExternalRestoreLock StartExternalRestoreLockFunc,
		startBroadcaster StartBroadcasterFunc,
		rollback RollbackFunc,
		validateResources ValidateResourcesFunc,
	) (int64, error)

	ExportSnapshot(
		ctx context.Context,
		collectionID int64,
		snapshotName string,
		dbName string,
		collectionName string,
		targetS3Path string,
		externalSpec string,
	) (int64, error)

	GetExportSnapshotState(jobID int64) (*datapb.ExportSnapshotJobInfo, error)

	// RestoreCollection creates a new collection and its user partitions based on snapshot data.
	// It marshals the schema, sets preserve field IDs property, calls RootCoord to create collection,
	// then creates user-defined partitions (filtering out default and partition-key partitions).
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - snapshotData: Snapshot data containing collection schema and partition info
	//   - targetCollectionName: Name for the new collection
	//   - targetDbName: Database name for the new collection
	//
	// Returns:
	//   - collectionID: ID of the created collection
	//   - error: If creation fails
	RestoreCollection(ctx context.Context, snapshotData *snapshotstorage.SnapshotData, targetCollectionName, targetDbName string) (int64, error)

	// RestoreIndexes restores indexes from snapshot data by broadcasting CreateIndex messages.
	// This method bypasses CreateIndex validation (e.g., ParseAndVerifyNestedPath) because
	// snapshot data already contains properly formatted index parameters.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - snapshotData: Snapshot data containing index information
	//   - collectionID: ID of the target collection
	//   - startBroadcaster: Function to create a new broadcaster for each index
	//     (each broadcaster can only be used once due to resource key lock consumption)
	//
	// Returns:
	//   - error: If any index creation fails
	RestoreIndexes(ctx context.Context, snapshotData *snapshotstorage.SnapshotData, collectionID int64, startBroadcaster StartBroadcasterFunc, snapshotName string) error

	// RestoreData handles the data restoration phase of snapshot restore.
	// It builds partition/channel mappings and creates copy segment jobs.
	// Collection/partition creation and index restore should be handled by caller (services.go).
	//
	// Process flow:
	//  1. Check if job already exists (idempotency)
	//  2. Build partition mapping
	//  3. Build channel mapping
	//  4. Create copy segment job for background execution
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - sourceCollectionID: Source collection ID for per-collection snapshot name lookup
	//   - snapshotName: Name of the snapshot to restore (unique within source collection)
	//   - collectionID: ID of the target collection (already created)
	//   - jobID: Pre-allocated job ID for idempotency (from WAL message)
	//
	// Returns:
	//   - jobID: The restore job ID (same as input if job created, or existing job ID)
	//   - error: If mapping fails or job creation fails
	RestoreData(ctx context.Context, sourceCollectionID int64, snapshotName string, collectionID int64, jobID int64, pinID int64) (int64, error)

	RestoreExternalData(
		ctx context.Context,
		sourceCollectionID int64,
		snapshotName string,
		snapshotS3Location string,
		collectionID int64,
		jobID int64,
		externalSpec string,
		snapshotFingerprint string,
	) (int64, error)

	// Restore state query

	// ReadSnapshotData reads complete snapshot data from storage.
	// This is used by services.go to get snapshot data before calling RestoreData.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - collectionID: Collection ID to scope the snapshot lookup
	//   - snapshotName: Name of the snapshot to read (unique within collection)
	//
	// Returns:
	//   - snapshotData: Complete snapshot data including segments, indexes, schema
	//   - error: If snapshot not found or read fails
	ReadSnapshotData(ctx context.Context, collectionID int64, snapshotName string) (*snapshotstorage.SnapshotData, error)

	// GetRestoreState retrieves the current state of a restore job.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - jobID: ID of the restore job
	//
	// Returns:
	//   - restoreInfo: Job information including state, progress, and time cost
	//   - error: If job not found
	GetRestoreState(ctx context.Context, jobID int64) (*datapb.RestoreSnapshotInfo, error)

	// ListRestoreJobs returns a list of all restore jobs, optionally filtered by collection ID or database ID.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - collectionIDFilter: Filter by collection ID (0 = all jobs)
	//   - dbID: Filter by database ID (0 = no filter)
	//
	// Returns:
	//   - restoreInfos: List of restore job information
	//   - error: If listing fails
	ListRestoreJobs(ctx context.Context, collectionIDFilter, dbID int64) ([]*datapb.RestoreSnapshotInfo, error)

	// PinSnapshotData pins a snapshot to prevent GC from deleting its data files.
	// Returns a unique pin ID for later Unpin. ttlSeconds=0 means no expiry.
	PinSnapshotData(ctx context.Context, collectionID int64, name string, ttlSeconds int64) (int64, error)

	// UnpinSnapshotData removes a pin by ID, allowing GC to reclaim data
	// when all pins are removed.
	UnpinSnapshotData(ctx context.Context, pinID int64) error

	// HasActivePins reports whether the named snapshot has any non-expired pins.
	// Used by service-layer DropSnapshot as a pre-broadcast pin check to fail
	// fast on pinned snapshots before acquiring the broadcast lock.
	HasActivePins(ctx context.Context, collectionID int64, name string) (bool, error)
}

// ============================================================================
// Implementation: Struct and Constructor
// ============================================================================

// Manager implements the SnapshotManager interface.
type Manager struct {
	CollectionRestorer RestoreCollectionManager
	IndexMeta          *index.IndexMeta
	// Core dependencies
	meta            *meta.Meta                  // Segment metadata management
	snapshotMeta    *SnapshotMeta               // Snapshot metadata management
	copySegmentMeta copysegment.CopySegmentMeta // Restore job/task metadata management

	// Resource allocator (unified for all ID allocations)
	Allocator allocator.Allocator // For snapshot ID, job ID, and segment ID allocation

	// External services
	handler meta.Handler  // For generating snapshot data
	Broker  broker.Broker // For creating collections and partitions via RootCoord

	// Index engine version manager for compatibility checks during restore
	IndexEngineVersionManager index.IndexEngineVersionManager

	// Helper closures
	getChannelsByCollectionID func(context.Context, int64) ([]meta.RWChannel, error) // For channel mapping

	// Concurrency control
	// Serialize snapshot creation within each collection through pin publication.
	createSnapshotLocks *ctxKeyLock

	// Remember allocated IDs for legacy pre-upgrade CreateSnapshot WAL messages
	// (which lack a pre-allocated header snapshot_id) across retries after an
	// ambiguous SaveSnapshot failure so MetaKV budget and pending protection
	// converge on the same snapshotID.
	legacyPendingMu  sync.Mutex
	legacyPendingIDs map[string]int64

	// Serialize all restores by target name without holding RootCoord's DDL lock.
	restoreTargetLockOnce sync.Once
	restoreTargetLock     *lock.KeyLock[restoreTarget]
	ExportManager         *SnapshotExportManager
}

type restoreTarget struct {
	dbName         string
	collectionName string
}

type snapshotExportTarget struct {
	bucket string
	root   string
}

// NewSnapshotManager creates a new SnapshotManager instance.
//
// Parameters:
//   - meta: Segment metadata manager
//   - snapshotMeta: Snapshot metadata manager (includes pin record management)
//   - copySegmentMeta: Copy segment job/task metadata manager
//   - allocator: Allocator for all ID allocations (snapshot, job, segment)
//   - handler: Handler for generating snapshot data
//   - broker: Broker for creating collections and partitions via RootCoord
//   - getChannelsFunc: Function to get channels by collection ID
//
// Returns:
//   - SnapshotManager: New snapshot manager instance
func NewSnapshotManager(
	mt *meta.Meta,
	snapshotMeta *SnapshotMeta,
	copySegmentMeta copysegment.CopySegmentMeta,
	allocator allocator.Allocator,
	handler meta.Handler,
	broker broker.Broker,
	getChannelsFunc func(context.Context, int64) ([]meta.RWChannel, error),
	ievm index.IndexEngineVersionManager,
) *Manager {
	return &Manager{
		meta:                      mt,
		snapshotMeta:              snapshotMeta,
		copySegmentMeta:           copySegmentMeta,
		Allocator:                 allocator,
		handler:                   handler,
		Broker:                    broker,
		getChannelsByCollectionID: getChannelsFunc,
		IndexEngineVersionManager: ievm,
		createSnapshotLocks:       newCtxKeyLock(),
	}
}

// ============================================================================
// Snapshot Lifecycle Management
// ============================================================================

// CreateSnapshot creates a new snapshot for the specified collection.
func (sm *Manager) CreateSnapshot(
	ctx context.Context,
	collectionID int64,
	name, description string,
	compactionProtectionSeconds int64,
	positions []*msgpb.MsgPosition,
) (int64, error) {
	return sm.createSnapshot(ctx, 0, collectionID, name, description, compactionProtectionSeconds, positions, false)
}

// CreateSnapshotWithID creates a snapshot using a pre-allocated stable
// snapshotID, or allocates one for legacy messages with ID zero.
// Replays of the same WAL operation whose snapshotID is already
// committed converge idempotently, while independent duplicate-name requests
// (different snapshotID) continue to return ErrParameterInvalid.
func (sm *Manager) CreateSnapshotWithID(
	ctx context.Context,
	snapshotID, collectionID int64,
	name, description string,
	compactionProtectionSeconds int64,
	positions []*msgpb.MsgPosition,
) (int64, error) {
	return sm.createSnapshot(ctx, snapshotID, collectionID, name, description, compactionProtectionSeconds, positions, false)
}

// CreateSnapshotIdempotent resumes a materialization under the active batch name reservation.
func (sm *Manager) CreateSnapshotIdempotent(
	ctx context.Context,
	snapshotID, collectionID int64,
	name, description string,
	compactionProtectionSeconds int64,
	positions []*msgpb.MsgPosition,
) (int64, error) {
	return sm.createSnapshot(ctx, snapshotID, collectionID, name, description, compactionProtectionSeconds, positions, true)
}

// ReconcileCommittedSnapshot checks whether an ambiguous snapshotID actually
// committed in the durable catalog, adopting it into memory or releasing its
// tentative pending protection and MetaKV budget when proven absent.
func (sm *Manager) ReconcileCommittedSnapshot(ctx context.Context, collectionID, snapshotID int64) (bool, error) {
	if err := sm.createSnapshotLocks.LockContext(ctx, collectionID); err != nil {
		return false, err
	}
	defer sm.createSnapshotLocks.Unlock(collectionID)
	return sm.snapshotMeta.ReconcileCommittedSnapshot(ctx, collectionID, snapshotID)
}

// ListCollectionIDsBySnapshotName returns the distinct collection IDs that
// currently hold a committed snapshot with the given name.
func (sm *Manager) ListCollectionIDsBySnapshotName(name string) []int64 {
	return sm.snapshotMeta.ListCollectionIDsBySnapshotName(name)
}

func (sm *Manager) createSnapshot(
	ctx context.Context,
	snapshotID, collectionID int64,
	name, description string,
	compactionProtectionSeconds int64,
	positions []*msgpb.MsgPosition,
	idempotent bool,
) (int64, error) {
	// Lock to prevent TOCTOU race on snapshot name uniqueness check
	if err := sm.createSnapshotLocks.LockContext(ctx, collectionID); err != nil {
		return 0, err
	}
	defer sm.createSnapshotLocks.Unlock(collectionID)

	log := mlog.With(
		mlog.FieldCollectionID(collectionID),
		mlog.String("snapshotName", name),
	)
	if idempotent {
		log.Debug(ctx, "batch materialize snapshot request received",
			mlog.Int64("compactionProtectionSeconds", compactionProtectionSeconds))
	} else {
		log.Info(ctx, "create snapshot request received",
			mlog.String("description", description),
			mlog.Int64("compactionProtectionSeconds", compactionProtectionSeconds))
	}

	// Validate snapshot name uniqueness within the locked collection.
	preAllocated := snapshotID > 0
	if existing, err := sm.snapshotMeta.GetSnapshot(ctx, collectionID, name); err == nil {
		if !preAllocated && !idempotent {
			sm.clearLegacyPendingID(collectionID, name)
		}
		if idempotent || (snapshotID > 0 && existing.GetId() == snapshotID) {
			return existing.GetId(), nil
		}
		return 0, merr.WrapErrParameterInvalidMsg("snapshot name %s already exists", name)
	} else if !errors.Is(err, merr.ErrSnapshotNotFound) {
		return 0, err
	}
	// If a previous batch attempt left an ambiguous commit on snapshotID, check
	// the catalog before GenSnapshot/checkCollection so a concurrent destructive
	// DDL cannot hide an already-committed snapshot. Keep pending protection
	// intact if not yet committed because this retry is about to reuse snapshotID.
	if idempotent && preAllocated && sm.snapshotMeta.HasPendingProtection(snapshotID) {
		adopted, recErr := sm.snapshotMeta.AdoptCommittedSnapshot(ctx, collectionID, snapshotID)
		if recErr != nil {
			return snapshotID, errors.Mark(recErr, errAmbiguousSnapshotCommit)
		}
		if adopted {
			return snapshotID, nil
		}
	}

	// Block compaction commit for this collection during snapshot creation.
	// This MUST be unconditional (not gated on compactionProtectionSeconds): even when
	// the user requests zero long-term protection, the snapshot must still be atomic
	// within the GenSnapshot → SaveSnapshot window, otherwise concurrent compaction
	// could drop segments that the in-flight snapshot is about to reference, leaving
	// the freshly-created snapshot immediately broken.
	collectionGC, orphanGC := sm.snapshotMeta.SetSnapshotPending(collectionID)
	defer sm.snapshotMeta.ClearSnapshotPending(collectionID)
	for _, drained := range [...]<-chan struct{}{collectionGC, orphanGC} {
		if drained == nil {
			continue
		}
		select {
		case <-ctx.Done():
		case <-drained:
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}

	// Allocate snapshot ID when not pre-allocated in the WAL message header.
	// Legacy non-idempotent messages reuse any previously failed attempt's ID
	// for the same (collectionID, name) so retries reconcile MetaKV budget and
	// protection. Batch idempotent callers track pending IDs per (jobID, collectionID)
	// so a later batch job never reuses an earlier failed job's PENDING record.
	if !preAllocated {
		if !idempotent {
			if pendingID, ok := sm.getLegacyPendingID(collectionID, name); ok {
				snapshotID = pendingID
			}
		}
		if snapshotID == 0 {
			var err error
			snapshotID, err = sm.Allocator.AllocID(ctx)
			if err != nil {
				log.Error(ctx, "failed to allocate snapshot ID", mlog.Err(err))
				return 0, err
			}
		}
	}

	// Generate snapshot data
	snapshotData, err := sm.handler.GenSnapshot(ctx, collectionID, positions)
	if err != nil {
		log.Error(ctx, "failed to generate snapshot", mlog.Err(err))
		return 0, err
	}
	// A destructive DDL persists its invalidation before retiring any segment.
	// Check after selection so an overlapping read cannot publish incomplete data.
	if idempotent && sm.snapshotMeta.BatchJobs != nil {
		if err := sm.snapshotMeta.BatchJobs.checkCollection(name, collectionID); err != nil {
			return 0, err
		}
	}

	// Set snapshot metadata
	snapshotData.SnapshotInfo.Id = snapshotID
	snapshotData.SnapshotInfo.Name = name
	snapshotData.SnapshotInfo.Description = description

	// Set compaction protection if requested
	if compactionProtectionSeconds > 0 {
		snapshotData.SnapshotInfo.CompactionExpireTime = uint64(time.Now().Unix()) + uint64(compactionProtectionSeconds)
	}

	// Save to storage
	if err := sm.snapshotMeta.SaveSnapshot(ctx, snapshotData); err != nil {
		if !preAllocated && !idempotent {
			sm.setLegacyPendingID(collectionID, name, snapshotID)
		}
		log.Error(ctx, "failed to save snapshot", mlog.Err(err))
		if idempotent {
			return snapshotID, err
		}
		return 0, err
	}
	if !preAllocated && !idempotent {
		sm.clearLegacyPendingID(collectionID, name)
	}

	committedID := snapshotData.SnapshotInfo.GetId()
	if idempotent {
		log.Debug(ctx, "batch snapshot materialized", mlog.Int64("snapshotID", committedID))
	} else {
		log.Info(ctx, "snapshot created successfully", mlog.Int64("snapshotID", committedID))
	}
	return committedID, nil
}

func legacyPendingKey(collectionID int64, name string) string {
	return strconv.FormatInt(collectionID, 10) + "/" + name
}

func (sm *Manager) getLegacyPendingID(collectionID int64, name string) (int64, bool) {
	sm.legacyPendingMu.Lock()
	defer sm.legacyPendingMu.Unlock()
	id, ok := sm.legacyPendingIDs[legacyPendingKey(collectionID, name)]
	return id, ok && id > 0
}

func (sm *Manager) setLegacyPendingID(collectionID int64, name string, snapshotID int64) {
	if snapshotID <= 0 {
		return
	}
	sm.legacyPendingMu.Lock()
	defer sm.legacyPendingMu.Unlock()
	if sm.legacyPendingIDs == nil {
		sm.legacyPendingIDs = make(map[string]int64)
	}
	sm.legacyPendingIDs[legacyPendingKey(collectionID, name)] = snapshotID
}

func (sm *Manager) clearLegacyPendingID(collectionID int64, name string) {
	sm.legacyPendingMu.Lock()
	defer sm.legacyPendingMu.Unlock()
	delete(sm.legacyPendingIDs, legacyPendingKey(collectionID, name))
}

// DropSnapshot deletes an existing snapshot by name.
// This operation is idempotent - if the snapshot doesn't exist, it returns nil.
func (sm *Manager) DropSnapshot(ctx context.Context, collectionID int64, name string) error {
	mlog.Info(context.TODO(), "drop snapshot request received")

	// Check if snapshot exists first (idempotent for not-found, propagate other errors)
	_, err := sm.snapshotMeta.GetSnapshot(ctx, collectionID, name)
	if err != nil {
		if errors.Is(err, merr.ErrSnapshotNotFound) {
			mlog.Info(context.TODO(), "snapshot not found, skip drop (idempotent)")
			return nil
		}
		return err
	}

	// Delete snapshot
	if err := sm.snapshotMeta.DropSnapshot(ctx, collectionID, name); err != nil {
		mlog.Error(context.TODO(), "failed to drop snapshot", mlog.Err(err))
		return err
	}

	deleteSnapshotActivePinsGauge(collectionID, name)
	mlog.Info(context.TODO(), "snapshot dropped successfully")
	return nil
}

// DropSnapshotsByCollection deletes all snapshots for a collection and drops
// their active_pins gauge series. The meta layer returns the names it
// successfully dropped (pinned/not-found/failed ones are excluded), so metric
// cleanup is symmetric with the per-snapshot DropSnapshot path.
func (sm *Manager) DropSnapshotsByCollection(ctx context.Context, collectionID int64) error {
	mlog.Info(ctx, "drop all snapshots for collection")
	if jobs := sm.snapshotMeta.BatchJobs; jobs != nil {
		createdAt := sm.snapshotMeta.BatchCreatedAt(collectionID)
		// Publish the tombstone before waiting for a materialization already saving
		// its snapshot, so the cascade also cleans up that writer's result.
		if err := jobs.InvalidateCollection(ctx, collectionID, createdAt, DropCollectionOperation); err != nil {
			return err
		}
	}
	sm.createSnapshotLocks.Lock(collectionID)
	defer sm.createSnapshotLocks.Unlock(collectionID)

	dropped, err := sm.snapshotMeta.DropSnapshotsByCollection(ctx, collectionID)
	// Clear metric series for whatever was dropped, even if the overall call
	// returned an error for other snapshots in the batch.
	for _, n := range dropped {
		deleteSnapshotActivePinsGauge(collectionID, n)
	}
	if err != nil {
		mlog.Error(context.TODO(), "failed to drop snapshots for collection", mlog.Err(err))
		return err
	}

	mlog.Info(context.TODO(), "all snapshots dropped for collection", mlog.Int("droppedCount", len(dropped)))
	return nil
}

// GetSnapshot retrieves basic snapshot metadata by name within a collection.
func (sm *Manager) GetSnapshot(ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
	return sm.snapshotMeta.GetSnapshot(ctx, collectionID, name)
}

func (sm *Manager) MaterializeSnapshot(ctx context.Context, info *datapb.SnapshotInfo) (string, error) {
	return sm.snapshotMeta.EnsureSnapshotS3Location(ctx, info)
}

// DescribeSnapshot retrieves detailed information about a snapshot within a collection.
func (sm *Manager) DescribeSnapshot(ctx context.Context, collectionID int64, name string) (*snapshotstorage.SnapshotData, error) {
	mlog.Info(context.TODO(), "describe snapshot request received")

	// Read snapshot data with full segment information
	snapshotData, err := sm.snapshotMeta.ReadSnapshotData(ctx, collectionID, name, false)
	if err != nil {
		mlog.Error(context.TODO(), "failed to read snapshot data", mlog.Err(err))
		return nil, err
	}

	return snapshotData, nil
}

// ListSnapshots returns lightweight snapshot summaries for the specified collection/partition.
//
// Note: proxy/task_snapshot.go:438 hard-rejects empty collection_name before
// the request reaches this layer, so collectionID is guaranteed to be non-zero
// here. The db-level aggregation branch (collectionID==0 && dbID!=0) that used
// to live here was unreachable via any public API and has been removed.
// getDBCollectionIDs is still used by ListRestoreJobs for db-level job filtering.
func (sm *Manager) ListSnapshots(ctx context.Context, collectionID, partitionID, dbID int64) ([]*datapb.SnapshotSummary, error) {
	mlog.Info(ctx, "list snapshots request received")

	snapshots, err := sm.snapshotMeta.ListSnapshots(ctx, collectionID, partitionID)
	if err != nil {
		mlog.Error(ctx, "failed to list snapshots", mlog.Err(err))
		return nil, err
	}

	slices.SortFunc(snapshots, func(a, b *datapb.SnapshotSummary) int {
		if a.GetCreateTs() > b.GetCreateTs() {
			return -1
		}
		if a.GetCreateTs() < b.GetCreateTs() {
			return 1
		}
		return strings.Compare(a.GetName(), b.GetName())
	})
	return snapshots, nil
}

// ============================================================================
// Restore Main Flow
// ============================================================================

// validateCMEKCompatibility validates that snapshots can only be restored
// to databases with matching encryption configuration.
//
// Validation rules:
//   - Non-encrypted snapshots can only be restored to non-encrypted databases
//   - Encrypted snapshots can only be restored to databases with matching ezID
//
// Returns nil if validation passes, error with descriptive message otherwise.
func (sm *Manager) validateCMEKCompatibility(
	ctx context.Context,
	snapshotData *snapshotstorage.SnapshotData,
	targetDbName string,
) error {
	// Defensive nil check - return error for corrupted/invalid snapshot data
	if snapshotData == nil || snapshotData.Collection == nil || snapshotData.Collection.Schema == nil {
		return merr.WrapErrParameterInvalidMsg("invalid snapshot data: missing collection or schema information")
	}

	// Extract source EZ ID from snapshot collection's SCHEMA properties
	// Note: cipher.ezID is the canonical indicator of CMEK encryption for collections.
	// cipher.enabled is a database-level flag and is not stored in collection properties.
	// If ezID exists, the collection was encrypted and we must validate target DB compatibility.
	sourceEzID, hasSourceEz := hookutil.ParseEzIDFromProperties(snapshotData.Collection.Schema.Properties)

	// Get target database properties first (needed for both encrypted and non-encrypted snapshots)
	db, err := metacache.GetDatabaseOrNotFound(sm.meta.MetaStore, targetDbName)
	if err != nil {
		return merr.Wrapf(err, "failed to describe target database %s", targetDbName)
	}
	targetIsEncrypted := hookutil.IsDBEncrypted(db.Properties)

	// Case 1: Non-encrypted snapshot
	if !hasSourceEz {
		if targetIsEncrypted {
			return merr.WrapErrParameterInvalidMsg(
				"cannot restore non-encrypted collection to CMEK-encrypted database %s", targetDbName)
		}
		return nil // Non-encrypted → Non-encrypted: OK
	}

	// Case 2: Encrypted snapshot → target must be encrypted with same ezID
	if !targetIsEncrypted {
		return merr.WrapErrParameterInvalidMsg(
			"cannot restore CMEK-encrypted collection to non-encrypted database %s", targetDbName)
	}

	// Extract target EZ ID and validate match
	targetEzID, hasTargetEz := hookutil.ParseEzIDFromProperties(db.Properties)
	if !hasTargetEz {
		return merr.WrapErrParameterInvalidMsg(
			"target database %s is marked as encrypted but has no encryption zone ID", targetDbName)
	}

	if sourceEzID != targetEzID {
		return merr.WrapErrParameterInvalidMsg(
			"cannot restore CMEK-encrypted collection to database %s with different encryption zone (source ezID=%d, target ezID=%d)",
			targetDbName, sourceEzID, targetEzID)
	}

	return nil
}

// RestoreSnapshot orchestrates the complete snapshot restoration process.
//
// Flow:
//
//	Phase 0: Acquire the full restore lock set and claim a restore reference
//	         on the source snapshot. The lock + refcount together guarantee
//	         that a concurrent DropSnapshot cannot delete the snapshot mid-flight.
//	Phase 1: Read snapshot data.
//	Phase 2: Restore collection and partitions.
//	Phase 3: Restore indexes.
//	Phase 4: Allocate job ID and broadcast the restore message.
//
// On any failure path, the claimed restore reference is released via defer and
// the partially-created target collection is rolled back.
func (sm *Manager) RestoreSnapshot(
	ctx context.Context,
	sourceCollectionID int64,
	snapshotName string,
	targetCollectionName string,
	targetDbName string,
	startRestoreLock StartRestoreLockFunc,
	startBroadcaster StartBroadcasterFunc,
	rollback RollbackFunc,
	validateResources ValidateResourcesFunc,
) (jobID int64, err error) {
	// Keep admission, target creation, job submission, and synchronous cleanup
	// serialized across internal and external restores to the same target.
	unlockTarget := sm.lockRestoreTarget(targetDbName, targetCollectionName)
	defer unlockTarget()

	// ========================================================================
	// Phase 0: Acquire serialization lock + claim restore reference
	//
	// This MUST happen before reading any snapshot data or creating any target
	// resources. Without this, a concurrent DropSnapshot could delete the
	// source snapshot between Phase 1 and Phase 4, leaving an orphan target
	// collection and an ack callback that retries forever against a missing
	// snapshot.
	// ========================================================================
	phase0Lock, err := startRestoreLock(ctx, sourceCollectionID, snapshotName, targetDbName, targetCollectionName)
	if err != nil {
		return 0, merr.Wrap(err, "failed to acquire restore lock")
	}
	if err := sm.validateRestoreTargetAbsent(ctx, targetDbName, targetCollectionName); err != nil {
		phase0Lock.Close()
		return 0, err
	}

	// Pin the source snapshot while holding the phase-0 lock. The pin is the
	// persistent guard that any subsequent DropSnapshot (RPC / drop-collection
	// cascade / GC) observes and rejects against — pin checks already live in
	// snapshotMeta.DropSnapshot, so no separate ref-count mechanism is needed.
	//
	// TTL acts as an orphan-pin safety net: if the job fails to persist, datacoord
	// crashes between Pin and broadcast, or UnpinSnapshot fails at terminal state,
	// the pin self-expires so DropSnapshot is not blocked indefinitely. The default
	// is 24h (dataCoord.snapshot.restorePinTTLSeconds), well above the worst-case
	// restore wall time since restore is a segment-level S3 object copy (no data
	// rewrite) — even multi-TB restores complete in minutes.
	//
	// PinSnapshot also does its own GetSnapshot under pinMu, which closes the
	// TOCTOU against any DropSnapshot that committed between the proxy-level
	// check and now — replacing the previous re-validation step.
	pinTTLSeconds := Params.DataCoordCfg.SnapshotRestorePinTTLSeconds.GetAsInt64()
	pinID, activePins, err := sm.snapshotMeta.PinSnapshot(ctx, sourceCollectionID, snapshotName, pinTTLSeconds)
	if err != nil {
		phase0Lock.Close()
		return 0, merr.Wrap(err, "failed to pin source snapshot under restore lock")
	}
	copysegment.SetSnapshotActivePinsGauge(sourceCollectionID, snapshotName, activePins)
	phase0Lock.Close()
	mlog.Info(context.TODO(), "source snapshot pinned under phase 0 lock", mlog.Int64("pinID", pinID))

	// If any subsequent phase fails, release the pin we just claimed. On the
	// success path, ownership of the pin is transferred to the copy segment
	// job (job.PinId), which releases it upon terminal state transition. We
	// flip this flag to false before the successful return.
	pinOwned := true
	defer func() {
		if pinOwned {
			collID, snapName, remaining, unpinErr := sm.snapshotMeta.UnpinSnapshot(ctx, pinID)
			if unpinErr != nil {
				mlog.Warn(context.TODO(), "failed to release pin on failure path",
					mlog.Int64("pinID", pinID), mlog.Err(unpinErr))
				return
			}
			if snapName != "" {
				copysegment.SetSnapshotActivePinsGauge(collID, snapName, remaining)
			}
			mlog.Info(context.TODO(), "released pin on failure path", mlog.Int64("pinID", pinID))
		}
	}()

	// Phase 1: Read snapshot data (now protected by the refcount guard)
	snapshotData, err := sm.ReadSnapshotData(ctx, sourceCollectionID, snapshotName)
	if err != nil {
		return 0, merr.Wrap(err, "failed to read snapshot data")
	}
	mlog.Info(context.TODO(), "snapshot data loaded",
		mlog.Int("segmentCount", len(snapshotData.Segments)),
		mlog.Int("indexCount", len(snapshotData.Indexes)))

	// Phase 1.5: Validate CMEK compatibility
	// CMEK-encrypted collections can only be restored to databases with matching encryption zone
	if err := sm.validateCMEKCompatibility(ctx, snapshotData, targetDbName); err != nil {
		mlog.Warn(context.TODO(), "CMEK compatibility validation failed", mlog.Err(err))
		return 0, err
	}

	jobID, err = sm.finishRestoreSnapshot(
		ctx,
		mlog.With(
			mlog.String("snapshotName", snapshotName),
			mlog.Int64("sourceCollectionID", sourceCollectionID),
			mlog.String("targetCollection", targetCollectionName),
			mlog.String("targetDb", targetDbName),
		),
		snapshotData,
		snapshotName,
		sourceCollectionID,
		targetCollectionName,
		targetDbName,
		pinID,
		false,
		"",
		"",
		nil,
		startBroadcaster,
		rollback,
		validateResources,
	)
	if err != nil {
		if jobID != 0 {
			// Broadcast may have been persisted even though waiting for its ACK
			// failed. Keep the source pin for the callback/job in that case.
			pinOwned = false
		}
		return 0, err
	}
	// Success path: transfer ownership of the pin to the copy segment job
	// (job.PinId). The job's state machine will Unpin upon terminal transition
	// via UpdateJobStateAndReleaseRef.
	pinOwned = false
	return jobID, nil
}

func (sm *Manager) RestoreExternalSnapshot(
	ctx context.Context,
	snapshotS3Location string,
	targetCollectionName string,
	targetDbName string,
	externalSpec string,
	startExternalRestoreLock StartExternalRestoreLockFunc,
	startBroadcaster StartBroadcasterFunc,
	rollback RollbackFunc,
	validateResources ValidateResourcesFunc,
) (jobID int64, err error) {
	logger := mlog.With(
		mlog.String("snapshotS3Location", snapshotstorage.RedactSnapshotObjectPath(snapshotS3Location)),
		mlog.String("targetCollection", targetCollectionName),
		mlog.String("targetDb", targetDbName),
		mlog.Bool("externalSpecSet", externalSpec != ""),
	)

	if snapshotS3Location == "" {
		return 0, merr.WrapErrParameterInvalidMsg("snapshot_s3_location is required")
	}
	unlockTarget := sm.lockRestoreTarget(targetDbName, targetCollectionName)
	defer unlockTarget()

	resolved, err := snapshotstorage.ResolveForeignStorage(
		ctx,
		snapshotstorage.InstanceConfigFromParamtable(Params),
		snapshotstorage.DirectionRestore,
		snapshotS3Location,
		externalSpec,
	)
	if err != nil {
		return 0, err
	}

	phase0Lock, err := startExternalRestoreLock(ctx, targetDbName, targetCollectionName)
	if err != nil {
		return 0, merr.Wrap(err, "failed to acquire external restore lock")
	}
	defer func() {
		if phase0Lock != nil {
			phase0Lock.Close()
		}
	}()
	if err := sm.validateRestoreTargetAbsent(ctx, targetDbName, targetCollectionName); err != nil {
		return 0, err
	}

	snapshotData, err := sm.snapshotMeta.ReadAndValidateExternalSnapshotDataWithChunkManager(
		ctx,
		resolved.ForeignCM,
		resolved.ForeignStorageConfig,
		snapshotS3Location,
		true,
	)
	if err != nil {
		return 0, snapshotstorage.RedactExternalError(merr.Wrap(err, "failed to read external snapshot data"), externalSpec)
	}
	snapshotName := snapshotData.SnapshotInfo.GetName()
	if snapshotName == "" {
		snapshotName = snapshotS3Location
	}
	sourceCollectionID := snapshotData.SnapshotInfo.GetCollectionId()

	logger.Info(ctx, "external snapshot data loaded",
		mlog.String("snapshotName", snapshotName),
		mlog.Int64("sourceCollectionID", sourceCollectionID),
		mlog.Int("segmentCount", len(snapshotData.Segments)),
		mlog.Int("indexCount", len(snapshotData.Indexes)))

	if err := sm.validateCMEKCompatibility(ctx, snapshotData, targetDbName); err != nil {
		logger.Warn(ctx, "CMEK compatibility validation failed", mlog.Err(err))
		return 0, err
	}

	// RootCoord CreateCollection acquires the same broadcaster resource key, so
	// release the phase-0 lock before entering the common restore flow. The
	// per-target DataCoord lock above continues to serialize all restores.
	phase0Lock.Close()
	phase0Lock = nil

	return sm.finishRestoreSnapshot(
		ctx,
		logger,
		snapshotData,
		snapshotName,
		sourceCollectionID,
		targetCollectionName,
		targetDbName,
		0,
		true,
		snapshotS3Location,
		externalSpec,
		resolved.ForeignStorageConfig,
		startBroadcaster,
		rollback,
		validateResources,
	)
}

func (sm *Manager) finishRestoreSnapshot(
	ctx context.Context,
	logger *mlog.Logger,
	snapshotData *snapshotstorage.SnapshotData,
	snapshotName string,
	sourceCollectionID int64,
	targetCollectionName string,
	targetDbName string,
	pinID int64,
	external bool,
	snapshotS3Location string,
	externalSpec string,
	foreignConfig *indexpb.StorageConfig,
	startBroadcaster StartBroadcasterFunc,
	rollback RollbackFunc,
	validateResources ValidateResourcesFunc,
) (jobID int64, err error) {
	if sm.CollectionRestorer != nil {
		return sm.broadcastRestoreCollection(ctx, snapshotData, snapshotName, sourceCollectionID, targetCollectionName, targetDbName, pinID, external, snapshotS3Location, externalSpec)
	}
	snapshotFingerprint := ""
	if external {
		snapshotFingerprint, err = snapshotstorage.SnapshotFingerprint(snapshotData)
		if err != nil {
			return 0, merr.Wrap(err, "failed to fingerprint external snapshot")
		}
	}
	collectionID, err := sm.RestoreCollection(ctx, snapshotData, targetCollectionName, targetDbName)
	if err != nil {
		return 0, merr.Wrap(err, "failed to restore collection")
	}
	logger.Info(ctx, "collection and partitions restored", mlog.Int64("collectionID", collectionID))

	if err := sm.RestoreIndexes(ctx, snapshotData, collectionID, startBroadcaster, snapshotName); err != nil {
		logger.Error(ctx, "failed to restore indexes, rolling back", mlog.Err(err))
		if rollbackErr := rollback(ctx, targetDbName, targetCollectionName); rollbackErr != nil {
			logger.Error(ctx, "rollback failed", mlog.Err(rollbackErr))
		}
		return 0, merr.Wrap(err, "failed to restore indexes")
	}
	logger.Info(ctx, "indexes restored", mlog.Int("indexCount", len(snapshotData.Indexes)))

	jobID, err = sm.Allocator.AllocID(ctx)
	if err != nil {
		logger.Error(ctx, "failed to allocate job ID, rolling back", mlog.Err(err))
		if rollbackErr := rollback(ctx, targetDbName, targetCollectionName); rollbackErr != nil {
			logger.Error(ctx, "rollback failed", mlog.Err(rollbackErr))
		}
		return 0, merr.Wrap(err, "failed to allocate job ID")
	}
	logger.Info(ctx, "pre-allocated job ID for restore", mlog.Int64("jobID", jobID))

	restoreBroadcaster, err := startBroadcaster(ctx, collectionID, snapshotName)
	if err != nil {
		logger.Error(ctx, "failed to start broadcaster for restore message, rolling back", mlog.Err(err))
		if rollbackErr := rollback(ctx, targetDbName, targetCollectionName); rollbackErr != nil {
			logger.Error(ctx, "rollback failed", mlog.Err(rollbackErr))
		}
		return 0, merr.Wrap(err, "failed to start broadcaster for restore message")
	}
	defer func() {
		if restoreBroadcaster != nil {
			restoreBroadcaster.Close()
		}
	}()

	if valErr := validateResources(ctx, collectionID, snapshotData); valErr != nil {
		logger.Error(ctx, "resource validation failed, rolling back", mlog.Err(valErr))
		restoreBroadcaster.Close()
		restoreBroadcaster = nil
		if rollbackErr := rollback(ctx, targetDbName, targetCollectionName); rollbackErr != nil {
			logger.Error(ctx, "rollback failed", mlog.Err(rollbackErr))
		}
		return 0, merr.Wrap(valErr, "resource validation failed")
	}

	header := &message.RestoreSnapshotMessageHeader{
		SnapshotName:        snapshotName,
		CollectionId:        collectionID,
		JobId:               jobID,
		SourceCollectionId:  sourceCollectionID,
		PinId:               pinID,
		SnapshotFingerprint: snapshotFingerprint,
	}
	if external {
		// DataNode receives only the copy-segment task from WAL. Carry the
		// external source URI and external_spec in the header so the copy phase
		// can rebuild the foreign source storage config independently.
		header.External = true
		header.SnapshotS3Location = snapshotS3Location
		header.ExternalSpec = externalSpec
	}
	msg := message.NewRestoreSnapshotMessageBuilderV2().
		WithHeader(header).
		WithBody(&message.RestoreSnapshotMessageBody{}).
		WithUnreplicable().
		WithControlChannelBroadcast().
		MustBuildBroadcast()

	if _, bcErr := restoreBroadcaster.Broadcast(ctx, msg); bcErr != nil {
		restoreBroadcaster.Close()
		restoreBroadcaster = nil
		if broadcaster.IsBroadcastTaskNotCreated(bcErr) {
			logger.Error(ctx, "failed to broadcast restore message", mlog.Err(bcErr))
			if rollbackErr := rollback(ctx, targetDbName, targetCollectionName); rollbackErr != nil {
				logger.Error(ctx, "rollback failed", mlog.Err(rollbackErr))
			}
			return 0, merr.Wrap(bcErr, "failed to broadcast restore message")
		}
		// The broadcaster owns the registered task and continues it asynchronously.
		// Return the job ID instead of reporting a false failure.
		logger.Warn(ctx, "restore broadcast task registered but ACK wait did not complete",
			mlog.FieldJobID(jobID),
			mlog.Err(bcErr))
		return jobID, nil
	}

	logger.Info(ctx, "restore snapshot completed",
		mlog.Int64("collectionID", collectionID),
		mlog.Int64("jobID", jobID),
		mlog.Bool("external", external))
	return jobID, nil
}

func (sm *Manager) lockRestoreTarget(dbName, collectionName string) func() {
	sm.restoreTargetLockOnce.Do(func() {
		if sm.restoreTargetLock == nil {
			sm.restoreTargetLock = lock.NewKeyLock[restoreTarget]()
		}
	})
	// Match the database normalization used by DDL resource keys.
	if dbName == "" {
		dbName = util.DefaultDBName
	}
	target := restoreTarget{dbName: dbName, collectionName: collectionName}
	sm.restoreTargetLock.Lock(target)
	return func() {
		sm.restoreTargetLock.Unlock(target)
	}
}

func (sm *Manager) validateRestoreTargetAbsent(
	ctx context.Context,
	targetDbName string,
	targetCollectionName string,
) error {
	if _, err := metacache.GetDatabaseOrNotFound(sm.meta.MetaStore, targetDbName); err != nil {
		return merr.Wrap(err, "failed to validate restore target collection")
	}
	if sm.meta.GetCollectionByName(targetDbName, targetCollectionName) != nil {
		return merr.WrapErrParameterInvalidMsg(
			"target collection %s already exists in database %s",
			targetCollectionName,
			targetDbName,
		)
	}
	return nil
}

func (sm *Manager) ExportSnapshot(
	ctx context.Context,
	collectionID int64,
	snapshotName string,
	dbName string,
	collectionName string,
	targetS3Path string,
	externalSpec string,
) (int64, error) {
	logger := mlog.With(
		mlog.Int64("collectionID", collectionID),
		mlog.String("snapshotName", snapshotName),
		mlog.String("targetS3Path", snapshotstorage.RedactSnapshotObjectPath(targetS3Path)),
		mlog.Bool("externalSpecSet", externalSpec != ""),
	)
	logger.Info(ctx, "export snapshot request received")
	if sm.ExportManager == nil {
		return 0, merr.WrapErrServiceInternalMsg("snapshot export manager is not initialized")
	}
	jobID, err := sm.ExportManager.Submit(
		ctx,
		collectionID,
		snapshotName,
		dbName,
		collectionName,
		targetS3Path,
		externalSpec,
	)
	if err != nil {
		logger.Warn(ctx, "failed to submit snapshot export job", mlog.Err(err))
		return 0, err
	}
	logger.Info(ctx, "snapshot export job submitted", mlog.FieldJobID(jobID))
	return jobID, nil
}

func (sm *Manager) GetExportSnapshotState(jobID int64) (*datapb.ExportSnapshotJobInfo, error) {
	if sm.ExportManager == nil {
		return nil, merr.WrapErrServiceInternalMsg("snapshot export manager is not initialized")
	}
	return sm.ExportManager.GetJobInfo(jobID)
}

// RestoreCollection creates a new collection and its user partitions based on snapshot data.
func (sm *Manager) RestoreCollection(
	ctx context.Context,
	snapshotData *snapshotstorage.SnapshotData,
	targetCollectionName, targetDbName string,
) (int64, error) {
	collection := snapshotData.Collection

	// Clone the schema to avoid modifying the original snapshot data,
	// and update the schema name and database name to match the target.
	// This is required because Milvus validates that CollectionName == Schema.Name.
	schema := proto.Clone(collection.Schema).(*schemapb.CollectionSchema)
	schema.Name = targetCollectionName
	schema.DbName = targetDbName

	schemaInBytes, err := proto.Marshal(schema)
	if err != nil {
		return 0, err
	}

	// preserve field ids
	properties := common.CloneKeyValuePairs(collection.GetProperties())
	if len(properties) == 0 {
		// Snapshots created before collection metadata was populated in
		// CollectionDescription keep these values in schema properties.
		properties = common.CloneKeyValuePairs(schema.GetProperties())
	}
	properties = append(properties, &commonpb.KeyValuePair{
		Key:   util.PreserveFieldIdsKey,
		Value: strconv.FormatBool(true),
	})

	// Build CreateCollectionRequest
	req := &milvuspb.CreateCollectionRequest{
		DbName:           targetDbName,
		CollectionName:   targetCollectionName,
		Schema:           schemaInBytes,
		ShardsNum:        int32(collection.NumShards),
		ConsistencyLevel: collection.ConsistencyLevel,
		Properties:       properties,
		NumPartitions:    collection.NumPartitions,
	}

	// Call RootCoord to create collection
	if err := sm.Broker.CreateCollection(ctx, req); err != nil {
		return 0, err
	}

	// Get the new collection ID by its name. CreateCollection returns once
	// RootCoord has applied it, so the view already holds the collection.
	coll := sm.meta.GetCollectionByName(targetDbName, targetCollectionName)
	if coll == nil {
		return 0, merr.WrapErrCollectionNotFoundWithDB(targetDbName, targetCollectionName)
	}
	collectionID := coll.ID

	// Create user partitions
	if err := sm.restoreUserPartitions(ctx, snapshotData, targetCollectionName, targetDbName); err != nil {
		return 0, err
	}

	return collectionID, nil
}

// RestoreIndexes restores indexes from snapshot data by broadcasting CreateIndex messages directly to DDL WAL.
// This bypasses CreateIndex validation (e.g., ParseAndVerifyNestedPath) because snapshot data
// already contains properly formatted index parameters (e.g., json_path in JSON Pointer format).
//
// Note: Each broadcaster can only be used once due to resource key lock consumption,
// so we need to create a new broadcaster for each index.
func (sm *Manager) prepareRestoredIndex(
	ctx context.Context,
	schema *schemapb.CollectionSchema,
	collectionID int64,
	indexInfo *indexpb.IndexInfo,
) (*model.Index, error) {
	indexID, err := sm.Allocator.AllocID(ctx)
	if err != nil {
		return nil, merr.Wrap(err, "failed to allocate index ID")
	}

	idx := &model.Index{
		CollectionID:    collectionID,
		FieldID:         indexInfo.GetFieldID(),
		IndexID:         indexID,
		IndexName:       indexInfo.GetIndexName(),
		TypeParams:      index.DeleteParams(indexInfo.GetTypeParams(), []string{common.MmapEnabledKey, common.WarmupKey}),
		IndexParams:     indexInfo.GetIndexParams(),
		CreateTime:      uint64(time.Now().UnixNano()),
		IsAutoIndex:     indexInfo.GetIsAutoIndex(),
		UserIndexParams: indexInfo.GetUserIndexParams(),
	}

	restoredField := typeutil.GetField(schema, idx.FieldID)
	if indexType := meta.GetIndexType(idx.IndexParams); indexType != "" {
		if _, err := indexparamcheck.GetIndexCheckerMgrInstance().GetChecker(indexType); err != nil {
			return nil, merr.Wrapf(err, "failed to validate index %s", indexInfo.GetIndexName())
		}
	}
	if err := indexparamcheck.ValidateIndexParams(idx, restoredField != nil && typeutil.IsVectorType(restoredField.GetDataType())); err != nil {
		return nil, merr.Wrapf(err, "failed to validate index %s", indexInfo.GetIndexName())
	}
	if err := index.CheckOrdinaryArraySortIndex(restoredField, meta.GetIndexType(idx.IndexParams), sm.IndexEngineVersionManager); err != nil {
		return nil, merr.Wrapf(err, "failed to validate index %s", indexInfo.GetIndexName())
	}
	if err := sm.CheckJSONPathIndexVersion(idx); err != nil {
		return nil, merr.Wrapf(err, "failed to validate index %s", indexInfo.GetIndexName())
	}
	resolvedScalarVersion := int32(0)
	if sm.IndexEngineVersionManager != nil {
		resolvedScalarVersion = sm.IndexEngineVersionManager.ResolveScalarIndexVersion()
	}
	if err := index.CheckFMIndexEngineVersion(idx.IndexParams, resolvedScalarVersion); err != nil {
		return nil, merr.Wrapf(err, "failed to validate index %s", indexInfo.GetIndexName())
	}
	if err := index.CheckArrayIndexSupport(restoredField, resolvedScalarVersion); err != nil {
		return nil, merr.Wrapf(err, "failed to validate index %s", indexInfo.GetIndexName())
	}
	return idx, nil
}

func (sm *Manager) RestoreIndexes(
	ctx context.Context,
	snapshotData *snapshotstorage.SnapshotData,
	collectionID int64,
	startBroadcaster StartBroadcasterFunc,
	snapshotName string,
) error {
	// Get collection info for dbId
	coll, err := sm.meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return merr.Wrapf(err, "failed to get collection %d", collectionID)
	}

	// Apply the same index policy (multi-scalar gate, per-field cap, dedup) as CreateIndex.
	if err := index.ValidateRestoredIndexes(coll.Schema, snapshotData.Indexes); err != nil {
		return err
	}

	// Prepare and validate every index before broadcasting any of them so a late
	// validation failure does not leave earlier indexes committed to the DDL WAL.
	prepared := make([]*model.Index, 0, len(snapshotData.Indexes))
	for _, indexInfo := range snapshotData.Indexes {
		idx, err := sm.prepareRestoredIndex(ctx, coll.Schema, collectionID, indexInfo)
		if err != nil {
			return err
		}
		prepared = append(prepared, idx)
	}

	for _, idx := range prepared {
		// Create a new broadcaster for each index
		// (each broadcaster can only be used once due to resource key lock consumption)
		b, err := startBroadcaster(ctx, collectionID, snapshotName)
		if err != nil {
			return merr.Wrapf(err, "failed to start broadcaster for index %s", idx.IndexName)
		}

		// Broadcast CreateIndex message directly to DDL WAL
		_, err = b.Broadcast(ctx, message.NewCreateIndexMessageBuilderV2().
			WithHeader(&message.CreateIndexMessageHeader{
				DbId:         coll.DatabaseID,
				CollectionId: collectionID,
				FieldId:      idx.FieldID,
				IndexId:      idx.IndexID,
				IndexName:    idx.IndexName,
			}).
			WithBody(&message.CreateIndexMessageBody{
				FieldIndex: model.MarshalIndexModel(idx),
			}).
			WithControlChannelBroadcast().
			MustBuildBroadcast(),
		)
		b.Close()
		if err != nil {
			return merr.Wrapf(err, "failed to broadcast create index %s", idx.IndexName)
		}

		mlog.Info(ctx, "index restored via DDL WAL broadcast",
			mlog.String("indexName", idx.IndexName),
			mlog.Int64("fieldID", idx.FieldID),
			mlog.Int64("indexID", idx.IndexID))
	}
	return nil
}

// RestoreData handles the data restoration phase of snapshot restore.
// It builds partition/channel mappings and creates the copy segment job.
// Collection and partition creation should be handled by the caller (services.go).
//
// Process flow:
//  1. Check if job already exists (idempotency)
//  2. Build partition mapping
//  3. Build channel mapping
//  4. Create copy segment job
func (sm *Manager) RestoreData(
	ctx context.Context,
	sourceCollectionID int64,
	snapshotName string,
	collectionID int64,
	jobID int64,
	pinID int64,
) (int64, error) {
	return sm.restoreData(ctx, sourceCollectionID, snapshotName, "", collectionID, jobID, pinID, false, "", "")
}

func (sm *Manager) RestoreExternalData(
	ctx context.Context,
	sourceCollectionID int64,
	snapshotName string,
	snapshotS3Location string,
	collectionID int64,
	jobID int64,
	externalSpec string,
	snapshotFingerprint string,
) (int64, error) {
	return sm.restoreData(ctx, sourceCollectionID, snapshotName, snapshotS3Location, collectionID, jobID, 0, true, externalSpec, snapshotFingerprint)
}

func (sm *Manager) restoreData(
	ctx context.Context,
	sourceCollectionID int64,
	snapshotName string,
	snapshotS3Location string,
	collectionID int64,
	jobID int64,
	pinID int64,
	external bool,
	externalSpec string,
	expectedSnapshotFingerprint string,
	publication ...*restorePublication,
) (int64, error) {
	mlog.Info(ctx, "restore data started",
		mlog.String("snapshot", snapshotName),
		mlog.String("snapshotS3Location", snapshotstorage.RedactSnapshotObjectPath(snapshotS3Location)),
		mlog.Int64("sourceCollectionID", sourceCollectionID),
		mlog.Int64("collectionID", collectionID),
		mlog.Int64("jobID", jobID),
		mlog.Bool("external", external),
		mlog.Bool("externalSpecSet", externalSpec != ""))
	handleExternalError := func(operation string, err error) (int64, error) {
		return sm.handleExternalRestoreSourceError(
			ctx,
			sourceCollectionID,
			snapshotName,
			snapshotS3Location,
			externalSpec,
			collectionID,
			jobID,
			operation,
			err,
			publication...,
		)
	}

	// ========== Phase 1: Idempotency check ==========
	// Check if job already exists (WAL replay scenario)
	existingJob := sm.copySegmentMeta.GetJob(ctx, jobID)
	if existingJob != nil {
		mlog.Info(context.TODO(), "job already exists, skip creation (idempotent)")
		return jobID, nil
	}

	var snapshotData *snapshotstorage.SnapshotData
	var err error
	if external {
		resolved, resolveErr := snapshotstorage.ResolveForeignStorage(
			ctx,
			snapshotstorage.InstanceConfigFromParamtable(Params),
			snapshotstorage.DirectionRestore,
			snapshotS3Location,
			externalSpec,
		)
		if resolveErr != nil {
			return handleExternalError("failed to resolve external snapshot storage", resolveErr)
		}
		snapshotData, err = sm.snapshotMeta.ReadAndValidateExternalSnapshotDataWithChunkManager(
			ctx,
			resolved.ForeignCM,
			resolved.ForeignStorageConfig,
			snapshotS3Location,
			true,
		)
	} else {
		snapshotData, err = sm.ReadSnapshotData(ctx, sourceCollectionID, snapshotName)
	}
	if err != nil {
		if external {
			return handleExternalError("failed to read external snapshot data", err)
		}
		mlog.Error(ctx, "failed to read snapshot data", mlog.Err(err))
		return 0, merr.Wrap(err, "failed to read snapshot data")
	}
	actualSnapshotFingerprint := ""
	if external {
		if expectedSnapshotFingerprint != "" {
			matched, verifyErr := snapshotstorage.VerifySnapshotFingerprint(snapshotData, expectedSnapshotFingerprint)
			if verifyErr != nil {
				return handleExternalError("failed to fingerprint external snapshot", verifyErr)
			}
			if !matched {
				fingerprintErr := merr.WrapErrDataIntegrityMsg(
					"external snapshot changed after preflight validation",
				)
				return handleExternalError("snapshot fingerprint mismatch", fingerprintErr)
			}
			if snapshotstorage.IsLegacySnapshotFingerprint(expectedSnapshotFingerprint) {
				snapshotData = snapshotstorage.StripSegmentStats(snapshotData)
			}
			// Keep the verified fingerprint verbatim (including legacy v1) so
			// subsequent loadCopySnapshot reloads of the unmodified object verify
			// and strip Stats under the same rule instead of hashing Stats != nil
			// against a stripped-Stats v2 digest.
			actualSnapshotFingerprint = expectedSnapshotFingerprint
		}
		if actualSnapshotFingerprint == "" {
			actualSnapshotFingerprint, err = snapshotstorage.SnapshotFingerprint(snapshotData)
			if err != nil {
				return handleExternalError("failed to fingerprint external snapshot", err)
			}
		}
	}

	// ========== Phase 2: Build partition mapping ==========
	partitionMapping, err := sm.buildPartitionMapping(ctx, snapshotData, collectionID)
	if err != nil {
		if external {
			return handleExternalError("partition mapping failed", err)
		}
		mlog.Error(ctx, "failed to build partition mapping", mlog.Err(err))
		return 0, merr.Wrap(err, "partition mapping failed")
	}
	mlog.Info(context.TODO(), "partition mapping built", mlog.Any("partitionMapping", partitionMapping))

	// ========== Phase 3: Build channel mapping ==========
	channelMapping, err := sm.buildChannelMapping(ctx, snapshotData, collectionID)
	if err != nil {
		if external {
			return handleExternalError("channel mapping failed", err)
		}
		mlog.Error(ctx, "failed to build channel mapping", mlog.Err(err))
		return 0, merr.Wrap(err, "channel mapping failed")
	}

	// ========== Phase 4: Create copy segment job ==========
	// Use the pre-allocated jobID from the WAL message
	if err := sm.createRestoreJob(
		ctx,
		collectionID,
		channelMapping,
		partitionMapping,
		snapshotData,
		jobID,
		pinID,
		external,
		snapshotS3Location,
		externalSpec,
		actualSnapshotFingerprint,
		publication...,
	); err != nil {
		if external {
			return handleExternalError("restore job creation failed", err)
		}
		mlog.Error(ctx, "failed to create restore job", mlog.Err(err))
		return 0, merr.Wrap(err, "restore job creation failed")
	}

	mlog.Info(context.TODO(), "restore data completed successfully",
		mlog.Int64("jobID", jobID),
		mlog.Int64("collectionID", collectionID))

	return jobID, nil
}

func (sm *Manager) handleExternalRestoreSourceError(
	ctx context.Context,
	sourceCollectionID int64,
	snapshotName string,
	snapshotS3Location string,
	externalSpec string,
	collectionID int64,
	jobID int64,
	operation string,
	err error,
	publication ...*restorePublication,
) (int64, error) {
	wrappedErr := merr.Wrap(err, operation)
	if !copysegment.IsPermanentSnapshotError(err) {
		return 0, snapshotstorage.RedactExternalError(wrappedErr, externalSpec)
	}
	sanitizedReason := snapshotstorage.RedactExternalErrorText(wrappedErr.Error(), externalSpec)

	createsCollection := len(publication) > 0 && publication[0] != nil && publication[0].createsCollection
	now := uint64(time.Now().UnixNano())
	failedJob := &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       collectionID,
			State:              datapb.CopySegmentJobState_CopySegmentJobPending,
			StartTs:            now,
			CompleteTs:         now,
			SnapshotName:       snapshotName,
			SourceCollectionId: sourceCollectionID,
			External:           true,
			SnapshotS3Location: snapshotS3Location,
			CreatesCollection:  createsCollection,
		},
		Tr: timerecord.NewTimeRecorder("copy segment job"),
	}
	copysegment.UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed)(failedJob)
	copysegment.UpdateCopyJobReason(sanitizedReason)(failedJob)
	if addErr := sm.copySegmentMeta.AddJob(ctx, failedJob); addErr != nil {
		return 0, merr.Wrap(addErr, "failed to persist failed external restore job")
	}

	mlog.Warn(ctx, "external snapshot restore failed permanently; restore job marked failed",
		mlog.FieldJobID(jobID),
		mlog.Int64("collectionID", collectionID),
		mlog.String("snapshotS3Location", snapshotstorage.RedactSnapshotObjectPath(snapshotS3Location)),
		mlog.String("error", sanitizedReason))
	return jobID, nil
}

// ============================================================================
// Restore Helper Functions (private)
// ============================================================================

// restoreUserPartitions creates user partitions based on snapshot data.
// It creates partitions that exist in the snapshot but not in the target collection.
func (sm *Manager) restoreUserPartitions(
	ctx context.Context,
	snapshotData *snapshotstorage.SnapshotData,
	targetCollectionName, targetDbName string,
) error {
	hasPartitionKey := typeutil.HasPartitionKey(snapshotData.Collection.GetSchema())
	defaultPartitionName := Params.CommonCfg.DefaultPartitionName.GetValue()
	userCreatedPartitions := make([]string, 0)
	if !hasPartitionKey {
		for partitionName := range snapshotData.Collection.GetPartitions() {
			if partitionName == defaultPartitionName {
				continue
			}

			parts := strings.Split(partitionName, "_")
			if len(parts) == 2 && parts[0] == defaultPartitionName {
				continue
			}
			userCreatedPartitions = append(userCreatedPartitions, partitionName)
		}
	}

	// Create user partitions that don't exist yet
	for _, partitionName := range userCreatedPartitions {
		// Create the partition
		req := &milvuspb.CreatePartitionRequest{
			DbName:         targetDbName,
			CollectionName: targetCollectionName,
			PartitionName:  partitionName,
		}

		if err := sm.Broker.CreatePartition(ctx, req); err != nil {
			return merr.Wrapf(err, "failed to create partition %s", partitionName)
		}
	}

	return nil
}

// buildPartitionMapping builds a mapping from snapshot partition IDs to target partition IDs.
func (sm *Manager) buildPartitionMapping(
	ctx context.Context,
	snapshotData *snapshotstorage.SnapshotData,
	collectionID int64,
) (map[int64]int64, error) {
	// Get current partitions
	coll, err := sm.meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return nil, err
	}

	// Build snapshot partition ID to target partition ID mapping with same name
	partitionMapping := make(map[int64]int64)
	for partitionName, partitionID := range snapshotData.Collection.GetPartitions() {
		targetPartID, ok := coll.LivePartitionID(partitionName)
		if !ok {
			return nil, merr.WrapErrDataIntegrityMsg(
				"partition %s from snapshot not found in target collection", partitionName)
		}
		partitionMapping[partitionID] = targetPartID
	}

	return partitionMapping, nil
}

// buildChannelMapping generates a mapping from snapshot channels to target collection channels.
// It ensures that the channel count matches and returns a sorted mapping.
func (sm *Manager) buildChannelMapping(
	ctx context.Context,
	snapshotData *snapshotstorage.SnapshotData,
	targetCollectionID int64,
) (map[string]string, error) {
	if len(snapshotData.Segments) == 0 {
		return make(map[string]string), nil
	}

	snapshotChannels := append([]string(nil), snapshotData.Collection.GetVirtualChannelNames()...)

	// Get target collection channels
	targetChannels, err := sm.getChannelsByCollectionID(ctx, targetCollectionID)
	if err != nil {
		mlog.Error(ctx, "failed to get channels by collection ID", mlog.Err(err))
		return nil, err
	}

	// Validate count
	if len(targetChannels) != len(snapshotChannels) {
		return nil, merr.WrapErrDataIntegrityMsg(
			"channel count mismatch between snapshot and target collection: snapshot=%d, target=%d",
			len(snapshotChannels), len(targetChannels))
	}

	// Build mapping (sorted)
	sort.Strings(snapshotChannels)

	targetChannelNames := make([]string, len(targetChannels))
	for i, ch := range targetChannels {
		targetChannelNames[i] = ch.GetName()
	}
	sort.Strings(targetChannelNames)

	mapping := make(map[string]string)
	for i, targetChannel := range targetChannelNames {
		mapping[snapshotChannels[i]] = targetChannel
	}

	return mapping, nil
}

// createRestoreJob creates a copy segment job for snapshot restore.
// This is the internal implementation of restoreSnapshotByCopy from services.go.
// The jobID must be pre-allocated by the caller.
func (sm *Manager) createRestoreJob(
	ctx context.Context,
	targetCollection int64,
	channelMapping map[string]string,
	partitionMapping map[int64]int64,
	snapshotData *snapshotstorage.SnapshotData,
	jobID int64,
	pinID int64,
	external bool,
	snapshotS3Location string,
	externalSpec string,
	snapshotFingerprint string,
	publication ...*restorePublication,
) error {
	var starts map[string]uint64
	createsCollection := false
	if len(publication) > 0 {
		starts = publication[0].starts
		createsCollection = publication[0].createsCollection
	}
	// Validate which segments exist in local meta for same-cluster restore.
	// External restore reads source metadata from object storage; source
	// segments do not exist in the target cluster's DataCoord meta.
	validSegments := make([]*datapb.SegmentDescription, 0, len(snapshotData.Segments))
	for _, segDesc := range snapshotData.Segments {
		sourceSegmentID := segDesc.GetSegmentId()
		if !external && !createsCollection {
			if sm.meta.GetSegment(ctx, sourceSegmentID) == nil {
				mlog.Warn(ctx, "source segment not found in meta, skipping",
					mlog.Int64("sourceSegmentID", sourceSegmentID))
				continue
			}
		}
		validSegments = append(validSegments, segDesc)
	}

	// The callback allocates IDs once and persists them in the Job before any
	// native target segment is registered. Retries find that Job by WAL JobID.
	var targetSegmentIDStart int64
	if len(validSegments) > 0 {
		var err error
		targetSegmentIDStart, _, err = sm.Allocator.AllocN(int64(len(validSegments)))
		if err != nil {
			return err
		}
	}

	// Create ID mappings and pre-register target segments
	idMappings := make([]*datapb.CopySegmentIDMapping, 0, len(validSegments))
	totalRows := int64(0)
	targetSegments := make(map[int64]*meta.SegmentInfo, len(validSegments))
	for i, segDesc := range validSegments {
		sourceSegmentID := segDesc.GetSegmentId()
		targetSegmentID := targetSegmentIDStart + int64(i)
		totalRows += segDesc.GetNumOfRows()

		// Apply partition mapping
		sourcePartitionID := segDesc.GetPartitionId()
		targetPartitionID, ok := partitionMapping[sourcePartitionID]
		if !ok {
			// L0 segments may not have partition mapping
			if segDesc.GetSegmentLevel() == datapb.SegmentLevel_L0 {
				targetPartitionID = -1
			} else {
				err := merr.WrapErrDataIntegrityMsg(
					"partition mapping not found for segment: sourceSegmentID=%d, sourcePartitionID=%d",
					sourceSegmentID, sourcePartitionID)
				mlog.Error(context.TODO(), "partition mapping missing", mlog.Err(err))
				return err
			}
		}

		idMappings = append(idMappings, &datapb.CopySegmentIDMapping{
			SourceSegmentId: sourceSegmentID,
			TargetSegmentId: targetSegmentID,
			PartitionId:     targetPartitionID,
		})

		// Apply channel mapping
		targetChannelName, ok := channelMapping[segDesc.GetChannelName()]
		if !ok {
			err := merr.WrapErrDataIntegrityMsg(
				"channel mapping missing for channel: %s", segDesc.GetChannelName())
			mlog.Error(context.TODO(), "channel mapping not found", mlog.Err(err))
			return err
		}

		if !createsCollection {
			resolvedStats := copysegment.ResolveRestoreSegmentStats(segDesc)
			targetSegments[targetSegmentID] = copysegment.RestoredSegmentInfo(
				segDesc,
				targetCollection,
				targetPartitionID,
				targetSegmentID,
				targetChannelName,
				starts[targetChannelName],
				resolvedStats,
			)
		}
	}

	// Pre-register all target segments in meta to ensure they exist when copy tasks run
	for _, targetSegment := range targetSegments {
		if err := sm.meta.AddSegment(ctx, targetSegment); err != nil {
			mlog.Error(context.TODO(), "failed to pre-register target segment", mlog.Err(err))
			return err
		}
	}

	// Pre-register channel's checkpoint
	collection, err := sm.handler.GetCollection(ctx, targetCollection)
	if err != nil {
		mlog.Error(context.TODO(), "failed to get collection", mlog.Err(err))
		return err
	}
	for _, channel := range channelMapping {
		startPosition := meta.ToMsgPosition(channel, collection.StartPositions)
		if err := sm.meta.UpdateChannelCheckpoint(ctx, channel, startPosition); err != nil {
			mlog.Error(context.TODO(), "failed to pre-register channel checkpoint", mlog.Err(err))
			return err
		}
	}

	// Create copy segment job
	jobTimeout := Params.DataCoordCfg.CopySegmentJobTimeout.GetAsDuration(time.Second)
	copyJob := &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:        jobID,
			CollectionId: targetCollection,
			State:        datapb.CopySegmentJobState_CopySegmentJobPending,
			IdMappings:   idMappings,
			TimeoutTs:    copysegment.CopyJobTimeoutTs(jobTimeout),
			StartTs:      uint64(time.Now().UnixNano()),
			Options: []*commonpb.KeyValuePair{
				{Key: "copy_index", Value: "true"},
				{Key: "source_type", Value: "snapshot"},
			},
			TotalSegments:                int64(len(idMappings)),
			TotalRows:                    totalRows,
			SnapshotName:                 snapshotData.SnapshotInfo.GetName(),
			SourceCollectionId:           snapshotData.SnapshotInfo.GetCollectionId(),
			PinId:                        pinID,
			External:                     external,
			SnapshotS3Location:           snapshotS3Location,
			ExternalSpec:                 externalSpec,
			SnapshotFingerprint:          snapshotFingerprint,
			TransformStartAfterTimeticks: starts,
			CreatesCollection:            createsCollection,
			ChannelMapping:               channelMapping,
		},
		Tr:            timerecord.NewTimeRecorder("copy segment job"),
		SnapshotCache: newRestoreSnapshotCache(external, snapshotData),
	}

	// NOTE: The restore reference has already been claimed in Phase 0 of
	// RestoreSnapshot (service layer) before any snapshot data was read. The
	// reference is now transferred to this job and will be released by
	// UpdateJobStateAndReleaseRef when the job reaches a terminal state.
	//
	// Save job to metadata. If AddJob fails, the ack callback will retry
	// (see ack_callback_scheduler) or eventually fail terminally; the
	// ref-count release on terminal failure is the responsibility of WU-3
	// (terminal error classification) in the broadcaster layer.
	if err := sm.copySegmentMeta.AddJob(ctx, copyJob); err != nil {
		mlog.Error(context.TODO(), "failed to save copy segment job",
			mlog.Int64("sourceCollectionID", snapshotData.SnapshotInfo.GetCollectionId()),
			mlog.String("snapshot", snapshotData.SnapshotInfo.GetName()), mlog.Err(err))
		return err
	}

	mlog.Info(context.TODO(), "copy segment job created successfully",
		mlog.Int64("jobID", jobID),
		mlog.Int("totalSegments", len(idMappings)))

	return nil
}

func newRestoreSnapshotCache(external bool, snapshotData *snapshotstorage.SnapshotData) *copysegment.CopySegmentSnapshotCache {
	if external {
		// External restores re-read and re-fingerprint the foreign bundle inside
		// the copy job to detect out-of-band mutations before copying.
		return &copysegment.CopySegmentSnapshotCache{}
	}
	return copysegment.NewCopySegmentSnapshotCache(snapshotData)
}

// ============================================================================
// Restore State Query
// ============================================================================

// ReadSnapshotData reads snapshot data from storage.
// This is a convenience wrapper for snapshotMeta.ReadSnapshotData.
func (sm *Manager) ReadSnapshotData(ctx context.Context, collectionID int64, snapshotName string) (*snapshotstorage.SnapshotData, error) {
	return sm.snapshotMeta.ReadSnapshotData(ctx, collectionID, snapshotName, true)
}

// GetRestoreState retrieves the current state of a restore job.
func (sm *Manager) GetRestoreState(ctx context.Context, jobID int64) (*datapb.RestoreSnapshotInfo, error) {
	// Get job
	job := sm.copySegmentMeta.GetJob(ctx, jobID)
	if job == nil {
		err := merr.WrapErrImportSysFailedMsg("restore job not found: jobID=%d", jobID)
		mlog.Warn(context.TODO(), "restore job not found")
		return nil, err
	}

	// Build restore info using centralized helper
	restoreInfo := sm.buildRestoreInfo(job)

	mlog.Info(context.TODO(), "get restore state completed",
		mlog.String("state", restoreInfo.GetState().String()),
		mlog.Int32("progress", restoreInfo.GetProgress()))

	return restoreInfo, nil
}

// ListRestoreJobs returns a list of all restore jobs, optionally filtered by collection ID or database ID.
func (sm *Manager) ListRestoreJobs(
	ctx context.Context,
	collectionIDFilter, dbID int64,
) ([]*datapb.RestoreSnapshotInfo, error) {
	// Get all jobs
	jobs := sm.copySegmentMeta.GetJobBy(ctx)

	// Build a set of collection IDs in the database for db-level filtering
	var dbCollections map[int64]struct{}
	if dbID != 0 && collectionIDFilter == 0 {
		dbCollections = sm.getDBCollectionIDs(dbID)
	}

	// Filter by collection/database and build restore info list
	restoreInfos := make([]*datapb.RestoreSnapshotInfo, 0)
	for _, job := range jobs {
		if collectionIDFilter != 0 && job.GetCollectionId() != collectionIDFilter {
			continue
		}
		if dbCollections != nil {
			if _, ok := dbCollections[job.GetCollectionId()]; !ok {
				continue
			}
		}

		restoreInfos = append(restoreInfos, sm.buildRestoreInfo(job))
	}

	mlog.Info(ctx, "list restore jobs completed",
		mlog.Int("totalJobs", len(restoreInfos)),
		mlog.Int64("filterCollectionId", collectionIDFilter),
		mlog.Int64("filterDbId", dbID))

	return restoreInfos, nil
}

// PinSnapshotData pins a snapshot and returns a unique pin ID.
func (sm *Manager) PinSnapshotData(ctx context.Context, collectionID int64, name string, ttlSeconds int64) (int64, error) {
	pinID, active, err := sm.snapshotMeta.PinSnapshot(ctx, collectionID, name, ttlSeconds)
	if err != nil {
		return 0, err
	}
	copysegment.SetSnapshotActivePinsGauge(collectionID, name, active)
	return pinID, nil
}

// UnpinSnapshotData removes a pin by ID.
func (sm *Manager) UnpinSnapshotData(ctx context.Context, pinID int64) error {
	collID, name, active, err := sm.snapshotMeta.UnpinSnapshot(ctx, pinID)
	if err != nil {
		return err
	}
	if name != "" {
		copysegment.SetSnapshotActivePinsGauge(collID, name, active)
	}
	return nil
}

// deleteSnapshotActivePinsGauge drops the active-pins gauge series for a
// dropped snapshot. Safe to call even if no series was emitted.
func deleteSnapshotActivePinsGauge(collectionID int64, name string) {
	metrics.DataCoordSnapshotActivePins.DeleteLabelValues(strconv.FormatInt(collectionID, 10), name)
}

// HasActivePins reports whether the named snapshot has any non-expired pins.
func (sm *Manager) HasActivePins(ctx context.Context, collectionID int64, name string) (bool, error) {
	return sm.snapshotMeta.HasActivePins(ctx, collectionID, name)
}

// ============================================================================
// Common Helper Functions (private)
// ============================================================================

// getDBCollectionIDs returns the set of collection IDs belonging to a database.
// Used by ListSnapshots and ListRestoreJobs for database-level filtering.
func (sm *Manager) getDBCollectionIDs(dbID int64) map[int64]struct{} {
	result := make(map[int64]struct{})
	for _, coll := range sm.meta.GetAllCollections() {
		if coll.DatabaseID == dbID {
			result[coll.ID] = struct{}{}
		}
	}
	return result
}

// buildRestoreInfo constructs a RestoreSnapshotInfo from a CopySegmentJob.
// This centralizes the conversion logic to eliminate code duplication.
func (sm *Manager) buildRestoreInfo(job copysegment.CopySegmentJob) *datapb.RestoreSnapshotInfo {
	state := sm.convertJobState(job.GetState())
	timeCost := sm.calculateTimeCost(job)
	reason := job.GetReason()
	// Hide terminal restore state from external callers until the source
	// snapshot pin is released (or expires), so an immediate DropSnapshot
	// after observing Completed/Failed never hits ErrSnapshotPinned.
	if (state == datapb.RestoreSnapshotState_RestoreSnapshotCompleted ||
		state == datapb.RestoreSnapshotState_RestoreSnapshotFailed) &&
		job.GetPinId() > 0 && sm.snapshotMeta != nil && sm.snapshotMeta.IsPinActive(job.GetPinId()) {
		state = datapb.RestoreSnapshotState_RestoreSnapshotExecuting
		timeCost = 0
		reason = ""
	}
	return &datapb.RestoreSnapshotInfo{
		JobId:        job.GetJobId(),
		SnapshotName: job.GetSnapshotName(),
		CollectionId: job.GetCollectionId(),
		DbId:         job.GetDbId(),
		State:        state,
		Progress:     sm.calculateProgress(job),
		Reason:       reason,
		TimeCost:     timeCost,
		StartTime:    job.GetStartTs() / 1e6, // Convert nanoseconds to milliseconds
	}
}

// convertJobState converts CopySegmentJobState to RestoreSnapshotState.
// This eliminates code duplication between GetRestoreState and ListRestoreJobs.
func (sm *Manager) convertJobState(jobState datapb.CopySegmentJobState) datapb.RestoreSnapshotState {
	switch jobState {
	case datapb.CopySegmentJobState_CopySegmentJobPending:
		return datapb.RestoreSnapshotState_RestoreSnapshotPending
	case datapb.CopySegmentJobState_CopySegmentJobExecuting:
		return datapb.RestoreSnapshotState_RestoreSnapshotExecuting
	case datapb.CopySegmentJobState_CopySegmentJobCompleted:
		return datapb.RestoreSnapshotState_RestoreSnapshotCompleted
	case datapb.CopySegmentJobState_CopySegmentJobFailed:
		return datapb.RestoreSnapshotState_RestoreSnapshotFailed
	default:
		return datapb.RestoreSnapshotState_RestoreSnapshotNone
	}
}

// calculateProgress computes the restore progress as a percentage (0-100).
// This eliminates code duplication between GetRestoreState and ListRestoreJobs.
func (sm *Manager) calculateProgress(job copysegment.CopySegmentJob) int32 {
	if job.GetTotalSegments() > 0 {
		return int32((job.GetCopiedSegments() * 100) / job.GetTotalSegments())
	}
	return 100
}

// calculateTimeCost computes the time cost in milliseconds.
// This eliminates code duplication between GetRestoreState and ListRestoreJobs.
func (sm *Manager) calculateTimeCost(job copysegment.CopySegmentJob) uint64 {
	if job.GetStartTs() > 0 && job.GetCompleteTs() > 0 {
		return (job.GetCompleteTs() - job.GetStartTs()) / 1e6 // Convert nanoseconds to milliseconds
	}
	return 0
}

// checkJSONPathIndexVersion rejects JSON path indexes with STL_SORT, BITMAP,
// or HYBRID if the cluster's scalar index engine version is below
// the existing scalar/packed-array format threshold, or the software gate is off.
func (sm *Manager) CheckJSONPathIndexVersion(idx *model.Index) error {
	indexType := meta.GetIndexType(idx.IndexParams)
	if indexType != indexparamcheck.IndexSTLSORT &&
		indexType != indexparamcheck.IndexBitmap &&
		indexType != indexparamcheck.IndexHybrid {
		return nil
	}

	indexParams := funcutil.KeyValuePair2Map(idx.IndexParams)
	if _, hasPath := indexParams[common.JSONPathKey]; !hasPath {
		return nil
	}

	if err := index.CheckJSONArrayIndexEnabled(indexType, indexParams[common.JSONCastTypeKey]); err != nil {
		return err
	}
	if sm.IndexEngineVersionManager != nil {
		resolved := sm.IndexEngineVersionManager.ResolveScalarIndexVersion()
		required := index.RequiredJSONPathIndexVersion(indexType, indexParams[common.JSONCastTypeKey])
		if resolved < required {
			return merr.WrapErrParameterInvalidMsg(
				"JSON path index with %s requires scalar index engine version >= %d, "+
					"current resolved version: %d; please complete the rolling upgrade first",
				indexType, required, resolved)
		}
	}
	return nil
}
