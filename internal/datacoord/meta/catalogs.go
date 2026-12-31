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

package meta

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
)

// PartitionStatsPublication guards cache updates that accompany group publication.
type PartitionStatsPublication interface {
	Lock()
	Unlock()
	ApplySavedPartitionStatsLocked(*datapb.PartitionStatsInfo, int64)
}

// SegmentIndexCatalog is what the manifest commit path and the segment
// readiness predicate need from the index meta. indexMeta implements it.
type SegmentIndexCatalog interface {
	// SetCollectionSchemaGetter binds the local schema cache before recovery.
	SetCollectionSchemaGetter(func(UniqueID) *schemapb.CollectionSchema)

	UsesSegmentSummaries() bool
	IsIndexExist(collID, indexID UniqueID) bool
	FinishTask(result *workerpb.IndexTaskInfo) error
	GetSegmentIndexState(collID, segmentID, indexID int64) *indexpb.SegmentIndexState
	// GetIndexParams returns the index params of the index.
	GetIndexParams(collID, indexID UniqueID) []*commonpb.KeyValuePair
	// GetTypeParams returns the type params of the index.
	GetTypeParams(collID, indexID UniqueID) []*commonpb.KeyValuePair
	// GetFieldIDByIndexID returns the ID of the field the index is built on.
	GetFieldIDByIndexID(collID, indexID UniqueID) UniqueID
	// GetIndexNameByID returns the name of the index.
	GetIndexNameByID(collID, indexID UniqueID) string

	// HasBuildInfo reports whether a SegmentIndex record for the build ID is in memory.
	HasBuildInfo(buildID int64) bool
	GetIndexJob(buildID UniqueID) (*model.SegmentIndex, bool)
	NotifyManifestIndexMigration(record *model.SegmentIndex)
	WakeManifestIndexBackfill()
	// LockBuildIDs takes the write lock of each build ID, in ascending order
	// after removing duplicates, so overlapping callers cannot deadlock.
	// Callers must not hold a segment writer lock. Lock order: segment manifest
	// lock, then build-ID locks, then segment writer locks.
	LockBuildIDs(buildIDs []int64)
	// UnlockBuildIDs releases the locks taken by LockBuildIDs. buildIDs must
	// not contain duplicates.
	UnlockBuildIDs(buildIDs []int64)
	// PublishStoredIndexSizes writes the stored index size of every collection
	// whose size changed to the gauge. A write can wait for a Prometheus scrape,
	// so callers must not hold a segment writer lock or fieldIndexLock.
	PublishStoredIndexSizes()
	// StageSegmentIndexMutation projects mut against the SegmentIndex record
	// for mut.BuildID, and returns the catalog action to compose into the
	// caller's transaction. The caller must hold LockBuildIDs for mut.BuildID
	// from this call until the metric closure has run. The returned install
	// updates memory only and takes no fieldIndexLock, so the caller runs it
	// after the catalog write succeeds, under the segment writer lock.
	// install returns an observability closure that can wait for a Prometheus
	// scrape; the caller runs it after releasing the writer lock and before
	// releasing the build-ID lock.
	StageSegmentIndexMutation(mut SegmentIndexMutation) (*StagedSegmentIndexMutation, error)

	// RLockFieldIndexes takes the read side of fieldIndexLock, whose write side
	// index DDL holds. Callers must not hold a segment writer lock.
	RLockFieldIndexes()
	// RUnlockFieldIndexes releases the read side taken by RLockFieldIndexes.
	RUnlockFieldIndexes()
	// GetLiveIndexFieldIDLocked requires RLockFieldIndexes.
	GetLiveIndexFieldIDLocked(collectionID, indexID int64) (int64, bool)
	// LiveIndexIDsOnColumnsLocked returns the IDs of the live indexes of the
	// collection whose field ID, formatted as a manifest column name, is in
	// columns. The caller must hold RLockFieldIndexes.
	LiveIndexIDsOnColumnsLocked(collectionID int64, columns map[string]struct{}) map[int64]struct{}
	// GetAllSegmentIndexSummaries returns inventory and task state without file metadata.
	GetAllSegmentIndexSummaries(segID UniqueID) []*model.SegmentIndexSummary

	// HasIndex reports whether the collection has an index.
	HasIndex(collectionID int64) bool
	// GetIndexesForCollection includes all live definitions, even when the
	// field schema is unavailable and physical classification must wait.
	GetIndexesForCollection(collID UniqueID, indexName string) []*model.Index
	// GetPhysicalIndexesForCollection excludes logical-only index definitions.
	GetPhysicalIndexesForCollection(collID UniqueID) []*model.Index
	// GetSegmentsWithReadyIndexes waits only for live indexes on the selected fields.
	GetSegmentsWithReadyIndexes(collectionID int64, segmentIDs, fieldIDs []UniqueID) []int64
	// GetPKLookupIndexReady checks the newest system task or published
	// summary for a finished STL_SORT artifact on the primary field.
	GetPKLookupIndexReady(collectionID, segmentID, pkFieldID UniqueID) bool
	// GetPKLookupIndexFailure only reports the newest live system build.
	GetPKLookupIndexFailure(collectionID, segmentID, pkFieldID UniqueID) (string, bool)
}

// CompactionProtection answers whether a snapshot pins a segment or a
// collection against compaction. snapshotMeta implements it.
type CompactionProtection interface {
	// IsSegmentCompactionProtected reports whether an active snapshot protects the segment from compaction.
	IsSegmentCompactionProtected(segmentID int64) bool
	// IsCollectionCompactionBlocked reports whether compaction of the collection is blocked:
	// a snapshot's RefIndex is not loaded yet, or a snapshot of the collection is being created.
	IsCollectionCompactionBlocked(collectionID int64) bool
}

// PKUniqueJobFence gates compaction and physical TTL expiry while a
// collection has an active PKUniqueJob (Backfill or DeduplicateCollection).
type PKUniqueJobFence interface {
	// IsCollectionCompactionBlocked reports whether automatic/manual
	// compaction (including L0 compaction) must be blocked for collectionID.
	IsCollectionCompactionBlocked(collectionID int64) bool
	// IsCollectionTTLCompactionPaused reports whether TTL expiry triggers
	// and DataNode TTL row filtering must be paused for collectionID.
	IsCollectionTTLCompactionPaused(collectionID int64) bool
}

// DomainMetaLoader builds the per-domain metas. newMeta runs it in parallel
// with segment loading and binds index summary reads to the loaded segment metadata.
type DomainMetaLoader func(ctx context.Context, collectionIDs []int64) (SegmentIndexCatalog, CompactionProtection, error)
