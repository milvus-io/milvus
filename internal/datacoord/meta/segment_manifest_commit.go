// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package meta

import (
	"context"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/pingcap/failpoint"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// ManifestMutationType is deliberately a closed set.  Callers supply data;
// they do not supply a callback which could do additional I/O or re-enter
// meta while the segment commit lock is held.
type ManifestMutationType int

// errSegmentManifestStale is an in-process control-flow marker for an exact
// ExpectedManifest conflict. The returned error remains a typed, retriable
// service-unavailable error for callers that do not consume this marker.
var ErrSegmentManifestStale = errors.New("stale segment manifest")

const (
	// ManifestMutationCommitUpdates creates a new revision from structured
	// packed updates.  It is the normal StorageV3 publication path.
	ManifestMutationCommitUpdates ManifestMutationType = iota + 1
	// ManifestMutationNoop publishes a manifest path that was prepared by an
	// existing producer.  It intentionally performs no object-storage I/O;
	// migration patches use it to move pointer publication into this framework
	// before the producer learns to return a structured delta.
	ManifestMutationNoop
)

// ManifestMutation is the object-storage part of a segment manifest commit.
// NewFiles, when present in Updates, remains owned by the caller and must be
// destroyed after CommitSegmentManifest returns.
type ManifestMutation struct {
	Type    ManifestMutationType
	Updates *packed.ManifestUpdates
	// ManifestPath is the published result of a Noop mutation.
	ManifestPath string
}

// SegmentCatalogMutation contains the segment fields that become visible with
// the manifest pointer. Each addition here is a reviewable catalog contract.
type SegmentCatalogMutation struct {
	// TextStats / JSONKeyStats install the supplied per-field stats (keyed by
	// field ID) atomically with the manifest pointer. A nil entry value retires
	// that field's stats instead, so a commit dropping a column can invalidate
	// text-index / json-key stats built from the dropped data.
	TextStats    map[int64]*datapb.TextIndexStats
	JSONKeyStats map[int64]*datapb.JsonKeyStats
	State        *commonpb.SegmentState
	IsImporting  *bool
	// NewSegment supplies the complete initial catalog record when this commit
	// creates a segment. Its ManifestPath must be empty: the ManifestMutation
	// below is the sole publisher of the first manifest pointer.
	NewSegment *datapb.SegmentInfo
	// Operators are existing DataCoord segment mutations applied to a clone
	// under the segment's writer lock.  They are a migration adapter: callers retain their current
	// metadata contract while the manifest mutation is Noop.  They must not
	// perform manifest I/O or include UpdateManifest.
	Operators []UpdateOperator
	// SegmentIndexes, when non-empty, changes SegmentIndex records in the same
	// catalog transaction that publishes the manifest revision the change
	// refers to, so an index can never be visible in one store while absent
	// from the other. It carries the caller's intent, not a prepared record:
	// each record is re-read and projected under indexMeta's per-buildID lock,
	// so the persisted value cannot be built from a stale read.
	//
	// Foreground completion supplies one publication. Historical backfill may
	// publish several indexes together; removals may also batch.
	SegmentIndexes []SegmentIndexMutation

	// Deltalogs are applied via applyL0Deltalogs after filtering out paths
	// already present in the opened StorageV3 manifest revision
	// (ManifestUpdateResult.ExistingDeltaPaths), preventing post-restart
	// double-counting of Stats.DeleteNumRows and Stats.DeltaBinlogCount.
	Deltalogs []*datapb.FieldBinlog

	// existingDeltaPaths is framework-owned, populated from ManifestUpdateResult.
	existingDeltaPaths map[string]struct{}
	// manifestHasIndex is framework-owned. A verified presence/emptiness result
	// is installed atomically with the new pointer; nil preserves the marker.
	manifestHasIndex *bool
}

// SegmentIndexMutationType selects which change a SegmentIndexMutation makes
// to the targeted record.
type SegmentIndexMutationType int

const (
	// SegmentIndexUpsert projects a worker result into memory and retires the
	// etcd task row while the manifest revision publishes its artifact.
	SegmentIndexUpsert SegmentIndexMutationType = iota + 1
	// SegmentIndexRemove retires an artifact. A retraction can leave a
	// deleted record until the last reader of the old revision releases it.
	SegmentIndexRemove
	// SegmentIndexBackfill copies an existing finished artifact into _index,
	// publishes its destination layout and retires its historical catalog row.
	SegmentIndexBackfill
)

// SegmentIndexMutation is one SegmentIndex half of a manifest commit: a record
// identified by BuildID, changed atomically with the
// manifest pointer. It is deliberately generic - the framework only stages the
// resulting catalog action and runs the resulting in-memory install; all
// SegmentIndex semantics live in indexMeta.stageSegmentIndexMutation.
type SegmentIndexMutation struct {
	Type    SegmentIndexMutationType
	BuildID int64
	// SegmentID is populated by the commit framework before staging.
	SegmentID int64
	// FinishedTask is the raw worker result an upsert projects the persisted
	// record from. Required for SegmentIndexUpsert, rejected for
	// SegmentIndexRemove and SegmentIndexBackfill.
	FinishedTask *workerpb.IndexTaskInfo
	// Tombstone preserves the physical file inventory across restart. Only
	// SegmentIndexRemove may stage it with the new manifest pointer.
	Tombstone *model.SegmentIndex
}

// stagedSegmentIndexMutation carries a SegmentIndex change from its projection
// under keyLock to the in-memory install that follows a successful catalog
// write. action is nil when the mutation resolves to no catalog write at all;
// record is the locked task projection used to validate manifest contents.
//
// install performs in-memory changes only — it updates indexMeta's task counters
// and never acquires fieldIndexLock, so the manifest commit may run it under the
// segment writer lock. It returns the observability update it deferred (never
// nil): recording the finished task and publishing the stored-index-size gauge,
// whose writes can wait for a Prometheus scrape. The caller MUST run the returned
// closure only after releasing the writer lock — a scrape must not stall the
// segment's writers — and before releasing keyLock(BuildID), so the
// install-then-metric sequence stays ordered against the next writer of the same
// build.
type StagedSegmentIndexMutation struct {
	Source *model.SegmentIndex
	Action *metastore.UpdateAction
	// Record is a real task projection; summary-only removals leave it nil.
	Record *model.SegmentIndex
	// Summary is the file-free inventory used for validation and publication.
	Summary *model.SegmentIndexSummary
	// PublishSummary requires an inventory update before Install retires the task.
	PublishSummary bool
	// Obsolete upserts retire only their task row and leave the segment intact.
	Obsolete bool
	Install  func() (deferredMetric func())
}

// errSegmentIndexRecordGone reports that the SegmentIndex record a staged
// upsert must be projected from no longer exists. The commit that staged the
// mutation is abandoned before creating a manifest revision; publishing would
// strand an index entry that no SegmentIndex record can ever drive GC for.
var (
	ErrSegmentIndexRecordGone      = errors.New("segment index record no longer exists")
	ErrSegmentIndexBackfillSkipped = errors.New("segment index no longer needs manifest backfill")
)

// SegmentManifestCommit describes one segment-scoped StorageV3 commit.
// ExpectedManifest is an optional optimistic CAS condition for Noop mutations,
// whose revision was prepared outside this framework against a base the caller
// knows: when non-empty, publication proceeds only if the current pointer still
// matches it. A structured (CommitUpdates) mutation must leave it empty — its
// revision is generated from the in-lock pointer, so publication is guarded by
// base stability rather than a caller-pinned pointer.
type SegmentManifestCommit struct {
	SegmentID        int64
	ExpectedManifest string
	StorageConfig    *indexpb.StorageConfig
	Mutation         ManifestMutation
	CatalogMutation  SegmentCatalogMutation

	// InspectedManifest is the manifest pointer a caller's pre-check (e.g. the
	// backfill already-applied classification) read OUTSIDE the manifest lock.
	// If non-empty, the commit re-validates under the segment manifest lock that
	// the in-lock pointer still equals it; a mismatch means the pre-check's
	// content assumptions are stale (manifests are immutable per version, so an
	// equal pointer implies identical column groups) and the caller must
	// re-classify rather than publish a revision built from a decision that no
	// longer holds. Only a structured (CommitUpdates) mutation may set it: Noop
	// mutations pin their base with ExpectedManifest instead.
	InspectedManifest string
}

// CommitSegmentManifest is the only DataCoord primitive that both creates a
// StorageV3 manifest revision and advances SegmentInfo.manifest_path. Lock
// order is segmentManifestLocks[segmentID] -> the SegmentIndexCatalog build-ID lock ->
// the index meta's fieldIndexLock (read) -> segment writer lock: a backfill
// replace holds the fieldIndexLock read side from its index-removal
// re-resolution through the publication section, so the retraction check and
// the pointer advance are atomic with index creation. No caller may enter this
// protocol while holding a segment writer lock, and code holding a segment
// writer lock must NEVER take fieldIndexLock: a commit that already holds its
// read side while waiting for the writer lock would deadlock against the lock
// holder (and RWMutex writer-preference can pin that read behind a pending
// CreateIndex/DropIndex). Manifest I/O runs outside the writer lock; the final
// catalog mutation is rebased onto the latest SegmentInfo and catalog + memory
// publication stays under it. Only short, memory-only locks are taken inside
// that section: a staged SegmentIndex install updates indexMeta's task counters,
// never fieldIndexLock. Its observability, including the stored-index-size gauge
// whose writes can wait for a Prometheus scrape, runs after the writer lock and
// the fieldIndexLock read side are released (still under keyLock).
func (m *Meta) CommitSegmentManifest(ctx context.Context, commit SegmentManifestCommit) error {
	var manifestUpdates []*SegmentInfo
	defer func() {
		// The manifest and build locks have already been released here.
		failpoint.Inject("beforePKLookupNotify", func(value failpoint.Value) {
			for _, segment := range manifestUpdates {
				for _, idx := range segment.GetIndexSummaries() {
					if idx.GetIndexId() < 0 && idx.GetHasArtifact() {
						if err := pklookupfixture.BeforeNotify(ctx, value, segment.GetID(), idx.GetIndexId(), idx.GetBuildId(), idx.GetIndexVersion(), segment.GetManifestPath()); err != nil {
							mlog.Warn(ctx, "failed to record PK lookup notification gate", mlog.Int64("segmentID", segment.GetID()), mlog.Err(err))
						}
					}
				}
			}
		})
		m.NotifyQueryViewSegmentUpdates(ctx, manifestUpdates)
	}()
	if commit.SegmentID == 0 {
		return merr.WrapErrServiceInternalMsg("segment manifest commit requires a segment ID")
	}
	if err := validateExpectedManifestUsage(commit); err != nil {
		return err
	}

	// KeyLock.Lock is synchronous: a caller blocks here only when another
	// transaction for this segment is in flight. There is no asynchronous
	// queue or goroutine. Different segment IDs can perform manifest I/O
	// concurrently; their final full-record publication takes the writer lock.
	locks := m.GetSegmentManifestLocks()
	lockStart := time.Now()
	locks.Lock(commit.SegmentID)
	defer locks.Unlock(commit.SegmentID)
	lockWait := time.Since(lockStart)
	var err error
	manifestUpdates, err = m.commitSegmentManifestLocked(ctx, commit, lockWait)
	return err
}

func (m *Meta) commitSegmentManifestLocked(ctx context.Context, commit SegmentManifestCommit, lockWait time.Duration) ([]*SegmentInfo, error) {
	var manifestUpdates []*SegmentInfo
	holdStart := time.Now()
	// Snapshot the manifest input before object-storage I/O.
	segment := m.Segments.GetSegment(commit.SegmentID)
	if segment != nil {
		segment = segment.Clone()
	}

	// Backfill replace: resolve the index IDs whose field the commit drops from
	// the CURRENT index definitions under the manifest lock, then expand them
	// into explicit SegmentIndexRemove mutations for every live record on those
	// indexes. CreateIndex does not participate in the manifest lock and does
	// not bump the schema version, so an index created during the commit window
	// is enumerated here rather than missed by a classify-time snapshot; a
	// record that appears mid-commit is caught by verifyNoUnexpectedIndexRecords
	// at publication. The staging below then takes each build's keyLock, which
	// blocks a concurrent FinishTask from resurrecting the record.
	var removalIndexIDs []int64
	if segment != nil {
		removalIndexIDs = m.resolveDroppedColumnIndexIDs(segment.GetCollectionID(), commit)
		// A drop also leaves the segment's text/json-key stats entries pointing
		// at the removed column's data: retract them atomically with the pointer
		// so the next stats pass rebuilds from the replacement values.
		commit.CatalogMutation.TextStats, commit.CatalogMutation.JSONKeyStats = clearedStatsForDroppedColumns(segment, commit, commit.CatalogMutation.TextStats, commit.CatalogMutation.JSONKeyStats)
	}
	commit.CatalogMutation.SegmentIndexes = m.retractReplacedColumnIndexRecords(commit, removalIndexIDs)

	indexBuildIDs, err := validateSegmentIndexMutations(commit)
	if err != nil {
		return nil, err
	}
	defer func() {
		mlog.Debug(ctx, "segment manifest commit completed",
			mlog.Int64("segmentID", commit.SegmentID),
			mlog.Duration("lockWait", lockWait),
			mlog.Duration("lockHold", time.Since(holdStart)))
	}()

	// A SegmentIndex mutation contributes data to the manifest itself. Hold its
	// build lock from the authoritative task projection through object-storage
	// publication and the catalog transaction, so a concurrent reset or version
	// update cannot make the manifest entry disagree with the in-memory record.
	var stagedIndexes []*StagedSegmentIndexMutation
	if len(indexBuildIDs) > 0 {
		m.IndexCatalog.LockBuildIDs(indexBuildIDs)
		defer m.IndexCatalog.UnlockBuildIDs(indexBuildIDs)
	}

	isNewSegment := segment == nil
	if isNewSegment {
		if commit.CatalogMutation.NewSegment == nil {
			return nil, merr.WrapErrSegmentNotFound(commit.SegmentID)
		}
		if commit.ExpectedManifest != "" {
			return nil, merr.WrapErrServiceInternalMsg("new segment manifest commit cannot set expected manifest, segmentID=%d", commit.SegmentID)
		}
		if commit.CatalogMutation.NewSegment.GetID() != commit.SegmentID {
			return nil, merr.WrapErrServiceInternalMsg("new segment ID %d does not match manifest commit segmentID %d", commit.CatalogMutation.NewSegment.GetID(), commit.SegmentID)
		}
		if commit.CatalogMutation.NewSegment.GetManifestPath() != "" {
			return nil, merr.WrapErrServiceInternalMsg("new segment manifest path must be empty, segmentID=%d", commit.SegmentID)
		}
		segment = NewSegmentInfo(proto.Clone(commit.CatalogMutation.NewSegment).(*datapb.SegmentInfo))
	} else if commit.CatalogMutation.NewSegment != nil {
		return nil, merr.WrapErrServiceInternalMsg("existing segment manifest commit cannot include a new segment, segmentID=%d", commit.SegmentID)
	}
	if segment.GetStorageVersion() != storage.StorageV3 {
		return nil, merr.WrapErrServiceInternalMsg("segment manifest commit requires StorageV3, segmentID=%d", commit.SegmentID)
	}
	if !IsSegmentHealthy(segment) {
		// A segment retired (dropped) after the worker finished is gone for
		// publication purposes: the pointer must not advance and the caller must
		// not retry the obsolete result. Report not-found rather than an
		// unclassified internal error so callers that already treat a missing
		// segment as a benign, terminal outcome (stats SetJobInfo discards the
		// result and finishes the task) do not stall re-polling forever.
		return nil, merr.WrapErrSegmentNotFound(commit.SegmentID, "segment dropped or unhealthy during manifest commit")
	}
	if !matchesExpectedManifest(commit.ExpectedManifest, segment.GetManifestPath()) {
		return nil, StaleSegmentManifestError(commit.SegmentID, commit.ExpectedManifest, segment.GetManifestPath())
	}
	if commit.InspectedManifest != "" && commit.InspectedManifest != segment.GetManifestPath() {
		// A structured mutation whose caller pre-checked the manifest content
		// (e.g. the backfill already-applied classification) against a pointer
		// that has since moved: the pre-check decision is stale (manifests are
		// immutable per version, so an equal pointer would imply identical column
		// groups) and the caller must re-classify rather than publish a revision
		// built from a decision that no longer holds.
		return nil, StaleSegmentManifestError(commit.SegmentID, commit.InspectedManifest, segment.GetManifestPath())
	}

	var removedBuildIDs map[int64]struct{}
	for i := range commit.CatalogMutation.SegmentIndexes {
		indexMutation := &commit.CatalogMutation.SegmentIndexes[i]
		if indexMutation.Type == SegmentIndexBackfill && (segment.GetLevel() == datapb.SegmentLevel_L0 ||
			segment.GetIsImporting() || segment.GetState() == commonpb.SegmentState_Importing) {
			return nil, ErrSegmentIndexBackfillSkipped
		}
		if indexMutation.Type == SegmentIndexRemove {
			if removedBuildIDs == nil {
				removedBuildIDs = make(map[int64]struct{})
			}
			removedBuildIDs[indexMutation.BuildID] = struct{}{}
		}
		indexMutation.SegmentID = commit.SegmentID
		staged, err := m.IndexCatalog.StageSegmentIndexMutation(*indexMutation)
		if err != nil {
			if errors.Is(err, ErrSegmentIndexRecordGone) {
				// Only an upsert whose task row vanished mid-commit produces
				// this error (a removal of a gone record is a no-op staged, nil).
				// Publishing would strand a manifest index entry no record can
				// drive GC for, so discard the whole commit.
				mlog.Warn(ctx, "index task no longer exists, discarding manifest commit",
					mlog.Int64("buildID", indexMutation.BuildID),
					mlog.Int64("segmentID", commit.SegmentID))
				return nil, nil
			}
			return nil, err
		}
		if staged.Summary != nil && staged.Summary.SegmentID != commit.SegmentID {
			return nil, merr.WrapErrServiceInternalMsg(
				"segment index mutation buildID=%d belongs to segment %d, not manifest segment %d",
				indexMutation.BuildID, staged.Summary.SegmentID, commit.SegmentID)
		}
		if staged.Obsolete {
			return nil, m.retireObsoleteIndexTask(ctx, staged)
		}
		if indexMutation.Type == SegmentIndexBackfill && staged.Record != nil &&
			(staged.Record.CollectionID != segment.GetCollectionID() ||
				staged.Record.PartitionID != segment.GetPartitionID()) {
			return nil, merr.WrapErrServiceInternalMsg(
				"segment index mutation for build %d targets collection/partition/segment %d/%d/%d, not committing segment %d/%d/%d",
				indexMutation.BuildID,
				staged.Record.CollectionID, staged.Record.PartitionID, staged.Record.SegmentID,
				segment.GetCollectionID(), segment.GetPartitionID(), commit.SegmentID)
		}
		if indexMutation.Type == SegmentIndexRemove && staged.Summary != nil &&
			!commitRetractsIndexIdentity(commit, staged.Summary.IndexID, indexMutation.BuildID) &&
			!commitDropsColumnOfIndex(m, staged.Summary, commit) {
			return nil, merr.WrapErrServiceInternalMsg(
				"segment index removal does not match the manifest retraction, segmentID=%d indexID=%d buildID=%d",
				commit.SegmentID, staged.Summary.IndexID, indexMutation.BuildID)
		}
		stagedIndexes = append(stagedIndexes, staged)
		if indexMutation.Type == SegmentIndexUpsert || indexMutation.Type == SegmentIndexBackfill {
			for _, manifestIndex := range commit.Mutation.Updates.Indexes {
				if manifestIndex.BuildID != indexMutation.BuildID {
					continue
				}
				if err := ValidateManifestIndexPublishable(commit.SegmentID, manifestIndex); err != nil {
					return nil, err
				}
				if err := validateManifestIndexTaskProjection(m, segment, manifestIndex, staged.Record); err != nil {
					return nil, err
				}
				break
			}
		}
	}

	// Locks retain the source artifacts until every accepted copy completes.
	// A failed copy cannot publish a manifest pointer or retire its catalog row.
	if err := m.copyMigratedIndexFiles(ctx, segment, stagedIndexes); err != nil {
		return nil, err
	}

	io, releaseIO, err := m.ManifestCommitExecutor.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer releaseIO()
	result, err := m.commitManifestMutation(ctx, io, segment.GetManifestPath(), commit)
	if err != nil {
		return nil, err
	}

	manifestPath := result.ManifestPath
	if result.HasIndexes != nil {
		commit.CatalogMutation.manifestHasIndex = result.HasIndexes
	}
	commit.CatalogMutation.existingDeltaPaths = result.ExistingDeltaPaths

	// Release the executor before publication, which may enter other meta paths.
	releaseIO()

	// Re-resolve the backfill index-removal set from the CURRENT index
	// definitions AFTER manifest I/O but BEFORE taking the writer lock: an index
	// created during the commit window (including while the manifest transaction
	// was in flight) is enumerated here. The result feeds
	// verifyNoUnexpectedIndexRecords under the writer lock.
	//
	// fieldIndexLock's read side is held from this re-resolution THROUGH the
	// publication section, so the final check and the pointer advance are atomic
	// with index creation: a CreateIndex for a dropped column either completed
	// before this re-resolution (its index ID lands in verifyIndexIDs and its
	// records are caught by verifyNoUnexpectedIndexRecords) or is blocked until
	// after the replace publishes (its build then reads the new manifest, so no
	// index built from the pre-replace column values can be accepted). Index DDL
	// takes the write side and sync.RWMutex is writer-preferring, so the read
	// side is acquired HERE — before the writer lock — and released as soon as
	// the publication section returns; it is never acquired under the writer
	// lock.
	var (
		verifyIndexIDs   map[int64]struct{}
		releaseIndexLock func()
	)
	if segment != nil && commitDropsColumns(commit) {
		m.IndexCatalog.RLockFieldIndexes()
		releaseIndexLock = m.IndexCatalog.RUnlockFieldIndexes
		verifyIndexIDs = m.indexIDsByDroppedColumnsLocked(segment.GetCollectionID(), commit)
	}

	// Take the segment's writer lock only for the final full-record
	// publication. Ordinary segment writers may have changed unrelated fields
	// during manifest I/O, so apply the catalog mutation to the latest clone
	// rather than the I/O input.
	//
	// The section is an inner function so the writer lock is released before
	// deferredIndexMetric runs. That closure publishes the stored-index-size
	// gauge, whose writes can wait for a Prometheus scrape; under the writer lock
	// that would stall every writer of the segment.
	var deferredIndexMetrics []func()
	if err := func() error {
		defer m.LockSegments(commit.SegmentID)()
		latest := m.Segments.GetSegment(commit.SegmentID)
		if isNewSegment {
			if latest != nil {
				return StaleSegmentManifestError(commit.SegmentID, "", latest.GetManifestPath())
			}
		} else {
			if latest == nil {
				return merr.WrapErrSegmentNotFound(commit.SegmentID)
			}
			latest = latest.Clone()
			if latest.GetStorageVersion() != storage.StorageV3 {
				return merr.WrapErrServiceInternalMsg("segment manifest commit requires StorageV3, segmentID=%d", commit.SegmentID)
			}
			if !IsSegmentHealthy(latest) {
				// Same as the pre-I/O check above: a segment dropped during manifest
				// I/O is treated as not-found so callers discard rather than retry.
				return merr.WrapErrSegmentNotFound(commit.SegmentID, "segment dropped or unhealthy during manifest commit")
			}
			if commit.Mutation.Type == ManifestMutationNoop {
				// A Noop mutation publishes a revision prepared outside this framework;
				// it was not generated from the in-lock base, so publication is guarded
				// by the caller's optional CAS plus the monotonic check below rather
				// than base stability.
				if !matchesExpectedManifest(commit.ExpectedManifest, latest.GetManifestPath()) {
					return StaleSegmentManifestError(commit.SegmentID, commit.ExpectedManifest, latest.GetManifestPath())
				}
			} else if !packed.SameManifestPath(latest.GetManifestPath(), segment.GetManifestPath()) {
				// A structured mutation was generated from the in-lock snapshot. The
				// manifest lock serializes every framework writer, so a pointer that
				// moved between that snapshot and this publication section can only
				// come from an out-of-lock writer (the DDL/backfill ack path adopting
				// an externally minted version). The loon OVERWRITE transaction built
				// the prepared revision from the snapshot base alone — it does not
				// merge the concurrent revision's contents — so publishing here would
				// silently drop that revision. Fail as stale so the caller discards or
				// re-drives against the fresh base.
				return StaleSegmentManifestError(commit.SegmentID, segment.GetManifestPath(), latest.GetManifestPath())
			}
			if err := validatePreparedManifest(latest.GetManifestPath(), manifestPath); err != nil {
				return merr.Wrap(err, "validate manifest before publication")
			}
			segment = latest
		}

		updated, err := m.applySegmentCatalogMutationWithContext(ctx, segment, commit.CatalogMutation)
		if err != nil {
			// Preserve UpdateSegmentsInfo's contract for stale SaveBinlogPaths
			// requests: the prepared immutable revision remains unpublished and
			// the caller need not retry an operation that is no longer applicable.
			if errors.Is(err, errIgnoredSegmentMetaOperation) {
				mlog.Info(ctx, "segment manifest commit ignored stale segment meta operation", mlog.Err(err))
				return nil
			}
			return err
		}
		moveFieldLogicalSizes(updated.SegmentInfo, manifestPath)
		for _, staged := range stagedIndexes {
			if !staged.PublishSummary || staged.Summary == nil {
				continue
			}
			ApplyIndexSummary(updated.SegmentInfo, staged.Summary,
				manifestSummaryFieldID(commit, staged.Summary.BuildID),
				slices.ContainsFunc(commit.CatalogMutation.SegmentIndexes, func(mut SegmentIndexMutation) bool {
					return mut.BuildID == staged.Summary.BuildID && (mut.Type == SegmentIndexUpsert || mut.Type == SegmentIndexBackfill)
				}))
		}
		var actions []metastore.UpdateAction
		if isNewSegment {
			actions = metastore.AddSegment(updated.SegmentInfo)
		} else {
			var err error
			if actions, err = metastore.AlterSegmentActions(ctx, m.Catalog, []*datapb.SegmentInfo{updated.SegmentInfo}); err != nil {
				return err
			}
		}

		// The index record and the manifest pointer whose revision publishes or
		// retracts its artifact are staged into one catalog transaction, so an
		// index can never be visible against a revision that does not carry it,
		// nor claimed by a record after the revision dropped it.
		for _, stagedIndex := range stagedIndexes {
			if stagedIndex.Action != nil {
				actions = append(actions, *stagedIndex.Action)
			}
		}

		// Backfill replace completeness: AddSegmentIndex does not participate in
		// the manifest lock, so a build can be created while this commit holds
		// the lock but after the removal set was enumerated above. Such a record
		// would survive publication with an index built from the pre-replace
		// column data. Re-check under the writer lock (still holding the
		// manifest lock) that no live record on a replaced index escaped the
		// staged removals, and abort as stale so the caller retries and
		// re-enumerates it.
		if err := m.verifyNoUnexpectedIndexRecords(verifyIndexIDs, commit, removedBuildIDs); err != nil {
			return err
		}

		failpoint.Inject("rejectPKLookupCommit", func(value failpoint.Value) {
			for _, staged := range stagedIndexes {
				if staged.PublishSummary && staged.Summary != nil && pklookupfixture.RejectPublication(value, commit.SegmentID, staged.Summary.BuildID, staged.Summary.IndexVersion) {
					// The rewritten return exits the writer-lock func() error.
					// Its caller releases the index lock and returns nil, err.
					failpoint.Return(merr.WrapErrServiceInternalMsg("injected PK lookup catalog commit failure"))
				}
			}
		})
		if err := m.Catalog.UpdateAtomic(ctx, actions...); err != nil {
			return merr.Wrap(err, "publish segment manifest")
		}
		// Memory is installed only after the catalog write has succeeded while the
		// same writer lock still excludes competing full-record writers.
		if segment.GetManifestPath() != updated.GetManifestPath() {
			manifestUpdates = append(manifestUpdates, updated)
		}
		m.Segments.SetSegment(commit.SegmentID, updated)
		for _, stagedIndex := range stagedIndexes {
			deferredIndexMetrics = append(deferredIndexMetrics, stagedIndex.Install())
		}
		return nil
	}(); err != nil {
		if releaseIndexLock != nil {
			releaseIndexLock()
		}
		return nil, err
	}
	// The writer lock is released. The fieldIndexLock read side held since the
	// verify-set re-resolution is released before the deferred closures; the
	// segment manifest lock and keyLock(buildID) are still held, so they stay
	// ordered before the next writer of the same build.
	if releaseIndexLock != nil {
		releaseIndexLock()
	}
	for _, deferredIndexMetric := range deferredIndexMetrics {
		deferredIndexMetric()
	}
	return manifestUpdates, nil
}

func validateSegmentIndexMutations(commit SegmentManifestCommit) ([]int64, error) {
	mutations := commit.CatalogMutation.SegmentIndexes
	buildIDs := make([]int64, 0, len(mutations))
	seen := make(map[int64]struct{}, len(mutations))
	publications := 0
	backfills := 0
	for _, mutation := range mutations {
		if mutation.BuildID == 0 {
			return nil, merr.WrapErrServiceInternalMsg("segment index mutation requires a build ID")
		}
		if _, ok := seen[mutation.BuildID]; ok {
			return nil, merr.WrapErrServiceInternalMsg(
				"duplicate segment index mutation buildID=%d, segmentID=%d", mutation.BuildID, commit.SegmentID)
		}
		seen[mutation.BuildID] = struct{}{}
		buildIDs = append(buildIDs, mutation.BuildID)
		switch mutation.Type {
		case SegmentIndexUpsert, SegmentIndexBackfill:
			publications++
			if mutation.Type == SegmentIndexBackfill {
				backfills++
			}
			if !commitPublishesIndexEntry(commit, mutation.BuildID) {
				return nil, merr.WrapErrServiceInternalMsg(
					"segment index publication requires a matching manifest entry, segmentID=%d buildID=%d",
					commit.SegmentID, mutation.BuildID)
			}
		case SegmentIndexRemove:
			if !commitRetractsIndexEntry(commit, mutation.BuildID) {
				return nil, merr.WrapErrServiceInternalMsg(
					"segment index removal requires a matching manifest retraction, segmentID=%d buildID=%d",
					commit.SegmentID, mutation.BuildID)
			}
		}
	}
	if publications > 0 && len(mutations) != 1 && backfills != len(mutations) {
		return nil, merr.WrapErrServiceInternalMsg(
			"segment manifest commit cannot combine an index publication with other index mutations, segmentID=%d",
			commit.SegmentID)
	}
	if backfills > 1 {
		entries := commit.Mutation.Updates.Indexes
		if len(entries) != backfills || len(commit.Mutation.Updates.DropIndexes) != 0 {
			return nil, merr.WrapErrServiceInternalMsg("backfill batch requires exactly one manifest entry per mutation and no retractions")
		}
		indexIDs := make(map[int64]struct{}, len(entries))
		for _, entry := range entries {
			if _, exists := indexIDs[entry.IndexID]; exists {
				return nil, merr.WrapErrServiceInternalMsg("backfill batch repeats indexID=%d", entry.IndexID)
			}
			indexIDs[entry.IndexID] = struct{}{}
		}
	}
	sort.Slice(buildIDs, func(i, j int) bool { return buildIDs[i] < buildIDs[j] })
	return buildIDs, nil
}

func commitPublishesIndexEntry(commit SegmentManifestCommit, buildID int64) bool {
	if commit.Mutation.Type != ManifestMutationCommitUpdates || commit.Mutation.Updates == nil {
		return false
	}
	for _, index := range commit.Mutation.Updates.Indexes {
		if index.BuildID == buildID {
			return true
		}
	}
	return false
}

func commitRetractsIndexEntry(commit SegmentManifestCommit, buildID int64) bool {
	if commit.Mutation.Type != ManifestMutationCommitUpdates || commit.Mutation.Updates == nil {
		return false
	}
	for _, drop := range commit.Mutation.Updates.DropIndexes {
		if drop.ExpectedBuildID == buildID {
			return true
		}
	}
	// DropColumns retracts every index attached to the dropped column inside
	// milvus-storage; the per-record match is verified precisely in
	// CommitSegmentManifest via commitDropsColumnOfIndex.
	return commitDropsColumns(commit)
}

// commitDropsColumnOfIndex reports whether the commit's DropColumns retracts
// the index a SegmentIndex record describes: the record's index maps to a
// field (via indexMeta), and a dropped column named by that field ID makes
// milvus-storage auto-drop the index's manifest entry. This is the manifest
// half of the backfill-replace index retraction; the record half is the paired
// SegmentIndexRemove.
func commitDropsColumnOfIndex(m *Meta, record *model.SegmentIndexSummary, commit SegmentManifestCommit) bool {
	if record == nil || !commitDropsColumns(commit) {
		return false
	}
	fid := m.IndexCatalog.GetFieldIDByIndexID(record.CollectionID, record.IndexID)
	if fid == 0 && m.MetaStore != nil {
		if segment, ok := m.MetaStore.GetSegment(commit.SegmentID); ok {
			for _, summary := range segment.GetIndexSummaries() {
				if summary.GetIndexId() == record.IndexID {
					fid = summary.GetFieldId()
					break
				}
			}
		}
	}
	return slices.Contains(commit.Mutation.Updates.DropColumns, strconv.FormatInt(fid, 10))
}

func commitRetractsIndexIdentity(commit SegmentManifestCommit, indexID, buildID int64) bool {
	if commit.Mutation.Updates == nil {
		return false
	}
	for _, drop := range commit.Mutation.Updates.DropIndexes {
		if drop.IndexID == indexID && drop.ExpectedBuildID == buildID {
			return true
		}
	}
	return false
}

// resolveDroppedColumnIndexIDs returns the index IDs whose field a backfill
// replace commit drops, resolved from the CURRENT index definitions. Called
// while the segment manifest lock is held: an index definition created during
// the commit window (CreateIndex does not bump the schema version and does not
// participate in the manifest lock) is enumerated here, so a build created
// against that definition is still routed to a SegmentIndexRemove. Records that
// appear mid-commit are caught by verifyNoUnexpectedIndexRecords at
// publication.
func (m *Meta) resolveDroppedColumnIndexIDs(collectionID int64, commit SegmentManifestCommit) []int64 {
	ids := m.indexIDsByDroppedColumns(collectionID, commit)
	out := make([]int64, 0, len(ids))
	for id := range ids {
		out = append(out, id)
	}
	return out
}

// droppedColumnFieldIDs parses a commit's DropColumns (field IDs expressed as
// strings) into int64 IDs. Non-decimal entries are skipped; they cannot name a
// live field, so no stats entry can exist under them.
func droppedColumnFieldIDs(columns []string) []int64 {
	out := make([]int64, 0, len(columns))
	for _, col := range columns {
		fid, err := strconv.ParseInt(col, 10, 64)
		if err != nil {
			continue
		}
		out = append(out, fid)
	}
	return out
}

// InvalidateReplacedFieldCounts removes counts from the old files when a
// backfill replaces columns without measurements. A missing null count lets
// the index worker check ordinary nullable vectors against the new files.
func InvalidateReplacedFieldCounts(segmentID int64, columns []string) UpdateOperator {
	ids := droppedColumnFieldIDs(columns)
	return func(pack *UpdateSegmentPack) bool {
		segment := pack.Get(segmentID)
		if segment == nil || segment.Stats == nil {
			return false
		}
		for _, id := range ids {
			delete(segment.Stats.NullCounts, id)
			delete(segment.Stats.ValidElementCounts, id)
		}
		return true
	}
}

// MarkFormatsUnknown marks segment's Statistics.Formats as incomplete by
// adding storage.FormatUnknown whenever Formats is non-empty, so a backfill
// without a full stats projection cannot leave a stale single-format summary
// that suppresses StorageFormatCompaction.
func MarkFormatsUnknown(segmentID int64) UpdateOperator {
	return func(pack *UpdateSegmentPack) bool {
		segment := pack.Get(segmentID)
		if segment == nil {
			return false
		}
		return markSegmentFormatsUnknown(segment)
	}
}

// MarkReplacedManifestFormatsUnknown marks segment's Statistics.Formats as
// incomplete when adopting a prebuilt manifest revision. Replaying the
// already-installed revision is a no-op.
func MarkReplacedManifestFormatsUnknown(segmentID int64, manifest string) UpdateOperator {
	return func(pack *UpdateSegmentPack) bool {
		segment := pack.Get(segmentID)
		if segment == nil || packed.SameManifestPath(segment.GetManifestPath(), manifest) {
			return false
		}
		return markSegmentFormatsUnknown(segment)
	}
}

func markSegmentFormatsUnknown(segment *SegmentInfo) bool {
	formats := segment.GetStats().GetFormats()
	if len(formats) == 0 || slices.Contains(formats, storage.FormatUnknown) {
		return false
	}
	segment.Stats.Formats = append(segment.Stats.Formats, storage.FormatUnknown)
	slices.Sort(segment.Stats.Formats)
	return true
}

// clearedStatsForDroppedColumns returns text-index and json-key stats removals
// (field ID -> nil, the SegmentCatalogMutation retire convention) for every
// column the commit drops that currently has a stats entry in the segment.
// milvus-storage's DropColumns leaves TextStatsLogs / JsonKeyStats untouched,
// so without this a replace on a VARCHAR field with full-text enabled (or a
// JSON field with key statistics) would keep serving text-match / JSON filters
// from the OLD column values: needDoTextIndex / needDoJSONKeyIndex only check
// entry existence and would never rebuild. Resolving here, under the manifest
// lock, retires the stale entries atomically with the new manifest pointer so
// the next stats pass rebuilds from the replaced data. Caller-supplied entries
// are preserved (the caller's explicit value wins over a removal).
func clearedStatsForDroppedColumns(segment *SegmentInfo, commit SegmentManifestCommit, textStats map[int64]*datapb.TextIndexStats, jsonKeyStats map[int64]*datapb.JsonKeyStats) (map[int64]*datapb.TextIndexStats, map[int64]*datapb.JsonKeyStats) {
	if !commitDropsColumns(commit) {
		return textStats, jsonKeyStats
	}
	dropped := droppedColumnFieldIDs(commit.Mutation.Updates.DropColumns)
	if len(dropped) == 0 {
		return textStats, jsonKeyStats
	}
	for _, fid := range dropped {
		if segment.GetTextStatsLogs()[fid] != nil {
			if textStats == nil {
				textStats = make(map[int64]*datapb.TextIndexStats)
			}
			if _, ok := textStats[fid]; !ok {
				textStats[fid] = nil
			}
		}
		if segment.GetJsonKeyStats()[fid] != nil {
			if jsonKeyStats == nil {
				jsonKeyStats = make(map[int64]*datapb.JsonKeyStats)
			}
			if _, ok := jsonKeyStats[fid]; !ok {
				jsonKeyStats[fid] = nil
			}
		}
	}
	return textStats, jsonKeyStats
}

func commitDropsColumns(commit SegmentManifestCommit) bool {
	return commit.Mutation.Type == ManifestMutationCommitUpdates &&
		commit.Mutation.Updates != nil && len(commit.Mutation.Updates.DropColumns) > 0
}

// indexIDsByDroppedColumns returns the set of index IDs whose field the commit
// changes, resolved from current definitions and retained summaries. It takes fieldIndexLock's
// read side for its own lookup; a caller that must hold that read side across a
// larger critical section (the commit's re-resolution before publication) uses
// indexIDsByDroppedColumnsLocked instead, which assumes it is already held.
// Called outside the segment writer lock. Returns nil when the commit drops no
// columns.
func (m *Meta) indexIDsByDroppedColumns(collectionID int64, commit SegmentManifestCommit) map[int64]struct{} {
	if !commitDropsColumns(commit) {
		return nil
	}
	m.IndexCatalog.RLockFieldIndexes()
	defer m.IndexCatalog.RUnlockFieldIndexes()
	return m.indexIDsByDroppedColumnsLocked(collectionID, commit)
}

// indexIDsByDroppedColumnsLocked is indexIDsByDroppedColumns without its own
// lock acquisition: the caller must already hold indexMeta.fieldIndexLock's
// read side. It lets the backfill replace commit hold that read side from the
// re-resolution through the publication section so the final check and the
// pointer advance are atomic with index creation, without re-entering the
// mutex (Go's RWMutex would block a reentrant read behind a pending writer).
// Returns nil when the commit drops no columns.
func (m *Meta) indexIDsByDroppedColumnsLocked(collectionID int64, commit SegmentManifestCommit) map[int64]struct{} {
	if !commitDropsColumns(commit) {
		return nil
	}
	dropped := make(map[string]struct{}, len(commit.Mutation.Updates.DropColumns))
	for _, column := range commit.Mutation.Updates.DropColumns {
		dropped[column] = struct{}{}
	}
	ids := m.IndexCatalog.LiveIndexIDsOnColumnsLocked(collectionID, dropped)
	if ids == nil {
		ids = make(map[int64]struct{})
	}
	if m.MetaStore != nil {
		if segment, ok := m.MetaStore.GetSegment(commit.SegmentID); ok {
			for _, summary := range segment.GetIndexSummaries() {
				if _, affected := dropped[strconv.FormatInt(summary.GetFieldId(), 10)]; affected {
					ids[summary.GetIndexId()] = struct{}{}
				}
			}
		}
	}
	return ids
}

// retractReplacedColumnIndexRecords expands the index IDs a backfill replace
// drops (resolved from DropColumns against the CURRENT index definitions by the
// caller, under the manifest lock) into explicit SegmentIndexRemove mutations
// for every live record on those indexes, merged with the caller-supplied
// mutations (dedup by build ID). AddSegmentIndex does not participate in the
// manifest lock, so verifyNoUnexpectedIndexRecords at publication still catches
// records that appear mid-commit.
func (m *Meta) retractReplacedColumnIndexRecords(commit SegmentManifestCommit, removalIndexIDs []int64) []SegmentIndexMutation {
	if len(removalIndexIDs) == 0 {
		return commit.CatalogMutation.SegmentIndexes
	}
	indexIDs := make(map[int64]struct{}, len(removalIndexIDs))
	for _, id := range removalIndexIDs {
		indexIDs[id] = struct{}{}
	}
	byBuild := make(map[int64]SegmentIndexMutation, len(commit.CatalogMutation.SegmentIndexes)+1)
	for _, mut := range commit.CatalogMutation.SegmentIndexes {
		byBuild[mut.BuildID] = mut
	}
	for _, segIdx := range m.IndexCatalog.GetAllSegmentIndexSummaries(commit.SegmentID) {
		if segIdx.IsDeleted {
			continue
		}
		if _, ok := indexIDs[segIdx.IndexID]; !ok {
			continue
		}
		if _, dup := byBuild[segIdx.BuildID]; dup {
			continue
		}
		byBuild[segIdx.BuildID] = SegmentIndexMutation{Type: SegmentIndexRemove, BuildID: segIdx.BuildID}
	}
	out := make([]SegmentIndexMutation, 0, len(byBuild))
	for _, mut := range byBuild {
		out = append(out, mut)
	}
	return out
}

// verifyNoUnexpectedIndexRecords fails the commit if any live SegmentIndex
// record on an index that the commit's DropColumns retracts is not covered by
// the staged removals. Called under the manifest lock + the segment writer lock
// at publication. indexIDs is the removal set resolved from the CURRENT index
// definitions just before the writer lock is taken, so an index created during
// the commit window is still enumerated without taking fieldIndexLock under the
// writer lock; the scan here only reads the segment's records, converting the
// AddSegmentIndex-does-not-participate-in-the-manifest-lock race into a
// fail-and-retry: a record created while the commit held the lock aborts the
// commit instead of surviving with an index built from the pre-replace data.
func (m *Meta) verifyNoUnexpectedIndexRecords(indexIDs map[int64]struct{}, commit SegmentManifestCommit, removedBuildIDs map[int64]struct{}) error {
	if len(indexIDs) == 0 {
		return nil
	}
	for _, segIdx := range m.IndexCatalog.GetAllSegmentIndexSummaries(commit.SegmentID) {
		if segIdx.IsDeleted {
			continue
		}
		if _, ok := indexIDs[segIdx.IndexID]; !ok {
			continue
		}
		if _, removed := removedBuildIDs[segIdx.BuildID]; removed {
			continue
		}
		return merr.WrapErrServiceUnavailableErr(ErrSegmentManifestStale,
			"segment index buildID=%d appeared on a replaced index during commit, segmentID=%d; retry to re-enumerate the invalidation set",
			segIdx.BuildID, commit.SegmentID)
	}
	return nil
}

func manifestMutationAddsIndexEntry(mutation ManifestMutation) bool {
	return mutation.Type == ManifestMutationCommitUpdates &&
		mutation.Updates != nil && len(mutation.Updates.Indexes) > 0
}

// validateManifestIndexTaskProjection checks the task-owned fields without
// rereading the collection's index definition. The caller already built and
// validated that immutable definition snapshot; only the SegmentIndex task can
// race between that build and this commit, and keyLock now holds it stable.
func validateManifestIndexTaskProjection(m *Meta, segment *SegmentInfo, entry packed.ManifestIndexInfo, segIdx *model.SegmentIndex) error {
	basePath, _, err := packed.UnmarshalManifestPath(segment.GetManifestPath())
	if err != nil {
		return merr.Wrap(err, "parse segment manifest path for index publication")
	}
	indexPrefix := metautil.NewIndexPathBuilder(
		m.ChunkManager.RootPath(),
		segIdx.IndexStorePathVersion,
		segIdx.CollectionID,
		segIdx.PartitionID,
		segIdx.SegmentID,
		segIdx.BuildID,
		segIdx.IndexVersion,
	).WithManifestPath(segment.GetManifestPath()).BuildPrefix()
	expectedPath, err := packed.ManifestIndexRelativePath(basePath, indexPrefix)
	if err != nil {
		return err
	}
	if entry.Path != expectedPath {
		return merr.WrapErrServiceInternalMsg("segment index path changed before manifest commit, segmentID=%d buildID=%d", segIdx.SegmentID, segIdx.BuildID)
	}
	return validateManifestIndexRecordProjection(entry, segIdx)
}

// validateManifestIndexRecordProjection checks that an entry matches the
// artifact metadata projected from the locked build.
func validateManifestIndexRecordProjection(entry packed.ManifestIndexInfo, segIdx *model.SegmentIndex) error {
	if entry.IndexID != segIdx.IndexID || entry.BuildID != segIdx.BuildID ||
		entry.IndexVersion != segIdx.IndexVersion || entry.NumRows != segIdx.NumRows ||
		entry.SerializedSize != int64(segIdx.IndexSerializedSize) || entry.MemSize != int64(segIdx.IndexMemSize) ||
		entry.CurrentIndexVersion != segIdx.CurrentIndexVersion ||
		entry.CurrentScalarIndexVersion != segIdx.CurrentScalarIndexVersion ||
		entry.EncryptionState() != segIdx.EncryptionState ||
		entry.IndexStorePathVersion != segIdx.IndexStorePathVersion ||
		!slices.Equal(entry.IndexFileKeys, segIdx.IndexFileKeys) {
		return merr.WrapErrServiceInternalMsg(
			"segment index changed before manifest commit, segmentID=%d buildID=%d", segIdx.SegmentID, segIdx.BuildID)
	}
	return nil
}

// getSegmentManifestLocks also supports focused unit tests that construct a
// lightweight meta directly instead of calling newMeta.
func (m *Meta) GetSegmentManifestLocks() *lock.KeyLock[int64] {
	m.segmentManifestLocksOnce.Do(func() {
		if m.segmentManifestLocks == nil {
			m.segmentManifestLocks = lock.NewKeyLock[int64]()
		}
	})
	return m.segmentManifestLocks
}

// validateManifestUpdate checks a structured mutation before its I/O. The
// packed commit parses the base pointer itself and hands it back verbatim when
// nothing changes, so an unmoved pointer keeps its exact text.
func validateManifestUpdate(baseManifest string, commit SegmentManifestCommit) error {
	if baseManifest == "" {
		return merr.WrapErrServiceInternalMsg("cannot update an empty manifest for segmentID=%d", commit.SegmentID)
	}
	if commit.Mutation.Updates == nil {
		return merr.WrapErrServiceInternalMsg("manifest updates are nil for segmentID=%d", commit.SegmentID)
	}
	return nil
}

func (m *Meta) submitManifestMutation(ctx context.Context, io *packed.ManifestIOContext, baseManifest string, commit SegmentManifestCommit, complete func(packed.ManifestUpdateResult, error)) error {
	if commit.Mutation.Type != ManifestMutationCommitUpdates {
		// Noop validation and unsupported mutations do not perform I/O.
		result, err := m.commitManifestMutation(ctx, io, baseManifest, commit)
		if err != nil {
			return err
		}
		complete(result, nil)
		return nil
	}
	if err := validateManifestUpdate(baseManifest, commit); err != nil {
		return err
	}
	err := packed.SubmitManifestUpdates(ctx, io, baseManifest, commit.StorageConfig, commit.Mutation.Updates, func(result packed.ManifestUpdateResult, err error) {
		complete(result, merr.Wrap(err, "commit segment manifest"))
	})
	return merr.Wrap(err, "commit segment manifest")
}

func (m *Meta) commitManifestMutation(ctx context.Context, io *packed.ManifestIOContext, baseManifest string, commit SegmentManifestCommit) (packed.ManifestUpdateResult, error) {
	switch commit.Mutation.Type {
	case ManifestMutationCommitUpdates:
		if err := validateManifestUpdate(baseManifest, commit); err != nil {
			return packed.ManifestUpdateResult{}, err
		}
		result, err := packed.CommitManifestUpdatesWithResultAsync(ctx, io, baseManifest, commit.StorageConfig, commit.Mutation.Updates)
		if err != nil {
			return packed.ManifestUpdateResult{}, merr.Wrap(err, "commit segment manifest")
		}
		return result, nil
	case ManifestMutationNoop:
		if commit.Mutation.ManifestPath == "" {
			return packed.ManifestUpdateResult{}, merr.WrapErrServiceInternalMsg("noop manifest mutation has no manifest path for segmentID=%d", commit.SegmentID)
		}
		if err := validatePreparedManifest(baseManifest, commit.Mutation.ManifestPath); err != nil {
			return packed.ManifestUpdateResult{}, merr.Wrap(err, "validate noop manifest")
		}
		return packed.ManifestUpdateResult{ManifestPath: commit.Mutation.ManifestPath}, nil
	default:
		return packed.ManifestUpdateResult{}, merr.WrapErrServiceInternalMsg("unsupported segment manifest mutation %d", commit.Mutation.Type)
	}
}

// validatePreparedManifest makes the Noop/compatibility path obey the same
// monotonic pointer rule as a packed mutation. An equal version is an
// idempotent retry; a first publication has no prior base to compare.
func validatePreparedManifest(baseManifest, preparedManifest string) error {
	preparedBase, preparedVersion, err := packed.UnmarshalManifestPath(preparedManifest)
	if err != nil {
		return err
	}
	if baseManifest == "" {
		return nil
	}
	basePath, baseVersion, err := packed.UnmarshalManifestPath(baseManifest)
	if err != nil {
		return err
	}
	if preparedBase != basePath {
		return merr.WrapErrServiceInternalMsg("prepared manifest base %q does not match expected base %q", preparedBase, basePath)
	}
	if preparedVersion < baseVersion {
		// A prepared manifest that regresses the current version was built from a
		// stale base; tag it so stats callers discard the obsolete result rather
		// than retry, matching the exact-ExpectedManifest conflict path.
		return merr.WrapErrServiceUnavailableErr(ErrSegmentManifestStale, "prepared manifest version %d regresses expected version %d", preparedVersion, baseVersion)
	}
	return nil
}

// filterDeltalogsByExistingPaths returns a deep-cloned slice of deltalogs with
// entries whose LogPath appears in existingPaths (or was already seen earlier
// in deltalogs) removed. Always cloning ensures applyL0Deltalogs's in-place
// clearBinlogPaths never mutates the caller's input across catalog retries.
func filterDeltalogsByExistingPaths(
	ctx context.Context,
	segmentID int64,
	deltalogs []*datapb.FieldBinlog,
	existingPaths map[string]struct{},
) []*datapb.FieldBinlog {
	if len(deltalogs) == 0 {
		return nil
	}
	filtered := make([]*datapb.FieldBinlog, 0, len(deltalogs))
	seenPaths := make(map[string]struct{})
	for _, fb := range deltalogs {
		if fb == nil || len(fb.GetBinlogs()) == 0 {
			continue
		}
		kept := make([]*datapb.Binlog, 0, len(fb.GetBinlogs()))
		for _, b := range fb.GetBinlogs() {
			if b == nil {
				continue
			}
			logPath := b.GetLogPath()
			if logPath == "" {
				if len(existingPaths) > 0 {
					mlog.Warn(ctx, "segment manifest commit deltalog missing LogPath while existingDeltaPaths is non-empty",
						mlog.FieldSegmentID(segmentID),
						mlog.FieldFieldID(fb.GetFieldID()),
						mlog.Int64("logID", b.GetLogID()))
				}
			} else {
				if _, exists := existingPaths[logPath]; exists {
					continue
				}
				if _, dup := seenPaths[logPath]; dup {
					continue
				}
				seenPaths[logPath] = struct{}{}
			}
			kept = append(kept, proto.Clone(b).(*datapb.Binlog))
		}
		if len(kept) > 0 {
			cloned := proto.Clone(fb).(*datapb.FieldBinlog)
			cloned.Binlogs = kept
			filtered = append(filtered, cloned)
		}
	}
	return filtered
}

func (m *Meta) applySegmentCatalogMutation(current *SegmentInfo, mutation SegmentCatalogMutation) (*SegmentInfo, error) {
	ctx := m.Ctx
	if ctx == nil {
		ctx = context.TODO()
	}
	return m.applySegmentCatalogMutationWithContext(ctx, current, mutation)
}

func (m *Meta) applySegmentCatalogMutationWithContext(ctx context.Context, current *SegmentInfo, mutation SegmentCatalogMutation) (*SegmentInfo, error) {
	pack := &UpdateSegmentPack{
		Meta:       m,
		Segments:   make(map[int64]*SegmentInfo),
		Increments: make(map[int64]metastore.BinlogsIncrement),
	}
	// Always seed the pack from the segment-lock snapshot. Operators then never
	// re-read the shared SegmentsInfo map while catalog I/O is intentionally
	// outside the writer lock. This also lets creation commits use the same machinery
	// before their segment is visible in meta.
	pack.Segments[current.GetID()] = current.Clone()
	for _, operator := range mutation.Operators {
		operator(pack)
		if pack.err != nil {
			return nil, pack.err
		}
	}
	if len(pack.l0ManifestUpdates) > 0 {
		return nil, merr.WrapErrServiceInternalMsg("segment manifest commit catalog mutation must not contain L0 manifest updates")
	}
	segment := pack.Get(current.GetID())
	if segment == nil {
		segment = current.Clone()
	}
	if len(mutation.Deltalogs) > 0 {
		filtered := filterDeltalogsByExistingPaths(ctx, current.GetID(), mutation.Deltalogs, mutation.existingDeltaPaths)
		if len(filtered) > 0 {
			applyL0Deltalogs(pack, current.GetID(), segment, filtered)
		}
	}
	applySegmentCatalogTypedFields(segment, mutation)
	if err := m.validateSegmentChangeVisibility(pack.Segments); err != nil {
		return nil, err
	}
	if err := pack.Validate(); err != nil {
		return nil, err
	}
	return segment, nil
}

func StaleSegmentManifestError(segmentID int64, expected, current string) error {
	return merr.WrapErrServiceUnavailableErr(ErrSegmentManifestStale,
		"stale segment manifest, segmentID=%d expected=%q current=%q", segmentID, expected, current)
}

func matchesExpectedManifest(expected, current string) bool {
	return expected == "" || packed.SameManifestPath(expected, current)
}

// validateExpectedManifestUsage enforces the CAS contract described on
// SegmentManifestCommit: only a Noop mutation may pin an ExpectedManifest. A
// structured mutation is generated from the in-lock pointer, so a caller-pinned
// pointer read outside the lock could only spuriously abort a commit the lock
// already serializes correctly; base stability covers the mid-I/O case.
func validateExpectedManifestUsage(commit SegmentManifestCommit) error {
	if commit.Mutation.Type != ManifestMutationNoop && commit.ExpectedManifest != "" {
		return merr.WrapErrServiceInternalMsg(
			"segment manifest commit with a structured mutation must not set ExpectedManifest, segmentID=%d", commit.SegmentID)
	}
	// InspectedManifest re-validates a caller's unlocked content pre-check against
	// the in-lock pointer. A Noop mutation already pins its base with
	// ExpectedManifest, so the field is meaningless there.
	if commit.Mutation.Type == ManifestMutationNoop && commit.InspectedManifest != "" {
		return merr.WrapErrServiceInternalMsg(
			"segment manifest commit cannot pair a noop mutation with InspectedManifest, segmentID=%d", commit.SegmentID)
	}
	// A Noop publishes a revision this framework did not build, so it cannot
	// prove that revision either carries an upserted artifact or excludes a
	// removed one. Pairing it with either record mutation would reintroduce the
	// cross-store inconsistency the atomic structured commit prevents.
	if commit.Mutation.Type == ManifestMutationNoop && len(commit.CatalogMutation.SegmentIndexes) > 0 {
		return merr.WrapErrServiceInternalMsg(
			"segment manifest commit cannot pair a noop mutation with segment index mutations, segmentID=%d", commit.SegmentID)
	}
	return nil
}

// applySegmentCatalogTypedFields folds the manifest commit's typed catalog fields
// onto a segment clone. It is shared by the single-segment applySegmentCatalogMutation
// and the batch publish operator so both make the exact same field-level changes.
func applySegmentCatalogTypedFields(segment *SegmentInfo, mutation SegmentCatalogMutation) {
	// Defer manifest JSON decoding until an entry actually carries Files to
	// clear, skipping decode completely on pure deletes or empty-Files entries.
	var (
		manifestChecked bool
		v3BasePath      string
		isV3            bool
	)
	v3Base := func() (string, bool) {
		if !manifestChecked {
			manifestChecked = true
			if segment.GetStorageVersion() == storage.StorageV3 {
				v3BasePath, isV3 = storagev2.CommittedManifestBasePath(segment.GetManifestPath())
			}
		}
		return v3BasePath, isV3
	}
	// A nil entry value retires the field's stats instead of installing one,
	// so a commit that drops a column can invalidate its text/json-key stats
	// atomically with the manifest pointer (see CommitSegmentManifest).
	if mutation.TextStats != nil {
		for fieldID, stats := range mutation.TextStats {
			if stats == nil {
				delete(segment.TextStatsLogs, fieldID)
				continue
			}
			if segment.TextStatsLogs == nil {
				segment.TextStatsLogs = make(map[int64]*datapb.TextIndexStats)
			}
			cloned := proto.Clone(stats).(*datapb.TextIndexStats)
			if len(cloned.GetFiles()) > 0 {
				if basePath, ok := v3Base(); ok && storagev2.IsManifestOwnedStatsFiles(basePath, storagev2.TextIndexStatPrefix, fieldID, cloned.GetFiles()) {
					cloned.Files = nil
				}
			}
			segment.TextStatsLogs[fieldID] = cloned
		}
	}
	if mutation.JSONKeyStats != nil {
		for fieldID, stats := range mutation.JSONKeyStats {
			if stats == nil {
				delete(segment.JsonKeyStats, fieldID)
				continue
			}
			if segment.JsonKeyStats == nil {
				segment.JsonKeyStats = make(map[int64]*datapb.JsonKeyStats)
			}
			cloned := proto.Clone(stats).(*datapb.JsonKeyStats)
			if len(cloned.GetFiles()) > 0 {
				if basePath, ok := v3Base(); ok && storagev2.IsManifestOwnedStatsFiles(basePath, storagev2.JSONKeyStatPrefix, fieldID, cloned.GetFiles()) {
					cloned.Files = nil
				}
			}
			segment.JsonKeyStats[fieldID] = cloned
		}
	}
	if mutation.State != nil {
		segment.State = *mutation.State
	}
	if mutation.IsImporting != nil {
		segment.IsImporting = *mutation.IsImporting
	}
	if mutation.manifestHasIndex != nil {
		segment.ManifestHasIndex = *mutation.manifestHasIndex
	}
}

// preparedSegmentManifest pairs a commit with the immutable manifest revision that
// stage 2 produced for it, ready to be published under the segment writer locks in stage 3.
type preparedSegmentManifest struct {
	commit       SegmentManifestCommit
	manifestPath string
	// baseManifest is the pointer the revision was generated from (the stage-2
	// snapshot). Stage 3 re-checks it so a pointer advanced mid-I/O by an
	// out-of-lock writer aborts the batch instead of being silently overwritten:
	// the loon transaction does not merge concurrent revisions into the prepared
	// one.
	baseManifest string
}

const (
	// segmentManifestLockRetryInitial/Max bound the backoff between atomic
	// multi-lock attempts. A failed TryLockMany holds nothing, so retrying cannot
	// convoy other writers; the backoff only avoids hot-spinning while another
	// holder (a single-segment commit or a competing batch) works and releases.
	segmentManifestLockRetryInitial = 200 * time.Microsecond
	segmentManifestLockRetryMax     = 20 * time.Millisecond
)

// segmentManifestLockEscalationThreshold bounds how long one batch acquisition
// polls TryLockMany before escalating to the fair blocking path. TryLockMany
// guarantees system-wide progress (some committer always wins) but not
// per-caller progress: a key whose mutex sits in Go's starvation mode — a
// persistent stream of blocked single-segment Lock waiters — fails TryLock
// unconditionally, so no retry schedule can ever win it. Past the threshold
// the batch stops polling and joins each key's FIFO queue via LockManyOrdered, which
// completes in bounded time; the hold-and-wait convoy that ordered blocking
// acquisition creates is confined to this escalated path.
//
// The threshold is deliberately many multiples of a single commit's lock hold
// time (hundreds of ms to seconds of manifest I/O): the all-or-nothing attempt
// over a large target set routinely loses to one ordinary in-flight commit, so
// a threshold near one hold time would escalate on everyday contention and
// make the convoy common. At 30s phase 1 virtually always wins first unless a
// key sees a near-continuous commit stream — actual starvation — keeping
// escalation (and its Warn log) a genuine starvation signal, while a starved
// batch still completes far sooner than the timeout + scheduler re-drive loop
// this replaced. It is a var only so tests can shorten it; production never
// mutates it.
var SegmentManifestLockEscalationThreshold = 30 * time.Second

// CommitSegmentManifests is the batched form of CommitSegmentManifest. It creates a
// StorageV3 manifest revision for several segments and advances their
// SegmentInfo.manifest_path in a SINGLE catalog transaction (one AlterSegments via
// UpdateSegmentsInfo), while preserving the per-segment single-writer invariant that
// protects the manifest pointer from concurrent writers (stats, index, GC, compaction).
//
// It runs the three stages the caller specified:
//  1. Acquire every target segment's manifest lock in two phases: the atomic
//     all-or-nothing KeyLock.TryLockMany with backoff (holds nothing while waiting,
//     so no hold-and-wait convoy), escalating after a bounded window to ordered
//     blocking acquisition so extreme single-segment contention cannot starve the
//     batch (see acquireSegmentManifestLocks for the deadlock-safety argument).
//  2. Generate each segment's new manifest revision in parallel, OUTSIDE the
//     segment writer locks — the
//     loon transaction is object-storage I/O — each generated from the segment's
//     current in-lock manifest pointer (a Noop member may pin an ExpectedManifest CAS).
//  3. Publish every prepared pointer plus the caller's extraOperators in one
//     m.UpdateSegmentsInfo call: under the writer locks of the segments, one catalog write.
//
// Lock order is segmentManifestLocks -> segment writer locks (the manifest locks
// are all held before UpdateSegmentsInfo takes the writer locks). The
// SegmentIndexCatalog build-ID lock never enters this path at all, because
// SegmentIndex mutations are rejected below; the single-segment commit, which
// does take it, orders it BEFORE the writer locks. No caller may hold a segment
// writer lock.
//
// commits must target existing StorageV3 segments; NewSegment is rejected because the
// single AlterSegments batch cannot create a segment, SegmentIndex is rejected
// because the batch's one catalog transaction carries segment records only, and
// duplicate segment IDs are rejected. A segment dropped/unhealthy when its revision is generated — or between
// generation and publication — is skipped as a benign terminal outcome (logged),
// matching how single-segment callers treat ErrSegmentNotFound; it does not fail the
// batch. Any other failure (manifest I/O error, a stale pointer — Noop CAS conflict or
// mid-I/O base movement, prepared-version regression, a failing caller operator) aborts the whole batch with nothing
// committed, so the caller retries on a fresh base. extraOperators are committed in the
// same transaction and must be pure catalog mutations: they must not advance a V3
// manifest pointer (which would require its own per-segment manifest lock).
func (m *Meta) CommitSegmentManifests(ctx context.Context, commits []SegmentManifestCommit, extraOperators ...UpdateOperator) error {
	var manifestUpdates []*SegmentInfo
	defer func() { m.NotifyQueryViewSegmentUpdates(ctx, manifestUpdates) }()
	idSet := make(map[int64]struct{}, len(commits))
	for _, commit := range commits {
		if commit.SegmentID == 0 {
			return merr.WrapErrServiceInternalMsg("segment manifest commit requires a segment ID")
		}
		if err := validateExpectedManifestUsage(commit); err != nil {
			return err
		}
		if commit.CatalogMutation.NewSegment != nil {
			return merr.WrapErrServiceInternalMsg("batch segment manifest commit cannot create a new segment, segmentID=%d", commit.SegmentID)
		}
		if len(commit.CatalogMutation.SegmentIndexes) > 0 || commitDropsColumns(commit) {
			// The batch publishes through UpdateSegmentsInfo, which writes only
			// segment records; it cannot stage the SegmentIndex action into the
			// same catalog transaction the way CommitSegmentManifest does.
			// Accepting the field here would advance the manifest pointer while
			// silently dropping the index record change, stranding the artifact
			// or leaving a record claiming a retracted one. DropColumns is in
			// the same class: it auto-drops the column's index entries inside
			// milvus-storage, and the batch path cannot retract the matching
			// SegmentIndex records atomically.
			return merr.WrapErrServiceInternalMsg("batch segment manifest commit cannot mutate a segment index, segmentID=%d", commit.SegmentID)
		}
		if manifestMutationAddsIndexEntry(commit.Mutation) {
			// The same restriction applies to the manifest half by itself. The
			// batch path cannot publish the matching SegmentIndex action, so it
			// must not create an index entry that is invisible until restart.
			return merr.WrapErrServiceInternalMsg("batch segment manifest commit cannot publish a segment index, segmentID=%d", commit.SegmentID)
		}
		if _, dup := idSet[commit.SegmentID]; dup {
			return merr.WrapErrServiceInternalMsg("duplicate segment ID %d in batch manifest commit", commit.SegmentID)
		}
		idSet[commit.SegmentID] = struct{}{}
	}

	if len(commits) == 0 {
		// A manifest-free batch still needs to publish the caller's operators, but
		// those never touch a V3 pointer so they need no manifest lock.
		if len(extraOperators) == 0 {
			return nil
		}
		return m.UpdateSegmentsInfo(ctx, extraOperators...)
	}

	segmentIDs := make([]int64, 0, len(idSet))
	for id := range idSet {
		segmentIDs = append(segmentIDs, id)
	}
	sort.Slice(segmentIDs, func(i, j int) bool { return segmentIDs[i] < segmentIDs[j] })

	// Stage 1: acquire all manifest locks as one atomic operation.
	locks := m.GetSegmentManifestLocks()
	lockStart := time.Now()
	if err := AcquireSegmentManifestLocks(ctx, locks, segmentIDs); err != nil {
		return err
	}
	lockWait := time.Since(lockStart)
	holdStart := time.Now()
	defer func() {
		locks.UnlockMany(segmentIDs)
		mlog.Debug(ctx, "batch segment manifest commit completed",
			mlog.Int("segments", len(segmentIDs)),
			mlog.Duration("lockWait", lockWait),
			mlog.Duration("lockHold", time.Since(holdStart)))
	}()

	// Stage 2: generate every segment's manifest revision in parallel, off the writer locks.
	prepared, err := m.prepareSegmentManifests(ctx, commits)
	if err != nil {
		return err
	}
	if len(prepared) == 0 && len(extraOperators) == 0 {
		return nil
	}

	// Stage 3: publish all prepared pointers and the extra operators in one shot.
	operators := make([]UpdateOperator, 0, len(prepared)+len(extraOperators))
	for i := range prepared {
		operators = append(operators, m.publishSegmentManifestOperator(ctx, prepared[i]))
	}
	operators = append(operators, extraOperators...)
	manifestUpdates, err = m.UpdateSegmentsInfoWithoutNotify(ctx, operators...)
	return err
}

// acquireSegmentManifestLocks takes every segment's manifest lock in two phases.
// Phase 1 is the atomic all-or-nothing TryLockMany with bounded backoff: it holds
// nothing while it waits, so it cannot convoy single-segment commits, and it wins
// on the first conflict-free attempt in the common low-contention case. If phase 1
// cannot win the whole set within segmentManifestLockEscalationThreshold (extreme
// contention: some key never leaves starvation-mode handoff, so TryLock on it can
// never succeed), phase 2 acquires the sorted keys with blocking Lock in order.
// Go's starvation mode hands each mutex over FIFO-fairly, so the batch then
// completes in bounded time instead of failing and being re-driven; the escalated
// acquisition is not cancellable mid-way, but each wait is bounded by the queue of
// in-flight commits ahead of it. segmentIDs must be sorted and de-duplicated —
// that order, plus the manifest-lock discipline (single-segment commits never take
// a second manifest lock while holding one; no caller enters this protocol holding
// a segment writer lock), is what makes phase 2 deadlock-free (see lock.LockManyOrdered).
func AcquireSegmentManifestLocks(ctx context.Context, locks *lock.KeyLock[int64], segmentIDs []int64) error {
	backoff := segmentManifestLockRetryInitial
	start := time.Now()
	for attempt := 1; ; attempt++ {
		if locks.TryLockMany(segmentIDs) {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		elapsed := time.Since(start)
		if elapsed >= SegmentManifestLockEscalationThreshold {
			// Escalation is itself a signal worth watching: it means at least one
			// target segment saw a sustained stream of single-segment commits for
			// the whole polling window.
			mlog.Warn(ctx, "segment manifest lock acquisition escalating to blocking path",
				mlog.Int64s("segmentIDs", segmentIDs),
				mlog.Int("attempts", attempt),
				mlog.Duration("elapsed", elapsed))
			// segmentIDs is already sorted and de-duplicated; LockManyOrdered
			// re-enforces both rather than trusting the caller invariant on the
			// path where getting it wrong would deadlock.
			lock.LockManyOrdered(locks, segmentIDs)
			return nil
		}
		// One line per failed attempt so a task queueing on lock contention is
		// visible under debug; silent in production unless debug logging is on.
		mlog.Debug(ctx, "segment manifest lock acquisition contended; retrying",
			mlog.Int64s("segmentIDs", segmentIDs),
			mlog.Int("attempt", attempt),
			mlog.Duration("elapsed", elapsed),
			mlog.Duration("nextBackoff", backoff))
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if backoff < segmentManifestLockRetryMax {
			backoff *= 2
			if backoff > segmentManifestLockRetryMax {
				backoff = segmentManifestLockRetryMax
			}
		}
	}
}

// prepareSegmentManifests snapshots the target segments once, then generates each
// segment's new manifest revision in parallel outside the writer locks. A segment that is gone
// or unhealthy at snapshot time is skipped (nil result); any real generation failure
// aborts the batch. The returned slice holds only the segments that produced a
// revision, in unspecified order.
func (m *Meta) prepareSegmentManifests(ctx context.Context, commits []SegmentManifestCommit) ([]preparedSegmentManifest, error) {
	snapshots := make(map[int64]*SegmentInfo, len(commits))
	for i := range commits {
		id := commits[i].SegmentID
		if segment := m.Segments.GetSegment(id); segment != nil {
			snapshots[id] = segment.Clone()
		}
	}

	io, releaseIO, err := m.ManifestCommitExecutor.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer releaseIO()
	results := make([]*preparedSegmentManifest, len(commits))
	if err := RunManifestBatch(ctx, len(commits), func(ctx context.Context, i int, complete func(error)) error {
		return m.submitSegmentManifest(ctx, io, commits[i], snapshots[commits[i].SegmentID], func(result *preparedSegmentManifest, err error) {
			results[i] = result
			complete(err)
		})
	}); err != nil {
		return nil, err
	}

	prepared := make([]preparedSegmentManifest, 0, len(results))
	for _, result := range results {
		if result != nil {
			prepared = append(prepared, *result)
		}
	}
	return prepared, nil
}

// runManifestBatch submits from the caller and waits for terminal callbacks.
// Admission belongs to the IO executor; there are no per-item waiting goroutines.
// submit must either accept and call complete once, or return an error without
// calling complete. The first failure cancels peers, but every accepted operation
// must finish before the caller can release segment locks or the executor lease.
func RunManifestBatch(ctx context.Context, count int, submit func(context.Context, int, func(error)) error) error {
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var pending sync.WaitGroup
	var failed sync.Once
	var firstErr error
	complete := func(err error) {
		if err != nil {
			failed.Do(func() {
				firstErr = err
				cancel()
			})
		}
		pending.Done()
	}
	for i := 0; i < count && workCtx.Err() == nil; i++ {
		pending.Add(1)
		if err := submit(workCtx, i, complete); err != nil {
			complete(err)
			break
		}
	}
	pending.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

// submitSegmentManifest validates the snapshot before submitting its mutation.
// A dropped/unhealthy segment completes with nil and is skipped by the batch.
func (m *Meta) submitSegmentManifest(ctx context.Context, io *packed.ManifestIOContext, commit SegmentManifestCommit, snapshot *SegmentInfo, complete func(*preparedSegmentManifest, error)) error {
	if snapshot == nil || !IsSegmentHealthy(snapshot) {
		mlog.Warn(ctx, "segment dropped or unhealthy before batch manifest generation; skipping",
			mlog.Int64("segmentID", commit.SegmentID))
		complete(nil, nil)
		return nil
	}
	if snapshot.GetStorageVersion() != storage.StorageV3 {
		return merr.WrapErrServiceInternalMsg("segment manifest commit requires StorageV3, segmentID=%d", commit.SegmentID)
	}
	if !matchesExpectedManifest(commit.ExpectedManifest, snapshot.GetManifestPath()) {
		return StaleSegmentManifestError(commit.SegmentID, commit.ExpectedManifest, snapshot.GetManifestPath())
	}
	if commit.InspectedManifest != "" && commit.InspectedManifest != snapshot.GetManifestPath() {
		// The caller's unlocked content pre-check (e.g. the backfill
		// already-applied classification) inspected a pointer that has since
		// moved; the decision is stale and the caller must re-classify.
		return StaleSegmentManifestError(commit.SegmentID, commit.InspectedManifest, snapshot.GetManifestPath())
	}
	return m.submitManifestMutation(ctx, io, snapshot.GetManifestPath(), commit, func(result packed.ManifestUpdateResult, err error) {
		commit.CatalogMutation.manifestHasIndex = result.HasIndexes
		commit.CatalogMutation.existingDeltaPaths = result.ExistingDeltaPaths
		complete(&preparedSegmentManifest{
			commit:       commit,
			manifestPath: result.ManifestPath,
			baseManifest: snapshot.GetManifestPath(),
		}, err)
	})
}

// publishSegmentManifestOperator produces the stage-3 operator that publishes one
// prepared revision inside UpdateSegmentsInfo, under the segment's writer lock: it rebases onto the
// latest record, re-checks the CAS and monotonic-version guards, applies the commit's
// caller operators and typed fields, then advances the manifest pointer. A segment
// dropped during manifest I/O is skipped without failing the batch.
func (m *Meta) publishSegmentManifestOperator(ctx context.Context, prepared preparedSegmentManifest) UpdateOperator {
	return func(modPack *UpdateSegmentPack) bool {
		commit := prepared.commit
		// Peek the latest record without seeding the pack, so a skip leaves nothing
		// to persist. Peek takes the writer lock; we hold every manifest lock.
		latest := modPack.Peek(commit.SegmentID)
		if latest == nil || !IsSegmentHealthy(latest) {
			mlog.Warn(modPack.Meta.Ctx, "segment dropped or unhealthy during batch manifest commit; skipping publication",
				mlog.Int64("segmentID", commit.SegmentID))
			return true
		}
		if latest.GetStorageVersion() != storage.StorageV3 {
			return modPack.Fail(merr.WrapErrServiceInternalMsg("segment manifest commit requires StorageV3, segmentID=%d", commit.SegmentID))
		}
		if commit.Mutation.Type == ManifestMutationNoop {
			// Externally prepared revision: guarded by the caller's optional CAS
			// plus the monotonic check below, not base stability.
			if !matchesExpectedManifest(commit.ExpectedManifest, latest.GetManifestPath()) {
				return modPack.Fail(StaleSegmentManifestError(commit.SegmentID, commit.ExpectedManifest, latest.GetManifestPath()))
			}
		} else if !packed.SameManifestPath(latest.GetManifestPath(), prepared.baseManifest) {
			// Same rule as CommitSegmentManifest: the pointer moved since the stage-2
			// snapshot, so an out-of-lock writer advanced it during manifest I/O and
			// the prepared revision does not contain that revision's contents. Abort
			// the whole batch so the caller retries on the fresh base.
			return modPack.Fail(StaleSegmentManifestError(commit.SegmentID, prepared.baseManifest, latest.GetManifestPath()))
		}
		if err := validatePreparedManifest(latest.GetManifestPath(), prepared.manifestPath); err != nil {
			return modPack.Fail(merr.Wrap(err, "validate manifest before publication"))
		}

		for _, operator := range commit.CatalogMutation.Operators {
			operator(modPack)
			if modPack.err != nil {
				return false
			}
		}
		if len(modPack.l0ManifestUpdates) > 0 {
			return modPack.Fail(merr.WrapErrServiceInternalMsg("segment manifest commit catalog mutation must not contain L0 manifest updates, segmentID=%d", commit.SegmentID))
		}
		segment := modPack.Get(commit.SegmentID)
		if segment == nil {
			// Raced to a drop between the peek and Get; skip rather than fail.
			return true
		}
		if len(commit.CatalogMutation.Deltalogs) > 0 {
			filtered := filterDeltalogsByExistingPaths(ctx, commit.SegmentID, commit.CatalogMutation.Deltalogs, commit.CatalogMutation.existingDeltaPaths)
			if len(filtered) > 0 {
				applyL0Deltalogs(modPack, commit.SegmentID, segment, filtered)
			}
		}
		applySegmentCatalogTypedFields(segment, commit.CatalogMutation)
		moveFieldLogicalSizes(segment.SegmentInfo, prepared.manifestPath)
		return true
	}
}

// CommitSegmentManifestLocked requires the caller to hold the segment manifest
// lock and notify returned updates only after releasing it.
func (m *Meta) CommitSegmentManifestLocked(ctx context.Context, commit SegmentManifestCommit, lockWait time.Duration) ([]*SegmentInfo, error) {
	return m.commitSegmentManifestLocked(ctx, commit, lockWait)
}
