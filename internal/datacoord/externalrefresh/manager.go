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

package externalrefresh

import (
	"context"
	"fmt"
	"maps"
	"net/url"
	"path"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// nonRetriableJobError marks a refresh-job submission failure that must NOT
// be retried by the checker tick (e.g. empty source, zero-row source, bucket
// not found). ensureTasksForInitJob recognizes it and transitions the job
// straight to Failed instead of leaving it in Init for endless retry.
type nonRetriableJobError struct {
	reason string
}

func (e *nonRetriableJobError) Error() string { return e.reason }

func newNonRetriableJobError(format string, args ...interface{}) error {
	return &nonRetriableJobError{reason: fmt.Sprintf(format, args...)}
}

var errMilvusTableRefreshSchemaInvalid = errors.New("milvus-table refresh schema invalid")

// Bound DataCoord's job-level manifest reads without multiplying the per-task
// object-storage concurrency already used by DataNodes.
const externalRefreshManifestReadConcurrency = 16

// exploreTempDirForJob returns the root directory for every Explore attempt of
// one refresh job. Terminal cleanup removes this root and all attempt manifests.
func exploreTempDirForJob(jobID int64) string {
	return fmt.Sprintf("%s/coord_%d", common.ExploreTempRootPath, jobID)
}

// exploreTempDirForAttempt isolates manifests produced by retried planning
// attempts while keeping the parent job directory as the cleanup boundary.
func exploreTempDirForAttempt(jobID, attemptID int64) string {
	return fmt.Sprintf("%s/attempt_%d", exploreTempDirForJob(jobID), attemptID)
}

// exploreDirForChunkManager turns an explore temp dir into the complete key
// for the primary chunk manager. On remote storage explore manifests have
// always lived at the bucket root, outside minio.rootPath, so the key is the
// dir itself. On local storage every key is a complete filesystem path, so the
// dir is placed under localStorage.path. Producer (explore) and cleanup must
// agree on this or cleanup silently misses the files.
func (m *Manager) exploreDirForChunkManager(dir string) string {
	if _, local := m.chunkManager.(*storage.LocalChunkManager); local {
		return path.Join(m.chunkManager.RootPath(), dir)
	}
	return dir
}

// External Collection Refresh Manager
//
// The manager is the facade for external collection refresh operations. It encapsulates
// all internal components (inspector and checker) and provides a unified interface
// for job management.
//
// ARCHITECTURE:
// ┌─────────────────────────────────────────────────────────────────┐
// │            ExternalCollectionRefreshManager [Facade]             │
// │                                                                  │
// │  Public APIs:                                                    │
// │  ├─ Start()                    // Start all internal components  │
// │  ├─ Stop()                     // Stop all internal components   │
// │  ├─ SubmitRefreshJobWithID()   // Job submission                 │
// │  ├─ GetJobProgress()           // Job progress query             │
// │  └─ ListJobs()                 // Job list query                 │
// │                                                                  │
// │  Internal Components (private, composed):                        │
// │  ├─ refreshMeta: Job and Task metadata management                │
// │  ├─ inspector: Task scheduling and recovery                      │
// │  └─ checker: Job timeout detection and garbage collection        │
// └─────────────────────────────────────────────────────────────────┘
//
// JOB/TASK SEPARATION:
// - Job: User-initiated refresh operation (API level), 1 job can have N tasks
// - Task: Execution unit dispatched to workers (scheduler level)

// ExternalCollectionRefreshManager defines the interface for managing external table refresh jobs.
type ExternalCollectionRefreshManager interface {
	// Lifecycle management
	Start() // Start all internal components (inspector and checker loops)
	Stop()  // Stop all internal components gracefully

	// SubmitRefreshJobWithID creates a refresh job with a pre-allocated job ID (from WAL).
	// This ensures idempotency - if the job already exists, it returns without error.
	// If there's an existing active job for the same collection, it will be canceled
	// and replaced by the new job (the old job will show "superseded by new job" as fail reason).
	// This method is called from the WAL callback to ensure distributed consistency.
	SubmitRefreshJobWithID(ctx context.Context, jobID int64, collectionID int64, collectionName string, externalSource, externalSpec string, starts ...map[string]uint64) (int64, error)

	// GetJobProgress returns the job info for the given job_id
	GetJobProgress(ctx context.Context, jobID int64) (*datapb.ExternalCollectionRefreshJob, error)

	// ListJobs returns jobs for the given collection, sorted by start_time descending
	ListJobs(ctx context.Context, collectionID int64) ([]*datapb.ExternalCollectionRefreshJob, error)

	// GetActiveJobByCollectionID returns the in-progress (Init/InProgress/Retry)
	// refresh job for the collection if one exists, or nil. Used by the RPC
	// handler to surface duplicate refresh requests synchronously instead of
	// allocating a fresh jobID that the WAL ack callback will silently drop.
	GetActiveJobByCollectionID(collectionID int64) *datapb.ExternalCollectionRefreshJob

	// HasPendingSchemaPublish reports whether the latest applied/finished refresh
	// job for collectionID still owes an external schema publish notification
	// that differs from currentSource/currentSpec.
	HasPendingSchemaPublish(collectionID int64, currentSource, currentSpec string) (int64, bool)
}

var _ ExternalCollectionRefreshManager = (*Manager)(nil)

type Manager struct {
	ctx       context.Context
	mt        *meta.Meta
	scheduler task.GlobalScheduler
	allocator allocator.Allocator
	cluster   session.Cluster

	// collectionGetter retrieves collection metadata, with lazy-loading from RootCoord
	// on cache miss. This handles the race condition where a refresh is triggered
	// before the collection metadata has been synced to DataCoord.
	collectionGetter func(ctx context.Context, collectionID int64) (*meta.CollectionInfo, error)

	// schemaUpdater broadcasts schema changes to RootCoord via WAL after refresh
	// completes with updated external_source or external_spec.
	schemaUpdater func(ctx context.Context, collectionID int64, externalSource, externalSpec string) error

	// Unified refresh meta for Job and Task management
	refreshMeta *ExternalCollectionRefreshMeta

	// chunkManager is used to clean up the per-job explore temp directory on
	// shared storage after the job reaches a terminal state. Both the FFI
	// explore path and ChunkManager use the same storage config (bucket +
	// rootPath), so a RemoveWithPrefix on the explore base dir reaches the
	// same physical location the FFI wrote to.
	chunkManager storage.ChunkManager

	// notifyIndexChan asks the index inspector to enqueue a collection's
	// unindexed segments once a refresh's source/spec is visible.
	notifyIndexChan chan<- UniqueID

	// Internal components (private, composed)
	inspector *externalCollectionRefreshInspector
	checker   *externalCollectionRefreshChecker

	// Lifecycle management
	closeOnce sync.Once
	closeChan chan struct{}
	wg        sync.WaitGroup

	// notifiedJobs records in-flight (false) and delivered (true) schema updates.
	// Either entry guards against repeated invocations of handleJobFinished:
	// each pass reads collection.Schema before calling schemaUpdater, so
	// without this dedup a later pass could observe a stale snapshot (before
	// the WAL broadcast propagates back into the DataCoord cache) and
	// broadcast again.
	// forgetJob on GC prevents unbounded growth.
	//
	// cleanedJobs is the same shape for the OTHER one-time side effect, the
	// per-job explore temp dir, and it is deliberately a SEPARATE key. The two
	// obligations do not coincide: a job that has applied its segments owes a
	// schema publish whatever state it ends in, while every job - published or
	// not - owes exactly one temp-dir cleanup. Sharing one key let the Failed
	// path claim it and permanently suppress a publish that was still due,
	// which becomes reachable the moment a job can be applied and non-terminal
	// at once (the index wait): a job that enters the wait and hits the timeout
	// in the same processJob pass would commit its segments and never publish
	// the refreshed source/spec. Both maps are guarded by notifiedMu.
	notifiedMu   sync.Mutex
	notifiedJobs map[int64]bool
	cleanedJobs  map[int64]struct{}

	// initJobsInFlight tracks jobs whose async task-creation (Phase B) is
	// currently running. SubmitRefreshJobWithID persists the job record in
	// Init state on the WAL ack callback path and returns immediately; the
	// S3 explore + task split + scheduler enqueue run in a background
	// goroutine so the broadcaster is never blocked on object-store I/O.
	// Both the eager Submit path and the periodic checker tick drive the
	// same entry point (ensureTasksForInitJob) and this map dedups them so
	// at most one explore is in flight per jobID at any moment.
	initMu           sync.Mutex
	initJobsInFlight map[int64]struct{}
}

// NewExternalCollectionRefreshManager creates a new external table refresh manager.
// collectionGetter retrieves collection info with lazy-loading from RootCoord on cache miss.
func NewExternalCollectionRefreshManager(
	ctx context.Context,
	mt *meta.Meta,
	indexMeta *index.IndexMeta,
	scheduler task.GlobalScheduler,
	allocator allocator.Allocator,
	refreshMeta *ExternalCollectionRefreshMeta,
	cluster session.Cluster,
	collectionGetter func(ctx context.Context, collectionID int64) (*meta.CollectionInfo, error),
	schemaUpdater func(ctx context.Context, collectionID int64, externalSource, externalSpec string) error,
	chunkManager storage.ChunkManager,
	notifyIndexChan chan<- UniqueID,
) ExternalCollectionRefreshManager {
	closeChan := make(chan struct{})

	m := &Manager{
		ctx:              ctx,
		mt:               mt,
		scheduler:        scheduler,
		allocator:        allocator,
		cluster:          cluster,
		refreshMeta:      refreshMeta,
		collectionGetter: collectionGetter,
		schemaUpdater:    schemaUpdater,
		chunkManager:     chunkManager,
		notifyIndexChan:  notifyIndexChan,
		closeChan:        closeChan,
		notifiedJobs:     make(map[int64]bool),
		cleanedJobs:      make(map[int64]struct{}),
		initJobsInFlight: make(map[int64]struct{}),
	}

	// Create internal components with shared refreshMeta. The checker owns
	// the per-job processing function that drives state aggregation, finish
	// notification, timeout, and GC. Tasks wired by the inspector ask the
	// checker to process their job when they reach a terminal state, and the
	// schema-update callback runs on the checker goroutine. The checker still
	// runs the same per-job function periodically as a safety net for missed
	// events (e.g., after a DataCoord restart).
	// forgetJob releases the per-job dedup entries when the checker GC's
	// a job, preventing unbounded growth.
	m.inspector = newRefreshInspector(ctx, refreshMeta, scheduler, closeChan)
	m.checker = NewRefreshChecker(ctx, mt, indexMeta, refreshMeta, closeChan, m.handleJobFinished, m.applyFinishedJobSegments, m.handleJobFailed, m.forgetJob, m.ensureTasksForInitJob)
	m.checker.publishJobInfo = m.publishRefreshJob
	m.checker.canGCJob = m.canGCJob
	m.checker.collectionGetter = m.collectionGetter
	m.inspector.wrapTask = m.wrapTask

	return m
}

// forgetJob releases a jobID from both dedup maps. Called by the checker
// after successfully dropping a GC'd job, so neither map grows unboundedly
// across DataCoord lifetime.
//
// Also serves as a fallback cleanup path for Failed/Timeout jobs whose temp
// dir was never reclaimed by a terminal handler; cleanupExploreTempOnce makes
// the redundant second cleanup a no-op for jobs a handler already reclaimed.
func (m *Manager) forgetJob(jobID int64) {
	// Cleanup first, then drop the keys: releasing them first would make this
	// same call re-run a cleanup a terminal handler already did.
	m.cleanupExploreTempOnce(jobID)

	m.notifiedMu.Lock()
	delete(m.notifiedJobs, jobID)
	delete(m.cleanedJobs, jobID)
	m.notifiedMu.Unlock()
}

// handleJobFailed reclaims per-job resources when the checker transitions
// a job into Failed state (via aggregateJobState or tryTimeoutJob). It is
// the Failed-path companion to handleJobFinished for the temp dir, and only
// for the temp dir.
//
// It must not claim the schema-publish key. A Failed job that never applied
// its segments has no publish due, so claiming it looks free - but with the
// index wait a job CAN be applied and Failed at once (it applied on wait
// entry, then outran the job timeout), and there the publish is still owed:
// its segments are the collection's contents and are being served, and index
// builds read the external source/spec from the collection schema. Claiming
// one key for both would silence that publish for good, since the only key
// removal is forgetJob at GC. handleJobFinished, which ensureJobFinishedNotified
// still fires for such a job, owns the publish.
func (m *Manager) handleJobFailed(jobID int64) {
	if m.mt != nil {
		if g := m.mt.ProducerChangeGroup(model.SegmentChangeSourceExternalRefresh, jobID, ""); g != nil {
			if err := m.mt.AbortProducerChange(m.ctx, g, "external refresh job failed"); err != nil {
				mlog.Warn(m.ctx, "cannot reclaim failed external refresh publication", mlog.FieldJobID(jobID), mlog.Err(err))
			}
		}
	}
	m.cleanupExploreTempOnce(jobID)
}

// cleanupExploreTempOnce reclaims the per-job explore temp dir at most once
// per jobID, whichever path gets there first (Finished, Failed, or the GC
// fallback). The underlying removal is idempotent; this only keeps the
// object-store round trips down to one.
func (m *Manager) cleanupExploreTempOnce(jobID int64) {
	m.notifiedMu.Lock()
	if _, already := m.cleanedJobs[jobID]; already {
		m.notifiedMu.Unlock()
		return
	}
	m.cleanedJobs[jobID] = struct{}{}
	m.notifiedMu.Unlock()

	m.cleanupExploreTempForJob(jobID)
}

// cleanupExploreTempForJob removes the per-job explore temp directory on
// shared storage. Every planning attempt writes below
// `__explore_temp__/coord_{jobID}/attempt_{attemptID}`; removing the job root
// reclaims successful and abandoned attempts together.
//
// Both passes are required because LocalChunkManager and RemoteChunkManager
// have different removal semantics:
//   - RemoveWithPrefix walks every object under the prefix and deletes each
//     one. On MinIO/S3 this also catches the 0-byte placeholder objects (with
//     trailing `/`) that surfaced as the orphaned `_metadata/` entries in
//     issue #48626. On local FS it deletes the regular files but leaves the
//     parent directory entry behind.
//   - Remove on the prefix itself finishes the job: LocalChunkManager.Remove
//     calls os.RemoveAll which recursively drops the directory; the remote
//     manager treats the call as an idempotent DeleteObject on a key that
//     does not exist, returning success.
//
// The function is safe to call multiple times for the same jobID; both passes
// are idempotent and a missing prefix is not an error.
func (m *Manager) cleanupExploreTempForJob(jobID int64) {
	if m.chunkManager == nil {
		return
	}
	exploreBaseDir := m.exploreDirForChunkManager(exploreTempDirForJob(jobID))
	explorePrefix := exploreBaseDir + "/"
	// Derive from m.ctx so shutdown cancels in-flight cleanup instead of
	// blocking Stop() on a slow object-store call.
	ctx, cancel := context.WithTimeout(m.ctx, 30*time.Second)
	defer cancel()

	if err := m.chunkManager.RemoveWithPrefix(ctx, explorePrefix); err != nil {
		mlog.Warn(m.ctx, "failed to remove explore temp prefix",
			mlog.FieldJobID(jobID),
			mlog.String("dir", explorePrefix),
			mlog.Err(err))
	}
	if err := m.chunkManager.Remove(ctx, exploreBaseDir); err != nil {
		mlog.Warn(m.ctx, "failed to remove explore temp root",
			mlog.FieldJobID(jobID),
			mlog.String("dir", exploreBaseDir),
			mlog.Err(err))
	}
}

// applyFinishedJobSegments validates durable task results against the published
// ownership plan, aggregates them, and applies the complete result as one
// job-level metadata mutation.
// An owned baseline segment absent from both kept and updated results is treated
// as removed, but a task may classify only the baseline segments it owns.
func (m *Manager) applyFinishedJobSegments(ctx context.Context, job *datapb.ExternalCollectionRefreshJob) error {
	if m.mt != nil && job.GetFrozenRefreshPhase() != phasePreparing {
		if g := m.mt.ProducerChangeGroup(model.SegmentChangeSourceExternalRefresh, job.GetJobId(), ""); g != nil {
			if g.State == model.SegmentChangeStateCommitted {
				m.mt.RecomputeDataView(ctx, job.GetCollectionId())
				return nil
			}
			if g.IsTerminal() {
				return m.mt.RequirePublishedChange(ctx, g)
			}
			return nil // A durable job wait marker drives publication later.
		}
	}
	tasks, err := m.refreshMeta.GetCommittedTaskResultsByJobID(job.GetJobId())
	if err != nil {
		return err
	}
	if len(tasks) == 0 {
		return merr.WrapErrServiceInternalMsg("job %d has no tasks to apply", job.GetJobId())
	}

	// Reconstruct the immutable refresh baseline and its exclusive task owners
	// from persisted metadata instead of the collection's current segment set.
	ownerBySegment := make(map[int64]int64)
	baselineSegmentIDs := make([]int64, 0)
	for _, task := range tasks {
		if !isSupportedExternalRefreshOwnershipPlanVersion(task.GetOwnershipPlanVersion()) {
			return merr.WrapErrServiceInternalMsg(
				"job %d contains external refresh task %d with unsupported ownership plan version %d; retry refresh",
				job.GetJobId(),
				task.GetTaskId(),
				task.GetOwnershipPlanVersion(),
			)
		}
		for _, segmentID := range task.GetOwnedSegmentIds() {
			if segmentID <= 0 {
				return merr.WrapErrServiceInternalMsg("task %d owns invalid segment ID %d", task.GetTaskId(), segmentID)
			}
			if ownerTaskID, ok := ownerBySegment[segmentID]; ok {
				return merr.WrapErrServiceInternalMsg(
					"segment %d is owned by both external refresh tasks %d and %d",
					segmentID,
					ownerTaskID,
					task.GetTaskId(),
				)
			}
			ownerBySegment[segmentID] = task.GetTaskId()
			baselineSegmentIDs = append(baselineSegmentIDs, segmentID)
		}
	}
	// Validate that every baseline classification came from its owner task while
	// allowing newly allocated segment IDs that are outside the baseline.
	keptSet := make(map[int64]struct{})
	updatedSet := make(map[int64]struct{})
	classifiedBaselineCount := 0
	patchedSegmentCount := 0
	createdSegmentCount := 0
	keptSegments := make([]int64, 0)
	updatedSegments := make([]*datapb.SegmentInfo, 0)
	baseManifests := make(map[int64]string)
	for _, task := range tasks {
		for segID, manifestPath := range task.GetOwnedSegmentBaseManifests() {
			baseManifests[segID] = manifestPath
		}
		if task.GetState() != indexpb.JobState_JobStateFinished {
			return merr.WrapErrServiceInternalMsg("job %d has non-finished task %d in state %s",
				job.GetJobId(), task.GetTaskId(), task.GetState().String())
		}
		if !task.GetResultReady() {
			return merr.WrapErrServiceInternalMsg("job %d has finished task %d without persisted refresh result; please retry refresh",
				job.GetJobId(), task.GetTaskId())
		}
		for _, segmentID := range task.GetKeptSegments() {
			ownerTaskID, ok := ownerBySegment[segmentID]
			if !ok || ownerTaskID != task.GetTaskId() {
				return merr.WrapErrServiceInternalMsg(
					"task %d returned kept segment %d owned by task %d",
					task.GetTaskId(),
					segmentID,
					ownerTaskID,
				)
			}
			if _, ok := keptSet[segmentID]; ok {
				return merr.WrapErrServiceInternalMsg("job %d has duplicate kept segment %d from task %d",
					job.GetJobId(), segmentID, task.GetTaskId())
			}
			keptSet[segmentID] = struct{}{}
			classifiedBaselineCount++
			keptSegments = append(keptSegments, segmentID)
		}
		for _, segment := range task.GetUpdatedSegments() {
			if segment == nil {
				continue
			}
			if _, ok := updatedSet[segment.GetID()]; ok {
				return merr.WrapErrServiceInternalMsg("job %d has duplicate updated segment %d from task %d",
					job.GetJobId(), segment.GetID(), task.GetTaskId())
			}
			if ownerTaskID, ok := ownerBySegment[segment.GetID()]; ok {
				if ownerTaskID != task.GetTaskId() {
					return merr.WrapErrServiceInternalMsg(
						"task %d returned updated segment %d owned by task %d",
						task.GetTaskId(),
						segment.GetID(),
						ownerTaskID,
					)
				}
				if _, kept := keptSet[segment.GetID()]; kept {
					return merr.WrapErrServiceInternalMsg("segment %d cannot be both kept and updated", segment.GetID())
				}
				classifiedBaselineCount++
				patchedSegmentCount++
			} else {
				createdSegmentCount++
			}
			updatedSet[segment.GetID()] = struct{}{}
			updatedSegments = append(updatedSegments, segment)
		}
	}

	// Task results carry physical row counts for every patched or newly created
	// segment. Unchanged segments are represented only by ID, so read their
	// baseline row counts from one metadata snapshot before applying the job.
	baselineRowsBySegment := make(map[int64]int64, len(baselineSegmentIDs))
	var baselineRows int64
	if m.mt != nil {
		baselineSegments := getExternalRefreshSegmentSnapshots(m.mt, baselineSegmentIDs)
		for idx, segment := range baselineSegments {
			if segment == nil {
				continue
			}
			rows := segment.GetNumOfRows()
			baselineRowsBySegment[baselineSegmentIDs[idx]] = rows
			baselineRows += rows
		}
	}
	var refreshedRows int64
	for _, segmentID := range keptSegments {
		refreshedRows += baselineRowsBySegment[segmentID]
	}
	for _, segment := range updatedSegments {
		refreshedRows += segment.GetNumOfRows()
	}

	mlog.Info(ctx, "aggregated ownership-scoped external refresh results",
		mlog.FieldJobID(job.GetJobId()),
		mlog.FieldCollectionID(job.GetCollectionId()),
		mlog.Int("numTasks", len(tasks)),
		mlog.Int("baselineSegments", len(baselineSegmentIDs)),
		mlog.Int("keptSegments", len(keptSegments)),
		mlog.Int("updatedSegments", len(updatedSegments)),
		mlog.Int("patchedSegments", patchedSegmentCount),
		mlog.Int("createdSegments", createdSegmentCount),
		mlog.Int("removedSegments", len(baselineSegmentIDs)-classifiedBaselineCount),
		mlog.Int("finalSegments", len(keptSegments)+len(updatedSegments)),
		mlog.Int64("baselineRows", baselineRows),
		mlog.Int64("refreshedRows", refreshedRows),
		mlog.Int64("rowDelta", refreshedRows-baselineRows))

	// Intentionally allow the collection schema to advance while tasks are
	// running. For the current additive-only scope, an older-schema refresh can
	// be applied; it may miss newly added external columns, and the next refresh
	// self-heals them. Segment-level validation still rejects schema-version
	// rollback, but drop, rename, or type changes need a schema gate or lock
	// before they are supported.
	if err := applyExternalRefreshSegments(
		ctx,
		m.mt,
		job.GetCollectionId(),
		job.GetJobId(),
		baselineSegmentIDs,
		keptSegments,
		updatedSegments,
		baseManifests,
		job.GetTransformStartAfterTimeticks(),
		job.GetFrozenRefreshPhase() == phasePreparing,
		mlog.FieldJobID(job.GetJobId()),
	); err != nil {
		return err
	}
	// A stats task reads the external source/spec at dispatch. While this
	// refresh's are still being published, wait for that publish:
	// watchCollectionAlters notifies the whole collection.
	if job.GetFrozenRefreshPhase() != phasePreparing && externalRefreshSchemaVisible(m.mt, job) {
		for _, segment := range updatedSegments {
			meta.NotifySegmentStatsBuild(segment.GetID())
		}
	}
	return nil
}

// publishRefreshJob retries independently of segment application. A temporary
// schema or handoff failure must not make committed data a terminal failed job.
func (m *Manager) publishRefreshJob(ctx context.Context, job *datapb.ExternalCollectionRefreshJob) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	m.handleJobFinished(ctx, job)
	if !m.checker.refreshedSchemaVisible(job) {
		if m.collectionGetter != nil {
			coll, err := m.collectionGetter(ctx, job.GetCollectionId())
			if errors.Is(err, merr.ErrCollectionNotFound) || (err == nil && !coll.IsCreated()) {
				return merr.WrapErrCollectionNotFound(job.GetCollectionId())
			}
		}
		return merr.WrapErrServiceNotReadyMsg("external refresh schema is not published")
	}
	if g := m.mt.ProducerChangeGroup(model.SegmentChangeSourceExternalRefresh, job.GetJobId(), ""); g != nil {
		if err := m.mt.RequirePublishedChange(ctx, g); err != nil {
			return err
		}
	}
	r := resource.Resource()
	if r == nil {
		return merr.WrapErrServiceNotReadyMsg("QueryView coordinator is not initialized")
	}
	return r.Refresh(ctx, job.GetCollectionId())
}

// wrapTask builds a scheduler-facing task wrapper around a persisted proto
// task, wiring the processFinishedJob callback so terminal transitions wake
// the checker for that job. Single source of truth for task wiring;
// used by both createTasksForJob (initial submission) and the inspector
// (reload/re-enqueue paths).
func (m *Manager) wrapTask(t *datapb.ExternalCollectionRefreshTask) *refreshExternalCollectionTask {
	taskWrapper := newRefreshExternalCollectionTask(t, m.refreshMeta, m.mt, m.allocator)
	taskWrapper.processFinishedJob = m.checker.requestJobProcessing
	return taskWrapper
}

// Start begins all internal component loops (inspector and checker).
// This should be called once during DataCoord startup.
func (m *Manager) Start() {
	// Start inspector loop
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.inspector.run()
	}()

	// Start checker loop
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.checker.run()
	}()
}

// Stop gracefully shuts down all internal components.
// Safe to call multiple times (uses sync.Once internally).
func (m *Manager) Stop() {
	m.closeOnce.Do(func() {
		close(m.closeChan)
	})
	m.wg.Wait()
}

// handleJobFinished publishes the refreshed external source/spec for a job
// whose segments are applied. It runs on the checker goroutine, both for jobs
// the task path requested and from the periodic checker tick. The
// notifiedJobs dedup map below admits at most ONE schemaUpdater call in
// flight per jobID, and none at all once one has delivered: a later call
// sees the jobID already present and short-circuits. The source/spec
// equality check is a cheap
// secondary guard (e.g., for jobs that finished with the same schema as the
// current collection).
//
// "Applied", not "Finished", is the trigger: ensureJobFinishedNotified fires
// this for a job that is Finished, and also for one still in the index wait
// or one that outran the job timeout while waiting - both have committed
// their segments, so the publish is due either way.
//
// "Owed" is about which jobs reach here; whether the publish actually lands
// is the dedup key's own business, and the key is a lock before it is a
// receipt - see the block below. A call that fails releases it, so a
// transient RootCoord or WAL failure retries on the next checker tick instead
// of reading as published for the rest of this DataCoord lifetime.
func (m *Manager) handleJobFinished(ctx context.Context, job *datapb.ExternalCollectionRefreshJob) {
	if m.schemaUpdater == nil {
		return
	}

	// Exactly-once dedup across the requested and periodic passes.
	m.notifiedMu.Lock()
	if _, already := m.notifiedJobs[job.GetJobId()]; already {
		m.notifiedMu.Unlock()
		return
	}
	m.notifiedJobs[job.GetJobId()] = false
	mapSize := len(m.notifiedJobs)
	m.notifiedMu.Unlock()
	if mapSize > 1000 {
		mlog.Warn(ctx, "notifiedJobs dedup map is large, GC may be lagging",
			mlog.Int("size", mapSize))
	}

	// The key is an in-flight lock first and a delivered marker second. It is
	// claimed above so a concurrent caller cannot broadcast the same schema
	// twice, and released below unless this call actually delivered - a
	// transient RootCoord or WAL failure must not read as "published" for the
	// rest of this DataCoord lifetime, since the only other removal is
	// forgetJob at GC.
	//
	// Releasing on failure cannot reopen the duplicate-broadcast window it
	// guards: the release happens after this call is done, so no other caller
	// is ever in flight at the same time. What it buys is a retry on the next
	// checker tick - and with the index wait that retry is load-bearing, not
	// cosmetic. nudgeIndexBuilds holds the build acceleration until the
	// refreshed source/spec are visible in collection meta, so a publish that
	// failed once and never retried would suppress the nudge for the whole
	// wait and leave the refresh to run out its timeout.
	published := false
	defer func() {
		m.notifiedMu.Lock()
		if !published {
			delete(m.notifiedJobs, job.GetJobId())
		} else {
			m.notifiedJobs[job.GetJobId()] = true
		}
		m.notifiedMu.Unlock()
	}()

	// Reclaim the per-job explore temp dir now that all datanode tasks have
	// finished consuming the manifest. Deduped on its own key, so a job that
	// reached here after handleJobFailed already reclaimed it does not repeat
	// the object-store round trip.
	defer m.cleanupExploreTempOnce(job.GetJobId())

	if latest, _ := m.refreshMeta.latestApplied(job.GetCollectionId()); latest != nil && job.GetJobId() < latest.GetJobId() {
		mlog.Info(ctx, "skipping schema update for superseded external refresh job",
			mlog.FieldCollectionID(job.GetCollectionId()), mlog.FieldJobID(job.GetJobId()),
			mlog.Int64("latestAppliedJobID", latest.GetJobId()))
		published = true
		return
	}

	// Get current collection info
	collection, err := m.collectionGetter(ctx, job.GetCollectionId())
	if job.GetState() == indexpb.JobState_JobStateFinished && errors.Is(err, merr.ErrCollectionNotFound) {
		// Completed jobs survive collection deletion and coordinator restart.
		// There is no schema left to publish; retain dedup until job GC.
		published = true
		return
	}
	if err != nil || collection == nil {
		mlog.Warn(ctx, "failed to get collection for schema update after refresh, will retry on the next check",
			mlog.FieldJobID(job.GetJobId()),
			mlog.FieldCollectionID(job.GetCollectionId()),
			mlog.Err(err))
		return
	}

	// Check if external_source or external_spec changed
	currentSource := collection.Schema.GetExternalSource()
	currentSpec := collection.Schema.GetExternalSpec()
	newSource := job.GetExternalSource()
	newSpec := job.GetExternalSpec()

	if currentSource == newSource && currentSpec == newSpec {
		// Nothing to deliver - the collection already describes this refresh.
		// That is a delivered publish, so keep the key. The source/spec is already
		// visible, so the applied segments can be indexed now; otherwise
		// watchCollectionAlters enqueues them when the publish lands.
		published = true
		meta.NotifyCollectionIndexBuild(m.notifyIndexChan, job.GetCollectionId())
		return
	}

	mlog.Info(ctx, "updating collection schema after refresh",
		mlog.FieldJobID(job.GetJobId()),
		mlog.FieldCollectionID(job.GetCollectionId()),
		mlog.String("oldSource", currentSource),
		mlog.String("newSource", newSource),
		mlog.String("oldSpec", externalspec.RedactExternalSpecForLog(currentSpec)),
		mlog.String("newSpec", externalspec.RedactExternalSpecForLog(newSpec)))

	if err := m.schemaUpdater(ctx, job.GetCollectionId(), newSource, newSpec); err != nil {
		mlog.Warn(ctx, "failed to update external schema after refresh, will retry on the next check",
			mlog.FieldJobID(job.GetJobId()),
			mlog.FieldCollectionID(job.GetCollectionId()),
			mlog.Err(err))
		return
	}
	published = true
}

// ============================================================================
// Job APIs
// ============================================================================

// SubmitRefreshJobWithID creates a refresh job with a pre-allocated job ID (from WAL).
// This ensures idempotency - if the job already exists, it returns without error.
// Only one active refresh job is allowed per collection at a time. If there's already
// an active job, submission will fail with an error.
// This method is called from the WAL callback to ensure distributed consistency.
//
// Two-phase submission:
//
//  1. Phase A (synchronous, this method): validate collection, dedup against
//     active jobs, and persist the Job record in Init state. No S3 I/O, no
//     task creation. The caller (WAL ack callback) is unblocked the moment
//     the meta write returns.
//  2. Phase B (asynchronous, ensureTasksForInitJob): explore the external
//     source, split files into task chunks, persist tasks, and enqueue them.
//     Kicked off from this method via a background goroutine AND retried by
//     the checker tick if the first attempt fails. The `tryTimeoutJob` path
//     acts as the final safety net — a job that never advances past Init
//     eventually transitions to Failed("timeout") after
//     ExternalCollectionJobTimeout.
//
// Why two phases: the ack callback runs inside the broadcaster's per-broadcast
// processing loop (see ackCallbackScheduler.callMessageAckCallbackUntilDone).
// A slow or flaky S3 LIST on a bucket with thousands of files would block
// the broadcast task for seconds-to-minutes and trip the scheduler's infinite
// backoff retry, compounding WAL stalls. Moving the I/O off the ack path
// keeps the broadcaster responsive and isolates object-store latency to a
// bounded background retry.
func (m *Manager) SubmitRefreshJobWithID(
	ctx context.Context,
	jobID int64,
	collectionID int64,
	collectionName string,
	externalSource, externalSpec string,
	starts ...map[string]uint64,
) (int64, error) {
	log := mlog.With(
		mlog.FieldJobID(jobID),
		mlog.FieldCollectionID(collectionID),
		mlog.FieldCollectionName(collectionName))

	// Idempotency: if job already exists, return. TOCTOU between this check and AddJob
	// is mitigated by WAL idempotency (same JobID on retry) and per-collection lock in AddJob.
	existingJob := m.refreshMeta.GetJob(jobID)
	if existingJob != nil {
		log.Info(ctx, "job already exists, skip creating")
		// Retry Phase B in case the prior submission failed to create tasks
		// and left the job stuck in Init. ensureTasksForInitJob dedups
		// concurrent invocations internally.
		m.ensureTasksForInitJob(jobID)
		return jobID, nil
	}

	// Get collection info to validate it's an external collection. A
	// Dropping collection gets no new refresh job.
	collection, err := m.collectionGetter(ctx, collectionID)
	if err != nil || !collection.IsCreated() {
		log.Warn(ctx, "collection not found", mlog.Err(err))
		return 0, merr.WrapErrCollectionNotFound(collectionID)
	}

	// Validate it's an external collection
	if !typeutil.IsExternalCollection(collection.Schema) {
		log.Warn(ctx, "not an external collection")
		return 0, merr.WrapErrCollectionIllegalSchema(collectionName, "not an external collection")
	}

	// Use provided source/spec or fall back to collection's current values
	if externalSource == "" {
		externalSource = collection.Schema.GetExternalSource()
	}
	if externalSpec == "" {
		externalSpec = collection.Schema.GetExternalSpec()
	}

	// Check if there's already an active job for this collection
	// Only one active refresh job is allowed at a time
	activeJob := m.refreshMeta.GetActiveJobByCollectionID(collectionID)
	if activeJob != nil {
		log.Warn(ctx, "refresh job already in progress",
			mlog.Int64("existingJobID", activeJob.GetJobId()),
			mlog.String("existingJobState", activeJob.GetState().String()))
		return 0, merr.WrapErrTaskDuplicate("refresh_external_collection", fmt.Sprintf("refresh job %d is already in progress for collection %s, please wait for it to complete or cancel it first",
			activeJob.GetJobId(), collectionName))
	}

	startTime := time.Now().UnixMilli()

	// Phase A: persist the job record in Init state. No explore, no tasks.
	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          jobID,
		CollectionId:   collectionID,
		CollectionName: collectionName,
		ExternalSource: externalSource,
		ExternalSpec:   externalSpec,
		State:          indexpb.JobState_JobStateInit,
		StartTime:      startTime,
		Progress:       0,
		TaskIds:        []int64{},
	}

	if len(starts) != 0 {
		job.TransformStartAfterTimeticks = maps.Clone(starts[0])
	}
	if err := m.refreshMeta.AddJob(job); err != nil {
		log.Warn(ctx, "failed to add job to meta", mlog.Err(err))
		return 0, err
	}

	log.Info(ctx, "external collection refresh job accepted (Init), task creation deferred to async phase",
		mlog.String("externalSource", externalSource))

	// Phase B: kick off async task creation so this call returns immediately.
	// The checker tick drives the same path as a retry safety net, and
	// tryTimeoutJob is the terminal bound if task creation never succeeds.
	m.ensureTasksForInitJob(jobID)

	return jobID, nil
}

// ensureTasksForInitJob drives the asynchronous Phase B of job submission
// for a job that was created in Init state by Phase A. It is safe to call
// from multiple paths concurrently — the SubmitRefreshJobWithID eager path
// after AddJob, and the checker tick that re-triggers Init-stuck jobs.
// initJobsInFlight dedups concurrent invocations so at most one explore +
// task split runs per jobID at any moment.
//
// All work runs in a background goroutine tracked by the manager's wait
// group so Stop() waits for in-flight explores to finish (or the derived
// context to cancel). Errors are logged but not returned: the checker tick
// will retry on the next cycle, and tryTimeoutJob is the final safety net.
func (m *Manager) ensureTasksForInitJob(jobID int64) {
	m.initMu.Lock()
	if _, running := m.initJobsInFlight[jobID]; running {
		m.initMu.Unlock()
		return
	}
	// Snapshot job state under the same lock so we can cheaply short-circuit
	// non-Init / already-has-tasks cases without spawning a goroutine.
	job := m.refreshMeta.GetJob(jobID)
	if job == nil ||
		job.GetState() != indexpb.JobState_JobStateInit ||
		len(job.GetTaskIds()) > 0 {
		m.initMu.Unlock()
		return
	}
	m.initJobsInFlight[jobID] = struct{}{}
	m.initMu.Unlock()

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		defer func() {
			m.initMu.Lock()
			delete(m.initJobsInFlight, jobID)
			m.initMu.Unlock()
		}()

		// Derive from m.ctx so Stop() can unblock a slow object-store call.
		// Bound to ExternalCollectionJobTimeout so a wedged explore cannot
		// hold goroutine resources indefinitely; the checker tick will
		// retry on the next cycle if this attempt returns early.
		timeout := Params.DataCoordCfg.ExternalCollectionJobTimeout.GetAsDuration(time.Second)
		ctx, cancel := context.WithTimeout(m.ctx, timeout)
		defer cancel()

		log := mlog.With(mlog.FieldJobID(jobID))

		// Re-read under goroutine to catch race where state changed between
		// the cheap pre-check above and actual work start.
		freshJob := m.refreshMeta.GetJob(jobID)
		if freshJob == nil {
			log.Info(m.ctx, "init job gone before async task creation ran")
			return
		}
		if freshJob.GetState() != indexpb.JobState_JobStateInit {
			log.Info(m.ctx, "init job no longer in Init state, skip async task creation",
				mlog.String("state", freshJob.GetState().String()))
			return
		}
		if len(freshJob.GetTaskIds()) > 0 {
			log.Info(m.ctx, "init job already has tasks, skip async task creation",
				mlog.Int("taskCount", len(freshJob.GetTaskIds())))
			return
		}

		tasks, err := m.createTasksForJob(ctx, freshJob)
		if err != nil {
			if errors.Is(err, errExternalRefreshTaskPlanNotPublishable) {
				log.Info(m.ctx, "async task creation stopped because job is no longer publishable",
					mlog.Err(err))
				return
			}
			// Non-retriable failures (empty source, zero-row source, etc.)
			// must transition the job to Failed immediately. Otherwise the
			// checker tick keeps re-running the same explore that will fail
			// the same way forever, giving operators no signal to act on.
			var perm *nonRetriableJobError
			if errors.As(err, &perm) {
				log.Warn(m.ctx, "non-retriable error in task creation, marking job failed",
					mlog.Err(err))
				if _, uerr := m.refreshMeta.UpdateJobState(jobID,
					indexpb.JobState_JobStateFailed, perm.Error()); uerr != nil {
					log.Warn(m.ctx, "failed to mark job failed", mlog.Err(uerr))
				}
				return
			}
			// Transient failures (e.g. S3 blip) — leave in Init so the
			// checker tick / WAL redelivery path retries. tryTimeoutJob
			// bounds how long a stuck job can linger.
			log.Warn(m.ctx, "async task creation failed, will retry on next checker tick",
				mlog.Err(err))
			return
		}

		// Enqueue all created tasks for scheduling.
		for _, t := range tasks {
			m.scheduler.Enqueue(t)
		}
		log.Info(m.ctx, "async task creation completed",
			mlog.Int("taskCount", len(tasks)))
	}()
}

// createTasksForJob creates task(s) for a job and persists them to meta.
// Returns the created tasks for subsequent scheduling.
//
// Task ranges use ExternalCollectionFilesPerTask as a target, but ownership
// closure may make a protected range larger. Each task carries the manifest
// produced by this planning attempt plus a [FileIndexBegin, FileIndexEnd)
// slice. All tasks in the plan share that manifest; if publication fails, a
// later planning retry may run Explore again and produce another manifest.
func (m *Manager) createTasksForJob(
	ctx context.Context,
	job *datapb.ExternalCollectionRefreshJob,
) ([]*refreshExternalCollectionTask, error) {
	log := mlog.With(mlog.FieldJobID(job.GetJobId()), mlog.FieldCollectionID(job.GetCollectionId()))

	// Explore once for this planning attempt to get the full file list and
	// manifest path. The manifest is written to shared storage so all DataNodes
	// in the resulting plan can read their assigned ranges.
	allFiles, manifestPath, err := m.exploreExternalFiles(ctx, job)
	if err != nil {
		if errors.Is(err, merr.ErrDataIntegrity) || errors.Is(err, merr.ErrOperationNotSupported) {
			// Include only the object path: source URLs can carry credentials
			// in user info or query parameters, which must not enter job reasons.
			objectPath := "<invalid>"
			if sourceURL, parseErr := url.Parse(job.GetExternalSource()); parseErr == nil {
				objectPath = sourceURL.EscapedPath()
			}
			return nil, newNonRetriableJobError(
				"cannot explore external collection %d, object=%q: %s",
				job.GetCollectionId(), objectPath, err.Error())
		}
		// Hard explore failures are terminal for this job: the source is
		// unreachable, denied, malformed, absent, or its snapshot metadata
		// is incompatible with the requested external format. Surface them
		// as non-retriable so the user gets a clear RefreshFailed signal
		// and can re-issue refresh after fixing the source. Pure
		// in-process errors (ctx cancel, etcd unavailable, etc.) keep the
		// existing transient path so a real outage still gets retried.
		if merr.GetErrorType(err) == merr.InputError ||
			errors.Is(err, errMilvusTableRefreshSchemaInvalid) ||
			errors.Is(err, packed.ErrLoonTransient) ||
			errors.Is(err, packed.ErrLoonPermanent) ||
			packed.IsMilvusTableStorageV2ManifestListMissing(err) {
			return nil, newNonRetriableJobError("explore external files failed: %v", err)
		}
		return nil, merr.WrapErrServiceInternalErr(err, "failed to explore external files")
	}
	spec, err := externalspec.ParseExternalSpec(job.GetExternalSpec())
	if err != nil {
		return nil, err
	}
	if len(allFiles) == 0 {
		return nil, newNonRetriableJobError("no files found in external source: %s", job.GetExternalSource())
	}
	// NOTE: zero-total-rows cannot be detected here. PlainFormat::explore
	// hardcodes start_index/end_index to -1 as sentinels and never reads
	// parquet metadata, so FileInfo.NumRows carries -1, not a real row count.
	// The real guard lives at datanode's balanceFragmentsToSegments, where
	// fragment RowCount is populated from manifest (endRow - startRow).
	log.Info(ctx, "explored external files for task splitting",
		mlog.Int("totalFiles", len(allFiles)),
		mlog.String("manifestPath", manifestPath))

	currentSegments := m.mt.SelectSegments(
		ctx,
		meta.CollectionFilter(job.GetCollectionId()),
		meta.SegmentFilterFunc(func(s *meta.SegmentInfo) bool { return meta.IsSegmentHealthy(s) && !meta.IsFrozenRefreshCandidate(s) }),
	)
	baselineSegments := make([]*datapb.SegmentInfo, 0, len(currentSegments))
	baselineManifestSegments := 0
	for _, segment := range currentSegments {
		baselineSegments = append(baselineSegments, segment.SegmentInfo)
		if segment.GetManifestPath() != "" {
			baselineManifestSegments++
		}
	}

	baselineFormat := spec.Format
	var baselineColumns []string
	if len(baselineSegments) > 0 {
		collection := m.mt.GetCollection(job.GetCollectionId())
		if collection == nil {
			return nil, merr.WrapErrCollectionNotFound(job.GetCollectionId())
		}
		// A refresh may replace source/spec; baseline manifests still belong
		// to the collection's current format until the job finishes.
		baselineSpec, err := externalspec.ParseExternalSpec(collection.Schema.GetExternalSpec())
		if err != nil {
			return nil, merr.Wrap(err, "parse external refresh baseline spec")
		}
		baselineFormat = baselineSpec.Format
		if baselineFormat == externalspec.FormatPaimonTable {
			// Function outputs use separate, non-Paimon column groups.
			baselineColumns = packed.GetColumnNamesFromSchema(collection.Schema)
		}
	}
	manifestReadStart := time.Now()
	segmentFragments, err := packed.BuildCurrentSegmentFragmentsConcurrently(
		ctx,
		baselineSegments,
		meta.CreateStorageConfig(),
		baselineColumns,
		externalRefreshManifestReadConcurrency,
	)
	if err != nil {
		return nil, merr.Wrap(err, "read external refresh baseline manifests")
	}
	log.Info(ctx, "read external refresh baseline manifests",
		mlog.Int("baselineSegments", len(baselineSegments)),
		mlog.Int("manifestSegments", baselineManifestSegments),
		mlog.Int("maxConcurrency", externalRefreshManifestReadConcurrency),
		mlog.Duration("duration", time.Since(manifestReadStart)))

	filesPerTask := paramtable.Get().DataCoordCfg.ExternalCollectionFilesPerTask.GetAsInt64()
	taskPlans, ownershipSummary, err := planExternalRefreshOwnership(
		spec.Format,
		baselineFormat,
		allFiles,
		segmentFragments,
		filesPerTask,
	)
	if err != nil {
		return nil, err
	}

	log.Info(ctx, "splitting refresh job into tasks",
		mlog.Int("totalFiles", len(allFiles)),
		mlog.Int64("filesPerTask", filesPerTask),
		mlog.Int("baselineSegments", len(baselineSegments)),
		mlog.Int("baseNumTasks", ownershipSummary.BaseTaskCount),
		mlog.Int("numTasks", ownershipSummary.FinalTaskCount),
		mlog.Int("closureRemovedBoundaries", ownershipSummary.ClosureRemovedBoundaries),
		mlog.Int("maxTaskFiles", ownershipSummary.MaxTaskFiles),
		mlog.Int("maxOwnedSegments", ownershipSummary.MaxOwnedSegments),
		mlog.Int("tasksWithoutOwnedSegments", ownershipSummary.TasksWithoutOwnedSegments),
		mlog.Int("baselineFilePaths", ownershipSummary.BaselineFilePaths),
		mlog.Int("addedFilePaths", ownershipSummary.AddedFilePaths),
		mlog.Int("removedFilePaths", ownershipSummary.RemovedFilePaths),
		mlog.Int("unchangedFilePaths", ownershipSummary.UnchangedFilePaths))

	// Allocate IDs and build every task first (ID allocation order preserved),
	// then persist all task saves plus the job's updated TaskIds as a single
	// composite catalog write - the job written last as the commit marker - so
	// a partial failure can no longer desync the job's TaskIds from the
	// persisted task set. In-memory bookkeeping is applied only after that
	// write succeeds.
	rawTasks := make([]*datapb.ExternalCollectionRefreshTask, 0, len(taskPlans))
	for _, plan := range taskPlans {
		taskID, err := m.allocator.AllocID(ctx)
		if err != nil {
			log.Warn(ctx, "failed to allocate task ID", mlog.Err(err))
			return nil, err
		}

		task := &datapb.ExternalCollectionRefreshTask{
			TaskId:               taskID,
			JobId:                job.GetJobId(),
			CollectionId:         job.GetCollectionId(),
			Version:              0,
			NodeId:               0,
			State:                indexpb.JobState_JobStateInit,
			ExternalSource:       job.GetExternalSource(),
			ExternalSpec:         job.GetExternalSpec(),
			Progress:             0,
			ExploreManifestPath:  manifestPath,
			FileIndexBegin:       plan.FileIndexBegin,
			FileIndexEnd:         plan.FileIndexEnd,
			OwnershipPlanVersion: externalRefreshOwnershipPlanVersion,
			OwnedSegmentIds:      append([]int64(nil), plan.OwnedSegmentIDs...),
		}
		log.Debug(ctx, "planned external refresh task",
			mlog.FieldTaskID(taskID),
			mlog.Int64("fileIndexBegin", plan.FileIndexBegin),
			mlog.Int64("fileIndexEnd", plan.FileIndexEnd),
			mlog.Int64("fileCount", plan.FileIndexEnd-plan.FileIndexBegin),
			mlog.Int("ownedSegments", len(plan.OwnedSegmentIDs)))
		rawTasks = append(rawTasks, task)
	}

	if err = m.refreshMeta.AddTasksToJob(job.GetJobId(), rawTasks); err != nil {
		if errors.Is(err, errExternalRefreshTaskPlanNotPublishable) {
			latestJob := m.refreshMeta.GetJob(job.GetJobId())
			if latestJob == nil ||
				latestJob.GetState() == indexpb.JobState_JobStateFinished ||
				latestJob.GetState() == indexpb.JobState_JobStateFailed {
				// A terminal transition may have cleaned the job directory while
				// Explore was still writing. Re-run the idempotent cleanup after the
				// definitive pre-write rejection to remove any late manifest.
				m.cleanupExploreTempForJob(job.GetJobId())
			}
		}
		log.Warn(ctx, "failed to add tasks to job", mlog.Err(err))
		return nil, err
	}

	tasks := make([]*refreshExternalCollectionTask, 0, len(rawTasks))
	for _, task := range rawTasks {
		tasks = append(tasks, m.wrapTask(task))
	}

	log.Info(ctx, "tasks created for job",
		mlog.Int("numTasks", len(tasks)),
		mlog.FieldJobID(job.GetJobId()))

	return tasks, nil
}

func normalizeRefreshJobProgress(job *datapb.ExternalCollectionRefreshJob, state indexpb.JobState, progress int64) {
	if state == indexpb.JobState_JobStateNone {
		return
	}

	switch job.GetState() {
	case indexpb.JobState_JobStateFinished, indexpb.JobState_JobStateFailed:
		return
	}

	if state == indexpb.JobState_JobStateFailed {
		// The checker publishes State, FailReason and EndTime together. Keep
		// the job snapshot until that write succeeds so clients cannot observe
		// a terminal failure without its details and stop polling too early.
		return
	}

	if state == indexpb.JobState_JobStateFinished {
		job.State = indexpb.JobState_JobStateInProgress
		// A job in the index wait has every task Finished, so the task
		// aggregate is a flat 100 and says nothing about the wait. Its
		// persisted progress is the indexed fraction - the only signal there
		// is - so prefer it. Keyed on the wait marker, not on the value: below
		// the wait, the persisted number is just the last ingest progress and
		// the brief pre-transition window must still read "as good as done".
		if job.GetIndexWaitStartedTime() != 0 {
			progress = job.GetProgress()
		}
		if progress > 99 {
			progress = 99
		}
		job.Progress = progress
		return
	}

	job.State = state
	job.Progress = progress
}

// GetJobProgress returns the job info for the given job_id
func (m *Manager) GetJobProgress(ctx context.Context, jobID int64) (*datapb.ExternalCollectionRefreshJob, error) {
	job := m.refreshMeta.GetJob(jobID)
	if job == nil {
		return nil, merr.WrapErrParameterInvalidMsg("refresh job %d not found", jobID)
	}

	// Aggregate state and progress from tasks
	state, progress, err := m.refreshMeta.AggregateJobStateFromTasks(jobID)
	if err != nil {
		return nil, err
	}
	normalizeRefreshJobProgress(job, state, progress)
	return job, nil
}

// ListJobs returns jobs for the given collection, sorted by start_time descending.
// A zero collectionID lists jobs for all external collections.
func (m *Manager) ListJobs(ctx context.Context, collectionID int64) ([]*datapb.ExternalCollectionRefreshJob, error) {
	var jobs []*datapb.ExternalCollectionRefreshJob
	if collectionID == 0 {
		jobs = m.refreshMeta.ListAllJobs()
	} else {
		jobs = m.refreshMeta.ListJobsByCollectionID(collectionID)
	}

	result := make([]*datapb.ExternalCollectionRefreshJob, 0, len(jobs))
	for _, job := range jobs {
		// Aggregate state and progress from tasks
		state, progress, err := m.refreshMeta.AggregateJobStateFromTasks(job.GetJobId())
		if err != nil {
			return nil, err
		}
		normalizeRefreshJobProgress(job, state, progress)
		result = append(result, job)
	}

	return result, nil
}

// GetActiveJobByCollectionID delegates to the meta layer. The underlying meta
// query takes the per-collection job lock, so concurrent AddJob calls observe
// a consistent view.
func (m *Manager) GetActiveJobByCollectionID(collectionID int64) *datapb.ExternalCollectionRefreshJob {
	return m.refreshMeta.GetActiveJobByCollectionID(collectionID)
}

func (m *Manager) canGCJob(job *datapb.ExternalCollectionRefreshJob) bool {
	latest, appliedCount := m.refreshMeta.latestApplied(job.GetCollectionId())
	if latest == nil || latest.GetJobId() != job.GetJobId() {
		return true
	}
	// Dropping the winner before a superseded job would let recovery republish the old schema.
	if appliedCount > 1 {
		return false
	}
	// Read the committed collection view, the same source Freeze validates.
	collection := m.mt.GetCollection(job.GetCollectionId())
	if collection == nil {
		return true
	}
	if collection.Schema == nil {
		return false
	}
	id, pending := m.HasPendingSchemaPublish(collection.ID, collection.Schema.GetExternalSource(), collection.Schema.GetExternalSpec())
	return !pending || id != job.GetJobId()
}

// HasPendingSchemaPublish reports whether the latest applied refresh still owes
// an update to the collection's external source or spec.
func (m *Manager) HasPendingSchemaPublish(collectionID int64, currentSource, currentSpec string) (int64, bool) {
	job := m.refreshMeta.GetLatestAppliedJob(collectionID)
	if job == nil || job.GetFrozenRefreshPhase() == phaseAborting || (job.GetExternalSource() == currentSource && job.GetExternalSpec() == currentSpec) {
		return 0, false
	}
	m.notifiedMu.Lock()
	defer m.notifiedMu.Unlock()
	if m.notifiedJobs[job.GetJobId()] {
		return 0, false
	}
	return job.GetJobId(), true
}

// exploreExternalFiles runs one DataCoord-side Explore for the current planning
// attempt and returns its full file list and shared manifest path.
func (m *Manager) exploreExternalFiles(
	ctx context.Context,
	job *datapb.ExternalCollectionRefreshJob,
) ([]packed.FileInfo, string, error) {
	// Revalidate source+spec at refresh time: etcd is not a trusted boundary,
	// and validation rules may have tightened since the collection was created.
	// Empty source is legal (see typeutil.IsExternalCollection); only validate
	// when both present.
	if job.GetExternalSource() != "" {
		if err := externalspec.ValidateSourceAndSpec(job.GetExternalSource(), job.GetExternalSpec(), paramtable.Get().CommonCfg.CredentialBrokerPolicy()); err != nil {
			return nil, "", merr.Wrap(err, "external source/spec failed revalidation")
		}
	}
	spec, err := externalspec.ParseExternalSpec(job.GetExternalSpec())
	if err != nil {
		return nil, "", merr.Wrap(err, "failed to parse external spec")
	}

	collInfo := m.mt.GetCollection(job.GetCollectionId())
	if !collInfo.IsCreated() {
		return nil, "", merr.WrapErrCollectionNotFound(job.GetCollectionId())
	}
	if spec.Format == externalspec.FormatMilvusTable {
		if err := validateMilvusTableRefreshSchema(job, collInfo.Schema); err != nil {
			return nil, "", err
		}
	}

	columns := packed.GetColumnNamesFromSchema(collInfo.Schema)
	storageConfig := meta.CreateStorageConfig()
	extfs := packed.ExternalSpecContext{
		CollectionID:      job.GetCollectionId(),
		Source:            job.GetExternalSource(),
		Spec:              job.GetExternalSpec(),
		NoRawDataMode:     typeutil.IsExternalCollectionNoRawDataMode(collInfo.Schema),
		MilvusTablePKMode: packed.MilvusTablePrimaryKeyModeFromSchema(collInfo.Schema),
	}

	attemptID, err := m.allocator.AllocID(ctx)
	if err != nil {
		return nil, "", merr.Wrap(err, "allocate external refresh Explore attempt ID")
	}
	exploreBaseDir := m.exploreDirForChunkManager(exploreTempDirForAttempt(job.GetJobId(), attemptID))
	fileInfos, manifestPath, err := packed.ExploreFilesReturnManifestPath(
		columns,
		spec.Format,
		exploreBaseDir,
		job.GetExternalSource(),
		storageConfig,
		extfs,
	)
	if err != nil {
		return nil, "", merr.Wrap(err, "failed to explore files returning manifest path")
	}

	return fileInfos, manifestPath, nil
}

func validateMilvusTableRefreshSchema(job *datapb.ExternalCollectionRefreshJob, targetSchema *schemapb.CollectionSchema) error {
	metadata, err := packed.ReadMilvusTableSnapshotMetadata(
		job.GetExternalSource(),
		job.GetExternalSpec(),
		meta.CreateStorageConfig(),
		packed.ExternalSpecContext{
			CollectionID: job.GetCollectionId(),
			Source:       job.GetExternalSource(),
			Spec:         job.GetExternalSpec(),
		},
	)
	if err != nil {
		return merr.Wrap(err, "read milvus-table snapshot metadata for schema validation")
	}
	sourceSchema := metadata.GetCollection().GetSchema()
	if sourceSchema == nil {
		return merr.Wrap(errMilvusTableRefreshSchemaInvalid, "missing collection schema")
	}
	if typeutil.IsExternalCollection(sourceSchema) {
		return merr.Wrap(errMilvusTableRefreshSchemaInvalid, "source snapshot is an external collection")
	}
	if err := typeutil.ValidateMilvusTableSchemaIdentity(targetSchema, sourceSchema); err != nil {
		return merr.Wrap(errMilvusTableRefreshSchemaInvalid,
			"source schema does not match target collection schema: "+err.Error())
	}
	return nil
}
