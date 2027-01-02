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

package copysegment

import (
	"context"
	"time"

	"golang.org/x/exp/maps"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

// Copy Segment Metadata Manager
//
// This file implements the metadata management layer for copy segment jobs and tasks
// during snapshot restore operations. It provides thread-safe CRUD operations for both
// jobs (user-facing operations) and tasks (internal execution units).
//
// ARCHITECTURE:
// - CopySegmentMeta: Interface defining all metadata operations
// - Meta: Implementation with in-memory cache and persistent storage
// - copySegmentTasks: Helper struct for managing task collections
//
// DATA MODEL:
// Job: User-initiated snapshot restore operation
//   - Contains collection ID, snapshot name, state, progress
//   - Parent of multiple tasks
// Task: Internal execution unit dispatched to DataNodes
//   - Contains segment ID mappings, assigned node, state
//   - Child of one job
//
// CONCURRENCY:
// - All operations are protected by RWMutex for thread safety
// - Read operations use RLock for concurrent reads
// - Write operations use Lock for exclusive writes
//
// PERSISTENCE:
// - All changes are persisted to metastore (etcd) before updating memory
// - Memory state is restored from metastore on DataCoord restart
// - Provides crash recovery and consistency guarantees

// ===========================================================================================
// Metadata Interface
// ===========================================================================================

// CopySegmentMeta defines the interface for managing copy segment jobs and tasks.
//
// Job operations manage the lifecycle of snapshot restore operations:
//   - AddJob: Create a new copy segment job
//   - UpdateJob: Modify job state, progress, or completion time
//   - GetJob/GetJobBy: Query jobs by ID or filters
//   - CountJobBy: Count jobs matching filters (for quota enforcement)
//   - RemoveJob: Delete job from metadata (garbage collection)
//
// Task operations manage execution units dispatched to DataNodes:
//   - AddTask: Create a new copy segment task
//   - UpdateTask: Modify task state, assigned node, or completion time
//   - GetTask/GetTaskBy: Query tasks by ID or filters
//   - RemoveTask: Delete task from metadata (garbage collection)
type CopySegmentMeta interface {
	ActiveCopyCollectionIDs() []int64
	// Job operations
	AddJob(ctx context.Context, job CopySegmentJob) error
	UpdateJob(ctx context.Context, jobID int64, actions ...UpdateCopySegmentJobAction) error
	UpdateJobInState(ctx context.Context, jobID int64, expectedState datapb.CopySegmentJobState, actions ...UpdateCopySegmentJobAction) (bool, error)
	UpdateJobStateAndReleaseRef(ctx context.Context, jobID int64, actions ...UpdateCopySegmentJobAction) error
	// FailJobForDroppedCollection requires authoritative confirmation that the target is dropped.
	FailJobForDroppedCollection(ctx context.Context, jobID int64) error
	GetJob(ctx context.Context, jobID int64) CopySegmentJob
	GetJobBy(ctx context.Context, filters ...CopySegmentJobFilter) []CopySegmentJob
	CountJobBy(ctx context.Context, filters ...CopySegmentJobFilter) int
	RemoveJob(ctx context.Context, jobID int64) error

	// Task operations
	AddTask(ctx context.Context, task CopySegmentTask) error
	UpdateTask(ctx context.Context, taskID int64, actions ...UpdateCopySegmentTaskAction) error
	GetTask(ctx context.Context, taskID int64) CopySegmentTask
	GetTasksByJobID(ctx context.Context, jobID int64) []CopySegmentTask
	GetTasksByCollectionID(ctx context.Context, collectionID int64) []CopySegmentTask
	GetTaskBy(ctx context.Context, filters ...CopySegmentTaskFilter) []CopySegmentTask
	RemoveTask(ctx context.Context, taskID int64) error
}

// Snapshot the scalar admission state without cloning large restore plans.
// L0 must retain deletes while a copy may still introduce historical rows.
func (m *Meta) ActiveCopyCollectionIDs() []int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	seen := make(map[int64]bool)
	for _, job := range m.Jobs {
		if job.GetState() == datapb.CopySegmentJobState_CopySegmentJobPending || job.GetState() == datapb.CopySegmentJobState_CopySegmentJobExecuting {
			seen[job.GetCollectionId()] = true
		}
	}
	ids := make([]int64, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	return ids
}

// ===========================================================================================
// Task Collection Management
// ===========================================================================================

// copySegmentTasks manages a collection of copy segment tasks with efficient lookup.
// It maintains secondary indexes for O(1) lookup by jobID and collectionID.
type copySegmentTasks struct {
	tasks           map[int64]CopySegmentTask    // Task ID -> Task mapping (primary index)
	jobIndex        map[int64]map[int64]struct{} // Job ID -> Task IDs (secondary index)
	collectionIndex map[int64]map[int64]struct{} // Collection ID -> Task IDs (secondary index)
}

// newCopySegmentTasks creates a new empty task collection.
func NewCopySegmentTasks() *copySegmentTasks {
	return &copySegmentTasks{
		tasks:           make(map[int64]CopySegmentTask),
		jobIndex:        make(map[int64]map[int64]struct{}),
		collectionIndex: make(map[int64]map[int64]struct{}),
	}
}

// get retrieves a task by ID, returns nil if not found.
func (t *copySegmentTasks) get(taskID int64) CopySegmentTask {
	ret, ok := t.tasks[taskID]
	if !ok {
		return nil
	}
	return ret
}

// add inserts or updates a task in the collection and maintains secondary indexes.
func (t *copySegmentTasks) add(task CopySegmentTask) {
	taskID := task.GetTaskId()

	// If updating existing task, remove from old indexes first
	if oldTask, exists := t.tasks[taskID]; exists {
		t.removeFromIndexes(oldTask)
	}

	// Add to primary index
	t.tasks[taskID] = task

	// Add to secondary indexes
	t.addToIndexes(task)
}

// addToIndexes adds the task to secondary indexes (jobIndex and collectionIndex).
func (t *copySegmentTasks) addToIndexes(task CopySegmentTask) {
	taskID := task.GetTaskId()
	jobID := task.GetJobId()
	collectionID := task.GetCollectionId()

	// Add to job index
	if _, ok := t.jobIndex[jobID]; !ok {
		t.jobIndex[jobID] = make(map[int64]struct{})
	}
	t.jobIndex[jobID][taskID] = struct{}{}

	// Add to collection index
	if _, ok := t.collectionIndex[collectionID]; !ok {
		t.collectionIndex[collectionID] = make(map[int64]struct{})
	}
	t.collectionIndex[collectionID][taskID] = struct{}{}
}

// removeFromIndexes removes the task from secondary indexes.
func (t *copySegmentTasks) removeFromIndexes(task CopySegmentTask) {
	taskID := task.GetTaskId()
	jobID := task.GetJobId()
	collectionID := task.GetCollectionId()

	// Remove from job index
	if taskIDs, ok := t.jobIndex[jobID]; ok {
		delete(taskIDs, taskID)
		if len(taskIDs) == 0 {
			delete(t.jobIndex, jobID)
		}
	}

	// Remove from collection index
	if taskIDs, ok := t.collectionIndex[collectionID]; ok {
		delete(taskIDs, taskID)
		if len(taskIDs) == 0 {
			delete(t.collectionIndex, collectionID)
		}
	}
}

// remove deletes a task from the collection by ID and cleans up secondary indexes.
func (t *copySegmentTasks) remove(taskID int64) {
	if task, exists := t.tasks[taskID]; exists {
		t.removeFromIndexes(task)
		delete(t.tasks, taskID)
	}
}

// listTasks returns all tasks as a slice (unordered).
func (t *copySegmentTasks) listTasks() []CopySegmentTask {
	return maps.Values(t.tasks)
}

// getByJobID retrieves all tasks belonging to a specific job using secondary index.
// Returns nil if no tasks found for the job.
// Time complexity: O(M) where M is the number of tasks for this job.
func (t *copySegmentTasks) getByJobID(jobID int64) []CopySegmentTask {
	taskIDs, ok := t.jobIndex[jobID]
	if !ok {
		return nil
	}
	result := make([]CopySegmentTask, 0, len(taskIDs))
	for taskID := range taskIDs {
		if task, exists := t.tasks[taskID]; exists {
			result = append(result, task)
		}
	}
	return result
}

// getByCollectionID retrieves all tasks belonging to a specific collection using secondary index.
// Returns nil if no tasks found for the collection.
// Time complexity: O(M) where M is the number of tasks for this collection.
func (t *copySegmentTasks) getByCollectionID(collectionID int64) []CopySegmentTask {
	taskIDs, ok := t.collectionIndex[collectionID]
	if !ok {
		return nil
	}
	result := make([]CopySegmentTask, 0, len(taskIDs))
	for taskID := range taskIDs {
		if task, exists := t.tasks[taskID]; exists {
			result = append(result, task)
		}
	}
	return result
}

// ===========================================================================================
// Metadata Implementation
// ===========================================================================================

// Meta implements CopySegmentMeta with in-memory caching and persistent storage.
type Meta struct {
	mu           lock.RWMutex // Protects jobs and tasks maps
	ctx          context.Context
	loaderCtx    context.Context
	cancelLoads  context.CancelFunc
	preloads     *snapshotLoadQueue
	Jobs         map[int64]CopySegmentJob // Job ID -> Job mapping (in-memory cache)
	Tasks        *copySegmentTasks        // Task collection (in-memory cache)
	Catalog      metastore.GenericCatalog // Persistent storage backend (etcd)
	meta         *meta.Meta               // Segment metadata for task execution
	indexMeta    *index.IndexMeta         // Index metadata for task execution
	SnapshotMeta SnapshotSource           // Snapshot metadata for reading source data
	alloc        allocator.Allocator      // For allocating new build IDs in copy segment tasks
}

// ===========================================================================================
// Constructor
// ===========================================================================================

// NewCopySegmentMeta creates a new CopySegmentMeta instance and restores state from catalog.
//
// Process flow:
//  1. Load all jobs from persistent storage (catalog)
//  2. Load all tasks from persistent storage
//  3. Reconstruct in-memory task objects with metadata references
//  4. Reconstruct in-memory job objects with time recorders
//  5. Return initialized metadata manager
//
// Parameters:
//   - ctx: Context for cancellation and timeout
//   - catalog: Persistent storage backend (etcd)
//   - meta: Segment metadata for task execution
//   - indexMeta: Index metadata for task execution
//   - snapshotMeta: Snapshot metadata for reading source data
//
// Returns:
//   - CopySegmentMeta instance with restored state
//   - Error if unable to load from catalog
//
// Why this design:
// - Restoring state on startup enables crash recovery
// - In-memory cache provides fast lookups without etcd round trips
// - Metadata references enable tasks to access segment/snapshot data
func NewCopySegmentMeta(ctx context.Context, catalog metastore.GenericCatalog, mt *meta.Meta, indexMeta *index.IndexMeta, snapshotMeta SnapshotSource, alloc allocator.Allocator) (CopySegmentMeta, error) {
	// Load jobs and tasks from persistent storage
	restoredJobs, err := metastore.ListValues[*datapb.CopySegmentJob](ctx, catalog, metastore.CopySegmentJobType, nil)
	if err != nil {
		return nil, err
	}
	restoredTasks, err := metastore.ListValues[*datapb.CopySegmentTask](ctx, catalog, metastore.CopySegmentTaskType, nil)
	if err != nil {
		return nil, err
	}

	if ctx == nil {
		ctx = context.Background()
	}
	loaderCtx, cancelLoads := context.WithCancel(ctx)
	tasks := NewCopySegmentTasks()
	copySegmentMeta := &Meta{
		ctx:          ctx,
		loaderCtx:    loaderCtx,
		cancelLoads:  cancelLoads,
		Catalog:      catalog,
		meta:         mt,
		indexMeta:    indexMeta,
		SnapshotMeta: snapshotMeta,
		alloc:        alloc,
	}

	// Reconstruct task objects with metadata references
	for _, task := range restoredTasks {
		t := &Task{
			Ctx:          ctx,
			CopyMeta:     copySegmentMeta,
			Meta:         mt,
			indexMeta:    indexMeta,
			SnapshotMeta: snapshotMeta,
			Alloc:        alloc,
			Tr:           timerecord.NewTimeRecorder("copy segment task"),
			Times:        taskcommon.NewTimes(),
		}
		t.Task.Store(task)
		// Pending can have been saved immediately before a restart during a
		// lost-worker cooldown. No previous dispatch exists for version zero.
		if task.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskPending && task.GetTaskVersion() > 0 {
			t.retryNotBefore = time.Now().Add(ambiguousDropCooldownDuration())
		}
		// A failed task may have crashed before persisting cleanup admission or
		// releasing its worker. Poll it again without reviving the durable state.
		t.cleanupAdmissionPending.Store(task.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskFailed &&
			len(task.GetCleanupPrefixes()) > 0 && task.GetNodeId() != meta.NullNodeID)
		tasks.add(t)
	}

	// Reconstruct job objects with time recorders
	jobs := make(map[int64]CopySegmentJob)
	for _, job := range restoredJobs {
		cache := &CopySegmentSnapshotCache{}
		cache.bind(loaderCtx, nil)
		jobs[job.GetJobId()] = &Job{
			CopySegmentJob: job,
			Tr:             timerecord.NewTimeRecorder("copy segment job"),
			SnapshotCache:  cache,
		}
	}

	copySegmentMeta.Jobs = jobs
	copySegmentMeta.Tasks = tasks

	// Note: no ref-count rebuild is needed on restart. Restore protection is provided
	// by local pins persisted on SnapshotInfo before the copy job is saved,
	// which survive restart automatically via snapshotMeta reload. Terminal jobs have
	// normally released their pin; terminal cleanup resumes an interrupted release.
	// Active collection-creating restores retain non-expiring pins.
	//
	// Upgrade caveat: CopySegmentJob rows persisted by pre-pin-refactor datacoord carry
	// PinId=0 (proto default). The terminal-transition guard at UpdateJobStateAndReleaseRef
	// skips Unpin for such jobs (no pin existed). DropSnapshot protection for these
	// in-flight legacy jobs is NOT retroactively established — plan upgrades during
	// quiet periods, or drain active restores before switching binaries.
	//
	// Rollback caveat: if post-pin-refactor data is read by a pre-refactor binary, the
	// old code ignores CopySegmentJob.PinId and uses its in-memory ref counter. Pins
	// persisted on SnapshotInfo remain but are never unpinned → orphan pins. The pin
	// TTL caps legacy orphan pins; new durable Restore pins need terminal cleanup
	// or manual unpin.

	return copySegmentMeta, nil
}

// ===========================================================================================
// Job Operations
// ===========================================================================================

// AddJob creates a new copy segment job in both persistent storage and memory cache.
//
// Process flow:
//  1. Acquire write lock
//  2. Persist job to catalog (etcd)
//  3. Add job to in-memory cache
//  4. Release lock
//
// Thread safety: Protected by write lock
// Idempotency: Not idempotent - duplicate adds will fail at catalog layer
func (m *Meta) AddJob(ctx context.Context, job CopySegmentJob) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	err := m.Catalog.Update(ctx, metastore.SaveCopySegmentJob(job.(*Job).CopySegmentJob))
	if err != nil {
		return err
	}
	loaderCtx := m.loaderCtx
	if loaderCtx == nil {
		loaderCtx = m.ctx
	}
	job.(*Job).SnapshotCache.bind(loaderCtx, m.preloads)
	m.Jobs[job.GetJobId()] = job
	return nil
}

// updateJob applies actions to a job and persists the result.
// Must be called with m.mu write lock held.
// Returns (previous job, updated job, error). If job not found, returns (nil, nil, nil).
func (m *Meta) updateJob(ctx context.Context, jobID int64, actions ...UpdateCopySegmentJobAction) (CopySegmentJob, CopySegmentJob, error) {
	job, ok := m.Jobs[jobID]
	if !ok {
		return nil, nil, nil
	}
	updatedJob := job.Clone()
	for _, action := range actions {
		action(updatedJob)
	}
	err := m.Catalog.Update(ctx, metastore.SaveCopySegmentJob(updatedJob.(*Job).CopySegmentJob))
	if err != nil {
		return nil, nil, err
	}
	m.Jobs[updatedJob.GetJobId()] = updatedJob
	return job, updatedJob, nil
}

// UpdateJob modifies an existing job using functional update actions.
//
// Thread safety: Protected by write lock
func (m *Meta) UpdateJob(ctx context.Context, jobID int64, actions ...UpdateCopySegmentJobAction) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, _, err := m.updateJob(ctx, jobID, actions...)
	return err
}

// UpdateJobInState applies the actions only if the cached job is currently in
// expectedState, with the check and the update under the same write lock.
//
// Callers that hold a job snapshot taken before a slow operation (e.g. the
// checker creating tasks) must use this instead of UpdateJob for state
// transitions: a concurrent failure path (markTaskAndJobFailed) may have moved
// the job to a terminal state in the meantime, and an unconditional update
// would resurrect it — e.g. Failed -> Executing after the job's snapshot pin
// was already released.
//
// Returns (false, nil) when the job is missing or not in expectedState (the
// update is skipped), (true, nil) on success.
func (m *Meta) UpdateJobInState(ctx context.Context, jobID int64, expectedState datapb.CopySegmentJobState, actions ...UpdateCopySegmentJobAction) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.Jobs[jobID]
	if !ok || job.GetState() != expectedState {
		return false, nil
	}
	_, _, err := m.updateJob(ctx, jobID, actions...)
	if err != nil {
		return false, err
	}
	return true, nil
}

// GetJob retrieves a job by ID from in-memory cache.
//
// Thread safety: Protected by read lock (allows concurrent reads)
// Returns: Job if found, nil if not found
func (m *Meta) GetJob(ctx context.Context, jobID int64) CopySegmentJob {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.Jobs[jobID]
}

// GetJobBy retrieves all jobs matching the provided filters.
//
// Process flow:
//  1. Acquire read lock
//  2. Iterate through all jobs
//  3. Apply each filter - job must pass ALL filters to be included
//  4. Return matching jobs
//  5. Release lock
//
// Parameters:
//   - ctx: Context for cancellation
//   - filters: Filter functions (e.g., WithCopyJobCollectionID, WithCopyJobStates)
//
// Thread safety: Protected by read lock
// Filter logic: AND (job must satisfy all filters)
func (m *Meta) GetJobBy(ctx context.Context, filters ...CopySegmentJobFilter) []CopySegmentJob {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.getJobBy(filters...)
}

// getJobBy is the internal implementation of GetJobBy without locking.
//
// Why separate function:
// - Allows internal callers to use it with existing lock held
// - Reduces lock contention by avoiding nested locks
func (m *Meta) getJobBy(filters ...CopySegmentJobFilter) []CopySegmentJob {
	ret := make([]CopySegmentJob, 0)
OUTER:
	for _, job := range m.Jobs {
		for _, f := range filters {
			if !f(job) {
				continue OUTER // Skip this job if any filter fails
			}
		}
		ret = append(ret, job)
	}
	return ret
}

// CountJobBy counts jobs matching the provided filters.
//
// Thread safety: Protected by read lock
// Use case: Enforcing quota limits on concurrent jobs
func (m *Meta) CountJobBy(ctx context.Context, filters ...CopySegmentJobFilter) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.getJobBy(filters...))
}

// UpdateJobStateAndReleaseRef updates job state and unpins the source snapshot
// if the job transitions to a terminal state (Completed/Failed).
//
// This ensures snapshot pins are released immediately when restore jobs finish,
// while Job records are retained for audit purposes (3 hours).
//
// Locking strategy: the state-mutate section takes m.mu; the Unpin call (an etcd
// roundtrip via snapshotMeta.SaveSnapshot) runs AFTER releasing m.mu to avoid
// blocking all copy-segment job operations on an external write. Double-unpin is
// prevented because only one caller observes the `!wasTerminal → isTerminal`
// transition under m.mu; every subsequent caller sees wasTerminal=true.
func (m *Meta) UpdateJobStateAndReleaseRef(ctx context.Context, jobID int64, actions ...UpdateCopySegmentJobAction) error {
	return m.updateJobStateAndReleaseRef(ctx, jobID, false, actions...)
}

// FailJobForDroppedCollection ends the publication obligation after the target's
// authoritative metadata confirms deletion. Unlike a timeout or task failure,
// deletion also terminates a fully copied restore. The existing terminal guard
// prevents stale checks from changing Completed jobs or releasing pins twice.
func (m *Meta) FailJobForDroppedCollection(ctx context.Context, jobID int64) error {
	return m.updateJobStateAndReleaseRef(ctx, jobID, true,
		UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed),
		UpdateCopyJobReason("restore target collection dropped"))
}

func (m *Meta) updateJobStateAndReleaseRef(ctx context.Context, jobID int64, targetDropped bool, actions ...UpdateCopySegmentJobAction) error {
	m.mu.Lock()
	current := m.Jobs[jobID]
	if current != nil {
		state := current.GetState()
		if state == datapb.CopySegmentJobState_CopySegmentJobCompleted || state == datapb.CopySegmentJobState_CopySegmentJobFailed {
			m.mu.Unlock()
			return nil
		}
		// Completed copy tasks are the durable publication prerequisite. Once
		// every expected segment is copied, publication retries cannot fail the
		// job or release its data, even after a crash between publishing the
		// collection and persisting the job's Completed state.
		if !targetDropped && current.(*Job).GetCreatesCollection() && allRestoreSegmentsCopied(current, m.Tasks.getByJobID(jobID)) {
			next := current.Clone()
			for _, action := range actions {
				action(next)
			}
			if next.GetState() != datapb.CopySegmentJobState_CopySegmentJobCompleted {
				m.mu.Unlock()
				return nil
			}
		}
	}
	prevJob, updatedJob, err := m.updateJob(ctx, jobID, actions...)
	if err != nil {
		m.mu.Unlock()
		return err
	}
	if prevJob == nil {
		m.mu.Unlock()
		mlog.Warn(ctx, "UpdateJobStateAndReleaseRef: job not found", mlog.FieldJobID(jobID))
		return nil
	}

	previousState := prevJob.GetState()
	newState := updatedJob.GetState()
	isTerminal := newState == datapb.CopySegmentJobState_CopySegmentJobCompleted ||
		newState == datapb.CopySegmentJobState_CopySegmentJobFailed
	wasTerminal := previousState == datapb.CopySegmentJobState_CopySegmentJobCompleted ||
		previousState == datapb.CopySegmentJobState_CopySegmentJobFailed

	var prevCache *CopySegmentSnapshotCache
	if isTerminal && !wasTerminal {
		prevCache = prevJob.(*Job).SnapshotCache
		updatedJob.(*Job).SnapshotCache = nil
	}
	shouldUnpin := isTerminal && !wasTerminal && updatedJob.GetPinId() > 0
	pinID := updatedJob.GetPinId()
	sourceCollectionID := updatedJob.GetSourceCollectionId()
	snapshotName := updatedJob.GetSnapshotName()
	m.mu.Unlock()

	if prevCache != nil {
		prevCache.Close()
	}

	if !shouldUnpin {
		return nil
	}

	unpinCollID, unpinName, remaining, unpinErr := m.SnapshotMeta.UnpinSnapshot(ctx, pinID)
	if unpinErr != nil {
		// The state transition is already durable. Terminal Restore cleanup
		// retries permanent-pin release before removing the job; legacy pins
		// retain their configured TTL fallback.
		reason := "failed to unpin source snapshot on job terminal transition, orphan pin will expire via TTL"
		if isForwardRetryRestore(updatedJob) {
			reason = "failed to unpin source snapshot on job terminal transition, restore cleanup will retry"
		}
		mlog.Warn(ctx, reason,
			mlog.FieldJobID(jobID),
			mlog.Int64("pinID", pinID),
			mlog.Int64("sourceCollectionID", sourceCollectionID),
			mlog.String("snapshot", snapshotName),
			mlog.Err(unpinErr))
		return nil
	}
	if unpinName != "" {
		SetSnapshotActivePinsGauge(unpinCollID, unpinName, remaining)
	}
	mlog.Info(ctx, "unpinned source snapshot on job completion",
		mlog.FieldJobID(jobID),
		mlog.Int64("pinID", pinID),
		mlog.Int64("sourceCollectionID", sourceCollectionID),
		mlog.String("snapshot", snapshotName),
		mlog.String("previousState", previousState.String()),
		mlog.String("newState", newState.String()))

	// Early release starts retention now. A failed write leaves the original pin TTL plus retention.
	m.mu.Lock()
	if m.Jobs[jobID] != nil {
		if _, _, err := m.updateJob(ctx, jobID, UpdateCopyJobCleanupTs()); err != nil {
			mlog.Warn(ctx, "failed to update cleanup ts after unpinning source snapshot",
				mlog.FieldJobID(jobID),
				mlog.Int64("pinID", pinID),
				mlog.Err(err))
		}
	}
	m.mu.Unlock()
	return nil
}

// RemoveJob deletes a job from both persistent storage and memory cache.
//
// Process flow:
//  1. Acquire write lock
//  2. Check if job exists
//  3. Delete from catalog (etcd)
//  4. Delete from in-memory cache
//  5. Release lock
//
// Thread safety: Protected by write lock
// Use case: Garbage collection of completed/failed jobs after retention period
func (m *Meta) RemoveJob(ctx context.Context, jobID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Check if job exists
	_, ok := m.Jobs[jobID]
	if ok {
		// Remove from persistent storage first to maintain consistency
		// If this fails, we return error without modifying in-memory state
		err := m.Catalog.Update(ctx, metastore.DropCopySegmentJob(jobID))
		if err != nil {
			return err
		}

		// Note: Snapshot restore reference was already decremented when the job
		// transitioned to a terminal state (Completed/Failed), not here at removal.
		// This decouples reference lifetime from job metadata cleanup.
		mlog.Info(ctx, "removed copy segment job",
			mlog.FieldJobID(jobID))

		// Remove from in-memory cache
		delete(m.Jobs, jobID)
	}
	return nil
}

// CloseSnapshotCaches cancels any in-flight snapshot loads for jobs tracked by
// this Meta so DataCoord shutdown stops detached loads immediately rather than
// waiting for a parent coordinator context cancellation.
func (m *Meta) CloseSnapshotCaches() {
	if m == nil {
		return
	}
	if m.cancelLoads != nil {
		m.cancelLoads()
	}
	m.mu.RLock()
	caches := make([]*CopySegmentSnapshotCache, 0, len(m.Jobs))
	for _, job := range m.Jobs {
		if concrete, ok := job.(*Job); ok && concrete.SnapshotCache != nil {
			caches = append(caches, concrete.SnapshotCache)
		}
	}
	m.mu.RUnlock()
	for _, cache := range caches {
		cache.Close()
	}
}

// ===========================================================================================
// Task Operations
// ===========================================================================================

// AddTask creates a new copy segment task in both persistent storage and memory cache.
//
// Process flow:
//  1. Acquire write lock
//  2. Inject runtime dependencies into task
//  3. Persist task to catalog (etcd)
//  4. Add task to in-memory cache
//  5. Release lock
//
// Injecting at add time ensures scheduler-owned tasks use DataCoord's context,
// metadata, snapshot reader, and allocator.
//
// Thread safety: Protected by write lock
func (m *Meta) AddTask(ctx context.Context, task CopySegmentTask) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Ensure the task has meta references
	t := task.(*Task)
	t.Ctx = m.ctx
	t.CopyMeta = m
	t.Meta = m.meta
	t.indexMeta = m.indexMeta
	t.SnapshotMeta = m.SnapshotMeta
	t.Alloc = m.alloc

	err := m.Catalog.Update(ctx, metastore.SaveCopySegmentTask(t.Task.Load()))
	if err != nil {
		return err
	}
	m.Tasks.add(task)
	return nil
}

// UpdateTask modifies an existing task using functional update actions.
//
// Process flow:
//  1. Acquire write lock
//  2. Clone the task to avoid race conditions
//  3. Apply all update actions to the clone
//  4. Persist updated task to catalog
//  5. Update in-memory task atomically (using atomic.Pointer)
//  6. Release lock
//
// Parameters:
//   - ctx: Context for cancellation
//   - taskID: ID of task to update
//   - actions: Functional updates to apply (e.g., UpdateCopyTaskState)
//
// Thread safety: Protected by write lock + atomic operations
// Idempotency: Safe to call with same updates (last write wins)
func (m *Meta) UpdateTask(ctx context.Context, taskID int64, actions ...UpdateCopySegmentTaskAction) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if task := m.Tasks.get(taskID); task != nil {
		updatedTask := task.Clone()
		for _, action := range actions {
			action(updatedTask)
		}
		if task.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskCompleted && updatedTask.GetState() != task.GetState() {
			return nil // A late worker response cannot revoke installed copy data.
		}
		err := m.Catalog.Update(ctx, metastore.SaveCopySegmentTask(updatedTask.(*Task).Task.Load()))
		if err != nil {
			return err
		}
		// update memory task atomically
		task.(*Task).Task.Store(updatedTask.(*Task).Task.Load())
	}
	return nil
}

// GetTask retrieves a task by ID from in-memory cache.
//
// Thread safety: Protected by read lock
// Returns: Task if found, nil if not found
func (m *Meta) GetTask(ctx context.Context, taskID int64) CopySegmentTask {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.Tasks.get(taskID)
}

// GetTasksByJobID retrieves all tasks belonging to a specific job using secondary index.
//
// This method provides O(M) lookup where M is the number of tasks for this job,
// compared to O(N) for GetTaskBy with filter where N is total number of tasks.
//
// Thread safety: Protected by read lock
// Returns: Tasks for the job, empty slice if no tasks found
func (m *Meta) GetTasksByJobID(ctx context.Context, jobID int64) []CopySegmentTask {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.Tasks.getByJobID(jobID)
}

// GetTasksByCollectionID retrieves all tasks belonging to a specific collection using secondary index.
//
// This method provides O(M) lookup where M is the number of tasks for this collection,
// compared to O(N) for GetTaskBy with filter where N is total number of tasks.
//
// Thread safety: Protected by read lock
// Returns: Tasks for the collection, empty slice if no tasks found
func (m *Meta) GetTasksByCollectionID(ctx context.Context, collectionID int64) []CopySegmentTask {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.Tasks.getByCollectionID(collectionID)
}

// GetTaskBy retrieves all tasks matching the provided filters.
//
// Process flow:
//  1. Acquire read lock
//  2. Iterate through all tasks
//  3. Apply each filter - task must pass ALL filters to be included
//  4. Return matching tasks
//  5. Release lock
//
// Parameters:
//   - ctx: Context for cancellation
//   - filters: Filter functions (e.g., WithCopyTaskJob, WithCopyTaskStates)
//
// Thread safety: Protected by read lock
// Filter logic: AND (task must satisfy all filters)
func (m *Meta) GetTaskBy(ctx context.Context, filters ...CopySegmentTaskFilter) []CopySegmentTask {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ret := make([]CopySegmentTask, 0)
OUTER:
	for _, task := range m.Tasks.listTasks() {
		for _, f := range filters {
			if !f(task) {
				continue OUTER // Skip this task if any filter fails
			}
		}
		ret = append(ret, task)
	}
	return ret
}

// RemoveTask deletes a task from both persistent storage and memory cache.
//
// Process flow:
//  1. Acquire write lock
//  2. Check if task exists
//  3. Delete from catalog (etcd)
//  4. Delete from in-memory cache
//  5. Release lock
//
// Thread safety: Protected by write lock
// Use case: Garbage collection of completed/failed tasks after retention period
func (m *Meta) RemoveTask(ctx context.Context, taskID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if task := m.Tasks.get(taskID); task != nil {
		err := m.Catalog.Update(ctx, metastore.DropCopySegmentTask(taskID))
		if err != nil {
			return err
		}
		m.Tasks.remove(taskID)
	}
	return nil
}
