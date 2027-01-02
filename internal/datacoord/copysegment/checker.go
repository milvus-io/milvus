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
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// CopySegmentChecker defines the interface for the copy segment job checker.
// The checker runs in a background goroutine and drives job state transitions.
type CopySegmentChecker interface {
	Start() // Start the background checker loop
	Close() // Stop the checker gracefully
}

// copySegmentChecker implements the copy segment job state machine and monitoring.
//
// This runs as a background service in DataCoord, checking all copy segment jobs
// periodically and progressing them through their state machine.
type Checker struct {
	SnapshotSource SnapshotSource
	Cluster        session.Cluster // Used by GC to drop tasks that are still assigned to a worker

	ctx      context.Context     // Context for lifecycle management
	meta     *meta.Meta          // Segment metadata for state updates
	broker   broker.Broker       // Broker for coordinator communication
	alloc    allocator.Allocator // ID allocator for creating tasks
	copyMeta CopySegmentMeta     // Copy segment job/task metadata store

	closeOnce sync.Once     // Ensures Close is called only once
	closeChan chan struct{} // Channel for signaling shutdown
}

// NewCopySegmentChecker creates a new copy segment job checker.
//
// This is called during DataCoord initialization to set up the checker service.
// The checker must be started explicitly by calling Start().
//
// Parameters:
//   - ctx: Context for lifecycle management
//   - meta: Segment metadata for state updates
//   - broker: Broker for coordinator communication
//   - alloc: ID allocator for creating task IDs
//   - copyMeta: Copy segment job/task metadata store
//
// Returns:
//   - CopySegmentChecker: Initialized checker ready to start
func NewCopySegmentChecker(
	ctx context.Context,
	mt *meta.Meta,
	broker broker.Broker,
	alloc allocator.Allocator,
	copyMeta CopySegmentMeta,
) CopySegmentChecker {
	return &Checker{
		ctx:       ctx,
		meta:      mt,
		broker:    broker,
		alloc:     alloc,
		copyMeta:  copyMeta,
		closeChan: make(chan struct{}),
	}
}

// Start begins the background checker loop that drives job state transitions.
//
// This runs in a goroutine and periodically checks all copy segment jobs,
// progressing them through their state machine. The loop continues until
// Close() is called.
//
// Process flow (each tick):
//  1. Fetch all jobs from metadata store
//  2. For each job, run state-specific checks:
//     - Pending: Create tasks by grouping segments
//     - Executing: Monitor task completion and update progress
//     - Failed: Mark associated tasks as failed
//  3. Check for job timeout (applies to all states)
//  4. Check for garbage collection (Completed/Failed jobs)
//  5. Log job and task statistics with metrics
//
// Tick interval: Configured by CopySegmentCheckInterval parameter (default: 2 seconds)
func (c *Checker) Start() {
	checkInterval := Params.DataCoordCfg.CopySegmentCheckInterval.GetAsDuration(time.Second)
	mlog.Info(c.ctx, "start copy segment checker", mlog.Duration("checkInterval", checkInterval))
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.closeChan:
			mlog.Info(c.ctx, "copy segment checker exited")
			return
		case <-ticker.C:
			// Fetch all jobs from metadata
			jobs := c.copyMeta.GetJobBy(c.ctx)

			// Process each job based on its state
			for _, job := range jobs {
				switch job.GetState() {
				case datapb.CopySegmentJobState_CopySegmentJobPending:
					c.CheckPendingJob(job)
				case datapb.CopySegmentJobState_CopySegmentJobExecuting:
					c.CheckCopyingJob(job)
				case datapb.CopySegmentJobState_CopySegmentJobFailed:
					c.CheckFailedJob(job)
				}
				// Check timeout for all states
				c.TryTimeoutJob(job)
				// Check GC for terminal states (Completed/Failed)
				c.CheckGC(job)
			}

			// Report statistics and metrics
			c.LogJobStats(jobs)
			c.LogTaskStats()
		}
	}
}

// Close stops the checker gracefully.
// This can be called multiple times safely (only closes once).
func (c *Checker) Close() {
	c.closeOnce.Do(func() {
		close(c.closeChan)
	})
}

// LogJobStats reports job statistics grouped by state.
//
// This reports metrics on every checker tick and logs non-empty job stats.
//
// Metrics reported:
//   - CopySegmentJobs gauge with state label
//   - Counts for Pending, Executing, Completed, Failed states
func (c *Checker) LogJobStats(jobs []CopySegmentJob) {
	// Group jobs by state
	byState := lo.GroupBy(jobs, func(job CopySegmentJob) string {
		return job.GetState().String()
	})

	// Count jobs in each state and report metrics
	stateNum := make(map[string]int)
	for state := range datapb.CopySegmentJobState_value {
		if state == datapb.CopySegmentJobState_CopySegmentJobNone.String() {
			continue
		}
		num := len(byState[state])
		stateNum[state] = num
		metrics.CopySegmentJobs.WithLabelValues(state).Set(float64(num))
	}
	if len(jobs) > 0 {
		mlog.Info(c.ctx, "copy segment job stats", mlog.Any("stateNum", stateNum))
	}
}

// LogTaskStats reports task statistics grouped by state.
//
// This reports metrics on every checker tick and logs non-empty task stats.
//
// Metrics reported:
//   - CopySegmentTasks gauge with state label
//   - Counts for Pending, InProgress, Completed, Failed states
func (c *Checker) LogTaskStats() {
	// Fetch all tasks from metadata
	tasks := c.copyMeta.GetTaskBy(c.ctx)

	// Group tasks by state
	byState := lo.GroupBy(tasks, func(t CopySegmentTask) datapb.CopySegmentTaskState {
		return t.GetState()
	})

	// Count tasks in each state
	pending := len(byState[datapb.CopySegmentTaskState_CopySegmentTaskPending])
	inProgress := len(byState[datapb.CopySegmentTaskState_CopySegmentTaskInProgress])
	completed := len(byState[datapb.CopySegmentTaskState_CopySegmentTaskCompleted])
	failed := len(byState[datapb.CopySegmentTaskState_CopySegmentTaskFailed])

	// Report metrics
	metrics.CopySegmentTasks.WithLabelValues(datapb.CopySegmentTaskState_CopySegmentTaskPending.String()).Set(float64(pending))
	metrics.CopySegmentTasks.WithLabelValues(datapb.CopySegmentTaskState_CopySegmentTaskInProgress.String()).Set(float64(inProgress))
	metrics.CopySegmentTasks.WithLabelValues(datapb.CopySegmentTaskState_CopySegmentTaskCompleted.String()).Set(float64(completed))
	metrics.CopySegmentTasks.WithLabelValues(datapb.CopySegmentTaskState_CopySegmentTaskFailed.String()).Set(float64(failed))

	if len(tasks) > 0 {
		mlog.Info(c.ctx, "copy segment task stats",
			mlog.Int("pending", pending), mlog.Int("inProgress", inProgress),
			mlog.Int("completed", completed), mlog.Int("failed", failed))
	}
}

// checkPendingJob transitions job from Pending to Executing by creating tasks.
//
// This is the first state transition in the job lifecycle. It groups segment ID
// mappings into tasks (to avoid tasks that are too large) and creates task metadata.
// The actual file copying is triggered later by the inspector component.
//
// Process flow:
//  1. Check if tasks already exist (idempotent - don't create duplicates)
//  2. Validate job has segment mappings (empty jobs are marked completed)
//  3. Split mappings into groups (max segments per task configurable)
//  4. For each group:
//     a. Allocate task ID
//     b. Create task metadata with lightweight ID mappings
//     c. Save task to metadata store
//  5. Update job state to Executing with initial progress (0/total)
//
// Task grouping:
//   - Controlled by MaxSegmentsPerCopyTask parameter
//   - Prevents tasks from becoming too large and timing out
//   - Enables parallel execution across multiple DataNodes
//
// Why lightweight ID mappings:
//   - Task metadata only stores source→target segment ID mappings
//   - Full segment metadata (binlogs, indexes) is fetched by DataNode when executing
//   - Keeps task metadata small and efficient to persist
//
// Idempotency and crash recovery:
//   - Task creation is a multi-step sequence (per-group AllocID + AddTask, then
//     the Executing transition), each step persisted individually. A failure
//     mid-way (etcd hiccup, DataCoord restart) leaves the job Pending with only
//     a subset of tasks persisted.
//   - To be resume-safe, each round creates tasks only for source segments not
//     yet covered by persisted tasks, then (re-)applies the idempotent
//     Pending → Executing transition.
func (c *Checker) CheckPendingJob(job CopySegmentJob) {
	log := mlog.With(mlog.FieldJobID(job.GetJobId()))

	// Step 0: Re-read the cached job. The `job` argument is a snapshot taken
	// before this function ran, but tasks of a Pending job can already be
	// dispatched (the inspector does not filter by job state) and a concurrent
	// failure (markTaskAndJobFailed) may have moved the job to a terminal
	// state and released its snapshot pin. Creating more tasks for such a job
	// would be wasted work at best.
	current := c.copyMeta.GetJob(c.ctx, job.GetJobId())
	if current == nil {
		log.Info(c.ctx, "job no longer exists, skip pending check")
		return
	}
	if current.GetState() != datapb.CopySegmentJobState_CopySegmentJobPending {
		log.Info(c.ctx, "job is no longer pending, skip pending check",
			mlog.String("currentState", current.GetState().String()))
		return
	}

	// Step 1: Validate job has segment mappings
	idMappings := job.GetIdMappings()
	if len(idMappings) == 0 {
		log.Warn(c.ctx, "no id mappings to copy, mark job as completed")
		if err := c.copyMeta.UpdateJobStateAndReleaseRef(c.ctx, job.GetJobId(),
			UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted),
			UpdateCopyJobReason("no segments to copy")); err != nil {
			log.Error(c.ctx, "failed to update empty job state to Completed", mlog.Err(err))
		}
		return
	}

	// Step 2: Compute source segments already covered by persisted tasks,
	// so a partially created job resumes instead of duplicating tasks.
	tasks := c.copyMeta.GetTasksByJobID(c.ctx, job.GetJobId())
	coveredSourceIDs := make(map[int64]struct{})
	for _, task := range tasks {
		for _, mapping := range task.GetIdMappings() {
			coveredSourceIDs[mapping.GetSourceSegmentId()] = struct{}{}
		}
	}
	pendingMappings := lo.Filter(idMappings, func(mapping *datapb.CopySegmentIDMapping, _ int) bool {
		_, covered := coveredSourceIDs[mapping.GetSourceSegmentId()]
		return !covered
	})

	// Step 3: Split uncovered mappings into groups (max segments per task)
	maxSegmentsPerTask := Params.DataCoordCfg.MaxSegmentsPerCopyTask.GetAsInt()
	// lo.Chunk panics on non-positive sizes. Leave the job Pending so a
	// corrected configuration can resume without allocating duplicate tasks.
	if maxSegmentsPerTask <= 0 {
		log.Error(c.ctx, "copy task segment limit must be positive",
			mlog.String("configKey", Params.DataCoordCfg.MaxSegmentsPerCopyTask.Key),
			mlog.Int("value", maxSegmentsPerTask))
		return
	}
	// TEXT segments can share partition-level LOBs across these groups.
	// DataNode failure cleanup excludes them; reference-aware LOB GC owns them.
	groups := lo.Chunk(pendingMappings, maxSegmentsPerTask)

	// Step 4: Create task for each group
	for i, group := range groups {
		taskID, err := c.alloc.AllocID(c.ctx)
		if err != nil {
			log.Warn(c.ctx, "failed to alloc task ID", mlog.Err(err))
			return
		}

		// Create task with lightweight ID mappings
		task := &Task{
			CopyMeta: c.copyMeta,
			Tr:       timerecord.NewTimeRecorder("copy segment task"),
			Times:    taskcommon.NewTimes(),
		}
		task.Task.Store(&datapb.CopySegmentTask{
			TaskId:       taskID,
			JobId:        job.GetJobId(),
			CollectionId: job.GetCollectionId(),
			NodeId:       meta.NullNodeID, // Not assigned yet
			TaskVersion:  0,               // Initial version
			TaskSlot:     Params.DataCoordCfg.SnapshotTaskSlotUsage.GetAsInt64(),
			State:        datapb.CopySegmentTaskState_CopySegmentTaskPending, // Initial state
			Reason:       "",
			IdMappings:   group, // Lightweight: only source→target segment IDs
			CreatedTs:    uint64(time.Now().UnixNano()),
			CompleteTs:   0,
		})

		// Save task to metadata store
		err = c.copyMeta.AddTask(c.ctx, task)
		if err != nil {
			log.Warn(c.ctx, "failed to add copy segment task",
				mlog.Int("groupIndex", i),
				mlog.Int("segmentCount", len(group)),
				mlog.Err(err))
			return
		}
		log.Info(c.ctx, "created copy segment task",
			mlog.FieldTaskID(taskID),
			mlog.Int("groupIndex", i),
			mlog.Int("segmentCount", len(group)))
	}

	// Step 5: Update job state to Executing. This also runs when all segments
	// were already covered (groups is empty), retrying a transition that a
	// previous round failed to persist.
	// The transition is state-guarded (Pending -> Executing only): a task
	// dispatched during Step 4 can fail concurrently, and markTaskAndJobFailed
	// then moves the job to Failed and releases its snapshot pin. An
	// unconditional update here would resurrect that Failed job as Executing.
	updated, err := c.copyMeta.UpdateJobInState(c.ctx, job.GetJobId(),
		datapb.CopySegmentJobState_CopySegmentJobPending,
		UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobExecuting),
		UpdateCopyJobTotalSegments(int64(len(idMappings))))
	if err != nil {
		log.Warn(c.ctx, "failed to update job state to Executing", mlog.Err(err))
		return
	}
	if !updated {
		log.Info(c.ctx, "job left Pending state concurrently, skip transition to Executing")
		return
	}
	log.Info(c.ctx, "copy segment job started",
		mlog.Int("newTaskCount", len(groups)),
		mlog.Int("resumedTaskCount", len(tasks)),
		mlog.Int("totalSegments", len(idMappings)))
}

// checkCopyingJob monitors task progress and transitions job to Completed or Failed.
//
// This is called periodically for jobs in Executing state. It monitors all associated
// tasks and updates job progress. When all tasks complete successfully, it transitions
// the job to Completed. If any task fails, it transitions to Failed immediately.
//
// Process flow:
//  1. Fetch all tasks for this job
//  2. Count tasks by state (Completed/Failed)
//  3. Update job progress if changed (copiedSegments/totalSegments)
//  4. Check for failures:
//     - If any task failed → mark job as Failed
//  5. Check for completion:
//     - If all tasks completed → finish job (collect rows, update segments, mark Completed)
//  6. Otherwise → wait for more tasks to complete
//
// Progress tracking:
//   - copiedSegments = sum of segments in Completed tasks
//   - totalSegments = total segments in job
//   - Progress is updated only when changed (avoid unnecessary metadata writes)
//
// Fail-fast behavior:
//   - Any task failure immediately fails the entire job
//   - Remaining tasks will be marked as Failed by checkFailedJob
//
// Completion:
//   - Collects total row count from all target segments
//   - Updates all target segments to Flushed state (makes them queryable)
//   - Records completion timestamp and metrics
func (c *Checker) CheckCopyingJob(job CopySegmentJob) {
	log := mlog.With(mlog.FieldJobID(job.GetJobId()))

	// Step 1: Fetch all tasks for this job
	tasks := c.copyMeta.GetTasksByJobID(c.ctx, job.GetJobId())
	totalTasks := len(tasks)
	completedTasks := 0
	failedTasks := 0
	copiedSegments := int64(0)
	totalSegments := int64(len(job.GetIdMappings()))

	// Step 2: Count tasks by state
	for _, task := range tasks {
		switch task.GetState() {
		case datapb.CopySegmentTaskState_CopySegmentTaskCompleted:
			completedTasks++
			copiedSegments += int64(len(task.GetIdMappings()))
		case datapb.CopySegmentTaskState_CopySegmentTaskFailed:
			failedTasks++
		}
	}

	// Step 3: Update job progress if changed
	if copiedSegments != job.GetCopiedSegments() {
		err := c.copyMeta.UpdateJob(c.ctx, job.GetJobId(),
			UpdateCopyJobProgress(copiedSegments, totalSegments))
		if err != nil {
			log.Warn(c.ctx, "failed to update job progress", mlog.Err(err))
		} else {
			log.Debug(c.ctx, "updated job progress",
				mlog.Int64("copiedSegments", copiedSegments),
				mlog.Int64("totalSegments", totalSegments),
				mlog.Int("completedTasks", completedTasks),
				mlog.Int("totalTasks", totalTasks))
		}
	}

	// Step 4: Check for failures (fail-fast)
	if failedTasks > 0 {
		log.Warn(c.ctx, "copy segment job has failed tasks",
			mlog.Int("failedTasks", failedTasks),
			mlog.Int("totalTasks", totalTasks))
		if err := c.copyMeta.UpdateJobStateAndReleaseRef(c.ctx, job.GetJobId(),
			UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed),
			UpdateCopyJobReason(fmt.Sprintf("%d/%d tasks failed", failedTasks, totalTasks))); err != nil {
			log.Error(c.ctx, "failed to update job state to Failed", mlog.Err(err))
		}
		return
	}

	// Step 5: Wait for all tasks to complete
	if completedTasks < totalTasks {
		log.Debug(c.ctx, "waiting for copy segment tasks to complete",
			mlog.Int("completed", completedTasks),
			mlog.Int("total", totalTasks))
		return
	}

	// Step 6: All tasks completed - collect total rows and finish job
	var totalRows int64
	for _, task := range tasks {
		for _, mapping := range task.GetIdMappings() {
			targetSegID := mapping.GetTargetSegmentId()
			segment := c.meta.GetSegment(c.ctx, targetSegID)
			if segment != nil {
				totalRows += segment.GetNumOfRows()
			}
		}
	}

	c.FinishJob(job, totalRows)
}

// completedCopyTargets returns nil until every job target is covered by a completed task.
func completedCopyTargets(job CopySegmentJob, tasks []CopySegmentTask) typeutil.UniqueSet {
	ids := typeutil.NewUniqueSet()
	for _, task := range tasks {
		if task.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskCompleted {
			return nil
		}
		for _, mapping := range task.GetIdMappings() {
			ids.Insert(mapping.GetTargetSegmentId())
		}
	}
	for _, mapping := range job.GetIdMappings() {
		if !ids.Contain(mapping.GetTargetSegmentId()) {
			return nil
		}
	}
	return ids
}

func publishRestoredSegment(id int64, publishedNonL0 *[]int64) meta.UpdateOperator {
	return func(pack *meta.UpdateSegmentPack) bool {
		// Inspect the current record under SegMu before staging a clone for persistence.
		current := pack.Meta.Segments.GetSegment(id)
		if current == nil {
			return pack.Fail(merr.WrapErrSegmentNotFound(id, "copy segment target missing before publication"))
		}
		if current.GetState() == commonpb.SegmentState_Dropped {
			if current.GetIsImporting() {
				return pack.Fail(merr.WrapErrDataIntegrityMsg("copy segment target %d was dropped while still importing", id))
			}
			return false // Published by an earlier attempt and since retired.
		}
		if current.GetState() == commonpb.SegmentState_Flushed && !current.GetIsImporting() {
			return false
		}

		segment := pack.Get(id)
		if segment.GetState() != commonpb.SegmentState_Flushed {
			meta.UpdateSegStateAndPrepareMetrics(segment, commonpb.SegmentState_Flushed, pack.MetricMutation)
		}
		segment.IsImporting = false
		if segment.GetLevel() != datapb.SegmentLevel_L0 {
			*publishedNonL0 = append(*publishedNonL0, id)
		}
		return true
	}
}

func isFatalPublishError(err error) bool {
	return errors.Is(err, merr.ErrSegmentNotFound) || errors.Is(err, merr.ErrDataIntegrity)
}

// FinishJob publishes copied segments one by one before persisting the terminal job state.
// Non-L0 targets always finish persisting before any L0 target is published while the job
// still holds IsCollectionRestoring. On fatal failure, marking the job Failed delegates
// retirement of all targets (including any already-published ones) to CheckFailedJob and Inspector.
func (c *Checker) FinishJob(job CopySegmentJob, totalRows int64) {
	log := mlog.With(mlog.FieldJobID(job.GetJobId()))
	targetSegmentIDs := completedCopyTargets(job, c.copyMeta.GetTasksByJobID(c.ctx, job.GetJobId()))
	if targetSegmentIDs == nil {
		return
	}
	failJob := func(err error) {
		log.Error(c.ctx, "invalid copy target during publication", mlog.Err(err))
		if updateErr := c.copyMeta.UpdateJobStateAndReleaseRef(c.ctx, job.GetJobId(),
			UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed), UpdateCopyJobReason(err.Error())); updateErr != nil {
			log.Error(c.ctx, "failed to persist restore job failure", mlog.Err(updateErr))
		}
	}

	// Pre-validate every target before publishing any non-L0 segment so a missing or
	// dropped-while-importing target aborts before exposing sibling segments.
	var nonL0IDs, l0IDs []int64
	for id := range targetSegmentIDs {
		segment := c.meta.GetSegment(c.ctx, id)
		if segment == nil {
			failJob(merr.WrapErrSegmentNotFound(id, "copy segment target missing before publication"))
			return
		}
		if segment.GetState() == commonpb.SegmentState_Dropped && segment.GetIsImporting() {
			failJob(merr.WrapErrDataIntegrityMsg("copy segment target %d was dropped while still importing", id))
			return
		}
		if segment.GetLevel() == datapb.SegmentLevel_L0 {
			l0IDs = append(l0IDs, id)
		} else {
			nonL0IDs = append(nonL0IDs, id)
		}
	}
	slices.Sort(nonL0IDs)
	slices.Sort(l0IDs)

	var publishedNonL0 []int64
	publishInOrder := func(phase string, ids []int64) bool {
		for _, id := range ids {
			if err := c.meta.UpdateSegmentsInfo(c.ctx, publishRestoredSegment(id, &publishedNonL0)); err != nil {
				if !isFatalPublishError(err) {
					log.Warn(c.ctx, "failed to publish copy target, will retry",
						mlog.String("phase", phase), mlog.FieldSegmentID(id), mlog.Err(err))
					return false
				}
				failJob(err)
				return false
			}
		}
		return true
	}
	if !publishInOrder("non-L0", nonL0IDs) || !publishInOrder("L0", l0IDs) {
		return
	}
	for _, id := range publishedNonL0 {
		select {
		case meta.GetBuildIndexChSingleton() <- id:
		default:
		}
	}

	completeTs := uint64(time.Now().UnixNano())
	err := c.copyMeta.UpdateJobStateAndReleaseRef(c.ctx, job.GetJobId(),
		UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted),
		UpdateCopyJobCompleteTs(completeTs),
		UpdateCopyJobTotalRows(totalRows))
	if err != nil {
		log.Error(c.ctx, "failed to update job state to Completed", mlog.Err(err))
		return
	}

	totalDuration := job.GetTR().ElapseSpan()
	// The in-memory recorder restarts when a persisted job is reloaded.
	if startTs := job.GetStartTs(); startTs > 0 && startTs <= completeTs {
		totalDuration = time.Duration(completeTs - startTs)
	}
	metrics.CopySegmentJobLatency.Observe(float64(totalDuration.Milliseconds()))
	log.Info(c.ctx, "copy segment job completed",
		mlog.Int64("totalRows", totalRows),
		mlog.Int("targetSegments", len(targetSegmentIDs)),
		mlog.Duration("totalDuration", totalDuration))
}

// CheckFailedJob marks even completed tasks for cleanup: their copied segments
// may still be importing when a sibling fails.
func (c *Checker) CheckFailedJob(job CopySegmentJob) {
	log := mlog.With(mlog.FieldJobID(job.GetJobId()))

	allTasks := c.copyMeta.GetTasksByJobID(c.ctx, job.GetJobId())
	tasks := lo.Filter(allTasks, func(t CopySegmentTask, _ int) bool {
		return t.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskPending ||
			t.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskInProgress ||
			t.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskCompleted
	})

	if len(tasks) == 0 {
		return
	}

	log.Warn(c.ctx, "copy segment job has failed, marking all tasks as failed",
		mlog.String("reason", job.GetReason()),
		mlog.Int("taskCount", len(tasks)))

	// Mark each task as failed
	for _, task := range tasks {
		err := c.copyMeta.UpdateTask(c.ctx, task.GetTaskId(),
			UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed),
			UpdateCopyTaskReason(job.GetReason()))
		if err != nil {
			log.Warn(c.ctx, "failed to update task state to failed",
				WrapCopySegmentTaskLog(task, mlog.Err(err))...)
		}
	}
}

// tryTimeoutJob checks if job has exceeded timeout and marks it as failed.
//
// Only applies to non-terminal jobs (Pending/Executing).
// Timeout prevents jobs from running indefinitely due to stuck tasks.
//
// Timeout is set when job is created based on configuration.
func (c *Checker) TryTimeoutJob(job CopySegmentJob) {
	// Only apply timeout to non-terminal jobs
	switch job.GetState() {
	case datapb.CopySegmentJobState_CopySegmentJobPending,
		datapb.CopySegmentJobState_CopySegmentJobExecuting:
		// Continue to check timeout
	default:
		// Skip timeout check for terminal states (Completed/Failed)
		return
	}

	timeoutTime := tsoutil.PhysicalTime(job.GetTimeoutTs())
	if job.GetTimeoutTs() == 0 || time.Now().Before(timeoutTime) {
		return
	}

	mlog.Warn(c.ctx, "copy segment job timeout",
		mlog.FieldJobID(job.GetJobId()),
		mlog.Time("timeoutTime", timeoutTime))
	if err := c.copyMeta.UpdateJobStateAndReleaseRef(c.ctx, job.GetJobId(),
		UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed),
		UpdateCopyJobReason("timeout")); err != nil {
		mlog.Error(c.ctx, "failed to update timed-out job state to Failed",
			mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
	}
}

// checkGC performs garbage collection for completed/failed jobs.
//
// Jobs and tasks are retained for a configurable duration (CopySegmentTaskRetention)
// to allow users to query job status. After retention expires, they are removed
// from metadata store.
//
// Process flow:
//  1. Check if job is in terminal state (Completed/Failed)
//  2. Check if cleanup time has passed
//  3. For each task:
//     a. Skip if job failed and task has segments in metadata (wait for cleanup)
//     b. Drop the task on its worker if it is still assigned, and retry later if that fails
//     c. Remove task from metadata
//  4. If all tasks removed, remove job from metadata
//
// Why wait conditions:
//   - Failed jobs with segments: Wait for segment cleanup before removing task metadata
//   - Tasks on nodes: Must be dropped on the worker before the record is removed
//   - This ensures all resources are properly cleaned before removing metadata
//
// Retention period: Configured by CopySegmentTaskRetention parameter (default: 10800s = 3 hours)
func (c *Checker) CheckGC(job CopySegmentJob) {
	// Only GC terminal states
	if job.GetState() != datapb.CopySegmentJobState_CopySegmentJobCompleted &&
		job.GetState() != datapb.CopySegmentJobState_CopySegmentJobFailed {
		return
	}
	// Retry releasing any lingering snapshot pin if the initial unpin failed
	// or DataCoord restarted after persisting the terminal state. Already-released
	// pins fast-path out in memory without writing to catalog.
	if job.GetPinId() > 0 && c.SnapshotSource != nil {
		if unpinCollID, unpinName, remaining, err := c.SnapshotSource.UnpinSnapshot(c.ctx, job.GetPinId()); err != nil {
			if c.SnapshotSource.IsPinActive(job.GetPinId()) {
				mlog.Warn(c.ctx, "failed to unpin active source snapshot pin for terminal job, will retry on next tick",
					mlog.FieldJobID(job.GetJobId()),
					mlog.Int64("pinID", job.GetPinId()),
					mlog.Int64("sourceCollectionID", job.GetSourceCollectionId()),
					mlog.String("snapshot", job.GetSnapshotName()),
					mlog.Err(err))
				return
			}
			mlog.Warn(c.ctx, "failed to unpin expired or missing source snapshot pin for terminal job, continuing GC",
				mlog.FieldJobID(job.GetJobId()),
				mlog.Int64("pinID", job.GetPinId()),
				mlog.Int64("sourceCollectionID", job.GetSourceCollectionId()),
				mlog.String("snapshot", job.GetSnapshotName()),
				mlog.Err(err))
		} else if unpinName != "" {
			SetSnapshotActivePinsGauge(unpinCollID, unpinName, remaining)
			mlog.Info(c.ctx, "unpinned source snapshot for terminal job on checker retry",
				mlog.FieldJobID(job.GetJobId()),
				mlog.Int64("pinID", job.GetPinId()),
				mlog.Int64("sourceCollectionID", job.GetSourceCollectionId()),
				mlog.String("snapshot", job.GetSnapshotName()),
				mlog.Int("remainingPins", remaining))
			// Older jobs may already be past their deadline when the pin is released.
			if c.copyMeta != nil {
				if err := c.copyMeta.UpdateJob(c.ctx, job.GetJobId(), UpdateCopyJobCleanupTs()); err != nil {
					mlog.Warn(c.ctx, "failed to update cleanup ts after unpinning source snapshot",
						mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
				}
			}
			return
		}
	}

	cleanupTime := tsoutil.PhysicalTime(job.GetCleanupTs())
	if time.Now().After(cleanupTime) {
		log := mlog.With(mlog.FieldJobID(job.GetJobId()))
		GCRetention := Params.DataCoordCfg.CopySegmentTaskRetention.GetAsDuration(time.Second)
		log.Info(c.ctx, "copy segment job has reached GC retention",
			mlog.Time("cleanupTime", cleanupTime), mlog.Duration("GCRetention", GCRetention))

		tasks := c.copyMeta.GetTasksByJobID(c.ctx, job.GetJobId())
		shouldRemoveJob := true

		for _, task := range tasks {
			// Wait for the inspector to drop every target segment of a failed job;
			// dropped targets are then owned by segment GC.
			if job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed {
				hasSegments := false
				for _, mapping := range task.GetIdMappings() {
					segment := c.meta.GetSegment(c.ctx, mapping.GetTargetSegmentId())
					if segment != nil && segment.GetState() != commonpb.SegmentState_Dropped {
						hasSegments = true
						break
					}
				}
				if hasSegments {
					shouldRemoveJob = false
					continue
				}
			}

			// The scheduler drops a finished task on its worker only once. If that did
			// not succeed, the task is still assigned to the node, so drop it here.
			if nodeID := task.GetNodeId(); nodeID != meta.NullNodeID {
				if err := c.Cluster.DropCopySegment(nodeID, task.GetTaskId()); err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
					log.Warn(c.ctx, "failed to drop copy segment task on datanode during GC, will retry",
						WrapCopySegmentTaskLog(task, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
					// The job has to stay, so do not wait for its other tasks in this tick.
					return
				}
			}

			// Remove task from metadata
			err := c.copyMeta.RemoveTask(c.ctx, task.GetTaskId())
			if err != nil {
				log.Warn(c.ctx, "failed to remove copy segment task during GC",
					WrapCopySegmentTaskLog(task, mlog.Err(err))...)
				shouldRemoveJob = false
				continue
			}
			log.Info(c.ctx, "copy segment task removed", WrapCopySegmentTaskLog(task)...)
		}

		// Remove job only if all tasks removed
		if !shouldRemoveJob {
			return
		}

		err := c.copyMeta.RemoveJob(c.ctx, job.GetJobId())
		if err != nil {
			log.Warn(c.ctx, "failed to remove copy segment job", mlog.Err(err))
			return
		}
		log.Info(c.ctx, "copy segment job removed")
	}
}
