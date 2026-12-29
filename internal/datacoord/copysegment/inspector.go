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
	"sort"
	"sync"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

// Copy Segment Task Inspector
//
// The inspector is responsible for task-level scheduling and failure handling during
// snapshot restore operations. It runs in a periodic loop to monitor task states and
// take appropriate actions.
//
// RESPONSIBILITIES:
// 1. Reload InProgress tasks to scheduler on DataCoord restart (idempotent recovery)
// 2. Enqueue Pending tasks to the global task scheduler for execution
// 3. Clean up target segments when tasks fail (drop incomplete segments)
//
// TASK STATE TRANSITIONS:
// Pending → InProgress (inspector enqueues to scheduler)
// InProgress → Completed/Failed (datanode reports execution result)
// Failed → Dropped (inspector drops target segments)
//
// INSPECTION INTERVAL:
// Configured by Params.DataCoordCfg.CopySegmentCheckInterval (default: 2 seconds)
//
// COORDINATION:
// - Works with CopySegmentChecker which manages job-level state machine
// - Uses GlobalScheduler to dispatch tasks to DataNodes
// - Updates segment metadata to mark failed segments as Dropped

// ===========================================================================================
// Inspector Interface and Implementation
// ===========================================================================================

// CopySegmentInspector defines the interface for task-level scheduling and monitoring.
type CopySegmentInspector interface {
	// Start begins the periodic inspection loop in a background goroutine.
	// It first reloads any InProgress tasks from metadata, then enters the inspection loop.
	Start()

	// Close gracefully stops the inspector, ensuring no goroutine leaks.
	// Safe to call multiple times (uses sync.Once).
	Close()
}

// copySegmentInspector implements the CopySegmentInspector interface.
type Inspector struct {
	Ctx       context.Context      // Context for cancellation and logging
	Meta      *meta.Meta           // Segment metadata (for dropping failed target segments)
	CopyMeta  CopySegmentMeta      // Copy job and task metadata
	Scheduler task.GlobalScheduler // Task scheduler for dispatching to DataNodes

	closeOnce        sync.Once     // Ensures Close is idempotent
	closeChan        chan struct{} // Channel to signal inspector shutdown
	lastPrewarmJobID int64         // Rotating cursor to prevent permit starvation across jobs
}

// ===========================================================================================
// Constructor
// ===========================================================================================

// NewCopySegmentInspector creates a new inspector instance.
//
// Parameters:
//   - ctx: Context for cancellation and logging
//   - meta: Segment metadata for updating segment states
//   - copyMeta: Copy job and task metadata store
//   - scheduler: Global task scheduler for dispatching tasks
//
// Returns:
//
//	A new CopySegmentInspector instance ready to Start.
func NewCopySegmentInspector(
	ctx context.Context,
	mt *meta.Meta,
	copyMeta CopySegmentMeta,
	scheduler task.GlobalScheduler,
) CopySegmentInspector {
	return &Inspector{
		Ctx:       ctx,
		Meta:      mt,
		CopyMeta:  copyMeta,
		Scheduler: scheduler,
		closeChan: make(chan struct{}),
	}
}

// ===========================================================================================
// Lifecycle Management
// ===========================================================================================

// Start begins the periodic inspection loop.
//
// Process flow:
//  1. Reload InProgress tasks from metadata (for recovery after DataCoord restart)
//  2. Log inspection interval for observability
//  3. Enter periodic inspection loop:
//     a. Wait for ticker or close signal
//     b. Run inspect() to process all pending/failed tasks
//     c. Repeat until Close() is called
//
// Why this design:
// - Reloading ensures tasks don't get lost on DataCoord restart
// - Periodic inspection handles tasks that may have been missed during transitions
// - Separate ticker allows tuning inspection frequency independently
func (s *Inspector) Start() {
	// Reload tasks on startup for idempotent recovery
	s.ReloadFromMeta()

	// Log inspection interval for observability
	inspectInterval := Params.DataCoordCfg.CopySegmentCheckInterval.GetAsDuration(time.Second)
	mlog.Info(s.Ctx, "start copy segment inspector", mlog.Duration("inspectInterval", inspectInterval))

	ticker := time.NewTicker(inspectInterval)
	defer ticker.Stop()

	// One cleanup worker bounds storage work independently of task dispatch.
	// Pending cleanup lives in metadata, so there is no in-memory work queue.
	cleanupCtx, cancelCleanup := context.WithCancel(s.Ctx)
	cleanupDone := make(chan struct{})
	go func() {
		defer close(cleanupDone)
		s.runCleanup(cleanupCtx, inspectInterval)
	}()
	defer func() {
		cancelCleanup()
		<-cleanupDone
	}()

	for {
		select {
		case <-s.closeChan:
			mlog.Info(s.Ctx, "copy segment inspector exited")
			return
		case <-ticker.C:
			s.inspect()
		}
	}
}

// Close gracefully shuts down the inspector.
//
// This signals the inspection loop to exit and ensures the goroutine terminates.
// Safe to call multiple times (uses sync.Once internally).
func (s *Inspector) Close() {
	s.closeOnce.Do(func() {
		if m, ok := s.CopyMeta.(*Meta); ok {
			m.CloseSnapshotCaches()
		}
		close(s.closeChan)
	})
}

// ===========================================================================================
// Task Recovery and Inspection
// ===========================================================================================

// reloadFromMeta reloads InProgress tasks to scheduler on DataCoord restart.
//
// Process flow:
//  1. Retrieve all copy segment jobs from metadata
//  2. Sort jobs by ID for deterministic processing order
//  3. For each job, retrieve all associated tasks
//  4. Enqueue any InProgress tasks to the scheduler
//  5. Log the number of jobs processed for observability
//
// Why this is needed:
// - DataCoord may restart while tasks are executing on DataNodes
// - InProgress tasks need to be re-added to scheduler to continue monitoring
// - This ensures no tasks are orphaned after restart
//
// Idempotency:
// - Safe to call multiple times (scheduler handles duplicate enqueues)
// - Only InProgress tasks are reloaded (Pending will be handled by inspect loop)
func (s *Inspector) ReloadFromMeta() {
	// Retrieve all jobs (no filters)
	jobs := s.CopyMeta.GetJobBy(s.Ctx)
	sort.Slice(jobs, func(i, j int) bool {
		return jobs[i].GetJobId() < jobs[j].GetJobId()
	})

	for _, job := range jobs {
		tasks := s.CopyMeta.GetTasksByJobID(s.Ctx, job.GetJobId())
		hasInProgress := false
		for _, task := range tasks {
			// Failed tasks can retain scheduler polling for cleanup admission.
			if task.GetTaskState() == taskcommon.InProgress {
				hasInProgress = true
				s.Scheduler.Enqueue(task)
			}
		}
		if hasInProgress {
			if _, started := s.prewarmSnapshotForPending(job); started {
				s.lastPrewarmJobID = job.GetJobId()
			}
		}
	}
	mlog.Info(s.Ctx, "copy segment inspector reloaded tasks from meta",
		mlog.Int("jobCount", len(jobs)))
}

// inspect runs a single inspection cycle to process all pending and failed tasks.
//
// Process flow:
//  1. Retrieve all copy segment jobs from metadata
//  2. Sort jobs by ID for deterministic processing order
//  3. For each job, retrieve all associated tasks
//  4. Process tasks based on state:
//     - Pending: Enqueue to scheduler for execution
//     - Failed: Drop target segments to clean up incomplete data
//
// Why periodic inspection:
// - Tasks may transition to Pending state at any time (when checker creates them)
// - Failed tasks need prompt cleanup to prevent orphaned segments
// - Periodic inspection ensures no tasks are missed during state transitions
func (s *Inspector) inspect() {
	// Retrieve all jobs (no filters)
	jobs := s.CopyMeta.GetJobBy(s.Ctx)
	sort.Slice(jobs, func(i, j int) bool {
		return jobs[i].GetJobId() < jobs[j].GetJobId()
	})

	tasksByJob := make([][]CopySegmentTask, len(jobs))
	hasPendingByJob := make([]bool, len(jobs))
	for i, job := range jobs {
		tasks := s.CopyMeta.GetTasksByJobID(s.Ctx, job.GetJobId())
		tasksByJob[i] = tasks
		for _, task := range tasks {
			if task.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskPending {
				hasPendingByJob[i] = true
				break
			}
		}
	}

	// Rotate the prewarm starting point across ticks so retrying jobs cannot
	// monopolize copySnapshotLoadPermits and starve higher-ID healthy jobs.
	skipPending := make([]bool, len(jobs))
	if len(jobs) > 0 {
		start := sort.Search(len(jobs), func(i int) bool {
			return jobs[i].GetJobId() > s.lastPrewarmJobID
		})
		if start >= len(jobs) {
			start = 0
		}
		for offset := 0; offset < len(jobs); offset++ {
			idx := (start + offset) % len(jobs)
			if !hasPendingByJob[idx] {
				continue
			}
			loading, started := s.prewarmSnapshotForPending(jobs[idx])
			skipPending[idx] = loading
			if started {
				s.lastPrewarmJobID = jobs[idx].GetJobId()
			}
		}
	}

	for i := range jobs {
		for _, task := range tasksByJob[i] {
			switch task.GetState() {
			case datapb.CopySegmentTaskState_CopySegmentTaskPending:
				if !skipPending[i] {
					s.processPending(task)
				}
			case datapb.CopySegmentTaskState_CopySegmentTaskFailed:
				s.ProcessFailed(task)
			}
		}
	}
}

func (s *Inspector) prewarmSnapshotForPending(job CopySegmentJob) (loading bool, started bool) {
	if job == nil ||
		job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed ||
		job.GetState() == datapb.CopySegmentJobState_CopySegmentJobCompleted {
		return false, false
	}
	m, ok := s.CopyMeta.(*Meta)
	if !ok || m.SnapshotMeta == nil {
		return false, false
	}
	concreteJob, ok := job.(*Job)
	if !ok || concreteJob.SnapshotCache == nil {
		return false, false
	}
	var readIndexes snapshotstorage.ManifestIndexReader
	var readMeta snapshotstorage.ManifestSnapshotMetaReader
	if s.Meta != nil {
		readIndexes = s.Meta.ReadManifestIndexesWithIO
		readMeta = s.Meta.ReadManifestSnapshotMetaWithIO
	}
	loading, started, transientErr := concreteJob.SnapshotCache.prewarm(
		s.Ctx,
		newCopySnapshotLoader(job, m.SnapshotMeta, readIndexes, readMeta),
	)
	if transientErr != nil {
		if job.GetExternal() {
			transientErr = snapshotstorage.RedactExternalError(transientErr, job.GetExternalSpec())
		}
		mlog.Warn(s.Ctx, "retrying copy segment snapshot preload",
			mlog.FieldJobID(job.GetJobId()),
			mlog.Err(transientErr))
	}
	return loading, started
}

// ===========================================================================================
// Task State Processing
// ===========================================================================================

// processPending enqueues a pending task to the scheduler for execution.
//
// Process flow:
//  1. Enqueue task to global scheduler
//  2. Scheduler will assign task to available DataNode
//  3. DataNode executes CopySegmentTask and reports results
//
// Why this design:
// - Decouples task scheduling from task execution
// - Scheduler handles load balancing across DataNodes
// - Enables concurrent execution of multiple tasks
//
// Idempotency:
// - Safe to enqueue same task multiple times (scheduler handles duplicates)
// - Task state will transition to InProgress when actually dispatched
func (s *Inspector) processPending(task CopySegmentTask) {
	s.Scheduler.Enqueue(task)
}

// processFailed handles cleanup for failed copy segment tasks.
//
// Process flow:
//  1. Iterate through all segment ID mappings in the task
//  2. For each target segment:
//     a. Retrieve segment metadata
//     b. Mark segment as Dropped if it exists and is not already Dropped
//     c. Log success/failure of drop operation
//
// Why drop target segments:
// - Failed tasks may have partially copied data to target segments
// - Incomplete segments should not be visible to queries
// - Dropping ensures consistent state and prevents data corruption
//
// Error handling:
// - Logs warnings if drop fails but continues processing other segments
// - Failed drops will be retried on next inspection cycle
func (s *Inspector) ProcessFailed(task CopySegmentTask) {
	if group := s.Meta.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, task.GetTaskId(), ""); group != nil {
		if group.State == model.SegmentChangeStateCommitted {
			return
		}
		if err := s.Meta.AbortProducerChange(s.Ctx, group, "copy task failed"); err != nil {
			mlog.Warn(s.Ctx, "cannot reclaim failed copy publication", mlog.FieldTaskID(task.GetTaskId()), mlog.Err(err))
			return
		}
	}
	// Drop target segments if copy failed
	for _, mapping := range task.GetIdMappings() {
		targetSegID := mapping.GetTargetSegmentId()
		segment := s.Meta.GetSegment(s.Ctx, targetSegID)
		if segment == nil || segment.GetState() == commonpb.SegmentState_Dropped {
			continue
		}

		op := meta.UpdateStatusOperator(targetSegID, commonpb.SegmentState_Dropped)
		err := s.Meta.UpdateSegmentsInfo(s.Ctx, op)
		if err != nil {
			mlog.Warn(s.Ctx, "failed to drop target segment after copy task failed",
				WrapCopySegmentTaskLog(task, mlog.Int64("segmentID", targetSegID), mlog.Err(err))...)
		} else {
			mlog.Info(s.Ctx, "dropped target segment after copy task failed",
				WrapCopySegmentTaskLog(task, mlog.Int64("segmentID", targetSegID))...)
		}
	}
}

func (s *Inspector) runCleanup(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, copyTask := range s.CopyMeta.GetTaskBy(ctx, func(t CopySegmentTask) bool {
				return t.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskFailed && t.GetCleanupRequired()
			}) {
				if ctx.Err() != nil {
					return
				}
				if err := CleanupRejectedCopy(ctx, copyTask, s.Meta, s.CopyMeta); err != nil {
					mlog.Warn(ctx, "retry rejected copy cleanup", mlog.FieldTaskID(copyTask.GetTaskId()), mlog.Err(err))
				}
			}
		}
	}
}
