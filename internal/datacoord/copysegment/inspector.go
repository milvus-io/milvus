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
	"container/list"
	"context"
	"sort"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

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

	closeOnce sync.Once
	closeChan chan struct{}
	preloads  *snapshotLoadQueue
}

// Only the inspector drains the queue. A job owns one cache across metadata
// clones, so a task retry and a checker poll cannot queue it twice.
type snapshotLoadQueue struct {
	mu      sync.Mutex
	waiting list.List
	wake    chan struct{}
}

type snapshotLoadRequest struct {
	cache  *CopySegmentSnapshotCache
	loader snapshotLoader
}

func (q *snapshotLoadQueue) notify() {
	if q != nil {
		select {
		case q.wake <- struct{}{}:
		default:
		}
	}
}

// Called with the cache lock held. Never hold the queue lock while taking
// a cache lock, starting I/O or waiting for a permit.
func (q *snapshotLoadQueue) request(c *CopySegmentSnapshotCache, loader snapshotLoader) {
	if c.waiting == nil {
		q.mu.Lock()
		c.waiting = q.waiting.PushBack(snapshotLoadRequest{c, loader})
		q.mu.Unlock()
		q.notify()
	}
}

func (q *snapshotLoadQueue) drain(ctx context.Context) {
	// Cleanup-only inspectors can reload worker assignments without a snapshot loader.
	if q == nil {
		return
	}
	for ctx.Err() == nil {
		q.mu.Lock()
		head := q.waiting.Front()
		if head == nil || !copySnapshotLoadPermits.TryAcquire() {
			q.mu.Unlock()
			return
		}
		req := q.waiting.Remove(head).(snapshotLoadRequest)
		q.mu.Unlock()

		c := req.cache
		c.mu.Lock()
		c.waiting = nil
		if c.closed || c.inFlight != nil || c.data != nil || (c.lifecycleCtx != nil && c.lifecycleCtx.Err() != nil) {
			c.mu.Unlock()
			copySnapshotLoadPermits.Release()
			continue
		}
		c.startLoadLocked(ctx, req.loader)
		c.mu.Unlock()
	}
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
	// DataCoord constructs the inspector before starting the checker and
	// scheduler. Attach recovered jobs here and future jobs in AddJob.
	q := &snapshotLoadQueue{wake: make(chan struct{}, 1)}
	if m, ok := copyMeta.(*Meta); ok {
		m.mu.Lock()
		if m.preloads == nil {
			m.preloads = q
			for _, job := range m.Jobs {
				job.(*Job).SnapshotCache.bind(m.loaderCtx, q)
			}
		}
		q = m.preloads
		m.mu.Unlock()
	}
	return &Inspector{
		Ctx:       ctx,
		Meta:      mt,
		CopyMeta:  copyMeta,
		Scheduler: scheduler,
		closeChan: make(chan struct{}),
		preloads:  q,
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
		case <-s.preloads.wake:
			s.preloads.drain(s.Ctx)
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
			s.prewarmSnapshotForPending(job)
		}
	}
	s.preloads.drain(s.Ctx)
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

	for _, job := range jobs {
		checked, loading := false, false
		for _, task := range s.CopyMeta.GetTasksByJobID(s.Ctx, job.GetJobId()) {
			switch task.GetState() {
			case datapb.CopySegmentTaskState_CopySegmentTaskPending:
				if !checked {
					loading = s.prewarmSnapshotForPending(job)
					checked = true
				}
				if !loading {
					s.processPending(task)
				}
			case datapb.CopySegmentTaskState_CopySegmentTaskFailed:
				s.ProcessFailed(task)
			}
		}
	}
	s.preloads.drain(s.Ctx)
}

func (s *Inspector) prewarmSnapshotForPending(job CopySegmentJob) bool {
	m, ok := s.CopyMeta.(*Meta)
	if !ok || m.SnapshotMeta == nil || job == nil ||
		job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed ||
		job.GetState() == datapb.CopySegmentJobState_CopySegmentJobCompleted {
		return false
	}
	j, ok := job.(*Job)
	if !ok || j.SnapshotCache == nil {
		return false
	}
	var readIndexes snapshotstorage.ManifestIndexReader
	var readMeta snapshotstorage.ManifestSnapshotMetaReader
	if s.Meta != nil {
		readIndexes = s.Meta.ReadManifestIndexesWithIO
		readMeta = s.Meta.ReadManifestSnapshotMetaWithIO
	}
	_, _, _, err := j.SnapshotCache.load(s.Ctx, true, true, newCopySnapshotLoader(job, m.SnapshotMeta, readIndexes, readMeta))
	if err == nil || IsPermanentSnapshotError(err) {
		return false
	}
	if !errors.Is(err, errCopySnapshotLoading) && !errors.Is(err, context.Canceled) {
		if job.GetExternal() {
			err = snapshotstorage.RedactExternalError(err, job.GetExternalSpec())
		}
		mlog.RatedWarn(s.Ctx, 1, "retrying copy segment snapshot preload", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
	}
	return true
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
