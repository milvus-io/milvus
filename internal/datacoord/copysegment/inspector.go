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

	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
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
	cancel    context.CancelFunc   // Cancels Ctx on Close to unblock bounded meta writes
	Meta      *meta.Meta           // Segment metadata (for dropping failed target segments)
	CopyMeta  CopySegmentMeta      // Copy job and task metadata
	Scheduler task.GlobalScheduler // Task scheduler for dispatching to DataNodes

	closeOnce sync.Once     // Ensures Close is idempotent
	closeChan chan struct{} // Channel to signal inspector shutdown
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
	if ctx == nil {
		ctx = context.TODO()
	}
	childCtx, cancel := context.WithCancel(ctx) //nolint:gosec // G118: cancel is stored in struct and called in Close()
	return &Inspector{
		Ctx:       childCtx,
		cancel:    cancel,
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
		if s.cancel != nil {
			s.cancel()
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
		for _, task := range tasks {
			// Failed tasks can retain scheduler polling for cleanup admission.
			if task.GetTaskState() == taskcommon.InProgress {
				s.Scheduler.Enqueue(task)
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

	for _, job := range jobs {
		isLegacy := isLegacyUpgradeCopyJob(job)
		tasks := s.CopyMeta.GetTasksByJobID(s.Ctx, job.GetJobId())
		if isLegacy {
			hasFailedTask := false
			for _, task := range tasks {
				if task.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskFailed {
					hasFailedTask = true
					break
				}
			}
			if job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed || hasFailedTask {
				_ = dropLegacyJobTargets(s.Ctx, s.Meta, s.CopyMeta, job)
			}
			continue
		}
		for _, task := range tasks {
			switch task.GetState() {
			case datapb.CopySegmentTaskState_CopySegmentTaskPending:
				s.processPending(task)
			case datapb.CopySegmentTaskState_CopySegmentTaskFailed:
				s.ProcessFailed(task)
			}
		}
	}
}

// FenceLegacyUpgradeTargets drops uncommitted target segments of non-Completed
// pre-master CopySegmentJobs before DataView recovery and query serving.
// Non-L0 targets are always dropped before L0 targets, and any Flushed L0
// segment whose deletes still apply to a retained live non-L0 segment (a
// COMMITTED sibling task target or a live compaction descendant) is preserved
// rather than dropped.
func FenceLegacyUpgradeTargets(ctx context.Context, mt *meta.Meta, copyMeta CopySegmentMeta) error {
	if mt == nil || copyMeta == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.TODO()
	}
	jobs := copyMeta.GetJobBy(ctx)
	sort.Slice(jobs, func(i, j int) bool {
		return jobs[i].GetJobId() < jobs[j].GetJobId()
	})
	for _, job := range jobs {
		if !isLegacyUpgradeCopyJob(job) || job.GetState() == datapb.CopySegmentJobState_CopySegmentJobCompleted {
			continue
		}
		if err := dropLegacyJobTargets(ctx, mt, copyMeta, job); err != nil {
			return err
		}
	}
	return nil
}

// LegacyUpgradeCopyCollectionIDs returns sorted unique collection IDs owned by
// persisted non-Completed pre-master CopySegmentJobs. Used during startup
// recovery so every affected live collection gets a confirmed DataView rebuild
// even across retries or restarts.
func LegacyUpgradeCopyCollectionIDs(ctx context.Context, copyMeta CopySegmentMeta) []int64 {
	if copyMeta == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.TODO()
	}
	seen := make(map[int64]struct{})
	var collIDs []int64
	for _, job := range copyMeta.GetJobBy(ctx) {
		if !isLegacyUpgradeCopyJob(job) || job.GetState() == datapb.CopySegmentJobState_CopySegmentJobCompleted {
			continue
		}
		collID := job.GetCollectionId()
		if _, ok := seen[collID]; ok {
			continue
		}
		seen[collID] = struct{}{}
		collIDs = append(collIDs, collID)
	}
	sort.Slice(collIDs, func(i, j int) bool { return collIDs[i] < collIDs[j] })
	return collIDs
}

// dropLegacyJobTargets retires all uncommitted target segments of a legacy copy
// job in two strict phases: every non-L0 target across all non-committed tasks
// and uncovered job mappings must be Dropped before any L0 target is dropped.
// Flushed L0 targets—and Importing L0 targets whose delete logs or V3 manifest
// were already copied—that still apply to any remaining live visible non-L0
// segment in the collection (such as a COMMITTED sibling target or a multi-hop
// compaction descendant whose intermediate parent was GC'd) are preserved and
// activated (Flushed, IsImporting=false) so deletes stay active for query
// recovery and L0 compaction.
func dropLegacyJobTargets(ctx context.Context, mt *meta.Meta, copyMeta CopySegmentMeta, job CopySegmentJob) error {
	if mt == nil || copyMeta == nil || job == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.TODO()
	}
	tasks := copyMeta.GetTasksByJobID(ctx, job.GetJobId())
	sort.Slice(tasks, func(i, j int) bool {
		return tasks[i].GetTaskId() < tasks[j].GetTaskId()
	})

	coveredTargets := make(map[int64]struct{}, len(job.GetIdMappings()))
	candidateSeen := make(map[int64]struct{}, len(job.GetIdMappings()))
	var (
		candidateIDs     []int64
		committedTargets []int64
	)
	addCandidate := func(segID int64) {
		if _, ok := candidateSeen[segID]; ok {
			return
		}
		candidateSeen[segID] = struct{}{}
		candidateIDs = append(candidateIDs, segID)
	}

	for _, task := range tasks {
		for _, mapping := range task.GetIdMappings() {
			coveredTargets[mapping.GetTargetSegmentId()] = struct{}{}
		}
		if group := mt.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, task.GetTaskId(), ""); group != nil {
			if group.State == model.SegmentChangeStateCommitted {
				for _, mapping := range task.GetIdMappings() {
					committedTargets = append(committedTargets, mapping.GetTargetSegmentId())
				}
				continue
			}
			if err := abortCopyProducerChange(ctx, mt, task.GetTaskId(), "copy task failed"); err != nil {
				mlog.RatedWarn(ctx, rate.Every(10*time.Second), "cannot reclaim failed copy publication",
					mlog.FieldJobID(job.GetJobId()), mlog.FieldTaskID(task.GetTaskId()), mlog.Err(err))
				return err
			}
			if fresh := mt.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, task.GetTaskId(), ""); fresh != nil && fresh.State == model.SegmentChangeStateCommitted {
				for _, mapping := range task.GetIdMappings() {
					committedTargets = append(committedTargets, mapping.GetTargetSegmentId())
				}
				continue
			}
		}
		for _, mapping := range task.GetIdMappings() {
			addCandidate(mapping.GetTargetSegmentId())
		}
	}
	for _, mapping := range job.GetIdMappings() {
		targetSegID := mapping.GetTargetSegmentId()
		if _, ok := coveredTargets[targetSegID]; ok {
			continue
		}
		addCandidate(targetSegID)
	}
	return dropTargetSegmentsNonL0First(ctx, mt, job.GetJobId(), job.GetCollectionId(), candidateIDs, committedTargets, true)
}

func collectRetainedLegacyNonL0Dependents(ctx context.Context, mt *meta.Meta, collectionID int64, committedTargets []int64) []*meta.SegmentInfo {
	var retained []*meta.SegmentInfo
	retainedSeen := make(map[int64]struct{})
	addRetained := func(seg *meta.SegmentInfo) {
		if seg == nil || seg.GetLevel() == datapb.SegmentLevel_L0 || seg.GetState() == commonpb.SegmentState_Dropped {
			return
		}
		if _, ok := retainedSeen[seg.GetID()]; ok {
			return
		}
		retainedSeen[seg.GetID()] = struct{}{}
		retained = append(retained, seg)
	}

	for _, segID := range committedTargets {
		addRetained(mt.GetSegment(ctx, segID))
	}

	// Called after all uncommitted non-L0 targets of the legacy job are Dropped.
	// Conservatively retain matching copied L0 deletes whenever any live visible
	// (!IsImporting) non-L0 segment remains in the collection, covering multi-hop
	// compaction descendants even after intermediate parents are removed by GC.
	for _, seg := range mt.SelectSegments(ctx, meta.WithCollection(collectionID)) {
		if seg == nil || seg.GetIsImporting() {
			continue
		}
		addRetained(seg)
	}
	return retained
}

func l0AppliesToSegment(l0, seg *meta.SegmentInfo) bool {
	if l0 == nil || seg == nil {
		return false
	}
	if l0.GetInsertChannel() != "" && seg.GetInsertChannel() != "" && l0.GetInsertChannel() != seg.GetInsertChannel() {
		return false
	}
	return l0.GetPartitionID() == common.AllPartitionsID || l0.GetPartitionID() == seg.GetPartitionID()
}

func hasRetainedDependentForL0(l0 *meta.SegmentInfo, retainedDependents []*meta.SegmentInfo) bool {
	for _, dep := range retainedDependents {
		if l0AppliesToSegment(l0, dep) {
			return true
		}
	}
	return false
}

// hasCopiedL0Deletes reports whether an L0 segment already holds persisted
// delete logs or a committed V3 manifest from a completed worker copy.
func hasCopiedL0Deletes(seg *meta.SegmentInfo) (bool, error) {
	if seg == nil || seg.GetLevel() != datapb.SegmentLevel_L0 {
		return false, nil
	}
	for _, field := range seg.GetDeltalogs() {
		if len(field.GetBinlogs()) > 0 {
			return true, nil
		}
	}
	return meta.HasCommittedManifest(seg)
}

func liveCopiedL0Deletes(seg *meta.SegmentInfo, collectionID int64) (bool, error) {
	if seg == nil || seg.GetCollectionID() != collectionID || !meta.IsFlushState(seg.GetState()) ||
		seg.GetIsImporting() || seg.GetIsInvisible() {
		return false, nil
	}
	return hasCopiedL0Deletes(seg)
}

type legacyCopyL0 struct {
	segment *meta.SegmentInfo
	err     error
}

// LegacyCopyL0s is a snapshot of visible L0 targets from legacy restores.
// Their source deletes are absent from the target channel's TransformLog,
// regardless of how their timestamps compare to a data segment's replay cursor.
type LegacyCopyL0s []legacyCopyL0

// SnapshotLegacyCopyL0s follows job mappings, excluding ordinary WAL-backed L0s.
func SnapshotLegacyCopyL0s(ctx context.Context, mt *meta.Meta, copyMeta CopySegmentMeta, collectionID int64) LegacyCopyL0s {
	if copyMeta == nil {
		return nil
	}
	var targets LegacyCopyL0s
	for _, job := range copyMeta.GetJobBy(ctx, WithCopyJobCollectionID(collectionID), isLegacyUpgradeCopyJob) {
		for _, mapping := range job.GetIdMappings() {
			seg := mt.GetSegment(ctx, mapping.GetTargetSegmentId())
			if has, err := liveCopiedL0Deletes(seg, collectionID); err != nil || has {
				targets = append(targets, legacyCopyL0{segment: seg, err: err})
			}
		}
	}
	return targets
}

// HasDeletesFor uses the same partition and payload rules as upgrade recovery.
func (targets LegacyCopyL0s) HasDeletesFor(segment *meta.SegmentInfo) (bool, error) {
	if segment.GetLevel() == datapb.SegmentLevel_L0 {
		return false, nil
	}
	hasDeletes := false
	for _, l0 := range targets {
		if !l0AppliesToSegment(l0.segment, segment) {
			continue
		}
		// A pending compaction must not mask a malformed manifest.
		if l0.err != nil {
			return false, l0.err
		}
		hasDeletes = true
	}
	return hasDeletes, nil
}

func isLiveVisibleFlushedNonL0(seg *meta.SegmentInfo) bool {
	return seg != nil &&
		seg.GetLevel() != datapb.SegmentLevel_L0 &&
		meta.IsFlushState(seg.GetState()) &&
		!seg.GetIsInvisible() &&
		!seg.GetIsImporting() &&
		!seg.GetIsFake()
}

// collectIncompleteCompactionOutputs returns live visible flushed non-L0
// compaction outputs in collectionID that reference at least one live parent in
// nonL0CandidateIDs while every direct parent in CompactionFrom is still live
// visible flushed (matching RetrieveSegment's incomplete-output rule). Outputs
// are ordered children-before-parents so dropping them before nonL0CandidateIDs
// preserves the original parent evidence across partial failures and restarts.
func collectIncompleteCompactionOutputs(ctx context.Context, mt *meta.Meta, collectionID int64, nonL0CandidateIDs []int64) []int64 {
	affectedParents := make(map[int64]struct{}, len(nonL0CandidateIDs))
	for _, segID := range nonL0CandidateIDs {
		if isLiveVisibleFlushedNonL0(mt.GetSegment(ctx, segID)) {
			affectedParents[segID] = struct{}{}
		}
	}
	if len(affectedParents) == 0 {
		return nil
	}
	var compactedChildren []*meta.SegmentInfo
	for _, seg := range mt.SelectSegments(ctx, meta.WithCollection(collectionID)) {
		if isLiveVisibleFlushedNonL0(seg) && len(seg.GetCompactionFrom()) > 0 {
			compactedChildren = append(compactedChildren, seg)
		}
	}
	if len(compactedChildren) == 0 {
		return nil
	}
	sort.Slice(compactedChildren, func(i, j int) bool {
		return compactedChildren[i].GetID() < compactedChildren[j].GetID()
	})

	incompleteSet := make(map[int64]struct{})
	var incompleteOrder []int64
	for progress := true; progress; {
		progress = false
		for _, child := range compactedChildren {
			if _, seen := incompleteSet[child.GetID()]; seen {
				continue
			}
			touchesAffected := false
			allParentsLive := true
			for _, parentID := range child.GetCompactionFrom() {
				if _, ok := affectedParents[parentID]; ok {
					touchesAffected = true
				}
				if !isLiveVisibleFlushedNonL0(mt.GetSegment(ctx, parentID)) {
					allParentsLive = false
					break
				}
			}
			if !touchesAffected || !allParentsLive {
				continue
			}
			incompleteSet[child.GetID()] = struct{}{}
			incompleteOrder = append(incompleteOrder, child.GetID())
			affectedParents[child.GetID()] = struct{}{}
			progress = true
		}
	}
	for i, j := 0, len(incompleteOrder)-1; i < j; i, j = i+1, j-1 {
		incompleteOrder[i], incompleteOrder[j] = incompleteOrder[j], incompleteOrder[i]
	}
	return incompleteOrder
}

func dropTargetSegmentsNonL0First(ctx context.Context, mt *meta.Meta, jobID, collectionID int64, targetSegIDs, committedTargets []int64, preserveDependentL0 bool) error {
	var (
		droppedCount     int
		activatedL0Count int
		firstErr         error
		nonL0IDs         []int64
		l0IDs            []int64
	)
	for _, segID := range targetSegIDs {
		segment := mt.GetSegment(ctx, segID)
		if segment == nil {
			continue
		}
		if segment.GetLevel() == datapb.SegmentLevel_L0 {
			l0IDs = append(l0IDs, segID)
			continue
		}
		nonL0IDs = append(nonL0IDs, segID)
	}
	// Before retiring any live non-L0 target, fence incomplete compaction
	// outputs whose direct parents are all still live Flushed; otherwise
	// dropping a mapped parent would alter RetrieveSegment's parent-presence
	// evidence and expose an interrupted compaction output. Stop on the first
	// error so every ancestor in a multi-hop chain stays live for retry/restart.
	for _, childID := range collectIncompleteCompactionOutputs(ctx, mt, collectionID, nonL0IDs) {
		dropped, err := dropSingleTargetSegment(ctx, mt, jobID, childID)
		if dropped {
			droppedCount++
		}
		if err != nil {
			if droppedCount > 0 {
				mlog.Info(ctx, "partially dropped incomplete compaction outputs after copy failure, deferring remaining outputs and parents",
					mlog.FieldJobID(jobID), mlog.Int("droppedCount", droppedCount))
			}
			return err
		}
	}
	for _, segID := range nonL0IDs {
		dropped, err := dropSingleTargetSegment(ctx, mt, jobID, segID)
		if dropped {
			droppedCount++
		}
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		if droppedCount > 0 {
			mlog.Info(ctx, "partially dropped non-L0 target segments after copy failure, deferring L0",
				mlog.FieldJobID(jobID), mlog.Int("droppedCount", droppedCount))
		}
		return firstErr
	}
	var retainedDependents []*meta.SegmentInfo
	if preserveDependentL0 && len(l0IDs) > 0 {
		retainedDependents = collectRetainedLegacyNonL0Dependents(ctx, mt, collectionID, committedTargets)
	}
	// Only retire L0 segments after every non-L0 target is confirmed Dropped/absent.
	// Preserve any Flushed L0—or Importing L0 with persisted copied deletes—whose
	// deletes still apply to a retained live non-L0 segment.
	for _, segID := range l0IDs {
		segment := mt.GetSegment(ctx, segID)
		if segment == nil {
			continue
		}
		if hasRetainedDependentForL0(segment, retainedDependents) {
			preserve := segment.GetState() == commonpb.SegmentState_Flushed
			if !preserve && segment.GetState() == commonpb.SegmentState_Importing {
				hasDeletes, err := hasCopiedL0Deletes(segment)
				if err != nil {
					mlog.RatedWarn(ctx, rate.Every(10*time.Second), "failed to inspect legacy L0 manifest before retirement",
						mlog.FieldJobID(jobID), mlog.FieldSegmentID(segID), mlog.Err(err))
					if firstErr == nil {
						firstErr = err
					}
					continue
				}
				preserve = hasDeletes
			}
			if preserve {
				var ops []meta.UpdateOperator
				if segment.GetState() != commonpb.SegmentState_Flushed {
					ops = append(ops, meta.UpdateStatusOperator(segID, commonpb.SegmentState_Flushed))
				}
				if segment.GetIsImporting() {
					ops = append(ops, meta.UpdateIsImporting(segID, false))
				}
				if len(ops) > 0 {
					if err := mt.UpdateSegmentsInfo(ctx, ops...); err != nil {
						mlog.RatedWarn(ctx, rate.Every(10*time.Second), "failed to activate preserved legacy L0 segment",
							mlog.FieldJobID(jobID), mlog.FieldSegmentID(segID), mlog.Err(err))
						if firstErr == nil {
							firstErr = err
						}
					} else {
						activatedL0Count++
					}
				}
				continue
			}
		}
		dropped, err := dropSingleTargetSegment(ctx, mt, jobID, segID)
		if dropped {
			droppedCount++
		}
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if droppedCount > 0 || activatedL0Count > 0 {
		mlog.Info(ctx, "reconciled target segments for failed copy job",
			mlog.FieldJobID(jobID),
			mlog.Int("droppedCount", droppedCount),
			mlog.Int("activatedL0Count", activatedL0Count))
	}
	return firstErr
}

func dropSingleTargetSegment(ctx context.Context, mt *meta.Meta, jobID, targetSegID int64) (bool, error) {
	segment := mt.GetSegment(ctx, targetSegID)
	if segment == nil || (segment.GetState() == commonpb.SegmentState_Dropped && !segment.GetIsImporting()) {
		return false, nil
	}
	err := mt.UpdateSegmentsInfo(ctx,
		meta.UpdateStatusOperator(targetSegID, commonpb.SegmentState_Dropped),
		meta.UpdateIsImporting(targetSegID, false))
	if err != nil {
		mlog.RatedWarn(ctx, rate.Every(10*time.Second), "failed to drop target segment after copy task failed",
			mlog.FieldJobID(jobID), mlog.FieldSegmentID(targetSegID), mlog.Err(err))
		return false, err
	}
	return true, nil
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
	ctx := s.Ctx
	if ctx == nil {
		ctx = context.TODO()
	}
	if group := s.Meta.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, task.GetTaskId(), ""); group != nil {
		if group.State == model.SegmentChangeStateCommitted {
			return
		}
		if err := abortCopyProducerChange(ctx, s.Meta, task.GetTaskId(), "copy task failed"); err != nil {
			mlog.Warn(ctx, "cannot reclaim failed copy publication", mlog.FieldTaskID(task.GetTaskId()), mlog.Err(err))
			return
		}
		if fresh := s.Meta.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, task.GetTaskId(), ""); fresh != nil && fresh.State == model.SegmentChangeStateCommitted {
			return
		}
	}
	// Drop non-L0 targets before L0 targets so partial write failures never leave
	// L1 segments without their L0 deletes.
	targetIDs := make([]int64, 0, len(task.GetIdMappings()))
	for _, mapping := range task.GetIdMappings() {
		targetIDs = append(targetIDs, mapping.GetTargetSegmentId())
	}
	_ = dropTargetSegmentsNonL0First(ctx, s.Meta, task.GetJobId(), task.GetCollectionId(), targetIDs, nil, false)
}

// ReleaseCopyTask drains any in-flight GlobalScheduler callback for t before
// dropping its worker assignment. If draining reveals that a completed or
// lost-worker callback failed to persist CleanupRequired and still needs retry,
// it re-enqueues t and skips DropTaskOnWorker so cleanup intent is not lost.
// Restarted Failed tasks whose worker is still running proceed directly to
// versioned DropTaskOnWorker so DataNode cancels, joins, and cleans up the
// attempt before clearing NodeId (which atomically sets CleanupRequired).
func ReleaseCopyTask(scheduler task.GlobalScheduler, cluster session.Cluster, t CopySegmentTask) {
	if t == nil {
		return
	}
	if scheduler != nil {
		scheduler.RemoveTask(t.GetTaskId())
		// Recheck after draining any in-flight QueryTaskOnWorker callback:
		// only defer worker drop when a cleanup-admission save actually failed
		// and needs scheduler retry.
		if ct, ok := t.(*Task); ok && ct.cleanupSaveRetrying.Load() && t.GetTaskState() == taskcommon.InProgress {
			scheduler.Enqueue(t)
			return
		}
	}
	if cluster == nil || t.GetNodeId() == meta.NullNodeID {
		return
	}
	t.DropTaskOnWorker(cluster)
}

func (s *Inspector) runCleanup(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.runCleanupOnce(ctx)
		}
	}
}

func (s *Inspector) runCleanupOnce(ctx context.Context) {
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
