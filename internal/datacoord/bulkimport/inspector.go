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

package bulkimport

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type ImportInspector interface {
	Reload()
	Start()
	Close()
}

type Inspector struct {
	ctx        context.Context
	meta       *meta.Meta
	alloc      allocator.Allocator
	importMeta ImportMeta
	scheduler  task.GlobalScheduler
	copyMeta   copysegment.CopySegmentMeta

	// Epoll-style dirty set for event-driven task dispatch. The periodic ticker
	// stays as a level-triggered resync fallback.
	workMu   sync.Mutex
	dirty    typeutil.UniqueSet
	wakeChan chan struct{}

	closeOnce sync.Once
	closeChan chan struct{}
}

func NewImportInspector(ctx context.Context, mt *meta.Meta, importMeta ImportMeta, scheduler task.GlobalScheduler, copyMeta copysegment.CopySegmentMeta) ImportInspector {
	return &Inspector{
		ctx:        ctx,
		meta:       mt,
		importMeta: importMeta,
		scheduler:  scheduler,
		copyMeta:   copyMeta,
		dirty:      typeutil.NewUniqueSet(),
		wakeChan:   make(chan struct{}, 1),
		closeChan:  make(chan struct{}),
	}
}

func (s *Inspector) wakeup() {
	select {
	case s.wakeChan <- struct{}{}:
	default:
	}
}

func (s *Inspector) notifyJob(jobID int64) {
	s.workMu.Lock()
	s.dirty.Insert(jobID)
	s.workMu.Unlock()
	s.wakeup()
}

func (s *Inspector) onImportEvent(evt ImportEvent) {
	e, ok := evt.(JobChangeEvent)
	if !ok || e.After == nil {
		return
	}
	afterState := e.After.GetState()
	if e.Before != nil && e.Before.GetState() == afterState {
		return
	}
	switch afterState {
	case internalpb.ImportJobState_PreImporting,
		internalpb.ImportJobState_Resharding,
		internalpb.ImportJobState_Importing:
		s.notifyJob(e.After.GetJobID())
	}
}

func (s *Inspector) Start() {
	mlog.Info(s.ctx, "start import inspector")
	unsubscribe := s.importMeta.Subscribe(s.onImportEvent)
	defer unsubscribe()
	s.inspect()

	ticker := time.NewTicker(Params.DataCoordCfg.ImportScheduleInterval.GetAsDuration(time.Second))
	defer ticker.Stop()
	for {
		select {
		case <-s.closeChan:
			mlog.Info(s.ctx, "import inspector exited")
			return
		case <-s.wakeChan:
			s.inspectDirty()
		case <-ticker.C:
			s.inspect()
		}
	}
}

func (s *Inspector) Close() {
	s.closeOnce.Do(func() {
		close(s.closeChan)
	})
}

// Reload performs the one-shot startup reconciliation and re-enqueue. The
// server runs it synchronously before the checkers start and before the state
// turns Healthy, so the orphan scan cannot race producers that persist a
// segment before its owner record (snapshot restore pre-registration and V2
// import segment allocation).
func (s *Inspector) Reload() {
	// Reconcile before enqueuing in-progress tasks: a queued task can race
	// into prepareRetry and allocate a new segment while the reconciler is
	// still scanning; cleaning first keeps the startup scan consistent with
	// the task table it observes.
	s.reconcileOrphanImportSegments()
	tasks := s.importMeta.GetTaskBy(s.ctx, WithStates(datapb.ImportTaskStateV2_InProgress))
	for _, task := range tasks {
		if s.importMeta.GetJob(s.ctx, task.GetJobID()) != nil {
			s.scheduler.Enqueue(task)
		}
	}
}

// reconcileOrphanImportSegments drops Importing segments that no import task
// references. A V2 import segment is persisted before the task that owns it, so
// a DataCoord crash between the two catalog writes leaves an IsImporting segment
// with no owner; the import terminal GC only drops task.SegmentId and the
// generic GC only collects Dropped segments, so without this pass such segments
// would leak forever. Every legitimate Importing segment is referenced by some
// task, so an unreferenced one is a leak. Import V3 no longer provisions an
// unowned segment (it creates its segment at dispatch, for a task that already
// carries its id), but its current segment is still counted as referenced so
// this pass can never sweep an in-flight V3 segment.
func (s *Inspector) reconcileOrphanImportSegments() {
	referenced := make(map[int64]struct{})
	if s.copyMeta != nil {
		// A persisted copy job is the durable owner of its pre-registered
		// target segments, even before copySegmentChecker creates the first
		// copy task. Include job-level mappings so a restart in that window
		// does not sweep them as import orphans.
		for _, job := range s.copyMeta.GetJobBy(s.ctx) {
			for _, mapping := range job.GetIdMappings() {
				referenced[mapping.GetTargetSegmentId()] = struct{}{}
			}
		}
		for _, task := range s.copyMeta.GetTaskBy(s.ctx) {
			for _, mapping := range task.GetIdMappings() {
				referenced[mapping.GetTargetSegmentId()] = struct{}{}
			}
		}
	}
	for _, task := range s.importMeta.GetTaskBy(s.ctx) {
		switch t := task.(type) {
		case *Task:
			// V2 provisions preallocated segments before the range/regrouping
			// task references them, so this pass is what reclaims an orphan.
			for _, id := range t.GetSegmentIDs() {
				referenced[id] = struct{}{}
			}
			for _, id := range t.GetSortedSegmentIDs() {
				referenced[id] = struct{}{}
			}
		case *importTaskV3:
			// V3 creates its segment at dispatch, for a task that already
			// references it, so it never orphans one. It is still listed here so
			// this pass can never sweep an in-flight V3 segment. A superseded
			// segment lives in old_segment_ids (deliberately not referenced) and
			// is dropped by the next dispatch -- or by this pass if DataCoord
			// restarted first.
			if segmentID := t.task.Load().GetSegmentId(); segmentID != 0 {
				referenced[segmentID] = struct{}{}
			}
		}
	}
	var orphanIDs []int64
	for _, segment := range s.meta.GetAllSegmentsUnsafe() {
		if !segment.GetIsImporting() {
			continue
		}
		// Dropped segments are already owned by the generic GC; re-dropping them
		// here would reset DroppedAt and keep them out of GC indefinitely.
		if segment.GetState() == commonpb.SegmentState_Dropped {
			continue
		}
		if _, ok := referenced[segment.GetID()]; ok {
			continue
		}
		orphanIDs = append(orphanIDs, segment.GetID())
	}
	if len(orphanIDs) == 0 {
		return
	}
	mlog.Warn(s.ctx, "reconcile orphan import segments on restart", mlog.Int64s("segmentIDs", orphanIDs))
	if err := s.meta.UpdateSegmentsInfo(s.ctx, dropImportV3Segments(orphanIDs)); err != nil {
		mlog.Warn(s.ctx, "failed to drop orphan import segments", mlog.Int64s("segmentIDs", orphanIDs), mlog.Err(err))
	}
}

func (s *Inspector) inspectDirty() {
	s.workMu.Lock()
	if s.dirty.Len() == 0 {
		s.workMu.Unlock()
		return
	}
	jobIDs := s.dirty.Collect()
	clear(s.dirty)
	s.workMu.Unlock()

	for _, jobID := range jobIDs {
		if job := s.importMeta.GetJob(s.ctx, jobID); job != nil {
			s.inspectJob(job)
		}
	}
}

func (s *Inspector) inspect() {
	s.workMu.Lock()
	clear(s.dirty)
	s.workMu.Unlock()

	jobs := s.importMeta.GetJobBy(s.ctx, WithoutJobStates(internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed))
	for _, job := range jobs {
		s.inspectJob(job)
	}

	// special handling for import v2 failed jobs.
	failedV2Jobs := s.importMeta.GetJobBy(s.ctx, WithJobVersions(internalpb.ImportVersion_ImportVersionV2), WithJobStates(internalpb.ImportJobState_Failed))
	for _, job := range failedV2Jobs {
		s.inspectJob(job)
	}
}

func (s *Inspector) inspectJob(job ImportJob) {
	tasks := s.importMeta.GetTaskByJob(s.ctx, job.GetJobID())
	for _, task := range tasks {
		switch task.GetState() {
		case datapb.ImportTaskStateV2_Pending:
			if job.GetState() == internalpb.ImportJobState_Failed || job.GetState() == internalpb.ImportJobState_Completed {
				continue
			}
			switch task.GetType() {
			case ReshardTaskType:
				// A ReshardTask is persisted just before the job advances to
				// Resharding (createReshardTasks). Enqueueing it
				// earlier would race that transition; skip it until the job
				// can accept the dispatch.
				if reshardDispatchable(job.GetState()) {
					s.processPendingTask(task)
				}
			case PreImportTaskType, ImportTaskType, ImportTaskV3Type, PreImportTaskV3Type:
				s.processPendingTask(task)
			}
		case datapb.ImportTaskStateV2_Failed:
			s.ProcessFailed(task)
		}
	}
}

func (s *Inspector) processPendingTask(task ImportTask) {
	s.scheduler.Enqueue(task)
}

func (s *Inspector) ProcessFailed(task ImportTask) {
	if task.GetType() == ImportTaskType {
		originSegmentIDs := task.(*Task).GetSegmentIDs()
		statsSegmentIDs := task.(*Task).GetSortedSegmentIDs()
		segments := append(originSegmentIDs, statsSegmentIDs...)
		for _, segment := range segments {
			op := meta.UpdateStatusOperator(segment, commonpb.SegmentState_Dropped)
			err := s.meta.UpdateSegmentsInfo(s.ctx, op)
			if err != nil {
				mlog.Warn(s.ctx, "drop import segment failed", WrapTaskLog(task, mlog.Int64("segment", segment), mlog.Err(err))...)
				return
			}
		}
		if len(segments) > 0 {
			err := s.importMeta.UpdateTask(s.ctx, task.GetTaskID(), UpdateSegmentIDs(nil), UpdateStatsSegmentIDs(nil))
			if err != nil {
				mlog.Warn(s.ctx, "update import task segments failed", WrapTaskLog(task, mlog.Err(err))...)
			}
		}
	}
}
