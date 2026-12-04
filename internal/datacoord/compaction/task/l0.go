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

package task

import (
	"context"
	"fmt"
	"time"

	"github.com/cockroachdb/errors"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globaltask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var _ CompactionTask = (*L0CompactionTask)(nil)

type L0CompactionTask struct {
	taskProto atomic.Value // *datapb.CompactionTask

	Allocator          allocator.Allocator
	meta               meta.CompactionMeta
	compactionTaskMeta *CompactionTaskMeta
	// LookupRestoreJob supplies the durable copy recipe without depending on the copysegment module.
	LookupRestoreJob func(context.Context, int64) *datapb.CopySegmentJob

	times                *taskcommon.Times
	CommittedV3Manifests map[int64]string
	resource             taskresource.Cache
}

func (t *L0CompactionTask) GetTaskID() int64 {
	return t.GetTaskProto().GetPlanID()
}

func (t *L0CompactionTask) GetTaskType() taskcommon.Type {
	return taskcommon.Compaction
}

func (t *L0CompactionTask) GetTaskState() taskcommon.State {
	return taskcommon.FromCompactionState(t.GetTaskProto().GetState())
}

// GetTaskResource prices the largest active input file and all target PK stats.
// The worker reads one file at a time and loads BFs in batches; summing target
// stats is conservative. Legacy readers may still expand a whole input file.
// Targets are sampled at pricing time and frozen before worker dispatch.
func (t *L0CompactionTask) GetTaskResource() taskcommon.Resource {
	return t.resource.Get(func() (taskcommon.Resource, bool) {
		var deltaSize, statsSize int64
		for _, segID := range t.GetTaskProto().GetInputSegments() {
			segment := t.meta.GetHealthySegment(t.context(), segID)
			if segment == nil {
				return taskresource.Default(), false
			}
			var fileBytes int64
			for _, field := range segment.GetDeltalogs() {
				for _, binlog := range field.GetBinlogs() {
					fileBytes = max(fileBytes, binlog.GetMemorySize(), binlog.GetLogSize())
				}
			}
			if fileBytes == 0 {
				fileBytes = segment.EnsureStats().GetDeltaBinlogSize()
			}
			deltaSize = max(deltaSize, fileBytes)
		}
		targets, err := t.targetSegments()
		if err != nil {
			return taskresource.Default(), false
		}
		// A target still Sealed at dispatch fails the task there
		// (SelectFlushedSegment). Price what is there now but do not cache
		// it: a task that waits for capacity while the target flushes is then
		// priced again, on the stats logs its final flush added.
		exact := true
		for _, segment := range targets {
			statsSize += segment.EnsureStats().GetStatsBinlogSize()
			if segment.GetState() == commonpb.SegmentState_Sealed {
				exact = false
			}
		}
		return taskresource.L0Compaction(deltaSize, statsSize), exact
	})
}

func (t *L0CompactionTask) GetTaskSlot() int64 {
	batchSize := paramtable.Get().CommonCfg.BloomFilterApplyBatchSize.GetAsInt()
	factor := paramtable.Get().DataCoordCfg.L0DeleteCompactionSlotUsage.GetAsInt64()
	slot := factor * t.GetTaskProto().GetTotalRows() / int64(batchSize)
	if slot < 1 {
		return 1
	}
	return slot
}

func (t *L0CompactionTask) SetTaskTime(timeType taskcommon.TimeType, time time.Time) {
	t.times.SetTaskTime(timeType, time)
}

func (t *L0CompactionTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(t.times)
}

func (t *L0CompactionTask) GetTaskVersion() int64 {
	return int64(t.GetTaskProto().GetRetryTimes())
}

func (t *L0CompactionTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	log := mlog.With(mlog.Int64("triggerID", t.GetTaskProto().GetTriggerID()), mlog.FieldNodeID(t.GetTaskProto().GetNodeID()))
	if t.CanCompleteOnCoordinator() {
		t.CompleteOnCoordinator(t.context(), cluster)
		return
	}
	if t.restoreMutationApplied() {
		if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_meta_saved)); err != nil {
			log.Warn(t.context(), "retrying restored delete completion metadata", mlog.Err(err))
		}
		return
	}
	plan, err := t.BuildCompactionRequest()
	if err != nil {
		log.Warn(context.TODO(), "l0CompactionTask failed to build compaction request", mlog.Err(err))
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(err.Error()))
		if err != nil {
			log.Warn(context.TODO(), "l0CompactionTask failed to updateAndSaveTaskMeta", mlog.Err(err))
		}
		return
	}

	// Check if this is a fast finish case (no target segments to compact with)
	// Fast finish plan only contains L0 input segments, no target L1/L2 segments
	if len(plan.SegmentBinlogs) == len(t.GetTaskProto().GetInputSegments()) {
		log.Info(context.TODO(), "l0CompactionTask fast finish: no target segments, directly marking L0 segments as dropped",
			mlog.Int64("planID", t.GetTaskProto().GetPlanID()))

		if t.GetTaskProto().GetL0TargetsFrozen() {
			err = t.UpdateAndSaveTaskMeta(func(task *datapb.CompactionTask) {
				task.L0Result = &datapb.CompactionPlanResult{PlanID: task.GetPlanID(), State: datapb.CompactionTaskState_completed}
			})
			if err == nil {
				err = t.publishL0Result()
			}
			if err != nil {
				log.Warn(t.context(), "L0 empty-target publication will retry", mlog.Err(err))
			}
			return
		}
		// Save segment meta with empty output segments (marks L0 input segments as dropped)
		if err = t.SaveSegmentMeta([]*datapb.CompactionSegment{}); err != nil {
			log.Warn(context.TODO(), "l0CompactionTask fast finish failed to save segment meta", mlog.Err(err))
			err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(err.Error()))
			if err != nil {
				log.Warn(context.TODO(), "l0CompactionTask failed to updateAndSaveTaskMeta", mlog.Err(err))
			}
			return
		}

		// Transition to meta_saved state
		if err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_meta_saved)); err != nil {
			log.Warn(context.TODO(), "l0CompactionTask fast finish failed to save task meta_saved state", mlog.Err(err))
			return
		}

		log.Info(context.TODO(), "l0CompactionTask fast finish completed", mlog.Int64("planID", t.GetTaskProto().GetPlanID()))
		return
	}
	err = cluster.CreateCompaction(nodeID, plan, t.GetTaskProto().GetCollectionID(), resource)
	if err != nil {
		originNodeID := t.GetTaskProto().GetNodeID()
		log.Warn(context.TODO(), "l0CompactionTask failed to notify compaction tasks to DataNode",
			mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
			mlog.FieldNodeID(originNodeID),
			mlog.Err(err))
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining), SetNodeID(meta.NullNodeID))
		if err != nil {
			log.Warn(context.TODO(), "l0CompactionTask failed to updateAndSaveTaskMeta", mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(err))
			return
		}
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", originNodeID), t.GetTaskProto().GetType().String(), metrics.Executing).Dec()
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), t.GetTaskProto().GetType().String(), metrics.Pending).Inc()
		return
	}

	err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing), SetNodeID(nodeID))
	if err != nil {
		log.Warn(context.TODO(), "l0CompactionTask failed to updateAndSaveTaskMeta", mlog.Err(err))
	}
}

func (t *L0CompactionTask) QueryTaskOnWorker(cluster session.Cluster) {
	log := mlog.With(mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.FieldNodeID(t.GetTaskProto().GetNodeID()))
	if t.GetTaskProto().GetL0Result() != nil {
		if err := t.publishL0Result(); err != nil {
			log.Warn(t.context(), "L0 saved-result publication will retry", mlog.Err(err))
			return
		}
		t.processMetaSaved()
		return
	}
	result, err := cluster.QueryCompaction(t.GetTaskProto().GetNodeID(), &datapb.CompactionStateRequest{
		PlanID: t.GetTaskProto().GetPlanID(),
	})
	if err != nil || result == nil {
		if errors.Is(err, merr.ErrCompactionResultNotFound) {
			if dropErr := cluster.DropCompaction(t.GetTaskProto().GetNodeID(), t.GetTaskProto().GetPlanID()); dropErr != nil {
				log.Warn(context.TODO(), "l0CompactionTask failed to drop task with unavailable result", mlog.Err(dropErr))
				return
			}
		}
		log.Warn(context.TODO(), "l0CompactionTask failed to get compaction result", mlog.Err(err))
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining), SetNodeID(meta.NullNodeID))
		if err != nil {
			log.Warn(context.TODO(), "update l0 compaction task meta failed", mlog.Err(err))
		}
		return
	}
	switch result.GetState() {
	case datapb.CompactionTaskState_completed:
		if err := t.validateL0Result(result); err != nil {
			t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(err.Error()))
			return
		}
		err = t.meta.ValidateSegmentStateBeforeCompleteCompactionMutation(t.GetTaskProto())
		if err != nil {
			t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(err.Error()))
			return
		}
		if t.GetTaskProto().GetL0TargetsFrozen() {
			if err := t.UpdateAndSaveTaskMeta(func(task *datapb.CompactionTask) {
				task.L0Result = proto.Clone(result).(*datapb.CompactionPlanResult)
			}); err != nil {
				log.Warn(t.context(), "L0 failed to persist worker result", mlog.Err(err))
				return
			}
		}

		if err = t.SaveSegmentMeta(proto.Clone(result).(*datapb.CompactionPlanResult).GetSegments()); err != nil {
			log.Warn(context.TODO(), "l0CompactionTask failed to save segment meta", mlog.Err(err))
			return
		}

		if err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_meta_saved)); err != nil {
			log.Warn(context.TODO(), "l0CompactionTask failed to save task meta_saved state", mlog.Err(err))
			return
		}
		UpdateCompactionSegmentSizeMetrics(result.GetSegments())
		t.processMetaSaved()
	case datapb.CompactionTaskState_pipelining, datapb.CompactionTaskState_executing:
		return
	case datapb.CompactionTaskState_timeout:
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_timeout), setFailReason("DataNode reported compaction timeout"))
		if err != nil {
			log.Warn(context.TODO(), "update clustering compaction task meta failed", mlog.Err(err))
			return
		}
	case datapb.CompactionTaskState_failed:
		if err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed),
			setFailReason(compactionFailReason(result))); err != nil {
			log.Warn(context.TODO(), "l0CompactionTask failed to set task failed state", mlog.Err(err))
			return
		}
	default:
		log.Error(context.TODO(), "not support compaction task state", mlog.String("state", result.GetState().String()))
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed),
			setFailReason(fmt.Sprintf("DataNode returned unsupported compaction state: %s", result.GetState().String())))
		if err != nil {
			log.Warn(context.TODO(), "update clustering compaction task meta failed", mlog.Err(err))
			return
		}
	}
}

func (t *L0CompactionTask) validateL0Result(result *datapb.CompactionPlanResult) error {
	task := t.GetTaskProto()
	if !task.GetL0TargetsFrozen() {
		return nil
	}
	if result == nil || result.GetPlanID() != task.GetPlanID() || len(result.GetSegments()) != len(task.GetL0TargetSegments()) {
		return merr.WrapErrDataIntegrityMsg("L0 result does not cover the frozen target set")
	}
	remaining := make(map[int64]struct{}, len(task.GetL0TargetSegments()))
	for _, id := range task.GetL0TargetSegments() {
		remaining[id] = struct{}{}
	}
	for _, segment := range result.GetSegments() {
		if _, ok := remaining[segment.GetSegmentID()]; !ok {
			return merr.WrapErrDataIntegrityMsg("unexpected or repeated L0 target %d", segment.GetSegmentID())
		}
		delete(remaining, segment.GetSegmentID())
	}
	return nil
}

func (t *L0CompactionTask) publishL0Result() error {
	result := t.GetTaskProto().GetL0Result()
	if err := t.validateL0Result(result); err != nil {
		return err
	}
	if err := t.SaveSegmentMeta(proto.Clone(result).(*datapb.CompactionPlanResult).GetSegments()); err != nil {
		return err
	}
	if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_meta_saved)); err != nil {
		return err
	}
	UpdateCompactionSegmentSizeMetrics(result.GetSegments())
	return nil
}

func (t *L0CompactionTask) CanCompleteOnCoordinator() bool {
	return t.GetTaskProto().GetL0Result() != nil
}

func (t *L0CompactionTask) CompleteOnCoordinator(ctx context.Context, _ session.Cluster) globaltask.CoordinatorResult {
	if !t.CanCompleteOnCoordinator() {
		return globaltask.LocalNeedsWorker
	}
	if err := t.publishL0Result(); err != nil {
		mlog.Warn(ctx, "L0 saved-result publication will retry", mlog.Err(err))
		return globaltask.LocalRetry
	}
	return globaltask.LocalCompleted
}

func (t *L0CompactionTask) DropTaskOnWorker(cluster session.Cluster) {
	if t.hasAssignedWorker() {
		err := cluster.DropCompaction(t.GetTaskProto().GetNodeID(), t.GetTaskProto().GetPlanID())
		if err != nil {
			mlog.Warn(context.TODO(), "l0CompactionTask unable to drop compaction plan", mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(err))
		}
	}
}

func (t *L0CompactionTask) GetTaskProto() *datapb.CompactionTask {
	task := t.taskProto.Load()
	if task == nil {
		return nil
	}
	return task.(*datapb.CompactionTask)
}

func NewL0CompactionTask(t *datapb.CompactionTask, allocator allocator.Allocator, mt meta.CompactionMeta, compactionTaskMeta *CompactionTaskMeta) *L0CompactionTask {
	task := &L0CompactionTask{
		Allocator:            allocator,
		meta:                 mt,
		compactionTaskMeta:   compactionTaskMeta,
		times:                taskcommon.NewTimes(),
		CommittedV3Manifests: make(map[int64]string),
	}
	task.taskProto.Store(t)
	return task
}

// Note: return True means exit this state machine.
// ONLY return True for Completed, Failed
func (t *L0CompactionTask) Process() bool {
	switch t.GetTaskProto().GetState() {
	case datapb.CompactionTaskState_meta_saved:
		return t.processMetaSaved()
	case datapb.CompactionTaskState_completed:
		return t.processCompleted()
	case datapb.CompactionTaskState_failed:
		return true
	case datapb.CompactionTaskState_timeout:
		return true
	default:
		return false
	}
}

func (t *L0CompactionTask) processMetaSaved() bool {
	err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_completed))
	if err != nil {
		mlog.Warn(context.TODO(), "l0CompactionTask unable to processMetaSaved", mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(err))
		return false
	}
	return t.processCompleted()
}

func (t *L0CompactionTask) processCompleted() bool {
	t.resetSegmentCompacting()
	task := t.taskProto.Load().(*datapb.CompactionTask)
	mlog.Info(context.TODO(), "l0CompactionTask processCompleted done", mlog.Int64("planID", task.GetPlanID()),
		mlog.Duration("costs", time.Duration(task.GetEndTime()-task.GetStartTime())*time.Second))
	return true
}

func (t *L0CompactionTask) doClean() error {
	log := mlog.With(mlog.Int64("planID", t.GetTaskProto().GetPlanID()))
	err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_cleaned))
	if err != nil {
		log.Warn(context.TODO(), "l0CompactionTask failed to updateAndSaveTaskMeta", mlog.Err(err))
		return err
	}

	// resetSegmentCompacting must be the last step of Clean, to make sure resetSegmentCompacting only called once
	// otherwise, it may unlock segments locked by other compaction tasks
	t.resetSegmentCompacting()
	log.Info(context.TODO(), "l0CompactionTask clean done")
	return nil
}

func (t *L0CompactionTask) Clean() bool {
	return t.doClean() == nil
}

func (t *L0CompactionTask) SetTask(task *datapb.CompactionTask) {
	t.taskProto.Store(task)
}

func (t *L0CompactionTask) GetLabel() string {
	return fmt.Sprintf("%d-%s", t.GetTaskProto().PartitionID, t.GetTaskProto().GetChannel())
}

func (t *L0CompactionTask) NeedReAssignNodeID() bool {
	return t.GetTaskProto().GetState() == datapb.CompactionTaskState_pipelining && (!t.hasAssignedWorker())
}

func (t *L0CompactionTask) ShadowClone(opts ...compactionTaskOpt) *datapb.CompactionTask {
	taskClone := proto.Clone(t.GetTaskProto()).(*datapb.CompactionTask)
	for _, opt := range opts {
		opt(taskClone)
	}
	return taskClone
}

// targetSegments is the segments the task's delete records are applied to:
// the restore targets of a restore L0 compaction, or otherwise the flushed
// L1/L2 segments of the task's channel (and partition) whose data predates the
// trigger position. The plan (SelectFlushedSegment) and the price
// (GetTaskResource) select them through this one function.
func (t *L0CompactionTask) targetSegments() ([]*meta.SegmentInfo, error) {
	taskProto := t.taskProto.Load().(*datapb.CompactionTask)
	if taskProto.GetType() == datapb.CompactionType_RestoreLevel0DeleteCompaction {
		return t.restoreTargets()
	}
	if taskProto.GetL0TargetsFrozen() {
		targets := make([]*meta.SegmentInfo, 0, len(taskProto.GetL0TargetSegments()))
		for _, id := range taskProto.GetL0TargetSegments() {
			segment := t.meta.GetHealthySegment(t.context(), id)
			if segment == nil {
				return nil, merr.WrapErrSegmentNotFound(id)
			}
			if segment.GetCollectionID() != taskProto.GetCollectionID() || segment.GetInsertChannel() != taskProto.GetChannel() ||
				taskProto.GetPartitionID() != common.AllPartitionsID && segment.GetPartitionID() != taskProto.GetPartitionID() ||
				!meta.IsFlushed(segment) || segment.GetIsImporting() || segment.GetLevel() == datapb.SegmentLevel_L0 {
				return nil, merr.WrapErrServiceInternalMsg("invalid frozen L0 target %d", id)
			}
			targets = append(targets, segment)
		}
		return targets, nil
	}
	boundary := taskProto.GetPos().GetTimestamp()
	if taskProto.GetL0MaterializedTimeTick() != 0 {
		boundary = taskProto.GetL0MaterializedTimeTick()
	}
	excluded := t.meta.UnpublishedSegmentMembers(t.context(), taskProto.GetCollectionID())
	// Ordinary L0 compaction selects published bases older than the trigger position.
	return t.meta.SelectSegments(t.context(), meta.WithCollection(taskProto.GetCollectionID()), meta.SegmentFilterFunc(func(info *meta.SegmentInfo) bool {
		return !excluded.Contain(info.GetID()) && (taskProto.GetPartitionID() == common.AllPartitionsID || info.GetPartitionID() == taskProto.GetPartitionID()) &&
			info.GetInsertChannel() == taskProto.GetChannel() &&
			(info.GetState() == commonpb.SegmentState_Sealed || meta.IsFlushState(info.GetState())) &&
			!info.GetIsImporting() &&
			info.GetLevel() != datapb.SegmentLevel_L0 &&
			meta.SegmentEffectiveTs(info.SegmentInfo) < boundary
	})), nil
}

func (t *L0CompactionTask) SelectFlushedSegment() ([]*meta.SegmentInfo, []*datapb.CompactionSegmentBinlogs, error) {
	flushedSegments, err := t.targetSegments()
	if err != nil {
		return nil, nil, err
	}

	sealedSegBinlogs := []*datapb.CompactionSegmentBinlogs{}
	for _, info := range flushedSegments {
		// Sealed is unexpected, fail fast
		if info.GetState() == commonpb.SegmentState_Sealed {
			return nil, nil, merr.WrapErrServiceInternalMsg("L0 compaction selected invalid sealed segment %d", info.GetID())
		}

		sealedSegBinlogs = append(sealedSegBinlogs, &datapb.CompactionSegmentBinlogs{
			SegmentID:           info.GetID(),
			Field2StatslogPaths: info.GetStatslogs(),
			InsertChannel:       info.GetInsertChannel(),
			Level:               info.GetLevel(),
			CollectionID:        info.GetCollectionID(),
			PartitionID:         info.GetPartitionID(),
			IsSorted:            info.GetIsSorted(),
			IsSortedByNamespace: info.GetIsSortedByNamespace(),
			Manifest:            info.GetManifestPath(),
			CommitTimestamp:     info.GetCommitTimestamp(),
		})
	}

	return flushedSegments, sealedSegBinlogs, nil
}

func (t *L0CompactionTask) BuildCompactionRequest() (*datapb.CompactionPlan, error) {
	taskProto := t.taskProto.Load().(*datapb.CompactionTask)
	compactionParams, err := compaction.GenerateJSONParams(taskProto.GetSchema())
	if err != nil {
		return nil, err
	}
	plan := &datapb.CompactionPlan{
		PlanID:        taskProto.GetPlanID(),
		StartTime:     taskProto.GetStartTime(),
		Type:          datapb.CompactionType_Level0DeleteCompaction,
		Channel:       taskProto.GetChannel(),
		CollectionTtl: taskProto.GetCollectionTtl(),
		TotalRows:     taskProto.GetTotalRows(),
		Schema:        taskProto.GetSchema(),
		SlotUsage:     t.GetSlotUsage(),
		JsonParams:    compactionParams,
	}

	log := mlog.With(mlog.FieldTaskID(taskProto.GetTriggerID()), mlog.Int64("planID", plan.GetPlanID()))
	segments := make([]*meta.SegmentInfo, 0)
	for _, segID := range taskProto.GetInputSegments() {
		segInfo := t.meta.GetHealthySegment(context.TODO(), segID)
		if segInfo == nil {
			return nil, merr.WrapErrSegmentNotFound(segID)
		}
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			SegmentID:           segID,
			CollectionID:        segInfo.GetCollectionID(),
			PartitionID:         segInfo.GetPartitionID(),
			Level:               segInfo.GetLevel(),
			InsertChannel:       segInfo.GetInsertChannel(),
			Deltalogs:           segInfo.GetDeltalogs(),
			IsSorted:            segInfo.GetIsSorted(),
			IsSortedByNamespace: segInfo.GetIsSortedByNamespace(),
			Manifest:            segInfo.GetManifestPath(),
			CommitTimestamp:     segInfo.GetCommitTimestamp(),
		})
		segments = append(segments, segInfo)
	}

	flushedSegments, flushedSegBinlogs, err := t.SelectFlushedSegment()
	if err != nil {
		log.Warn(context.TODO(), "invalid L0 compaction plan, unable to select flushed segments", mlog.Err(err))
		return nil, err
	}
	if taskProto.GetL0MaterializedTimeTick() != 0 && !taskProto.GetL0TargetsFrozen() {
		if err := t.UpdateAndSaveTaskMeta(func(task *datapb.CompactionTask) {
			task.L0TargetSegments = make([]int64, 0, len(flushedSegments))
			for _, segment := range flushedSegments {
				task.L0TargetSegments = append(task.L0TargetSegments, segment.GetID())
			}
			task.L0TargetsFrozen = true
		}); err != nil {
			return nil, err
		}
	}
	if len(flushedSegments) == 0 {
		// Fast finish: no target segments to compact with, return plan with only L0 segments
		log.Info(context.TODO(), "l0Compaction available non-L0 Segments is empty, will fast finish",
			mlog.Any("target position", taskProto.GetPos()))
		return plan, nil
	}

	if err := meta.WrapPluginContext(taskProto.GetCollectionID(), taskProto.GetSchema().GetProperties(), plan); err != nil {
		return nil, err
	}

	logIDRange, err := PreAllocateL0BinlogIDs(t.Allocator, segments, len(flushedSegments))
	if err != nil {
		return nil, err
	}
	plan.PreAllocatedLogIDs = logIDRange
	// BeginLogID is deprecated, but still assign it for compatibility.
	plan.BeginLogID = logIDRange.Begin

	plan.SegmentBinlogs = append(plan.SegmentBinlogs, flushedSegBinlogs...)
	log.Info(context.TODO(), "l0CompactionTask refreshed level zero compaction plan",
		mlog.Any("target position", taskProto.GetPos()),
		mlog.Any("target segments count", len(flushedSegBinlogs)),
		mlog.Any("PreAllocatedLogIDs", logIDRange))

	return plan, nil
}

func (t *L0CompactionTask) resetSegmentCompacting() {
	t.meta.SetSegmentsCompacting(context.TODO(), t.GetTaskProto().GetInputSegments(), false)
}

func (t *L0CompactionTask) hasAssignedWorker() bool {
	return t.GetTaskProto().GetNodeID() != 0 && t.GetTaskProto().GetNodeID() != meta.NullNodeID
}

func (t *L0CompactionTask) SetNodeID(id UniqueID) error {
	return t.UpdateAndSaveTaskMeta(SetNodeID(id))
}

func (t *L0CompactionTask) SaveTaskMeta() error {
	return t.saveTaskMeta(t.GetTaskProto())
}

func (t *L0CompactionTask) UpdateAndSaveTaskMeta(opts ...compactionTaskOpt) error {
	// if task state is completed, cleaned, failed, timeout, then do append end time and save
	if t.GetTaskProto().State == datapb.CompactionTaskState_completed ||
		t.GetTaskProto().State == datapb.CompactionTaskState_cleaned ||
		t.GetTaskProto().State == datapb.CompactionTaskState_failed ||
		t.GetTaskProto().State == datapb.CompactionTaskState_timeout {
		ts := time.Now().Unix()
		opts = append(opts, setEndTime(ts))
	}

	task := t.ShadowClone(opts...)
	err := t.saveTaskMeta(task)
	if err != nil {
		return err
	}
	t.SetTask(task)
	return nil
}

func (t *L0CompactionTask) saveTaskMeta(task *datapb.CompactionTask) error {
	return t.compactionTaskMeta.SaveCompactionTask(context.TODO(), task)
}

func (t *L0CompactionTask) SaveSegmentMeta(outputSegs []*datapb.CompactionSegment) error {
	ctx := t.context()
	cursorUpdates, err := t.transformCursorUpdates(ctx, outputSegs)
	if err != nil {
		return err
	}
	if t.GetTaskProto().GetType() == datapb.CompactionType_RestoreLevel0DeleteCompaction {
		if t.restoreMutationApplied() {
			return nil
		}
		targets, err := t.restoreTargets()
		if err != nil {
			return err
		}
		allowed := make(map[int64]struct{}, len(targets))
		for _, segment := range targets {
			allowed[segment.GetID()] = struct{}{}
		}
		for _, output := range outputSegs {
			if _, ok := allowed[output.GetSegmentID()]; !ok {
				return merr.WrapErrDataIntegrityMsg("restore compaction returned unexpected segment %d", output.GetSegmentID())
			}
		}
	}
	var operators []meta.UpdateOperator
	v3Deltalogs := make(map[int64][]*datapb.FieldBinlog)
	for _, seg := range outputSegs {
		if len(seg.GetDeltalogs()) > 0 {
			// The manifest transaction must run outside UpdateSegmentsInfo: that
			// method holds the segment writer locks, whereas CommitSegmentManifest
			// only holds the per-segment manifest lock while it performs
			// object-storage I/O.
			current := t.meta.GetSegment(ctx, seg.GetSegmentID())
			if current != nil && current.GetStorageVersion() == storage.StorageV3 && current.GetManifestPath() != "" {
				// A target retired by a concurrent compaction while the L0 plan
				// was executing is gone for publication purposes: GetSegment
				// returns dropped segments, and CommitSegmentManifest would only
				// reject one with ErrSegmentNotFound. Skip it so the
				// input-segment retirement below still runs and the task reaches
				// meta_saved instead of re-polling a permanent error forever.
				if !meta.IsSegmentHealthy(current) {
					mlog.Warn(ctx, "L0 target segment no longer healthy; skipping deltalog publication",
						mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
						mlog.FieldSegmentID(seg.GetSegmentID()))
					continue
				}
				// Append rather than assign: a duplicated target in the worker
				// output must keep both entries, as the serial path did (the
				// commit-side dedup handles overlaps).
				v3Deltalogs[seg.GetSegmentID()] = append(v3Deltalogs[seg.GetSegmentID()], seg.GetDeltalogs()...)
				continue
			}
			operators = append(operators, meta.AddL0DeltalogsAndUpdateManifestOperator(
				seg.GetSegmentID(),
				seg.GetDeltalogs(),
				compaction.CreateStorageConfig(),
				t.CommittedV3Manifests,
			))
		}
	}

	// The cursor is certified only for the deltalogs committed by this result.
	// Keep these updates in the same transaction as both V2/V3 output publication.
	operators = append(operators, cursorUpdates...)

	// Retire inputs in the same catalog mutation as target deltalogs and cursors.
	// The catalog commits atomically within its transaction limit; oversized L0
	// results persist deltalogs before target records and retire inputs last.
	// V3 folds its manifest pointers and these operators into one publication.
	for _, segID := range t.GetTaskProto().InputSegments {
		operators = append(operators, meta.UpdateStatusOperator(segID, commonpb.SegmentState_Dropped), meta.UpdateCompactedOperator(segID))
	}

	mlog.Info(context.TODO(), "meta update: update segments info for level zero compaction",
		mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
	)

	if len(v3Deltalogs) > 0 {
		if err := t.commitL0V3DeltalogsBatch(ctx, v3Deltalogs, operators...); err != nil {
			return err
		}
		// The L0 SegmentMeta mutation is committed (deltalogs + manifest recorded);
		// the DataView snapshot is reconciled asynchronously from SegmentMeta.
		{
			mt := t.meta
			mt.RecomputeCompactionDataView(context.TODO(), t.GetTaskProto().GetCollectionID())
		}
		return nil
	}
	if err := t.meta.UpdateSegmentsInfo(ctx, operators...); err != nil {
		return err
	}
	// The L0 SegmentMeta mutation is committed (deltalogs + manifest recorded);
	// the DataView snapshot is reconciled asynchronously from SegmentMeta. The
	// recompute observes the new Manifest version, so the DataView advances
	// compact_version even though membership is unchanged (L0 is a hard
	// trigger: a Manifest-version change has no dedicated counter).
	{
		mt := t.meta
		mt.RecomputeCompactionDataView(context.TODO(), t.GetTaskProto().GetCollectionID())
	}
	return nil
}

// commitL0V3DeltalogsBatch publishes every V3 target's deltalogs together with
// extraOperators — the L0 input-segment retirement — in ONE catalog transaction.
// CommitSegmentManifests acquires all targets' manifest locks as a single atomic
// operation, runs the loon transactions in parallel outside the segment writer
// locks (from the same
// dataCoord.manifestCommitConcurrency executor), and lands every pointer
// advance plus extraOperators in one catalog transaction (a single UpdateSegmentsInfo).
// Folding the input drops in makes the whole L0 result atomic — the targets gain their
// merged deltalogs and the inputs turn Dropped/Compacted together, or nothing does —
// while also collapsing the former per-segment CommitSegmentManifest fan-out that issued
// one catalog.Update each.
// A target dropped during the plan is skipped by the primitive itself as a benign
// terminal outcome, so no ErrSegmentNotFound reaches here; only a real failure (stale
// manifest, manifest I/O error) is returned, failing the save so the scheduler retries.
// extraOperators still commit even when every target was skipped (commits empty).
func (t *L0CompactionTask) commitL0V3DeltalogsBatch(ctx context.Context, deltalogsBySegment map[int64][]*datapb.FieldBinlog, extraOperators ...meta.UpdateOperator) error {
	commits := make([]meta.SegmentManifestCommit, 0, len(deltalogsBySegment))
	for segmentID, deltalogs := range deltalogsBySegment {
		commit, err := t.buildL0V3ManifestCommit(ctx, segmentID, deltalogs)
		if err != nil {
			return err
		}
		if commit != nil {
			commits = append(commits, *commit)
		}
	}
	// Delegate even when commits is empty: CommitSegmentManifests still publishes
	// extraOperators through a plain UpdateSegmentsInfo, so the input retirement
	// lands when every target was skipped mid-plan.
	return t.meta.CommitSegmentManifests(ctx, commits, extraOperators...)
}

// buildL0V3ManifestCommit assembles one target's manifest commit, or returns a nil
// commit to skip it. A target dropped between the saveSegmentMeta health check and
// here is skipped (its deltalogs are obsolete with the segment), matching how the
// per-segment path swallowed the resulting ErrSegmentNotFound.
func (t *L0CompactionTask) buildL0V3ManifestCommit(ctx context.Context, segmentID int64, deltalogs []*datapb.FieldBinlog) (*meta.SegmentManifestCommit, error) {
	current := t.meta.GetSegment(ctx, segmentID)
	if current == nil || !meta.IsSegmentHealthy(current) {
		mlog.Warn(ctx, "L0 target segment dropped before batch manifest commit; skipping deltalog publication",
			mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.FieldSegmentID(segmentID))
		return nil, nil
	}
	if current.GetStorageVersion() != storage.StorageV3 || current.GetManifestPath() == "" {
		return nil, merr.WrapErrServiceInternalMsg("L0 StorageV3 manifest commit requires a published manifest, segmentID=%d", segmentID)
	}

	deltalogs = meta.FilterDuplicateFieldBinlogs(current.GetDeltalogs(), deltalogs)
	if len(deltalogs) == 0 {
		return nil, nil
	}
	// V3 omits per-file catalog KVs. After restart the published manifest is
	// the durable source of already applied files, including partial batches.
	paths, err := packed.GetDeltaLogPathsFromManifest(current.GetManifestPath(), compaction.CreateStorageConfig())
	if err != nil {
		return nil, err
	}
	published := make(map[string]struct{}, len(paths))
	for _, path := range paths {
		published[path] = struct{}{}
	}
	pending := make([]*datapb.FieldBinlog, 0, len(deltalogs))
	for _, field := range deltalogs {
		remaining := &datapb.FieldBinlog{FieldID: field.GetFieldID()}
		for _, file := range field.GetBinlogs() {
			if _, exists := published[file.GetLogPath()]; !exists {
				remaining.Binlogs = append(remaining.Binlogs, file)
			}
		}
		if len(remaining.Binlogs) > 0 {
			pending = append(pending, remaining)
		}
	}
	deltalogs = pending
	if len(deltalogs) == 0 {
		return nil, nil
	}

	entries, err := meta.BuildL0V3DeltaLogEntries(segmentID, deltalogs)
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, nil
	}

	// No ExpectedManifest: the batch generates each revision from the pointer
	// current under the atomically held manifest locks, and publication aborts on
	// mid-I/O pointer movement. Pinning this pre-lock read would abort the whole
	// batch whenever a benign commit (e.g. a stats publication) advanced any
	// target's pointer between here and lock acquisition.
	return &meta.SegmentManifestCommit{
		SegmentID:         segmentID,
		InspectedManifest: current.GetManifestPath(),
		StorageConfig:     compaction.CreateStorageConfig(),
		Mutation: meta.ManifestMutation{
			Type:    meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{DeltaLogs: entries},
		},
		CatalogMutation: meta.SegmentCatalogMutation{
			// Keep the catalog half of L0 exactly on the established mutation
			// path so merging, stats accumulation, and retry deduplication are
			// shared with the legacy implementation.
			Operators: []meta.UpdateOperator{meta.AddL0DeltalogsOperator(segmentID, deltalogs)},
		},
	}, nil
}

func (t *L0CompactionTask) context() context.Context {
	return t.meta.CompactionContext()
}

func (t *L0CompactionTask) GetSlotUsage() int64 {
	return t.GetTaskSlot()
}
