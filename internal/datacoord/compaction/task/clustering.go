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
	"path"
	"strconv"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ CompactionTask = (*ClusteringCompactionTask)(nil)

type ClusteringCompactionTask struct {
	taskProto atomic.Value // *datapb.CompactionTask
	plan      *datapb.CompactionPlan
	result    *datapb.CompactionPlanResult

	allocator             allocator.Allocator
	meta                  meta.CompactionMeta
	compactionTaskMeta    *CompactionTaskMeta
	indexMeta             *index.IndexMeta
	analyzeMeta           *analyze.AnalyzeMeta
	partitionStatsMeta    *partitionstats.PartitionStatsMeta
	partitionStatsCleaner partitionstats.PartitionStatsCleaner
	handler               meta.Handler
	analyzeScheduler      globalTask.GlobalScheduler
	ievm                  index.IndexEngineVersionManager

	maxRetryTimes int32

	times *taskcommon.Times
	cancelFlag
}

func (t *ClusteringCompactionTask) GetTaskID() int64 {
	return t.GetTaskProto().GetPlanID()
}

func (t *ClusteringCompactionTask) GetTaskType() taskcommon.Type {
	return taskcommon.Compaction
}

func (t *ClusteringCompactionTask) GetTaskState() taskcommon.State {
	if t.IsRestartVerifyDrop() {
		return taskcommon.InProgress
	}
	return taskcommon.FromCompactionState(t.GetTaskProto().GetState())
}

func (t *ClusteringCompactionTask) HasPrevWorkerToVerify() bool {
	if t.IsCanceled() {
		return false
	}
	p := t.GetTaskProto()
	return p.GetState() == datapb.CompactionTaskState_pipelining && p.GetNodeID() > 0
}

func (t *ClusteringCompactionTask) VerifyPrevWorker(cluster session.Cluster) bool {
	taskProto := t.GetTaskProto()
	prev := taskProto.GetNodeID()
	if prev <= 0 {
		return false
	}
	planID := taskProto.GetPlanID()

	// Case A: Already-counted retryable worker failure requeue persisted before
	// DropCompaction (or crashed before clearing NodeID). Skip QueryCompaction
	// (DN may already have deleted the entry and return bare failed), confirm
	// idempotent DropCompaction, and clear NodeID + marker without touching RetryTimes.
	if taskProto.GetFailReason() == clusteringRetryRequeueMarker {
		if !t.IsWorkerDropConfirmed() {
			if dropErr := cluster.DropCompaction(prev, planID); dropErr != nil && !errors.Is(dropErr, merr.ErrNodeNotFound) {
				mlog.Warn(context.TODO(), "clusteringCompactionTask failed to confirm drop for counted retry requeue",
					mlog.Int64("planID", planID), mlog.FieldNodeID(prev), mlog.Err(dropErr))
				if t.IsCanceled() {
					if _, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
						return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == prev
					}, SetState(datapb.CompactionTaskState_executing), SetNodeID(prev), setFailReason("")); saveErr != nil {
						t.setTaskInMemoryLocked(SetState(datapb.CompactionTaskState_executing), SetNodeID(prev), setFailReason(""))
					}
				}
				return true
			}
			t.MarkWorkerDropConfirmed()
		}
		if _, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
			return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == prev
		}, SetNodeID(meta.NullNodeID), setFailReason("")); saveErr != nil {
			mlog.Warn(context.TODO(), "clusteringCompactionTask failed to clear NodeID after counted retry drop",
				mlog.Int64("planID", planID), mlog.FieldNodeID(prev), mlog.Err(saveErr))
			return true
		}
		t.ClearDispatchedNode()
		t.ClearWorkerDropConfirmed()
		return false
	}

	// Case B: Uncounted Phase 1 dispatch intent persisted immediately before
	// CreateCompaction. Any real worker FailStatus (retryable or permanent) is
	// adopted into (executing, prev) so QueryTaskOnWorker accounts for it
	// uniformly; bare failed / ErrCompactionResultNotFound / ErrNodeNotFound
	// confirms Drop and increments RetryTimes (failing at budget) to prevent
	// unbounded Create timeout loops.
	if taskProto.GetFailReason() == clusteringDispatchIntentMarker {
		switch verifyOrClearPrevWorker(planID, prev, cluster, &t.cancelFlag, func() error {
			_, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
				return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == prev
			}, func(task *datapb.CompactionTask) {
				task.NodeID = meta.NullNodeID
				if task.RetryTimes < t.maxRetryTimes {
					task.RetryTimes++
					task.FailReason = ""
				} else {
					task.State = datapb.CompactionTaskState_failed
					task.FailReason = "clustering compaction dispatch failed: worker has no plan"
					task.EndTime = time.Now().Unix()
				}
			})
			return saveErr
		}) {
		case prevWorkerAdopted:
			if _, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
				return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == prev
			}, SetState(datapb.CompactionTaskState_executing), SetNodeID(prev), setFailReason("")); saveErr != nil {
				t.setTaskInMemoryLocked(SetState(datapb.CompactionTaskState_executing), SetNodeID(prev), setFailReason(""))
			}
			return true
		case prevWorkerRetryLater:
			if t.IsCanceled() {
				if _, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
					return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == prev
				}, SetState(datapb.CompactionTaskState_executing), SetNodeID(prev), setFailReason("")); saveErr != nil {
					t.setTaskInMemoryLocked(SetState(datapb.CompactionTaskState_executing), SetNodeID(prev), setFailReason(""))
				}
			}
			return true
		default:
			return t.GetTaskProto().GetState() == datapb.CompactionTaskState_failed
		}
	}

	// Case C: Rolling-upgrade legacy KV shape (pipelining + prevNodeID > 0 +
	// empty FailReason written by pre-PR DataCoord after retryable worker
	// failure or create rollback, where RetryTimes was already incremented).
	// Adopt running/completed or permanent FailStatus; for retryable FailStatus
	// or bare failed, confirm Drop and clear NodeID WITHOUT incrementing
	// RetryTimes again.
	if !t.IsWorkerDropConfirmed() {
		res, err := cluster.QueryCompaction(prev, &datapb.CompactionStateRequest{PlanID: planID})
		if err != nil {
			if errors.Is(err, merr.ErrNodeNotFound) {
				t.MarkWorkerDropConfirmed()
			} else if errors.Is(err, merr.ErrCompactionResultNotFound) {
				if dropErr := cluster.DropCompaction(prev, planID); dropErr != nil && !errors.Is(dropErr, merr.ErrNodeNotFound) {
					mlog.Warn(context.TODO(), "clusteringCompactionTask failed to drop legacy previous worker after result not found",
						mlog.Int64("planID", planID), mlog.FieldNodeID(prev), mlog.Err(dropErr))
					return true
				}
				t.MarkWorkerDropConfirmed()
			} else {
				mlog.Warn(context.TODO(), "clusteringCompactionTask transient query error verifying legacy previous worker",
					mlog.Int64("planID", planID), mlog.FieldNodeID(prev), mlog.Err(err))
				if t.IsCanceled() {
					if _, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
						return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == prev
					}, SetState(datapb.CompactionTaskState_executing), SetNodeID(prev)); saveErr != nil {
						t.setTaskInMemoryLocked(SetState(datapb.CompactionTaskState_executing), SetNodeID(prev))
					}
				}
				return true
			}
		} else if res == nil {
			return true
		} else {
			switch res.GetState() {
			case datapb.CompactionTaskState_pipelining,
				datapb.CompactionTaskState_executing,
				datapb.CompactionTaskState_completed:
				if _, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
					return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == prev
				}, SetState(datapb.CompactionTaskState_executing), SetNodeID(prev)); saveErr != nil {
					t.setTaskInMemoryLocked(SetState(datapb.CompactionTaskState_executing), SetNodeID(prev))
				}
				return true
			case datapb.CompactionTaskState_failed:
				if failStatus := res.GetFailStatus(); failStatus != nil && !merr.Ok(failStatus) && !merr.IsRetryableErr(merr.Error(failStatus)) {
					if _, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
						return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == prev
					}, SetState(datapb.CompactionTaskState_executing), SetNodeID(prev)); saveErr != nil {
						t.setTaskInMemoryLocked(SetState(datapb.CompactionTaskState_executing), SetNodeID(prev))
					}
					return true
				}
				if dropErr := cluster.DropCompaction(prev, planID); dropErr != nil && !errors.Is(dropErr, merr.ErrNodeNotFound) {
					mlog.Warn(context.TODO(), "clusteringCompactionTask failed to drop legacy previous worker before redispatch",
						mlog.Int64("planID", planID), mlog.FieldNodeID(prev), mlog.Err(dropErr))
					return true
				}
				t.MarkWorkerDropConfirmed()
			default:
				if dropErr := cluster.DropCompaction(prev, planID); dropErr != nil && !errors.Is(dropErr, merr.ErrNodeNotFound) {
					mlog.Warn(context.TODO(), "clusteringCompactionTask failed to drop legacy previous worker before redispatch",
						mlog.Int64("planID", planID), mlog.FieldNodeID(prev), mlog.Err(dropErr))
					return true
				}
				t.MarkWorkerDropConfirmed()
			}
		}
	}
	if _, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
		return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == prev
	}, SetNodeID(meta.NullNodeID)); saveErr != nil {
		mlog.Warn(context.TODO(), "clusteringCompactionTask failed to clear legacy previous NodeID after drop",
			mlog.Int64("planID", planID), mlog.FieldNodeID(prev), mlog.Err(saveErr))
		return true
	}
	t.ClearDispatchedNode()
	t.ClearWorkerDropConfirmed()
	return false
}

func (t *ClusteringCompactionTask) GetTaskResource() taskcommon.Resource {
	task := t.GetTaskProto()
	segments := t.meta.GetSegmentInfos(task.GetInputSegments())
	var size int64
	if len(segments) == len(task.GetInputSegments()) {
		size = taskresource.CompactionInputSize(segments, task.GetSchema())
	}
	return taskresource.ClusteringCompaction(size, task.GetMaxSize(), task.GetClusteringKeyField())
}

func (t *ClusteringCompactionTask) GetTaskSlot() int64 {
	return paramtable.Get().DataCoordCfg.ClusteringCompactionSlotUsage.GetAsInt64()
}

func (t *ClusteringCompactionTask) SetTaskTime(timeType taskcommon.TimeType, time time.Time) {
	t.times.SetTaskTime(timeType, time)
}

func (t *ClusteringCompactionTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(t.times)
}

func (t *ClusteringCompactionTask) GetTaskVersion() int64 {
	return int64(t.GetTaskProto().GetRetryTimes())
}

var errClusteringPrevNodeDropPending = errors.New("previous worker drop pending")

func (t *ClusteringCompactionTask) retryOnError(err error) {
	if err == nil || errors.Is(err, errClusteringPrevNodeDropPending) {
		return
	}
	mlog.Warn(context.TODO(), "clustering compaction task failed", mlog.Err(err))
	if merr.IsRetryableErr(err) && t.GetTaskProto().RetryTimes < t.maxRetryTimes {
		// retry in next Process
		err = t.UpdateAndSaveTaskMeta(setRetryTimes(t.GetTaskProto().RetryTimes + 1))
	} else {
		mlog.Error(context.TODO(), "task fail with unretryable reason or meet max retry times", mlog.Err(err))
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(err.Error()))
	}
	if err != nil {
		mlog.Warn(context.TODO(), "Failed to updateAndSaveTaskMeta", mlog.Err(err))
	}
}

// retryOnErrorIfState applies retry/failure accounting only while the task
// remains in expectedState at expectedGen under stateMu, preventing a delayed
// error handler (such as QueryTaskOnWorker after processMetaSaved) from
// mutating RetryTimes or failing a subsequent stage already advanced by
// Inspector.Process().
func (t *ClusteringCompactionTask) retryOnErrorIfState(err error, expectedState datapb.CompactionTaskState, expectedGen uint64) {
	if err == nil || errors.Is(err, errClusteringPrevNodeDropPending) {
		return
	}
	mlog.Warn(context.TODO(), "clustering compaction task failed", mlog.Err(err))
	_, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
		return cur.GetState() == expectedState && t.stateGen.Load() == expectedGen
	}, func(task *datapb.CompactionTask) {
		if merr.IsRetryableErr(err) && task.RetryTimes < t.maxRetryTimes {
			task.RetryTimes++
		} else {
			mlog.Error(context.TODO(), "task fail with unretryable reason or meet max retry times", mlog.Err(err))
			SetState(datapb.CompactionTaskState_failed)(task)
			setFailReason(err.Error())(task)
		}
	})
	if saveErr != nil {
		mlog.Warn(context.TODO(), "Failed to updateAndSaveTaskMeta in retryOnErrorIfState", mlog.Err(saveErr))
	}
}

// retryOnErrorForProcess guards Process()-side error transitions against racing
// with a concurrent doCompact/CreateTaskOnWorker that has already dispatched
// the task to a DataNode (executing or NodeID > 0) or changed task state.
func (t *ClusteringCompactionTask) retryOnErrorForProcess(err error, startState datapb.CompactionTaskState, expectedGen uint64) {
	if err == nil {
		return
	}
	isNotFound := errors.Is(err, merr.ErrCollectionNotFound)
	var rejectedActive bool
	updated, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
		state := cur.GetState()
		if state == datapb.CompactionTaskState_executing ||
			(state == datapb.CompactionTaskState_pipelining && (cur.GetNodeID() > 0 || t.LastDispatchedNodeID() > 0)) ||
			state != startState ||
			t.stateGen.Load() != expectedGen {
			rejectedActive = true
			return false
		}
		return true
	}, func(task *datapb.CompactionTask) {
		if merr.IsRetryableErr(err) && task.RetryTimes < t.maxRetryTimes {
			task.RetryTimes++
		} else {
			SetState(datapb.CompactionTaskState_failed)(task)
			setFailReason(err.Error())(task)
		}
	})
	if saveErr != nil {
		mlog.Warn(context.TODO(), "Failed to updateAndSaveTaskMeta in retryOnErrorForProcess", mlog.Err(saveErr))
		return
	}
	if !updated && rejectedActive && isNotFound {
		mlog.Warn(context.TODO(), "collection not found while clustering task active on worker, canceling cooperatively",
			mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
			mlog.Int64("collectionID", t.GetTaskProto().GetCollectionID()))
		t.Cancel()
	}
}

func (t *ClusteringCompactionTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	if t.IsCanceled() {
		// If a previous worker attempt may still hold plan state (from an earlier
		// retryable failure or a Query transient-error race), restore executing +
		// trackedNode so globalTaskScheduler moves it to runningTasks and confirms
		// terminal state + DropTaskOnWorkerWithError with retry.
		trackedNode := t.GetTaskProto().GetNodeID()
		if trackedNode <= 0 {
			trackedNode = t.LastDispatchedNodeID()
		}
		if trackedNode > 0 {
			if saveErr := t.UpdateAndSaveTaskMeta(
				SetState(datapb.CompactionTaskState_executing),
				SetNodeID(trackedNode),
				clearInternalFailReasonMarker(),
			); saveErr != nil {
				mlog.Warn(context.TODO(), "clusteringCompactionTask failed to restore executing state for canceled tracked node; retaining in memory",
					mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
					mlog.Int64("previousNodeID", trackedNode),
					mlog.Err(saveErr))
				t.setTaskInMemoryLocked(
					SetState(datapb.CompactionTaskState_executing),
					SetNodeID(trackedNode),
					clearInternalFailReasonMarker(),
				)
			}
			return
		}
		if saveErr := t.UpdateAndSaveTaskMeta(
			SetState(datapb.CompactionTaskState_failed),
			setFailReason(CanceledChannelDropReason),
			setEndTime(time.Now().Unix()),
		); saveErr != nil {
			mlog.Warn(context.TODO(), "clusteringCompactionTask failed to persist canceled state",
				mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(saveErr))
		}
		return
	}

	var err error
	defer func() {
		t.retryOnError(err)
	}()

	// don't mark segment level to L2 before clustering compaction after v2.5.0

	if typeutil.IsVectorType(t.GetTaskProto().GetClusteringKeyField().DataType) &&
		t.GetTaskProto().GetAnalyzeVersion() == 0 { // analyze not finished
		err = t.doAnalyze()
		if err != nil {
			mlog.Warn(context.TODO(), "fail to submit analyze task", mlog.Err(err))
			err = merr.WrapErrClusteringCompactionSubmitTaskFail("analyze", err)
		}
	} else {
		err = t.doCompact(nodeID, cluster, resource)
		if err != nil && !errors.Is(err, errClusteringPrevNodeDropPending) {
			mlog.Warn(context.TODO(), "fail to submit compaction task", mlog.Err(err))
			err = merr.WrapErrClusteringCompactionSubmitTaskFail("compact", err)
		}
	}
}

func (t *ClusteringCompactionTask) isAnalyzeFinished() bool {
	analyzeID := t.GetTaskProto().GetAnalyzeTaskID()
	if analyzeID <= 0 {
		return true
	}
	if ptr, ok := t.analyzeScheduler.(globalTask.PendingTaskRemover); ok {
		if ptr.HasTask(analyzeID) {
			// Best-effort remove if pending (e.g. raced with Enqueue or fell back
			// to Init on error under full worker slots).
			if !ptr.TryRemovePendingTask(analyzeID) {
				return false
			}
		}
		return true
	}
	if t.analyzeMeta == nil {
		return true
	}
	at := t.analyzeMeta.GetTask(analyzeID)
	return at == nil ||
		at.GetState() == indexpb.JobState_JobStateFinished ||
		at.GetState() == indexpb.JobState_JobStateFailed
}

func (t *ClusteringCompactionTask) QueryTaskOnWorker(cluster session.Cluster) {
	if g := t.meta.GetProducerChangeGroup(model.SegmentChangeSourceClustering, t.GetTaskProto().GetPlanID(), t.GetTaskProto().GetChannel()); g != nil {
		if t.IsCanceled() {
			opts := []compactionTaskOpt{setEndTime(time.Now().Unix())}
			if g.State == model.SegmentChangeStateCommitted {
				opts = append(opts, PromotePublishedCompleted())
			} else {
				opts = append(opts, PromoteCanceledFailed(CanceledChannelDropReason))
			}
			if saveErr := t.UpdateAndSaveTaskMeta(opts...); saveErr != nil {
				mlog.Warn(context.TODO(), "clusteringCompactionTask failed to persist canceled group state",
					mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(saveErr))
				return
			}
			t.ClearRestartVerifyDrop()
			return
		}
		t.Process()
		return
	}
	taskProto := t.GetTaskProto()
	nodeID := taskProto.GetNodeID()
	if nodeID <= 0 {
		nodeID = t.LastDispatchedNodeID()
	}
	// If task is in analyzing state (or canceled with no worker NodeID), skip
	// querying the DataNode — the compaction has not been submitted yet.
	if taskProto.GetState() == datapb.CompactionTaskState_analyzing || (t.IsCanceled() && nodeID <= 0) {
		if t.IsCanceled() && t.isAnalyzeFinished() {
			if taskProto.GetState() == datapb.CompactionTaskState_completed {
				t.ClearRestartVerifyDrop()
				return
			}
			if saveErr := t.UpdateAndSaveTaskMeta(
				PromoteCanceledFailed(CanceledChannelDropReason),
				setEndTime(time.Now().Unix()),
			); saveErr != nil {
				mlog.Warn(context.TODO(), "clusteringCompactionTask failed to persist canceled analyzing state",
					mlog.Int64("planID", taskProto.GetPlanID()), mlog.Err(saveErr))
				return
			}
			t.ClearRestartVerifyDrop()
		}
		return
	}

	var err error
	defer func() {
		t.retryOnError(err)
	}()

	var result *datapb.CompactionPlanResult
	result, err = cluster.QueryCompaction(nodeID, &datapb.CompactionStateRequest{
		PlanID: taskProto.GetPlanID(),
	})
	if err != nil || result == nil {
		if errors.Is(err, merr.ErrCompactionResultNotFound) && !t.IsWorkerDropConfirmed() {
			if dropErr := cluster.DropCompaction(nodeID, taskProto.GetPlanID()); dropErr != nil && !errors.Is(dropErr, merr.ErrNodeNotFound) {
				mlog.Warn(context.TODO(), "clusteringCompactionTask failed to drop task with unavailable result", mlog.Err(dropErr))
				// Keep querying this worker; retryOnError must not fail the task.
				err = nil
				return
			}
			t.MarkWorkerDropConfirmed()
		}
		mlog.Warn(context.TODO(), "clusteringCompactionTask failed to get compaction result", mlog.Err(err))
		if errors.Is(err, merr.ErrNodeNotFound) || errors.Is(err, merr.ErrCompactionResultNotFound) || t.IsWorkerDropConfirmed() {
			if t.IsCanceled() {
				if errors.Is(err, merr.ErrNodeNotFound) {
					t.MarkWorkerDropConfirmed()
				}
				if taskProto.GetState() == datapb.CompactionTaskState_completed {
					t.ClearRestartVerifyDrop()
					err = nil
					return
				}
				// Preserve workerDropConfirmed=true so DropTaskOnWorkerWithError
				// skips a duplicate DropCompaction RPC and only clears NodeID.
				if saveErr := t.UpdateAndSaveTaskMeta(
					PromoteCanceledFailed(CanceledChannelDropReason),
					setEndTime(time.Now().Unix()),
				); saveErr != nil {
					mlog.Warn(context.TODO(), "clusteringCompactionTask failed to persist canceled state on query error", mlog.Err(saveErr))
				} else {
					t.ClearRestartVerifyDrop()
				}
				err = nil
				return
			}
			t.ClearDispatchedNode()
			err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining), SetNodeID(meta.NullNodeID))
			if err != nil {
				mlog.Warn(context.TODO(), "update clustering compaction task meta failed", mlog.Err(err))
				return
			}
			t.ClearWorkerDropConfirmed()
			return
		}
		// Transient query error (regardless of cancellation): keep executing + NodeID
		// and do not spend retryOnError budget or reset NodeID to NullNodeID.
		err = nil
		return
	}
	mlog.Debug(context.TODO(), "compaction result", mlog.String("result state", result.GetState().String()),
		mlog.Int("result segments num", len(result.GetSegments())), mlog.Int("result string length", len(result.String())))
	switch result.GetState() {
	case datapb.CompactionTaskState_pipelining, datapb.CompactionTaskState_executing:
		return
	default:
		if t.IsCanceled() {
			if taskProto.GetState() == datapb.CompactionTaskState_completed {
				t.ClearRestartVerifyDrop()
				return
			}
			if saveErr := t.UpdateAndSaveTaskMeta(
				PromoteCanceledFailed(CanceledChannelDropReason),
				setEndTime(time.Now().Unix()),
			); saveErr != nil {
				mlog.Warn(context.TODO(), "clusteringCompactionTask failed to persist canceled terminal state", mlog.Err(saveErr))
				return
			}
			t.ClearRestartVerifyDrop()
			return
		}
	}
	switch result.GetState() {
	case datapb.CompactionTaskState_completed:
		t.result = result
		if len(result.GetSegments()) == 0 {
			mlog.Warn(context.TODO(), "illegal compaction results, this should not happen")
			err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason("compaction result is empty"))
			if err != nil {
				mlog.Warn(context.TODO(), "update clustering compaction task meta failed", mlog.Err(err))
			}
			return
		}

		resultSegmentIDs := lo.Map(result.Segments, func(segment *datapb.CompactionSegment, _ int) int64 {
			return segment.GetSegmentID()
		})

		err = t.meta.ValidateSegmentStateBeforeCompleteCompactionMutation(t.GetTaskProto())
		if err != nil {
			t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(err.Error()))
			return
		}

		if err = binlog.CompressCompactionBinlogs(result.GetSegments()); err != nil {
			mlog.Warn(context.TODO(), "compress compaction result binlogs failed", mlog.Err(err))
			return
		}

		_, err = t.meta.CompleteCompactionMutation(context.TODO(), t.GetTaskProto(), t.result)
		if err != nil {
			mlog.Warn(context.TODO(), "CompleteCompactionMutation for clustering compaction task failed", mlog.Err(err))
			return
		}
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_meta_saved), setTmpSegments(resultSegmentIDs))
		if err != nil {
			mlog.Warn(context.TODO(), "update clustering compaction task meta failed", mlog.Err(err))
			return
		}
		metaSavedGen := t.stateGen.Load()
		if _, advanceErr := t.processMetaSaved(); advanceErr != nil {
			mlog.Warn(context.TODO(), "processMetaSaved failed", mlog.Err(advanceErr))
			t.retryOnErrorIfState(advanceErr, datapb.CompactionTaskState_meta_saved, metaSavedGen)
		}
	case datapb.CompactionTaskState_failed:
		// The worker carries the typed failure in FailStatus: for a retryable
		// error within retry budget, persist the counted requeue intent FIRST
		// (pipelining, prevNodeID, RetryTimes+1, clusteringRetryRequeueMarker)
		// BEFORE calling DropCompaction. That way:
		//   1) If the requeue KV save fails, the worker still holds the failed
		//      result untouched and the next poll redoes this branch.
		//   2) If DropCompaction times out after deleting the DN entry or
		//      DataCoord restarts before NodeID is cleared, KV durably retains
		//      the counted requeue intent so VerifyPrevWorker confirms idempotent
		//      Drop and clears NodeID without double-counting or failing early.
		//   3) Once DropCompaction confirms, NodeID and marker are cleared to
		//      NullNodeID so the approved retry dispatches immediately.
		if failErr := merr.Error(result.GetFailStatus()); failErr != nil &&
			merr.IsRetryableErr(failErr) &&
			t.GetTaskProto().RetryTimes < t.maxRetryTimes {
			mlog.Info(context.TODO(), "clustering compaction worker failure is retryable, persisting requeue before drop",
				mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
				mlog.FieldNodeID(nodeID),
				mlog.Int32("retryTimes", t.GetTaskProto().GetRetryTimes()),
				mlog.Err(failErr))
			updated, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
				return cur.GetState() == datapb.CompactionTaskState_executing && cur.GetRetryTimes() < t.maxRetryTimes
			}, SetState(datapb.CompactionTaskState_pipelining),
				SetNodeID(nodeID),
				setRetryTimes(t.GetTaskProto().GetRetryTimes()+1),
				setFailReason(clusteringRetryRequeueMarker))
			if saveErr != nil {
				mlog.Warn(context.TODO(),
					"failed to persist clustering compaction requeue; worker still holds failed task, next poll will retry",
					mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
					mlog.Err(saveErr))
				return
			}
			if !updated {
				return
			}
			if !t.IsWorkerDropConfirmed() && nodeID > 0 {
				if dropErr := cluster.DropCompaction(nodeID, t.GetTaskProto().GetPlanID()); dropErr != nil && !errors.Is(dropErr, merr.ErrNodeNotFound) {
					mlog.Warn(context.TODO(),
						"failed to drop retryable clustering failure after requeue persist; VerifyPrevWorker will confirm drop",
						mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
						mlog.FieldNodeID(nodeID),
						mlog.Err(dropErr))
					return
				}
				t.MarkWorkerDropConfirmed()
			}
			if _, clearErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
				return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == nodeID
			}, SetNodeID(meta.NullNodeID), setFailReason("")); clearErr != nil {
				mlog.Warn(context.TODO(),
					"failed to clear NodeID after retryable clustering drop; VerifyPrevWorker will finish clearance",
					mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
					mlog.Err(clearErr))
				return
			}
			t.ClearDispatchedNode()
			t.ClearWorkerDropConfirmed()
			return
		}
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed),
			setFailReason(compactionFailReason(result)))
		if err != nil {
			mlog.Warn(context.TODO(), "update clustering compaction task meta failed", mlog.Err(err))
			return
		}
	case datapb.CompactionTaskState_timeout:
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_timeout), setFailReason("DataNode reported compaction timeout"))
		if err != nil {
			mlog.Warn(context.TODO(), "update clustering compaction task meta failed", mlog.Err(err))
			return
		}
		if t.IsCanceled() {
			if saveErr := t.UpdateAndSaveTaskMeta(
				PromoteCanceledFailed(CanceledChannelDropReason),
				setEndTime(time.Now().Unix()),
			); saveErr != nil {
				mlog.Warn(context.TODO(), "clusteringCompactionTask failed to promote canceled timeout to failed", mlog.Err(saveErr))
			}
		}
	default:
		mlog.Error(context.TODO(), "not support compaction task state", mlog.String("state", result.GetState().String()))
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed),
			setFailReason(fmt.Sprintf("DataNode returned unsupported compaction state: %s", result.GetState().String())))
		if err != nil {
			mlog.Warn(context.TODO(), "update clustering compaction task meta failed", mlog.Err(err))
			return
		}
	}
}

func (t *ClusteringCompactionTask) HasPendingWorkerDrop() bool {
	return t.GetTaskProto().GetNodeID() > 0 || t.LastDispatchedNodeID() > 0
}

func (t *ClusteringCompactionTask) DropTaskOnWorkerWithError(cluster session.Cluster) error {
	nodeID := t.GetTaskProto().GetNodeID()
	if nodeID <= 0 {
		nodeID = t.LastDispatchedNodeID()
	}
	if nodeID <= 0 {
		return nil
	}
	if !t.IsWorkerDropConfirmed() {
		if err := cluster.DropCompaction(nodeID, t.GetTaskProto().GetPlanID()); err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
			mlog.Warn(context.TODO(), "clusteringCompactionTask unable to drop compaction plan",
				mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
				mlog.FieldNodeID(nodeID),
				mlog.Err(err))
			return err
		}
		t.MarkWorkerDropConfirmed()
	}
	if t.compactionTaskMeta != nil {
		_, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
			if cur.GetNodeID() <= 0 {
				return false
			}
			switch cur.GetState() {
			case datapb.CompactionTaskState_failed,
				datapb.CompactionTaskState_completed,
				datapb.CompactionTaskState_meta_saved,
				datapb.CompactionTaskState_indexing,
				datapb.CompactionTaskState_statistic:
				return true
			default:
				return false
			}
		}, SetNodeID(meta.NullNodeID))
		if saveErr != nil {
			mlog.Warn(context.TODO(), "clusteringCompactionTask failed to clear NodeID after DropCompaction, will retry",
				mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(saveErr))
			return saveErr
		}
	}
	t.ClearDispatchedNode()
	t.ClearWorkerDropConfirmed()
	return nil
}

func (t *ClusteringCompactionTask) DropTaskOnWorker(cluster session.Cluster) {
	_ = t.DropTaskOnWorkerWithError(cluster)
}

func (t *ClusteringCompactionTask) GetTaskProto() *datapb.CompactionTask {
	task := t.taskProto.Load()
	if task == nil {
		return nil
	}
	return task.(*datapb.CompactionTask)
}

func NewClusteringCompactionTask(t *datapb.CompactionTask, allocator allocator.Allocator, mt meta.CompactionMeta, compactionTaskMeta *CompactionTaskMeta, indexMeta *index.IndexMeta, analyzeMeta *analyze.AnalyzeMeta, partitionStatsMeta *partitionstats.PartitionStatsMeta, partitionStatsCleaner partitionstats.PartitionStatsCleaner, handler meta.Handler, analyzeScheduler globalTask.GlobalScheduler, ievm index.IndexEngineVersionManager) *ClusteringCompactionTask {
	task := &ClusteringCompactionTask{
		allocator:             allocator,
		meta:                  mt,
		compactionTaskMeta:    compactionTaskMeta,
		indexMeta:             indexMeta,
		analyzeMeta:           analyzeMeta,
		partitionStatsMeta:    partitionStatsMeta,
		partitionStatsCleaner: partitionStatsCleaner,
		handler:               handler,
		analyzeScheduler:      analyzeScheduler,
		ievm:                  ievm,
		maxRetryTimes:         3,
		times:                 taskcommon.NewTimes(),
	}
	task.taskProto.Store(t)
	task.RecordDispatchedNode(t.GetNodeID())
	return task
}

// Note: return True means exit this state machine.
// ONLY return True for Completed, Failed or Timeout
func (t *ClusteringCompactionTask) Process() bool {
	ctx := context.TODO()
	startGen := t.stateGen.Load()
	startProto := t.GetTaskProto()
	startState := startProto.GetState()
	startLastStateStartTime := startProto.GetLastStateStartTime()
	lastState := startState.String()
	selfAdvanced, err := t.retryableProcess(ctx)
	if err != nil {
		t.retryOnErrorForProcess(err, startState, startGen)
	}
	// RetryTimes=0, LastStateStartTime, and EndTime are persisted atomically
	// inside each stage-transition save (processAnalyzing/processMetaSaved/
	// processStats/completeTask) so Process() never performs a post-lock
	// metadata write that could race with a concurrent scheduler dispatch +
	// retry increment.
	afterProto := t.GetTaskProto()
	afterState := afterProto.GetState()
	currentState := afterState.String()
	if selfAdvanced && err == nil {
		ts := time.Now().Unix()
		lastStateDuration := ts - startLastStateStartTime
		metrics.DataCoordCompactionLatency.
			WithLabelValues(fmt.Sprint(typeutil.IsVectorType(startProto.GetClusteringKeyField().DataType)), startProto.Channel, datapb.CompactionType_ClusteringCompaction.String(), lastState).
			Observe(float64(lastStateDuration * 1000))
		if afterState == datapb.CompactionTaskState_completed || afterState == datapb.CompactionTaskState_cleaned {
			elapse := ts - startProto.StartTime
			mlog.Info(context.TODO(), "clustering compaction task total elapse", mlog.Duration("costs", time.Duration(elapse)*time.Second))
			metrics.DataCoordCompactionLatency.
				WithLabelValues(fmt.Sprint(typeutil.IsVectorType(startProto.GetClusteringKeyField().DataType)), startProto.Channel, datapb.CompactionType_ClusteringCompaction.String(), "total").
				Observe(float64(elapse * 1000))
		}
		mlog.Info(context.TODO(), "clustering compaction task state changed", mlog.String("lastState", lastState), mlog.String("currentState", currentState), mlog.Int64("elapse seconds", lastStateDuration))
	}
	mlog.Debug(context.TODO(), "process clustering task", mlog.String("lastState", lastState), mlog.String("currentState", currentState))
	return t.GetTaskProto().State == datapb.CompactionTaskState_completed ||
		t.GetTaskProto().State == datapb.CompactionTaskState_cleaned ||
		t.GetTaskProto().State == datapb.CompactionTaskState_failed ||
		t.GetTaskProto().State == datapb.CompactionTaskState_timeout
}

// retryableProcess process task's state transfer, return error if not work as expected
// the outer Process will set state and retry times according to the error type(retryable or not-retryable)
func (t *ClusteringCompactionTask) retryableProcess(ctx context.Context) (bool, error) {
	state := t.GetTaskProto().GetState()
	if state == datapb.CompactionTaskState_completed ||
		state == datapb.CompactionTaskState_cleaned ||
		state == datapb.CompactionTaskState_failed ||
		state == datapb.CompactionTaskState_timeout {
		return false, nil
	}

	// While the worker is actively executing compaction (or analyzing), Process()
	// must NOT transition the task to failed on GetCollection failures or a
	// dropped collection: failing early would invoke DropTaskOnWorker while
	// DataNode is still running (which DataNode ignores, leaking e.tasks).
	// Instead, cooperatively cancel so QueryTaskOnWorker waits for worker
	// completion and then performs confirmed DropTaskOnWorkerWithError.
	if state == datapb.CompactionTaskState_executing || state == datapb.CompactionTaskState_analyzing {
		coll, err := t.handler.GetCollection(ctx, t.GetTaskProto().GetCollectionID())
		if err != nil {
			if errors.Is(err, merr.ErrCollectionNotFound) {
				mlog.Warn(context.TODO(), "collection not found while clustering task active on worker, canceling cooperatively",
					mlog.Int64("collectionID", t.GetTaskProto().GetCollectionID()), mlog.Err(err))
				t.Cancel()
				return false, nil
			}
			mlog.Warn(context.TODO(), "fail to get collection while clustering task active on worker",
				mlog.Int64("collectionID", t.GetTaskProto().GetCollectionID()), mlog.Err(err))
			return false, nil
		}
		if coll == nil {
			mlog.Warn(context.TODO(), "collection not found while clustering task active on worker, canceling cooperatively",
				mlog.Int64("collectionID", t.GetTaskProto().GetCollectionID()))
			t.Cancel()
			return false, nil
		}
		if state == datapb.CompactionTaskState_analyzing {
			return t.processAnalyzing()
		}
		return false, nil
	}

	coll, err := t.handler.GetCollection(ctx, t.GetTaskProto().GetCollectionID())
	if err != nil {
		if errors.Is(err, merr.ErrCollectionNotFound) {
			mlog.Warn(context.TODO(), "collection not found, it may be dropped, stop clustering compaction task",
				mlog.Int64("collectionID", t.GetTaskProto().GetCollectionID()), mlog.Err(err))
			return false, err
		}
		// retryable
		mlog.Warn(context.TODO(), "fail to get collection", mlog.Int64("collectionID", t.GetTaskProto().GetCollectionID()), mlog.Err(err))
		return false, merr.WrapErrClusteringCompactionGetCollectionFail(t.GetTaskProto().GetCollectionID(), err)
	}
	if coll == nil {
		// not-retryable fail fast if collection is dropped
		mlog.Warn(context.TODO(), "collection not found, it may be dropped, stop clustering compaction task", mlog.Int64("collectionID", t.GetTaskProto().GetCollectionID()))
		return false, merr.WrapErrCollectionNotFound(t.GetTaskProto().GetCollectionID())
	}

	switch state {
	case datapb.CompactionTaskState_meta_saved:
		return t.processMetaSaved()
	case datapb.CompactionTaskState_indexing:
		err := t.processIndexing()
		return err == nil && t.GetTaskProto().GetState() != state, err
	case datapb.CompactionTaskState_statistic:
		return t.processStats()
	}
	return false, nil
}

func (t *ClusteringCompactionTask) Clean() bool {
	mlog.Info(context.TODO(), "clean task", mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.String("type", t.GetTaskProto().GetType().String()))
	return t.doClean() == nil
}

func (t *ClusteringCompactionTask) BuildCompactionRequest() (*datapb.CompactionPlan, error) {
	taskProto := t.taskProto.Load().(*datapb.CompactionTask)
	compactionParams, err := compaction.GenerateJSONParams(taskProto.GetSchema())
	if err != nil {
		return nil, err
	}
	plan := &datapb.CompactionPlan{
		PlanID:                    taskProto.GetPlanID(),
		StartTime:                 taskProto.GetStartTime(),
		Type:                      taskProto.GetType(),
		Channel:                   taskProto.GetChannel(),
		CollectionTtl:             taskProto.GetCollectionTtl(),
		TotalRows:                 taskProto.GetTotalRows(),
		Schema:                    taskProto.GetSchema(),
		ClusteringKeyField:        taskProto.GetClusteringKeyField().GetFieldID(),
		MaxSegmentRows:            taskProto.GetMaxSegmentRows(),
		PreferSegmentRows:         taskProto.GetPreferSegmentRows(),
		AnalyzeResultPath:         path.Join(t.meta.CompactionStorageRoot(), common.AnalyzeStatsPath, metautil.JoinIDPath(taskProto.AnalyzeTaskID, taskProto.AnalyzeVersion)),
		AnalyzeSegmentIds:         taskProto.GetInputSegments(),
		PreAllocatedSegmentIDs:    taskProto.GetPreAllocatedSegmentIDs(),
		SlotUsage:                 t.GetSlotUsage(),
		MaxSize:                   taskProto.GetMaxSize(),
		JsonParams:                compactionParams,
		CurrentScalarIndexVersion: t.ievm.ResolveScalarIndexVersion(),
	}

	taskSchema := taskProto.GetSchema()
	segments := make([]*meta.SegmentInfo, 0, len(taskProto.GetInputSegments()))
	for _, segID := range taskProto.GetInputSegments() {
		segInfo := t.meta.GetHealthySegment(context.TODO(), segID)
		if segInfo == nil {
			return nil, merr.WrapErrSegmentNotFound(segID)
		}
		segments = append(segments, segInfo)
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			SegmentID:           segID,
			CollectionID:        segInfo.GetCollectionID(),
			PartitionID:         segInfo.GetPartitionID(),
			Level:               segInfo.GetLevel(),
			InsertChannel:       segInfo.GetInsertChannel(),
			FieldBinlogs:        segInfo.GetBinlogs(),
			Field2StatslogPaths: segInfo.GetStatslogs(),
			Deltalogs:           segInfo.GetDeltalogs(),
			IsSorted:            segInfo.GetIsSorted(),
			StorageVersion:      segInfo.GetStorageVersion(),
			Manifest:            segInfo.GetManifestPath(),
			FieldLogicalSizes:   meta.SegmentFieldLogicalSizes(segInfo.SegmentInfo),
			CommitTimestamp:     segInfo.GetCommitTimestamp(),
		})
	}
	if err := meta.WrapPluginContext(taskProto.GetCollectionID(), taskProto.GetSchema().GetProperties(), plan); err != nil {
		return nil, err
	}
	plan.ReadBasisBytes = taskresource.BoundedSegmentBasis(taskresource.CompactionInputSize(segments, taskSchema), plan.GetMaxSize())
	logIDRange, err := PreAllocateBinlogIDs(t.allocator, segments, taskSchema)
	if err != nil {
		return nil, err
	}
	plan.BeginLogID = logIDRange.Begin // BeginLogID is deprecated, but still assign it for compatibility.
	plan.PreAllocatedLogIDs = logIDRange
	mlog.Info(context.TODO(), "Compaction handler build clustering compaction plan", mlog.Any("PreAllocatedLogIDs", logIDRange))
	return plan, nil
}

func (t *ClusteringCompactionTask) processMetaSaved() (bool, error) {
	// to ensure compatibility, if a task upgraded from version 2.4 has a status of MetaSave,
	// its TmpSegments will be empty, so skip the stats task, to build index.
	// Guard both transitions under stateMu with cur.GetState() == meta_saved so a
	// delayed QueryTaskOnWorker call cannot overwrite RetryTimes after Process()
	// has already advanced the task out of meta_saved.
	ts := time.Now().Unix()
	if len(t.GetTaskProto().GetTmpSegments()) == 0 {
		mlog.Info(context.TODO(), "tmp segments is nil, skip stats task")
		updated, err := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
			return cur.GetState() == datapb.CompactionTaskState_meta_saved
		}, SetState(datapb.CompactionTaskState_indexing),
			setRetryTimes(0),
			setLastStateStartTime(ts))
		if err != nil {
			return false, err
		}
		if updated {
			meta.NotifySegmentIndexBuild(t.GetTaskProto().GetResultSegments()...)
		}
		return updated, nil
	}
	return t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
		return cur.GetState() == datapb.CompactionTaskState_meta_saved
	}, SetState(datapb.CompactionTaskState_statistic),
		setRetryTimes(0),
		setLastStateStartTime(ts))
}

func (t *ClusteringCompactionTask) processStats() (bool, error) {
	// just the memory step, if it crashes at this step, the state after recovery is CompactionTaskState_statistic.
	resultSegments := make([]int64, 0, len(t.GetTaskProto().GetTmpSegments()))
	if Params.DataCoordCfg.EnableSortCompaction.GetAsBool() {
		existNonStats := false
		tmpToResultSegments := make(map[int64][]int64, len(t.GetTaskProto().GetTmpSegments()))
		for _, segmentID := range t.GetTaskProto().GetTmpSegments() {
			if seg := t.meta.GetSegment(context.TODO(), segmentID); meta.IsEmptySegmentChangeOutput(seg) {
				tmpToResultSegments[segmentID] = nil
				continue
			}
			to, ok := t.meta.GetCompactionTo(segmentID)
			if !ok || to == nil {
				select {
				case meta.GetStatsTaskChSingleton() <- segmentID:
				default:
				}
				existNonStats = true
				continue
			}
			tmpToResultSegments[segmentID] = lo.Map(to, func(segment *meta.SegmentInfo, _ int) int64 { return segment.GetID() })
			resultSegments = append(resultSegments, lo.Map(to, func(segment *meta.SegmentInfo, _ int) int64 { return segment.GetID() })...)
		}

		if existNonStats {
			return false, nil
		}

		if _, err := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
			return cur.GetState() == datapb.CompactionTaskState_statistic
		}, setResultSegments(resultSegments)); err != nil {
			return false, merr.WrapErrClusteringCompactionMetaError("setResultSegments", err)
		}

		if err := t.regeneratePartitionStats(tmpToResultSegments); err != nil {
			mlog.Warn(context.TODO(), "regenerate partition stats failed, wait for retry", mlog.Err(err))
			return false, merr.WrapErrClusteringCompactionMetaError("regeneratePartitionStats", err)
		}
	} else {
		mlog.Info(context.TODO(), "stats task is not enable, set tmp segments to result segments")
		resultSegments = t.GetTaskProto().GetTmpSegments()
	}

	mlog.Info(context.TODO(), "clustering compaction stats task finished",
		mlog.Int64s("tmp segments", t.GetTaskProto().GetTmpSegments()),
		mlog.Int64s("result segments", resultSegments))

	updated, err := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
		return cur.GetState() == datapb.CompactionTaskState_statistic
	}, SetState(datapb.CompactionTaskState_indexing),
		setResultSegments(resultSegments),
		setRetryTimes(0),
		setLastStateStartTime(time.Now().Unix()))
	if err != nil {
		return false, err
	}
	if updated {
		meta.NotifySegmentIndexBuild(resultSegments...)
	}
	return updated, nil
}

// this is just a temporary solution. A more long-term solution should be for the datanode
// to regenerate the clustering information corresponding to each segment and merge them at the vshard level.
func (t *ClusteringCompactionTask) regeneratePartitionStats(tmpToResultSegments map[int64][]int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	chunkManagerFactory := storage.NewChunkManagerFactoryWithParam(Params)
	cli, err := chunkManagerFactory.NewPersistentStorageChunkManager(ctx)
	if err != nil {
		mlog.Error(context.TODO(), "chunk manager init failed", mlog.Err(err))
		return err
	}
	partitionStatsFile := path.Join(cli.RootPath(), common.PartitionStatsPath,
		metautil.JoinIDPath(t.GetTaskProto().GetCollectionID(), t.GetTaskProto().GetPartitionID()), t.GetTaskProto().GetChannel(),
		strconv.FormatInt(t.GetTaskProto().GetPlanID(), 10))

	value, err := cli.Read(ctx, partitionStatsFile)
	if err != nil {
		mlog.Warn(context.TODO(), "read partition stats file failed", mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(err))
		return err
	}

	partitionStats, err := storage.DeserializePartitionsStatsSnapshot(value)
	if err != nil {
		mlog.Warn(context.TODO(), "deserialize partition stats failed", mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(err))
		return err
	}

	for from, to := range tmpToResultSegments {
		stats := partitionStats.SegmentStats[from]
		// stats task only one to
		for _, toID := range to {
			partitionStats.SegmentStats[toID] = stats
		}
		delete(partitionStats.SegmentStats, from)
	}

	partitionStatsBytes, err := storage.SerializePartitionStatsSnapshot(partitionStats)
	if err != nil {
		mlog.Warn(context.TODO(), "serialize partition stats failed", mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(err))
		return err
	}

	err = cli.Write(ctx, partitionStatsFile, partitionStatsBytes)
	if err != nil {
		mlog.Warn(context.TODO(), "save partition stats file failed", mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
			mlog.String("path", partitionStatsFile), mlog.Err(err))
		return err
	}
	return nil
}

func (t *ClusteringCompactionTask) processIndexing() error {
	{
		m := t.meta
		if Params.DataCoordCfg.SegmentChangeEnabled.GetAsBool() {
			if _, _, err := m.StageAdmittedChange(context.TODO(), meta.ClusteringPublicationGroup(t.GetTaskProto()), true); err != nil {
				return err
			}
			return t.completeTask()
		}
		if m.GetProducerChangeGroup(model.SegmentChangeSourceClustering, t.GetTaskProto().GetPlanID(), t.GetTaskProto().GetChannel()) != nil {
			return t.completeTask()
		}
	}
	// Check every live per-segment definition: an unknown schema is not logical completion.
	collectionIndexes := t.indexMeta.GetSegmentLevelIndexes(t.GetTaskProto().GetCollectionID())
	if len(collectionIndexes) == 0 {
		mlog.Debug(context.TODO(), "the collection has no index, no need to do indexing")
		return t.completeTask()
	}
	indexed := func() bool {
		for _, collectionIndex := range collectionIndexes {
			for _, segmentID := range t.GetTaskProto().GetResultSegments() {
				segmentIndexState := t.indexMeta.GetSegmentIndexState(t.GetTaskProto().GetCollectionID(), segmentID, collectionIndex.IndexID)
				mlog.Debug(context.TODO(), "segment index state", mlog.String("segment", segmentIndexState.String()))
				if segmentIndexState.GetState() != commonpb.IndexState_Finished {
					return false
				}
			}
		}
		return true
	}()
	mlog.Debug(context.TODO(), "check compaction result segments index states",
		mlog.Bool("indexed", indexed), mlog.Int64s("segments", t.GetTaskProto().ResultSegments))
	if indexed {
		return t.completeTask()
	}
	return nil
}

func (t *ClusteringCompactionTask) markResultSegmentsVisible() error {
	var operators []meta.UpdateOperator
	for _, segID := range t.GetTaskProto().GetResultSegments() {
		operators = append(operators, meta.SetSegmentIsInvisible(segID, false))
		operators = append(operators, meta.UpdateSegmentPartitionStatsVersionOperator(segID, t.GetTaskProto().GetPlanID()))
	}

	err := t.meta.UpdateSegmentsInfo(context.TODO(), operators...)
	if err != nil {
		mlog.Warn(context.TODO(), "markResultSegmentVisible UpdateSegmentsInfo fail", mlog.Err(err))
		return merr.WrapErrClusteringCompactionMetaError("markResultSegmentVisible UpdateSegmentsInfo", err)
	}
	return nil
}

func (t *ClusteringCompactionTask) markInputSegmentsDropped() error {
	var operators []meta.UpdateOperator
	// mark
	for _, segID := range t.GetTaskProto().GetInputSegments() {
		operators = append(operators, meta.UpdateStatusOperator(segID, commonpb.SegmentState_Dropped))
	}
	err := t.meta.UpdateSegmentsInfo(context.TODO(), operators...)
	if err != nil {
		mlog.Warn(context.TODO(), "markInputSegmentsDropped UpdateSegmentsInfo fail", mlog.Err(err))
		return merr.WrapErrClusteringCompactionMetaError("markInputSegmentsDropped UpdateSegmentsInfo", err)
	}
	return nil
}

// indexed is the final state of a clustering compaction task
// one task should only run this once
func (t *ClusteringCompactionTask) completeTask() error {
	{
		m := t.meta
		g, handled, err := m.StageAdmittedChange(m.CompactionContext(), meta.ClusteringPublicationGroup(t.GetTaskProto()), false)
		if err != nil {
			return err
		}
		if handled {
			if g.State == model.SegmentChangeStateFailed || g.State == model.SegmentChangeStateAborted {
				_, err = t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
					return cur.GetState() == datapb.CompactionTaskState_indexing
				}, SetState(datapb.CompactionTaskState_failed), setFailReason(g.FailReason))
				return err
			}
			if g.State != model.SegmentChangeStateCommitted {
				return nil
			}
			ts := time.Now().Unix()
			_, err = t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
				return cur.GetState() == datapb.CompactionTaskState_indexing
			}, SetState(datapb.CompactionTaskState_completed),
				setRetryTimes(0),
				setLastStateStartTime(ts),
				setEndTime(ts))
			return err
		}
	}
	var err error
	// first mark result segments visible
	if err = t.markResultSegmentsVisible(); err != nil {
		return err
	}

	// update current partition stats version
	// at this point, the segment view includes both the input segments and the result segments.
	// Persist the stats info and the current-version pointer bump as a single
	// composite catalog write (info first, version pointer last as the commit
	// marker), so a crash cannot leave the current version pointing at a stats
	// set that was never persisted.
	if err = t.partitionStatsMeta.SavePartitionStatsAndVersion(&datapb.PartitionStatsInfo{
		CollectionID: t.GetTaskProto().GetCollectionID(),
		PartitionID:  t.GetTaskProto().GetPartitionID(),
		VChannel:     t.GetTaskProto().GetChannel(),
		Version:      t.GetTaskProto().GetPlanID(),
		SegmentIDs:   t.GetTaskProto().GetResultSegments(),
		CommitTime:   time.Now().Unix(),
	}, t.GetTaskProto().GetPlanID()); err != nil {
		return merr.WrapErrClusteringCompactionMetaError("SavePartitionStatsAndVersion", err)
	}

	ts := time.Now().Unix()
	if _, err = t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
		return cur.GetState() == datapb.CompactionTaskState_indexing
	}, SetState(datapb.CompactionTaskState_completed),
		setRetryTimes(0),
		setLastStateStartTime(ts),
		setEndTime(ts)); err != nil {
		mlog.Warn(context.TODO(), "completeTask update task state to completed failed", mlog.Err(err))
		return err
	}
	// mark input segments as dropped
	// now, the segment view only includes the result segments.
	if err = t.markInputSegmentsDropped(); err != nil {
		mlog.Warn(context.TODO(), "mark input segments as Dropped failed, skip it and wait retry")
	}
	// The SegmentMeta mutation is committed (outputs visible, inputs dropped);
	// schedule an asynchronous DataView snapshot reconciliation. The recompute
	// runs on the latest SegmentMeta, so it observes both the visibility flip
	// and the input retirement in one projection.
	{
		mt := t.meta
		mt.RecomputeCompactionDataView(context.TODO(), t.GetTaskProto().GetCollectionID())
	}

	return nil
}

func (t *ClusteringCompactionTask) processAnalyzing() (bool, error) {
	analyzeTask := t.analyzeMeta.GetTask(t.GetTaskProto().GetAnalyzeTaskID())
	if analyzeTask == nil {
		mlog.Warn(context.TODO(), "analyzeTask not found", mlog.Int64("id", t.GetTaskProto().GetAnalyzeTaskID()))
		return false, merr.WrapErrAnalyzeTaskNotFound(t.GetTaskProto().GetAnalyzeTaskID()) // retryable
	}
	mlog.Info(context.TODO(), "check analyze task state", mlog.Int64("id", t.GetTaskProto().GetAnalyzeTaskID()),
		mlog.Int64("version", analyzeTask.GetVersion()), mlog.String("state", analyzeTask.State.String()))
	switch analyzeTask.State {
	case indexpb.JobState_JobStateFinished:
		if analyzeTask.GetCentroidsFile() == "" {
			// not retryable, fake finished vector clustering is not supported in opensource
			return false, merr.WrapErrClusteringCompactionNotSupportVector()
		}
		// Atomically advance analyzing -> pipelining with RetryTimes=0 and
		// LastStateStartTime under stateMu so a concurrent scheduler dispatch +
		// retry increment can never have its RetryTimes wiped after lock release.
		return t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
			return !t.IsCanceled() && cur.GetState() == datapb.CompactionTaskState_analyzing
		}, setAnalyzeVersion(analyzeTask.GetVersion()),
			SetState(datapb.CompactionTaskState_pipelining),
			setRetryTimes(0),
			setLastStateStartTime(time.Now().Unix()))
	case indexpb.JobState_JobStateFailed:
		mlog.Warn(context.TODO(), "analyze task fail", mlog.Int64("analyzeID", t.GetTaskProto().GetAnalyzeTaskID()))
		return false, merr.WrapErrServiceInternalMsg(analyzeTask.FailReason)
	default:
	}
	return false, nil
}

func (t *ClusteringCompactionTask) resetSegmentCompacting() {
	t.meta.SetSegmentsCompacting(context.TODO(), t.GetTaskProto().GetInputSegments(), false)
}

func (t *ClusteringCompactionTask) isPublished() bool {
	taskProto := t.GetTaskProto()
	if taskProto == nil {
		return false
	}
	if taskProto.GetState() == datapb.CompactionTaskState_completed ||
		taskProto.GetTerminalState() == datapb.CompactionTaskState_completed {
		return true
	}
	if t.meta != nil {
		if g := t.meta.GetProducerChangeGroup(model.SegmentChangeSourceClustering, taskProto.GetPlanID(), taskProto.GetChannel()); g != nil && g.State == model.SegmentChangeStateCommitted {
			return true
		}
	}
	if t.partitionStatsMeta != nil {
		collID := taskProto.GetCollectionID()
		partID := taskProto.GetPartitionID()
		ch := taskProto.GetChannel()
		planID := taskProto.GetPlanID()
		if t.partitionStatsMeta.GetPartitionStats(collID, partID, ch, planID) != nil ||
			t.partitionStatsMeta.GetCurrentPartitionStatsVersion(collID, partID, ch) == planID {
			return true
		}
	}
	return false
}

func (t *ClusteringCompactionTask) doClean() error {
	if t.isPublished() && (t.GetTaskProto().GetState() != datapb.CompactionTaskState_completed ||
		t.GetTaskProto().GetTerminalState() != datapb.CompactionTaskState_completed) {
		if err := t.UpdateAndSaveTaskMeta(PromotePublishedCompleted()); err != nil {
			return err
		}
	}
	{
		m := t.meta
		g := m.GetProducerChangeGroup(model.SegmentChangeSourceClustering, t.GetTaskProto().GetPlanID(), t.GetTaskProto().GetChannel())
		if g != nil && !g.IsTerminal() {
			if err := m.AbortProducerChange(context.TODO(), g, "clustering task cleaned before publication"); err != nil {
				return err
			}
		}
	}
	mlog.Info(context.TODO(), "clean task", mlog.Int64("triggerID", t.GetTaskProto().GetTriggerID()),
		mlog.String("state", t.GetTaskProto().GetState().String()))

	if t.GetTaskProto().GetState() == datapb.CompactionTaskState_completed {
		if err := t.markInputSegmentsDropped(); err != nil {
			return err
		}
	} else {
		isInputDropped := false
		for _, segID := range t.GetTaskProto().GetInputSegments() {
			if t.meta.GetHealthySegment(context.TODO(), segID) == nil {
				isInputDropped = true
				break
			}
		}
		if isInputDropped {
			mlog.Info(context.TODO(), "input segments dropped, doing for compatibility",
				mlog.Int64("triggerID", t.GetTaskProto().GetTriggerID()), mlog.Int64("planID", t.GetTaskProto().GetPlanID()))
			// this task must be generated by v2.4, just for compatibility
			// revert segments meta
			var operators []meta.UpdateOperator
			// revert level of input segments
			// L1 : L1 ->(process)-> L2 ->(clean)-> L1
			// L2 : L2 ->(process)-> L2 ->(clean)-> L2
			for _, segID := range t.GetTaskProto().GetInputSegments() {
				operators = append(operators, meta.RevertSegmentLevelOperator(segID))
			}
			// if result segments are generated but task fail in the other steps, mark them as L1 segments without partitions stats
			for _, segID := range t.GetTaskProto().GetResultSegments() {
				operators = append(operators, meta.UpdateSegmentLevelOperator(segID, datapb.SegmentLevel_L1))
				operators = append(operators, meta.UpdateSegmentPartitionStatsVersionOperator(segID, 0))
			}
			for _, segID := range t.GetTaskProto().GetTmpSegments() {
				// maybe no necessary, there will be no `TmpSegments` that task was generated by v2.4
				operators = append(operators, meta.UpdateSegmentLevelOperator(segID, datapb.SegmentLevel_L1))
				operators = append(operators, meta.UpdateSegmentPartitionStatsVersionOperator(segID, 0))
			}
			err := t.meta.UpdateSegmentsInfo(context.TODO(), operators...)
			if err != nil {
				mlog.Warn(context.TODO(), "UpdateSegmentsInfo fail", mlog.Err(err))
				return merr.WrapErrClusteringCompactionMetaError("UpdateSegmentsInfo", err)
			}
		} else {
			// after v2.5.0, mark the results segment as dropped
			var operators []meta.UpdateOperator
			hasResultSegments := len(t.GetTaskProto().GetResultSegments()) != 0
			if hasResultSegments {
				for _, segID := range t.GetTaskProto().GetResultSegments() {
					// Don't worry about them being loaded; they are all invisible.
					operators = append(operators, meta.UpdateStatusOperator(segID, commonpb.SegmentState_Dropped))
				}
			}

			for _, segID := range t.GetTaskProto().GetTmpSegments() {
				// Don't worry about them being loaded; they are all invisible.
				// tmpSegment is always invisible
				operators = append(operators, meta.UpdateStatusOperator(segID, commonpb.SegmentState_Dropped))
				if !hasResultSegments {
					toSegments, _ := t.meta.GetCompactionTo(segID)
					for _, toSeg := range toSegments {
						operators = append(operators, meta.UpdateStatusOperator(toSeg.GetID(), commonpb.SegmentState_Dropped))
					}
				}
			}
			err := t.meta.UpdateSegmentsInfo(context.TODO(), operators...)
			if err != nil {
				mlog.Warn(context.TODO(), "UpdateSegmentsInfo fail", mlog.Err(err))
				return merr.WrapErrClusteringCompactionMetaError("UpdateSegmentsInfo", err)
			}
		}

		// drop partition stats (and associated AnalyzeTask) if uploaded/created
		if t.partitionStatsCleaner != nil {
			partitionStatsInfo := &datapb.PartitionStatsInfo{
				CollectionID:  t.GetTaskProto().GetCollectionID(),
				PartitionID:   t.GetTaskProto().GetPartitionID(),
				VChannel:      t.GetTaskProto().GetChannel(),
				Version:       t.GetTaskProto().GetPlanID(),
				SegmentIDs:    t.GetTaskProto().GetResultSegments(),
				AnalyzeTaskID: t.GetTaskProto().GetAnalyzeTaskID(),
			}
			err := t.partitionStatsCleaner.CleanPartitionStatsInfo(context.TODO(), partitionStatsInfo)
			if err != nil {
				mlog.Warn(context.TODO(), "gcPartitionStatsInfo fail", mlog.Err(err))
				return merr.WrapErrCleanPartitionStatsFail(fmt.Sprintf("%d-%d-%s-%d", t.GetTaskProto().GetCollectionID(), t.GetTaskProto().GetPartitionID(), t.GetTaskProto().GetChannel(), t.GetTaskProto().GetPlanID()))
			}
		} else if analyzeID := t.GetTaskProto().GetAnalyzeTaskID(); analyzeID > 0 && t.analyzeMeta != nil {
			if at := t.analyzeMeta.GetTask(analyzeID); at != nil &&
				at.GetState() != indexpb.JobState_JobStateFinished &&
				at.GetState() != indexpb.JobState_JobStateFailed {
				if err := t.analyzeMeta.UpdateStateAndNodeID(analyzeID, indexpb.JobState_JobStateFailed, CanceledChannelDropReason, 0); err != nil {
					mlog.Warn(context.TODO(), "failed to mark orphaned analyze task failed during clean",
						mlog.Int64("analyzeTaskID", analyzeID), mlog.Err(err))
					return err
				}
			}
		}
	}

	err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_cleaned))
	if err != nil {
		mlog.Warn(context.TODO(), "clusteringCompactionTask fail to updateAndSaveTaskMeta", mlog.Err(err))
		return err
	}

	// resetSegmentCompacting must be the last step of Clean, to make sure resetSegmentCompacting only called once
	// otherwise, it may unlock segments locked by other compaction tasks
	t.resetSegmentCompacting()
	mlog.Info(context.TODO(), "clusteringCompactionTask clean done")
	return nil
}

func (t *ClusteringCompactionTask) doAnalyze() error {
	if t.IsCanceled() {
		if saveErr := t.UpdateAndSaveTaskMeta(
			SetState(datapb.CompactionTaskState_failed),
			setFailReason(CanceledChannelDropReason),
			setEndTime(time.Now().Unix()),
		); saveErr != nil {
			mlog.Warn(context.TODO(), "clusteringCompactionTask failed to persist canceled state before AddAnalyzeTask",
				mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(saveErr))
		}
		return nil
	}
	analyzeTask := &indexpb.AnalyzeTask{
		CollectionID: t.GetTaskProto().GetCollectionID(),
		PartitionID:  t.GetTaskProto().GetPartitionID(),
		FieldID:      t.GetTaskProto().GetClusteringKeyField().FieldID,
		FieldName:    t.GetTaskProto().GetClusteringKeyField().Name,
		FieldType:    t.GetTaskProto().GetClusteringKeyField().DataType,
		SegmentIDs:   t.GetTaskProto().GetInputSegments(),
		TaskID:       t.GetTaskProto().GetAnalyzeTaskID(),
		State:        indexpb.JobState_JobStateInit,
	}
	if t.IsCanceled() || t.GetTaskProto().GetState() != datapb.CompactionTaskState_pipelining {
		return nil
	}
	err := t.analyzeMeta.AddAnalyzeTask(analyzeTask)
	if err != nil {
		mlog.Warn(context.TODO(), "failed to create analyze task", mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(err))
		return err
	}
	// Atomically verify the task is still pipelining and not canceled BEFORE
	// enqueueing into analyzeScheduler so a concurrent Process() failure or
	// RemoveTasksByChannel cancellation can never be overwritten back to analyzing.
	updated, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
		return !t.IsCanceled() && cur.GetState() == datapb.CompactionTaskState_pipelining
	}, SetState(datapb.CompactionTaskState_analyzing), setAnalyzeTaskID(analyzeTask.GetTaskID()))
	if saveErr != nil {
		if stateErr := t.analyzeMeta.UpdateState(analyzeTask.GetTaskID(), indexpb.JobState_JobStateFailed, saveErr.Error()); stateErr != nil {
			mlog.Warn(context.TODO(), "failed to mark analyze task failed after analyzing meta save failure",
				mlog.Int64("analyzeTaskID", analyzeTask.GetTaskID()), mlog.Err(stateErr))
		}
		return saveErr
	}
	if !updated {
		if stateErr := t.analyzeMeta.UpdateState(analyzeTask.GetTaskID(), indexpb.JobState_JobStateFailed, CanceledChannelDropReason); stateErr != nil {
			mlog.Warn(context.TODO(), "failed to mark aborted analyze task failed before enqueue",
				mlog.Int64("analyzeTaskID", analyzeTask.GetTaskID()), mlog.Err(stateErr))
		}
		if t.IsCanceled() {
			if _, cancelSaveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
				return cur.GetState() == datapb.CompactionTaskState_pipelining
			}, PromoteCanceledFailed(CanceledChannelDropReason), setEndTime(time.Now().Unix())); cancelSaveErr != nil {
				mlog.Warn(context.TODO(), "clusteringCompactionTask failed to persist canceled state before analyze enqueue",
					mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(cancelSaveErr))
			}
		}
		return nil
	}

	if t.IsCanceled() {
		if stateErr := t.analyzeMeta.UpdateState(analyzeTask.GetTaskID(), indexpb.JobState_JobStateFailed, CanceledChannelDropReason); stateErr != nil {
			mlog.Warn(context.TODO(), "failed to mark canceled analyze task failed after analyzing save",
				mlog.Int64("analyzeTaskID", analyzeTask.GetTaskID()), mlog.Err(stateErr))
		}
		if _, revertErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
			return cur.GetState() == datapb.CompactionTaskState_analyzing
		}, PromoteCanceledFailed(CanceledChannelDropReason), SetNodeID(meta.NullNodeID), setEndTime(time.Now().Unix())); revertErr != nil {
			mlog.Warn(context.TODO(), "clusteringCompactionTask failed to revert canceled analyzing state before enqueue",
				mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(revertErr))
		}
		return nil
	}

	t.analyzeScheduler.Enqueue(analyze.NewAnalyzeTask(proto.Clone(analyzeTask).(*indexpb.AnalyzeTask), t.meta, t.analyzeMeta))
	mlog.Info(context.TODO(), "submit analyze task", mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Int64("triggerID", t.GetTaskProto().GetTriggerID()), mlog.Int64("collectionID", t.GetTaskProto().GetCollectionID()), mlog.Int64("id", t.GetTaskProto().GetAnalyzeTaskID()))
	return nil
}

func (t *ClusteringCompactionTask) doCompact(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) error {
	// A task in (pipelining, prevNodeID > 0) may come from either a retryable
	// worker failure OR an earlier crash/ambiguous CreateCompaction timeout.
	// Verify prevNodeID BEFORE BuildCompactionRequest:
	//   - running/completed -> adopt (executing, prevNodeID) without double-dispatch
	//   - failed/timeout/not-found -> confirm Drop(prevNodeID) + clear NodeID
	//   - transient error -> keep (pipelining, prevNodeID) without burning RetryTimes
	if t.VerifyPrevWorker(cluster) {
		st := t.GetTaskProto().GetState()
		if st == datapb.CompactionTaskState_executing || st == datapb.CompactionTaskState_failed {
			return nil
		}
		return errClusteringPrevNodeDropPending
	}

	var err error
	t.plan, err = t.BuildCompactionRequest()
	if err != nil {
		mlog.Warn(context.TODO(), "Failed to BuildCompactionRequest", mlog.Err(err))
		return err
	}

	// Two-phase dispatch:
	// Phase 1: Persist dispatch intent (pipelining, nodeID, dispatch marker)
	// BEFORE sending CreateCompaction so a crash or ambiguous timeout never
	// loses nodeID, stays distinct from already-counted retry requeues and
	// legacy HEAD KV shapes, and bounds repeated undelivered Create timeouts.
	t.RecordDispatchedNode(nodeID)
	updated, metaErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
		return !t.IsCanceled() && cur.GetState() == datapb.CompactionTaskState_pipelining
	}, SetState(datapb.CompactionTaskState_pipelining), SetNodeID(nodeID), setFailReason(clusteringDispatchIntentMarker))
	if metaErr != nil {
		t.ClearDispatchedNode()
		mlog.Warn(context.TODO(), "clusteringCompactionTask failed to persist dispatch intent before CreateCompaction",
			mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.FieldNodeID(nodeID), mlog.Err(metaErr))
		return metaErr
	}
	if !updated {
		t.ClearDispatchedNode()
		if t.IsCanceled() {
			if _, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
				return cur.GetState() == datapb.CompactionTaskState_pipelining
			}, PromoteCanceledFailed(CanceledChannelDropReason), SetNodeID(meta.NullNodeID), setEndTime(time.Now().Unix())); saveErr != nil {
				mlog.Warn(context.TODO(), "clusteringCompactionTask failed to persist canceled state before dispatch", mlog.Err(saveErr))
			}
		}
		return nil
	}
	if t.IsCanceled() {
		if _, revertErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
			return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == nodeID
		}, PromoteCanceledFailed(CanceledChannelDropReason), SetNodeID(meta.NullNodeID), setEndTime(time.Now().Unix())); revertErr != nil {
			mlog.Warn(context.TODO(), "clusteringCompactionTask failed to revert canceled pre-dispatch state; keeping tracked for Query+Drop",
				mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.FieldNodeID(nodeID), mlog.Err(revertErr))
			t.setTaskInMemoryLocked(SetState(datapb.CompactionTaskState_executing), SetNodeID(nodeID), setFailReason(""))
			return nil
		}
		t.ClearDispatchedNode()
		return nil
	}

	err = cluster.CreateCompaction(nodeID, t.GetPlan(), t.GetTaskProto().GetCollectionID(), resource)
	if err != nil {
		mlog.Warn(context.TODO(), "Failed to notify compaction tasks to DataNode",
			mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
			mlog.FieldNodeID(nodeID),
			mlog.Err(err))
		if t.IsCanceled() {
			if isDefiniteCreateReject(err) {
				t.ClearDispatchedNode()
				if saveErr := t.UpdateAndSaveTaskMeta(
					PromoteCanceledFailed(CanceledChannelDropReason),
					SetNodeID(meta.NullNodeID),
					setEndTime(time.Now().Unix()),
				); saveErr != nil {
					mlog.Warn(context.TODO(), "clusteringCompactionTask failed to persist canceled state after reject", mlog.Err(saveErr))
				}
				return nil
			}
			// Ambiguous create failure while canceled: transition to (executing, nodeID)
			// so runningTasks confirms Query + Drop on nodeID.
			if _, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
				return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == nodeID
			}, SetState(datapb.CompactionTaskState_executing), SetNodeID(nodeID), setFailReason("")); saveErr != nil {
				t.setTaskInMemoryLocked(SetState(datapb.CompactionTaskState_executing), SetNodeID(nodeID), setFailReason(""))
			}
			return nil
		}
		if isDefiniteCreateReject(err) || errors.Is(err, merr.ErrCompactionPlanConflict) {
			opts := []compactionTaskOpt{SetState(datapb.CompactionTaskState_pipelining)}
			if !errors.Is(err, merr.ErrCompactionPlanConflict) {
				t.ClearDispatchedNode()
				opts = append(opts, SetNodeID(meta.NullNodeID), setFailReason(""))
			}
			if metaErr := t.UpdateAndSaveTaskMeta(opts...); metaErr != nil {
				mlog.Warn(context.TODO(), "updateAndSaveTaskMeta fail", mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(metaErr))
				return metaErr
			}
			return err
		}
		// Ambiguous transport/timeout failure while NOT canceled: keep persisted
		// (pipelining, nodeID, clusteringDispatchIntentMarker) so next tick
		// verifies prevNodeID without double-dispatch and bounds retries on bare failed.
		return nil
	}
	// Phase 2: Worker accepted the plan -> promote to (executing, nodeID) and clear dispatch marker.
	if _, saveErr := t.updateAndSaveTaskMetaIf(func(cur *datapb.CompactionTask) bool {
		return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == nodeID
	}, SetState(datapb.CompactionTaskState_executing), SetNodeID(nodeID), setFailReason("")); saveErr != nil {
		mlog.Warn(context.TODO(), "clusteringCompactionTask failed to persist executing state after CreateCompaction; retaining in memory",
			mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.FieldNodeID(nodeID), mlog.Err(saveErr))
		t.setTaskInMemoryLocked(SetState(datapb.CompactionTaskState_executing), SetNodeID(nodeID), setFailReason(""))
	}
	return nil
}

func (t *ClusteringCompactionTask) setTaskInMemoryLocked(opts ...compactionTaskOpt) {
	t.stateMu.Lock()
	defer t.stateMu.Unlock()
	t.SetTask(t.ShadowClone(opts...))
	t.stateGen.Add(1)
}

func (t *ClusteringCompactionTask) ShadowClone(opts ...compactionTaskOpt) *datapb.CompactionTask {
	taskClone := proto.Clone(t.GetTaskProto()).(*datapb.CompactionTask)
	for _, opt := range opts {
		opt(taskClone)
	}
	return taskClone
}

func (t *ClusteringCompactionTask) updateAndSaveTaskMetaIf(predicate func(*datapb.CompactionTask) bool, opts ...compactionTaskOpt) (bool, error) {
	t.stateMu.Lock()
	defer t.stateMu.Unlock()

	cur := t.GetTaskProto()
	if predicate != nil && !predicate(cur) {
		return false, nil
	}
	// if task state is completed, cleaned, failed, timeout, then do append end time and save
	if cur.State == datapb.CompactionTaskState_completed ||
		cur.State == datapb.CompactionTaskState_cleaned ||
		cur.State == datapb.CompactionTaskState_failed ||
		cur.State == datapb.CompactionTaskState_timeout {
		ts := time.Now().Unix()
		opts = append(opts, setEndTime(ts))
	}

	task := t.ShadowClone(opts...)
	err := t.saveTaskMeta(task)
	if err != nil {
		mlog.Warn(context.TODO(), "Failed to saveTaskMeta", mlog.Err(err))
		return false, merr.WrapErrClusteringCompactionMetaError("updateAndSaveTaskMeta", err) // retryable
	}
	if task.GetState() != cur.GetState() {
		t.stateGen.Add(1)
	}
	t.SetTask(task)
	mlog.Info(context.TODO(), "updateAndSaveTaskMeta success", mlog.String("task state", t.GetTaskProto().GetState().String()))
	return true, nil
}

func (t *ClusteringCompactionTask) UpdateAndSaveTaskMeta(opts ...compactionTaskOpt) error {
	_, err := t.updateAndSaveTaskMetaIf(nil, opts...)
	return err
}

func (t *ClusteringCompactionTask) saveTaskMeta(task *datapb.CompactionTask) error {
	return t.compactionTaskMeta.SaveCompactionTask(context.TODO(), task)
}

func (t *ClusteringCompactionTask) SaveTaskMeta() error {
	return t.saveTaskMeta(t.GetTaskProto())
}

func (t *ClusteringCompactionTask) GetPlan() *datapb.CompactionPlan {
	return t.plan
}

func (t *ClusteringCompactionTask) GetResult() *datapb.CompactionPlanResult {
	return t.result
}

func (t *ClusteringCompactionTask) SetResult(result *datapb.CompactionPlanResult) {
	t.result = result
}

func (t *ClusteringCompactionTask) SetPlan(plan *datapb.CompactionPlan) {
	t.plan = plan
}

func (t *ClusteringCompactionTask) SetTask(task *datapb.CompactionTask) {
	t.taskProto.Store(task)
}

func (t *ClusteringCompactionTask) SetNodeID(id UniqueID) error {
	return t.UpdateAndSaveTaskMeta(SetNodeID(id))
}

func (t *ClusteringCompactionTask) GetLabel() string {
	return fmt.Sprintf("%d-%s", t.GetTaskProto().PartitionID, t.GetTaskProto().GetChannel())
}

func (t *ClusteringCompactionTask) NeedReAssignNodeID() bool {
	return t.GetTaskProto().GetState() == datapb.CompactionTaskState_pipelining && (t.GetTaskProto().GetNodeID() == 0 || t.GetTaskProto().GetNodeID() == meta.NullNodeID)
}

func (t *ClusteringCompactionTask) GetSlotUsage() int64 {
	return t.GetTaskSlot()
}
