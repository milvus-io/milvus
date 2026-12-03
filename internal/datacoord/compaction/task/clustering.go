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
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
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

	times    *taskcommon.Times
	resource taskresource.Cache
}

func (t *ClusteringCompactionTask) GetTaskID() int64 {
	return t.GetTaskProto().GetPlanID()
}

func (t *ClusteringCompactionTask) GetTaskType() taskcommon.Type {
	return taskcommon.Compaction
}

func (t *ClusteringCompactionTask) GetTaskState() taskcommon.State {
	return taskcommon.FromCompactionState(t.GetTaskProto().GetState())
}

// GetTaskResource: a clustering compaction buckets its input in memory up to
// a share of the worker, so it is priced by its input with that share as the
// cap (see taskresource.ClusteringCompaction).
func (t *ClusteringCompactionTask) GetTaskResource() taskcommon.Resource {
	return t.resource.Get(func() (taskcommon.Resource, bool) {
		inputSize, ok := compactionInputSize(t.meta, t.GetTaskProto())
		if !ok {
			return taskresource.Default(), false
		}
		return taskresource.ClusteringCompaction(inputSize), true
	})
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

func (t *ClusteringCompactionTask) retryOnError(err error) {
	if err != nil {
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
}

func (t *ClusteringCompactionTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	var err error
	defer func() {
		t.retryOnError(err)
	}()

	// don't mark segment level to L2 before clustering compaction after v2.5.0

	tp := t.GetTaskProto()
	if typeutil.IsVectorType(tp.GetClusteringKeyField().GetDataType()) && !isGlobalClusterTask(tp) {
		err = merr.WrapErrDataIntegrityMsg("vector clustering plan %d requires an analyze mode", t.GetTaskID())
		return
	}
	if isGlobalClusterTask(tp) && tp.GetAnalyzeVersion() == 0 {
		err = t.submitClusterAnalyze()
		if err != nil {
			mlog.Warn(context.TODO(), "fail to submit analyze task", mlog.Err(err))
			err = merr.WrapErrClusteringCompactionSubmitTaskFail("analyze", err)
		}
	} else {
		err = t.doCompact(nodeID, cluster, resource)
		if err != nil {
			mlog.Warn(context.TODO(), "fail to submit compaction task", mlog.Err(err))
			err = merr.WrapErrClusteringCompactionSubmitTaskFail("compact", err)
		}
	}
}

func (t *ClusteringCompactionTask) QueryTaskOnWorker(cluster session.Cluster) {
	tp := t.GetTaskProto()
	g := t.meta.GetProducerChangeGroup(model.SegmentChangeSourceClustering, tp.GetPlanID(), tp.GetChannel())
	if isGlobalClusterTask(tp) && g != nil && (!g.HasCluster() || g.Cluster.Attempt != tp.GetClusterAttempt() ||
		(g.Cluster.EffectiveKind() == model.ClusterChangeKindTopologyReplace && !proto.Equal(g.Cluster.ExpectedSnapshot, tp.GetExpectedSnapshot()))) {
		return
	}
	if g != nil && (!g.HasCluster() || !g.Cluster.AwaitingOutputs) {
		if g.HasCluster() && tp.GetState() == datapb.CompactionTaskState_executing {
			if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_statistic), setTmpSegments(g.NewSegmentIDs)); err != nil {
				return
			}
		}
		t.Process()
		return
	}
	// If task is in analyzing state, skip querying the DataNode — the compaction has not been
	// submitted yet. The state transition (analyzing → pipelining) is driven by Process() /
	// processAnalyzing(). Once the state becomes pipelining, the scheduler will move the task
	// back to pendingTasks and CreateTaskOnWorker will call doCompact.
	state := tp.GetState()
	if state == datapb.CompactionTaskState_analyzing || (state == datapb.CompactionTaskState_pipelining && isGlobalClusterTask(tp)) {
		return
	}

	var err error
	defer func() {
		t.retryOnError(err)
	}()

	var result *datapb.CompactionPlanResult
	result, err = cluster.QueryCompaction(t.GetTaskProto().GetNodeID(), &datapb.CompactionStateRequest{
		PlanID: t.GetTaskProto().GetPlanID(),
	})
	if err != nil || result == nil {
		if errors.Is(err, merr.ErrCompactionResultNotFound) {
			if dropErr := cluster.DropCompaction(t.GetTaskProto().GetNodeID(), t.GetTaskProto().GetPlanID()); dropErr != nil {
				mlog.Warn(context.TODO(), "clusteringCompactionTask failed to drop task with unavailable result", mlog.Err(dropErr))
				// Keep querying this worker; retryOnError must not fail the task.
				err = nil
				return
			}
		}
		mlog.Warn(context.TODO(), "clusteringCompactionTask failed to get compaction result", mlog.Err(err))
		if isGlobalClusterTask(tp) && g != nil && g.Cluster.AwaitingOutputs {
			_ = t.meta.(*meta.Meta).AbortProducerChange(t.meta.CompactionContext(), g, "worker compaction result lost before materialization")
		}
		ops := []compactionTaskOpt{SetState(datapb.CompactionTaskState_pipelining)}
		if errors.Is(err, merr.ErrCompactionResultNotFound) || errors.Is(err, merr.ErrNodeNotFound) {
			ops = append(ops, SetNodeID(meta.NullNodeID))
		}
		err = t.UpdateAndSaveTaskMeta(ops...)
		if err != nil {
			mlog.Warn(context.TODO(), "update clustering compaction task meta failed", mlog.Err(err))
		}
		return
	}
	mlog.Debug(context.TODO(), "compaction result", mlog.String("result state", result.GetState().String()),
		mlog.Int("result segments num", len(result.GetSegments())), mlog.Int("result string length", len(result.String())))
	switch result.GetState() {
	case datapb.CompactionTaskState_completed:
		t.result = result
		if len(result.GetSegments()) == 0 && !isGlobalClusterTask(t.GetTaskProto()) {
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

		if isGlobalClusterTask(t.GetTaskProto()) {
			root := t.meta.CompactionStorageRoot()
			for _, seg := range result.GetSegments() {
				if seg.GetManifest() != "" || len(seg.GetClusterStatsLogs()) == 0 {
					continue
				}
				var rawPaths []string
				for _, fl := range seg.GetClusterStatsLogs() {
					for _, b := range fl.GetBinlogs() {
						if b.GetLogPath() != "" {
							rawPaths = append(rawPaths, b.GetLogPath())
						}
					}
				}
				if len(rawPaths) > 0 && !metautil.MatchesClusterRowStatsPaths(root, "", t.GetTaskProto().GetCollectionID(), t.GetTaskProto().GetPartitionID(), seg.GetSegmentID(), seg.GetClusterFieldId(), rawPaths) {
					err = merr.WrapErrDataIntegrityMsg("cluster compaction segment %d references foreign row stats path", seg.GetSegmentID())
					mlog.Warn(context.TODO(), "invalid cluster compaction row stats paths", mlog.Err(err))
					return
				}
			}
		}

		if err = binlog.CompressCompactionBinlogs(result.GetSegments()); err != nil {
			mlog.Warn(context.TODO(), "compress compaction result binlogs failed", mlog.Err(err))
			return
		}

		if isGlobalClusterTask(t.GetTaskProto()) {
			_, err = t.meta.(*meta.Meta).MaterializeClusterWorkerResult(t.meta.CompactionContext(), t.GetTaskProto(), t.result)
			if err == nil {
				err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_statistic), setTmpSegments(resultSegmentIDs))
			}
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
		err = t.processMetaSaved()
		if err != nil {
			mlog.Warn(context.TODO(), "processMetaSaved failed", mlog.Err(err))
		}
	case datapb.CompactionTaskState_pipelining, datapb.CompactionTaskState_executing:
		return
	case datapb.CompactionTaskState_failed:
		// The worker now carries the typed failure in FailStatus: a retryable
		// error (OOM, transient storage) requeues within the existing retry
		// budget instead of terminating, and a permanent one persists its
		// code/reason instead of a bare `failed`.
		if failErr := merr.Error(result.GetFailStatus()); failErr != nil &&
			merr.IsRetryableErr(failErr) &&
			t.GetTaskProto().RetryTimes < t.maxRetryTimes {
			mlog.Info(context.TODO(), "clustering compaction worker failure is retryable, requeueing",
				mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
				mlog.Int32("retryTimes", t.GetTaskProto().GetRetryTimes()),
				mlog.Err(failErr))
			if isGlobalClusterTask(tp) && g != nil && g.Cluster.AwaitingOutputs {
				_ = t.meta.(*meta.Meta).AbortProducerChange(t.meta.CompactionContext(), g, failErr.Error())
			}
			// Persist the requeue FIRST and produce no worker-side effect here.
			// This makes the transition recoverable in both orders: if the meta
			// write fails, nothing has changed on the worker -- it still holds
			// the failed task with its FailStatus -- so the next poll simply
			// redoes this branch. The stale entry on the old node is removed
			// idempotently by doCompact right before the resubmission (see
			// there), which is why the old NodeID is kept instead of being reset
			// to NullNodeID: the scheduler picks the next node from the slot
			// heap and never reads it, and doCompact needs it to know where to
			// drop.
			// Deliberately NOT assigned to `err`: the deferred retryOnError
			// would treat a transient etcd failure here as a task failure and
			// spend retry budget (or, past the budget, persist a terminal
			// failure) for something the next poll simply redoes.
			if saveErr := t.UpdateAndSaveTaskMeta(
				SetState(datapb.CompactionTaskState_pipelining),
				setRetryTimes(t.GetTaskProto().GetRetryTimes()+1)); saveErr != nil {
				mlog.Warn(context.TODO(),
					"failed to persist clustering compaction requeue; the worker "+
						"still holds the failed task, the next poll will retry",
					mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
					mlog.Err(saveErr))
			}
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

func (t *ClusteringCompactionTask) DropTaskOnWorker(cluster session.Cluster) {
	if err := cluster.DropCompaction(t.GetTaskProto().GetNodeID(), t.GetTaskProto().GetPlanID()); err != nil {
		mlog.Warn(context.TODO(), "clusteringCompactionTask unable to drop compaction plan", mlog.Err(err))
	}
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
	return task
}

// Note: return True means exit this state machine.
// ONLY return True for Completed, Failed or Timeout
func (t *ClusteringCompactionTask) Process() bool {
	ctx := context.TODO()
	lastState := t.GetTaskProto().GetState().String()
	err := t.retryableProcess(ctx)
	if err != nil {
		t.retryOnError(err)
	}
	// task state update, refresh retry times count
	currentState := t.GetTaskProto().State.String()
	if currentState != lastState {
		ts := time.Now().Unix()
		lastStateDuration := ts - t.GetTaskProto().GetLastStateStartTime()
		metrics.DataCoordCompactionLatency.
			WithLabelValues(fmt.Sprint(typeutil.IsVectorType(t.GetTaskProto().GetClusteringKeyField().DataType)), t.GetTaskProto().Channel, datapb.CompactionType_ClusteringCompaction.String(), lastState).
			Observe(float64(lastStateDuration * 1000))
		updateOps := []compactionTaskOpt{setRetryTimes(0), setLastStateStartTime(ts)}

		if t.GetTaskProto().State == datapb.CompactionTaskState_completed || t.GetTaskProto().State == datapb.CompactionTaskState_cleaned {
			updateOps = append(updateOps, setEndTime(ts))
			elapse := ts - t.GetTaskProto().StartTime
			mlog.Info(context.TODO(), "clustering compaction task total elapse", mlog.Duration("costs", time.Duration(elapse)*time.Second))
			metrics.DataCoordCompactionLatency.
				WithLabelValues(fmt.Sprint(typeutil.IsVectorType(t.GetTaskProto().GetClusteringKeyField().DataType)), t.GetTaskProto().Channel, datapb.CompactionType_ClusteringCompaction.String(), "total").
				Observe(float64(elapse * 1000))
		}
		err = t.UpdateAndSaveTaskMeta(updateOps...)
		if err != nil {
			mlog.Warn(context.TODO(), "Failed to updateAndSaveTaskMeta", mlog.Err(err))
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
func (t *ClusteringCompactionTask) retryableProcess(ctx context.Context) error {
	if t.GetTaskProto().State == datapb.CompactionTaskState_completed ||
		t.GetTaskProto().State == datapb.CompactionTaskState_cleaned ||
		t.GetTaskProto().State == datapb.CompactionTaskState_failed ||
		t.GetTaskProto().State == datapb.CompactionTaskState_timeout {
		return nil
	}

	coll, err := t.handler.GetCollection(ctx, t.GetTaskProto().GetCollectionID())
	if err != nil {
		// retryable
		mlog.Warn(context.TODO(), "fail to get collection", mlog.Int64("collectionID", t.GetTaskProto().GetCollectionID()), mlog.Err(err))
		return merr.WrapErrClusteringCompactionGetCollectionFail(t.GetTaskProto().GetCollectionID(), err)
	}
	if coll == nil {
		// not-retryable fail fast if collection is dropped
		mlog.Warn(context.TODO(), "collection not found, it may be dropped, stop clustering compaction task", mlog.Int64("collectionID", t.GetTaskProto().GetCollectionID()))
		return merr.WrapErrCollectionNotFound(t.GetTaskProto().GetCollectionID())
	}

	switch t.GetTaskProto().State {
	case datapb.CompactionTaskState_analyzing:
		return t.processAnalyzing()
	case datapb.CompactionTaskState_meta_saved:
		return t.processMetaSaved()
	case datapb.CompactionTaskState_indexing:
		return t.processIndexing()
	case datapb.CompactionTaskState_statistic:
		return t.processStats()
	}
	return nil
}

func (t *ClusteringCompactionTask) Clean() bool {
	mlog.Info(context.TODO(), "clean task", mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.String("type", t.GetTaskProto().GetType().String()))
	return t.doClean() == nil
}

func (t *ClusteringCompactionTask) BuildCompactionRequest() (*datapb.CompactionPlan, error) {
	taskProto := t.taskProto.Load().(*datapb.CompactionTask)
	if typeutil.IsVectorType(taskProto.GetClusteringKeyField().GetDataType()) && !isGlobalClusterTask(taskProto) {
		return nil, merr.WrapErrDataIntegrityMsg("vector clustering plan %d requires an analyze mode", taskProto.GetPlanID())
	}
	compactionParams, err := compaction.GenerateJSONParams(taskProto.GetSchema())
	if err != nil {
		return nil, err
	}
	analyzeResultPath := path.Join(t.meta.CompactionStorageRoot(), common.AnalyzeStatsPath, metautil.JoinIDPath(taskProto.GetAnalyzeTaskID(), taskProto.GetAnalyzeVersion()))
	if isGlobalClusterTask(taskProto) {
		analyzeResultPath = metautil.BuildClusterAnalyzeResultPath(t.meta.CompactionStorageRoot(), taskProto.GetAnalyzeTaskID(), taskProto.GetAnalyzeVersion())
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
		AnalyzeResultPath:         analyzeResultPath,
		AnalyzeSegmentIds:         taskProto.GetInputSegments(),
		AnalyzeMode:               taskProto.GetAnalyzeMode(),
		ClusterMappingSnapshot:    taskProto.GetMappingSnapshot(),
		PreAllocatedSegmentIDs:    taskProto.GetPreAllocatedSegmentIDs(),
		SlotUsage:                 t.GetSlotUsage(),
		MaxSize:                   taskProto.GetMaxSize(),
		JsonParams:                compactionParams,
		CurrentScalarIndexVersion: t.ievm.ResolveScalarIndexVersion(),
	}

	// The namespace compactor builds the text index inline and needs analyzer resources in ref mode.
	taskSchema := taskProto.GetSchema()
	if len(taskSchema.GetFileResourceIds()) > 0 && common.UsesNamespacePartitionKey(taskSchema) &&
		fileresource.IsRefMode(paramtable.Get().CommonCfg.DNFileResourceMode.GetValue()) {
		resources, err := t.meta.GetFileResources(context.Background(), taskSchema.GetFileResourceIds()...)
		if err != nil {
			mlog.Warn(context.TODO(), "get file resources for clustering compaction failed", mlog.Int64("collectionID", taskProto.GetCollectionID()), mlog.Err(err))
			return nil, merr.Wrap(err, "get file resources for compaction failed")
		}
		plan.FileResources = resources
	}

	for _, segID := range taskProto.GetInputSegments() {
		segInfo := t.meta.GetHealthySegment(context.TODO(), segID)
		if segInfo == nil {
			return nil, merr.WrapErrSegmentNotFound(segID)
		}
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			SegmentID:              segID,
			CollectionID:           segInfo.GetCollectionID(),
			PartitionID:            segInfo.GetPartitionID(),
			Level:                  segInfo.GetLevel(),
			ClusterGroupId:         segInfo.GetClusterGroupId(),
			ClusterFieldId:         segInfo.GetClusterFieldId(),
			ClusterStatsLogs:       segInfo.GetClusterStatsLogs(),
			ClusterSnapshotVersion: segInfo.GetClusterSnapshotVersion(),
			InsertChannel:          segInfo.GetInsertChannel(),
			FieldBinlogs:           segInfo.GetBinlogs(),
			Field2StatslogPaths:    segInfo.GetStatslogs(),
			Deltalogs:              segInfo.GetDeltalogs(),
			IsSorted:               segInfo.GetIsSorted(),
			IsSortedByNamespace:    segInfo.GetIsSortedByNamespace(),
			StorageVersion:         segInfo.GetStorageVersion(),
			Manifest:               segInfo.GetManifestPath(),
			FieldLogicalSizes:      meta.SegmentFieldLogicalSizes(segInfo.SegmentInfo),
			CommitTimestamp:        segInfo.GetCommitTimestamp(),
		})
	}
	if isGlobalClusterTask(taskProto) {
		g, groupErr := t.meta.GetCompactionChangeGroup(taskProto)
		if groupErr != nil {
			return nil, groupErr
		}
		if g == nil || !g.HasCluster() || g.IsTerminal() || !g.Cluster.AwaitingOutputs {
			return nil, merr.WrapErrDataIntegrityMsg("global compaction plan %d requires an active reservation", taskProto.GetPlanID())
		}
		if exp := taskProto.GetExpectedSnapshot(); exp != nil {
			plan.ClusterExpectedSnapshot = proto.Clone(exp).(*clusteringpb.ClusterSnapshotRef)
		}
		plan.ClusterAttempt = g.Cluster.Attempt
		plan.ClusterNumClusters = taskProto.GetNumClusters()
		plan.ClusterMetricType = taskProto.GetClusterMetricType()
		plan.ClusterStableIdBegin = taskProto.GetClusterStableIdBegin()
		plan.AnalyzeCentroidsFile = taskProto.GetAnalyzeCentroidsFile()
		plan.ScoreDriftTolerance = Params.DataCoordCfg.GlobalIndexScoreDriftTolerance.GetAsFloat()
		if g.Cluster.EffectiveKind() == model.ClusterChangeKindTopologyReplace {
			if g.Cluster.CandidateSnapshot == nil {
				return nil, merr.WrapErrDataIntegrityMsg("TrainAndAssign plan %d missing candidate snapshot", taskProto.GetPlanID())
			}
			plan.ClusterCandidateSnapshot = proto.Clone(g.Cluster.CandidateSnapshot).(*clusteringpb.ClusterSnapshotRef)
		} else {
			scope := g.Cluster.Scope()
			plan.ClusterDriftPartialPath = metautil.BuildClusterDeltaPath(
				t.meta.CompactionStorageRoot(),
				scope.GetCollectionId(),
				scope.GetPartitionId(),
				scope.GetChannel(),
				scope.GetFieldId(),
				taskProto.GetPlanID(),
				g.Cluster.Attempt,
			)
		}
	}
	if err := meta.WrapPluginContext(taskProto.GetCollectionID(), taskProto.GetSchema().GetProperties(), plan); err != nil {
		return nil, err
	}
	logIDRange, err := PreAllocateBinlogIDs(t.allocator, t.meta.GetSegmentInfos(taskProto.GetInputSegments()), taskProto.GetSchema())
	if err != nil {
		return nil, err
	}
	plan.BeginLogID = logIDRange.Begin // BeginLogID is deprecated, but still assign it for compatibility.
	plan.PreAllocatedLogIDs = logIDRange
	mlog.Info(context.TODO(), "Compaction handler build clustering compaction plan", mlog.Any("PreAllocatedLogIDs", logIDRange))
	return plan, nil
}

func (t *ClusteringCompactionTask) processMetaSaved() error {
	// to ensure compatibility, if a task upgraded from version 2.4 has a status of MetaSave,
	// its TmpSegments will be empty, so skip the stats task, to build index.
	if len(t.GetTaskProto().GetTmpSegments()) == 0 {
		mlog.Info(context.TODO(), "tmp segments is nil, skip stats task")
		if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_indexing)); err != nil {
			return err
		}
		meta.NotifySegmentIndexBuild(t.GetTaskProto().GetResultSegments()...)
		return nil
	}
	return t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_statistic))
}

func (t *ClusteringCompactionTask) processStats() error {
	if isGlobalClusterTask(t.GetTaskProto()) {
		return t.finalizeGlobalOutputs(t.meta.CompactionContext())
	}
	// just the memory step, if it crashes at this step, the state after recovery is CompactionTaskState_statistic.
	resultSegments := make([]int64, 0, len(t.GetTaskProto().GetTmpSegments()))
	if Params.DataCoordCfg.EnableSortCompaction.GetAsBool() {
		existNonStats := false
		tmpToResultSegments := make(map[int64][]int64, len(t.GetTaskProto().GetTmpSegments()))
		for _, segmentID := range t.GetTaskProto().GetTmpSegments() {
			seg := t.meta.GetSegment(context.TODO(), segmentID)
			if meta.IsEmptySegmentChangeOutput(seg) {
				tmpToResultSegments[segmentID] = nil
				continue
			}
			if seg != nil && (seg.GetIsSorted() || seg.GetIsSortedByNamespace()) {
				tmpToResultSegments[segmentID] = []int64{segmentID}
				resultSegments = append(resultSegments, segmentID)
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
			return nil
		}

		task := t.ShadowClone(setResultSegments(resultSegments))
		err := t.saveTaskMeta(task)
		if err != nil {
			return merr.WrapErrClusteringCompactionMetaError("setResultSegments", err)
		}

		if err := t.regeneratePartitionStats(tmpToResultSegments); err != nil {
			mlog.Warn(context.TODO(), "regenerate partition stats failed, wait for retry", mlog.Err(err))
			return merr.WrapErrClusteringCompactionMetaError("regeneratePartitionStats", err)
		}
	} else {
		mlog.Info(context.TODO(), "stats task is not enable, set tmp segments to result segments")
		resultSegments = t.GetTaskProto().GetTmpSegments()
	}

	mlog.Info(context.TODO(), "clustering compaction stats task finished",
		mlog.Int64s("tmp segments", t.GetTaskProto().GetTmpSegments()),
		mlog.Int64s("result segments", resultSegments))

	if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_indexing), setResultSegments(resultSegments)); err != nil {
		return err
	}
	meta.NotifySegmentIndexBuild(resultSegments...)
	return nil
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
	if isGlobalClusterTask(t.GetTaskProto()) {
		return t.pollGlobalPublication()
	}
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
	// Check every live definition: an unknown schema is not logical completion.
	collectionIndexes := t.indexMeta.GetIndexesForCollection(t.GetTaskProto().GetCollectionID(), "")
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
				return t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(g.FailReason))
			}
			if g.State != model.SegmentChangeStateCommitted {
				return nil
			}
			return t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_completed))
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

	if err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_completed)); err != nil {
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

func (t *ClusteringCompactionTask) processAnalyzing() error {
	if !isGlobalClusterTask(t.GetTaskProto()) {
		return merr.WrapErrDataIntegrityMsg("analyzing plan %d requires an analyze mode", t.GetTaskID())
	}
	analyzeTask := t.analyzeMeta.GetTask(t.GetTaskProto().GetAnalyzeTaskID())
	if analyzeTask == nil {
		mlog.Warn(context.TODO(), "analyzeTask not found", mlog.Int64("id", t.GetTaskProto().GetAnalyzeTaskID()))
		return merr.WrapErrAnalyzeTaskNotFound(t.GetTaskProto().GetAnalyzeTaskID()) // retryable
	}
	mlog.Info(context.TODO(), "check analyze task state", mlog.Int64("id", t.GetTaskProto().GetAnalyzeTaskID()),
		mlog.Int64("version", analyzeTask.GetVersion()), mlog.String("state", analyzeTask.State.String()))
	switch analyzeTask.State {
	case indexpb.JobState_JobStateFinished:
		return t.prepareGlobalMapping(t.meta.CompactionContext(), analyzeTask)
	case indexpb.JobState_JobStateFailed:
		mlog.Warn(context.TODO(), "analyze task fail", mlog.Int64("analyzeID", t.GetTaskProto().GetAnalyzeTaskID()))
		return merr.WrapErrServiceInternalMsg(analyzeTask.FailReason)
	default:
	}
	return nil
}

func (t *ClusteringCompactionTask) resetSegmentCompacting() {
	t.meta.SetSegmentsCompacting(context.TODO(), t.GetTaskProto().GetInputSegments(), false)
}

func (t *ClusteringCompactionTask) doClean() error {
	{
		m := t.meta
		tp := t.GetTaskProto()
		g := m.GetProducerChangeGroup(model.SegmentChangeSourceClustering, tp.GetPlanID(), tp.GetChannel())
		if isGlobalClusterTask(tp) && g != nil && (!g.HasCluster() || g.Cluster.Attempt != tp.GetClusterAttempt() || !proto.Equal(g.Cluster.ExpectedSnapshot, tp.GetExpectedSnapshot())) {
			// A later owner controls this plan's persisted task and input claim.
			// Retire the stale in-process object without aborting or unlocking it.
			return nil
		}
		if isGlobalClusterTask(tp) && tp.GetAnalyzeTaskID() > 0 {
			if err := t.analyzeMeta.AbortClusterTask(m.CompactionContext(), tp.GetAnalyzeTaskID(), tp.GetAnalyzeMode(), globalTaskScope(tp), t.analyzeScheduler.AbortAndRemoveTask); err != nil {
				return err
			}
		}
		if g != nil && g.State == model.SegmentChangeStateCommitted && tp.GetState() != datapb.CompactionTaskState_completed {
			if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_completed)); err != nil {
				return err
			}
		}
		if g != nil && !g.IsTerminal() {
			if err := m.AbortProducerChange(context.TODO(), g, "clustering task cleaned before publication"); err != nil {
				return err
			}
		}
	}
	if isGlobalClusterTask(t.GetTaskProto()) {
		if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_cleaned)); err != nil {
			return err
		}
		t.resetSegmentCompacting()
		return nil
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

		// drop partition stats if uploaded
		partitionStatsInfo := &datapb.PartitionStatsInfo{
			CollectionID: t.GetTaskProto().GetCollectionID(),
			PartitionID:  t.GetTaskProto().GetPartitionID(),
			VChannel:     t.GetTaskProto().GetChannel(),
			Version:      t.GetTaskProto().GetPlanID(),
			SegmentIDs:   t.GetTaskProto().GetResultSegments(),
		}
		err := t.partitionStatsCleaner.CleanPartitionStatsInfo(context.TODO(), partitionStatsInfo)
		if err != nil {
			mlog.Warn(context.TODO(), "gcPartitionStatsInfo fail", mlog.Err(err))
			return merr.WrapErrCleanPartitionStatsFail(fmt.Sprintf("%d-%d-%s-%d", t.GetTaskProto().GetCollectionID(), t.GetTaskProto().GetPartitionID(), t.GetTaskProto().GetChannel(), t.GetTaskProto().GetPlanID()))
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

func (t *ClusteringCompactionTask) submitClusterAnalyze() error {
	tp := t.GetTaskProto()
	ctx := t.meta.CompactionContext()
	if err := t.reserveGlobalAttempt(ctx); err != nil {
		return err
	}
	analyzeTask := t.analyzeMeta.GetTask(tp.GetAnalyzeTaskID())
	if analyzeTask == nil {
		analyzeTask = &indexpb.AnalyzeTask{
			CollectionID:     tp.GetCollectionID(),
			PartitionID:      tp.GetPartitionID(),
			FieldID:          tp.GetClusteringKeyField().GetFieldID(),
			FieldName:        tp.GetClusteringKeyField().GetName(),
			FieldType:        tp.GetClusteringKeyField().GetDataType(),
			SegmentIDs:       tp.GetInputSegments(),
			TaskID:           tp.GetAnalyzeTaskID(),
			State:            indexpb.JobState_JobStateInit,
			Mode:             tp.GetAnalyzeMode(),
			ExpectedSnapshot: tp.GetExpectedSnapshot(),
			NumClusters:      tp.GetNumClusters(),
			MetricType:       tp.GetClusterMetricType(),
		}
		if err := t.analyzeMeta.AddAnalyzeTask(analyzeTask); err != nil {
			mlog.Warn(context.TODO(), "failed to create analyze task", mlog.Int64("planID", tp.GetPlanID()), mlog.Err(err))
			return err
		}
	}

	t.analyzeScheduler.Enqueue(analyze.NewAnalyzeTask(proto.Clone(analyzeTask).(*indexpb.AnalyzeTask), t.meta, t.analyzeMeta))

	mlog.Info(context.TODO(), "submit analyze task", mlog.Int64("planID", tp.GetPlanID()), mlog.Int64("triggerID", tp.GetTriggerID()), mlog.Int64("collectionID", tp.GetCollectionID()), mlog.Int64("id", tp.GetAnalyzeTaskID()))
	return t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_analyzing))
}

func (t *ClusteringCompactionTask) doCompact(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) error {
	var err error
	if isGlobalClusterTask(t.GetTaskProto()) {
		if err = t.reserveGlobalAttempt(t.meta.CompactionContext()); err != nil {
			return err
		}
	}
	t.plan, err = t.BuildCompactionRequest()
	if err != nil {
		mlog.Warn(context.TODO(), "Failed to BuildCompactionRequest", mlog.Err(err))
		return err
	}
	// A task requeued after a retryable worker failure still has its plan
	// registered on the previous node (the DataNode only removes a failed entry
	// on DropCompactionPlan). Drop it idempotently before resubmitting --
	// RemoveTask is a no-op for an unknown planID and DropCompactionPlan always
	// reports success -- so a resubmission to the same node is not rejected
	// with ErrDuplicatedCompactionTask, and a resubmission to a different node
	// does not leak the stale entry. A failure here is only logged: if the old
	// node is gone its entry went with it, and if it is alive but unreachable
	// the resubmission below either lands on another node or is rejected as a
	// duplicate, and retryOnError brings the task back here for another go.
	// Any task with a real previous node may have left a plan entry there
	// (the DataNode only removes a failed entry on DropCompactionPlan), so the
	// gate is NodeID alone. It must NOT also require RetryTimes > 0: the
	// CreateCompaction failure below returns with the NodeID kept, and
	// Process's state-change refresh resets RetryTimes to 0 when it interleaves
	// with the scheduler-side requeue -- either would skip the drop and every
	// same-node resubmission would then be rejected as a duplicate until the
	// budget ran out. A fresh task has NodeID 0 (proto zero value) or
	// NullNodeID(-1) and issues no drop; for anything else the drop is
	// idempotent, so dropping when there was nothing to drop is a no-op.
	if prev := t.GetTaskProto().GetNodeID(); prev > 0 {
		if dropErr := cluster.DropCompaction(prev, t.GetTaskProto().GetPlanID()); dropErr != nil {
			mlog.Warn(context.TODO(),
				"failed to drop the previous plan before resubmitting clustering compaction",
				mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
				mlog.Int64("previousNodeID", prev),
				mlog.Err(dropErr))
		}
	}
	err = cluster.CreateCompaction(nodeID, t.GetPlan(), t.GetTaskProto().GetCollectionID(), resource)
	if err != nil {
		originNodeID := t.GetTaskProto().GetNodeID()
		mlog.Warn(context.TODO(), "Failed to notify compaction tasks to DataNode",
			mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
			mlog.Int64("nodeID", originNodeID),
			mlog.Err(err))
		// Keep the NodeID: if the drop above failed and this create was to the
		// same node (rejected as a duplicate), resetting to NullNodeID would
		// erase the only record of where the stale plan lives -- the next
		// attempt would skip the drop and be rejected again until the retry
		// budget ran out, and the terminal cleanup would target NullNodeID and
		// leave the entry on the worker until restart. Keeping it costs
		// nothing: the scheduler picks the next node from the slot heap and
		// never reads it.
		if metaErr := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining)); metaErr != nil {
			mlog.Warn(context.TODO(), "updateAndSaveTaskMeta fail", mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(metaErr))
			return metaErr
		}
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", originNodeID), t.GetTaskProto().GetType().String(), metrics.Executing).Dec()
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), t.GetTaskProto().GetType().String(), metrics.Pending).Inc()
		// Return the ORIGINAL submission error after rolling the metadata back
		// to pipelining: falling through to executing would record the task as
		// running on a node that rejected it, the next poll would synthesize a
		// terminal failed for the never-created worker task, and retryOnError's
		// budget/reschedule would be bypassed entirely.
		return err
	}
	return t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing), SetNodeID(nodeID))
}

func (t *ClusteringCompactionTask) ShadowClone(opts ...compactionTaskOpt) *datapb.CompactionTask {
	taskClone := proto.Clone(t.GetTaskProto()).(*datapb.CompactionTask)
	for _, opt := range opts {
		opt(taskClone)
	}
	return taskClone
}

func (t *ClusteringCompactionTask) UpdateAndSaveTaskMeta(opts ...compactionTaskOpt) error {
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
		mlog.Warn(context.TODO(), "Failed to saveTaskMeta", mlog.Err(err))
		return merr.WrapErrClusteringCompactionMetaError("updateAndSaveTaskMeta", err) // retryable
	}
	t.SetTask(task)
	mlog.Info(context.TODO(), "updateAndSaveTaskMeta success", mlog.String("task state", t.GetTaskProto().GetState().String()))
	return nil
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
