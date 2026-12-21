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

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ CompactionTask = (*ClusterShuffleTask)(nil)

// ClusterShuffleTask drives dual-channel ClusterShuffleCompaction (L1 Shuffle and L2 Shuffle)
// against an already published ClusterStatsSnapshot.
// State machine: pipelining -> executing -> indexing (staged SegmentChangeGroup) -> completed -> cleaned.
type ClusterShuffleTask struct {
	taskProto atomic.Value // *datapb.CompactionTask
	plan      *datapb.CompactionPlan
	result    *datapb.CompactionPlanResult

	allocator          allocator.Allocator
	meta               meta.CompactionMeta
	compactionTaskMeta *CompactionTaskMeta
	handler            meta.Handler
	ievm               index.IndexEngineVersionManager

	maxRetryTimes int32

	times    *taskcommon.Times
	resource taskresource.Cache
}

func NewClusterShuffleTask(
	t *datapb.CompactionTask,
	allocator allocator.Allocator,
	mt meta.CompactionMeta,
	compactionTaskMeta *CompactionTaskMeta,
	handler meta.Handler,
	ievm index.IndexEngineVersionManager,
) *ClusterShuffleTask {
	task := &ClusterShuffleTask{
		allocator:          allocator,
		meta:               mt,
		compactionTaskMeta: compactionTaskMeta,
		handler:            handler,
		ievm:               ievm,
		maxRetryTimes:      3,
		times:              taskcommon.NewTimes(),
	}
	task.taskProto.Store(t)
	return task
}

func (t *ClusterShuffleTask) GetTaskID() int64 {
	return t.GetTaskProto().GetPlanID()
}

func (t *ClusterShuffleTask) GetTaskType() taskcommon.Type {
	return taskcommon.Compaction
}

func (t *ClusterShuffleTask) GetTaskState() taskcommon.State {
	return taskcommon.FromCompactionState(t.GetTaskProto().GetState())
}

func (t *ClusterShuffleTask) GetTaskResource() taskcommon.Resource {
	return t.resource.Get(func() (taskcommon.Resource, bool) {
		task := t.GetTaskProto()
		segments := t.meta.GetSegmentInfos(task.GetInputSegments())
		if len(segments) != len(task.GetInputSegments()) {
			return taskresource.Default(), false
		}
		inputSize := taskresource.CompactionInputSize(segments, task.GetSchema())
		return taskresource.ClusteringCompaction(inputSize, task.GetMaxSize(), task.GetClusteringKeyField()), true
	})
}

func (t *ClusterShuffleTask) GetTaskSlot() int64 {
	const slotUnitBytes = int64(512 * 1024 * 1024)
	mixSlot := max(int64(1), paramtable.Get().DataCoordCfg.MixCompactionSlotUsage.GetAsInt64())
	maxCap := max(int64(8), mixSlot*4)
	task := t.GetTaskProto()
	segments := t.meta.GetSegmentInfos(task.GetInputSegments())
	if len(segments) != len(task.GetInputSegments()) {
		return mixSlot
	}
	inputBytes := taskresource.CompactionInputSize(segments, task.GetSchema())
	if inputBytes <= 0 {
		return mixSlot
	}
	slots := (inputBytes + slotUnitBytes - 1) / slotUnitBytes
	return min(max(int64(1), slots*mixSlot), maxCap)
}

func (t *ClusterShuffleTask) SetTaskTime(timeType taskcommon.TimeType, time time.Time) {
	t.times.SetTaskTime(timeType, time)
}

func (t *ClusterShuffleTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(t.times)
}

func (t *ClusterShuffleTask) GetTaskVersion() int64 {
	return int64(t.GetTaskProto().GetRetryTimes())
}

func (t *ClusterShuffleTask) TaskPriority() int {
	switch paramtable.Get().DataCoordCfg.CompactionTaskPrioritizer.GetValue() {
	case "level", "mix":
		if len(t.GetTaskProto().GetTargetClusterGroupIds()) > 0 {
			return 1
		}
	}
	return 0
}

func (t *ClusterShuffleTask) retryOnError(err error) {
	if err == nil {
		return
	}
	mlog.Warn(context.TODO(), "cluster shuffle compaction task failed", mlog.Err(err))
	if merr.IsRetryableErr(err) && t.GetTaskProto().RetryTimes < t.maxRetryTimes {
		err = t.UpdateAndSaveTaskMeta(setRetryTimes(t.GetTaskProto().RetryTimes + 1))
	} else {
		mlog.Error(context.TODO(), "cluster shuffle task fail with unretryable reason or meet max retry times", mlog.Err(err))
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(err.Error()))
	}
	if err != nil {
		mlog.Warn(context.TODO(), "cluster shuffle failed to updateAndSaveTaskMeta", mlog.Err(err))
	}
}

func (t *ClusterShuffleTask) refreshRouteSnapshotFromDataView() {
	tp := t.GetTaskProto()
	if tp.GetRouteSnapshot() == nil {
		return
	}
	mt, ok := t.meta.(*meta.Meta)
	if !ok || mt == nil || mt.DataViewManager == nil {
		return
	}
	lease, err := mt.DataViewManager.Latest(mt.CompactionContext(), tp.GetCollectionID())
	if err != nil || lease == nil {
		return
	}
	defer lease.Deref()
	scope := clusterTaskScope(tp)
	part := dataview.ClusterPartition(lease.DataView(), scope)
	if part == nil {
		return
	}
	for _, ref := range part.GetClusterStats() {
		if proto.Equal(ref.GetScope(), scope) && ref.GetVersion() > tp.GetRouteSnapshot().GetVersion() {
			if targetGIDs := tp.GetTargetClusterGroupIds(); len(targetGIDs) > 0 && mt.ChunkManager != nil {
				snap, rErr := mt.LoadClusterStatsSnapshot(mt.CompactionContext(), ref.GetPath(), ref)
				if rErr != nil || snap == nil || snap.Metadata() == nil {
					return
				}
				for _, targetGID := range targetGIDs {
					if targetGID > 0 && clusterutil.FindGroupState(snap.Metadata(), targetGID) == nil {
						return
					}
				}
			}
			latestRef := proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef)
			if saveErr := t.UpdateAndSaveTaskMeta(func(p *datapb.CompactionTask) {
				p.RouteSnapshot = latestRef
			}); saveErr == nil && t.compactionTaskMeta != nil {
				t.compactionTaskMeta.TrackClusterShuffle(scope, tp.GetPlanID(), tp.GetTargetClusterGroupIds()...)
			}
			return
		}
	}
}

func (t *ClusterShuffleTask) BuildCompactionRequest() (*datapb.CompactionPlan, error) {
	t.refreshRouteSnapshotFromDataView()
	taskProto := t.GetTaskProto()
	if taskProto.GetRouteSnapshot() == nil {
		return nil, merr.WrapErrDataIntegrityMsg("cluster shuffle plan %d requires route snapshot", taskProto.GetPlanID())
	}
	return buildClusteringCompactionPlan(taskProto, t.allocator, t.meta, t.ievm, t.GetSlotUsage(), "", true)
}

func (t *ClusterShuffleTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	var err error
	defer func() {
		t.retryOnError(err)
	}()

	t.plan, err = t.BuildCompactionRequest()
	if err != nil {
		mlog.Warn(context.TODO(), "cluster shuffle failed to build compaction request", mlog.Err(err))
		err = merr.WrapErrClusteringCompactionSubmitTaskFail("compact", err)
		return
	}
	err = submitCompactionPlanToWorker(t.GetTaskProto(), t.plan, nodeID, cluster, resource, t.UpdateAndSaveTaskMeta)
	if err != nil {
		mlog.Warn(context.TODO(), "cluster shuffle failed to submit compaction task", mlog.Err(err))
		err = merr.WrapErrClusteringCompactionSubmitTaskFail("compact", err)
	}
}

func (t *ClusterShuffleTask) QueryTaskOnWorker(cluster session.Cluster) {
	tp := t.GetTaskProto()
	if g := t.meta.GetProducerChangeGroup(model.SegmentChangeSourceClusterShuffle, tp.GetPlanID(), tp.GetChannel()); g != nil {
		if tp.GetState() == datapb.CompactionTaskState_executing {
			if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_indexing), setResultSegments(g.NewSegmentIDs)); err != nil {
				return
			}
		}
		t.Process()
		return
	}
	if tp.GetState() == datapb.CompactionTaskState_pipelining {
		return
	}

	var err error
	defer func() {
		t.retryOnError(err)
	}()

	var result *datapb.CompactionPlanResult
	result, err = cluster.QueryCompaction(tp.GetNodeID(), &datapb.CompactionStateRequest{
		PlanID: tp.GetPlanID(),
	})
	if err != nil || result == nil {
		if errors.Is(err, merr.ErrCompactionResultNotFound) {
			if dropErr := cluster.DropCompaction(tp.GetNodeID(), tp.GetPlanID()); dropErr != nil {
				mlog.Warn(context.TODO(), "clusterShuffleTask failed to drop task with unavailable result", mlog.Err(dropErr))
				err = nil
				return
			}
		}
		mlog.Warn(context.TODO(), "clusterShuffleTask failed to get compaction result", mlog.Err(err))
		ops := []compactionTaskOpt{SetState(datapb.CompactionTaskState_pipelining)}
		if errors.Is(err, merr.ErrCompactionResultNotFound) || errors.Is(err, merr.ErrNodeNotFound) {
			ops = append(ops, SetNodeID(meta.NullNodeID))
		}
		err = t.UpdateAndSaveTaskMeta(ops...)
		if err != nil {
			mlog.Warn(context.TODO(), "update cluster shuffle task meta failed", mlog.Err(err))
		}
		return
	}

	switch result.GetState() {
	case datapb.CompactionTaskState_completed:
		t.result = result
		err = stageClusterCompactionResult(t.meta, tp, result, t.UpdateAndSaveTaskMeta)
	case datapb.CompactionTaskState_pipelining, datapb.CompactionTaskState_executing:
		return
	case datapb.CompactionTaskState_failed:
		if failErr := merr.Error(result.GetFailStatus()); failErr != nil &&
			merr.IsRetryableErr(failErr) &&
			tp.RetryTimes < t.maxRetryTimes {
			mlog.Info(context.TODO(), "cluster shuffle worker failure is retryable, requeueing",
				mlog.Int64("planID", tp.GetPlanID()),
				mlog.Int32("retryTimes", tp.GetRetryTimes()),
				mlog.Err(failErr))
			if saveErr := t.UpdateAndSaveTaskMeta(
				SetState(datapb.CompactionTaskState_pipelining),
				setRetryTimes(tp.GetRetryTimes()+1)); saveErr != nil {
				mlog.Warn(context.TODO(),
					"failed to persist cluster shuffle requeue; the worker still holds the failed task, the next poll will retry",
					mlog.Int64("planID", tp.GetPlanID()),
					mlog.Err(saveErr))
			}
			return
		}
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(compactionFailReason(result)))
	case datapb.CompactionTaskState_timeout:
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_timeout), setFailReason("DataNode reported compaction timeout"))
	default:
		mlog.Error(context.TODO(), "not support cluster shuffle compaction task state", mlog.String("state", result.GetState().String()))
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed),
			setFailReason(fmt.Sprintf("DataNode returned unsupported compaction state: %s", result.GetState().String())))
	}
}

func (t *ClusterShuffleTask) DropTaskOnWorker(cluster session.Cluster) {
	if err := cluster.DropCompaction(t.GetTaskProto().GetNodeID(), t.GetTaskProto().GetPlanID()); err != nil {
		mlog.Warn(context.TODO(), "clusterShuffleTask unable to drop compaction plan", mlog.Err(err))
	}
}

func (t *ClusterShuffleTask) Process() bool {
	ctx := context.TODO()
	lastState := t.GetTaskProto().GetState().String()
	if err := t.retryableProcess(ctx); err != nil {
		t.retryOnError(err)
	}

	currentState := t.GetTaskProto().State.String()
	if currentState != lastState {
		ts := time.Now().Unix()
		lastStateDuration := ts - t.GetTaskProto().GetLastStateStartTime()
		metrics.DataCoordCompactionLatency.
			WithLabelValues(fmt.Sprint(typeutil.IsVectorType(t.GetTaskProto().GetClusteringKeyField().GetDataType())), t.GetTaskProto().Channel, datapb.CompactionType_ClusterShuffleCompaction.String(), lastState).
			Observe(float64(lastStateDuration * 1000))
		updateOps := []compactionTaskOpt{setRetryTimes(0), setLastStateStartTime(ts)}

		if t.GetTaskProto().State == datapb.CompactionTaskState_completed || t.GetTaskProto().State == datapb.CompactionTaskState_cleaned {
			updateOps = append(updateOps, setEndTime(ts))
			elapse := ts - t.GetTaskProto().StartTime
			mlog.Info(ctx, "cluster shuffle compaction task total elapse", mlog.Duration("costs", time.Duration(elapse)*time.Second))
			metrics.DataCoordCompactionLatency.
				WithLabelValues(fmt.Sprint(typeutil.IsVectorType(t.GetTaskProto().GetClusteringKeyField().GetDataType())), t.GetTaskProto().Channel, datapb.CompactionType_ClusterShuffleCompaction.String(), "total").
				Observe(float64(elapse * 1000))
		}
		if err := t.UpdateAndSaveTaskMeta(updateOps...); err != nil {
			mlog.Warn(ctx, "cluster shuffle failed to updateAndSaveTaskMeta", mlog.Err(err))
		}
		mlog.Info(ctx, "cluster shuffle compaction task state changed", mlog.String("lastState", lastState), mlog.String("currentState", currentState), mlog.Int64("elapse seconds", lastStateDuration))
	}
	return t.GetTaskProto().State == datapb.CompactionTaskState_completed ||
		t.GetTaskProto().State == datapb.CompactionTaskState_cleaned ||
		t.GetTaskProto().State == datapb.CompactionTaskState_failed ||
		t.GetTaskProto().State == datapb.CompactionTaskState_timeout
}

func (t *ClusterShuffleTask) retryableProcess(ctx context.Context) error {
	tp := t.GetTaskProto()
	if tp.State == datapb.CompactionTaskState_completed ||
		tp.State == datapb.CompactionTaskState_cleaned ||
		tp.State == datapb.CompactionTaskState_failed ||
		tp.State == datapb.CompactionTaskState_timeout {
		return nil
	}

	coll, err := t.handler.GetCollection(ctx, tp.GetCollectionID())
	if err != nil {
		mlog.Warn(ctx, "cluster shuffle fail to get collection", mlog.Int64("collectionID", tp.GetCollectionID()), mlog.Err(err))
		return merr.WrapErrClusteringCompactionGetCollectionFail(tp.GetCollectionID(), err)
	}
	if coll == nil {
		mlog.Warn(ctx, "collection not found, stop cluster shuffle compaction task", mlog.Int64("collectionID", tp.GetCollectionID()))
		return merr.WrapErrCollectionNotFound(tp.GetCollectionID())
	}

	switch tp.State {
	case datapb.CompactionTaskState_indexing, datapb.CompactionTaskState_statistic:
		return pollClusterPublication(t.meta, tp, t.UpdateAndSaveTaskMeta)
	}
	return nil
}

func (t *ClusterShuffleTask) Clean() bool {
	tp := t.GetTaskProto()
	mlog.Info(context.TODO(), "clean cluster shuffle task", mlog.Int64("planID", tp.GetPlanID()), mlog.String("type", tp.GetType().String()))
	if err := abortOrCompleteClusterChangeGroup(t.meta, model.SegmentChangeSourceClusterShuffle, tp, t.UpdateAndSaveTaskMeta, "cluster shuffle task cleaned before publication"); err != nil {
		return false
	}
	scope := clusterTaskScope(tp)
	if t.compactionTaskMeta != nil {
		t.compactionTaskMeta.ReleaseClusterShuffle(scope, tp.GetPlanID())
	}
	if fullMeta, ok := t.meta.(*meta.Meta); ok && fullMeta != nil {
		fullMeta.DeltaLedger().UnregisterTaskEverywhere(tp.GetPlanID())
	}
	if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_cleaned)); err != nil {
		return false
	}
	t.meta.SetSegmentsCompacting(context.TODO(), tp.GetInputSegments(), false)
	return true
}

func (t *ClusterShuffleTask) GetTaskProto() *datapb.CompactionTask {
	task := t.taskProto.Load()
	if task == nil {
		return nil
	}
	return task.(*datapb.CompactionTask)
}

func (t *ClusterShuffleTask) ShadowClone(opts ...compactionTaskOpt) *datapb.CompactionTask {
	taskClone := proto.Clone(t.GetTaskProto()).(*datapb.CompactionTask)
	for _, opt := range opts {
		opt(taskClone)
	}
	return taskClone
}

func (t *ClusterShuffleTask) UpdateAndSaveTaskMeta(opts ...compactionTaskOpt) error {
	if t.GetTaskProto().State == datapb.CompactionTaskState_completed ||
		t.GetTaskProto().State == datapb.CompactionTaskState_cleaned ||
		t.GetTaskProto().State == datapb.CompactionTaskState_failed ||
		t.GetTaskProto().State == datapb.CompactionTaskState_timeout {
		opts = append(opts, setEndTime(time.Now().Unix()))
	}

	task := t.ShadowClone(opts...)
	if err := t.compactionTaskMeta.SaveCompactionTask(context.TODO(), task); err != nil {
		mlog.Warn(context.TODO(), "cluster shuffle failed to saveTaskMeta", mlog.Err(err))
		return merr.WrapErrClusteringCompactionMetaError("updateAndSaveTaskMeta", err)
	}
	t.SetTask(task)
	return nil
}

func (t *ClusterShuffleTask) SaveTaskMeta() error {
	return t.compactionTaskMeta.SaveCompactionTask(context.TODO(), t.GetTaskProto())
}

func (t *ClusterShuffleTask) SetTask(task *datapb.CompactionTask) {
	t.taskProto.Store(task)
}

func (t *ClusterShuffleTask) SetNodeID(id UniqueID) error {
	return t.UpdateAndSaveTaskMeta(SetNodeID(id))
}

func (t *ClusterShuffleTask) GetLabel() string {
	return fmt.Sprintf("%d-%s", t.GetTaskProto().PartitionID, t.GetTaskProto().GetChannel())
}

func (t *ClusterShuffleTask) NeedReAssignNodeID() bool {
	return t.GetTaskProto().GetState() == datapb.CompactionTaskState_pipelining && (t.GetTaskProto().GetNodeID() == 0 || t.GetTaskProto().GetNodeID() == meta.NullNodeID)
}

func (t *ClusterShuffleTask) GetSlotUsage() int64 {
	return t.GetTaskSlot()
}
