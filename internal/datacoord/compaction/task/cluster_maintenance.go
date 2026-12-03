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

	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

var _ CompactionTask = (*ClusterMaintenanceCompactionTask)(nil)

type ClusterMaintenanceCompactionTask struct {
	taskProto          atomic.Value // *datapb.CompactionTask
	allocator          allocator.Allocator
	meta               meta.CompactionMeta
	compactionTaskMeta *CompactionTaskMeta
	maxRetryTimes      int32
	times              *taskcommon.Times
}

func NewClusterMaintenanceCompactionTask(
	t *datapb.CompactionTask,
	alloc allocator.Allocator,
	mt meta.CompactionMeta,
	compactionTaskMeta *CompactionTaskMeta,
) *ClusterMaintenanceCompactionTask {
	task := &ClusterMaintenanceCompactionTask{
		allocator:          alloc,
		meta:               mt,
		compactionTaskMeta: compactionTaskMeta,
		maxRetryTimes:      3,
		times:              taskcommon.NewTimes(),
	}
	task.taskProto.Store(t)
	return task
}

func (t *ClusterMaintenanceCompactionTask) GetTaskProto() *datapb.CompactionTask {
	v := t.taskProto.Load()
	if v == nil {
		return nil
	}
	return v.(*datapb.CompactionTask)
}

func (t *ClusterMaintenanceCompactionTask) SetTask(task *datapb.CompactionTask) {
	t.taskProto.Store(task)
}

func (t *ClusterMaintenanceCompactionTask) ShadowClone(opts ...compactionTaskOpt) *datapb.CompactionTask {
	taskClone := proto.Clone(t.GetTaskProto()).(*datapb.CompactionTask)
	for _, opt := range opts {
		opt(taskClone)
	}
	return taskClone
}

func (t *ClusterMaintenanceCompactionTask) SaveTaskMeta() error {
	return t.compactionTaskMeta.SaveCompactionTask(context.TODO(), t.GetTaskProto())
}

func (t *ClusterMaintenanceCompactionTask) UpdateAndSaveTaskMeta(opts ...compactionTaskOpt) error {
	task := t.ShadowClone(opts...)
	if task.State == datapb.CompactionTaskState_completed ||
		task.State == datapb.CompactionTaskState_cleaned ||
		task.State == datapb.CompactionTaskState_failed ||
		task.State == datapb.CompactionTaskState_timeout {
		task.EndTime = time.Now().Unix()
	}
	if err := t.compactionTaskMeta.SaveCompactionTask(context.TODO(), task); err != nil {
		return err
	}
	t.SetTask(task)
	return nil
}

func (t *ClusterMaintenanceCompactionTask) GetTaskID() int64 {
	return t.GetTaskProto().GetPlanID()
}

func (t *ClusterMaintenanceCompactionTask) GetTaskType() taskcommon.Type {
	return taskcommon.Compaction
}

func (t *ClusterMaintenanceCompactionTask) GetTaskState() taskcommon.State {
	return taskcommon.FromCompactionState(t.GetTaskProto().GetState())
}

func (t *ClusterMaintenanceCompactionTask) GetTaskSlot() int64 {
	return 1
}

func (t *ClusterMaintenanceCompactionTask) GetSlotUsage() int64 {
	return 1
}

func (t *ClusterMaintenanceCompactionTask) GetTaskResource() taskcommon.Resource {
	return taskresource.Default()
}

func (t *ClusterMaintenanceCompactionTask) SetTaskTime(timeType taskcommon.TimeType, tm time.Time) {
	t.times.SetTaskTime(timeType, tm)
}

func (t *ClusterMaintenanceCompactionTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(t.times)
}

func (t *ClusterMaintenanceCompactionTask) GetTaskVersion() int64 {
	return int64(t.GetTaskProto().GetRetryTimes())
}

func (t *ClusterMaintenanceCompactionTask) GetLabel() string {
	tp := t.GetTaskProto()
	return fmt.Sprintf("%d-%s", tp.GetPartitionID(), tp.GetChannel())
}

func (t *ClusterMaintenanceCompactionTask) NeedReAssignNodeID() bool {
	return t.GetTaskProto().GetState() == datapb.CompactionTaskState_pipelining
}

func (t *ClusterMaintenanceCompactionTask) SetNodeID(id int64) error {
	return t.UpdateAndSaveTaskMeta(SetNodeID(id))
}

func (t *ClusterMaintenanceCompactionTask) retryOnError(err error) {
	if err == nil {
		return
	}
	tp := t.GetTaskProto()
	mlog.Warn(context.TODO(), "cluster maintenance compaction task error", mlog.Int64("planID", tp.GetPlanID()), mlog.Err(err))
	if merr.IsRetryableErr(err) && tp.GetRetryTimes() < t.maxRetryTimes {
		_ = t.UpdateAndSaveTaskMeta(setRetryTimes(tp.GetRetryTimes() + 1))
		return
	}
	_ = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(err.Error()))
}

func (t *ClusterMaintenanceCompactionTask) reserveAttempt(ctx context.Context) (*model.SegmentChangeGroup, error) {
	tp := t.GetTaskProto()
	m := t.meta.(*meta.Meta)
	g := m.GetProducerChangeGroup(model.SegmentChangeSourceClusterMaintenance, tp.GetPlanID(), tp.GetChannel())
	if g != nil {
		if !g.HasCluster() || g.Cluster.EffectiveKind() != model.ClusterChangeKindMaintenance ||
			g.SourceJobID != tp.GetPlanID() || !proto.Equal(g.Cluster.ExpectedSnapshot, tp.GetExpectedSnapshot()) {
			return nil, merr.WrapErrDataIntegrityMsg("cluster maintenance plan %d lost its reservation", tp.GetPlanID())
		}
		if !g.IsTerminal() {
			if g.Cluster.Attempt != tp.GetClusterAttempt() {
				return nil, merr.WrapErrDataIntegrityMsg("cluster maintenance plan %d attempt mismatch", tp.GetPlanID())
			}
			return g, nil
		}
		if g.State == model.SegmentChangeStateCommitted || g.ClusterDropped() {
			return nil, merr.WrapErrDataIntegrityMsg("cluster maintenance plan %d reservation already terminal", tp.GetPlanID())
		}
		if tp.GetClusterAttempt() <= g.Cluster.Attempt {
			if t.allocator == nil {
				return nil, merr.WrapErrServiceInternalMsg("missing allocator to retry cluster maintenance plan %d", tp.GetPlanID())
			}
			nextGroupID, err := t.allocator.AllocID(ctx)
			if err != nil {
				return nil, err
			}
			nextAttempt := g.Cluster.Attempt + 1
			if err := t.UpdateAndSaveTaskMeta(func(p *datapb.CompactionTask) {
				p.ClusterAttempt = nextAttempt
				p.ClusterStableIdBegin = nextGroupID
			}); err != nil {
				return nil, err
			}
			tp = t.GetTaskProto()
		}
	}
	expected := tp.GetExpectedSnapshot()
	if expected == nil || len(tp.GetClusterDeltas()) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("cluster maintenance plan %d lacks expected snapshot or deltas", tp.GetPlanID())
	}
	scope := expected.GetScope()
	attempt := max(int64(1), tp.GetClusterAttempt())
	groupID := tp.GetPlanID()
	if attempt > 1 && tp.GetClusterStableIdBegin() > 0 {
		groupID = tp.GetClusterStableIdBegin()
	}
	nextVersion := max(groupID, expected.GetVersion()+1)
	topoVer := clusterutil.EffectiveRefTopologyVersion(expected)
	candidate := &clusteringpb.ClusterSnapshotRef{
		Scope:           proto.Clone(scope).(*clusteringpb.ClusterScope),
		Version:         nextVersion,
		Path:            metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), nextVersion),
		TopologyVersion: topoVer,
	}
	deltaIDs := make([]int64, 0, len(tp.GetClusterDeltas()))
	deltaPaths := make([]string, 0, len(tp.GetClusterDeltas()))
	for _, d := range tp.GetClusterDeltas() {
		deltaIDs = append(deltaIDs, d.GetDeltaId())
		deltaPaths = append(deltaPaths, d.GetPath())
	}
	g = &model.SegmentChangeGroup{
		GroupID:      groupID,
		SourceJobID:  tp.GetPlanID(),
		Source:       model.SegmentChangeSourceClusterMaintenance,
		CollectionID: scope.GetCollectionId(),
		PartitionID:  scope.GetPartitionId(),
		VChannel:     scope.GetChannel(),
		Cluster: &model.ClusterChangeState{
			Kind:               model.ClusterChangeKindMaintenance,
			Attempt:            attempt,
			TopologyVersion:    topoVer,
			ExpectedSnapshot:   proto.Clone(expected).(*clusteringpb.ClusterSnapshotRef),
			CandidateSnapshot:  candidate,
			PublishedSnapshot:  candidate,
			ConsumedDeltaIDs:   deltaIDs,
			ConsumedDeltaPaths: deltaPaths,
			AwaitingOutputs:    true,
		},
	}
	var err error
	g.Cluster.InputDigest, err = m.FreezeClusterInputs(ctx, g)
	if err != nil {
		return nil, err
	}
	staged, _, err := m.StageAdmittedChange(ctx, g, true)
	if err != nil {
		return nil, err
	}
	return staged, nil
}

func (t *ClusterMaintenanceCompactionTask) BuildCompactionRequest() (*datapb.CompactionPlan, error) {
	tp := t.GetTaskProto()
	g, err := t.meta.GetCompactionChangeGroup(tp)
	if err != nil {
		return nil, err
	}
	if g == nil || !g.HasCluster() || g.Cluster.CandidateSnapshot == nil || g.IsTerminal() {
		return nil, merr.WrapErrDataIntegrityMsg("cluster maintenance plan %d requires an active reservation", tp.GetPlanID())
	}
	compactionParams, err := compaction.GenerateJSONParams(tp.GetSchema())
	if err != nil {
		return nil, err
	}
	plan := &datapb.CompactionPlan{
		PlanID:                   tp.GetPlanID(),
		StartTime:                tp.GetStartTime(),
		Type:                     datapb.CompactionType_ClusterMaintenanceCompaction,
		Channel:                  tp.GetChannel(),
		Schema:                   tp.GetSchema(),
		SlotUsage:                t.GetSlotUsage(),
		JsonParams:               compactionParams,
		ClusterExpectedSnapshot:  proto.Clone(g.Cluster.ExpectedSnapshot).(*clusteringpb.ClusterSnapshotRef),
		ClusterCandidateSnapshot: proto.Clone(g.Cluster.CandidateSnapshot).(*clusteringpb.ClusterSnapshotRef),
		ClusterAttempt:           g.Cluster.Attempt,
		ClusterDeltas:            tp.GetClusterDeltas(),
		ScoreDriftTolerance:      Params.DataCoordCfg.GlobalIndexScoreDriftTolerance.GetAsFloat(),
		MinSurviveRatio:          Params.DataCoordCfg.GlobalIndexMaintenanceMinSurviveRatio.GetAsFloat(),
	}
	if err := meta.WrapPluginContext(tp.GetCollectionID(), tp.GetSchema().GetProperties(), plan); err != nil {
		return nil, err
	}
	return plan, nil
}

func (t *ClusterMaintenanceCompactionTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	var err error
	defer func() {
		t.retryOnError(err)
	}()

	ctx := t.meta.CompactionContext()
	if _, err = t.reserveAttempt(ctx); err != nil {
		return
	}
	plan, err := t.BuildCompactionRequest()
	if err != nil {
		return
	}
	tp := t.GetTaskProto()
	if prevNode := tp.GetNodeID(); prevNode != meta.NullNodeID {
		_ = cluster.DropCompaction(prevNode, tp.GetPlanID())
	}
	if err = cluster.CreateCompaction(nodeID, plan, tp.GetCollectionID(), resource); err != nil {
		return
	}
	err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing), SetNodeID(nodeID))
}

func (t *ClusterMaintenanceCompactionTask) QueryTaskOnWorker(cluster session.Cluster) {
	tp := t.GetTaskProto()
	m := t.meta.(*meta.Meta)
	g := m.GetProducerChangeGroup(model.SegmentChangeSourceClusterMaintenance, tp.GetPlanID(), tp.GetChannel())
	if g != nil && (g.IsTerminal() || (g.HasCluster() && g.Cluster.Finalized)) {
		t.Process()
		return
	}
	if tp.GetState() != datapb.CompactionTaskState_executing {
		return
	}

	var err error
	defer func() {
		t.retryOnError(err)
	}()

	result, err := cluster.QueryCompaction(tp.GetNodeID(), &datapb.CompactionStateRequest{PlanID: tp.GetPlanID()})
	if err != nil || result == nil {
		if errors.Is(err, merr.ErrCompactionResultNotFound) {
			if dropErr := cluster.DropCompaction(tp.GetNodeID(), tp.GetPlanID()); dropErr != nil {
				err = nil
				return
			}
		}
		if g != nil && !g.IsTerminal() {
			_ = m.AbortProducerChange(m.CompactionContext(), g, "cluster maintenance worker result lost")
		}
		ops := []compactionTaskOpt{SetState(datapb.CompactionTaskState_pipelining)}
		if errors.Is(err, merr.ErrCompactionResultNotFound) || errors.Is(err, merr.ErrNodeNotFound) {
			ops = append(ops, SetNodeID(meta.NullNodeID))
		}
		err = t.UpdateAndSaveTaskMeta(ops...)
		return
	}

	switch result.GetState() {
	case datapb.CompactionTaskState_completed:
		if g == nil || !g.HasCluster() {
			err = merr.WrapErrDataIntegrityMsg("missing cluster maintenance reservation for plan %d", tp.GetPlanID())
			return
		}
		chosen := g.Cluster.CandidateSnapshot
		if result.GetClusterSnapshotDecided() && result.GetPublishedClusterSnapshot() != nil {
			chosen = result.GetPublishedClusterSnapshot()
		}
		ctx := m.CompactionContext()
		finalized, finErr := m.FinalizeClusterAttempt(ctx, g, chosen)
		if finErr != nil {
			_ = m.AbortProducerChange(ctx, g, finErr.Error())
			err = finErr
			return
		}
		ready := finalized.Clone()
		ready.State = model.SegmentChangeStateReady
		ready.ReadyTS = time.Now().Unix()
		if updErr := m.UpdateSegmentChangeGroup(ctx, ready); updErr != nil {
			err = updErr
			return
		}
		if pubErr := m.PublishGroup(ctx, ready, t.allocator); pubErr != nil {
			_ = m.AbortProducerChange(ctx, ready, pubErr.Error())
			err = pubErr
			return
		}
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_completed))
	case datapb.CompactionTaskState_pipelining, datapb.CompactionTaskState_executing:
		return
	case datapb.CompactionTaskState_failed:
		if g != nil && !g.IsTerminal() {
			_ = m.AbortProducerChange(m.CompactionContext(), g, compactionFailReason(result))
		}
		if failErr := merr.Error(result.GetFailStatus()); failErr != nil && merr.IsRetryableErr(failErr) && tp.GetRetryTimes() < t.maxRetryTimes {
			_ = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining), setRetryTimes(tp.GetRetryTimes()+1))
			return
		}
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(compactionFailReason(result)))
	case datapb.CompactionTaskState_timeout:
		if g != nil && !g.IsTerminal() {
			_ = m.AbortProducerChange(m.CompactionContext(), g, "cluster maintenance worker timeout")
		}
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_timeout), setFailReason("DataNode reported compaction timeout"))
	default:
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(fmt.Sprintf("unsupported compaction state: %s", result.GetState().String())))
	}
}

func (t *ClusterMaintenanceCompactionTask) DropTaskOnWorker(cluster session.Cluster) {
	if t.GetTaskProto().GetNodeID() != meta.NullNodeID {
		_ = cluster.DropCompaction(t.GetTaskProto().GetNodeID(), t.GetTaskProto().GetPlanID())
	}
}

func (t *ClusterMaintenanceCompactionTask) Process() bool {
	tp := t.GetTaskProto()
	switch tp.GetState() {
	case datapb.CompactionTaskState_completed, datapb.CompactionTaskState_cleaned, datapb.CompactionTaskState_failed, datapb.CompactionTaskState_timeout:
		return true
	}
	m := t.meta.(*meta.Meta)
	g := m.GetProducerChangeGroup(model.SegmentChangeSourceClusterMaintenance, tp.GetPlanID(), tp.GetChannel())
	if g != nil {
		switch g.State {
		case model.SegmentChangeStateCommitted:
			_ = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_completed))
			return true
		case model.SegmentChangeStateAborted, model.SegmentChangeStateFailed:
			_ = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(g.FailReason))
			return true
		case model.SegmentChangeStateReady:
			if pubErr := m.PublishGroup(m.CompactionContext(), g, t.allocator); pubErr == nil {
				_ = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_completed))
				return true
			}
		}
	}
	return false
}

func (t *ClusterMaintenanceCompactionTask) Clean() bool {
	tp := t.GetTaskProto()
	m := t.meta.(*meta.Meta)
	g := m.GetProducerChangeGroup(model.SegmentChangeSourceClusterMaintenance, tp.GetPlanID(), tp.GetChannel())
	if g != nil && !g.IsTerminal() {
		reason := tp.GetFailReason()
		if reason == "" {
			reason = "cluster maintenance compaction cleaned"
		}
		if err := m.AbortProducerChange(m.CompactionContext(), g, reason); err != nil {
			mlog.Warn(context.TODO(), "failed to abort cluster maintenance group on clean", mlog.Int64("planID", tp.GetPlanID()), mlog.Err(err))
			return false
		}
	}
	if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_cleaned)); err != nil {
		mlog.Warn(context.TODO(), "failed to mark cluster maintenance task cleaned", mlog.Int64("planID", tp.GetPlanID()), mlog.Err(err))
		return false
	}
	return true
}
