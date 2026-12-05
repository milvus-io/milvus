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

package analyze

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type analyzeTaskMeta interface {
	GetHealthySegment(context.Context, UniqueID) *meta.SegmentInfo
	GetCollection(UniqueID) *meta.CollectionInfo
}

type analyzeTask struct {
	*indexpb.AnalyzeTask

	times *taskcommon.Times

	schema      *schemapb.CollectionSchema
	meta        analyzeTaskMeta
	analyzeMeta *AnalyzeMeta
	onComplete  func(task *indexpb.AnalyzeTask)

	resource taskresource.Cache
}

var _ globalTask.Task = (*analyzeTask)(nil)

func NewAnalyzeTask(t *indexpb.AnalyzeTask, mt analyzeTaskMeta, analyzeMeta *AnalyzeMeta) *analyzeTask {
	task := &analyzeTask{
		AnalyzeTask: proto.Clone(t).(*indexpb.AnalyzeTask),
		times:       taskcommon.NewTimes(),
		meta:        mt,
		analyzeMeta: analyzeMeta,
	}
	coll := mt.GetCollection(t.CollectionID)
	if coll != nil {
		task.schema = coll.Schema
	}

	return task
}

func (at *analyzeTask) SetOnComplete(fn func(task *indexpb.AnalyzeTask)) {
	at.onComplete = fn
}

func (at *analyzeTask) SetTaskTime(timeType taskcommon.TimeType, time time.Time) {
	at.times.SetTaskTime(timeType, time)
}

func (at *analyzeTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(at.times)
}

func (at *analyzeTask) GetTaskVersion() int64 {
	return at.GetVersion()
}

func (at *analyzeTask) GetTaskType() taskcommon.Type {
	return taskcommon.Analyze
}

func (at *analyzeTask) GetTaskState() taskcommon.State {
	return at.State
}

func (at *analyzeTask) GetTaskResource() taskcommon.Resource {
	return at.resource.Get(func() (taskcommon.Resource, bool) {
		schema := at.schema
		if schema == nil {
			if coll := at.meta.GetCollection(at.GetCollectionID()); coll != nil {
				schema = coll.Schema
			}
		}
		var fieldSize int64
		for _, segID := range at.GetSegmentIDs() {
			segment := at.meta.GetHealthySegment(context.TODO(), segID)
			if segment == nil {
				return taskresource.Default(), false
			}
			fieldSize += taskresource.EstimateFieldSize(segment, schema, at.GetFieldID())
		}
		cacheable := typeutil.GetFieldByID(schema, at.GetFieldID()) != nil
		return taskresource.Analyze(fieldSize), cacheable
	})
}

func (at *analyzeTask) GetTaskSlot() int64 {
	return Params.DataCoordCfg.AnalyzeTaskSlotUsage.GetAsInt64()
}

func (at *analyzeTask) SetState(state indexpb.JobState, failReason string) {
	at.State = state
	at.FailReason = failReason
}

func (at *analyzeTask) UpdateStateWithMeta(state indexpb.JobState, failReason string) error {
	if err := at.analyzeMeta.UpdateState(at.GetTaskID(), state, failReason); err != nil {
		return err
	}
	at.SetState(state, failReason)
	return nil
}

func (at *analyzeTask) UpdateVersion(nodeID int64) error {
	if err := at.analyzeMeta.UpdateVersion(at.GetTaskID(), nodeID); err != nil {
		return err
	}
	at.Version++
	at.NodeID = nodeID
	return nil
}

func (at *analyzeTask) setJobInfo(result *workerpb.AnalyzeResult) error {
	if err := at.analyzeMeta.FinishTask(at.GetTaskID(), result); err != nil {
		return err
	}
	if stored := at.analyzeMeta.GetTask(at.GetTaskID()); stored != nil {
		at.SetState(stored.GetState(), stored.GetFailReason())
		if at.onComplete != nil && (stored.GetState() == indexpb.JobState_JobStateFinished || stored.GetState() == indexpb.JobState_JobStateFailed) {
			at.onComplete(stored)
		}
	}
	return nil
}

func (at *analyzeTask) dropAndResetTaskOnWorker(cluster session.Cluster, reason string) {
	if err := at.tryDropTaskOnWorker(cluster); err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
		return
	}
	at.UpdateStateWithMeta(indexpb.JobState_JobStateInit, reason)
}

func buildAnalyzeSegmentStats(segment *meta.SegmentInfo, fieldID int64) (*indexpb.SegmentStats, error) {
	stats := &indexpb.SegmentStats{ID: segment.GetID(), NumRows: segment.GetNumOfRows(), ManifestPath: segment.GetManifestPath()}
	if stats.ManifestPath != "" {
		return stats, nil
	}
	if segment.GetStorageVersion() == storage.StorageV3 {
		return nil, merr.WrapErrDataIntegrityMsg("missing manifest for Analyze segment %d", stats.ID)
	}
	if segment.GetStorageVersion() != storage.StorageV2 {
		stats.LogIDs = meta.GetBinLogIDs(segment, fieldID)
		return stats, nil
	}
	for _, group := range segment.GetBinlogs() {
		if !slices.Contains(group.GetChildFields(), fieldID) && (len(group.GetChildFields()) != 0 || group.GetFieldID() != fieldID) {
			continue
		}
		if stats.PackedLog != nil {
			return nil, merr.WrapErrDataIntegrityMsg("ambiguous Analyze column group in segment %d", stats.ID)
		}
		stats.PackedLog = &indexpb.AnalyzeColumnGroup{GroupId: group.GetFieldID()}
		for _, log := range group.GetBinlogs() {
			stats.PackedLog.LogIds = append(stats.PackedLog.LogIds, log.GetLogID())
		}
	}
	return stats, nil
}

func (at *analyzeTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	log := mlog.With(mlog.FieldTaskID(at.GetTaskID()))

	task := at.analyzeMeta.GetTask(at.GetTaskID())
	if task == nil {
		log.Info(context.TODO(), "analyze task has not exist in meta table, remove task")
		at.SetState(indexpb.JobState_JobStateNone, "analyze task has not exist in meta table")
		return
	}

	switch task.GetMode() {
	case clusteringpb.AnalyzeMode_TrainAndAssign,
		clusteringpb.AnalyzeMode_RefreshStats,
		clusteringpb.AnalyzeMode_MeasureClusterScore:
	default:
		_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, "missing or unsupported Analyze mode; replan with a new task ID")
		return
	}

	if task.GetState() != indexpb.JobState_JobStateInit {
		at.SetState(task.GetState(), task.GetFailReason())
		return
	}

	schema := at.schema
	if schema == nil {
		if coll := at.meta.GetCollection(task.GetCollectionID()); coll != nil {
			schema = coll.Schema
		}
	}

	isStatsMode := task.GetMode() == clusteringpb.AnalyzeMode_RefreshStats || task.GetMode() == clusteringpb.AnalyzeMode_MeasureClusterScore
	segmentStats := make(map[int64]*indexpb.SegmentStats, len(task.GetSegmentIDs()))
	var refreshSegments []*datapb.CompactionSegmentBinlogs
	if isStatsMode {
		refreshSegments = make([]*datapb.CompactionSegmentBinlogs, 0, len(task.GetSegmentIDs()))
	}
	for _, segID := range task.GetSegmentIDs() {
		info := at.meta.GetHealthySegment(context.TODO(), segID)
		if info == nil {
			_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, "Analyze input segment is no longer healthy")
			return
		}
		stats, err := buildAnalyzeSegmentStats(info, task.GetFieldID())
		if err != nil {
			_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, err.Error())
			return
		}
		segmentStats[segID] = stats
		if isStatsMode {
			refreshSegments = append(refreshSegments, &datapb.CompactionSegmentBinlogs{
				SegmentID:              info.GetID(),
				CollectionID:           info.GetCollectionID(),
				PartitionID:            info.GetPartitionID(),
				Level:                  info.GetLevel(),
				ClusterGroupId:         info.GetClusterGroupId(),
				ClusterFieldId:         info.GetClusterFieldId(),
				ClusterStatsLogs:       info.GetClusterStatsLogs(),
				ClusterSnapshotVersion: info.GetClusterSnapshotVersion(),
				InsertChannel:          info.GetInsertChannel(),
				FieldBinlogs:           info.GetBinlogs(),
				Field2StatslogPaths:    info.GetStatslogs(),
				Deltalogs:              info.GetDeltalogs(),
				IsSorted:               info.GetIsSorted(),
				IsSortedByNamespace:    info.GetIsSortedByNamespace(),
				StorageVersion:         info.GetStorageVersion(),
				Manifest:               info.GetManifestPath(),
				CommitTimestamp:        info.GetCommitTimestamp(),
			})
		}
	}

	if err := at.UpdateVersion(nodeID); err != nil {
		log.Warn(context.TODO(), "failed to update task version", mlog.Err(err))
		return
	}

	field := typeutil.GetFieldByID(schema, task.GetFieldID())
	req := &workerpb.AnalyzeRequest{
		ClusterID:            Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskID:               at.GetTaskID(),
		CollectionID:         task.CollectionID,
		PartitionID:          task.PartitionID,
		FieldID:              task.FieldID,
		FieldName:            task.FieldName,
		FieldType:            task.FieldType,
		Field:                field,
		SegmentStats:         segmentStats,
		Dim:                  task.Dim,
		Version:              at.GetVersion(),
		StorageConfig:        meta.CreateStorageConfig(),
		Mode:                 task.GetMode(),
		ExpectedSnapshot:     task.GetExpectedSnapshot(),
		CandidateSnapshot:    task.GetCandidateSnapshot(),
		ChangedGroupIds:      task.GetChangedGroupIds(),
		SampleRatio:          task.GetSampleRatio(),
		ScoreDriftTolerance:  Params.DataCoordCfg.ClusterIndexScoreDriftTolerance.GetAsFloat(),
		CollectionTtlSeconds: task.GetCollectionTtlSeconds(),
		TtlFieldId:           task.GetTtlFieldId(),
		Schema:               schema,
		TrainSampleRatio:     Params.DataCoordCfg.ClusterIndexTrainSampleRatio.GetAsFloat(),
		Channel:              task.GetChannel(),
		RefreshSegments:      refreshSegments,
		NumClusters:          task.GetNumClusters(),
		MetricType:           task.GetMetricType(),
		MaxTrainSizeRatio:    Params.DataCoordCfg.ClusteringCompactionMaxTrainSizeRatio.GetAsFloat(),
		TaskSlot:             Params.DataCoordCfg.AnalyzeTaskSlotUsage.GetAsInt64(),
	}

	if field != nil {
		if dim, err := storage.GetDimFromParams(field.TypeParams); err == nil {
			req.Dim = int64(dim)
		}
	}

	if err := meta.WrapPluginContext(task.CollectionID, schema.GetProperties(), req); err != nil {
		log.Warn(context.TODO(), "failed to prepare analyze task plugin context", mlog.Err(err))
		return
	}

	var err error
	defer func() {
		if err != nil {
			log.Warn(context.TODO(), "assign analyze task to worker failed, try drop task on worker", mlog.Err(err))
			at.tryDropTaskOnWorker(cluster)
		}
	}()
	err = cluster.CreateAnalyze(nodeID, req, resource)
	if err != nil {
		log.Warn(context.TODO(), "assign analyze task to worker failed", mlog.Err(err))
		return
	}

	log.Info(context.TODO(), "analyze task assigned successfully")
	if err = at.UpdateStateWithMeta(indexpb.JobState_JobStateInProgress, ""); err != nil {
		log.Warn(context.TODO(), "failed to update task state to inProgress", mlog.Err(err))
	}
	log.Info(context.TODO(), "update task state to inProgress successfully")
}

func (at *analyzeTask) QueryTaskOnWorker(cluster session.Cluster) {
	log := mlog.With(
		mlog.FieldTaskID(at.GetTaskID()),
		mlog.FieldNodeID(at.NodeID),
	)

	current := at.analyzeMeta.GetTask(at.TaskID)
	if current == nil || current.GetVersion() != at.GetVersion() || current.GetNodeID() != at.GetNodeID() {
		at.SetState(indexpb.JobState_JobStateNone, "analyze task superseded or removed")
		return
	}
	if current.GetState() != indexpb.JobState_JobStateInProgress && current.GetState() != indexpb.JobState_JobStateRetry {
		at.SetState(current.GetState(), current.GetFailReason())
		return
	}
	resp, err := cluster.QueryAnalyze(at.NodeID, &workerpb.QueryJobsRequest{
		ClusterID: Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskIDs:   []int64{at.GetTaskID()},
	})
	if err != nil {
		log.Warn(context.TODO(), "query analyze task result from worker failed", mlog.Err(err))
		at.dropAndResetTaskOnWorker(cluster, err.Error())
		return
	}

	for _, result := range resp.GetResults() {
		if result.GetTaskID() != at.GetTaskID() {
			continue
		}

		if result.GetVersion() != 0 && result.GetVersion() != at.GetVersion() {
			if result.GetVersion() > at.GetVersion() {
				at.SetState(indexpb.JobState_JobStateNone, "superseded by newer Analyze version")
				return
			}
			at.dropAndResetTaskOnWorker(cluster, "stale Analyze worker attempt")
			return
		}
		state := result.GetState()
		switch state {
		case indexpb.JobState_JobStateFinished, indexpb.JobState_JobStateFailed:
			log.Info(context.TODO(), "query analyze task result success",
				mlog.String("state", state.String()),
				mlog.String("failReason", result.GetFailReason()))
			if err := at.setJobInfo(result); err != nil {
				log.Warn(context.TODO(), "failed to persist Analyze result", mlog.Err(err))
			}
		case indexpb.JobState_JobStateRetry, indexpb.JobState_JobStateNone:
			log.Info(context.TODO(), "query analyze task result success",
				mlog.String("state", state.String()),
				mlog.String("failReason", result.GetFailReason()))
			at.dropAndResetTaskOnWorker(cluster, result.GetFailReason())
		}
		return
	}

	log.Warn(context.TODO(), "query analyze task info failed, worker does not have task info")
	at.UpdateStateWithMeta(indexpb.JobState_JobStateInit, "analyze result is not in info response")
}

func (at *analyzeTask) tryDropTaskOnWorker(cluster session.Cluster) error {
	log := mlog.With(
		mlog.FieldTaskID(at.GetTaskID()),
		mlog.FieldNodeID(at.NodeID),
	)

	if err := cluster.DropAnalyze(at.NodeID, at.GetTaskID()); err != nil {
		log.Warn(context.TODO(), "failed to drop analyze task on worker", mlog.Err(err))
		return err
	}

	log.Info(context.TODO(), "dropped analyze task on worker successfully")
	return nil
}

func (at *analyzeTask) DropTaskOnWorker(cluster session.Cluster) {
	at.tryDropTaskOnWorker(cluster)
}
