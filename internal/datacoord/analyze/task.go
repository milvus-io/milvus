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
	"github.com/milvus-io/milvus/pkg/v3/common"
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

func (at *analyzeTask) completeWith(finish func() error) error {
	if err := finish(); err != nil {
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
	case clusteringpb.AnalyzeMode_VectorClusterTrain,
		clusteringpb.AnalyzeMode_VectorClusterRefresh,
		clusteringpb.AnalyzeMode_VectorClusterScore:
	default:
		_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, "missing or unsupported Analyze mode; replan with a new task ID")
		return
	}

	if task.GetState() != indexpb.JobState_JobStateInit {
		at.SetState(task.GetState(), task.GetFailReason())
		return
	}

	coll := at.meta.GetCollection(task.GetCollectionID())
	schema := at.schema
	if schema == nil && coll != nil {
		schema = coll.Schema
	}

	// VectorClusterRefresh and VectorClusterScore need full segment binlogs, deltalogs,
	// TTL commit timestamps, and MCLV VectorClusterLogs, whereas VectorClusterTrain only
	// reads raw vector columns.
	isStatsMode := task.GetMode() == clusteringpb.AnalyzeMode_VectorClusterRefresh || task.GetMode() == clusteringpb.AnalyzeMode_VectorClusterScore
	var (
		segmentStats    map[int64]*indexpb.SegmentStats
		segmentNumRows  map[int64]int64
		refreshSegments []*datapb.CompactionSegmentBinlogs
	)
	if !isStatsMode {
		segmentStats = make(map[int64]*indexpb.SegmentStats, len(task.GetSegmentIDs()))
	} else {
		refreshSegments = make([]*datapb.CompactionSegmentBinlogs, 0, len(task.GetSegmentIDs()))
		if task.GetMode() == clusteringpb.AnalyzeMode_VectorClusterScore {
			segmentNumRows = make(map[int64]int64, len(task.GetSegmentIDs()))
		}
	}
	for _, segID := range task.GetSegmentIDs() {
		info := at.meta.GetHealthySegment(context.TODO(), segID)
		if info == nil {
			_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, "Analyze input segment is no longer healthy")
			return
		}
		if !isStatsMode {
			stats, err := buildAnalyzeSegmentStats(info, task.GetFieldID())
			if err != nil {
				_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, err.Error())
				return
			}
			segmentStats[segID] = stats
			continue
		}
		if segmentNumRows != nil {
			segmentNumRows[segID] = info.GetNumOfRows()
		}
		refreshSegments = append(refreshSegments, &datapb.CompactionSegmentBinlogs{
			SegmentID:              info.GetID(),
			CollectionID:           info.GetCollectionID(),
			PartitionID:            info.GetPartitionID(),
			Level:                  info.GetLevel(),
			ClusterGroupId:         info.GetClusterGroupId(),
			VectorClusterLogs:      info.GetVectorClusterLogs(),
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

	if err := at.UpdateVersion(nodeID); err != nil {
		log.Warn(context.TODO(), "failed to update task version", mlog.Err(err))
		return
	}

	var err error
	defer func() {
		if err != nil {
			log.Warn(context.TODO(), "assign analyze task to worker failed, try drop task on worker", mlog.Err(err))
			at.tryDropTaskOnWorker(cluster)
		}
	}()

	clusterID := Params.CommonCfg.ClusterPrefix.GetValue()
	storageConfig := meta.CreateStorageConfig()
	taskSlot := Params.DataCoordCfg.AnalyzeTaskSlotUsage.GetAsInt64()

	switch task.GetMode() {
	case clusteringpb.AnalyzeMode_VectorClusterTrain:
		field := typeutil.GetFieldByID(schema, task.GetFieldID())
		req := &workerpb.AnalyzeRequest{
			ClusterID:         clusterID,
			TaskID:            at.GetTaskID(),
			CollectionID:      task.CollectionID,
			PartitionID:       task.PartitionID,
			FieldID:           task.FieldID,
			FieldName:         task.FieldName,
			FieldType:         task.FieldType,
			Field:             field,
			SegmentStats:      segmentStats,
			Dim:               task.Dim,
			Version:           at.GetVersion(),
			StorageConfig:     storageConfig,
			Mode:              task.GetMode(),
			TrainSampleRatio:  Params.DataCoordCfg.ClusterIndexVectorTrainSampleRatio.GetAsFloat(),
			NumClusters:       task.GetNumClusters(),
			MetricType:        task.GetMetricType(),
			MaxTrainSizeRatio: Params.DataCoordCfg.ClusteringCompactionMaxTrainSizeRatio.GetAsFloat(),
			TaskSlot:          taskSlot,
		}
		if field != nil {
			if dim, dimErr := storage.GetDimFromParams(field.TypeParams); dimErr == nil {
				req.Dim = int64(dim)
			}
		}
		if wrapErr := meta.WrapPluginContext(task.CollectionID, schema.GetProperties(), req); wrapErr != nil {
			log.Warn(context.TODO(), "failed to prepare analyze task plugin context", mlog.Err(wrapErr))
			return
		}
		err = cluster.CreateAnalyze(nodeID, req, resource)

	case clusteringpb.AnalyzeMode_VectorClusterRefresh:
		var ttlSeconds int64
		if coll != nil {
			if ttlDur, ttlErr := common.GetCollectionTTL(coll.Properties); ttlErr == nil && ttlDur > 0 {
				ttlSeconds = int64(ttlDur / time.Second)
			}
		}
		req := &workerpb.VectorClusterRefreshRequest{
			ClusterID:            clusterID,
			TaskID:               at.GetTaskID(),
			Version:              at.GetVersion(),
			TaskSlot:             taskSlot,
			StorageConfig:        storageConfig,
			ExpectedSnapshot:     task.GetExpectedSnapshot(),
			CandidateSnapshot:    task.GetCandidateSnapshot(),
			ChangedGroupIds:      task.GetChangedGroupIds(),
			CollectionTtlSeconds: ttlSeconds,
			Schema:               schema,
			VectorSegments:       refreshSegments,
		}
		if wrapErr := meta.WrapPluginContext(task.CollectionID, schema.GetProperties(), req); wrapErr != nil {
			log.Warn(context.TODO(), "failed to prepare vector cluster refresh plugin context", mlog.Err(wrapErr))
			return
		}
		err = cluster.CreateVectorClusterRefresh(nodeID, req, task.CollectionID, resource)

	case clusteringpb.AnalyzeMode_VectorClusterScore:
		req := &workerpb.VectorClusterScoreRequest{
			ClusterID:        clusterID,
			TaskID:           at.GetTaskID(),
			Version:          at.GetVersion(),
			TaskSlot:         taskSlot,
			StorageConfig:    storageConfig,
			ExpectedSnapshot: task.GetExpectedSnapshot(),
			ChangedGroupIds:  task.GetChangedGroupIds(),
			SampleRatio:      task.GetSampleRatio(),
			Schema:           schema,
			SegmentNumRows:   segmentNumRows,
			VectorSegments:   refreshSegments,
		}
		if wrapErr := meta.WrapPluginContext(task.CollectionID, schema.GetProperties(), req); wrapErr != nil {
			log.Warn(context.TODO(), "failed to prepare vector cluster score plugin context", mlog.Err(wrapErr))
			return
		}
		err = cluster.CreateVectorClusterScore(nodeID, req, task.CollectionID, resource)
	}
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

	var (
		state      indexpb.JobState
		version    int64
		failReason string
		finishFn   func() error
	)

	switch at.GetMode() {
	case clusteringpb.AnalyzeMode_VectorClusterRefresh:
		result, err := cluster.QueryVectorClusterRefresh(at.NodeID, at.GetTaskID())
		if err != nil {
			log.Warn(context.TODO(), "query vector cluster refresh task result from worker failed", mlog.Err(err))
			at.dropAndResetTaskOnWorker(cluster, err.Error())
			return
		}
		state, version, failReason = result.GetState(), result.GetVersion(), result.GetFailReason()
		finishFn = func() error { return at.analyzeMeta.FinishVectorClusterRefreshTask(at.GetTaskID(), result) }

	case clusteringpb.AnalyzeMode_VectorClusterScore:
		result, err := cluster.QueryVectorClusterScore(at.NodeID, at.GetTaskID())
		if err != nil {
			log.Warn(context.TODO(), "query vector cluster score task result from worker failed", mlog.Err(err))
			at.dropAndResetTaskOnWorker(cluster, err.Error())
			return
		}
		state, version, failReason = result.GetState(), result.GetVersion(), result.GetFailReason()
		finishFn = func() error { return at.analyzeMeta.FinishVectorClusterScoreTask(at.GetTaskID(), result) }

	default:
		resp, err := cluster.QueryAnalyze(at.NodeID, &workerpb.QueryJobsRequest{
			ClusterID: Params.CommonCfg.ClusterPrefix.GetValue(),
			TaskIDs:   []int64{at.GetTaskID()},
		})
		if err != nil {
			log.Warn(context.TODO(), "query analyze task result from worker failed", mlog.Err(err))
			at.dropAndResetTaskOnWorker(cluster, err.Error())
			return
		}
		var matched *workerpb.AnalyzeResult
		for _, r := range resp.GetResults() {
			if r.GetTaskID() == at.GetTaskID() {
				matched = r
				break
			}
		}
		if matched == nil {
			log.Warn(context.TODO(), "query analyze task info failed, worker does not have task info")
			at.UpdateStateWithMeta(indexpb.JobState_JobStateInit, "analyze result is not in info response")
			return
		}
		state, version, failReason = matched.GetState(), matched.GetVersion(), matched.GetFailReason()
		finishFn = func() error { return at.analyzeMeta.FinishTask(at.GetTaskID(), matched) }
	}

	if version != 0 && version != at.GetVersion() {
		at.dropAndResetTaskOnWorker(cluster, "stale Analyze worker attempt")
		return
	}

	switch state {
	case indexpb.JobState_JobStateFinished, indexpb.JobState_JobStateFailed:
		log.Info(context.TODO(), "query analyze task result success",
			mlog.String("state", state.String()),
			mlog.String("failReason", failReason))
		if err := at.completeWith(finishFn); err != nil {
			log.Warn(context.TODO(), "failed to persist Analyze result", mlog.Err(err))
		}
	case indexpb.JobState_JobStateRetry, indexpb.JobState_JobStateNone:
		log.Info(context.TODO(), "query analyze task result success",
			mlog.String("state", state.String()),
			mlog.String("failReason", failReason))
		at.dropAndResetTaskOnWorker(cluster, failReason)
	}
}

func (at *analyzeTask) tryDropTaskOnWorker(cluster session.Cluster) error {
	log := mlog.With(
		mlog.FieldTaskID(at.GetTaskID()),
		mlog.FieldNodeID(at.NodeID),
	)

	var err error
	switch at.GetMode() {
	case clusteringpb.AnalyzeMode_VectorClusterRefresh:
		err = cluster.DropVectorClusterRefresh(at.NodeID, at.GetTaskID())
	case clusteringpb.AnalyzeMode_VectorClusterScore:
		err = cluster.DropVectorClusterScore(at.NodeID, at.GetTaskID())
	default:
		err = cluster.DropAnalyze(at.NodeID, at.GetTaskID())
	}
	if err != nil {
		log.Warn(context.TODO(), "failed to drop analyze task on worker", mlog.Err(err))
		return err
	}

	log.Info(context.TODO(), "dropped analyze task on worker successfully")
	return nil
}

func (at *analyzeTask) DropTaskOnWorker(cluster session.Cluster) {
	at.tryDropTaskOnWorker(cluster)
}
