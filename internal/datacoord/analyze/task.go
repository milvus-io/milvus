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
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/samber/lo"
	"golang.org/x/exp/slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type analyzeTask struct {
	*indexpb.AnalyzeTask

	times *taskcommon.Times

	schema      *schemapb.CollectionSchema
	meta        *meta.Meta
	analyzeMeta *AnalyzeMeta
}

var _ globalTask.Task = (*analyzeTask)(nil)

func NewAnalyzeTask(t *indexpb.AnalyzeTask, mt *meta.Meta, analyzeMeta *AnalyzeMeta) *analyzeTask {
	task := &analyzeTask{
		AnalyzeTask: t,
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
	at.SetState(result.GetState(), result.GetFailReason())
	return nil
}

func (at *analyzeTask) resetTask(reason string) {
	at.UpdateStateWithMeta(indexpb.JobState_JobStateNone, reason)
}

func (at *analyzeTask) dropAndResetTaskOnWorker(cluster session.Cluster, reason string) {
	if err := at.tryDropTaskOnWorker(cluster); err != nil {
		return
	}
	at.resetTask(reason)
}

func (at *analyzeTask) updateAnalyzeInfo(req *workerpb.AnalyzeRequest) error {
	// When data analyze occurs, segments must not be discarded. Such as compaction, GC, etc.
	ctx := context.TODO()
	filters := []meta.SegmentFilter{
		meta.SegmentFilterFunc(func(segment *meta.SegmentInfo) bool {
			return meta.IsSegmentHealthy(segment) && slices.Contains(at.SegmentIDs, segment.ID)
		}),
	}
	filters = append(filters, meta.WithCollection(at.CollectionID))
	segments := at.meta.SelectSegments(ctx, filters...)
	segmentsMap := lo.SliceToMap(segments, func(t *meta.SegmentInfo) (int64, *meta.SegmentInfo) {
		return t.ID, t
	})

	totalSegmentsRows := int64(0)
	for _, segID := range at.SegmentIDs {
		info := segmentsMap[segID]
		if info == nil {
			mlog.Warn(context.TODO(), "analyze stats task is processing, but segment is nil, delete the task",
				mlog.Int64("taskID", at.GetTaskID()), mlog.Int64("segmentID", segID))
			at.SetState(indexpb.JobState_JobStateFailed, fmt.Sprintf("segmentInfo with ID: %d is nil", segID))
			return merr.WrapErrServiceInternalMsg("segmentInfo with ID: %d is nil", segID)
		}
		// Tail (partial) clustering compaction reuses the full compaction's
		// centroids (AssignOnly); its tail segments must be skipped so the
		// analyze request only covers the newly-appended, non-tail data.
		if at.GetAssignOnly() && info.GetIsTail() {
			mlog.Info(context.TODO(), "Skipping tail segment", mlog.Int64("taskID", at.GetTaskID()), mlog.Int64("segmentID", segID))
			continue
		}

		totalSegmentsRows += info.GetNumOfRows()
		// get binlogIDs
		binlogIDs := meta.GetBinLogIDs(info, at.FieldID)
		req.SegmentStats[segID] = &indexpb.SegmentStats{
			ID:           segID,
			NumRows:      info.GetNumOfRows(),
			LogIDs:       binlogIDs,
			ManifestPath: info.GetManifestPath(),
		}
		// Only forward the clustering key field's binlogs. The analyze worker
		// (internal/datanode/index/task_analyze.go) filters InsertFiles down to
		// req.FieldID anyway, so sending every field's binlogs for every input
		// segment is pure wire bloat that pushes the AnalyzeRequest past gRPC's
		// hard 2 GiB single-message limit on large (e.g. 100B-vector) partitions.
		req.InsertFiles[segID] = &workerpb.FieldBinLogs{
			BinLogs: filterFieldBinlogsForField(info.GetBinlogs(), at.FieldID),
		}
	}

	collInfo := at.meta.GetCollection(segments[0].GetCollectionID())
	if collInfo == nil {
		err := fmt.Errorf("analyze task get collection %d info failed", segments[0].GetCollectionID())
		mlog.Warn(context.TODO(), "analyze task get collection info failed", mlog.Int64("collectionID",
			segments[0].GetCollectionID()), mlog.Err(err))
		at.SetState(indexpb.JobState_JobStateInit, err.Error())
		return err
	}

	schema := collInfo.Schema
	var field *schemapb.FieldSchema

	for _, f := range schema.Fields {
		if f.FieldID == at.FieldID {
			field = f
			break
		}
	}
	dim, err := storage.GetDimFromParams(field.TypeParams)
	if err != nil {
		err := fmt.Errorf("analyze task get collection %d info failed", segments[0].GetCollectionID())
		mlog.Warn(context.TODO(), "analyze task get dim failed", mlog.Int64("collectionID",
			segments[0].GetCollectionID()), mlog.Err(err))
		at.SetState(indexpb.JobState_JobStateInit, err.Error())
		return err
	}
	req.Dim = int64(dim)

	totalSegmentsRawDataSize := float64(totalSegmentsRows) * float64(req.Dim) * typeutil.VectorTypeSize(at.FieldType) // Byte
	requiredSegmentSize := Params.DataCoordCfg.SegmentMaxSize.GetAsFloat() * 1024 * 1024 * Params.DataCoordCfg.ClusteringCompactionPreferSegmentSizeRatio.GetAsFloat()
	maxSegmentSize := totalSegmentsRawDataSize / Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.GetAsFloat()
	segmentSize := math.Min(requiredSegmentSize, maxSegmentSize)
	// Tail (partial) clustering compaction reuses the full compaction's existing
	// cluster count (AssignOnly), so it must not recompute NumClusters.
	if at.GetAssignOnly() {
		// Mark to use existing num clusters
		req.NumClusters = 0
	} else {
		numClusters := int64(math.Ceil(totalSegmentsRawDataSize / segmentSize))
		maxCentroids := Params.DataCoordCfg.ClusteringCompactionMaxCentroidsPerSegment.GetAsInt64()
		numClusters *= maxCentroids
		if segmentSize < 1.0 || numClusters < Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.GetAsInt64() {
			err := fmt.Errorf("the number of clusters %d is lower than minimum %d", numClusters, Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.GetAsInt64())
			mlog.Info(context.TODO(), "data size is too small, skip analyze task", mlog.Float64("raw data size", totalSegmentsRawDataSize), mlog.Int64("num clusters", numClusters), mlog.Int64("minimum num clusters required", Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.GetAsInt64()))
			at.SetState(indexpb.JobState_JobStateFinished, "")
			return err
		}
		if numClusters > Params.DataCoordCfg.ClusteringCompactionMaxCentroidsNum.GetAsInt64() {
			numClusters = Params.DataCoordCfg.ClusteringCompactionMaxCentroidsNum.GetAsInt64()
		}
		req.NumClusters = numClusters
		mlog.Info(context.TODO(), "Num clusters",
			mlog.Int64("num clusters", numClusters),
			mlog.Int64("totalSegmentsRows", totalSegmentsRows),
			mlog.Float64("totalSegmentsRawDataSize", totalSegmentsRawDataSize))
	}
	req.MaxTrainSizeRatio = Params.DataCoordCfg.ClusteringCompactionMaxTrainSizeRatio.GetAsFloat() // control clustering train data size
	// config to detect data skewness
	req.MinClusterSizeRatio = Params.DataCoordCfg.ClusteringCompactionMinClusterSizeRatio.GetAsFloat()
	req.MaxClusterSizeRatio = Params.DataCoordCfg.ClusteringCompactionMaxClusterSizeRatio.GetAsFloat()
	req.MaxClusterSize = Params.DataCoordCfg.ClusteringCompactionMaxClusterSize.GetAsSize()
	req.BalanceRatio = Params.DataCoordCfg.ClusteringCompactionBalanceRatio.GetAsFloat()
	req.TrainBufferSize = Params.DataCoordCfg.ClusteringCompactionMaxTrainBufferSize.GetAsSize()
	req.AssignBufferSize = Params.DataCoordCfg.ClusteringCompactionMaxAssignBufferSize.GetAsSize()

	taskSlot := Params.DataCoordCfg.AnalyzeTaskSlotUsage.GetAsInt64()
	req.TaskSlot = taskSlot
	req.StorageVersion = segments[0].StorageVersion
	req.AssignOnly = at.AssignOnly

	// Use the configured clustering-compaction metric type for vector clustering
	// keys. (A per-index metric-type override would require IndexMeta access,
	// which the analyze task does not hold in this package.)
	if typeutil.IsVectorType(at.FieldType) {
		req.MetricType = Params.DataCoordCfg.ClusteringCompactionDefaultMetricType.GetValue()
		mlog.Info(ctx, "Clustering compaction metric type",
			mlog.String("metricType", req.MetricType),
			mlog.FieldFieldID(at.FieldID))
	}

	return nil
}

func (at *analyzeTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster) {
	log := mlog.With(mlog.FieldTaskID(at.GetTaskID()))

	// Check if task still exists in meta
	task := at.analyzeMeta.GetTask(at.GetTaskID())
	if task == nil {
		log.Info(context.TODO(), "analyze task has not exist in meta table, remove task")
		at.SetState(indexpb.JobState_JobStateNone, "analyze task has not exist in meta table")
		return
	}
	at.SegmentIDs = task.SegmentIDs
	at.FieldID = task.FieldID
	at.FieldType = task.FieldType
	// Update task version
	version := task.Version + 1
	if !at.AssignOnly {
		if err := at.UpdateVersion(nodeID); err != nil {
			mlog.Warn(context.TODO(), "failed to update task version", mlog.Err(err))
			return
		}
	} else {
		version = task.Version
		at.NodeID = nodeID
	}
	req := &workerpb.AnalyzeRequest{
		ClusterID:     Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskID:        at.GetTaskID(),
		CollectionID:  task.CollectionID,
		PartitionID:   task.PartitionID,
		FieldID:       task.FieldID,
		FieldName:     task.FieldName,
		FieldType:     task.FieldType,
		Dim:           task.Dim,
		SegmentStats:  make(map[int64]*indexpb.SegmentStats),
		Version:       version,
		StorageConfig: meta.CreateStorageConfig(),
		InsertFiles:   make(map[int64]*workerpb.FieldBinLogs),
	}

	meta.WrapPluginContext(task.CollectionID, at.schema.GetProperties(), req)

	var err error
	err = at.updateAnalyzeInfo(req)
	if err != nil {
		at.dropAndResetTaskOnWorker(cluster, err.Error())
		return
	}
	defer func() {
		if err != nil {
			log.Warn(context.TODO(), "assign analyze task to worker failed, try drop task on worker", mlog.Err(err))
			at.tryDropTaskOnWorker(cluster)
		}
	}()

	err = cluster.CreateAnalyze(nodeID, req)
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

	resp, err := cluster.QueryAnalyze(at.NodeID, &workerpb.QueryJobsRequest{
		ClusterID: Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskIDs:   []int64{at.GetTaskID()},
	})
	if err != nil {
		log.Warn(context.TODO(), "query analyze task result from worker failed", mlog.Err(err))
		at.dropAndResetTaskOnWorker(cluster, err.Error())
		return
	}

	// Process query results
	for _, result := range resp.GetResults() {
		if result.GetTaskID() != at.GetTaskID() {
			continue
		}

		state := result.GetState()
		// Handle different task states
		switch state {
		case indexpb.JobState_JobStateFinished, indexpb.JobState_JobStateFailed:
			log.Info(context.TODO(), "query analyze task result success",
				mlog.String("state", state.String()),
				mlog.String("failReason", result.GetFailReason()))
			at.setJobInfo(result)
		case indexpb.JobState_JobStateRetry, indexpb.JobState_JobStateNone:
			log.Info(context.TODO(), "query analyze task result success",
				mlog.String("state", state.String()),
				mlog.String("failReason", result.GetFailReason()))
			at.dropAndResetTaskOnWorker(cluster, result.GetFailReason())
		}
		// Otherwise (inProgress or unissued/init), keep current state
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
		mlog.Warn(context.TODO(), "failed to drop analyze task", mlog.Err(err))
		if !strings.Contains(err.Error(), "node not found") && !strings.Contains(err.Error(), "task not found") {
			mlog.Warn(context.TODO(), "failed to drop analyze task on worker", mlog.Err(err))
			return err
		}
	}

	log.Info(context.TODO(), "dropped analyze task on worker successfully")
	return nil
}

func (at *analyzeTask) DropTaskOnWorker(cluster session.Cluster) {
	at.tryDropTaskOnWorker(cluster)
}

// isFieldBinlogOfFieldID reports whether fieldBinlog carries data for fieldID,
// either directly or as a child field of a column-group binlog.
func isFieldBinlogOfFieldID(fieldBinlog *datapb.FieldBinlog, fieldID int64) bool {
	for idx, childField := range fieldBinlog.ChildFields {
		if childField == fieldID {
			for idy := range fieldBinlog.Binlogs {
				if idx == idy {
					return true
				}
			}
		}
	}
	return false
}

// filterFieldBinlogsForField keeps only the binlogs for fieldID, dropping every
// other field's binlogs. The analyze AnalyzeRequest otherwise inlines the full,
// all-field binlog catalog for every input segment, which for a wide collection
// with many segments drives the serialized request past gRPC's hard 2 GiB
// single-message limit (see internal/datanode/index/task_analyze.go, which only
// keeps binlogs matching req.FieldID). Trimming at the source keeps the request
// bounded without any proto or worker-side change.
func filterFieldBinlogsForField(fieldBinlogs []*datapb.FieldBinlog, fieldID int64) []*datapb.FieldBinlog {
	filtered := make([]*datapb.FieldBinlog, 0, 1)
	for _, fieldBinlog := range fieldBinlogs {
		if fieldBinlog.GetFieldID() == fieldID || isFieldBinlogOfFieldID(fieldBinlog, fieldID) {
			filtered = append(filtered, fieldBinlog)
		}
	}
	return filtered
}
