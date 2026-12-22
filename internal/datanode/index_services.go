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

package datanode

import (
	"context"
	"fmt"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datanode/index"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func (node *DataNode) CreateJob(ctx context.Context, req *workerpb.CreateJobRequest) (*commonpb.Status, error) {
	return merr.Status(merr.ErrServiceUnimplemented), nil
}

func (node *DataNode) QueryJobs(ctx context.Context, req *workerpb.QueryJobsRequest) (*workerpb.QueryJobsResponse, error) {
	return &workerpb.QueryJobsResponse{Status: merr.Status(merr.ErrServiceUnimplemented)}, nil
}

func (node *DataNode) DropJobs(ctx context.Context, req *workerpb.DropJobsRequest) (*commonpb.Status, error) {
	return merr.Status(merr.ErrServiceUnimplemented), nil
}

func (node *DataNode) GetJobStats(ctx context.Context, req *workerpb.GetJobStatsRequest) (*workerpb.GetJobStatsResponse, error) {
	return &workerpb.GetJobStatsResponse{Status: merr.Status(merr.ErrServiceUnimplemented)}, nil
}

// Deprecated: use CreateTask instead, keep for compatibility
func (node *DataNode) CreateJobV2(ctx context.Context, req *workerpb.CreateJobV2Request) (*commonpb.Status, error) {
	return merr.Status(merr.ErrServiceUnimplemented), nil
}

func (node *DataNode) createIndexTask(ctx context.Context, req *workerpb.CreateJobRequest, resource taskcommon.Resource) (*commonpb.Status, error) {
	mlog.Info(ctx, "DataNode building index ...",
		mlog.String("clusterID", req.GetClusterID()),
		mlog.Int64("taskID", req.GetBuildID()),
		mlog.Int64("collectionID", req.GetCollectionID()),
		mlog.Int64("partitionID", req.GetPartitionID()),
		mlog.Int64("segmentID", req.GetSegmentID()),
		mlog.String("indexFilePrefix", req.GetIndexFilePrefix()),
		mlog.Int64("indexVersion", req.GetIndexVersion()),
		mlog.Strings("dataPaths", req.GetDataPaths()),
		mlog.Any("typeParams", req.GetTypeParams()),
		mlog.Any("indexParams", req.GetIndexParams()),
		mlog.Int64("numRows", req.GetNumRows()),
		mlog.Int32("current_index_version", req.GetCurrentIndexVersion()),
		mlog.String("storePath", req.GetStorePath()),
		mlog.Int64("storeVersion", req.GetStoreVersion()),
		mlog.Int64("dim", req.GetDim()),
		mlog.Int64("fieldID", req.GetFieldID()),
		mlog.String("fieldType", req.GetFieldType().String()),
		mlog.Any("field", req.GetField()),
		mlog.Int64("taskSlot", req.GetTaskSlot()),
		mlog.Int64("lackBinlogRows", req.GetLackBinlogRows()),
	)
	if req.GetTaskSlot() <= 0 {
		mlog.Warn(ctx, "receive index task with invalid slot, set to 64", mlog.Int64("taskSlot", req.GetTaskSlot()))
		req.TaskSlot = 64
	}
	taskCtx, taskCancel := context.WithCancel(node.ctx)
	key := index.Key{ClusterID: req.GetClusterID(), TaskID: req.GetBuildID()}
	info := &index.IndexTaskInfo{
		Cancel:                taskCancel,
		State:                 commonpb.IndexState_InProgress,
		IndexStorePathVersion: req.GetIndexStorePathVersion(),
	}
	if oldInfo := node.taskManager.LoadOrStoreIndexTask(key.ClusterID, key.TaskID, info); oldInfo != nil {
		taskCancel()
		err := merr.WrapErrTaskDuplicate(indexpb.JobType_JobTypeIndexJob.String(),
			fmt.Sprintf("building index task existed with %s-%d", req.GetClusterID(), req.GetBuildID()))
		mlog.Warn(context.TODO(), "duplicated index build task", mlog.Err(err))
		metrics.DataNodeBuildIndexTaskCounter.WithLabelValues(paramtable.GetStringNodeID(), metrics.FailLabel).Inc()
		return merr.Status(err), nil
	}
	cm, err := node.storageFactory.NewChunkManager(node.ctx, req.GetStorageConfig())
	if err != nil {
		mlog.Error(ctx, "create chunk manager failed", mlog.String("bucket", req.GetStorageConfig().GetBucketName()),
			mlog.Err(err),
		)
		taskCancel()
		node.taskManager.RemoveIndexTask(key, info)
		metrics.DataNodeBuildIndexTaskCounter.WithLabelValues(paramtable.GetStringNodeID(), metrics.FailLabel).Inc()
		return merr.Status(err), nil
	}

	pluginContext, err := hookutil.GetCPluginContext(req.GetPluginContext(), req.GetCollectionID())
	if err != nil {
		taskCancel()
		node.taskManager.RemoveIndexTask(key, info)
		return merr.Status(err), nil
	}

	task := index.NewIndexBuildTask(taskCtx, taskCancel, req, cm, node.taskManager, info, pluginContext, resource)
	ret := merr.Success()
	if err := node.taskScheduler.TaskQueue.Enqueue(task); err != nil {
		taskCancel()
		task.Reset()
		node.taskManager.RemoveIndexTask(key, info)
		mlog.Warn(context.TODO(), "DataNode failed to schedule",
			mlog.Err(err))
		ret = merr.Status(err)
		metrics.DataNodeBuildIndexTaskCounter.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), metrics.FailLabel).Inc()
		return ret, nil
	}
	metrics.DataNodeBuildIndexTaskCounter.WithLabelValues(paramtable.GetStringNodeID(), metrics.SuccessLabel).Inc()
	mlog.Info(context.TODO(), "DataNode index job enqueued successfully",
		mlog.String("indexName", req.GetIndexName()))
	return ret, nil
}

func (node *DataNode) createAnalyzeTask(ctx context.Context, req *workerpb.AnalyzeRequest, resource taskcommon.Resource) (*commonpb.Status, error) {
	mlog.Info(ctx, "receive analyze job",
		mlog.String("clusterID", req.GetClusterID()),
		mlog.Int64("taskID", req.GetTaskID()),
		mlog.Int64("collectionID", req.GetCollectionID()),
		mlog.Int64("partitionID", req.GetPartitionID()),
		mlog.Int64("fieldID", req.GetFieldID()),
		mlog.String("fieldName", req.GetFieldName()),
		mlog.String("dataType", req.GetFieldType().String()),
		mlog.Int64("version", req.GetVersion()),
		mlog.Int64("dim", req.GetDim()),
		mlog.Int64("numClusters", req.GetNumClusters()),
		mlog.Int64("taskSlot", req.GetTaskSlot()),
	)

	if req.GetTaskSlot() <= 0 {
		mlog.Warn(ctx, "receive analyze task with invalid slot, set to 65535", mlog.Int64("taskSlot", req.GetTaskSlot()))
		req.TaskSlot = 65535
	}
	if req.GetCandidateSnapshot() != nil {
		podMemory := int64(hardware.GetMemoryCount())
		_, estMem := index.EstimateClusterInitMemory(req, podMemory)
		if resource.Memory <= 0 {
			resource.CPU = max(resource.CPU, 1)
			resource.Memory = estMem
		} else if capMem := index.ClusterAnalyzePodMaxRequiredMemory(req, podMemory); capMem > 0 {
			resource.Memory = min(resource.Memory, capMem)
		}
		availMem := node.availableTaskResource().Memory
		if resource.Memory > availMem {
			err := merr.WrapErrServiceMemoryLimitExceeded(float32(resource.Memory), float32(availMem), "insufficient DataNode memory for Analyze task")
			mlog.Warn(ctx, "reject ClusterStatsInit Analyze task due to insufficient DataNode memory",
				mlog.Int64("taskID", req.GetTaskID()),
				mlog.Int64("requiredMemory", resource.Memory),
				mlog.Int64("availableMemory", availMem),
				mlog.Int64("podMemory", podMemory))
			return merr.Status(err), nil
		}
	}
	pluginContext, err := hookutil.GetCPluginContext(req.GetPluginContext(), req.GetCollectionID())
	if err != nil {
		return merr.Status(err), nil
	}

	var cm storage.ChunkManager
	if req.GetCandidateSnapshot() != nil && node.storageFactory != nil {
		cm, err = node.storageFactory.NewChunkManager(node.ctx, req.GetStorageConfig())
		if err != nil {
			return merr.Status(err), nil
		}
	}
	taskCtx, taskCancel := context.WithCancel(node.ctx)
	key := index.Key{ClusterID: req.GetClusterID(), TaskID: req.GetTaskID()}
	info := &index.AnalyzeTaskInfo{
		Version: req.GetVersion(),
		Cancel:  taskCancel,
		State:   indexpb.JobState_JobStateInProgress,
	}
	if oldInfo := node.taskManager.LoadOrStoreAnalyzeTask(key.ClusterID, key.TaskID, info); oldInfo != nil {
		taskCancel()
		err := merr.WrapErrTaskDuplicate(indexpb.JobType_JobTypeAnalyzeJob.String(),
			fmt.Sprintf("analyze task already existed with %s-%d", req.GetClusterID(), req.GetTaskID()))
		mlog.Warn(context.TODO(), "duplicated analyze task", mlog.Err(err))
		return merr.Status(err), nil
	}
	t := index.NewAnalyzeTask(taskCtx, taskCancel, req, cm, node.taskManager, info, pluginContext, resource)
	ret := merr.Success()
	if err := node.taskScheduler.TaskQueue.Enqueue(t); err != nil {
		taskCancel()
		t.Reset()
		node.taskManager.RemoveAnalyzeTask(key, info)
		mlog.Warn(context.TODO(), "DataNode failed to schedule", mlog.Err(err))
		ret = merr.Status(err)
		return ret, nil
	}
	mlog.Info(context.TODO(), "DataNode analyze job enqueued successfully")
	return ret, nil
}

func (node *DataNode) createClusterRefreshTask(ctx context.Context, req *workerpb.ClusterRefreshRequest, resource taskcommon.Resource) (*commonpb.Status, error) {
	scope := req.GetExpectedSnapshot().GetScope()
	mlog.Info(ctx, "receive cluster refresh job",
		mlog.String("clusterID", req.GetClusterID()),
		mlog.FieldTaskID(req.GetTaskId()),
		mlog.FieldCollectionID(scope.GetCollectionId()),
		mlog.FieldPartitionID(scope.GetPartitionId()),
		mlog.FieldFieldID(scope.GetFieldId()),
		mlog.Int64("version", req.GetVersion()),
		mlog.Int64("taskSlot", req.GetTaskSlot()),
	)
	if req.GetTaskSlot() <= 0 {
		req.TaskSlot = 65535
	}
	if node.storageFactory == nil {
		return merr.Status(merr.WrapErrServiceInternalMsg("missing storageFactory for cluster refresh task")), nil
	}
	cm, err := node.storageFactory.NewChunkManager(node.ctx, req.GetStorageConfig())
	if err != nil {
		return merr.Status(err), nil
	}
	taskCtx, taskCancel := context.WithCancel(node.ctx)
	key := index.Key{ClusterID: req.GetClusterID(), TaskID: req.GetTaskId()}
	info := &index.ClusterRefreshTaskInfo{
		Version: req.GetVersion(),
		Cancel:  taskCancel,
		State:   indexpb.JobState_JobStateInProgress,
	}
	if oldInfo := node.taskManager.LoadOrStoreClusterRefreshTask(key.ClusterID, key.TaskID, info); oldInfo != nil {
		taskCancel()
		err := merr.WrapErrTaskDuplicate(taskcommon.ClusterStatsRefresh,
			fmt.Sprintf("cluster refresh task already existed with %s-%d", req.GetClusterID(), req.GetTaskId()))
		mlog.Warn(ctx, "duplicated cluster refresh task", mlog.Err(err))
		return merr.Status(err), nil
	}
	t := index.NewClusterRefreshTask(taskCtx, taskCancel, req, cm, node.taskManager, info, nil, resource)
	if err := node.taskScheduler.TaskQueue.Enqueue(t); err != nil {
		taskCancel()
		t.Reset()
		node.taskManager.RemoveClusterRefreshTask(key, info)
		mlog.Warn(ctx, "DataNode failed to schedule cluster refresh", mlog.Err(err))
		return merr.Status(err), nil
	}
	mlog.Info(ctx, "DataNode cluster refresh job enqueued successfully")
	return merr.Success(), nil
}

func (node *DataNode) queryClusterRefreshTask(ctx context.Context, clusterID string, taskID int64) (*workerpb.QueryTaskResponse, error) {
	info := node.taskManager.GetClusterRefreshTaskInfo(clusterID, taskID)
	if info == nil {
		return &workerpb.QueryTaskResponse{
			Status: merr.Status(merr.WrapErrServiceInternalMsg("cluster refresh task '%d' not found", taskID)),
		}, nil
	}
	res := &workerpb.ClusterRefreshResult{
		TaskId:            taskID,
		Version:           info.Version,
		State:             info.State,
		FailReason:        info.FailReason,
		PublishedSnapshot: info.PublishedSnapshot,
		Operations:        info.Operations,
	}
	payload, err := proto.Marshal(res)
	if err != nil {
		return &workerpb.QueryTaskResponse{Status: merr.Status(err)}, nil
	}
	resProperties := taskcommon.NewProperties(nil)
	resProperties.AppendTaskState(info.State)
	resProperties.AppendReason(info.FailReason)
	return &workerpb.QueryTaskResponse{
		Status:     merr.Success(),
		Payload:    payload,
		Properties: resProperties,
	}, nil
}

func (node *DataNode) dropClusterRefreshTask(ctx context.Context, clusterID string, taskID int64) (*commonpb.Status, error) {
	infos := node.taskManager.DeleteClusterRefreshTaskInfos(ctx, []index.Key{{ClusterID: clusterID, TaskID: taskID}})
	for _, info := range infos {
		if info.Cancel != nil {
			info.Cancel()
		}
	}
	return merr.Success(), nil
}

func (node *DataNode) createStatsTask(ctx context.Context, req *workerpb.CreateStatsRequest, resource taskcommon.Resource) (*commonpb.Status, error) {
	mlog.Info(ctx, "receive stats job",
		mlog.String("clusterID", req.GetClusterID()),
		mlog.Int64("taskID", req.GetTaskID()),
		mlog.Int64("collectionID", req.GetCollectionID()),
		mlog.Int64("partitionID", req.GetPartitionID()),
		mlog.Int64("segmentID", req.GetSegmentID()),
		mlog.Int64("numRows", req.GetNumRows()),
		mlog.Int64("targetSegmentID", req.GetTargetSegmentID()),
		mlog.String("subJobType", req.GetSubJobType().String()),
		mlog.Int64("startLogID", req.GetStartLogID()),
		mlog.Int64("endLogID", req.GetEndLogID()),
		mlog.Int64("taskSlot", req.GetTaskSlot()),
	)

	if req.GetTaskSlot() <= 0 {
		mlog.Warn(ctx, "receive stats task with invalid slot, set to 64", mlog.Int64("taskSlot", req.GetTaskSlot()))
		req.TaskSlot = 64
	}
	pluginContext, err := hookutil.GetCPluginContext(req.GetPluginContext(), req.GetCollectionID())
	if err != nil {
		return merr.Status(err), nil
	}

	taskCtx, taskCancel := context.WithCancel(node.ctx)
	key := index.Key{ClusterID: req.GetClusterID(), TaskID: req.GetTaskID()}
	info := &index.StatsTaskInfo{
		Cancel: taskCancel,
		State:  indexpb.JobState_JobStateInProgress,
	}
	if oldInfo := node.taskManager.LoadOrStoreStatsTask(key.ClusterID, key.TaskID, info); oldInfo != nil {
		taskCancel()
		err := merr.WrapErrTaskDuplicate(indexpb.JobType_JobTypeStatsJob.String(),
			fmt.Sprintf("stats task already existed with %s-%d", req.GetClusterID(), req.GetTaskID()))
		mlog.Warn(context.TODO(), "duplicated stats task", mlog.Err(err))
		return merr.Status(err), nil
	}
	cm, err := node.storageFactory.NewChunkManager(node.ctx, req.GetStorageConfig())
	if err != nil {
		mlog.Error(ctx, "create chunk manager failed", mlog.String("bucket", req.GetStorageConfig().GetBucketName()),
			mlog.Err(err),
		)
		taskCancel()
		node.taskManager.RemoveStatsTask(key, info)
		return merr.Status(err), nil
	}

	t := index.NewStatsTask(taskCtx, taskCancel, req, node.taskManager, info, cm, pluginContext, resource)
	ret := merr.Success()
	if err := node.taskScheduler.TaskQueue.Enqueue(t); err != nil {
		taskCancel()
		t.Reset()
		node.taskManager.RemoveStatsTask(key, info)
		mlog.Warn(context.TODO(), "DataNode failed to schedule", mlog.Err(err))
		ret = merr.Status(err)
		return ret, nil
	}
	mlog.Info(context.TODO(), "DataNode stats job enqueued successfully")
	return ret, nil
}

// Deprecated: use QueryTask instead, keep for compatibility
func (node *DataNode) QueryJobsV2(ctx context.Context, req *workerpb.QueryJobsV2Request) (*workerpb.QueryJobsV2Response, error) {
	return &workerpb.QueryJobsV2Response{Status: merr.Status(merr.ErrServiceUnimplemented)}, nil
}

func (node *DataNode) queryIndexTask(ctx context.Context, req *workerpb.QueryJobsRequest) (*workerpb.QueryJobsV2Response, error) {
	return &workerpb.QueryJobsV2Response{Status: merr.Status(merr.ErrServiceUnimplemented)}, nil
}

func (node *DataNode) queryStatsTask(ctx context.Context, req *workerpb.QueryJobsRequest) (*workerpb.QueryJobsV2Response, error) {
	results := make([]*workerpb.StatsResult, 0, len(req.GetTaskIDs()))
	for _, taskID := range req.GetTaskIDs() {
		info := node.taskManager.GetStatsTaskInfo(req.GetClusterID(), taskID)
		if info != nil {
			results = append(results, info.ToStatsResult(taskID))
		}
	}
	mlog.Debug(context.TODO(), "query stats job result success", mlog.Any("results", results))
	if len(results) == 0 {
		return &workerpb.QueryJobsV2Response{
			Status: merr.Status(merr.WrapErrServiceInternalMsg("tasks '%v' not found", req.GetTaskIDs())),
		}, nil
	}
	return &workerpb.QueryJobsV2Response{
		Status:    merr.Success(),
		ClusterID: req.GetClusterID(),
		Result: &workerpb.QueryJobsV2Response_StatsJobResults{
			StatsJobResults: &workerpb.StatsResults{
				Results: results,
			},
		},
	}, nil
}

func (node *DataNode) queryAnalyzeTask(ctx context.Context, req *workerpb.QueryJobsRequest) (*workerpb.QueryJobsV2Response, error) {
	results := make([]*workerpb.AnalyzeResult, 0, len(req.GetTaskIDs()))
	for _, taskID := range req.GetTaskIDs() {
		info := node.taskManager.GetAnalyzeTaskInfo(req.GetClusterID(), taskID)
		if info != nil {
			results = append(results, &workerpb.AnalyzeResult{
				TaskID:            taskID,
				State:             info.State,
				FailReason:        info.FailReason,
				Version:           info.Version,
				CentroidsFile:     info.CentroidsFile,
				PublishedSnapshot: info.PublishedSnapshot,
			})
		}
	}
	mlog.Debug(context.TODO(), "query analyze jobs result success", mlog.Any("results", results))
	if len(results) == 0 {
		return &workerpb.QueryJobsV2Response{
			Status: merr.Status(merr.WrapErrServiceInternalMsg("tasks '%v' not found", req.GetTaskIDs())),
		}, nil
	}
	return &workerpb.QueryJobsV2Response{
		Status:    merr.Success(),
		ClusterID: req.GetClusterID(),
		Result: &workerpb.QueryJobsV2Response_AnalyzeJobResults{
			AnalyzeJobResults: &workerpb.AnalyzeResults{
				Results: results,
			},
		},
	}, nil
}

// Deprecated: use DropTask instead, keep for compatibility
func (node *DataNode) DropJobsV2(ctx context.Context, req *workerpb.DropJobsV2Request) (*commonpb.Status, error) {
	if err := node.lifetime.Add(merr.IsHealthyOrStopping); err != nil {
		mlog.Warn(context.TODO(), "DataNode not ready", mlog.Err(err))
		return merr.Status(err), nil
	}
	defer node.lifetime.Done()

	mlog.Info(context.TODO(), "DataNode receive DropJobs request")

	switch req.GetJobType() {
	case indexpb.JobType_JobTypeIndexJob:
		keys := make([]index.Key, 0, len(req.GetTaskIDs()))
		for _, buildID := range req.GetTaskIDs() {
			keys = append(keys, index.Key{ClusterID: req.GetClusterID(), TaskID: buildID})
		}
		infos := node.taskManager.DeleteIndexTaskInfos(ctx, keys)
		for _, info := range infos {
			if info.Cancel != nil {
				info.Cancel()
			}
		}
		mlog.Info(context.TODO(), "drop index build jobs success")
		return merr.Success(), nil
	case indexpb.JobType_JobTypeAnalyzeJob:
		keys := make([]index.Key, 0, len(req.GetTaskIDs()))
		for _, taskID := range req.GetTaskIDs() {
			keys = append(keys, index.Key{ClusterID: req.GetClusterID(), TaskID: taskID})
		}
		infos := node.taskManager.DeleteAnalyzeTaskInfos(ctx, keys)
		for _, info := range infos {
			if info.Cancel != nil {
				info.Cancel()
			}
		}
		mlog.Info(context.TODO(), "drop analyze jobs success")
		return merr.Success(), nil
	case indexpb.JobType_JobTypeStatsJob:
		keys := make([]index.Key, 0, len(req.GetTaskIDs()))
		for _, taskID := range req.GetTaskIDs() {
			keys = append(keys, index.Key{ClusterID: req.GetClusterID(), TaskID: taskID})
		}
		infos := node.taskManager.DeleteStatsTaskInfos(ctx, keys)
		for _, info := range infos {
			if info.Cancel != nil {
				info.Cancel()
			}
		}
		mlog.Info(context.TODO(), "drop stats jobs success")
		return merr.Success(), nil
	default:
		mlog.Warn(context.TODO(), "DataNode receive dropping unknown type jobs")
		return merr.Status(merr.WrapErrServiceInternalMsg("DataNode receive dropping unknown type jobs")), nil
	}
}
