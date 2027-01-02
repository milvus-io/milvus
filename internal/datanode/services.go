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

// Package datanode implements data persistence logic.
//
// Data node persists insert logs into persistent storage like minIO/S3.
package datanode

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/pingcap/failpoint"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/compactor"
	"github.com/milvus-io/milvus/internal/datanode/external"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/datanode/importv3"
	"github.com/milvus-io/milvus/internal/datanode/index"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/tracer"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// importStateV2ToCopySegmentTaskState converts ImportTaskStateV2 to CopySegmentTaskState
func importStateV2ToCopySegmentTaskState(state datapb.ImportTaskStateV2) datapb.CopySegmentTaskState {
	switch state {
	case datapb.ImportTaskStateV2_Pending:
		return datapb.CopySegmentTaskState_CopySegmentTaskPending
	case datapb.ImportTaskStateV2_InProgress:
		return datapb.CopySegmentTaskState_CopySegmentTaskInProgress
	case datapb.ImportTaskStateV2_Completed:
		return datapb.CopySegmentTaskState_CopySegmentTaskCompleted
	case datapb.ImportTaskStateV2_Failed, datapb.ImportTaskStateV2_Retry:
		return datapb.CopySegmentTaskState_CopySegmentTaskFailed
	default:
		return datapb.CopySegmentTaskState_CopySegmentTaskNone
	}
}

func objectstorageConfigFromIndexConfig(config *indexpb.StorageConfig) *objectstorage.Config {
	return snapshotstorage.ObjectStorageConfigFromIndexConfig(config)
}

func firstExternalSourceURI(sources []*datapb.CopySegmentSource) (string, error) {
	if len(sources) == 0 {
		return "", merr.WrapErrServiceInternalMsg("external copy segment task requires a source root URI")
	}
	sourceRootPath := strings.TrimSpace(sources[0].GetSourceRootPath())
	parsed, err := url.Parse(sourceRootPath)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", merr.WrapErrServiceInternalMsg("external copy segment task has an invalid source root URI")
	}
	if _, _, _, err := snapshotstorage.ParseForeignRootURI(sourceRootPath); err != nil {
		return "", merr.WrapErrServiceInternalMsg("external copy segment task has an invalid source root URI")
	}
	return sourceRootPath, nil
}

func hasExternalSourceRoot(sources []*datapb.CopySegmentSource) bool {
	for _, source := range sources {
		if strings.TrimSpace(source.GetSourceRootPath()) != "" {
			return true
		}
	}
	return false
}

// WatchDmChannels is not in use
func (node *DataNode) WatchDmChannels(ctx context.Context, in *datapb.WatchDmChannelsRequest) (*commonpb.Status, error) {
	mlog.Warn(ctx, "DataNode WatchDmChannels is not in use")

	// TODO ERROR OF GRPC NOT IN USE
	return merr.Success(), nil
}

// GetComponentStates will return current state of DataNode
func (node *DataNode) GetComponentStates(ctx context.Context, req *milvuspb.GetComponentStatesRequest) (*milvuspb.ComponentStates, error) {
	nodeID := common.NotRegisteredID
	state := node.GetStateCode()
	mlog.Debug(ctx, "DataNode current state", mlog.String("State", state.String()))
	if node.GetSession() != nil && node.session.Registered() {
		nodeID = node.GetSession().ServerID
	}
	states := &milvuspb.ComponentStates{
		State: &milvuspb.ComponentInfo{
			// NodeID:    Params.NodeID, // will race with DataNode.Register()
			NodeID:    nodeID,
			Role:      node.Role,
			StateCode: state,
		},
		SubcomponentStates: make([]*milvuspb.ComponentInfo, 0),
		Status:             merr.Success(),
	}
	return states, nil
}

// Deprecated after v2.6.0
func (node *DataNode) FlushSegments(ctx context.Context, req *datapb.FlushSegmentsRequest) (*commonpb.Status, error) {
	mlog.Info(ctx, "FlushSegments was deprecated after v2.6.0, return success")
	return merr.Success(), nil
}

// ResendSegmentStats . ResendSegmentStats resend un-flushed segment stats back upstream to DataCoord by resending DataNode time tick message.
// It returns a list of segments to be sent.
// Deprecated in 2.3.2, reversed it just for compatibility during rolling back
func (node *DataNode) ResendSegmentStats(ctx context.Context, req *datapb.ResendSegmentStatsRequest) (*datapb.ResendSegmentStatsResponse, error) {
	return &datapb.ResendSegmentStatsResponse{
		Status:    merr.Success(),
		SegResent: make([]int64, 0),
	}, nil
}

// GetStatisticsChannel currently do nothing
func (node *DataNode) GetStatisticsChannel(ctx context.Context, req *internalpb.GetStatisticsChannelRequest) (*milvuspb.StringResponse, error) {
	return &milvuspb.StringResponse{
		Status: merr.Success(),
	}, nil
}

// ShowConfigurations returns the configurations of DataNode matching req.Pattern
func (node *DataNode) ShowConfigurations(ctx context.Context, req *internalpb.ShowConfigurationsRequest) (*internalpb.ShowConfigurationsResponse, error) {
	mlog.Debug(ctx, "DataNode.ShowConfigurations", mlog.String("pattern", req.Pattern))
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		mlog.Warn(ctx, "DataNode.ShowConfigurations failed", mlog.Int64("nodeId", node.GetNodeID()), mlog.Err(err))

		return &internalpb.ShowConfigurationsResponse{
			Status:        merr.Status(err),
			Configuations: nil,
		}, nil
	}
	configList := make([]*commonpb.KeyValuePair, 0)
	for key, value := range Params.GetComponentConfigurations("datanode", req.Pattern) {
		configList = append(configList,
			&commonpb.KeyValuePair{
				Key:   key,
				Value: value,
			})
	}

	return &internalpb.ShowConfigurationsResponse{
		Status:        merr.Success(),
		Configuations: configList,
	}, nil
}

// GetMetrics return datanode metrics
func (node *DataNode) GetMetrics(ctx context.Context, req *milvuspb.GetMetricsRequest) (*milvuspb.GetMetricsResponse, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		mlog.Warn(ctx, "DataNode.GetMetrics failed", mlog.Int64("nodeId", node.GetNodeID()), mlog.Err(err))

		return &milvuspb.GetMetricsResponse{
			Status: merr.Status(err),
		}, nil
	}

	resp := &milvuspb.GetMetricsResponse{
		Status: merr.Success(),
		ComponentName: metricsinfo.ConstructComponentName(typeutil.DataNodeRole,
			paramtable.GetNodeID()),
	}

	ret, err := node.metricsRequest.ExecuteMetricsRequest(ctx, req)
	if err != nil {
		resp.Status = merr.Status(err)
		return resp, nil
	}

	resp.Response = ret
	return resp, nil
}

// CompactionV2 handles compaction request from DataCoord
// returns status as long as compaction task enqueued or invalid
// CompactionV2 is the pre-CreateTask entry point. A coordinator reaching it
// directly carries no resource estimate, so the plan books zero.
func (node *DataNode) CompactionV2(ctx context.Context, req *datapb.CompactionPlan) (*commonpb.Status, error) {
	return node.compactionV2(ctx, req, taskcommon.Resource{})
}

func (node *DataNode) compactionV2(ctx context.Context, req *datapb.CompactionPlan, resource taskcommon.Resource) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		mlog.Warn(context.TODO(), "DataNode.Compaction failed", mlog.Int64("nodeId", node.GetNodeID()), mlog.Err(err))
		return merr.Status(err), nil
	}

	if len(req.GetSegmentBinlogs()) == 0 {
		mlog.Info(context.TODO(), "no segments to compact")
		return merr.Success(), nil
	}

	if req.GetBeginLogID() == 0 {
		return merr.Status(merr.WrapErrServiceInternalMsg("invalid beginLogID")), nil
	}

	if req.GetPreAllocatedLogIDs().GetBegin() == 0 || req.GetPreAllocatedLogIDs().GetEnd() == 0 {
		return merr.Status(merr.WrapErrServiceInternalMsg(fmt.Sprintf("invalid beginID %d or invalid endID %d", req.GetPreAllocatedLogIDs().GetBegin(), req.GetPreAllocatedLogIDs().GetEnd()))), nil
	}

	/*
		spanCtx := trace.SpanContextFromContext(ctx)

		taskCtx := trace.ContextWithSpanContext(node.ctx, spanCtx)*/
	taskCtx := tracer.Propagate(ctx, node.ctx)
	compactionParams, err := compaction.ParseParamsFromJSON(req.GetJsonParams())
	if err != nil {
		return merr.Status(err), err
	}
	compactionParams.TaskMemoryBytes = resource.Memory
	cm, err := node.storageFactory.NewChunkManager(node.ctx, compactionParams.StorageConfig)
	if err != nil {
		mlog.Error(context.TODO(), "create chunk manager failed",
			mlog.String("bucket", compactionParams.StorageConfig.GetBucketName()),
			mlog.String("ROOTPATH", compactionParams.StorageConfig.GetRootPath()),
			mlog.Err(err),
		)
		return merr.Status(err), err
	}
	var task compactor.Compactor
	binlogIO := io.NewBinlogIO(cm)
	switch req.GetType() {
	case datapb.CompactionType_Level0DeleteCompaction:
		task = compactor.NewLevelZeroCompactionTask(
			taskCtx,
			io.NewBinlogIO(cm),
			cm,
			req,
			compactionParams,
		)
	case datapb.CompactionType_MixCompaction:
		if req.GetPreAllocatedSegmentIDs() == nil || req.GetPreAllocatedSegmentIDs().GetBegin() == 0 {
			return merr.Status(merr.WrapErrServiceInternalMsg("invalid pre-allocated segmentID range")), nil
		}
		sortFields, err := importutilv2.SortFieldIDs(req.GetSchema())
		if err != nil {
			return merr.Status(err), err
		}
		task = compactor.NewMixCompactionTask(
			taskCtx,
			io.NewBinlogIO(cm),
			cm,
			req,
			compactionParams,
			sortFields,
		)
	case datapb.CompactionType_ClusteringCompaction:
		if req.GetPreAllocatedSegmentIDs() == nil || req.GetPreAllocatedSegmentIDs().GetBegin() == 0 {
			return merr.Status(merr.WrapErrServiceInternalMsg("invalid pre-allocated segmentID range")), nil
		}
		task = compactor.NewClusteringCompactionTask(
			taskCtx,
			binlogIO,
			req,
			compactionParams,
		)
	case datapb.CompactionType_SortCompaction:
		if req.GetPreAllocatedSegmentIDs() == nil || req.GetPreAllocatedSegmentIDs().GetBegin() == 0 {
			return merr.Status(merr.WrapErrServiceInternalMsg("invalid pre-allocated segmentID range")), nil
		}
		sortFields, err := importutilv2.SortFieldIDs(req.GetSchema())
		if err != nil {
			return merr.Status(err), err
		}
		task = compactor.NewSortCompactionTask(
			taskCtx,
			cm,
			req,
			compactionParams,
			sortFields,
		)
	case datapb.CompactionType_BumpSchemaVersionCompaction:
		task = compactor.NewBumpSchemaVersionCompactionTask(taskCtx, cm, req, compactionParams)
	default:
		mlog.Warn(context.TODO(), "Unknown compaction type", mlog.String("type", req.GetType().String()))
		return merr.Status(merr.WrapErrServiceInternalMsg("Unknown compaction type: %v", req.GetType().String())), nil
	}

	succeed, err := node.compactionExecutor.Enqueue(task, resource)
	if succeed {
		return merr.Success(), nil
	} else {
		return merr.Status(err), nil
	}
}

// GetCompactionState called by DataCoord return status of all compaction plans
// Deprecated after v2.6.0
func (node *DataNode) GetCompactionState(ctx context.Context, req *datapb.CompactionStateRequest) (*datapb.CompactionStateResponse, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		mlog.Warn(ctx, "DataNode.GetCompactionState failed", mlog.Int64("nodeId", node.GetNodeID()), mlog.Err(err))
		return &datapb.CompactionStateResponse{
			Status: merr.Status(err),
		}, nil
	}

	results := node.compactionExecutor.GetResults(req.GetPlanID())
	return &datapb.CompactionStateResponse{
		Status:  merr.Success(),
		Results: results,
	}, nil
}

// SyncSegments called by DataCoord, sync the compacted segments' meta between DC and DN
// Deprecated after v2.6.0
func (node *DataNode) SyncSegments(ctx context.Context, req *datapb.SyncSegmentsRequest) (*commonpb.Status, error) {
	mlog.Info(ctx, "DataNode deprecated SyncSegments after v2.6.0, return success")
	return merr.Success(), nil
}

// Deprecated after v2.6.0
func (node *DataNode) NotifyChannelOperation(ctx context.Context, req *datapb.ChannelOperationsRequest) (*commonpb.Status, error) {
	mlog.Info(ctx, "DataNode deprecated NotifyChannelOperation after v2.6.0, return success")
	return merr.Success(), nil
}

// Deprecated after v2.6.0
func (node *DataNode) CheckChannelOperationProgress(ctx context.Context, req *datapb.ChannelWatchInfo) (*datapb.ChannelOperationProgressResponse, error) {
	mlog.Info(ctx, "DataNode deprecated CheckChannelOperationProgress after v2.6.0, return success")
	return &datapb.ChannelOperationProgressResponse{
		Status: merr.Success(),
	}, nil
}

// Deprecated after v2.6.0
func (node *DataNode) FlushChannels(ctx context.Context, req *datapb.FlushChannelsRequest) (*commonpb.Status, error) {
	mlog.Info(ctx, "DataNode deprecated FlushChannels after v2.6.0, return success")
	return merr.Success(), nil
}

func prepareImportCipher(options, properties, entries []*commonpb.KeyValuePair, collectionID int64) (hookutil.ImportCipherContext, error) {
	artifact, _ := importutilv2.GetEZK(options)
	return hookutil.PrepareImportCipher(artifact, properties, entries, collectionID)
}

// PreImport is the pre-CreateTask entry point. A coordinator reaching it
// directly carries no resource estimate, so the task books zero.
func (node *DataNode) PreImport(ctx context.Context, req *datapb.PreImportRequest) (*commonpb.Status, error) {
	return node.preImport(ctx, req, taskcommon.Resource{})
}

func (node *DataNode) preImport(ctx context.Context, req *datapb.PreImportRequest, resource taskcommon.Resource) (*commonpb.Status, error) {
	mlog.Info(context.TODO(), "datanode receive preimport request")

	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	cipher, err := prepareImportCipher(req.GetOptions(), req.GetSchema().GetProperties(), req.GetPluginContext(), req.GetCollectionID())
	if err != nil {
		return merr.Status(err), nil
	}

	cm, err := node.storageFactory.NewChunkManager(node.ctx, req.GetStorageConfig())
	if err != nil {
		mlog.Error(ctx, "create chunk manager failed", mlog.String("bucket", req.GetStorageConfig().GetBucketName()),
			mlog.Err(err),
		)
		return merr.Status(err), nil
	}

	var task importv2.Task
	if importutilv2.IsL0Import(req.GetOptions()) {
		task = importv2.NewL0PreImportTask(req, node.importTaskMgr, cm, resource, cipher)
	} else {
		task = importv2.NewPreImportTask(req, node.importTaskMgr, cm, resource, cipher)
	}
	node.importTaskMgr.Add(task)

	mlog.Info(context.TODO(), "datanode added preimport task")
	return merr.Success(), nil
}

// preImportV3 runs the Import V3 count-only preimport: it reads every source
// file for its exact row count (and size) without hashing, so DataCoord can
// allocate exact per-file ID ranges before Reshard. L0 import is a V2-only path,
// so it is not handled here. The task waits for local execution memory.
func (node *DataNode) preImportV3(ctx context.Context, req *datapb.PreImportRequest, resource taskcommon.Resource) (*commonpb.Status, error) {
	mlog.Info(ctx, "datanode receive preimport v3 request")

	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	if _, err := prepareImportCipher(req.GetOptions(), req.GetSchema().GetProperties(), req.GetPluginContext(), req.GetCollectionID()); err != nil {
		return merr.Status(err), nil
	}

	cm, err := node.storageFactory.NewChunkManager(node.ctx, req.GetStorageConfig())
	if err != nil {
		mlog.Error(ctx, "create chunk manager failed", mlog.String("bucket", req.GetStorageConfig().GetBucketName()),
			mlog.Err(err),
		)
		return merr.Status(storage.ToMilvusIoError(req.GetStorageConfig().GetBucketName(), err)), nil
	}

	return node.submitImportV3WorkerTask(ctx, importv3.NewPreImportTask(req, cm, resource))
}

// ImportV2 is the pre-CreateTask entry point. A coordinator reaching it
// directly carries no resource estimate, so the task books zero.
func (node *DataNode) ImportV2(ctx context.Context, req *datapb.ImportRequest) (*commonpb.Status, error) {
	return node.importV2(ctx, req, taskcommon.Resource{})
}

func (node *DataNode) importV2(ctx context.Context, req *datapb.ImportRequest, resource taskcommon.Resource) (*commonpb.Status, error) {
	mlog.Info(context.TODO(), "datanode receive import request")

	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	cipher, err := prepareImportCipher(req.GetOptions(), req.GetSchema().GetProperties(), req.GetPluginContext(), req.GetCollectionID())
	if err != nil {
		return merr.Status(err), nil
	}

	cm, err := node.storageFactory.NewChunkManager(node.ctx, req.GetStorageConfig())
	if err != nil {
		mlog.Error(ctx, "create chunk manager failed", mlog.String("bucket", req.GetStorageConfig().GetBucketName()),
			mlog.Err(err),
		)
		return merr.Status(err), nil
	}
	var task importv2.Task
	if importutilv2.IsL0Import(req.GetOptions()) {
		task = importv2.NewL0ImportTask(req, node.importTaskMgr, node.syncMgr, cm, resource, cipher)
	} else {
		task = importv2.NewImportTask(req, node.importTaskMgr, node.syncMgr, cm, resource, cipher)
	}
	node.importTaskMgr.Add(task)

	mlog.Info(context.TODO(), "datanode added import task")
	return merr.Success(), nil
}

func (node *DataNode) QueryPreImport(ctx context.Context, req *datapb.QueryPreImportRequest) (*datapb.QueryPreImportResponse, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return &datapb.QueryPreImportResponse{Status: merr.Status(err)}, nil
	}
	task := node.importTaskMgr.Get(req.GetTaskID())
	if task == nil {
		return &datapb.QueryPreImportResponse{
			Status: merr.Status(importv2.WrapTaskNotFoundError(req.GetTaskID())),
		}, nil
	}
	fileStats := task.(interface {
		GetFileStats() []*datapb.ImportFileStats
	}).GetFileStats()
	logFields := []mlog.Field{
		mlog.Int64("taskID", task.GetTaskID()),
		mlog.Int64("jobID", task.GetJobID()),
		mlog.String("state", task.GetState().String()),
		mlog.String("reason", task.GetReason()),
		mlog.Int64("nodeID", node.GetNodeID()),
		mlog.Any("fileStats", fileStats),
	}
	if task.GetState() == datapb.ImportTaskStateV2_InProgress {
		mlog.RatedInfo(context.TODO(), rate.Limit(30), "datanode query preimport", logFields...)
	} else {
		mlog.Info(context.TODO(), "datanode query preimport", logFields...)
	}

	return &datapb.QueryPreImportResponse{
		Status:    merr.Success(),
		TaskID:    task.GetTaskID(),
		State:     task.GetState(),
		Reason:    task.GetReason(),
		FileStats: fileStats,
	}, nil
}

// QueryPreImportV3 reads the count-only preimport task from the importv3 task
// manager. A task still queued in the slot scheduler answers Pending instead
// of "not found", so DataCoord waits for its slot instead of retrying.
func (node *DataNode) QueryPreImportV3(ctx context.Context, req *datapb.QueryPreImportV3Request) (*datapb.QueryPreImportV3Response, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return &datapb.QueryPreImportV3Response{Status: merr.Status(err)}, nil
	}
	if node.importV3Scheduler == nil {
		return &datapb.QueryPreImportV3Response{Status: merr.Status(merr.WrapErrServiceNotReadyMsg("import V3 task manager is not initialized"))}, nil
	}
	snapshot, ok := node.importV3Scheduler.Query(req.GetTaskId(), 0)
	if !ok {
		// A task queued for a slot is already in the manager and answers
		// Pending through the result below.
		return &datapb.QueryPreImportV3Response{
			Status: merr.Status(importv2.WrapTaskNotFoundError(req.GetTaskId())),
		}, nil
	}
	response := &datapb.QueryPreImportV3Response{
		Status: merr.Success(),
		State:  snapshot.State,
		Reason: snapshot.Reason,
	}
	if snapshot.Result != nil {
		fileStats, ok := snapshot.Result.([]*datapb.ImportV3FileStats)
		if !ok {
			return &datapb.QueryPreImportV3Response{Status: merr.Status(merr.WrapErrServiceInternalMsg(
				"preimport v3 task %d carries an unexpected result payload %T", req.GetTaskId(), snapshot.Result))}, nil
		}
		response.FileStats = fileStats
	}
	return response, nil
}

func (node *DataNode) QueryImport(ctx context.Context, req *datapb.QueryImportRequest) (*datapb.QueryImportResponse, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return &datapb.QueryImportResponse{Status: merr.Status(err)}, nil
	}

	// query slot
	if req.GetQuerySlot() {
		return &datapb.QueryImportResponse{
			Status: merr.Success(),
			Slots:  node.importScheduler.Slots(),
		}, nil
	}

	// query import
	task := node.importTaskMgr.Get(req.GetTaskID())
	if task == nil {
		return &datapb.QueryImportResponse{
			Status: merr.Status(importv2.WrapTaskNotFoundError(req.GetTaskID())),
		}, nil
	}
	segmentsInfo := task.(interface {
		GetSegmentsInfo() []*datapb.ImportSegmentInfo
	}).GetSegmentsInfo()
	logFields := []mlog.Field{
		mlog.Int64("taskID", task.GetTaskID()),
		mlog.Int64("jobID", task.GetJobID()),
		mlog.String("state", task.GetState().String()),
		mlog.String("reason", task.GetReason()),
		mlog.Int64("nodeID", node.GetNodeID()),
		mlog.Any("segmentsInfo", segmentsInfo),
	}
	if task.GetState() == datapb.ImportTaskStateV2_InProgress {
		mlog.RatedInfo(context.TODO(), rate.Limit(30), "datanode query import", logFields...)
	} else {
		mlog.Info(context.TODO(), "datanode query import", logFields...)
	}
	return &datapb.QueryImportResponse{
		Status:             merr.Success(),
		TaskID:             task.GetTaskID(),
		State:              task.GetState(),
		Reason:             task.GetReason(),
		ImportSegmentsInfo: segmentsInfo,
	}, nil
}

func (node *DataNode) DropImport(ctx context.Context, req *datapb.DropImportRequest) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	node.importTaskMgr.Remove(req.GetTaskID())

	mlog.Info(context.TODO(), "datanode drop import done")

	return merr.Success(), nil
}

func (node *DataNode) copySegment(ctx context.Context, req *datapb.CopySegmentRequest, external bool, resource taskcommon.Resource) (*commonpb.Status, error) {
	// Extract collection ID from first target (all targets should have same collection)
	var collectionID int64
	if len(req.GetTargets()) > 0 {
		collectionID = req.GetTargets()[0].GetCollectionId()
	}

	mlog.Info(ctx, "datanode receive copy segment request",
		mlog.Int64("taskID", req.GetTaskID()),
		mlog.Int64("jobID", req.GetJobID()),
		mlog.Int64("collectionID", collectionID),
		mlog.Int("sourceSegmentCount", len(req.GetSources())),
		mlog.Int("targetSegmentCount", len(req.GetTargets())),
		mlog.Bool("externalSpecSet", req.GetExternalSpec() != ""),
	)

	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	targetCM, err := node.storageFactory.NewChunkManager(node.ctx, req.GetStorageConfig())
	if err != nil {
		mlog.Error(ctx, "create chunk manager failed",
			mlog.String("bucket", req.GetStorageConfig().GetBucketName()),
			mlog.Err(err),
		)
		return merr.Status(err), nil
	}

	sourceCM := targetCM
	sourceStorageConfig := req.GetStorageConfig()
	targetBucket := req.GetStorageConfig().GetBucketName()
	sourceBucket := targetBucket
	targetStore := storage.NewObjectStore(targetCM)

	if external {
		// External copy tasks always carry a complete source root URI. Resolve it
		// even when the bucket matches the target because StorageV3 manifest and LOB
		// reads must use the source root rather than the target cluster root.
		sourceURI, err := firstExternalSourceURI(req.GetSources())
		if err != nil {
			mlog.Warn(ctx, "external snapshot restore source URI is invalid", mlog.Err(err))
			return merr.Status(err), nil
		}

		resolved, err := snapshotstorage.ResolveForeignStorage(
			ctx,
			objectstorageConfigFromIndexConfig(req.GetStorageConfig()),
			snapshotstorage.DirectionCopySource,
			sourceURI,
			req.GetExternalSpec(),
		)
		if err != nil {
			mlog.Warn(ctx, "resolve foreign source storage failed", mlog.Err(err))
			return merr.Status(err), nil
		}

		sourceCM = resolved.ForeignCM
		sourceStorageConfig = resolved.ForeignStorageConfig
		targetStore = resolved.TargetStore
		sourceBucket = resolved.ForeignBucket
		targetBucket = req.GetStorageConfig().GetBucketName()
	}

	task := importv2.NewCopySegmentTask(
		node.ctx,
		node.getSnapshotCopyPermits(),
		req,
		node.importTaskMgr,
		sourceCM,
		targetCM,
		sourceStorageConfig,
		targetStore,
		sourceBucket,
		targetBucket,
		resource,
	)
	if err := ctx.Err(); err != nil {
		task.Cancel()
		return merr.Status(err), nil
	}
	if err := node.importTaskMgr.AddCopySegment(task, req.GetTaskVersion()); err != nil {
		task.Cancel()
		return merr.Status(err), nil
	}

	mlog.Info(ctx, "datanode added copy segment task", mlog.FieldTaskID(req.GetTaskID()), mlog.Int64("taskVersion", req.GetTaskVersion()))
	return merr.Success(), nil
}

func (node *DataNode) QueryCopySegment(ctx context.Context, req *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return &datapb.QueryCopySegmentResponse{Status: merr.Status(err)}, nil
	}

	task, ok := node.importTaskMgr.Get(req.GetTaskID()).(*importv2.CopySegmentTask)
	if !ok || (req.GetTaskVersion() > 0 && req.GetTaskVersion() != task.GetTaskVersion()) {
		return &datapb.QueryCopySegmentResponse{
			Status: merr.Status(importv2.WrapTaskNotFoundError(req.GetTaskID())),
		}, nil
	}

	logFields := []mlog.Field{
		mlog.Int64("taskID", task.GetTaskID()),
		mlog.Int64("jobID", task.GetJobID()),
		mlog.String("state", task.GetState().String()),
		mlog.String("reason", task.GetReason()),
		mlog.Int64("nodeID", node.GetNodeID()),
	}

	if task.GetState() == datapb.ImportTaskStateV2_InProgress {
		mlog.RatedInfo(ctx, rate.Limit(30), "datanode query copy segment", logFields...)
	} else {
		mlog.Info(ctx, "datanode query copy segment", logFields...)
	}

	// Collect segment results from CopySegmentTask
	var segmentResults []*datapb.CopySegmentResult
	for _, result := range task.GetSegmentResults() {
		segmentResults = append(segmentResults, result)
	}

	return &datapb.QueryCopySegmentResponse{
		Status:         merr.Success(),
		TaskID:         task.GetTaskID(),
		TaskVersion:    task.GetTaskVersion(),
		FailureStatus:  task.GetFailureStatus(),
		State:          importStateV2ToCopySegmentTaskState(task.GetState()),
		Reason:         task.GetReason(),
		SegmentResults: segmentResults,
		Slots:          task.GetSlots(),
	}, nil
}

func (node *DataNode) DropCopySegment(ctx context.Context, req *datapb.DropCopySegmentRequest) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	if err := node.importTaskMgr.DropCopySegment(req.GetTaskID(), req.GetTaskVersion()); err != nil {
		return merr.Status(err), nil
	}
	mlog.Info(ctx, "datanode drop copy segment done", mlog.FieldTaskID(req.GetTaskID()), mlog.Int64("taskVersion", req.GetTaskVersion()))
	return merr.Success(), nil
}

func (node *DataNode) QuerySlot(ctx context.Context, req *datapb.QuerySlotRequest) (*datapb.QuerySlotResponse, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return &datapb.QuerySlotResponse{
			Status: merr.Status(err),
		}, nil
	}

	machine := machineCapacity()
	var (
		totalSlots                       = index.CalculateNodeSlots(machine)
		indexStatsUsed, indexStatsQueued = node.taskScheduler.TaskQueue.GetSlotUsage()
		compactionUsed                   = node.compactionExecutor.Slots()
		importV2Used                     = node.importScheduler.Slots()
		importV3Used                     = node.importV3Scheduler.Slots()
		queueUsed                        = node.importV3Scheduler.QueuedSlots()
		pkindexCompactUsed               = node.pkindexCompactionSlots()
		pkUniqueUsed                     = node.pkUniqueSlots()
	)
	importUsed := importV2Used + importV3Used

	exportUsed := int64(0)
	if node.snapshotExportExecutor != nil {
		exportUsed = node.snapshotExportExecutor.slots()
	}
	availableSlots := totalSlots - indexStatsUsed - compactionUsed - importUsed - queueUsed - pkindexCompactUsed - pkUniqueUsed - exportUsed
	// Queue capacity limits new intake; it does not reserve execution resources
	// or gate tasks that have already been dispatched.
	availableSlots = min(availableSlots, totalSlots-indexStatsQueued)
	if availableSlots < 0 {
		availableSlots = 0
	}

	total := taskCapacityForMachine(machine)
	used := node.taskScheduler.TaskQueue.GetUsingResource().
		Add(node.compactionExecutor.Resource()).
		Add(node.importScheduler.Resource()).
		Add(node.importV3Scheduler.Resource()).
		Add(node.externalCollectionManager.Resource()).
		Add(node.pkindexCompactionResource()).
		Add(node.pkUniqueResource())
	if node.snapshotExportExecutor != nil {
		used = used.Add(node.snapshotExportExecutor.resource())
	}
	available := total.Sub(used)

	mlog.Info(ctx, "query slots done",
		mlog.Int64("totalSlots", totalSlots),
		mlog.Int64("availableSlots", availableSlots),
		mlog.Int64("indexStatsUsed", indexStatsUsed),
		mlog.Int64("indexStatsQueued", indexStatsQueued),
		mlog.Int64("compactionUsed", compactionUsed),
		mlog.Int64("importUsed", importUsed),
		mlog.Int64("importV3Used", importV3Used),
		mlog.Int64("importV3QueuedSlots", queueUsed),
		mlog.Int64("pkindexCompactionUsed", pkindexCompactUsed),
		mlog.Int64("pkUniqueUsed", pkUniqueUsed),
		mlog.Stringer("totalResource", total),
		mlog.Stringer("usedResource", used),
		mlog.Stringer("availableResource", available),
		mlog.Int64("exportUsed", exportUsed),
	)

	nodeID := fmt.Sprint(node.GetNodeID())
	metrics.DataNodeSlot.WithLabelValues(nodeID, "available").Set(float64(availableSlots))
	metrics.DataNodeSlot.WithLabelValues(nodeID, "total").Set(float64(totalSlots))
	metrics.DataNodeSlot.WithLabelValues(nodeID, "indexStatsUsed").Set(float64(indexStatsUsed))
	metrics.DataNodeSlot.WithLabelValues(nodeID, "indexStatsQueued").Set(float64(indexStatsQueued))
	metrics.DataNodeSlot.WithLabelValues(nodeID, "compactionUsed").Set(float64(compactionUsed))
	metrics.DataNodeSlot.WithLabelValues(nodeID, "importUsed").Set(float64(importUsed))
	metrics.DataNodeSlot.WithLabelValues(nodeID, "pkindexCompactionUsed").Set(float64(pkindexCompactUsed))
	metrics.DataNodeSlot.WithLabelValues(nodeID, "pkUniqueUsed").Set(float64(pkUniqueUsed))
	metrics.DataNodeTaskResource.WithLabelValues(nodeID, "cpu", "total").Set(float64(total.CPU))
	metrics.DataNodeTaskResource.WithLabelValues(nodeID, "cpu", "available").Set(float64(available.CPU))
	metrics.DataNodeTaskResource.WithLabelValues(nodeID, "memory", "total").Set(float64(total.Memory))
	metrics.DataNodeTaskResource.WithLabelValues(nodeID, "memory", "available").Set(float64(available.Memory))
	metrics.DataNodeSlot.WithLabelValues(nodeID, "exportUsed").Set(float64(exportUsed))

	return &datapb.QuerySlotResponse{
		Status:                   merr.Success(),
		AvailableSlots:           availableSlots,
		CopySegmentSharedIndexes: true,
		TotalCpu:                 total.CPU,
		AvailableCpu:             available.CPU,
		TotalMemory:              total.Memory,
		AvailableMemory:          available.Memory,
		Idle:                     used.IsZero(),
	}, nil
}

// nodeTaskCapacity is the worker budget, discounted in standalone where
// other roles share the process. Both dimensions have a positive floor.
func nodeTaskCapacity() taskcommon.Resource {
	return taskCapacityForMachine(machineCapacity())
}

func machineCapacity() taskcommon.Resource {
	return taskcommon.Resource{
		CPU:    int64(hardware.GetCPUNum()),
		Memory: int64(hardware.GetMemoryCount()),
	}
}

func taskCapacityForMachine(total taskcommon.Resource) taskcommon.Resource {
	if paramtable.GetRole() == typeutil.StandaloneRole {
		ratio := min(max(paramtable.Get().DataNodeCfg.StandaloneSlotRatio.GetAsFloat(), 0), 1)
		total.CPU = int64(float64(total.CPU) * ratio)
		total.Memory = int64(float64(total.Memory) * ratio)
	}
	total.CPU = max(total.CPU, 1)
	total.Memory = max(total.Memory, 1)
	return total
}

// Not in used now
func (node *DataNode) DropCompactionPlan(ctx context.Context, req *datapb.DropCompactionPlanRequest) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	node.compactionExecutor.RemoveTask(req.GetPlanID())
	mlog.Info(ctx, "DropCompactionPlans success", mlog.Int64("planID", req.GetPlanID()))
	return merr.Success(), nil
}

// CreateTask creates different types of tasks based on task type
// invalidTaskPayload reports a CreateTask payload that does not decode: the
// request itself is malformed, so retrying the same plan cannot help.
func invalidTaskPayload(kind string, err error) *commonpb.Status {
	return merr.Status(merr.WrapErrParameterInvalidMsg("invalid %s task payload: %v", kind, err))
}

func (node *DataNode) CreateTask(ctx context.Context, request *workerpb.CreateTaskRequest) (*commonpb.Status, error) {
	mlog.Info(ctx, "CreateTask received", mlog.Any("properties", request.GetProperties()))
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}
	properties := taskcommon.NewProperties(request.GetProperties())
	taskType, err := properties.GetTaskType()
	if err != nil {
		// Preserve the coordinator's classification: an unknown type is a
		// worker capability/version mismatch (ServiceUnimplemented), not user
		// input.
		return merr.Status(merr.Wrap(err, "invalid task type")), nil
	}
	// DataCoord's estimate for this task, carried beside task_slot. A value
	// that does not parse is a protocol error between coordinator and worker,
	// not user input, so it is reported as a service-internal error.
	resource, err := properties.GetTaskResource()
	if err != nil {
		return merr.Status(merr.Wrap(err, "invalid task resource in create task properties")), nil
	}
	if resource.IsZero() {
		// Older coordinators use CreateTask with only task_slot. Normalize once
		// here so all worker schedulers receive the same positive memory price.
		if slot, slotErr := properties.GetTaskSlot(); slotErr == nil && slot > 0 {
			machine := machineCapacity()
			resource = taskcost.ResourceFromSlot(slot, max(index.CalculateNodeSlots(machine), 1), taskCapacityForMachine(machine))
		}
	}
	switch taskType {
	case taskcommon.PreImport:
		req := &datapb.PreImportRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return invalidTaskPayload("PreImport", err), nil
		}
		return node.preImport(ctx, req, resource)
	case taskcommon.PreImportV3:
		req := &datapb.PreImportRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return invalidTaskPayload("PreImportV3", err), nil
		}
		return node.preImportV3(ctx, req, resource)
	case taskcommon.Import:
		req := &datapb.ImportRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return invalidTaskPayload("Import", err), nil
		}
		return node.importV2(ctx, req, resource)
	case taskcommon.Reshard:
		req := &datapb.ReshardTaskRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return invalidTaskPayload("Reshard", err), nil
		}
		return node.submitReshardTask(ctx, req, resource)
	case taskcommon.ImportV3:
		req := &datapb.ImportTaskV3Request{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return invalidTaskPayload("ImportV3", err), nil
		}
		return node.submitImportTaskV3(ctx, req, resource)
	case taskcommon.Compaction:
		req := &datapb.CompactionPlan{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return invalidTaskPayload("Compaction", err), nil
		}
		if err := hookutil.RegisterEZsFromPluginContext(req.GetPluginContext()); err != nil {
			return merr.Status(err), nil
		}
		return node.compactionV2(ctx, req, resource)
	case taskcommon.Index:
		req := &workerpb.CreateJobRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return invalidTaskPayload("Index", err), nil
		}
		if err := hookutil.RegisterEZsFromPluginContext(req.GetPluginContext()); err != nil {
			return merr.Status(err), nil
		}
		return node.createIndexTask(ctx, req, resource)
	case taskcommon.Stats:
		req := &workerpb.CreateStatsRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return invalidTaskPayload("Stats", err), nil
		}
		if err := hookutil.RegisterEZsFromPluginContext(req.GetPluginContext()); err != nil {
			return merr.Status(err), nil
		}
		return node.createStatsTask(ctx, req, resource)
	case taskcommon.Analyze:
		req := &workerpb.AnalyzeRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return invalidTaskPayload("Analyze", err), nil
		}
		if err := hookutil.RegisterEZsFromPluginContext(req.GetPluginContext()); err != nil {
			return merr.Status(err), nil
		}
		return node.createAnalyzeTask(ctx, req, resource)
	case taskcommon.RefreshExternalCollection:
		req := &datapb.RefreshExternalCollectionTaskRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return invalidTaskPayload("RefreshExternalCollection", err), nil
		}
		if req.GetClusterID() == "" {
			clusterID, err := properties.GetClusterID()
			if err != nil {
				// Preserve WrapErrTaskPropertyLack's ServiceInternal code: the
				// property is populated by the coordinator, not the user.
				return merr.Status(merr.Wrap(err, "invalid cluster id")), nil
			}
			req.ClusterID = clusterID
		}
		return node.createRefreshExternalCollectionTask(ctx, req, resource)
	case taskcommon.SnapshotExportCopy:
		req := &datapb.SnapshotExportCopyRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return merr.Status(err), nil
		}
		taskID, err := properties.GetTaskID()
		if err != nil {
			return merr.Status(err), nil
		}
		clusterID, err := properties.GetClusterID()
		if err != nil {
			return merr.Status(err), nil
		}
		if req.GetTaskId() != taskID || req.GetClusterId() != clusterID {
			return merr.Status(merr.WrapErrServiceInternalMsg("snapshot export task identity mismatch")), nil
		}
		return node.createSnapshotExportCopy(ctx, req, resource)
	case taskcommon.CopySegment, taskcommon.ExternalCopySegment:
		req := &datapb.CopySegmentRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return invalidTaskPayload("copy segment", err), nil
		}
		if len(req.GetPluginContext()) > 0 {
			if err := hookutil.RegisterEZsFromPluginContext(req.GetPluginContext()); err != nil {
				return merr.Status(err), nil
			}
		}
		// ExternalCopySegment is authoritative for new coordinators. The payload
		// fallback preserves old DataCoord -> new DataNode rolling upgrades, where
		// external restores still use the legacy CopySegment task type.
		external := taskType == taskcommon.ExternalCopySegment ||
			req.GetExternalSpec() != "" || hasExternalSourceRoot(req.GetSources())
		return node.copySegment(ctx, req, external, resource)
	case taskcommon.PKIndexCompaction:
		req := &pkindexpb.CompactionRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return merr.Status(merr.WrapErrServiceInternalErr(err, "decode pkindex compaction request")), nil
		}
		if req.GetEzId() < 0 {
			return merr.Status(merr.WrapErrServiceInternalMsg("invalid pkindex compaction ez_id %d", req.GetEzId())), nil
		}
		if len(req.GetPluginContext()) > 0 {
			if err := hookutil.RegisterEZsFromPluginContext(req.GetPluginContext()); err != nil {
				return merr.Status(err), nil
			}
		}
		if req.GetEzId() > 0 && !hasPKIndexEZK(req.GetPluginContext()) {
			return merr.Status(merr.WrapErrServiceUnavailableMsg("pkindex compaction request for ez %d is missing %s in plugin context", req.GetEzId(), hookutil.CipherConfigUnsafeEZK)), nil
		}
		clusterID, err := properties.GetClusterID()
		if err != nil {
			return merr.Status(merr.Wrap(err, "read pkindex compaction cluster ID")), nil
		}
		var slot int64
		if parsed, slotErr := properties.GetTaskSlot(); slotErr == nil {
			slot = parsed
		} else if _, hasSlot := properties[taskcommon.SlotKey]; hasSlot {
			return merr.Status(merr.WrapErrServiceInternalErr(slotErr, "invalid pkindex compaction task slot")), nil
		}
		return node.createPKIndexCompaction(ctx, clusterID, req, slot, resource)
	case taskcommon.PKScanSort:
		if len(request.GetPayload()) == 0 {
			return merr.Status(merr.WrapErrServiceInternalMsg("empty %s task payload", taskType)), nil
		}
		req := &pkindexpb.PKScanSortRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return merr.Status(merr.WrapErrServiceInternalErr(err, "decode pkindex scan sort request")), nil
		}
		if err := registerPKUniqueCipherContext(req.GetCipherContext()); err != nil {
			return merr.Status(err), nil
		}
		clusterID, slot, _, err := parsePKUniqueCreateProps(properties, taskType, req.GetTaskId())
		if err != nil {
			return merr.Status(err), nil
		}
		return node.createPKScanSort(ctx, clusterID, req, slot, resource)
	case taskcommon.PKPlanSplit:
		if len(request.GetPayload()) == 0 {
			return merr.Status(merr.WrapErrServiceInternalMsg("empty %s task payload", taskType)), nil
		}
		req := &pkindexpb.PKPlanSplitRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return merr.Status(merr.WrapErrServiceInternalErr(err, "decode pkindex plan split request")), nil
		}
		if err := registerPKUniqueCipherContext(req.GetCipherContext()); err != nil {
			return merr.Status(err), nil
		}
		clusterID, slot, runID, err := parsePKUniqueCreateProps(properties, taskType, req.GetTaskId())
		if err != nil {
			return merr.Status(err), nil
		}
		return node.createPKPlanSplit(ctx, clusterID, req, runID, slot, resource)
	case taskcommon.PKRangeMerge:
		if len(request.GetPayload()) == 0 {
			return merr.Status(merr.WrapErrServiceInternalMsg("empty %s task payload", taskType)), nil
		}
		req := &pkindexpb.PKRangeMergeRequest{}
		if err := proto.Unmarshal(request.GetPayload(), req); err != nil {
			return merr.Status(merr.WrapErrServiceInternalErr(err, "decode pkindex range merge request")), nil
		}
		if err := registerPKUniqueCipherContext(req.GetCipherContext()); err != nil {
			return merr.Status(err), nil
		}
		clusterID, slot, _, err := parsePKUniqueCreateProps(properties, taskType, req.GetTaskId())
		if err != nil {
			return merr.Status(err), nil
		}
		return node.createPKRangeMerge(ctx, clusterID, req, slot, resource)

	default:
		err := merr.Wrapf(merr.ErrServiceUnimplemented,
			"unrecognized task type '%s', properties=%v", taskType, request.GetProperties())
		mlog.Warn(ctx, "CreateTask failed", mlog.Err(err))
		return merr.Status(err), nil
	}
}

type ResponseWithStatus interface {
	GetStatus() *commonpb.Status
}

func wrapQueryTaskResult[Resp proto.Message](resp Resp, properties taskcommon.Properties) (*workerpb.QueryTaskResponse, error) {
	payload, err := proto.Marshal(resp)
	if err != nil {
		return &workerpb.QueryTaskResponse{Status: merr.Status(err)}, nil
	}
	statusResp, ok := any(resp).(ResponseWithStatus)
	if !ok {
		return &workerpb.QueryTaskResponse{Status: merr.Status(merr.WrapErrServiceInternalMsg("response does not implement GetStatus"))}, nil
	}
	return &workerpb.QueryTaskResponse{
		Status:     statusResp.GetStatus(),
		Payload:    payload,
		Properties: properties,
	}, nil
}

// QueryTask queries task status
func (node *DataNode) QueryTask(ctx context.Context, request *workerpb.QueryTaskRequest) (*workerpb.QueryTaskResponse, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return &workerpb.QueryTaskResponse{Status: merr.Status(err)}, nil
	}
	reqProperties := taskcommon.NewProperties(request.GetProperties())
	clusterID, err := reqProperties.GetClusterID()
	if err != nil {
		return &workerpb.QueryTaskResponse{Status: merr.Status(err)}, nil
	}
	taskType, err := reqProperties.GetTaskType()
	if err != nil {
		return &workerpb.QueryTaskResponse{Status: merr.Status(err)}, nil
	}
	taskID, err := reqProperties.GetTaskID()
	if err != nil {
		return &workerpb.QueryTaskResponse{Status: merr.Status(err)}, nil
	}
	switch taskType {
	case taskcommon.PreImport:
		resp, err := node.QueryPreImport(ctx, &datapb.QueryPreImportRequest{ClusterID: clusterID, TaskID: taskID})
		if err != nil {
			return nil, err
		}
		resProperties := taskcommon.NewProperties(nil)
		resProperties.AppendTaskState(taskcommon.FromImportState(resp.GetState()))
		resProperties.AppendReason(resp.GetReason())
		return wrapQueryTaskResult(resp, resProperties)
	case taskcommon.PreImportV3:
		resp, err := node.QueryPreImportV3(ctx, &datapb.QueryPreImportV3Request{ClusterId: clusterID, TaskId: taskID})
		if err != nil {
			return nil, err
		}
		resProperties := taskcommon.NewProperties(nil)
		resProperties.AppendTaskState(taskcommon.FromImportState(resp.GetState()))
		resProperties.AppendReason(resp.GetReason())
		return wrapQueryTaskResult(resp, resProperties)
	case taskcommon.Import:
		resp, err := node.QueryImport(ctx, &datapb.QueryImportRequest{ClusterID: clusterID, TaskID: taskID})
		if err != nil {
			return nil, err
		}
		resProperties := taskcommon.NewProperties(nil)
		resProperties.AppendTaskState(taskcommon.FromImportState(resp.GetState()))
		resProperties.AppendReason(resp.GetReason())
		return wrapQueryTaskResult(resp, resProperties)
	case taskcommon.Reshard:
		return node.queryImportV3WorkerTask(ctx, taskID, reqProperties.GetTaskVersion(), taskcommon.Reshard)
	case taskcommon.ImportV3:
		return node.queryImportV3WorkerTask(ctx, taskID, reqProperties.GetTaskVersion(), taskcommon.ImportV3)
	case taskcommon.Compaction:
		resp, err := node.GetCompactionState(ctx, &datapb.CompactionStateRequest{PlanID: taskID})
		if err != nil {
			return nil, err
		}
		resProperties := taskcommon.NewProperties(nil)
		if len(resp.GetResults()) > 0 {
			resProperties.AppendTaskState(taskcommon.FromCompactionState(resp.GetResults()[0].GetState()))
		}
		return wrapQueryTaskResult(resp, resProperties)
	case taskcommon.Index:
		// State/reason and cost must come from one snapshot cloned under one
		// lock, so a concurrently completing task can never yield a final cost
		// paired with an in-progress state (or vice versa).
		resProperties := taskcommon.NewProperties(nil)
		info := node.taskManager.GetIndexTaskInfo(clusterID, taskID)
		if info == nil {
			resProperties.AppendCostTime(0)
			resProperties.AppendCostCPUNum(0)
			resp := &workerpb.QueryJobsV2Response{
				Status: merr.Status(merr.WrapErrServiceInternalMsg("tasks '%v' not found", []int64{taskID})),
			}
			return wrapQueryTaskResult(resp, resProperties)
		}
		failpoint.Inject("holdPKLookupResult", func() {
			// Mask both the envelope and the payload, leaving the real result intact.
			if info.State == commonpb.IndexState_Finished && len(info.FileKeys) > 0 && pklookupfixture.Worker.Hold(clusterID, taskID) {
				info = &index.IndexTaskInfo{State: commonpb.IndexState_InProgress}
			}
		})
		resProperties.AppendTaskState(taskcommon.State(info.State))
		resProperties.AppendReason(info.FailReason)
		resProperties.AppendCostTime(info.CostTimeMs)
		resProperties.AppendCostCPUNum(info.CostCPUNum)
		resp := &workerpb.QueryJobsV2Response{
			Status:    merr.Success(),
			ClusterID: clusterID,
			Result: &workerpb.QueryJobsV2Response_IndexJobResults{
				IndexJobResults: &workerpb.IndexJobResults{
					Results: []*workerpb.IndexTaskInfo{info.ToIndexTaskInfo(taskID)},
				},
			},
		}
		return wrapQueryTaskResult(resp, resProperties)
	case taskcommon.Stats:
		resp, err := node.queryStatsTask(ctx, &workerpb.QueryJobsRequest{ClusterID: clusterID, TaskIDs: []int64{taskID}})
		if err != nil {
			return nil, err
		}
		resProperties := taskcommon.NewProperties(nil)
		results := resp.GetStatsJobResults().GetResults()
		if len(results) > 0 {
			resProperties.AppendTaskState(results[0].GetState())
			resProperties.AppendReason(results[0].GetFailReason())
		}
		return wrapQueryTaskResult(resp, resProperties)
	case taskcommon.Analyze:
		resp, err := node.queryAnalyzeTask(ctx, &workerpb.QueryJobsRequest{ClusterID: clusterID, TaskIDs: []int64{taskID}})
		if err != nil {
			return nil, err
		}
		resProperties := taskcommon.NewProperties(nil)
		results := resp.GetAnalyzeJobResults().GetResults()
		if len(results) > 0 {
			resProperties.AppendTaskState(results[0].GetState())
			resProperties.AppendReason(results[0].GetFailReason())
		}
		return wrapQueryTaskResult(resp, resProperties)
	case taskcommon.RefreshExternalCollection:
		// Query task state from external collection manager
		info := node.externalCollectionManager.Get(clusterID, taskID)
		if info == nil {
			resp := &datapb.RefreshExternalCollectionTaskResponse{
				Status:     merr.Success(),
				State:      indexpb.JobState_JobStateFailed,
				FailReason: "task result not found",
			}
			resProperties := taskcommon.NewProperties(nil)
			resProperties.AppendTaskState(taskcommon.Failed)
			resProperties.AppendReason("task result not found")
			return wrapQueryTaskResult(resp, resProperties)
		}
		resp := &datapb.RefreshExternalCollectionTaskResponse{
			Status:          merr.Success(),
			State:           info.State,
			FailReason:      info.FailReason,
			KeptSegments:    info.KeptSegments,
			UpdatedSegments: info.UpdatedSegments,
		}
		resProperties := taskcommon.NewProperties(nil)
		resProperties.AppendTaskState(info.State)
		resProperties.AppendReason(info.FailReason)
		return wrapQueryTaskResult(resp, resProperties)
	case taskcommon.SnapshotExportCopy:
		resp := node.querySnapshotExportCopy(clusterID, taskID)
		resProperties := taskcommon.NewProperties(nil)
		resProperties.AppendTaskState(taskcommon.FromImportState(resp.GetState()))
		resProperties.AppendReason(resp.GetReason())
		return wrapQueryTaskResult(resp, resProperties)
	case taskcommon.CopySegment, taskcommon.ExternalCopySegment:
		resp, err := node.QueryCopySegment(ctx, &datapb.QueryCopySegmentRequest{
			TaskVersion: reqProperties.GetTaskVersion(),
			ClusterID:   clusterID,
			TaskID:      taskID,
		})
		if err != nil {
			return nil, err
		}
		resProperties := taskcommon.NewProperties(nil)
		resProperties.AppendTaskVersion(resp.GetTaskVersion())
		resProperties.AppendTaskState(taskcommon.FromCopySegmentState(resp.GetState()))
		resProperties.AppendReason(resp.GetReason())
		return wrapQueryTaskResult(resp, resProperties)
	case taskcommon.PKIndexCompaction:
		return node.queryPKIndexCompaction(ctx, clusterID, taskID)
	case taskcommon.PKScanSort:
		return node.queryPKScanSort(ctx, clusterID, taskID)
	case taskcommon.PKPlanSplit:
		return node.queryPKPlanSplit(ctx, clusterID, taskID)
	case taskcommon.PKRangeMerge:
		return node.queryPKRangeMerge(ctx, clusterID, taskID)
	default:
		err := merr.Wrapf(merr.ErrServiceUnimplemented,
			"unrecognized task type '%s', properties=%v", taskType, request.GetProperties())
		mlog.Warn(ctx, "QueryTask failed", mlog.Err(err))
		return &workerpb.QueryTaskResponse{
			Status: merr.Status(err),
		}, nil
	}
}

// dropPreImportTaskV3 drops the count-only preimport task, whether it is
// still queued or already running in the importv3 task manager. Best effort
// and idempotent.
func (node *DataNode) dropPreImportTaskV3(taskID int64) (*commonpb.Status, error) {
	if node.importV3Scheduler != nil {
		node.importV3Scheduler.Drop(taskID, 0)
	}
	return merr.Success(), nil
}

// DropTask deletes specified type of task
func (node *DataNode) DropTask(ctx context.Context, request *workerpb.DropTaskRequest) (*commonpb.Status, error) {
	mlog.Info(ctx, "DropTask received", mlog.Any("properties", request.GetProperties()))
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}
	properties := taskcommon.NewProperties(request.GetProperties())
	taskType, err := properties.GetTaskType()
	if err != nil {
		// Preserve the coordinator's classification: an unknown type is a
		// worker capability/version mismatch (ServiceUnimplemented), not user
		// input.
		return merr.Status(merr.Wrap(err, "invalid task type")), nil
	}
	taskID, err := properties.GetTaskID()
	if err != nil {
		return merr.Status(err), nil
	}
	switch taskType {
	case taskcommon.PreImport, taskcommon.Import:
		return node.DropImport(ctx, &datapb.DropImportRequest{TaskID: taskID})
	case taskcommon.PreImportV3:
		return node.dropPreImportTaskV3(taskID)
	case taskcommon.Reshard, taskcommon.ImportV3:
		return node.dropImportV3WorkerTask(taskID, properties.GetTaskVersion())
	case taskcommon.SnapshotExportCopy:
		clusterID, err := properties.GetClusterID()
		if err != nil {
			return merr.Status(err), nil
		}
		return node.dropSnapshotExportCopy(ctx, clusterID, taskID)
	case taskcommon.CopySegment, taskcommon.ExternalCopySegment:
		return node.DropCopySegment(ctx, &datapb.DropCopySegmentRequest{TaskID: taskID, TaskVersion: properties.GetTaskVersion()})
	case taskcommon.Compaction:
		return node.DropCompactionPlan(ctx, &datapb.DropCompactionPlanRequest{PlanID: taskID})
	case taskcommon.Index, taskcommon.Stats, taskcommon.Analyze:
		jobType, err := properties.GetJobType()
		if err != nil {
			return merr.Status(err), nil
		}
		clusterID, err := properties.GetClusterID()
		if err != nil {
			return merr.Status(err), nil
		}
		return node.DropJobsV2(ctx, &workerpb.DropJobsV2Request{
			ClusterID: clusterID,
			TaskIDs:   []int64{taskID},
			JobType:   jobType,
		})
	case taskcommon.RefreshExternalCollection:
		// Drop external collection task from external collection manager
		clusterID, err := properties.GetClusterID()
		if err != nil {
			return merr.Status(err), nil
		}
		canceled := node.externalCollectionManager.CancelTask(clusterID, taskID)
		info := node.externalCollectionManager.Delete(clusterID, taskID)
		if !canceled && info != nil && info.Cancel != nil {
			info.Cancel()
		}
		mlog.Info(ctx, "DropTask for external collection completed",
			mlog.Int64("taskID", taskID),
			mlog.String("clusterID", clusterID))
		return merr.Success(), nil
	case taskcommon.PKIndexCompaction:
		clusterID, err := properties.GetClusterID()
		if err != nil {
			return merr.Status(merr.Wrap(err, "read pkindex compaction cluster ID")), nil
		}
		return node.dropPKIndexCompaction(ctx, clusterID, taskID)
	case taskcommon.PKScanSort, taskcommon.PKPlanSplit, taskcommon.PKRangeMerge:
		clusterID, err := properties.GetClusterID()
		if err != nil {
			return merr.Status(merr.Wrapf(err, "read %s cluster ID", taskType)), nil
		}
		return node.dropPKUniqueTask(ctx, clusterID, taskID, taskType)
	default:
		err := merr.Wrapf(merr.ErrServiceUnimplemented,
			"unrecognized task type '%s', properties=%v", taskType, request.GetProperties())
		mlog.Warn(ctx, "DropTask failed", mlog.Err(err))
		return merr.Status(err), nil
	}
}

func (node *DataNode) SyncFileResource(ctx context.Context, req *internalpb.SyncFileResourceRequest) (*commonpb.Status, error) {
	mlog.Info(context.TODO(), "sync file resource", mlog.Any("resources", req.Resources))

	if !node.isHealthy() {
		mlog.Warn(context.TODO(), "failed to sync file resource, DataNode is not healthy")
		return merr.Status(merr.ErrServiceNotReady), nil
	}

	err := fileresource.Sync(context.TODO(), req.GetVersion(), req.GetResources())
	if err != nil {
		return merr.Status(err), nil
	}
	return merr.Success(), nil
}

// createRefreshExternalCollectionTask handles a refresh-external-collection task dispatched from DataCoord.
// This submits the task to the external collection manager for async execution.
func (node *DataNode) createRefreshExternalCollectionTask(ctx context.Context, req *datapb.RefreshExternalCollectionTaskRequest, resource taskcommon.Resource) (*commonpb.Status, error) {
	mlog.Info(context.TODO(), "createRefreshExternalCollectionTask received",
		mlog.Int("currentSegments", len(req.GetCurrentSegments())),
		mlog.String("externalSource", req.GetExternalSource()))

	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	// Submit task to external collection manager
	// The task will execute asynchronously in the manager's goroutine pool
	clusterID := req.GetClusterID()
	err := node.externalCollectionManager.SubmitTask(clusterID, req, resource, func(taskCtx context.Context) (*datapb.RefreshExternalCollectionTaskResponse, error) {
		task := external.NewRefreshExternalCollectionTask(taskCtx, req)

		if err := task.PreExecute(taskCtx); err != nil {
			mlog.Warn(context.TODO(), "external collection task PreExecute failed", mlog.Err(err))
			return nil, err
		}

		if err := task.Execute(taskCtx); err != nil {
			mlog.Warn(context.TODO(), "external collection task Execute failed", mlog.Err(err))
			return nil, err
		}

		if err := task.PostExecute(taskCtx); err != nil {
			mlog.Warn(context.TODO(), "external collection task PostExecute failed", mlog.Err(err))
			return nil, err
		}

		mlog.Info(context.TODO(), "external collection task completed successfully",
			mlog.Int("updatedSegments", len(task.GetUpdatedSegments())))

		resp := &datapb.RefreshExternalCollectionTaskResponse{
			Status:          merr.Success(),
			State:           indexpb.JobState_JobStateFinished,
			KeptSegments:    task.GetKeptSegmentIDs(),
			UpdatedSegments: task.GetUpdatedSegments(),
		}

		return resp, nil
	})
	if err != nil {
		mlog.Warn(context.TODO(), "failed to submit external collection task", mlog.Err(err))
		return merr.Status(err), nil
	}

	mlog.Info(context.TODO(), "external collection task submitted to manager")
	return merr.Success(), nil
}
