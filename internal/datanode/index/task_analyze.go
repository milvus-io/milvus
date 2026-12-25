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

package index

import (
	"context"
	"fmt"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datanode/util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

var _ Task = (*analyzeTask)(nil)

type analyzeTask struct {
	ident  string
	ctx    context.Context
	cancel context.CancelFunc
	req    *workerpb.AnalyzeRequest

	tr       *timerecord.TimeRecorder
	queueDur time.Duration
	manager  *TaskManager
	analyze  analyzecgowrapper.CodecAnalyze

	pluginContext *indexcgopb.StoragePluginContext
}

func NewAnalyzeTask(ctx context.Context,
	cancel context.CancelFunc,
	req *workerpb.AnalyzeRequest,
	manager *TaskManager,
	pluginContext *indexcgopb.StoragePluginContext,
) *analyzeTask {
	return &analyzeTask{
		ident:         fmt.Sprintf("%s/%d", req.GetClusterID(), req.GetTaskID()),
		ctx:           ctx,
		cancel:        cancel,
		req:           req,
		manager:       manager,
		pluginContext: pluginContext,
		tr:            timerecord.NewTimeRecorder(fmt.Sprintf("ClusterID: %s, TaskID: %d", req.GetClusterID(), req.GetTaskID())),
	}
}

func (at *analyzeTask) Ctx() context.Context {
	return at.ctx
}

func (at *analyzeTask) Name() string {
	return at.ident
}

func (at *analyzeTask) GetSlot() int64 {
	return at.req.GetTaskSlot()
}

func (at *analyzeTask) IsVectorIndex() bool {
	return false
}

func (at *analyzeTask) PreExecute(ctx context.Context) error {
	at.queueDur = at.tr.RecordSpan()
	log := mlog.With(mlog.String("clusterID", at.req.GetClusterID()),
		mlog.Int64("TaskID", at.req.GetTaskID()), mlog.Int64("Collection", at.req.GetCollectionID()),
		mlog.FieldPartitionID(at.req.GetPartitionID()), mlog.FieldFieldID(at.req.GetFieldID()))
	log.Info(ctx, "Begin to prepare analyze task")

	log.Info(ctx, "Successfully prepare analyze task, nothing to do...")
	return nil
}

func buildAnalyzeInfo(req *workerpb.AnalyzeRequest) *clusteringpb.AnalyzeInfo {
	storageConfig := &clusteringpb.StorageConfig{
		Address:                     req.GetStorageConfig().GetAddress(),
		AccessKeyID:                 req.GetStorageConfig().GetAccessKeyID(),
		SecretAccessKey:             req.GetStorageConfig().GetSecretAccessKey(),
		UseSSL:                      req.GetStorageConfig().GetUseSSL(),
		BucketName:                  req.GetStorageConfig().GetBucketName(),
		RootPath:                    req.GetStorageConfig().GetRootPath(),
		UseIAM:                      req.GetStorageConfig().GetUseIAM(),
		IAMEndpoint:                 req.GetStorageConfig().GetIAMEndpoint(),
		StorageType:                 req.GetStorageConfig().GetStorageType(),
		UseVirtualHost:              req.GetStorageConfig().GetUseVirtualHost(),
		Region:                      req.GetStorageConfig().GetRegion(),
		CloudProvider:               req.GetStorageConfig().GetCloudProvider(),
		RequestTimeoutMs:            req.GetStorageConfig().GetRequestTimeoutMs(),
		MaxConnections:              req.GetStorageConfig().GetMaxConnections(),
		SslCACert:                   req.GetStorageConfig().GetSslCACert(),
		GcpCredentialJSON:           req.GetStorageConfig().GetGcpCredentialJSON(),
		SslTlsMinVersion:            req.GetStorageConfig().GetSslTlsMinVersion(),
		UseCrc32CChecksum:           req.GetStorageConfig().GetUseCrc32CChecksum(),
		TalonMode:                   req.GetStorageConfig().GetTalonMode(),
		TalonSmallReadThreshold:     req.GetStorageConfig().GetTalonSmallReadThreshold(),
		TalonCoordinator:            req.GetStorageConfig().GetTalonCoordinator(),
		TalonBlockSize:              req.GetStorageConfig().GetTalonBlockSize(),
		TalonMaxIdlePerAddr:         req.GetStorageConfig().GetTalonMaxIdlePerAddr(),
		TalonEnableForExternalTable: req.GetStorageConfig().GetTalonEnableForExternalTable(),
	}

	n := len(req.GetSegmentStats())
	numRowsMap := make(map[int64]int64, n)
	manifests := make(map[int64]string)
	segmentInsertFilesMap := make(map[int64]*clusteringpb.InsertFiles, n)
	segmentInsertFilesMapV2 := make(map[int64]*indexcgopb.SegmentInsertFiles)
	manifestPathsMap := make(map[int64]string, n)
	var numRows int64
	for segID, stats := range req.GetSegmentStats() {
		numRowsMap[segID] = stats.GetNumRows()

		if manifest := stats.GetManifestPath(); manifest != "" {
			// StorageV3: forward the manifest string; C++ resolves files via loon.
			numRows = stats.GetNumRows()
			numRowsMap[segID] = numRows
			manifestPathsMap[segID] = manifest
			continue
		}

		mlog.Info(context.TODO(), "append segment rows", mlog.FieldSegmentID(segID), mlog.Int64("rows", stats.GetNumRows()))
		if req.StorageVersion == storage.StorageV2 || req.StorageVersion == storage.StorageV3 {
			// V2/V3: the C++ analyze consumer (KmeansClustering::Run) reads only
			// segment_insert_files (field 19) for STORAGE_V2 and manifest_paths
			// (field 17) for STORAGE_V3. It never reads insert_files (field 13)
			// in these branches, so building it here only duplicates the
			// per-segment file-path catalog and inflates the serialized
			// AnalyzeInfo, which is parsed across cgo by protobuf's
			// ParseFromArray and is subject to protobuf's hard 2 GiB message
			// limit. On large partitions that duplicate is what tips the blob
			// over the limit, so only field 19 is populated here.
			fieldBinLogs := make([]*datapb.FieldBinlog, 0)
			for _, binlog := range req.InsertFiles[segID].BinLogs {
				requestFieldID := req.GetFieldID()
				if binlog.FieldID == requestFieldID {
					fieldBinLogs = append(fieldBinLogs, binlog)
				} else {
					isFieldBinlogOfFieldID := IsFieldBinlogOfFieldID(binlog, requestFieldID)
					mlog.Info(context.TODO(), "look for binlog", mlog.Int64("requestFieldID", requestFieldID), mlog.Int64("binlog.FieldID", binlog.FieldID))
					if isFieldBinlogOfFieldID {
						mlog.Info(context.TODO(), "binlog found ", mlog.String("theBinLog", binlog.String()))
						fieldBinLogs = append(fieldBinLogs, binlog)
					}
				}
			}
			if len(fieldBinLogs) > 0 {
				mlog.Info(context.TODO(), "Found binlog via child ids")
				segmentInsertFilesMapV2[segID] = util.GetSegmentInsertFiles(
					fieldBinLogs,
					req.GetStorageConfig(),
					req.GetCollectionID(),
					req.GetPartitionID(),
					segID)
			} else {
				mlog.Info(context.TODO(), "Use single binlog")
				segmentInsertFilesMapV2[segID] = util.GetSegmentInsertFiles(
					req.GetInsertFiles()[segID].BinLogs,
					req.GetStorageConfig(),
					req.GetCollectionID(),
					req.GetPartitionID(),
					segID)
			}
		} else {
			// V1: the C++ consumer reads insert_files (field 13), reconstructed
			// here from the clustering field's log IDs.
			insertFiles := make([]string, 0, len(stats.GetLogIDs()))
			for _, id := range stats.GetLogIDs() {
				path := metautil.BuildInsertLogPath(req.GetStorageConfig().RootPath,
					req.GetCollectionID(), req.GetPartitionID(), segID, req.GetFieldID(), id)
				insertFiles = append(insertFiles, path)
			}
			segmentInsertFilesMap[segID] = &clusteringpb.InsertFiles{InsertFiles: insertFiles}
		}
	}

	field := req.GetField()
	if field == nil || field.GetDataType() == schemapb.DataType_None {
		field = &schemapb.FieldSchema{
			FieldID:  req.GetFieldID(),
			Name:     req.GetFieldName(),
			DataType: req.GetFieldType(),
		}
	}

	// When manifest paths are present the C++ side must use the V3 code path
	// to resolve files via loon, even if the request originally carried V2.
	storageVersion := req.GetStorageVersion()
	if len(manifestPathsMap) > 0 && storageVersion < storage.StorageV3 {
		storageVersion = storage.StorageV3
	}

	return &clusteringpb.AnalyzeInfo{
		ClusterID:          req.GetClusterID(),
		BuildID:            req.GetTaskID(),
		CollectionID:       req.GetCollectionID(),
		PartitionID:        req.GetPartitionID(),
		Version:            req.GetVersion(),
		Dim:                req.GetDim(),
		StorageConfig:      storageConfig,
		NumClusters:        req.GetNumClusters(),
		TrainSize:          int64(float64(hardware.GetMemoryCount()) * req.GetMaxTrainSizeRatio()),
		MinClusterRatio:    req.GetMinClusterSizeRatio(),
		MaxClusterRatio:    req.GetMaxClusterSizeRatio(),
		MaxClusterSize:     req.GetMaxClusterSize(),
		BalanceRatio:       req.GetBalanceRatio(),
		NumRows:            numRowsMap,
		InsertFiles:        segmentInsertFilesMap,
		FieldSchema:        field,
		ManifestPaths:      manifestPathsMap,
		Manifests:          manifests,
		StorageVersion:     storageVersion,
		SegmentInsertFiles: segmentInsertFilesMapV2,
		TrainBufferSize:    req.GetTrainBufferSize(),
		AssignBufferSize:   req.GetAssignBufferSize(),
		AssignOnly:         req.GetAssignOnly(),
		MetricType:         req.GetMetricType(),
	}
}

func (at *analyzeTask) Execute(ctx context.Context) error {
	var err error

	log := mlog.With(mlog.String("clusterID", at.req.GetClusterID()),
		mlog.Int64("TaskID", at.req.GetTaskID()), mlog.Int64("Collection", at.req.GetCollectionID()),
		mlog.FieldPartitionID(at.req.GetPartitionID()), mlog.FieldFieldID(at.req.GetFieldID()))

	log.Info(ctx, "Begin to build analyze task")

	analyzeInfo := buildAnalyzeInfo(at.req)
	mlog.Info(context.TODO(), "analyze buffer sizes", mlog.Int64("train_buffer_size", analyzeInfo.TrainBufferSize),
		mlog.Int64("assign_buffer_size", analyzeInfo.AssignBufferSize))
	mlog.Info(context.TODO(), "starting analyze", mlog.Any("analyzeInfo", analyzeInfo))
	at.analyze, err = analyzecgowrapper.Analyze(ctx, analyzeInfo, at.pluginContext)
	if err != nil {
		log.Error(ctx, "failed to analyze data", mlog.Err(err))
		return err
	}

	analyzeLatency := at.tr.RecordSpan()
	log.Info(ctx, "analyze done", mlog.Int64("analyze cost", analyzeLatency.Milliseconds()))
	return nil
}

func (at *analyzeTask) PostExecute(ctx context.Context) error {
	log := mlog.With(mlog.String("clusterID", at.req.GetClusterID()),
		mlog.Int64("TaskID", at.req.GetTaskID()), mlog.Int64("Collection", at.req.GetCollectionID()),
		mlog.FieldPartitionID(at.req.GetPartitionID()), mlog.FieldFieldID(at.req.GetFieldID()))
	gc := func() {
		if err := at.analyze.Delete(); err != nil {
			log.Error(ctx, "indexBuildTask Execute CIndexDelete failed", mlog.Err(err))
		}
	}
	defer gc()

	centroidsFile, _, _, _, err := at.analyze.GetResult(len(at.req.GetSegmentStats()))
	if err != nil {
		log.Error(ctx, "failed to upload index", mlog.Err(err))
		return err
	}
	log.Info(ctx, "analyze result", mlog.String("centroidsFile", centroidsFile))

	at.manager.StoreAnalyzeFilesAndStatistic(at.req.GetClusterID(),
		at.req.GetTaskID(),
		centroidsFile)
	at.tr.Elapse("index building all done")
	log.Info(ctx, "Successfully save analyze files")
	return nil
}

func (at *analyzeTask) OnEnqueue(ctx context.Context) error {
	at.queueDur = 0
	at.tr.RecordSpan()

	mlog.Info(ctx, "analyzeTask enqueued", mlog.String("clusterID", at.req.GetClusterID()),
		mlog.Int64("TaskID", at.req.GetTaskID()))
	return nil
}

func (at *analyzeTask) SetState(state indexpb.JobState, failReason string) {
	at.manager.StoreAnalyzeTaskState(at.req.GetClusterID(), at.req.GetTaskID(), state, failReason)
}

func (at *analyzeTask) GetState() indexpb.JobState {
	return at.manager.LoadAnalyzeTaskState(at.req.GetClusterID(), at.req.GetTaskID())
}

func (at *analyzeTask) Reset() {
	// Reset runs from processTask's deferred cleanup on every exit path, including
	// the canceled one where PostExecute -- the only other place that releases the
	// analyze object -- is skipped. Delete is idempotent.
	if at.analyze != nil {
		if err := at.analyze.Delete(); err != nil {
			mlog.Warn(at.ctx, "failed to release analyze object on task reset", mlog.Err(err))
		}
		at.analyze = nil
	}
	at.ident = ""
	at.ctx = nil
	at.cancel = nil
	at.req = nil
	at.tr = nil
	at.queueDur = 0
	at.manager = nil
	at.pluginContext = nil
}
