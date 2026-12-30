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
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/failpoint"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/datanode/util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/indexcgowrapper"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

// IndexBuildTask is used to record the information of the index tasks.
type indexBuildTask struct {
	ident  string
	cancel context.CancelFunc
	ctx    context.Context

	cm             storage.ChunkManager
	index          indexcgowrapper.PreparedIndex
	req            *workerpb.CreateJobRequest
	newTypeParams  map[string]string
	newIndexParams map[string]string
	tr             *timerecord.TimeRecorder
	queuedAt       time.Time
	prepareDur     time.Duration // Preparation and input loading, excluding waits between stages.
	manager        *TaskManager
	info           *IndexTaskInfo
	resource       taskcommon.Resource

	now           func() time.Time // Injectable clock; defaults to time.Now, tests override it.
	pluginContext *indexcgopb.StoragePluginContext
}

func NewIndexBuildTask(ctx context.Context,
	cancel context.CancelFunc,
	req *workerpb.CreateJobRequest,
	cm storage.ChunkManager,
	manager *TaskManager,
	info *IndexTaskInfo,
	pluginContext *indexcgopb.StoragePluginContext,
	resource taskcommon.Resource,
) *indexBuildTask {
	t := &indexBuildTask{
		ident:         fmt.Sprintf("%s/%d", req.GetClusterID(), req.GetBuildID()),
		cancel:        cancel,
		ctx:           ctx,
		cm:            cm,
		req:           req,
		tr:            timerecord.NewTimeRecorder(fmt.Sprintf("IndexBuildID: %d, ClusterID: %s", req.GetBuildID(), req.GetClusterID())),
		manager:       manager,
		now:           time.Now,
		info:          info,
		pluginContext: pluginContext,
		resource:      resource,
	}

	t.parseParams()
	return t
}

func (it *indexBuildTask) parseParams() {
	// fill field for requests before v2.5.0
	if it.req.GetField() == nil || it.req.GetField().GetDataType() == schemapb.DataType_None || it.req.GetField().GetFieldID() == 0 {
		it.req.Field = &schemapb.FieldSchema{
			FieldID:  it.req.GetFieldID(),
			Name:     it.req.GetFieldName(),
			DataType: it.req.GetFieldType(),
		}
	}
}

func (it *indexBuildTask) Reset() {
	// Keep task identity and result bookkeeping alive until the scheduler has
	// published the final state and returned its slot reservation.
	if it.index != nil {
		if err := it.index.Delete(); err != nil {
			mlog.Warn(it.ctx, "failed to release index object on task reset", mlog.Err(err))
		}
	}
	it.index = nil
}

// Ctx is the context of index tasks.
func (it *indexBuildTask) Ctx() context.Context {
	return it.ctx
}

// Name is the name of task to build index.
func (it *indexBuildTask) Name() string {
	return it.ident
}

func (it *indexBuildTask) SetState(state indexpb.JobState, failReason string) {
	it.manager.StoreIndexTaskState(it.req.GetClusterID(), it.req.GetBuildID(), it.info, commonpb.IndexState(state), failReason)
}

// SetStateWithCost stores the final state/failReason together with the
// execution-end cost bookkeeping in one TaskManager critical section, so a
// concurrent QueryTask can never observe a final cost paired with a stale
// in-progress state.
func (it *indexBuildTask) SetStateWithCost(state indexpb.JobState, failReason string, endMs, costTimeMs int64) {
	it.manager.StoreIndexTaskExecutionEndWithState(it.req.GetClusterID(), it.req.GetBuildID(), it.info, endMs, costTimeMs, commonpb.IndexState(state), failReason)
}

func (it *indexBuildTask) GetState() indexpb.JobState {
	return indexpb.JobState(it.manager.LoadIndexTaskState(it.req.GetClusterID(), it.req.GetBuildID()))
}

// OnEnqueue enqueues indexing tasks.
func (it *indexBuildTask) OnEnqueue(ctx context.Context) error {
	it.prepareDur = 0
	it.tr.RecordSpan()
	mlog.Info(ctx, "IndexBuilderTask Enqueue", mlog.FieldBuildID(it.req.GetBuildID()),
		mlog.FieldSegmentID(it.req.GetSegmentID()))
	return nil
}

func (it *indexBuildTask) GetSlot() int64 {
	return it.req.GetTaskSlot()
}

func (it *indexBuildTask) GetResource() taskcommon.Resource {
	return it.resource
}

func (it *indexBuildTask) IsVectorIndex() bool {
	indexType := GetIndexType(it.req.GetIndexParams())
	return vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType)
}

func (it *indexBuildTask) PreExecute(ctx context.Context) error {
	started := it.now()
	it.tr.RecordSpan()
	mlog.Info(ctx, "Begin to prepare indexBuildTask", mlog.FieldBuildID(it.req.GetBuildID()),
		mlog.Int64("Collection", it.req.GetCollectionID()), mlog.Int64("SegmentID", it.req.GetSegmentID()))

	typeParams := make(map[string]string)
	indexParams := make(map[string]string)

	if len(it.req.DataPaths) == 0 {
		for _, id := range it.req.GetDataIds() {
			path := metautil.BuildInsertLogPath(it.req.GetStorageConfig().RootPath, it.req.GetCollectionID(), it.req.GetPartitionID(), it.req.GetSegmentID(), it.req.GetField().GetFieldID(), id)
			it.req.DataPaths = append(it.req.DataPaths, path)
		}
	}

	if it.req.OptionalScalarFields != nil {
		for _, optFields := range it.req.GetOptionalScalarFields() {
			if len(optFields.DataPaths) == 0 {
				for _, id := range optFields.DataIds {
					path := metautil.BuildInsertLogPath(it.req.GetStorageConfig().RootPath, it.req.GetCollectionID(), it.req.GetPartitionID(), it.req.GetSegmentID(), optFields.FieldID, id)
					optFields.DataPaths = append(optFields.DataPaths, path)
				}
			}
		}
	}

	// type params can be removed
	for _, kvPair := range it.req.GetTypeParams() {
		key, value := kvPair.GetKey(), kvPair.GetValue()
		typeParams[key] = value
		indexParams[key] = value
	}

	for _, kvPair := range it.req.GetIndexParams() {
		key, value := kvPair.GetKey(), kvPair.GetValue()
		// knowhere would report error if encountered the unknown key,
		// so skip this
		if key == common.MmapEnabledKey {
			continue
		}
		indexParams[key] = value
	}
	it.newTypeParams = typeParams
	it.newIndexParams = indexParams

	if it.req.GetDim() == 0 {
		// fill dim for requests before v2.4.0
		if dimStr, ok := typeParams[common.DimKey]; ok {
			var err error
			it.req.Dim, err = strconv.ParseInt(dimStr, 10, 64)
			if err != nil {
				mlog.Error(ctx, "parse dimension failed", mlog.Err(err))
				// ignore error
			}
		}
	}

	if it.req.GetCollectionID() == 0 || it.req.GetField().GetDataType() == schemapb.DataType_None || it.req.GetField().GetFieldID() == 0 {
		err := it.parseFieldMetaFromBinlog(ctx)
		if err != nil {
			mlog.Warn(ctx, "parse field meta from binlog failed", mlog.Err(err))
			return err
		}
	}

	if indexparams.IsJSONFlatIndex(it.req.GetField().GetDataType(), mapToKVPairs(it.newIndexParams)) {
		// An old coordinator can still dispatch flat builds during an index-pool-first
		// upgrade. Keep them retryable until coordinator retirement or worker rollback;
		// the native Unsupported error would make the segment build permanently fail.
		return merr.WrapErrServiceUnavailableMsg("JSON flat index building is retired on this worker; retry for coordinator upgrade or worker rollback")
	}

	it.req.CurrentIndexVersion = getCurrentIndexVersion(it.req.GetCurrentIndexVersion())
	it.req.CurrentScalarIndexVersion = common.ClampScalarIndexVersion(it.req.GetCurrentScalarIndexVersion())

	mlog.Info(ctx, "Successfully prepare indexBuildTask", mlog.FieldBuildID(it.req.GetBuildID()),
		mlog.FieldCollectionID(it.req.GetCollectionID()), mlog.FieldSegmentID(it.req.GetSegmentID()),
		mlog.Int64("taskVersion", it.req.GetIndexVersion()),
		mlog.Int32("currentIndexVersion", it.req.GetCurrentIndexVersion()),
		mlog.Int32("currentScalarIndexVersion", it.req.GetCurrentScalarIndexVersion()),
	)
	it.prepareDur = it.now().Sub(started)
	return nil
}

func redactBuildIndexParamsForLog(params *indexcgopb.BuildIndexInfo) *indexcgopb.BuildIndexInfo {
	if params == nil {
		return nil
	}

	redacted := proto.Clone(params).(*indexcgopb.BuildIndexInfo)
	if config := redacted.GetStorageConfig(); config != nil {
		redactStorageCredentialsForLog(
			&config.AccessKeyID,
			&config.SecretAccessKey,
			&config.SslCACert,
			&config.GcpCredentialJSON,
		)
	}
	redacted.ExternalSource = externalspec.RedactExternalSource(redacted.GetExternalSource())
	redacted.ExternalSpec = externalspec.RedactExternalSpecForLog(redacted.GetExternalSpec())
	return redacted
}

func (it *indexBuildTask) LoadData(ctx context.Context) error {
	started := it.now()
	if it.index == nil {
		if err := it.createBuilder(ctx); err != nil {
			return err
		}
	}
	if err := it.index.LoadData(); err != nil {
		return err
	}
	it.prepareDur += it.now().Sub(started)
	it.tr.RecordSpan()
	return nil
}

func (it *indexBuildTask) createBuilder(ctx context.Context) error {
	log := mlog.With(
		mlog.String("clusterID", it.req.GetClusterID()),
		mlog.FieldBuildID(it.req.GetBuildID()),
		mlog.Int64("collection", it.req.GetCollectionID()),
		mlog.FieldSegmentID(it.req.GetSegmentID()),
		mlog.Int32("currentIndexVersion", it.req.GetCurrentIndexVersion()))

	indexType := it.newIndexParams[common.IndexTypeKey]
	var fieldDataSize uint64

	// Dense vector sizes also determine the index read budget.
	dim := uint64(it.req.GetDim())
	numRows := uint64(it.req.GetNumRows())
	switch it.req.GetField().GetDataType() {
	case schemapb.DataType_BinaryVector:
		fieldDataSize = dim / 8 * numRows
	case schemapb.DataType_Int8Vector:
		fieldDataSize = dim * numRows
	case schemapb.DataType_FloatVector:
		fieldDataSize = dim * numRows * 4
	case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		fieldDataSize = dim * numRows * 2
	case schemapb.DataType_ArrayOfVector:
		fieldDataSize = getFieldDataSizeFromBinlogs(it.req.GetInsertLogs(), it.req.GetField().GetFieldID())
	}
	if vecindexmgr.GetVecIndexMgrInstance().IsDiskANN(indexType) {
		if err := indexparams.SetDiskIndexBuildParams(it.newIndexParams, int64(fieldDataSize)); err != nil {
			log.Warn(ctx, "failed to fill disk index params", mlog.Err(err))
			return err
		}
	}

	// system resource-related parameters, such as memory limits, CPU limits, and disk limits, are appended here to the parameter list
	if vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType) && paramtable.Get().KnowhereConfig.Enable.GetAsBool() {
		it.newIndexParams, _ = paramtable.Get().KnowhereConfig.MergeResourceParams(fieldDataSize, paramtable.BuildStage, it.newIndexParams)
	}

	storageConfig := &indexcgopb.StorageConfig{
		Address:                     it.req.GetStorageConfig().GetAddress(),
		AccessKeyID:                 it.req.GetStorageConfig().GetAccessKeyID(),
		SecretAccessKey:             it.req.GetStorageConfig().GetSecretAccessKey(),
		UseSSL:                      it.req.GetStorageConfig().GetUseSSL(),
		BucketName:                  it.req.GetStorageConfig().GetBucketName(),
		RootPath:                    it.req.GetStorageConfig().GetRootPath(),
		UseIAM:                      it.req.GetStorageConfig().GetUseIAM(),
		IAMEndpoint:                 it.req.GetStorageConfig().GetIAMEndpoint(),
		StorageType:                 it.req.GetStorageConfig().GetStorageType(),
		UseVirtualHost:              it.req.GetStorageConfig().GetUseVirtualHost(),
		Region:                      it.req.GetStorageConfig().GetRegion(),
		CloudProvider:               it.req.GetStorageConfig().GetCloudProvider(),
		RequestTimeoutMs:            it.req.GetStorageConfig().GetRequestTimeoutMs(),
		MaxConnections:              it.req.GetStorageConfig().GetMaxConnections(),
		SslCACert:                   it.req.GetStorageConfig().GetSslCACert(),
		GcpCredentialJSON:           it.req.GetStorageConfig().GetGcpCredentialJSON(),
		SslTlsMinVersion:            it.req.GetStorageConfig().GetSslTlsMinVersion(),
		UseCrc32CChecksum:           it.req.GetStorageConfig().GetUseCrc32CChecksum(),
		TalonMode:                   it.req.GetStorageConfig().GetTalonMode(),
		TalonEnabledStages:          it.req.GetStorageConfig().GetTalonEnabledStages(),
		TalonSmallReadThreshold:     it.req.GetStorageConfig().GetTalonSmallReadThreshold(),
		TalonCoordinator:            it.req.GetStorageConfig().GetTalonCoordinator(),
		TalonNamespace:              it.req.GetStorageConfig().GetTalonNamespace(),
		TalonBlockSize:              it.req.GetStorageConfig().GetTalonBlockSize(),
		TalonMaxIdlePerAddr:         it.req.GetStorageConfig().GetTalonMaxIdlePerAddr(),
		TalonEnableForExternalTable: it.req.GetStorageConfig().GetTalonEnableForExternalTable(),
	}

	optFields := make([]*indexcgopb.OptionalFieldInfo, 0, len(it.req.GetOptionalScalarFields()))
	for _, optField := range it.req.GetOptionalScalarFields() {
		optFields = append(optFields, &indexcgopb.OptionalFieldInfo{
			FieldID:     optField.GetFieldID(),
			FieldName:   optField.GetFieldName(),
			FieldType:   optField.GetFieldType(),
			ElementType: optField.GetElementType(),
			DataPaths:   optField.GetDataPaths(),
		})
	}

	var readBatchBytes int64
	if basis := it.req.GetReadBasisBytes(); basis > 0 {
		readBatchBytes = taskcost.NewBudget(basis).ReadBatchBytes(1)
	} else if fieldDataSize > 0 {
		readBatchBytes = taskcost.NewBudget(int64(fieldDataSize)).ReadBatchBytes(1)
	} else {
		readBatchBytes = taskcost.FieldReadBatchBytes(it.req.GetInsertLogs(), []*schemapb.FieldSchema{it.req.GetField()}, 0, 1)
	}
	buildIndexParams := &indexcgopb.BuildIndexInfo{
		ReadBatchBytes:            readBatchBytes,
		ClusterID:                 it.req.GetClusterID(),
		BuildID:                   it.req.GetBuildID(),
		CollectionID:              it.req.GetCollectionID(),
		PartitionID:               it.req.GetPartitionID(),
		SegmentID:                 it.req.GetSegmentID(),
		IndexVersion:              it.req.GetIndexVersion(),
		CurrentIndexVersion:       it.req.GetCurrentIndexVersion(),
		CurrentScalarIndexVersion: it.req.GetCurrentScalarIndexVersion(),
		NumRows:                   it.req.GetNumRows(),
		MinEffectiveRows:          it.req.GetMinEffectiveRows(),
		FieldSize:                 it.req.GetFieldSize(),
		Dim:                       it.req.GetDim(),
		IndexFilePrefix:           it.req.GetIndexFilePrefix(),
		InsertFiles:               it.req.GetDataPaths(),
		FieldSchema:               it.req.GetField(),
		StorageConfig:             storageConfig,
		IndexParams:               mapToKVPairs(it.newIndexParams),
		TypeParams:                mapToKVPairs(it.newTypeParams),
		StorePath:                 it.req.GetStorePath(),
		StoreVersion:              it.req.GetStoreVersion(),
		IndexStorePathVersion:     it.req.GetIndexStorePathVersion(),
		OptFields:                 optFields,
		PartitionKeyIsolation:     it.req.GetPartitionKeyIsolation(),
		LackBinlogRows:            it.req.GetLackBinlogRows(),
		StorageVersion:            it.req.GetStorageVersion(),
	}
	if buildIndexParams.StorageVersion == storage.StorageV2 || buildIndexParams.StorageVersion == storage.StorageV3 {
		buildIndexParams.SegmentInsertFiles = util.GetSegmentInsertFiles(
			it.req.GetInsertLogs(),
			it.req.GetStorageConfig(),
			it.req.GetCollectionID(),
			it.req.GetPartitionID(),
			it.req.GetSegmentID())
		buildIndexParams.Manifest = it.req.GetManifest()
		buildIndexParams.ExternalSource = it.req.GetExternalSource()
		buildIndexParams.ExternalSpec = it.req.GetExternalSpec()
	}
	if err := attachIndexClusterStats(it.req, buildIndexParams); err != nil {
		return err
	}
	log.Info(ctx, "create index", mlog.Any("buildIndexParams", redactBuildIndexParamsForLog(buildIndexParams)))

	// set plugin context after logging the indexParams to avoid logging sensitive data
	if it.pluginContext != nil {
		buildIndexParams.StoragePluginContext = it.pluginContext
	}

	var err error
	it.index, err = indexcgowrapper.CreateIndexBuilder(ctx, buildIndexParams)
	if err != nil {
		return err
	}
	return nil
}

const clusterStatsExpectedGroupIDParamKey = "__milvus_cluster_group_id"

func stripReservedClusterIndexBuildParam(pairs []*commonpb.KeyValuePair) []*commonpb.KeyValuePair {
	if len(pairs) == 0 {
		return pairs
	}
	out := pairs[:0]
	for _, kv := range pairs {
		if kv.GetKey() == clusterStatsExpectedGroupIDParamKey {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func attachIndexClusterStats(req *workerpb.CreateJobRequest, info *indexcgopb.BuildIndexInfo) error {
	info.IndexParams = stripReservedClusterIndexBuildParam(info.IndexParams)
	info.TypeParams = stripReservedClusterIndexBuildParam(info.TypeParams)

	field := req.GetField()
	switch field.GetDataType() {
	case schemapb.DataType_FloatVector, schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
	default:
		return nil
	}
	if req.GetClusterGroupId() == 0 && len(req.GetVectorClusterLogs()) == 0 {
		return nil
	}
	if req.GetClusterGroupId() <= 0 {
		return merr.WrapErrDataIntegrityMsg("incomplete cluster ownership on index build request")
	}
	if req.GetNumRows() == 0 {
		return nil
	}
	root := req.GetStorageConfig().GetRootPath()
	var manifestBase string
	if manifest := req.GetManifest(); manifest != "" {
		var err error
		manifestBase, _, err = packed.UnmarshalManifestPath(manifest)
		if err != nil {
			return err
		}
	}
	paths, rows, err := packed.NewStatsResolver(req.GetManifest(), req.GetStorageConfig()).
		WithVectorClusterLogs(req.GetVectorClusterLogs()).
		VectorClusterLogs(field.GetFieldID(), root, req.GetCollectionID(), req.GetPartitionID(), req.GetSegmentID())
	if err != nil {
		return err
	}
	if len(paths) == 0 {
		if field.GetIsClusteringKey() && !field.GetNullable() {
			return merr.WrapErrDataIntegrityMsg(
				"missing MCLV row statistics on non-nullable vector clustering key segment %d (group=%d, rows=%d)",
				req.GetSegmentID(), req.GetClusterGroupId(), req.GetNumRows(),
			)
		}
		// Segment has no MCLV stats for this vector field (e.g. non-clustering vector column
		// on a clustered segment, scalar clustering key, or pure-NULL special group).
		return nil
	}
	if err := clusterutil.ValidateVectorRowStatsChunks(paths, rows, req.GetNumRows()); err != nil {
		return merr.WrapErrDataIntegrity(err, "invalid vector cluster row stats")
	}
	if !metautil.MatchesVectorClusterLogPaths(root, manifestBase, req.GetCollectionID(), req.GetPartitionID(), req.GetSegmentID(), field.GetFieldID(), paths) {
		return merr.WrapErrDataIntegrityMsg("foreign cluster row statistics path on index build for segment %d", req.GetSegmentID())
	}
	info.VectorClusterLogFiles = append(info.VectorClusterLogFiles, paths...)
	info.TypeParams = append(info.TypeParams, &commonpb.KeyValuePair{
		Key:   clusterStatsExpectedGroupIDParamKey,
		Value: strconv.FormatInt(req.GetClusterGroupId(), 10),
	})
	return nil
}

func (it *indexBuildTask) Execute(ctx context.Context) error {
	if it.index == nil {
		return merr.WrapErrServiceInternalMsg("index input has not been prepared")
	}
	started := it.now()
	if err := it.index.Build(); err != nil {
		return err
	}
	buildIndexLatency := it.prepareDur + it.now().Sub(started)
	metrics.DataNodeKnowhereBuildIndexLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10)).Observe(buildIndexLatency.Seconds())
	it.tr.RecordSpan()
	return nil
}

func (it *indexBuildTask) TryReserveBuild() (bool, error) {
	return it.index.TryReserveBuild()
}

func (it *indexBuildTask) PostExecute(ctx context.Context) error {
	log := mlog.With(mlog.String("clusterID", it.req.GetClusterID()), mlog.FieldBuildID(it.req.GetBuildID()),
		mlog.Int64("collection", it.req.GetCollectionID()), mlog.FieldSegmentID(it.req.GetSegmentID()),
		mlog.Int32("currentIndexVersion", it.req.GetCurrentIndexVersion()))

	gcIndex := func() {
		if err := it.index.Delete(); err != nil {
			log.Warn(ctx, "indexBuildTask Execute CIndexDelete failed", mlog.Err(err))
		}
	}
	failpoint.Inject("beforePKLookupUpload", func() {
		pklookupfixture.Worker.BeforeUpload(ctx, it.req)
	})
	indexStats, err := it.index.UpLoad()
	if err != nil {
		log.Warn(ctx, "failed to upload index", mlog.Err(err))
		gcIndex()
		return err
	}
	encodeIndexFileDur := it.tr.Record("index serialize and upload done")
	metrics.DataNodeEncodeIndexFileLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10)).Observe(encodeIndexFileDur.Seconds())

	// early release index for gc, and we can ensure that Delete is idempotent.
	gcIndex()

	// use serialized size before encoding
	var serializedSize uint64
	saveFileKeys := make([]string, 0)
	for _, indexInfo := range indexStats.GetSerializedIndexInfos() {
		serializedSize += uint64(indexInfo.FileSize)
		parts := strings.Split(indexInfo.FileName, "/")
		fileKey := parts[len(parts)-1]
		saveFileKeys = append(saveFileKeys, fileKey)
	}

	it.manager.StoreIndexFilesAndStatistic(
		it.req.GetClusterID(),
		it.req.GetBuildID(),
		it.info,
		saveFileKeys,
		serializedSize,
		uint64(indexStats.MemSize),
		it.req.GetCurrentIndexVersion(),
		it.req.GetCurrentScalarIndexVersion(),
		it.req.GetIndexStorePathVersion(),
		indexStats.GetEncryptionState(),
	)
	saveIndexFileDur := it.tr.RecordSpan()
	metrics.DataNodeSaveIndexFileLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10)).Observe(saveIndexFileDur.Seconds())
	it.tr.Elapse("index building all done")
	log.Info(ctx, "Successfully save index files",
		mlog.Uint64("serializedSize", serializedSize),
		mlog.Int64("memSize", indexStats.MemSize),
		mlog.Strings("indexFiles", saveFileKeys))
	return nil
}

func (it *indexBuildTask) parseFieldMetaFromBinlog(ctx context.Context) error {
	// fill collectionID, partitionID... for requests before v2.4.0
	toLoadDataPaths := it.req.GetDataPaths()
	if len(toLoadDataPaths) == 0 {
		return merr.WrapErrParameterInvalidMsg("data insert path must be not empty")
	}
	data, err := it.cm.Read(ctx, toLoadDataPaths[0])
	if err != nil {
		return err
	}

	var insertCodec storage.InsertCodec
	collectionID, partitionID, segmentID, insertData, err := insertCodec.DeserializeAll([]*storage.Blob{{Key: toLoadDataPaths[0], Value: data}})
	if err != nil {
		return err
	}
	if len(insertData.Data) != 1 {
		return merr.WrapErrParameterInvalidMsg("we expect only one field in deserialized insert data")
	}

	it.req.CollectionID = collectionID
	it.req.PartitionID = partitionID
	it.req.SegmentID = segmentID
	if it.req.GetField().GetDataType() == schemapb.DataType_None || it.req.GetField().GetFieldID() == 0 {
		for fID, value := range insertData.Data {
			it.req.Field.DataType = value.GetDataType()
			it.req.Field.FieldID = fID
			break
		}
	}

	return nil
}
