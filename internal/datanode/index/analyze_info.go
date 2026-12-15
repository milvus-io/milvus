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
	"maps"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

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
		TalonEnabledStages:          req.GetStorageConfig().GetTalonEnabledStages(),
		TalonSmallReadThreshold:     req.GetStorageConfig().GetTalonSmallReadThreshold(),
		TalonCoordinator:            req.GetStorageConfig().GetTalonCoordinator(),
		TalonNamespace:              req.GetStorageConfig().GetTalonNamespace(),
		TalonBlockSize:              req.GetStorageConfig().GetTalonBlockSize(),
		TalonMaxIdlePerAddr:         req.GetStorageConfig().GetTalonMaxIdlePerAddr(),
		TalonEnableForExternalTable: req.GetStorageConfig().GetTalonEnableForExternalTable(),
	}

	n := len(req.GetSegmentStats())
	numRowsMap := make(map[int64]int64, n)
	segmentInsertFilesMap := make(map[int64]*clusteringpb.InsertFiles, n)
	manifestPathsMap := make(map[int64]string, n)
	var packedFiles map[int64]*clusteringpb.InsertFiles
	var totalRows int64

	for segID, stats := range req.GetSegmentStats() {
		numRowsMap[segID] = stats.GetNumRows()
		totalRows += stats.GetNumRows()

		if manifest := stats.GetManifestPath(); manifest != "" {
			manifestPathsMap[segID] = manifest
			continue
		}
		if packed := stats.GetPackedLog(); packed != nil {
			if packedFiles == nil {
				packedFiles = make(map[int64]*clusteringpb.InsertFiles)
			}
			files := &clusteringpb.InsertFiles{}
			for _, id := range packed.GetLogIds() {
				files.InsertFiles = append(files.InsertFiles, metautil.BuildInsertLogPath(
					req.GetStorageConfig().GetRootPath(), req.GetCollectionID(), req.GetPartitionID(), segID, packed.GetGroupId(), id,
				))
			}
			packedFiles[segID] = files
			continue
		}
		insertFiles := make([]string, 0, len(stats.GetLogIDs()))
		for _, id := range stats.GetLogIDs() {
			path := metautil.BuildInsertLogPath(
				req.GetStorageConfig().GetRootPath(), req.GetCollectionID(), req.GetPartitionID(), segID, req.GetFieldID(), id,
			)
			insertFiles = append(insertFiles, path)
		}
		segmentInsertFilesMap[segID] = &clusteringpb.InsertFiles{InsertFiles: insertFiles}
	}

	field := req.GetField()
	if field == nil || field.GetDataType() == schemapb.DataType_None {
		field = &schemapb.FieldSchema{
			FieldID:  req.GetFieldID(),
			Name:     req.GetFieldName(),
			DataType: req.GetFieldType(),
			Nullable: req.GetFieldNullable(),
		}
	} else if req.GetFieldNullable() && !field.GetNullable() {
		cloned := proto.Clone(field).(*schemapb.FieldSchema)
		cloned.Nullable = true
		field = cloned
	}

	info := &clusteringpb.AnalyzeInfo{
		ClusterID:         req.GetClusterID(),
		BuildID:           req.GetTaskID(),
		CollectionID:      req.GetCollectionID(),
		PartitionID:       req.GetPartitionID(),
		Version:           req.GetVersion(),
		Dim:               req.GetDim(),
		StorageConfig:     storageConfig,
		NumClusters:       req.GetNumClusters(),
		NumRows:           numRowsMap,
		InsertFiles:       segmentInsertFilesMap,
		FieldSchema:       field,
		ManifestPaths:     manifestPathsMap,
		PackedInsertFiles: packedFiles,
		MinClusterRatio:   req.GetMinClusterSizeRatio(),
		MaxClusterRatio:   req.GetMaxClusterSizeRatio(),
		MaxClusterSize:    req.GetMaxClusterSize(),
	}

	// Legacy ClusteringCompaction Analyze path (CandidateSnapshot == nil).
	if req.GetCandidateSnapshot() == nil {
		trainSize := int64(float64(hardware.GetFreeMemoryCount()) * req.GetMaxTrainSizeRatio())
		if trainSize <= 0 {
			trainSize = max(1, totalRows*req.GetDim()*4)
		}
		info.TrainSize = trainSize
		return info
	}

	// Cluster Index V=1 single-CGO KmeansClustering initialization path.
	cfg := &paramtable.Get().KnowhereConfig
	clusterParams := maps.Clone(cfg.GetAnalyzeParams())
	if clusterParams == nil {
		clusterParams = make(map[string]string)
	}
	for k, v := range cfg.GetCompactionPlanParams() {
		clusterParams[k] = v
	}
	delete(clusterParams, "max_groups")

	trainSampleRatio := req.GetTrainSampleRatio()
	if trainSampleRatio <= 0 {
		trainSampleRatio = paramtable.Get().DataCoordCfg.ClusterIndexVectorTrainSampleRatio.GetAsFloat()
	}
	maxActive := resolveMaxActiveGroupCap(req.GetMaxActiveGroups())
	normalCap := maxActive
	if field.GetNullable() && normalCap > 1 {
		normalCap--
	}
	targetMaxRows := max(int64(1), req.GetMaxSegmentRows())
	if req.GetPreferSegmentRows() > 0 && req.GetMaxSegmentRows() <= 0 {
		targetMaxRows = req.GetPreferSegmentRows()
	}
	freeBudget := int64(float64(hardware.GetFreeMemoryCount()) * 0.80)

	info.MetricType = req.GetMetricType()
	info.ClusterType = cfg.ClusterType.GetValue()
	info.ClusterParams = clusterParams
	info.TrainSampleRatio = trainSampleRatio
	info.TrainSize = freeBudget
	info.CompactionMaxRows = targetMaxRows
	info.MaxNormalGroups = int32(normalCap)
	return info
}
