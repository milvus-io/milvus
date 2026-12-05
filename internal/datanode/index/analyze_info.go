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

	for segID, stats := range req.GetSegmentStats() {
		numRowsMap[segID] = stats.GetNumRows()

		if manifest := stats.GetManifestPath(); manifest != "" {
			// StorageV3: forward the manifest string; C++ resolves files via loon.
			manifestPathsMap[segID] = manifest
			continue
		}

		if packed := stats.GetPackedLog(); packed != nil {
			if packedFiles == nil {
				packedFiles = make(map[int64]*clusteringpb.InsertFiles)
			}
			files := &clusteringpb.InsertFiles{}
			for _, id := range packed.GetLogIds() {
				files.InsertFiles = append(files.InsertFiles, metautil.BuildInsertLogPath(req.GetStorageConfig().GetRootPath(), req.GetCollectionID(), req.GetPartitionID(), segID, packed.GetGroupId(), id))
			}
			packedFiles[segID] = files
			continue
		}
		// V1: reconstruct insert-log paths from logIDs.
		insertFiles := make([]string, 0, len(stats.GetLogIDs()))
		for _, id := range stats.GetLogIDs() {
			path := metautil.BuildInsertLogPath(req.GetStorageConfig().GetRootPath(),
				req.GetCollectionID(), req.GetPartitionID(), segID, req.GetFieldID(), id)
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
		}
	}

	var clusterType string
	var clusterParams map[string]string
	var maxTrainBytes int64
	if req.GetMode() != clusteringpb.AnalyzeMode_AnalyzeModeUnspecified {
		cfg := &paramtable.Get().KnowhereConfig
		clusterType = cfg.ClusterType.GetValue()
		clusterParams = maps.Clone(cfg.GetAnalyzeParams())
	}
	var trainSampleRatio float64
	if req.GetMode() == clusteringpb.AnalyzeMode_TrainAndAssign {
		ratio := req.GetMaxTrainSizeRatio()
		if ratio <= 0 {
			ratio = paramtable.Get().DataCoordCfg.ClusteringCompactionMaxTrainSizeRatio.GetAsFloat()
		}
		if ratio > 0 {
			maxTrainBytes = int64(float64(hardware.GetMemoryCount()) * ratio)
		}
		trainSampleRatio = req.GetTrainSampleRatio()
		if trainSampleRatio <= 0 {
			trainSampleRatio = paramtable.Get().DataCoordCfg.ClusterIndexTrainSampleRatio.GetAsFloat()
		}
	}

	return &clusteringpb.AnalyzeInfo{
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
		Mode:              req.GetMode(),
		MetricType:        req.GetMetricType(),
		ClusterType:       clusterType,
		ClusterParams:     clusterParams,
		PackedInsertFiles: packedFiles,
		MaxTrainBytes:     maxTrainBytes,
		TrainSampleRatio:  trainSampleRatio,
	}
}
