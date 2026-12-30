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
	"math"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	defaultClusterAnalyzeSampleRatio         = 0.10
	defaultClusterAnalyzeTrainSizeLimitBytes = int64(4096) << 20
)

// ResolveClusterAnalyzeSampleRatio returns the target field sampling ratio (default 10%).
func ResolveClusterAnalyzeSampleRatio(req *workerpb.AnalyzeRequest) float64 {
	r := req.GetTrainSampleRatio()
	if r <= 0 || r > 1 || math.IsNaN(r) || math.IsInf(r, 0) {
		r = paramtable.Get().DataCoordCfg.ClusterIndexVectorTrainSampleRatio.GetAsFloat()
	}
	if r <= 0 || r > 1 || math.IsNaN(r) || math.IsInf(r, 0) {
		r = defaultClusterAnalyzeSampleRatio
	}
	return r
}

// ResolveClusterTrainSizeLimitBytes returns the fixed sampled training byte ceiling
// configured by dataCoord.clusterIndex.clusterTrainSizeLimit (in MB, default 4096 MB).
func ResolveClusterTrainSizeLimitBytes() int64 {
	mb := paramtable.Get().DataCoordCfg.ClusterIndexClusterTrainSizeLimit.GetAsFloat()
	if mb <= 0 || math.IsNaN(mb) || math.IsInf(mb, 0) {
		return defaultClusterAnalyzeTrainSizeLimitBytes
	}
	bytes := mb * float64(1<<20)
	if bytes >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return max(int64(1), int64(bytes))
}

// ClusterAnalyzeSampleBytes computes actualSample = min(trainSizeLimitBytes, ceil(fieldBytes * sampleRatio)).
func ClusterAnalyzeSampleBytes(fieldBytes int64, sampleRatio float64, trainSizeLimitBytes int64) int64 {
	if fieldBytes <= 0 {
		return 0
	}
	if sampleRatio <= 0 || sampleRatio > 1 || math.IsNaN(sampleRatio) || math.IsInf(sampleRatio, 0) {
		sampleRatio = defaultClusterAnalyzeSampleRatio
	}
	if trainSizeLimitBytes <= 0 {
		trainSizeLimitBytes = ResolveClusterTrainSizeLimitBytes()
	}
	ratioBytes := max(int64(1), min(fieldBytes, int64(math.Ceil(float64(fieldBytes)*sampleRatio))))
	return min(ratioBytes, trainSizeLimitBytes)
}

func estimateClusterAnalyzeFieldBytes(req *workerpb.AnalyzeRequest) int64 {
	if req == nil {
		return 0
	}
	if clusterutil.IsVectorClusterDataType(req.GetFieldType()) {
		var totalRows int64
		for _, st := range req.GetSegmentStats() {
			if n := st.GetNumRows(); n > 0 {
				if totalRows > math.MaxInt64-n {
					totalRows = math.MaxInt64
					break
				}
				totalRows += n
			}
		}
		elemSize := int64(typeutil.VectorTypeSize(req.GetFieldType()))
		dim := max(req.GetDim(), 0)
		if totalRows <= 0 || dim <= 0 || elemSize <= 0 {
			return 0
		}
		if dim > math.MaxInt64/elemSize {
			return math.MaxInt64
		}
		rowBytes := dim * elemSize
		if totalRows > math.MaxInt64/rowBytes {
			return math.MaxInt64
		}
		return totalRows * rowBytes
	}
	fieldID := req.GetFieldID()
	var total int64
	for _, seg := range req.GetSegments() {
		if fl := seg.GetFieldLogicalSizes().GetFields()[fieldID]; fl != nil {
			b := int64(min(fl.GetPayloadBytes()+fl.GetValidityBits()/8, uint64(math.MaxInt64)))
			if total > math.MaxInt64-b {
				return math.MaxInt64
			}
			total += b
			continue
		}
		for _, fb := range seg.GetFieldBinlogs() {
			if fb.GetFieldID() != fieldID {
				continue
			}
			for _, bl := range fb.GetBinlogs() {
				sz := max(bl.GetMemorySize(), bl.GetLogSize())
				if sz > 0 {
					if total > math.MaxInt64-sz {
						return math.MaxInt64
					}
					total += sz
				}
			}
		}
	}
	return total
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
	var totalRows int64

	segByID := make(map[int64]*datapb.CompactionSegmentBinlogs, len(req.GetSegments()))
	for _, seg := range req.GetSegments() {
		if seg != nil {
			segByID[seg.GetSegmentID()] = seg
		}
	}
	var packedSegIDs []int64
	rootPath := req.GetStorageConfig().GetRootPath()

	for segID, stats := range req.GetSegmentStats() {
		numRowsMap[segID] = stats.GetNumRows()
		totalRows += stats.GetNumRows()

		if manifest := stats.GetManifestPath(); manifest != "" {
			manifestPathsMap[segID] = manifest
			continue
		}
		if seg := segByID[segID]; seg != nil && seg.GetStorageVersion() == storage.StorageV2 {
			packedSegIDs = append(packedSegIDs, segID)
			var packedFiles []string
			for _, fb := range seg.GetFieldBinlogs() {
				if fb.GetFieldID() != req.GetFieldID() && !slices.Contains(fb.GetChildFields(), req.GetFieldID()) {
					continue
				}
				for _, b := range fb.GetBinlogs() {
					p := b.GetLogPath()
					if p == "" && b.GetLogID() > 0 {
						p = metautil.BuildInsertLogPath(
							rootPath, req.GetCollectionID(), req.GetPartitionID(), segID, fb.GetFieldID(), b.GetLogID(),
						)
					}
					if p != "" {
						packedFiles = append(packedFiles, p)
					}
				}
				break
			}
			segmentInsertFilesMap[segID] = &clusteringpb.InsertFiles{InsertFiles: packedFiles}
			continue
		}
		insertFiles := make([]string, 0, len(stats.GetLogIDs()))
		for _, id := range stats.GetLogIDs() {
			path := metautil.BuildInsertLogPath(
				rootPath, req.GetCollectionID(), req.GetPartitionID(), segID, req.GetFieldID(), id,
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
		ReadBatchCount:  taskcost.ReadBatchCount(),
		MinTaskMemory:   taskcost.MinTaskMemory(),
		ClusterID:       req.GetClusterID(),
		BuildID:         req.GetTaskID(),
		CollectionID:    req.GetCollectionID(),
		PartitionID:     req.GetPartitionID(),
		Version:         req.GetVersion(),
		Dim:             req.GetDim(),
		StorageConfig:   storageConfig,
		NumClusters:     req.GetNumClusters(),
		NumRows:         numRowsMap,
		InsertFiles:     segmentInsertFilesMap,
		FieldSchema:     field,
		ManifestPaths:   manifestPathsMap,
		MinClusterRatio: req.GetMinClusterSizeRatio(),
		MaxClusterRatio: req.GetMaxClusterSizeRatio(),
		MaxClusterSize:  req.GetMaxClusterSize(),
	}

	// Legacy ClusteringCompaction Analyze path (CandidateSnapshot == nil).
	if req.GetCandidateSnapshot() == nil {
		trainSize := int64(float64(hardware.GetFreeMemoryCount()) * req.GetMaxTrainSizeRatio())
		if trainSize <= 0 {
			trainSize = max(1, min(paramtable.Get().DataCoordCfg.ClusterIndexClusterTrainSizeLimit.GetAsInt64()*1024*1024, totalRows*req.GetDim()*4))
		}
		info.TrainSize = trainSize
		return info
	}

	// Cluster Index V=1 single-CGO KmeansClustering initialization path.
	cfg := &paramtable.Get().DataCoordCfg
	clusterParams := maps.Clone(cfg.GetClusterAnalyzeParams())
	if clusterParams == nil {
		clusterParams = make(map[string]string)
	}
	for k, v := range cfg.GetClusterCompactionPlanParams() {
		clusterParams[k] = v
	}
	delete(clusterParams, "max_groups")
	delete(clusterParams, "__storage_v2_segments")
	if len(packedSegIDs) > 0 {
		slices.Sort(packedSegIDs)
		parts := make([]string, len(packedSegIDs))
		for i, id := range packedSegIDs {
			parts[i] = strconv.FormatInt(id, 10)
		}
		clusterParams["__storage_v2_segments"] = strings.Join(parts, ",")
	}

	baseSampleRatio := ResolveClusterAnalyzeSampleRatio(req)
	limitBytes := ResolveClusterTrainSizeLimitBytes()
	fieldBytes := estimateClusterAnalyzeFieldBytes(req)
	sampledBytes := ClusterAnalyzeSampleBytes(fieldBytes, baseSampleRatio, limitBytes)
	effectiveSampleRatio := baseSampleRatio
	if fieldBytes > 0 && sampledBytes > 0 && sampledBytes < fieldBytes {
		effectiveSampleRatio = min(baseSampleRatio, min(1.0, max(float64(sampledBytes)/float64(fieldBytes), math.SmallestNonzeroFloat64)))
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

	clusterType := strings.TrimSpace(req.GetClusterType())
	if clusterType == "" {
		clusterType = "KMEANS"
	}
	info.MetricType = req.GetMetricType()
	info.ClusterType = clusterType
	info.ClusterParams = clusterParams
	info.TrainSampleRatio = effectiveSampleRatio
	info.TrainSize = limitBytes
	info.CompactionMaxRows = targetMaxRows
	info.MaxNormalGroups = int32(normalCap)
	return info
}
