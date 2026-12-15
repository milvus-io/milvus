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

package loadresource

import (
	"context"
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SegmentResourceUsage struct {
	MemoryBytes    uint64
	DiskBytes      uint64
	MmapFieldCount int
}

type SegmentFinalEstimateOptions struct {
	MmapVectorField                    bool
	MmapScalarField                    bool
	MmapJSONStats                      bool
	DeltaDataExpansionFactor           float64
	JSONKeyStatsExpansionFactor        float64
	TextIndexExpansionFactor           float64
	TieredEvictionEnabled              bool
	TieredEvictableMemoryCacheRatio    float64
	TieredEvictableDiskCacheRatio      float64
	PreferFieldDataWhenIndexHasRawData bool
}

func DefaultSegmentFinalEstimateOptions() SegmentFinalEstimateOptions {
	queryNodeCfg := &paramtable.Get().QueryNodeCfg
	return SegmentFinalEstimateOptions{
		MmapVectorField:                    queryNodeCfg.MmapVectorField.GetAsBool(),
		MmapScalarField:                    queryNodeCfg.MmapScalarField.GetAsBool(),
		MmapJSONStats:                      queryNodeCfg.MmapJSONStats.GetAsBool(),
		DeltaDataExpansionFactor:           queryNodeCfg.DeltaDataExpansionRate.GetAsFloat(),
		JSONKeyStatsExpansionFactor:        queryNodeCfg.JSONKeyStatsExpansionFactor.GetAsFloat(),
		TextIndexExpansionFactor:           queryNodeCfg.TextIndexExpansionFactor.GetAsFloat(),
		TieredEvictionEnabled:              queryNodeCfg.TieredEvictionEnabled.GetAsBool(),
		TieredEvictableMemoryCacheRatio:    queryNodeCfg.TieredEvictableMemoryCacheRatio.GetAsFloat(),
		TieredEvictableDiskCacheRatio:      queryNodeCfg.TieredEvictableDiskCacheRatio.GetAsFloat(),
		PreferFieldDataWhenIndexHasRawData: queryNodeCfg.PreferFieldDataWhenIndexHasRawData.GetAsBool(),
	}
}

type SegmentLoadingEstimateOptions struct {
	MmapVectorField                    bool
	MmapScalarField                    bool
	DeltaDataExpansionFactor           float64
	JSONKeyStatsExpansionFactor        float64
	TextIndexExpansionFactor           float64
	TieredEvictionEnabled              bool
	PreferFieldDataWhenIndexHasRawData bool
	TempSegmentIndexFactor             float64
	StringJSONMemoryFactor             float64
	ExternalRawDataFactor              float64
}

func DefaultSegmentLoadingEstimateOptions() SegmentLoadingEstimateOptions {
	queryNodeCfg := &paramtable.Get().QueryNodeCfg
	return SegmentLoadingEstimateOptions{
		MmapVectorField:                    queryNodeCfg.MmapVectorField.GetAsBool(),
		MmapScalarField:                    queryNodeCfg.MmapScalarField.GetAsBool(),
		DeltaDataExpansionFactor:           queryNodeCfg.DeltaDataExpansionRate.GetAsFloat(),
		JSONKeyStatsExpansionFactor:        queryNodeCfg.JSONKeyStatsExpansionFactor.GetAsFloat(),
		TextIndexExpansionFactor:           queryNodeCfg.TextIndexExpansionFactor.GetAsFloat(),
		TieredEvictionEnabled:              queryNodeCfg.TieredEvictionEnabled.GetAsBool(),
		PreferFieldDataWhenIndexHasRawData: queryNodeCfg.PreferFieldDataWhenIndexHasRawData.GetAsBool(),
		TempSegmentIndexFactor:             queryNodeCfg.InterimIndexMemExpandRate.GetAsFloat(),
		StringJSONMemoryFactor:             queryNodeCfg.StringJSONMemoryFactor.GetAsFloat(),
		ExternalRawDataFactor:              queryNodeCfg.ExternalCollectionRawDataFactor.GetAsFloat(),
	}
}

func estimateTantivyValidityBitmapBytes(numRows int64) uint64 {
	if numRows <= 0 {
		return 0
	}

	// TextIndexStats does not carry the null count, so reserve the full
	// word-aligned bitmap conservatively. All-valid indexes charge zero actual
	// bitmap bytes after loading.
	const (
		bitsPerWord  = uint64(64)
		bytesPerWord = uint64(8)
	)
	words := (uint64(numRows)-1)/bitsPerWord + 1
	return words * bytesPerWord
}

func manifestEstimateStats(schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) *datapb.Statistics {
	if len(info.GetBinlogPaths()) > 0 || info.GetStorageVersion() != storage.StorageV3 ||
		info.GetManifestPath() == "" || typeutil.IsExternalCollection(schema) || info.GetStats().GetLoadResource() == nil {
		return nil
	}
	return info.GetStats()
}

// ResolveSegmentEstimateFields adapts internal V3 descriptors to pathless field binlogs.
func ResolveSegmentEstimateFields(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo) []*datapb.FieldBinlog {
	stats := manifestEstimateStats(schema, loadInfo)
	if stats == nil {
		return loadInfo.GetBinlogPaths()
	}
	groups := stats.GetLoadResource().GetColumnGroups()
	binlogs := make([]*datapb.FieldBinlog, 0, len(groups))
	for _, group := range groups {
		binlogs = append(binlogs, &datapb.FieldBinlog{
			FieldID:     group.GetGroupId(),
			ChildFields: append([]int64(nil), group.GetFieldIds()...),
			Binlogs: []*datapb.Binlog{{
				EntriesNum: loadInfo.GetNumOfRows(),
				MemorySize: group.GetMemorySize(),
			}},
		})
	}

	return binlogs
}

// ResolveSegmentEstimateDeltaLogs avoids building column groups for delta-only estimates.
func ResolveSegmentEstimateDeltaLogs(schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) []*datapb.FieldBinlog {
	stats := manifestEstimateStats(schema, info)
	if stats == nil {
		return info.GetDeltalogs()
	}
	if size := stats.GetDeltaBinlogSize(); size > 0 {
		return []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: size}}}}
	}
	return nil
}

func hasIndexArtifact(info *querypb.FieldIndexInfo) bool {
	if info != nil && info.HasArtifact != nil {
		return info.GetHasArtifact()
	}
	return len(info.GetIndexFilePaths()) > 0
}

// EstimateBytesPerRow resolves external sampled row sizes before native metadata
// is captured. Keep the supplied value when no row-size sample is available.
func EstimateBytesPerRow(schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) int64 {
	if !typeutil.IsExternalCollection(schema) || info.GetNumOfRows() <= 0 || len(info.GetBinlogPaths()) == 0 {
		return info.GetEstimatedBytesPerRow()
	}
	var bytes uint64
	for _, group := range info.GetBinlogPaths() {
		bytes = addPreparedLoadBytes(bytes, loadingFieldBinlogMemorySize(group))
	}
	return int64(min(bytes/uint64(info.GetNumOfRows()), uint64(math.MaxInt64)))
}

func EstimateSegmentFinalResource(ctx context.Context, schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, options SegmentFinalEstimateOptions, runner Runner) (SegmentResourceUsage, error) {
	options = options.normalized()
	core, err := estimateCoreResources(ctx, []*schemapb.CollectionSchema{schema}, []*querypb.SegmentLoadInfo{loadInfo}, options.MmapVectorField, options.MmapScalarField, options.PreferFieldDataWhenIndexHasRawData, runner)
	if err != nil {
		return SegmentResourceUsage{}, err
	}
	estimate := core.GetSegments()[0]
	inevictable := SegmentResourceUsage{MemoryBytes: estimate.GetTimestampMemoryBytes()}
	evictable := SegmentResourceUsage{MemoryBytes: estimate.GetFinalMemoryBytes(), DiskBytes: estimate.GetFinalDiskBytes()}
	deltalogs := ResolveSegmentEstimateDeltaLogs(schema, loadInfo)
	for _, fieldBinlog := range loadInfo.GetStatslogs() {
		inevictable.MemoryBytes += uint64(fieldBinlogMemorySize(fieldBinlog))
	}
	for _, fieldBinlog := range deltalogs {
		expansionFactor := float64(1)
		memSize := fieldBinlogMemorySize(fieldBinlog)
		if memSize == fieldBinlogDiskSize(fieldBinlog) {
			expansionFactor = options.DeltaDataExpansionFactor
		}
		inevictable.MemoryBytes += uint64(float64(memSize) * expansionFactor)
	}
	for _, stats := range loadInfo.GetJsonKeyStatsLogs() {
		size := uint64(math.Ceil(float64(stats.GetMemorySize()) * options.JSONKeyStatsExpansionFactor))
		if options.MmapJSONStats {
			evictable.DiskBytes += size
		} else {
			evictable.MemoryBytes += size
		}
	}
	validityBitmapBytes := estimateTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	for _, stats := range loadInfo.GetTextStatsLogs() {
		indexFileBytes := uint64(math.Ceil(float64(stats.GetMemorySize()) * options.TextIndexExpansionFactor))
		evictable.MemoryBytes += validityBitmapBytes
		if options.MmapScalarField {
			evictable.DiskBytes += indexFileBytes
		} else {
			evictable.MemoryBytes += indexFileBytes
		}
	}
	return SegmentResourceUsage{
		MemoryBytes: inevictable.MemoryBytes + applyTieredRatio(evictable.MemoryBytes, options.TieredEvictionEnabled, options.TieredEvictableMemoryCacheRatio),
		DiskBytes:   inevictable.DiskBytes + applyTieredRatio(evictable.DiskBytes, options.TieredEvictionEnabled, options.TieredEvictableDiskCacheRatio),
	}, nil
}

// EstimateAncillaryLoadingResource counts PK stats for a new base and delta logs for each prepare.
//
// A nil pkPeak skips PK loading. An eager load with an unknown peak uses explicit PK logs.
// For each plan, EstimateLoadDiffResources in SegmentResourceEstimator.cpp
// estimates the native actions. PreparedNativeLoadingResource applies tiered
// eviction and the interim index expansion factor. The loader adds GPU
// requirements in admitNativePlan. The pacer checks GPU capacity and caps
// shared overhead across concurrent admissions.
func EstimateAncillaryLoadingResource(schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo, pkPeak *uint64) SegmentResourceUsage {
	return estimateAncillaryLoadingResource(schema, info, pkPeak, DefaultSegmentLoadingEstimateOptions())
}

func estimateAncillaryLoadingResource(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, pkPeak *uint64, options SegmentLoadingEstimateOptions) SegmentResourceUsage {
	var usage SegmentResourceUsage
	// The resolver may report the same PK stats as the explicit logs, or
	// supply their only estimate from the manifest.
	var pkBytes uint64
	pk, _ := typeutil.GetPrimaryFieldSchema(schema)
	for _, fieldBinlog := range loadInfo.GetStatslogs() {
		size := loadingFieldBinlogMemorySize(fieldBinlog)
		if pk != nil && pk.GetFieldID() == fieldBinlog.GetFieldID() {
			pkBytes = addPreparedLoadBytes(pkBytes, size)
		} else {
			usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, size)
		}
	}
	if pkPeak != nil {
		usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, max(*pkPeak, pkBytes))
	}
	usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, EstimateDeltaLoadingBytes(schema, loadInfo, options))
	return usage
}

// EstimateDeltaLoadingBytes excludes PK stats already held by a reusable base.
func EstimateDeltaLoadingBytes(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, options SegmentLoadingEstimateOptions) uint64 {
	deltalogs := ResolveSegmentEstimateDeltaLogs(schema, loadInfo)
	var total uint64
	for _, fieldBinlog := range deltalogs {
		expansionFactor := float64(2) // Go and C++ delete buffers coexist.
		memSize := loadingFieldBinlogMemorySize(fieldBinlog)
		if memSize == loadingFieldBinlogDiskSize(fieldBinlog) {
			expansionFactor = options.DeltaDataExpansionFactor
		}
		total = addPreparedLoadBytes(total, scaleLoadBytes(float64(memSize), expansionFactor))
	}
	return total
}

// PreparedNativeLoadingResource always includes timestamps. With tiered
// eviction, only struct offsets and local text writer scratch are added.
// Otherwise added and privateOverhead already include these costs.
func PreparedNativeLoadingResource(added, privateOverhead LoadResource, timestamp, interim, nonEvictableMemory uint64, mmapCount int, options SegmentLoadingEstimateOptions) SegmentResourceUsage {
	usage := SegmentResourceUsage{MemoryBytes: timestamp, MmapFieldCount: mmapCount}
	if options.TieredEvictionEnabled {
		// The cache does not own struct offsets or the local text writer.
		usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, nonEvictableMemory)
		return usage
	}
	usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, addPreparedLoadBytes(added.MemorySize, privateOverhead.MemorySize))
	usage.DiskBytes = addPreparedLoadBytes(added.DiskSize, privateOverhead.DiskSize)
	// The native plan has already selected interim builds using its captured policy.
	usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, scaleLoadBytes(float64(interim), options.TempSegmentIndexFactor))
	return usage
}

func (options SegmentFinalEstimateOptions) normalized() SegmentFinalEstimateOptions {
	if options.DeltaDataExpansionFactor <= 0 {
		options.DeltaDataExpansionFactor = 1
	}
	if options.JSONKeyStatsExpansionFactor <= 0 {
		options.JSONKeyStatsExpansionFactor = 1
	}
	if options.TextIndexExpansionFactor <= 0 {
		options.TextIndexExpansionFactor = 1
	}
	if options.TieredEvictableMemoryCacheRatio < 0 || options.TieredEvictableMemoryCacheRatio > 1 {
		options.TieredEvictableMemoryCacheRatio = 1
	}
	if options.TieredEvictableDiskCacheRatio < 0 || options.TieredEvictableDiskCacheRatio > 1 {
		options.TieredEvictableDiskCacheRatio = 1
	}
	return options
}

func fieldBinlogMemorySize(fieldBinlog *datapb.FieldBinlog) int64 {
	fieldSize := int64(0)
	for _, binlog := range fieldBinlog.GetBinlogs() {
		if binlog.GetMemorySize() > 0 {
			fieldSize += binlog.GetMemorySize()
			continue
		}
		fieldSize += binlog.GetLogSize()
	}
	return fieldSize
}

func loadingFieldBinlogMemorySize(fieldBinlog *datapb.FieldBinlog) uint64 {
	var size uint64
	for _, binlog := range fieldBinlog.GetBinlogs() {
		size = addPreparedLoadBytes(size, uint64(binlog.GetMemorySize()))
	}
	return size
}

func fieldBinlogDiskSize(fieldBinlog *datapb.FieldBinlog) int64 {
	fieldSize := int64(0)
	for _, binlog := range fieldBinlog.GetBinlogs() {
		fieldSize += binlog.GetLogSize()
	}
	return fieldSize
}

func loadingFieldBinlogDiskSize(fieldBinlog *datapb.FieldBinlog) uint64 {
	var size uint64
	for _, binlog := range fieldBinlog.GetBinlogs() {
		size = addPreparedLoadBytes(size, uint64(binlog.GetLogSize()))
	}
	return size
}

func applyTieredRatio(value uint64, enabled bool, ratio float64) uint64 {
	if !enabled {
		return value
	}
	return uint64(math.Ceil(float64(value) * ratio))
}

func addPreparedLoadBytes(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

// Saturate before converting: an out-of-range float-to-uint conversion can wrap.
func scaleLoadBytes(bytes, factor float64) uint64 {
	size := bytes * factor
	if math.IsNaN(size) || size < 0 || size >= float64(math.MaxUint64) {
		return math.MaxUint64
	}
	return uint64(size)
}
