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
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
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
	if info.GetStorageVersion() != storage.StorageV3 ||
		info.GetManifestPath() == "" || typeutil.IsExternalCollection(schema) {
		return nil
	}
	return info.GetStats()
}

// ResolveSegmentEstimateFields adapts internal V3 descriptors to pathless field binlogs.
func ResolveSegmentEstimateFields(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo) []*datapb.FieldBinlog {
	stats := manifestEstimateStats(schema, loadInfo)
	if len(loadInfo.GetBinlogPaths()) > 0 || stats.GetLoadResource() == nil {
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

func artifactBytes(memory, encoded int64, expansion float64, mmap bool) uint64 {
	if memory == 0 {
		memory = encoded
	}
	size := clampLoadBytes(math.Ceil(float64(memory) * expansion))
	if mmap && encoded > 0 {
		return max(size, uint64(encoded))
	}
	return size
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
	inevictable.MemoryBytes = addPreparedLoadBytes(inevictable.MemoryBytes, estimateDeltaBytes(schema, loadInfo, options.DeltaDataExpansionFactor, 1, 0))
	for _, fieldBinlog := range loadInfo.GetStatslogs() {
		inevictable.MemoryBytes = addPreparedLoadBytes(inevictable.MemoryBytes, uint64(fieldBinlogMemorySize(fieldBinlog)))
	}
	for _, stats := range loadInfo.GetJsonKeyStatsLogs() {
		size := artifactBytes(stats.GetMemorySize(), stats.GetLogSize(), options.JSONKeyStatsExpansionFactor, options.MmapJSONStats)
		if options.MmapJSONStats {
			evictable.DiskBytes = addPreparedLoadBytes(evictable.DiskBytes, size)
		} else {
			evictable.MemoryBytes = addPreparedLoadBytes(evictable.MemoryBytes, size)
		}
	}
	validityBitmapBytes := estimateTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	textStats := loadInfo.GetTextStatsLogs()
	// Match SealedFieldLayout.MmapEnabled: field overrides collection, then
	// fall back to the scalar-field default for text indexes.
	var textMmap map[int64]bool
	defaultMmap := options.MmapScalarField
	if len(textStats) != 0 {
		// Segcore accepts only case-insensitive "true", unlike strconv.ParseBool.
		if value, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(common.MmapEnabledKey, schema.GetProperties()); ok {
			defaultMmap = strings.EqualFold(value, "true")
		}
		for _, field := range typeutil.GetAllFieldSchemas(schema) {
			if _, exists := textStats[field.GetFieldID()]; !exists {
				continue
			}
			if value, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(common.MmapEnabledKey, field.GetTypeParams()); ok {
				if textMmap == nil {
					textMmap = make(map[int64]bool, len(textStats))
				}
				textMmap[field.GetFieldID()] = strings.EqualFold(value, "true")
			}
		}
	}
	for id, stats := range textStats {
		mmap, ok := textMmap[id]
		if !ok {
			mmap = defaultMmap
		}
		indexFileBytes := artifactBytes(stats.GetMemorySize(), stats.GetLogSize(), options.TextIndexExpansionFactor, mmap)
		evictable.MemoryBytes = addPreparedLoadBytes(evictable.MemoryBytes, validityBitmapBytes)
		if mmap {
			evictable.DiskBytes = addPreparedLoadBytes(evictable.DiskBytes, indexFileBytes)
		} else {
			evictable.MemoryBytes = addPreparedLoadBytes(evictable.MemoryBytes, indexFileBytes)
		}
	}
	return SegmentResourceUsage{
		MemoryBytes: addPreparedLoadBytes(inevictable.MemoryBytes, applyTieredRatio(evictable.MemoryBytes, options.TieredEvictionEnabled, options.TieredEvictableMemoryCacheRatio)),
		DiskBytes:   addPreparedLoadBytes(inevictable.DiskBytes, applyTieredRatio(evictable.DiskBytes, options.TieredEvictionEnabled, options.TieredEvictableDiskCacheRatio)),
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
func EstimateAncillaryLoadingResource(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, pkPeak *uint64, deltaFactor float64) SegmentResourceUsage {
	var usage SegmentResourceUsage
	// The resolver may report the same PK stats as the explicit logs, or
	// supply their only estimate from the manifest.
	var pkBytes uint64
	pk, _ := typeutil.GetPrimaryFieldSchema(schema)
	for _, fieldBinlog := range loadInfo.GetStatslogs() {
		if pk == nil || pk.GetFieldID() != fieldBinlog.GetFieldID() {
			usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, loadingFieldBinlogMemorySize(fieldBinlog))
			continue
		}
		if pkPeak == nil {
			continue
		}
		// The download and decoded bloom filter coexist. Older files may
		// report only one size, so use it for both buffers in that case.
		for _, log := range fieldBinlog.GetBinlogs() {
			encoded, decoded := uint64(log.GetLogSize()), uint64(log.GetMemorySize())
			if encoded == 0 {
				encoded = decoded
			}
			if decoded == 0 {
				decoded = encoded
			}
			pkBytes = addPreparedLoadBytes(pkBytes, addPreparedLoadBytes(encoded, decoded))
		}
	}
	if pkPeak != nil {
		usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, max(*pkPeak, pkBytes))
	}
	usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, EstimateDeltaLoadingBytes(schema, loadInfo, deltaFactor))
	return usage
}

// EstimateDeltaLoadingBytes excludes PK stats already held by a reusable base.
func EstimateDeltaLoadingBytes(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, deltaFactor float64) uint64 {
	// Go and C++ delete buffers coexist only during loading.
	return EstimateDeltaLoadingBytesSince(schema, loadInfo, deltaFactor, 0)
}

// DeltaLogPending matches the execution rule. Zero means the upper bound is unknown.
func DeltaLogPending(log *datapb.Binlog, watermark uint64) bool {
	return log.GetTimestampTo() == 0 || log.GetTimestampTo() >= watermark
}

// EstimateDeltaLoadingBytesSince filters explicit files only. A manifest
// aggregate has no per-file timestamps and must still cover the full manifest.
func EstimateDeltaLoadingBytesSince(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, deltaFactor float64, watermark uint64) uint64 {
	return estimateDeltaBytes(schema, loadInfo, deltaFactor, 2, watermark)
}

func estimateDeltaBytes(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, deltaFactor, decodedCopies float64, watermark uint64) uint64 {
	if deltaFactor <= 0 {
		deltaFactor = 1
	}
	var total, unsizedRows uint64
	for _, group := range loadInfo.GetDeltalogs() {
		for _, log := range group.GetBinlogs() {
			if !DeltaLogPending(log, watermark) {
				continue
			}
			size := log.GetMemorySize()
			if size == 0 && log.GetLogSize() == 0 && log.GetEntriesNum() > 0 {
				unsizedRows = addPreparedLoadBytes(unsizedRows, uint64(log.GetEntriesNum()))
				continue
			}
			factor := decodedCopies
			// Older files can omit the decoded size, even in a mixed group.
			if size == 0 || size == log.GetLogSize() {
				size = log.GetLogSize()
				factor = deltaFactor
			}
			total = addPreparedLoadBytes(total, scaleLoadBytes(float64(size), factor))
		}
	}
	if unsizedRows > 0 {
		// NewDeltaDataWithPkType preallocates a timestamp and a PK slot
		// per entry. String contents are unknown until the log is decoded.
		pk, _ := typeutil.GetPrimaryFieldSchema(schema)
		bytesPerRow := 8 + 8
		if pk.GetDataType() == schemapb.DataType_VarChar {
			bytesPerRow = 8 + 16
		}
		total = addPreparedLoadBytes(total, scaleLoadBytes(float64(unsizedRows), float64(bytesPerRow)*decodedCopies))
	}
	// A manifest aggregate sums decoded sizes only. Legacy logs without
	// MemorySize may be missing from it, so keep the larger estimate.
	if size := manifestEstimateStats(schema, loadInfo).GetDeltaBinlogSize(); size > 0 {
		total = max(total, scaleLoadBytes(float64(size), decodedCopies))
	}
	return total
}

// PreparedNativeLoadingResource always includes timestamps. With tiered
// eviction, retain only costs outside the cache, including eager default buffers.
// Otherwise added and privateOverhead already include these costs.
func PreparedNativeLoadingResource(added, privateOverhead LoadResource, timestamp, interim uint64, nonEvictable LoadResource, mmapCount int, options SegmentLoadingEstimateOptions) SegmentResourceUsage {
	usage := SegmentResourceUsage{MemoryBytes: timestamp, MmapFieldCount: mmapCount}
	if options.TieredEvictionEnabled {
		usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, nonEvictable.MemorySize)
		usage.DiskBytes = nonEvictable.DiskSize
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

func applyTieredRatio(value uint64, enabled bool, ratio float64) uint64 {
	if !enabled {
		return value
	}
	return clampLoadBytes(math.Ceil(float64(value) * ratio))
}

func addPreparedLoadBytes(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

func scaleLoadBytes(bytes, factor float64) uint64 {
	return clampLoadBytes(bytes * factor)
}

// Saturate before converting: an out-of-range float-to-uint conversion can wrap.
func clampLoadBytes(size float64) uint64 {
	if math.IsNaN(size) || size < 0 || size >= float64(math.MaxUint64) {
		return math.MaxUint64
	}
	return uint64(size)
}
