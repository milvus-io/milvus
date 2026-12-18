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
	"slices"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SegmentResourceUsage struct {
	InflightBytes  uint64 // Retained loading weight before tiered filtering.
	MemoryBytes    uint64
	DiskBytes      uint64
	MmapFieldCount int
}

type SegmentFinalEstimateOptions struct {
	MmapVectorField                    bool
	MmapScalarField                    bool
	EnabledJSONKeyStats                bool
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
		EnabledJSONKeyStats:                paramtable.Get().CommonCfg.EnabledJSONKeyStats.GetAsBool(),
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
	DeltaDataExpansionFactor    float64
	JSONKeyStatsExpansionFactor float64
	TextIndexExpansionFactor    float64
	TieredEvictionEnabled       bool
	TempSegmentIndexFactor      float64
	StringJSONMemoryFactor      float64
	ExternalRawDataFactor       float64
}

func DefaultSegmentLoadingEstimateOptions() SegmentLoadingEstimateOptions {
	queryNodeCfg := &paramtable.Get().QueryNodeCfg
	return SegmentLoadingEstimateOptions{
		DeltaDataExpansionFactor:    queryNodeCfg.DeltaDataExpansionRate.GetAsFloat(),
		JSONKeyStatsExpansionFactor: queryNodeCfg.JSONKeyStatsExpansionFactor.GetAsFloat(),
		TextIndexExpansionFactor:    queryNodeCfg.TextIndexExpansionFactor.GetAsFloat(),
		TieredEvictionEnabled:       queryNodeCfg.TieredEvictionEnabled.GetAsBool(),
		TempSegmentIndexFactor:      queryNodeCfg.InterimIndexMemExpandRate.GetAsFloat(),
		StringJSONMemoryFactor:      queryNodeCfg.StringJSONMemoryFactor.GetAsFloat(),
		ExternalRawDataFactor:       queryNodeCfg.ExternalCollectionRawDataFactor.GetAsFloat(),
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

// SegmentFinalEstimator reuses one immutable schema for a batch of segments.
type SegmentFinalEstimator struct {
	schema               *schemapb.CollectionSchema
	helper               *typeutil.SchemaHelper
	options              SegmentFinalEstimateOptions
	nonEvictable         []int64
	scalarIndexEvictable bool
	vectorIndexEvictable bool
}

func NewSegmentFinalEstimator(schema *schemapb.CollectionSchema, options SegmentFinalEstimateOptions) (*SegmentFinalEstimator, error) {
	if schema == nil {
		return nil, merr.WrapErrServiceInternalMsg("collection schema is nil")
	}
	// Struct children inherit warmup even when eviction is off. For ordinary
	// fields the native estimator already reads the collection warmup.
	policySchema := schema
	if options.TieredEvictionEnabled || len(schema.GetStructArrayFields()) > 0 {
		policySchema = schemautil.MaterializeFieldCachePolicy(schema)
	}
	if len(schema.GetStructArrayFields()) > 0 {
		schema = policySchema
	}
	// Stateless V3 estimates need the scalar warmup default to distinguish
	// eager groups from independently loaded lazy fields.
	if _, ok := common.GetWarmupPolicyByKey(common.WarmupScalarFieldKey, schema.GetProperties()...); !ok {
		schema = schemautil.ShallowSchema(schema)
		schema.Properties = append(slices.Clip(schema.Properties), &commonpb.KeyValuePair{
			Key: common.WarmupScalarFieldKey, Value: paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.GetValue(),
		})
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	if err != nil {
		return nil, err
	}
	e := &SegmentFinalEstimator{schema: schema, helper: helper, options: options.normalized()}
	if options.TieredEvictionEnabled {
		cfg := &paramtable.Get().QueryNodeCfg
		e.scalarIndexEvictable = indexEvictionDefault(schema, common.EvictableScalarIndexKey, &cfg.TieredEvictableScalarIndex)
		e.vectorIndexEvictable = indexEvictionDefault(schema, common.EvictableVectorIndexKey, &cfg.TieredEvictableVectorIndex)
		for _, field := range typeutil.GetAllFieldSchemas(policySchema) {
			if !DataEvictionEnabled(field) {
				e.nonEvictable = append(e.nonEvictable, field.GetFieldID())
			}
		}
	}
	return e, nil
}

func EstimateSegmentFinalResource(ctx context.Context, schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, options SegmentFinalEstimateOptions, runner Runner) (SegmentResourceUsage, error) {
	estimator, err := NewSegmentFinalEstimator(schema, options)
	if err != nil {
		return SegmentResourceUsage{}, err
	}
	return estimator.Estimate(ctx, loadInfo, runner)
}

func (e *SegmentFinalEstimator) Estimate(ctx context.Context, loadInfo *querypb.SegmentLoadInfo, runner Runner) (SegmentResourceUsage, error) {
	if loadInfo == nil {
		return SegmentResourceUsage{}, merr.WrapErrServiceInternalMsg("segment load info is nil")
	}
	schema, options := e.schema, e.options
	core, err := estimateCoreResources(ctx, e, []*schemapb.CollectionSchema{schema}, []*querypb.SegmentLoadInfo{loadInfo}, options.MmapVectorField, options.MmapScalarField, options.PreferFieldDataWhenIndexHasRawData, runner)
	if err != nil {
		return SegmentResourceUsage{}, err
	}
	estimate := core.GetSegments()[0]
	fixedMemory, fixedDisk := estimate.GetNonEvictableMemoryBytes(), estimate.GetNonEvictableDiskBytes()
	inevictable := SegmentResourceUsage{MemoryBytes: addPreparedLoadBytes(estimate.GetTimestampMemoryBytes(), fixedMemory), DiskBytes: fixedDisk}
	evictable := SegmentResourceUsage{MemoryBytes: estimate.GetFinalMemoryBytes() - fixedMemory, DiskBytes: estimate.GetFinalDiskBytes() - fixedDisk}
	_, retainedDelta := estimateDeltaBytes(schema, loadInfo, options.DeltaDataExpansionFactor, 0)
	inevictable.MemoryBytes = addPreparedLoadBytes(inevictable.MemoryBytes, retainedDelta)
	for _, fieldBinlog := range loadInfo.GetStatslogs() {
		inevictable.MemoryBytes = addPreparedLoadBytes(inevictable.MemoryBytes, uint64(fieldBinlogMemorySize(fieldBinlog)))
	}
	e.addFinalArtifactCosts(&evictable, &inevictable, loadInfo)
	return SegmentResourceUsage{
		MemoryBytes: addPreparedLoadBytes(inevictable.MemoryBytes, applyTieredRatio(evictable.MemoryBytes, options.TieredEvictionEnabled, options.TieredEvictableMemoryCacheRatio)),
		DiskBytes:   addPreparedLoadBytes(inevictable.DiskBytes, applyTieredRatio(evictable.DiskBytes, options.TieredEvictionEnabled, options.TieredEvictableDiskCacheRatio)),
	}, nil
}

func (e *SegmentFinalEstimator) addFinalArtifactCosts(evictable, fixed *SegmentResourceUsage, info *querypb.SegmentLoadInfo) {
	schema, options := e.schema, e.options
	jsonStats, textStats := info.GetJsonKeyStatsLogs(), info.GetTextStatsLogs()
	if !options.EnabledJSONKeyStats {
		jsonStats = nil
	}
	if len(jsonStats) == 0 && len(textStats) == 0 {
		return
	}
	defaultMmap := options.MmapScalarField
	if value, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(common.MmapEnabledKey, schema.GetProperties()); ok {
		defaultMmap = strings.EqualFold(value, "true")
	}
	add := func(usage *SegmentResourceUsage, size uint64, mmap bool) {
		if mmap {
			usage.DiskBytes = addPreparedLoadBytes(usage.DiskBytes, size)
		} else {
			usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, size)
		}
	}
	validity := estimateTantivyValidityBitmapBytes(info.GetNumOfRows())
	// The constructor records pinned IDs in schema order. Consume them in
	// that same order, including fields without stats and struct children.
	pinned := e.nonEvictable
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		id := field.GetFieldID()
		usage := evictable
		if len(pinned) != 0 && pinned[0] == id {
			usage = fixed
			pinned = pinned[1:]
		}
		if stats := jsonStats[id]; stats != nil && stats.GetJsonKeyStatsDataFormat() == common.JSONStatsDataFormatVersion {
			add(usage, artifactBytes(stats.GetMemorySize(), stats.GetLogSize(), options.JSONKeyStatsExpansionFactor, options.MmapJSONStats), options.MmapJSONStats)
		}
		if stats := textStats[id]; stats != nil {
			// Match SealedFieldLayout.MmapEnabled: field overrides collection.
			mmap := defaultMmap
			if value, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(common.MmapEnabledKey, field.GetTypeParams()); ok {
				mmap = strings.EqualFold(value, "true")
			}
			usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, validity)
			add(usage, artifactBytes(stats.GetMemorySize(), stats.GetLogSize(), options.TextIndexExpansionFactor, mmap), mmap)
		}
	}
}

// EstimateAncillaryLoadingResource counts PK stats and delta logs for a new base.
//
// A nil pkPeak skips PK loading. An eager load with an unknown peak uses explicit PK logs.
// For each plan, EstimateLoadDiffResources in SegmentResourceEstimator.cpp
// estimates the native actions. PreparedNativeLoadingResource applies tiered
// eviction and the interim index expansion factor. The loader adds GPU
// requirements in estimatePhysicalLoad. The pacer checks GPU capacity and caps
// shared overhead across concurrent admissions.
func EstimateAncillaryLoadingResource(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, pkPeak *uint64, deltaFactor float64) SegmentResourceUsage {
	var usage SegmentResourceUsage
	// The resolver may report the same PK stats as the explicit logs, or
	// supply their only estimate from the manifest.
	var pkBytes, retainedPK uint64
	pk, _ := typeutil.GetPrimaryFieldSchema(schema)
	for _, fieldBinlog := range loadInfo.GetStatslogs() {
		if pk == nil || pk.GetFieldID() != fieldBinlog.GetFieldID() {
			// Keep the peak allowance, but QV only reads PK stats. If that changes,
			// include legacy logs with only LogSize in the new in-flight charge.
			usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, loadingFieldBinlogMemorySize(fieldBinlog))
			continue
		}
		if pkPeak == nil {
			continue
		}
		// TODO: Apply BloomFilterPaths' legacy compound-file selection here and in BloomFilterMemorySize.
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
			retainedPK = addPreparedLoadBytes(retainedPK, decoded)
			pkBytes = addPreparedLoadBytes(pkBytes, addPreparedLoadBytes(encoded, decoded))
		}
	}
	if pkPeak != nil {
		usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, max(*pkPeak, pkBytes))
		usage.InflightBytes = addPreparedLoadBytes(usage.InflightBytes, max(retainedPK, *pkPeak/2))
	}
	delta := EstimateDeltaResources(schema, loadInfo, deltaFactor, 0)
	usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, delta.MemoryBytes)
	usage.InflightBytes = addPreparedLoadBytes(usage.InflightBytes, delta.InflightBytes)
	return usage
}

// DeltaLogPending matches the execution rule. Zero means the upper bound is unknown.
func DeltaLogPending(log *datapb.Binlog, watermark uint64) bool {
	return log.GetTimestampTo() == 0 || log.GetTimestampTo() >= watermark
}

// EstimateDeltaResources counts both Go and native copies at peak, but only
// one decoded copy in flight. Manifest aggregates have no file watermark.
func EstimateDeltaResources(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, deltaFactor float64, watermark uint64) SegmentResourceUsage {
	peak, retained := estimateDeltaBytes(schema, loadInfo, deltaFactor, watermark)
	return SegmentResourceUsage{MemoryBytes: peak, InflightBytes: retained}
}

func estimateDeltaBytes(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, deltaFactor float64, watermark uint64) (peakBytes, retainedBytes uint64) {
	if deltaFactor <= 0 {
		deltaFactor = 1
	}
	// DeltaData preallocates a timestamp and PK slot per pending entry,
	// even when the compressed file is smaller. String contents are extra.
	var width float64
	estimate := func(rows, size int64, legacy bool) (uint64, uint64) {
		rows = max(rows, 0)
		if rows > 0 && width == 0 {
			width = 16
			if pk, _ := typeutil.GetPrimaryFieldSchema(schema); pk.GetDataType() == schemapb.DataType_VarChar {
				// TODO: Account for cloned key contents when delta metadata has only a row count.
				width = 24
			}
		}
		// TODO: Include the serialized PK buffer that overlaps the decoded Go and native delta copies.
		peakFactor, retainedFactor := 2.0, 1.0
		if legacy {
			peakFactor, retainedFactor = deltaFactor, deltaFactor
		}
		peak := max(scaleLoadBytes(float64(size), peakFactor), scaleLoadBytes(float64(rows), 2*width))
		retained := max(scaleLoadBytes(float64(size), retainedFactor), scaleLoadBytes(float64(rows), width))
		return peak, retained
	}
	for _, group := range loadInfo.GetDeltalogs() {
		for _, log := range group.GetBinlogs() {
			if !DeltaLogPending(log, watermark) {
				continue
			}
			size := log.GetMemorySize()
			legacy := size == 0 || size == log.GetLogSize()
			if legacy {
				size = log.GetLogSize()
			}
			peak, retained := estimate(log.GetEntriesNum(), size, legacy)
			peakBytes = addPreparedLoadBytes(peakBytes, peak)
			retainedBytes = addPreparedLoadBytes(retainedBytes, retained)
		}
	}
	// TODO: Include source deletes for external Milvus tables with a real PK and no explicit delta logs.
	// TODO: Account for child manifest deletes once their coverage in the parent totals is known.
	// Manifest totals include explicit files but can omit legacy sizes.
	stats := manifestEstimateStats(schema, loadInfo)
	peak, retained := estimate(stats.GetDeleteNumRows(), max(stats.GetDeltaBinlogSize(), 0), false)
	peakBytes = max(peakBytes, peak)
	retainedBytes = max(retainedBytes, retained)
	return peakBytes, retainedBytes
}

// PreparedNativeLoadingResource always includes timestamps. With tiered
// eviction, retain only costs outside the cache, including eager default buffers.
// Otherwise added and privateOverhead already include these costs.
func PreparedNativeLoadingResource(added, privateOverhead LoadResource, timestamp, interim uint64, nonEvictable LoadResource, mmapCount int, options SegmentLoadingEstimateOptions) SegmentResourceUsage {
	usage := SegmentResourceUsage{MemoryBytes: timestamp, MmapFieldCount: mmapCount}
	usage.InflightBytes = addPreparedLoadBytes(timestamp, addPreparedLoadBytes(added.MemorySize, added.DiskSize))
	usage.InflightBytes = addPreparedLoadBytes(usage.InflightBytes, interim)
	if options.TieredEvictionEnabled {
		usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, nonEvictable.MemorySize)
		usage.DiskBytes = nonEvictable.DiskSize
		return usage
	}
	usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, addPreparedLoadBytes(added.MemorySize, privateOverhead.MemorySize))
	usage.DiskBytes = addPreparedLoadBytes(added.DiskSize, privateOverhead.DiskSize)
	// The native plan has already selected interim builds using its captured policy.
	interimBytes := scaleLoadBytes(float64(interim), options.TempSegmentIndexFactor)
	usage.MemoryBytes = addPreparedLoadBytes(usage.MemoryBytes, interimBytes)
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

// DataEvictionEnabled reports whether this asset can be evicted.
func DataEvictionEnabled(fieldSchema *schemapb.FieldSchema) bool {
	enableEvictable, exist := common.IsEvictableEnabled(fieldSchema.GetTypeParams()...)
	if exist {
		return enableEvictable
	}
	if typeutil.IsVectorType(fieldSchema.GetDataType()) {
		return paramtable.Get().QueryNodeCfg.TieredEvictableVectorField.GetAsBool()
	}
	return paramtable.Get().QueryNodeCfg.TieredEvictableScalarField.GetAsBool()
}

func indexEvictionDefault(schema *schemapb.CollectionSchema, key string, fallback *paramtable.ParamItem) bool {
	if enabled, exists := common.GetEvictableByKey(key, schema.GetProperties()...); exists {
		return enabled
	}
	return fallback.GetAsBool()
}

func (e *SegmentFinalEstimator) indexEvictionEnabled(field *schemapb.FieldSchema, index *querypb.FieldIndexInfo) bool {
	if enabled, exists := common.IsEvictableEnabled(index.GetIndexParams()...); exists {
		return enabled
	}
	if typeutil.IsVectorType(field.GetDataType()) {
		return e.vectorIndexEvictable
	}
	return e.scalarIndexEvictable
}
