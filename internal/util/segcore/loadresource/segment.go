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
	"strconv"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SegmentResourceUsage struct {
	MemoryBytes         uint64
	DiskBytes           uint64
	MmapFieldCount      int
	FieldGPUMemoryBytes []uint64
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
	MmapJSONStats                      bool
	DeltaDataExpansionFactor           float64
	JSONKeyStatsExpansionFactor        float64
	TextIndexExpansionFactor           float64
	TieredEvictionEnabled              bool
	PreferFieldDataWhenIndexHasRawData bool
	EnableInterimSegmentIndex          bool
	TempSegmentIndexFactor             float64
	ExternalRawDataFactor              float64
	GrowingMmapEnabled                 bool
}

func DefaultSegmentLoadingEstimateOptions() SegmentLoadingEstimateOptions {
	queryNodeCfg := &paramtable.Get().QueryNodeCfg
	return SegmentLoadingEstimateOptions{
		MmapVectorField:                    queryNodeCfg.MmapVectorField.GetAsBool(),
		MmapScalarField:                    queryNodeCfg.MmapScalarField.GetAsBool(),
		MmapJSONStats:                      queryNodeCfg.MmapJSONStats.GetAsBool(),
		DeltaDataExpansionFactor:           queryNodeCfg.DeltaDataExpansionRate.GetAsFloat(),
		JSONKeyStatsExpansionFactor:        queryNodeCfg.JSONKeyStatsExpansionFactor.GetAsFloat(),
		TextIndexExpansionFactor:           queryNodeCfg.TextIndexExpansionFactor.GetAsFloat(),
		TieredEvictionEnabled:              queryNodeCfg.TieredEvictionEnabled.GetAsBool(),
		PreferFieldDataWhenIndexHasRawData: queryNodeCfg.PreferFieldDataWhenIndexHasRawData.GetAsBool(),
		EnableInterimSegmentIndex:          queryNodeCfg.EnableInterminSegmentIndex.GetAsBool(),
		TempSegmentIndexFactor:             queryNodeCfg.InterimIndexMemExpandRate.GetAsFloat(),
		ExternalRawDataFactor:              queryNodeCfg.ExternalCollectionRawDataFactor.GetAsFloat(),
		GrowingMmapEnabled:                 queryNodeCfg.GrowingMmapEnabled.GetAsBool(),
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

// ResolveSegmentEstimateLogs returns the raw and delta metadata consumed by
// the estimators. Internal Storage V3 descriptors are adapted to pathless
// FieldBinlogs; all other SegmentLoadInfo metadata remains unchanged.
func ResolveSegmentEstimateLogs(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo) ([]*datapb.FieldBinlog, []*datapb.FieldBinlog) {
	binlogs := loadInfo.GetBinlogPaths()
	deltalogs := loadInfo.GetDeltalogs()
	if len(binlogs) > 0 {
		return binlogs, deltalogs
	}
	if loadInfo.GetStorageVersion() != storage.StorageV3 || loadInfo.GetManifestPath() == "" || typeutil.IsExternalCollection(schema) {
		return binlogs, deltalogs
	}

	stats := loadInfo.GetStats()
	resource := stats.GetLoadResource()
	if resource == nil {
		return binlogs, deltalogs
	}

	groups := resource.GetColumnGroups()
	binlogs = make([]*datapb.FieldBinlog, 0, len(groups))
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

	deltalogs = nil
	if deltaSize := stats.GetDeltaBinlogSize(); deltaSize > 0 {
		deltalogs = []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{MemorySize: deltaSize}},
		}}
	}

	return binlogs, deltalogs
}

func hasIndexArtifact(info *querypb.FieldIndexInfo) bool {
	if info != nil && info.HasArtifact != nil {
		return info.GetHasArtifact()
	}
	return len(info.GetIndexFilePaths()) > 0
}

// An indexed BM25 function output does not need its separate raw column.
func indexSkipsRawField(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema, index *querypb.FieldIndexInfo, hasRaw, preferFieldData, manifest bool) (bool, error) {
	isVector := typeutil.IsVectorType(field.GetDataType())
	if hasRaw && !preferFieldData {
		// Manifest scalar columns remain resident for column-based reads.
		return isVector || !manifest, nil
	}
	if !isVector {
		return false, nil
	}
	if _, err := funcutil.GetAttrByKeyFromRepeatedKV(common.MetricTypeKey, index.GetIndexParams()); err != nil {
		return false, err
	}
	return !preferFieldData && typeutil.IsBM25FunctionOutputField(field, schema), nil
}

func adjustNoRawDataBinlogGroup(schemaHelper *typeutil.SchemaHelper, columnResolver *typeutil.StorageColumnResolver, fieldIDs []int64, numRows int64, rawSize uint64) ([]int64, uint64, bool) {
	hasSourceDataField := false
	nonSourceFieldIDs := make([]int64, 0, len(fieldIDs))
	nonSourceFields := make([]*schemapb.FieldSchema, 0, len(fieldIDs))
	for _, id := range fieldIDs {
		if common.IsSystemField(id) {
			continue
		}
		field, err := schemaHelper.GetFieldFromID(id)
		if err != nil {
			// Dropped fields are skipped consistently with the binlog loop below.
			continue
		}
		// External refresh includes the computed PK in synthetic groups.
		if field.GetIsPrimaryKey() && field.GetName() == common.VirtualPKFieldName {
			continue
		}
		if columnResolver.IsSourceDataField(field) {
			hasSourceDataField = true
			continue
		}
		nonSourceFieldIDs = append(nonSourceFieldIDs, id)
		nonSourceFields = append(nonSourceFields, field)
	}
	if !hasSourceDataField {
		return fieldIDs, rawSize, false
	}
	if len(nonSourceFieldIDs) == 0 {
		return nil, 0, true
	}
	// External refresh packs source columns and generated function-output columns
	// into one synthetic binlog. Source columns are never loaded in no-raw-data
	// mode, so charge only the generated non-source columns.
	if numRows > 0 {
		var perRowBytes uint64
		estimatedAll := true
		for _, field := range nonSourceFields {
			size, err := typeutil.EstimateSizePerRecord(&schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{field},
			})
			if err != nil || size < 0 {
				estimatedAll = false
				break
			}
			perRowBytes += uint64(size)
		}
		if estimatedAll {
			rows := uint64(numRows)
			if perRowBytes == 0 {
				return nonSourceFieldIDs, 0, false
			}
			if perRowBytes <= math.MaxUint64/rows {
				if est := perRowBytes * rows; est < rawSize {
					return nonSourceFieldIDs, est, false
				}
			}
		}
	}
	return nonSourceFieldIDs, rawSize, false
}

func fieldBinlogNumRows(fieldBinlog *datapb.FieldBinlog, fallback int64) int64 {
	var rows int64
	for _, b := range fieldBinlog.GetBinlogs() {
		rows += b.GetEntriesNum()
	}
	if rows > 0 {
		return rows
	}
	return fallback
}

func EstimateSegmentFinalResource(ctx context.Context, schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, options SegmentFinalEstimateOptions, runner Runner) (SegmentResourceUsage, error) {
	if schema == nil {
		return SegmentResourceUsage{}, merr.WrapErrServiceInternalMsg("collection schema is nil")
	}
	if loadInfo == nil {
		return SegmentResourceUsage{}, merr.WrapErrServiceInternalMsg("segment load info is nil")
	}

	options = options.normalized()
	schemaHelper, err := typeutil.CreateSchemaHelper(schema)
	if err != nil {
		return SegmentResourceUsage{}, err
	}
	var columnResolver *typeutil.StorageColumnResolver
	if typeutil.IsExternalCollectionNoRawDataMode(schema) {
		columnResolver = typeutil.NewStorageColumnResolver(schema)
	}

	var inevictable SegmentResourceUsage
	var evictable SegmentResourceUsage
	binlogs, deltalogs := ResolveSegmentEstimateLogs(schema, loadInfo)
	id2Binlogs := make(map[int64]*datapb.FieldBinlog, len(binlogs))
	for _, fieldBinlog := range binlogs {
		id2Binlogs[fieldBinlog.GetFieldID()] = fieldBinlog
	}

	skipRawFields := typeutil.NewUniqueSet()
	for _, fieldIndexInfo := range loadInfo.GetIndexInfos() {
		if !hasIndexArtifact(fieldIndexInfo) {
			continue
		}

		fieldID := fieldIndexInfo.GetFieldID()
		fieldSchema, err := schemaHelper.GetFieldFromID(fieldID)
		if err != nil {
			// field might have been dropped, skip its index
			mlog.Info(ctx, "skip index for dropped field", mlog.Int64("fieldID", fieldID), mlog.String("name", schema.GetName()))
			continue
		}

		estimate, err := EstimateIndexLoadResourceWithRunner(ctx, fieldSchema, loadInfo, fieldIndexInfo, runner)
		if err != nil {
			return SegmentResourceUsage{}, errors.Wrapf(err, "failed to estimate final resource usage of index, collection %d, segment %d, indexBuildID %d",
				loadInfo.GetCollectionID(),
				loadInfo.GetSegmentID(),
				fieldIndexInfo.GetBuildID())
		}
		evictable.MemoryBytes += estimate.FinalMemoryBytes
		evictable.DiskBytes += estimate.FinalDiskBytes

		skip, err := indexSkipsRawField(schema, fieldSchema, fieldIndexInfo, estimate.HasRawData, options.PreferFieldDataWhenIndexHasRawData, loadInfo.GetManifestPath() != "")
		if err != nil {
			return SegmentResourceUsage{}, errors.Wrapf(err, "failed to estimate final resource usage of index, metric type not found, collection %d, segment %d, indexBuildID %d",
				loadInfo.GetCollectionID(),
				loadInfo.GetSegmentID(),
				fieldIndexInfo.GetBuildID())
		}
		if skip {
			skipRawFields.Insert(fieldID)
		}
	}

	for fieldID, fieldBinlog := range id2Binlogs {
		fieldIDs := fieldBinlog.GetChildFields()
		if len(fieldIDs) == 0 {
			fieldIDs = []int64{fieldID}
		}
		if skipRawFields.Contain(fieldIDs...) {
			continue
		}
		binlogSize := uint64(fieldBinlogMemorySize(fieldBinlog))
		if columnResolver != nil {
			var skip bool
			fieldIDs, binlogSize, skip = adjustNoRawDataBinlogGroup(schemaHelper, columnResolver, fieldIDs, fieldBinlogNumRows(fieldBinlog, loadInfo.GetNumOfRows()), binlogSize)
			if skip {
				// Original source columns are deferred in no-raw-data mode;
				// retained indexes and generated columns keep their own budgets.
				continue
			}
		}

		var containsTimestampField bool
		var doubleMemoryDataField bool
		mmapEnabled := true
		isVectorType := true
		hasLiveField := false
		for _, fieldID := range fieldIDs {
			fieldSchema, err := schemaHelper.GetFieldFromID(fieldID)
			if err != nil {
				// field might have been dropped, skip it and continue processing
				// other fields in the same column group
				mlog.Info(ctx, "skip binlog for dropped field", mlog.Int64("fieldID", fieldID), mlog.String("name", schema.GetName()))
				continue
			}
			hasLiveField = true
			isVectorType = isVectorType && typeutil.IsVectorType(fieldSchema.GetDataType())
			mmapEnabled = mmapEnabled && isDataMmapEnabled(fieldSchema, options)
			containsTimestampField = containsTimestampField || fieldSchema.GetFieldID() == common.TimeStampField
			doubleMemoryDataField = doubleMemoryDataField || doubleMemoryDataType(fieldSchema.GetDataType())
		}
		if !hasLiveField {
			continue
		}

		if containsTimestampField {
			timestampSize := int64(0)
			for _, binlog := range fieldBinlog.GetBinlogs() {
				timestampSize += binlog.GetEntriesNum() * 4
			}
			inevictable.MemoryBytes += uint64(2 * timestampSize)
		}

		if isVectorType {
			if options.MmapVectorField {
				evictable.DiskBytes += binlogSize
			} else {
				evictable.MemoryBytes += binlogSize
			}
			continue
		}

		if !mmapEnabled {
			evictable.MemoryBytes += binlogSize
			if doubleMemoryDataField {
				evictable.MemoryBytes += binlogSize
			}
		} else {
			evictable.DiskBytes += binlogSize
		}
	}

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

// EstimateSegmentLoadingResource estimates the resource usage of the segment when loading.
// It returns different results depending on whether tiered eviction is enabled:
//   - when tiered eviction is enabled, the result is the max resource usage of the segment
//     that cannot be managed by caching layer, which should be a subset of the segment inevictable part
//   - when tiered eviction is disabled, the result is the max resource usage of both
//     the segment evictable and inevictable part
func EstimateSegmentLoadingResource(ctx context.Context, schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, options SegmentLoadingEstimateOptions, runner Runner) (SegmentResourceUsage, error) {
	var segMemoryLoadingSize, segDiskLoadingSize uint64
	var indexMemorySize uint64
	var fieldGPUMemorySize []uint64

	binlogs, deltalogs := ResolveSegmentEstimateLogs(schema, loadInfo)
	id2Binlogs := lo.SliceToMap(binlogs, func(fieldBinlog *datapb.FieldBinlog) (int64, *datapb.FieldBinlog) {
		return fieldBinlog.GetFieldID(), fieldBinlog
	})

	schemaHelper, err := typeutil.CreateSchemaHelper(schema)
	if err != nil {
		mlog.Warn(ctx, "failed to create schema helper", mlog.String("name", schema.GetName()), mlog.Err(err))
		return SegmentResourceUsage{}, err
	}
	noRawDataMode := typeutil.IsExternalCollectionNoRawDataMode(schema)
	var columnResolver *typeutil.StorageColumnResolver
	if noRawDataMode {
		columnResolver = typeutil.NewStorageColumnResolver(schema)
	}
	indexedFields := make(map[int64]struct{})
	skipRawFields := typeutil.NewUniqueSet()

	// PART 1: calculate size of indexes
	for _, fieldIndexInfo := range loadInfo.IndexInfos {
		fieldID := fieldIndexInfo.GetFieldID()
		if hasIndexArtifact(fieldIndexInfo) {
			fieldSchema, err := schemaHelper.GetFieldFromID(fieldID)
			if err != nil {
				// field might have been dropped, skip its index
				mlog.Info(ctx, "skip index for dropped field", mlog.Int64("fieldID", fieldID), mlog.String("name", schema.GetName()))
				continue
			}
			indexedFields[fieldID] = struct{}{}

			estimateResult, err := EstimateIndexLoadResourceWithRunner(ctx, fieldSchema, loadInfo, fieldIndexInfo, runner)
			if err != nil {
				return SegmentResourceUsage{}, errors.Wrapf(err, "failed to estimate loading resource usage of index, collection %d, segment %d, indexBuildID %d",
					loadInfo.GetCollectionID(),
					loadInfo.GetSegmentID(),
					fieldIndexInfo.GetBuildID())
			}

			if !options.TieredEvictionEnabled {
				indexMemorySize += estimateResult.MaxMemoryBytes
				segDiskLoadingSize += estimateResult.MaxDiskBytes
			}

			if gpuIndexRequiresGpu(fieldIndexInfo.IndexParams) {
				fieldGPUMemorySize = append(fieldGPUMemorySize, estimateResult.MaxMemoryBytes)
			}

			skip, err := indexSkipsRawField(schema, fieldSchema, fieldIndexInfo, estimateResult.HasRawData, options.PreferFieldDataWhenIndexHasRawData, loadInfo.GetManifestPath() != "")
			if err != nil {
				return SegmentResourceUsage{}, errors.Wrapf(err, "failed to estimate loading resource usage of index, metric type not found, collection %d, segment %d, indexBuildID %d",
					loadInfo.GetCollectionID(),
					loadInfo.GetSegmentID(),
					fieldIndexInfo.GetBuildID())
			}
			if skip {
				skipRawFields.Insert(fieldID)
			}
		}
	}

	// PART 2: calculate size of binlogs
	for fieldID, fieldBinlog := range id2Binlogs {
		fieldIDs := fieldBinlog.GetChildFields()
		// legacy default split
		if len(fieldIDs) == 0 {
			fieldIDs = []int64{fieldID}
		}
		if skipRawFields.Contain(fieldIDs...) {
			continue
		}
		binlogSize := uint64(loadingFieldBinlogMemorySize(fieldBinlog))
		if noRawDataMode {
			var skip bool
			fieldIDs, binlogSize, skip = adjustNoRawDataBinlogGroup(schemaHelper, columnResolver, fieldIDs, fieldBinlogNumRows(fieldBinlog, loadInfo.GetNumOfRows()), binlogSize)
			if skip {
				// Original data is deferred even with mmap or synchronous warmup.
				// Retained indexes and generated columns keep their own budgets.
				continue
			}
		}

		var supportInterimIndexDataType bool
		var containsTimestampField bool
		var doubleMomoryDataField bool
		var legacyNilSchema bool
		mmapEnabled := true
		isVectorType := true
		hasIndex := true

		for _, fieldID := range fieldIDs {
			// get field schema from fieldID
			fieldSchema, err := schemaHelper.GetFieldFromID(fieldID)
			if err != nil {
				// field might have been dropped, skip it and continue processing
				// other fields in the same column group
				mlog.Info(ctx, "skip binlog for dropped field", mlog.Int64("fieldID", fieldID), mlog.String("name", schema.GetName()))
				continue
			}
			if _, ok := indexedFields[fieldID]; !ok {
				hasIndex = false
			}

			// missing mapping, shall be "0" group for storage v2
			if fieldSchema == nil {
				if !options.TieredEvictionEnabled {
					segMemoryLoadingSize += binlogSize
				}
				legacyNilSchema = true
				break
			}

			supportInterimIndexDataType = supportInterimIndexDataType || supportInterimIndexDataTypeForLoading(fieldSchema.GetDataType())
			isVectorType = isVectorType && typeutil.IsVectorType(fieldSchema.GetDataType())
			mmapEnabled = mmapEnabled && isLoadingDataMmapEnabled(fieldSchema, options)
			containsTimestampField = containsTimestampField || fieldSchema.GetFieldID() == common.TimeStampField
			doubleMomoryDataField = doubleMomoryDataField || doubleMemoryDataType(fieldSchema.GetDataType())
		}
		// legacy v2 segment without children
		if legacyNilSchema {
			continue
		}

		if !hasIndex {
			if !options.TieredEvictionEnabled {
				interimIndexEnable := options.EnableInterimSegmentIndex && !options.GrowingMmapEnabled && supportInterimIndexDataType
				if interimIndexEnable {
					segMemoryLoadingSize += uint64(float64(binlogSize) * options.TempSegmentIndexFactor)
				}
			}
		}

		if isVectorType {
			if options.MmapVectorField {
				if !options.TieredEvictionEnabled {
					segDiskLoadingSize += binlogSize
				}
			} else {
				if !options.TieredEvictionEnabled {
					segMemoryLoadingSize += binlogSize
				}
			}
			continue
		}

		// timestamp field double in InsertRecord & TimestampIndex
		if containsTimestampField {
			timestampSize := lo.SumBy(fieldBinlog.GetBinlogs(), func(binlog *datapb.Binlog) int64 {
				return binlog.GetEntriesNum() * 4
			})
			segMemoryLoadingSize += 2 * uint64(timestampSize)
		}

		if !mmapEnabled {
			if !options.TieredEvictionEnabled {
				segMemoryLoadingSize += binlogSize
				if doubleMomoryDataField {
					segMemoryLoadingSize += binlogSize
				}
			}
		} else {
			if !options.TieredEvictionEnabled {
				segDiskLoadingSize += binlogSize
			}
		}
	}

	// PART 2.5: external segment adjustments
	//
	// External segments carry pre-computed MemorySize in fake binlogs (from
	// DataNode Take sampling). Adjust the memory estimate for two external-
	// specific behaviors:
	//   1. Non-lazy path without tiered eviction: apply ExternalRawDataFactor
	//      to cover the peak transient memory during download + decompress +
	//      Arrow deserialize (normal packed segments do not have this peak
	//      because their binlogs are already in Arrow IPC format). When tiered
	//      eviction is enabled, the caching layer reserves this loading
	//      overhead, so Go must not reserve the same raw-data margin again.
	//   2. When raw-data loading can be skipped: subtract the raw data size
	//      that PART 2 added.
	// Also propagate EstimatedBytesPerRow to the C++ ManifestGroupTranslator
	// so the tiered-cache layer sizes chunks correctly.
	if typeutil.IsExternalCollection(schema) && loadInfo.GetNumOfRows() > 0 {
		var fakeBinlogMemSize int64
		for _, fb := range binlogs {
			fakeBinlogMemSize += loadingFieldBinlogMemorySize(fb)
		}
		loadInfo.EstimatedBytesPerRow = fakeBinlogMemSize / loadInfo.GetNumOfRows()

		// No-raw-data PART 2 already omitted source groups. Preserve its row
		// size hint without subtracting retained index costs a second time.
		if !noRawDataMode && canSkipExternalRawDataLoading(schema, indexedFields, loadInfo.GetTextStatsLogs(), options) {
			// No raw-data loading is budgeted. Undo PART 2's rawSize addition.
			// Safety factor does not apply: no peak to cover.
			if segMemoryLoadingSize >= uint64(fakeBinlogMemSize) {
				segMemoryLoadingSize -= uint64(fakeBinlogMemSize)
			} else {
				segMemoryLoadingSize = 0
			}
		} else if !noRawDataMode && !options.TieredEvictionEnabled {
			if factor := options.ExternalRawDataFactor; factor > 1.0 {
				// Non-lazy -> add peak margin on top of rawSize that PART 2 added.
				segMemoryLoadingSize += uint64(float64(fakeBinlogMemSize) * (factor - 1.0))
			}
		}
	}

	// PART 3: calculate size of stats data
	// stats data isn't managed by the caching layer, so its size should always be included,
	// regardless of the tiered eviction value
	for _, fieldBinlog := range loadInfo.GetStatslogs() {
		segMemoryLoadingSize += uint64(loadingFieldBinlogMemorySize(fieldBinlog))
	}

	// PART 4: calculate size of delete data
	// delete data isn't managed by the caching layer, so its size should always be included,
	// regardless of the tiered eviction value
	for _, fieldBinlog := range deltalogs {
		// MemorySize of filedBinlog is the actual size in memory, but we should also consider
		// the memcpy from golang to cpp side, so the expansionFactor is set to 2.
		expansionFactor := float64(2)
		memSize := loadingFieldBinlogMemorySize(fieldBinlog)

		// Note: If MemorySize == DiskSize, it means the segment comes from Milvus 2.3,
		//   MemorySize is actually compressed DiskSize of deltalog, so we'll fallback to use
		//   deltaExpansionFactor to compromise the compression ratio.
		if memSize == loadingFieldBinlogDiskSize(fieldBinlog) {
			expansionFactor = options.DeltaDataExpansionFactor
		}
		segMemoryLoadingSize += uint64(float64(memSize) * expansionFactor)
	}

	// PART 5: calculate size of json key stats data
	for _, jsonKeyStats := range loadInfo.GetJsonKeyStatsLogs() {
		if options.MmapJSONStats {
			if !options.TieredEvictionEnabled {
				segDiskLoadingSize += uint64(float64(jsonKeyStats.GetMemorySize()) * options.JSONKeyStatsExpansionFactor)
			}
		} else {
			if !options.TieredEvictionEnabled {
				segMemoryLoadingSize += uint64(float64(jsonKeyStats.GetMemorySize()) * options.JSONKeyStatsExpansionFactor)
			}
		}
	}

	// per struct memory size, used to keep mapping between row id and element id
	var structArrayOffsetsSize uint64
	// PART 6: calculate size of struct array offsets
	// The memory size is 4 * row_count + 4 * total_element_count
	// We cannot easily get the element count, so we estimate it by the row count * 10
	rowCount := uint64(loadInfo.GetNumOfRows())
	for range len(schema.GetStructArrayFields()) {
		structArrayOffsetsSize += 4*rowCount + 4*rowCount*10
	}

	// PART 7: calculate size of text index stats data
	// text index data is managed by the caching layer when tiered eviction is enabled,
	// so it only needs to be included when tiered eviction is disabled.
	// Text match index mmap is driven by scalar_field_enable_mmap (same as raw scalar data).
	// memory_size is the sum of uploaded Tantivy index files, including sparse null sidecars.
	// The materialized word-aligned validity bitmap is separate heap memory, and
	// TextIndexExpansionFactor applies only to the index file bytes.
	validityBitmapBytes := estimateTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	for _, textStats := range loadInfo.GetTextStatsLogs() {
		if options.TieredEvictionEnabled {
			continue
		}

		indexFileBytes := uint64(float64(textStats.GetMemorySize()) * options.TextIndexExpansionFactor)
		segMemoryLoadingSize += validityBitmapBytes
		if options.MmapScalarField {
			segDiskLoadingSize += indexFileBytes
		} else {
			segMemoryLoadingSize += indexFileBytes
		}
	}

	return SegmentResourceUsage{
		MemoryBytes:         segMemoryLoadingSize + indexMemorySize + structArrayOffsetsSize,
		DiskBytes:           segDiskLoadingSize,
		FieldGPUMemoryBytes: fieldGPUMemorySize,
	}, nil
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

func isDataMmapEnabled(field *schemapb.FieldSchema, options SegmentFinalEstimateOptions) bool {
	if enabled, ok := common.IsMmapDataEnabled(field.GetTypeParams()...); ok {
		return enabled
	}
	if typeutil.IsVectorType(field.GetDataType()) {
		return options.MmapVectorField
	}
	return options.MmapScalarField
}

func isLoadingDataMmapEnabled(field *schemapb.FieldSchema, options SegmentLoadingEstimateOptions) bool {
	enableMmap, exist := common.IsMmapDataEnabled(field.GetTypeParams()...)
	if exist {
		return enableMmap
	}
	if typeutil.IsVectorType(field.GetDataType()) {
		return options.MmapVectorField
	}
	return options.MmapScalarField
}

func doubleMemoryDataType(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_String ||
		dataType == schemapb.DataType_VarChar ||
		dataType == schemapb.DataType_JSON
}

func supportInterimIndexDataTypeForLoading(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_FloatVector ||
		dataType == schemapb.DataType_SparseFloatVector ||
		dataType == schemapb.DataType_Float16Vector ||
		dataType == schemapb.DataType_BFloat16Vector
}

// canSkipExternalRawDataLoading reports whether the loading estimate can omit
// source raw-data memory. It accounts for warmup and mandatory load-time reads.
// Keep this conservative check aligned with ChunkedSegmentSealedImpl's
// resolve_field_data_warmup_policy, CanUseLazyManifestField, Struct offset loading,
// and generate_interim_index. Unlike segcore, this estimate does not have the full
// runtime index state: it retains the budget when interim preparation is possible,
// even if segcore's additional index metadata checks ultimately skip that work.
func canSkipExternalRawDataLoading(schema *schemapb.CollectionSchema, indexedFields map[int64]struct{}, textStats map[int64]*datapb.TextIndexStats, options SegmentLoadingEstimateOptions) bool {
	// Struct offsets read a child column before segment publication, even with warmup disabled.
	if len(schema.GetStructArrayFields()) > 0 {
		return false
	}
	resolver := typeutil.NewStorageColumnResolver(schema)
	for _, field := range schema.GetFields() {
		if !resolver.IsSourceDataField(field) {
			continue
		}
		// Local text-index creation reads the source column regardless of warmup.
		if _, hasTextIndex := textStats[field.GetFieldID()]; !hasTextIndex && typeutil.IsTextMatchEnabled(field) {
			return false
		}
		// Geometry cache construction reads the source column regardless of warmup.
		if field.GetDataType() == schemapb.DataType_Geometry && paramtable.Get().QueryNodeCfg.EnableGeometryCache.GetAsBool() {
			return false
		}
		if resolver.IsMilvusTable() && field.GetIsPrimaryKey() {
			// Real-PK milvus-table segments always load the source PK column and
			// source insert timestamps eagerly so source deltas preserve
			// delete/reinsert ordering.
			return false
		}
		policy := getFieldWarmupPolicyForLoading(field)
		if _, hasIndex := indexedFields[field.GetFieldID()]; typeutil.IsVectorType(field.GetDataType()) && !hasIndex {
			// Interim preparation can read raw vectors even when warmup is disabled.
			if options.EnableInterimSegmentIndex && !options.GrowingMmapEnabled && supportInterimIndexDataTypeForLoading(field.GetDataType()) {
				return false
			}
			// Without a usable index, segcore warms raw vectors as the search index.
			var exist bool
			policy, exist = common.GetWarmupPolicyByKey(common.WarmupVectorIndexKey, schema.GetProperties()...)
			if !exist {
				policy = paramtable.Get().QueryNodeCfg.TieredWarmupVectorIndex.GetValue()
			}
		}
		if policy != common.WarmupDisable {
			return false
		}
	}
	return true
}

func getFieldWarmupPolicyForLoading(field *schemapb.FieldSchema) string {
	policy, exist := common.GetWarmupPolicy(field.GetTypeParams()...)
	if exist {
		return policy
	}
	if typeutil.IsVectorType(field.GetDataType()) {
		return paramtable.Get().QueryNodeCfg.TieredWarmupVectorField.GetValue()
	}
	return paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.GetValue()
}

func gpuIndexRequiresGpu(indexParams []*commonpb.KeyValuePair) bool {
	indexParamMap := funcutil.KeyValuePair2Map(indexParams)
	indexType := indexParamMap[common.IndexTypeKey]

	switch indexType {
	case "GPU_CAGRA", "GPU_CUVS_CAGRA":
	case "GPU_BRUTE_FORCE", "GPU_CUVS_BRUTE_FORCE",
		"GPU_IVF_FLAT", "GPU_CUVS_IVF_FLAT",
		"GPU_IVF_PQ", "GPU_CUVS_IVF_PQ":
		return true
	default:
		return false
	}

	err := indexparams.AppendPrepareLoadParams(paramtable.Get(), indexParamMap)
	if err != nil {
		mlog.Warn(context.TODO(), "failed to append prepare load params for gpu index resource check",
			mlog.String("indexType", indexType),
			mlog.Err(err))
	}

	adaptForCPU, ok := indexParamMap["adapt_for_cpu"]
	if ok {
		enabled, err := strconv.ParseBool(adaptForCPU)
		if err == nil && enabled {
			return false
		}
	}
	return true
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

func loadingFieldBinlogMemorySize(fieldBinlog *datapb.FieldBinlog) int64 {
	fieldSize := int64(0)
	for _, binlog := range fieldBinlog.Binlogs {
		fieldSize += binlog.GetMemorySize()
	}

	return fieldSize
}

func fieldBinlogDiskSize(fieldBinlog *datapb.FieldBinlog) int64 {
	fieldSize := int64(0)
	for _, binlog := range fieldBinlog.GetBinlogs() {
		fieldSize += binlog.GetLogSize()
	}
	return fieldSize
}

func loadingFieldBinlogDiskSize(fieldBinlog *datapb.FieldBinlog) int64 {
	fieldSize := int64(0)
	for _, binlog := range fieldBinlog.Binlogs {
		fieldSize += binlog.GetLogSize()
	}

	return fieldSize
}

func applyTieredRatio(value uint64, enabled bool, ratio float64) uint64 {
	if !enabled {
		return value
	}
	return uint64(math.Ceil(float64(value) * ratio))
}
