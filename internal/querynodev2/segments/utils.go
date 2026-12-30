package segments

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/metricsutil"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func GetPkField(schema *schemapb.CollectionSchema) *schemapb.FieldSchema {
	for _, field := range schema.GetFields() {
		if field.GetIsPrimaryKey() {
			return field
		}
	}
	return nil
}

// mergeRequestCost merge the costs of request, the cost may come from different worker in same channel
// or different channel in same collection, for now we just choose the part with the highest response time
func mergeRequestCost(requestCosts []*internalpb.CostAggregation) *internalpb.CostAggregation {
	var result *internalpb.CostAggregation
	for _, cost := range requestCosts {
		if result == nil || result.ResponseTime < cost.ResponseTime {
			result = cost
		}
	}

	return result
}

// getSegmentMetricLabel returns the label for segment metrics.
func getSegmentMetricLabel(segment Segment) metricsutil.SegmentLabel {
	return metricsutil.SegmentLabel{
		DatabaseName:  segment.DatabaseName(),
		ResourceGroup: segment.ResourceGroup(),
	}
}

func GetSegmentRelatedDataSize(segment Segment) int64 {
	if segment.Type() == SegmentTypeSealed {
		var localSegment *LocalSegment
		switch seg := segment.(type) {
		case *LocalSegment:
			localSegment = seg
		case *sealedReadState:
			if seg.hasRelatedDataSize {
				return seg.relatedDataSize
			}
			localSegment = seg.parent
		}
		if localSegment != nil && localSegment.relatedDataSize != nil {
			if relatedDataSize := localSegment.relatedDataSize.Load(); relatedDataSize >= 0 {
				return relatedDataSize
			}
		}
		return calculateSegmentLogSize(segment.LoadInfo())
	}
	return segment.MemSize()
}

func calculateSegmentLogSize(segmentLoadInfo *querypb.SegmentLoadInfo) int64 {
	return calculateSegmentLogSizeWithManifest(segmentLoadInfo, nil)
}

func calculateSegmentLogSizeWithManifest(segmentLoadInfo *querypb.SegmentLoadInfo, manifest *packed.LoadManifest) int64 {
	if segmentLoadInfo == nil {
		return 0
	}
	segmentSize := int64(0)

	if len(segmentLoadInfo.BinlogPaths) > 0 {
		for _, fieldBinlog := range segmentLoadInfo.BinlogPaths {
			segmentSize = addSaturatedInt64(segmentSize, getFieldSizeFromFieldBinlog(fieldBinlog))
		}
	} else if manifestPath := segmentLoadInfo.GetManifestPath(); manifestPath != "" && manifest.Matches(manifestPath) {
		segmentSize = addSaturatedInt64(segmentSize, manifest.PhysicalFileSize())
	}

	// Get size of state data
	for _, fieldBinlog := range segmentLoadInfo.Statslogs {
		segmentSize = addSaturatedInt64(segmentSize, getFieldSizeFromFieldBinlog(fieldBinlog))
	}

	// Get size of delete data
	for _, fieldBinlog := range segmentLoadInfo.Deltalogs {
		segmentSize = addSaturatedInt64(segmentSize, getFieldSizeFromFieldBinlog(fieldBinlog))
	}

	return segmentSize
}

func calculateSegmentMemorySize(segmentLoadInfo *querypb.SegmentLoadInfo) int64 {
	if segmentLoadInfo == nil {
		return 0
	}
	hasManifest := segmentLoadInfo.GetManifestPath() != ""
	stats := segmentLoadInfo.GetStats()
	segmentSize := int64(0)

	if len(segmentLoadInfo.BinlogPaths) > 0 {
		for _, fieldBinlog := range segmentLoadInfo.BinlogPaths {
			segmentSize = addSaturatedInt64(segmentSize, getBinlogDataMemorySize(fieldBinlog))
		}
	} else if hasManifest && stats != nil && stats.GetInsertBinlogSize() > 0 {
		segmentSize = addSaturatedInt64(segmentSize, stats.GetInsertBinlogSize())
	}

	if len(segmentLoadInfo.Statslogs) > 0 {
		for _, fieldBinlog := range segmentLoadInfo.Statslogs {
			segmentSize = addSaturatedInt64(segmentSize, getBinlogDataMemorySize(fieldBinlog))
		}
	} else if hasManifest && stats != nil && stats.GetStatsBinlogSize() > 0 {
		segmentSize = addSaturatedInt64(segmentSize, stats.GetStatsBinlogSize())
	}

	deltaSize := int64(0)
	for _, fieldBinlog := range segmentLoadInfo.Deltalogs {
		deltaSize = addSaturatedInt64(deltaSize, getBinlogDataMemorySize(fieldBinlog))
	}
	if hasManifest && stats != nil && stats.GetDeltaBinlogSize() > deltaSize {
		deltaSize = stats.GetDeltaBinlogSize()
	}
	segmentSize = addSaturatedInt64(segmentSize, deltaSize)

	return segmentSize
}

func addSaturatedInt64(a, b int64) int64 {
	if b <= 0 {
		return a
	}
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func getFieldSizeFromFieldBinlog(fieldBinlog *datapb.FieldBinlog) int64 {
	fieldSize := int64(0)
	for _, binlog := range fieldBinlog.Binlogs {
		fieldSize += binlog.LogSize
	}

	return fieldSize
}

func getFieldSchema(schema *schemapb.CollectionSchema, fieldID int64) (*schemapb.FieldSchema, error) {
	for _, field := range schema.Fields {
		if field.FieldID == fieldID {
			return field, nil
		}
	}
	for _, structArrayField := range schema.StructArrayFields {
		for _, subField := range structArrayField.Fields {
			if subField.FieldID == fieldID {
				return subField, nil
			}
		}
	}
	return nil, merr.WrapErrFieldNotFound(fieldID, "not in schema")
}

// Except accepting whether the raw data is loaded in mmap or not, it also affects the stats index such as
// text match index and json key stats index.
func isDataMmapEnable(fieldSchema *schemapb.FieldSchema) bool {
	enableMmap, exist := common.IsMmapDataEnabled(fieldSchema.GetTypeParams()...)
	if exist {
		return enableMmap
	}
	if typeutil.IsVectorType(fieldSchema.GetDataType()) {
		return params.Params.QueryNodeCfg.MmapVectorField.GetAsBool()
	}
	return params.Params.QueryNodeCfg.MmapScalarField.GetAsBool()
}

// getFieldWarmupPolicy returns the warmup policy for field data loading.
// Priority: field TypeParams (propagated from collection-level by QueryCoord, including autoWarmupForNonPKIsolationCollection) > global config
func getFieldWarmupPolicy(fieldSchema *schemapb.FieldSchema) string {
	// Check field TypeParams (collection-level warmup.scalarField/warmup.vectorField
	// and autoWarmupForNonPKIsolationCollection are propagated to field TypeParams by QueryCoord)
	policy, exist := common.GetWarmupPolicy(fieldSchema.GetTypeParams()...)
	if exist {
		return policy
	}
	// Fall back to global config
	if typeutil.IsVectorType(fieldSchema.GetDataType()) {
		return params.Params.QueryNodeCfg.TieredWarmupVectorField.GetValue()
	}
	return params.Params.QueryNodeCfg.TieredWarmupScalarField.GetValue()
}

// getScalarDataWarmupPolicy returns the warmup policy for scalar data, but also include json key stats and text match.
// Priority: field TypeParams (propagated from collection-level by QueryCoord, including autoWarmupForNonPKIsolationCollection) > global config
func getScalarDataWarmupPolicy(fieldSchema *schemapb.FieldSchema) string {
	// Check field TypeParams (collection-level warmup.scalarField and autoWarmupForNonPKIsolationCollection are propagated by QueryCoord)
	policy, exist := common.GetWarmupPolicy(fieldSchema.GetTypeParams()...)
	if exist {
		return policy
	}
	return params.Params.QueryNodeCfg.TieredWarmupScalarField.GetValue()
}

// isExternalCollectionLazyLoad checks if all external fields in the schema can
// avoid eager loading during segment load.
func isExternalCollectionLazyLoad(schema *schemapb.CollectionSchema) bool {
	resolver := typeutil.NewStorageColumnResolver(schema)
	if resolver.IsMilvusTable() && HasExternalPrimaryKey(schema) {
		// Real-PK milvus-table segments always load the source PK column and
		// source insert timestamps eagerly so source deltas preserve
		// delete/reinsert ordering.
		return false
	}
	for _, field := range schema.GetFields() {
		if !resolver.IsSourceDataField(field) {
			continue
		}
		policy := getFieldWarmupPolicy(field)
		if policy != common.WarmupDisable {
			return false
		}
	}
	return true
}

// IsExternalField checks if a field is an external field (data stored externally).
func IsExternalField(field *schemapb.FieldSchema) bool {
	return field.GetExternalField() != ""
}

// HasExternalPrimaryKey reports whether the loaded collection schema uses a
// user primary key instead of the milvus-table virtual primary key.
func HasExternalPrimaryKey(schema *schemapb.CollectionSchema) bool {
	if schema == nil {
		return false
	}
	for _, field := range schema.GetFields() {
		if field.GetIsPrimaryKey() {
			return field.GetName() != common.VirtualPKFieldName
		}
	}
	return false
}
