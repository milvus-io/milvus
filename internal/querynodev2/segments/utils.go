package segments

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/metricsutil"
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
		if localSegment, ok := segment.(*LocalSegment); ok {
			if localSegment.relatedDataSize != nil {
				if relatedDataSize := localSegment.relatedDataSize.Load(); relatedDataSize >= 0 {
					return relatedDataSize
				}
			}
		}
		return calculateSegmentLogSize(segment.LoadInfo())
	}
	return segment.MemSize()
}

func calculateSegmentLogSize(segmentLoadInfo *querypb.SegmentLoadInfo) int64 {
	segmentSize := int64(0)

	for _, fieldBinlog := range segmentLoadInfo.BinlogPaths {
		segmentSize += getFieldSizeFromFieldBinlog(fieldBinlog)
	}

	// Get size of state data
	for _, fieldBinlog := range segmentLoadInfo.Statslogs {
		segmentSize += getFieldSizeFromFieldBinlog(fieldBinlog)
	}

	// Get size of delete data
	for _, fieldBinlog := range segmentLoadInfo.Deltalogs {
		segmentSize += getFieldSizeFromFieldBinlog(fieldBinlog)
	}

	return segmentSize
}

func calculateSegmentMemorySize(segmentLoadInfo *querypb.SegmentLoadInfo) int64 {
	segmentSize := int64(0)

	for _, fieldBinlog := range segmentLoadInfo.BinlogPaths {
		segmentSize += getBinlogDataMemorySize(fieldBinlog)
	}

	for _, fieldBinlog := range segmentLoadInfo.Statslogs {
		segmentSize += getBinlogDataMemorySize(fieldBinlog)
	}

	for _, fieldBinlog := range segmentLoadInfo.Deltalogs {
		segmentSize += getBinlogDataMemorySize(fieldBinlog)
	}

	return segmentSize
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

// materializeFieldEvictableSettings normalizes explicit collection and struct
// defaults into field type params before a schema is installed in QueryNode's
// Collection. Keeping this at the schema installation boundary makes Watch,
// Load, and UpdateSchema order-independent while leaving local defaults live.
func materializeFieldEvictableSettings(schema *schemapb.CollectionSchema) *schemapb.CollectionSchema {
	if schema == nil {
		return nil
	}

	scalarDefault, hasScalarDefault := common.GetEvictableByKey(common.EvictableScalarFieldKey, schema.GetProperties()...)
	vectorDefault, hasVectorDefault := common.GetEvictableByKey(common.EvictableVectorFieldKey, schema.GetProperties()...)
	resolve := func(field *schemapb.FieldSchema, inherited bool, hasInherited bool) (bool, bool) {
		if _, explicit := common.IsEvictableEnabled(field.GetTypeParams()...); explicit {
			return false, false
		}
		if hasInherited {
			return inherited, true
		}
		if typeutil.IsVectorType(field.GetDataType()) {
			return vectorDefault, hasVectorDefault
		}
		return scalarDefault, hasScalarDefault
	}
	visit := func(current *schemapb.CollectionSchema, fn func(*schemapb.FieldSchema, bool, bool)) {
		for _, field := range current.GetFields() {
			fn(field, false, false)
		}
		for _, structField := range current.GetStructArrayFields() {
			inherited, hasInherited := common.IsEvictableEnabled(structField.GetTypeParams()...)
			for _, field := range structField.GetFields() {
				fn(field, inherited, hasInherited)
			}
		}
	}

	needsMaterialization := false
	visit(schema, func(field *schemapb.FieldSchema, inherited bool, hasInherited bool) {
		_, shouldAppend := resolve(field, inherited, hasInherited)
		needsMaterialization = needsMaterialization || shouldAppend
	})
	if !needsMaterialization {
		return schema
	}

	materialized := typeutil.Clone(schema)
	visit(materialized, func(field *schemapb.FieldSchema, inherited bool, hasInherited bool) {
		if value, shouldAppend := resolve(field, inherited, hasInherited); shouldAppend {
			field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{
				Key:   common.EvictableKey,
				Value: strconv.FormatBool(value),
			})
		}
	})
	return materialized
}

func isGrowingMmapEnable() bool {
	return params.Params.QueryNodeCfg.GrowingMmapEnabled.GetAsBool()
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
