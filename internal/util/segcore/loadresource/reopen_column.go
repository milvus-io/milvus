package loadresource

import (
	"math"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Saturate intermediate upper bounds. The final peak must fit in the budget.
func reopenProduct(x, y uint64) uint64 {
	if y != 0 && x > math.MaxUint64/y {
		return math.MaxUint64
	}
	return x * y
}

// A V2 selection or a V3 eager/lazy projection may contain only a subset
// of the physical group. Segcore ORs explicit settings within that subset,
// otherwise it uses the vector default if any selected field is a vector.
// Every possible result is therefore also a single-field result. Reserve
// both placements when the summary cannot distinguish the projections.
type reopenPlacement struct {
	heap, mmap bool
}

func (p *reopenPlacement) include(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema, options SegmentLoadingEstimateOptions) {
	mapped := options.MmapScalarField
	if typeutil.IsVectorType(field.GetDataType()) {
		mapped = options.MmapVectorField
	}
	// Match Schema::MmapEnabled and GetBoolFromRepeatedKVs, including
	// explicit false overriding the collection or node default.
	mapped = reopenMmapEnabled(schema.GetProperties(), mapped)
	mapped = reopenMmapEnabled(field.GetTypeParams(), mapped)
	p.heap = p.heap || !mapped
	p.mmap = p.mmap || mapped
}

func reopenMmapEnabled(params []*commonpb.KeyValuePair, fallback bool) bool {
	for _, kv := range params {
		if kv.GetKey() == common.MmapEnabledKey {
			return strings.EqualFold(kv.GetValue(), "true")
		}
	}
	return fallback
}

func (p reopenPlacement) charge(usage *SegmentResourceUsage, size uint64) bool {
	return (!p.heap || addPeak(usage, size, 0)) && (!p.mmap || addPeak(usage, 0, size))
}

type reopenColumnLayout struct {
	placement                reopenPlacement
	arrays                   reopenArrayLayout
	raw, variable, timestamp bool
	bools, sparse, nullable  uint64
}

func chargeReopenColumn(usage *SegmentResourceUsage, schema *schemapb.CollectionSchema, log *datapb.FieldBinlog, options SegmentLoadingEstimateOptions) bool {
	if len(log.GetBinlogs()) == 0 {
		return false
	}
	fields := log.GetChildFields()
	if len(fields) == 0 {
		fields = []int64{log.GetFieldID()}
	}
	var layout reopenColumnLayout
	for _, id := range fields {
		field := typeutil.GetFieldByID(schema, id)
		layout.placement.include(schema, field, options)
		if id == common.TimeStampField || id == common.RowIDField {
			layout.timestamp = layout.timestamp || id == common.TimeStampField
			layout.raw = true
			continue
		}
		// 3.0 may implicitly build a temporary vector index during a raw load.
		if options.EnableInterimSegmentIndex && !options.GrowingMmapEnabled && supportInterimIndexDataTypeForLoading(field.GetDataType()) {
			return false
		}
		switch field.GetDataType() {
		case schemapb.DataType_None, schemapb.DataType_Geometry:
			return false
		case schemapb.DataType_Array:
			if !layout.arrays.add(field) {
				return false
			}
		case schemapb.DataType_Bool:
			layout.bools++
		case schemapb.DataType_SparseFloatVector:
			layout.raw = true
			layout.sparse++
		default:
			layout.raw = true
			layout.variable = layout.variable || doubleMemoryDataType(field.GetDataType())
		}
		if field.GetNullable() && (field.GetDataType() == schemapb.DataType_Bool || field.GetDataType() == schemapb.DataType_SparseFloatVector) {
			layout.nullable++
		}
	}
	for _, binlog := range log.GetBinlogs() {
		if !layout.charge(usage, binlog) {
			return false
		}
	}
	return true
}

func (l *reopenColumnLayout) charge(usage *SegmentResourceUsage, log *datapb.Binlog) bool {
	if log.GetMemorySize() <= 0 || ((l.timestamp || l.bools+l.sparse > 0) && log.GetEntriesNum() <= 0) {
		return false
	}
	// Keep one Arrow decode buffer. In mixed groups the raw sibling sizes
	// are unknown, so preserve the group allowance alongside typed targets.
	size := uint64(log.GetMemorySize())
	if !addPeak(usage, size, 0) || (l.raw && !l.placement.charge(usage, size)) ||
		(l.variable && !addPeak(usage, size, 0)) || !l.arrays.charge(usage, log, l.placement) {
		return false
	}
	rows := uint64(log.GetEntriesNum())
	if l.timestamp && !addPeak(usage, reopenProduct(rows, 8), 0) {
		return false
	}
	// BooleanArray is bit-packed in Arrow, but the chunk stores byte bools.
	if !l.placement.charge(usage, reopenProduct(l.bools, rows)) ||
		!l.placement.charge(usage, reopenProduct(l.nullable, (rows+7)/8)) {
		return false
	}
	if l.sparse > 0 {
		// SparseFloatVectorChunkWriter widens Arrow's uint32 offsets to
		// uint64 and stages string_views and offsets while writing.
		offsets := reopenProduct(l.sparse, rows+1)
		return l.placement.charge(usage, reopenProduct(offsets, 4)) &&
			addPeak(usage, reopenProduct(offsets, 8), 0) &&
			addPeak(usage, reopenProduct(reopenProduct(l.sparse, rows), 16), 0)
	}
	return true
}
