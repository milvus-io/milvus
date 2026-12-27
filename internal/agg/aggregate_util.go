package agg

import (
	"encoding/binary"
	"fmt"
	"hash"
	"hash/fnv"
	"strings"
	"unsafe"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func NewFieldAccessor(fieldType schemapb.DataType) (FieldAccessor, error) {
	switch fieldType {
	case schemapb.DataType_Bool:
		return newBoolFieldAccessor(), nil
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		return newInt32FieldAccessor(), nil
	case schemapb.DataType_Int64:
		return newInt64FieldAccessor(), nil
	case schemapb.DataType_Timestamptz:
		return newTimestamptzFieldAccessor(), nil
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		return newStringFieldAccessor(), nil
	case schemapb.DataType_Float:
		return newFloat32FieldAccessor(), nil
	case schemapb.DataType_Double:
		return newFloat64FieldAccessor(), nil
	default:
		return nil, merr.WrapErrParameterInvalidMsg("unsupported data type for hasher")
	}
}

type FieldAccessor interface {
	Hash(idx int) uint64
	ValAt(idx int) interface{}
	IsNullAt(idx int) bool
	SetVals(fieldData *schemapb.FieldData)
	RowCount() int
}

// Special hash value for null - using a prime number unlikely to collide
const nullHashValue uint64 = 0x9E3779B97F4A7C15

type Int32FieldAccessor struct {
	vals      []int32
	validData []bool
	hasher    hash.Hash64
	buffer    []byte
}

func (i32Field *Int32FieldAccessor) Hash(idx int) uint64 {
	if idx < 0 || idx >= len(i32Field.vals) {
		panic(fmt.Sprintf("Int32FieldAccessor.Hash: index %d out of range [0,%d)", idx, len(i32Field.vals)))
	}
	if i32Field.IsNullAt(idx) {
		return nullHashValue
	}
	i32Field.hasher.Reset()
	val := i32Field.vals[idx]
	binary.LittleEndian.PutUint32(i32Field.buffer, uint32(val))
	i32Field.hasher.Write(i32Field.buffer)
	ret := i32Field.hasher.Sum64()
	return ret
}

func (i32Field *Int32FieldAccessor) SetVals(fieldData *schemapb.FieldData) {
	i32Field.vals = fieldData.GetScalars().GetIntData().GetData()
	i32Field.validData = typeutil.GetFieldDataValidData(fieldData)
}

func (i32Field *Int32FieldAccessor) RowCount() int {
	return len(i32Field.vals)
}

func (i32Field *Int32FieldAccessor) ValAt(idx int) interface{} {
	return i32Field.vals[idx]
}

func (i32Field *Int32FieldAccessor) IsNullAt(idx int) bool {
	if len(i32Field.validData) == 0 {
		return false // No validity data means all values are valid
	}
	return !i32Field.validData[idx]
}

func newInt32FieldAccessor() FieldAccessor {
	return &Int32FieldAccessor{hasher: fnv.New64a(), buffer: make([]byte, 4)}
}

type Int64FieldAccessor struct {
	vals      []int64
	validData []bool
	hasher    hash.Hash64
	buffer    []byte
}

func (i64Field *Int64FieldAccessor) Hash(idx int) uint64 {
	if idx < 0 || idx >= len(i64Field.vals) {
		panic(fmt.Sprintf("Int64FieldAccessor.Hash: index %d out of range [0,%d)", idx, len(i64Field.vals)))
	}
	if i64Field.IsNullAt(idx) {
		return nullHashValue
	}
	i64Field.hasher.Reset()
	val := i64Field.vals[idx]
	binary.LittleEndian.PutUint64(i64Field.buffer, uint64(val))
	i64Field.hasher.Write(i64Field.buffer)
	return i64Field.hasher.Sum64()
}

func (i64Field *Int64FieldAccessor) SetVals(fieldData *schemapb.FieldData) {
	i64Field.vals = fieldData.GetScalars().GetLongData().GetData()
	i64Field.validData = typeutil.GetFieldDataValidData(fieldData)
}

func (i64Field *Int64FieldAccessor) RowCount() int {
	return len(i64Field.vals)
}

func (i64Field *Int64FieldAccessor) ValAt(idx int) interface{} {
	return i64Field.vals[idx]
}

func (i64Field *Int64FieldAccessor) IsNullAt(idx int) bool {
	if len(i64Field.validData) == 0 {
		return false
	}
	return !i64Field.validData[idx]
}

func newInt64FieldAccessor() FieldAccessor {
	return &Int64FieldAccessor{hasher: fnv.New64a(), buffer: make([]byte, 8)}
}

type TimestamptzFieldAccessor struct {
	vals      []int64
	validData []bool
	hasher    hash.Hash64
	buffer    []byte
}

func (tzField *TimestamptzFieldAccessor) Hash(idx int) uint64 {
	if idx < 0 || idx >= len(tzField.vals) {
		panic(fmt.Sprintf("TimestamptzFieldAccessor.Hash: index %d out of range [0,%d)", idx, len(tzField.vals)))
	}
	if tzField.IsNullAt(idx) {
		return nullHashValue
	}
	tzField.hasher.Reset()
	val := tzField.vals[idx]
	binary.LittleEndian.PutUint64(tzField.buffer, uint64(val))
	tzField.hasher.Write(tzField.buffer)
	return tzField.hasher.Sum64()
}

func (tzField *TimestamptzFieldAccessor) SetVals(fieldData *schemapb.FieldData) {
	tzField.vals = fieldData.GetScalars().GetTimestamptzData().GetData()
	tzField.validData = typeutil.GetFieldDataValidData(fieldData)
}

func (tzField *TimestamptzFieldAccessor) RowCount() int {
	return len(tzField.vals)
}

func (tzField *TimestamptzFieldAccessor) ValAt(idx int) interface{} {
	return tzField.vals[idx]
}

func (tzField *TimestamptzFieldAccessor) IsNullAt(idx int) bool {
	if len(tzField.validData) == 0 {
		return false
	}
	return !tzField.validData[idx]
}

func newTimestamptzFieldAccessor() FieldAccessor {
	return &TimestamptzFieldAccessor{hasher: fnv.New64a(), buffer: make([]byte, 8)}
}

// BoolFieldAccessor
type BoolFieldAccessor struct {
	vals      []bool
	validData []bool
	hasher    hash.Hash64
	buffer    []byte
}

func (boolField *BoolFieldAccessor) Hash(idx int) uint64 {
	if idx < 0 || idx >= len(boolField.vals) {
		panic(fmt.Sprintf("BoolFieldAccessor.Hash: index %d out of range [0,%d)", idx, len(boolField.vals)))
	}
	if boolField.IsNullAt(idx) {
		return nullHashValue
	}
	boolField.hasher.Reset()
	val := boolField.vals[idx]
	if val {
		boolField.buffer[0] = 1
	} else {
		boolField.buffer[0] = 0
	}
	boolField.hasher.Write(boolField.buffer[:1])
	return boolField.hasher.Sum64()
}

func (boolField *BoolFieldAccessor) SetVals(fieldData *schemapb.FieldData) {
	boolField.vals = fieldData.GetScalars().GetBoolData().GetData()
	boolField.validData = typeutil.GetFieldDataValidData(fieldData)
}

func (boolField *BoolFieldAccessor) RowCount() int {
	return len(boolField.vals)
}

func (boolField *BoolFieldAccessor) ValAt(idx int) interface{} {
	return boolField.vals[idx]
}

func (boolField *BoolFieldAccessor) IsNullAt(idx int) bool {
	if len(boolField.validData) == 0 {
		return false
	}
	return !boolField.validData[idx]
}

func newBoolFieldAccessor() FieldAccessor {
	return &BoolFieldAccessor{hasher: fnv.New64a(), buffer: make([]byte, 1)}
}

// Float32FieldAccessor
type Float32FieldAccessor struct {
	vals      []float32
	validData []bool
	hasher    hash.Hash64
	buffer    []byte
}

func (f32FieldAccessor *Float32FieldAccessor) Hash(idx int) uint64 {
	if idx < 0 || idx >= len(f32FieldAccessor.vals) {
		panic(fmt.Sprintf("Float32FieldAccessor.Hash: index %d out of range [0,%d)", idx, len(f32FieldAccessor.vals)))
	}
	if f32FieldAccessor.IsNullAt(idx) {
		return nullHashValue
	}
	f32FieldAccessor.hasher.Reset()
	val := f32FieldAccessor.vals[idx]
	binary.LittleEndian.PutUint32(f32FieldAccessor.buffer, typeutil.Float32ToSortableUint32(val))
	f32FieldAccessor.hasher.Write(f32FieldAccessor.buffer[:4])
	return f32FieldAccessor.hasher.Sum64()
}

func (f32FieldAccessor *Float32FieldAccessor) SetVals(fieldData *schemapb.FieldData) {
	f32FieldAccessor.vals = fieldData.GetScalars().GetFloatData().GetData()
	f32FieldAccessor.validData = typeutil.GetFieldDataValidData(fieldData)
}

func (f32FieldAccessor *Float32FieldAccessor) RowCount() int {
	return len(f32FieldAccessor.vals)
}

func (f32FieldAccessor *Float32FieldAccessor) ValAt(idx int) interface{} {
	return f32FieldAccessor.vals[idx]
}

func (f32FieldAccessor *Float32FieldAccessor) IsNullAt(idx int) bool {
	if len(f32FieldAccessor.validData) == 0 {
		return false
	}
	return !f32FieldAccessor.validData[idx]
}

func newFloat32FieldAccessor() FieldAccessor {
	return &Float32FieldAccessor{hasher: fnv.New64a(), buffer: make([]byte, 4)}
}

// Float64FieldAccessor
type Float64FieldAccessor struct {
	vals      []float64
	validData []bool
	hasher    hash.Hash64
	buffer    []byte
}

func (f64Field *Float64FieldAccessor) Hash(idx int) uint64 {
	if idx < 0 || idx >= len(f64Field.vals) {
		panic(fmt.Sprintf("Float64FieldAccessor.Hash: index %d out of range [0,%d)", idx, len(f64Field.vals)))
	}
	if f64Field.IsNullAt(idx) {
		return nullHashValue
	}
	f64Field.hasher.Reset()
	val := f64Field.vals[idx]
	binary.LittleEndian.PutUint64(f64Field.buffer, typeutil.Float64ToSortableUint64(val))
	f64Field.hasher.Write(f64Field.buffer)
	return f64Field.hasher.Sum64()
}

func (f64Field *Float64FieldAccessor) SetVals(fieldData *schemapb.FieldData) {
	f64Field.vals = fieldData.GetScalars().GetDoubleData().GetData()
	f64Field.validData = typeutil.GetFieldDataValidData(fieldData)
}

func (f64Field *Float64FieldAccessor) RowCount() int {
	return len(f64Field.vals)
}

func (f64Field *Float64FieldAccessor) ValAt(idx int) interface{} {
	return f64Field.vals[idx]
}

func (f64Field *Float64FieldAccessor) IsNullAt(idx int) bool {
	if len(f64Field.validData) == 0 {
		return false
	}
	return !f64Field.validData[idx]
}

func newFloat64FieldAccessor() FieldAccessor {
	return &Float64FieldAccessor{hasher: fnv.New64a(), buffer: make([]byte, 8)}
}

// StringFieldAccessor
type StringFieldAccessor struct {
	vals      []string
	validData []bool
	hasher    hash.Hash64
}

func (stringField *StringFieldAccessor) Hash(idx int) uint64 {
	if idx < 0 || idx >= len(stringField.vals) {
		panic(fmt.Sprintf("StringFieldAccessor.Hash: index %d out of range [0,%d)", idx, len(stringField.vals)))
	}
	if stringField.IsNullAt(idx) {
		return nullHashValue
	}
	stringField.hasher.Reset()
	val := stringField.vals[idx]
	b := unsafe.Slice(unsafe.StringData(val), len(val))
	stringField.hasher.Write(b)
	return stringField.hasher.Sum64()
}

func (stringField *StringFieldAccessor) SetVals(fieldData *schemapb.FieldData) {
	stringField.vals = fieldData.GetScalars().GetStringData().GetData()
	stringField.validData = typeutil.GetFieldDataValidData(fieldData)
}

func (stringField *StringFieldAccessor) RowCount() int {
	return len(stringField.vals)
}

func (stringField *StringFieldAccessor) ValAt(idx int) interface{} {
	return stringField.vals[idx]
}

func (stringField *StringFieldAccessor) IsNullAt(idx int) bool {
	if len(stringField.validData) == 0 {
		return false
	}
	return !stringField.validData[idx]
}

func newStringFieldAccessor() FieldAccessor {
	return &StringFieldAccessor{hasher: fnv.New64a()}
}

type AggregationFieldMap struct {
	minRowBytes, maxOutputSize int64
	physical                   []*planpb.Aggregate
	batchFinalizer             batchFinalizer
	core                       *Core
	keyCount                   int
	resultPositions            []int
	OrderPositions             []int
	batchWidth                 int
	userOriginalOutputFields   []string
}

func (aggMap *AggregationFieldMap) Count() int {
	return len(aggMap.userOriginalOutputFields)
}

func (aggMap *AggregationFieldMap) NameAt(idx int) string {
	return aggMap.userOriginalOutputFields[idx]
}

func NewAggregationFieldMap(originalUserOutputFields []string, groupByFields []string, aggs []LogicalAggregate) (*AggregationFieldMap, error) {
	plan, err := CompileAggregationPlan(aggs)
	if err != nil {
		return nil, err
	}
	return plan.FieldMap(originalUserOutputFields, groupByFields)
}

func (p *AggregationPlan) FieldMap(originalUserOutputFields, groupByFields []string) (*AggregationFieldMap, error) {
	return p.OrderedFieldMap(originalUserOutputFields, groupByFields, len(originalUserOutputFields))
}

// OrderedFieldMap binds sort expressions after the visible projection. Only
// returned columns contribute to the output size and response metadata.
func (p *AggregationPlan) OrderedFieldMap(originalUserOutputFields, groupByFields []string, visible int) (*AggregationFieldMap, error) {
	numGroupingKeys := len(groupByFields)

	groupByFieldMap := make(map[string]int, len(groupByFields))
	for i, field := range groupByFields {
		groupByFieldMap[field] = i
	}

	// ReduceForFinal keeps batch states out of the physical columns, so renumber
	// the scalar refs. Logical positions stay separate from these refs.
	scalar := p.executor
	var batchOutputs []aggregateOutputBinding
	batchNames := make(map[string]int)
	batchIndices := make(map[any]int)
	for _, b := range p.executor.outputs {
		if op, deferred := b.operator.(deferredAggregate); deferred {
			key := op.resultKey()
			idx, ok := batchIndices[key]
			if !ok {
				idx = len(batchOutputs)
				batchIndices[key] = idx
				batchOutputs = append(batchOutputs, b)
			}
			batchNames[b.operator.OriginalName()] = idx
		}
	}
	if len(batchOutputs) > 0 {
		// Preserve the committed physical layout, including private allocations.
		scalar = &Core{outputs: make([]aggregateOutputBinding, 0, len(p.executor.outputs)-len(batchOutputs))}
		positions := make([]uint32, len(p.Physical))
		for i, plan := range p.executor.plans {
			if plan.operator.retain == nil {
				positions[i] = uint32(scalar.width)
				scalar.width++
			}
		}
		for _, b := range p.executor.outputs {
			if _, deferred := b.operator.(deferredAggregate); deferred {
				continue
			}
			b.columns = projectRefs(b.columns, positions)
			scalar.outputs = append(scalar.outputs, b)
		}
	}
	positions := make(map[string]int)
	for i, b := range scalar.outputs {
		name := CanonicalExpression(b.operator.OriginalName())
		if _, ok := positions[name]; ok {
			return nil, merr.WrapErrServiceInternalMsg("duplicate aggregate plan for %s", name)
		}
		positions[name] = numGroupingKeys + i
	}
	for name, i := range batchNames {
		positions[name] = numGroupingKeys + len(scalar.outputs) + i
	}
	batch, err := bindBatchFinalizer(batchOutputs)
	if err != nil {
		return nil, err
	}

	var minRowBytes int64
	resultPositions := make([]int, len(originalUserOutputFields))
	for i, outputField := range originalUserOutputFields {
		outputField = strings.TrimSpace(outputField)
		if idx, exist := groupByFieldMap[outputField]; exist {
			// Group by field maps to a single index
			resultPositions[i] = idx
			if i < visible {
				minRowBytes++
			}
		} else if idx, exist := positions[CanonicalExpression(outputField)]; exist {
			resultPositions[i] = idx
			if i >= visible {
				continue
			}
			// Count repeated projections even when they share physical states.
			pos := idx - numGroupingKeys
			if pos < len(scalar.outputs) {
				minRowBytes += scalar.outputs[pos].operator.MinOutputBytesPerRow()
			} else {
				minRowBytes += batchOutputs[pos-len(scalar.outputs)].operator.MinOutputBytesPerRow()
			}
		} else {
			// Field is neither a group_by field nor an aggregation — reject early.
			// This covers two cases:
			// 1. GROUP BY query: output_fields can only contain group_by columns or aggregation expressions
			// 2. Global aggregation (no GROUP BY): output_fields can only contain aggregation expressions
			//    (e.g., "SELECT count(*), int64 FROM t" is invalid SQL — cannot mix aggregates with raw columns)
			if numGroupingKeys > 0 {
				return nil, merr.WrapErrParameterInvalidMsg(
					"output field '%s' is not allowed: when using GROUP BY, output_fields can only contain "+
						"group_by fields (%v) or aggregation expressions",
					outputField, groupByFields,
				)
			}
			return nil, merr.WrapErrParameterInvalidMsg(
				"output field '%s' is not allowed: when using aggregation functions (e.g., count(*)), "+
					"output_fields can only contain aggregation expressions, not regular columns",
				outputField,
			)
		}
	}

	// Keep the original binding even if a caller later reorders its request.
	physical := make([]*planpb.Aggregate, len(p.Physical))
	for i, col := range p.Physical {
		physical[i] = proto.Clone(col).(*planpb.Aggregate)
	}
	return &AggregationFieldMap{
		minRowBytes:              minRowBytes,
		maxOutputSize:            paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64(),
		core:                     scalar,
		physical:                 physical,
		resultPositions:          resultPositions[:visible],
		OrderPositions:           resultPositions[visible:],
		batchWidth:               len(batchOutputs),
		keyCount:                 numGroupingKeys,
		userOriginalOutputFields: originalUserOutputFields[:visible],
		batchFinalizer:           batch,
	}, nil
}

// bindKey binds the incoming and accumulated key columns once per batch.
// Group identity never depends on an aggregate's representation.
type keyBinding struct {
	equal  func(int, int) bool
	append func(int)
}

func keyOf[T comparable](in []T, valid []bool, out *[]T, f *schemapb.FieldData) keyBinding {
	outValid := typeutil.GetFieldDataValidData(f)
	return keyBinding{
		equal: func(row, g int) bool {
			ok := validAt(valid, row)
			return ok == outValid[g] && (!ok || typeutil.ScalarEqual(in[row], (*out)[g]))
		},
		append: func(row int) {
			ok := validAt(valid, row)
			var x T
			if ok {
				x = in[row]
			}
			*out = append(*out, x)
			outValid = append(outValid, ok)
			typeutil.SetFieldDataValidData(f, outValid)
		},
	}
}

func bindKey(a FieldAccessor, f *schemapb.FieldData) keyBinding {
	x := f.GetScalars()
	switch a := a.(type) {
	case *Int32FieldAccessor:
		return keyOf(a.vals, a.validData, &x.GetIntData().Data, f)
	case *Int64FieldAccessor:
		return keyOf(a.vals, a.validData, &x.GetLongData().Data, f)
	case *TimestamptzFieldAccessor:
		return keyOf(a.vals, a.validData, &x.GetTimestamptzData().Data, f)
	case *Float32FieldAccessor:
		return keyOf(a.vals, a.validData, &x.GetFloatData().Data, f)
	case *Float64FieldAccessor:
		return keyOf(a.vals, a.validData, &x.GetDoubleData().Data, f)
	case *StringFieldAccessor:
		return keyOf(a.vals, a.validData, &x.GetStringData().Data, f)
	case *BoolFieldAccessor:
		return keyOf(a.vals, a.validData, &x.GetBoolData().Data, f)
	default:
		return keyBinding{}
	}
}
