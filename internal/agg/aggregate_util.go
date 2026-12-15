package agg

import (
	"encoding/binary"
	"fmt"
	"hash"
	"hash/fnv"
	"math"
	"strings"
	"unsafe"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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
	binary.LittleEndian.PutUint32(f32FieldAccessor.buffer, math.Float32bits(val))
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
	binary.LittleEndian.PutUint64(f64Field.buffer, math.Float64bits(val))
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

func AssembleBucket(bucket *Bucket, fieldDatas []*schemapb.FieldData) error {
	colCount := len(fieldDatas)
	for r := 0; r < bucket.RowCount(); r++ {
		row := bucket.RowAt(r)
		if err := AssembleSingleRow(colCount, row, fieldDatas); err != nil {
			return err
		}
	}
	return nil
}

func AssembleSingleRow(colCount int, row *Row, fieldDatas []*schemapb.FieldData) error {
	for c := 0; c < colCount; c++ {
		err := AssembleSingleValue(row.FieldValueAt(c), fieldDatas[c])
		if err != nil {
			return err
		}
	}
	return nil
}

func AssembleSingleValue(fv *FieldValue, fieldData *schemapb.FieldData) error {
	isNull := fv.IsNull()
	// Append validity data (true = valid, false = null)
	typeutil.SetFieldDataValidData(fieldData, append(typeutil.GetFieldDataValidData(fieldData), !isNull))

	// For null values, append zero/default values to maintain array alignment
	if isNull {
		switch fieldData.GetType() {
		case schemapb.DataType_Bool:
			fieldData.GetScalars().GetBoolData().Data = append(fieldData.GetScalars().GetBoolData().GetData(), false)
		case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
			fieldData.GetScalars().GetIntData().Data = append(fieldData.GetScalars().GetIntData().GetData(), 0)
		case schemapb.DataType_Int64:
			fieldData.GetScalars().GetLongData().Data = append(fieldData.GetScalars().GetLongData().GetData(), 0)
		case schemapb.DataType_Timestamptz:
			fieldData.GetScalars().GetTimestamptzData().Data = append(fieldData.GetScalars().GetTimestamptzData().GetData(), 0)
		case schemapb.DataType_Float:
			fieldData.GetScalars().GetFloatData().Data = append(fieldData.GetScalars().GetFloatData().GetData(), 0)
		case schemapb.DataType_Double:
			fieldData.GetScalars().GetDoubleData().Data = append(fieldData.GetScalars().GetDoubleData().GetData(), 0)
		case schemapb.DataType_VarChar, schemapb.DataType_String:
			fieldData.GetScalars().GetStringData().Data = append(fieldData.GetScalars().GetStringData().GetData(), "")
		case schemapb.DataType_Array:
			fieldData.GetScalars().GetArrayData().Data = append(fieldData.GetScalars().GetArrayData().GetData(), &schemapb.ScalarField{})
		default:
			return merr.WrapErrParameterInvalidMsg("unsupported DataType:%d", fieldData.GetType())
		}
		return nil
	}

	// For non-null values, append the actual value
	val := fv.val
	switch fieldData.GetType() {
	case schemapb.DataType_Bool:
		boolVal, ok := val.(bool)
		if !ok {
			return merr.WrapErrServiceInternalMsg("type assertion failed: expected bool, got %T", val)
		}
		fieldData.GetScalars().GetBoolData().Data = append(fieldData.GetScalars().GetBoolData().GetData(), boolVal)
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		intVal, ok := val.(int32)
		if !ok {
			return merr.WrapErrServiceInternalMsg("type assertion failed: expected int32, got %T", val)
		}
		fieldData.GetScalars().GetIntData().Data = append(fieldData.GetScalars().GetIntData().GetData(), intVal)
	case schemapb.DataType_Int64:
		int64Val, ok := val.(int64)
		if !ok {
			return merr.WrapErrServiceInternalMsg("type assertion failed: expected int64, got %T", val)
		}
		fieldData.GetScalars().GetLongData().Data = append(fieldData.GetScalars().GetLongData().GetData(), int64Val)
	case schemapb.DataType_Timestamptz:
		timestampVal, ok := val.(int64)
		if !ok {
			return merr.WrapErrServiceInternalMsg("type assertion failed: expected int64 for Timestamptz, got %T", val)
		}
		fieldData.GetScalars().GetTimestamptzData().Data = append(fieldData.GetScalars().GetTimestamptzData().GetData(), timestampVal)
	case schemapb.DataType_Float:
		floatVal, ok := val.(float32)
		if !ok {
			return merr.WrapErrServiceInternalMsg("type assertion failed: expected float32, got %T", val)
		}
		fieldData.GetScalars().GetFloatData().Data = append(fieldData.GetScalars().GetFloatData().GetData(), floatVal)
	case schemapb.DataType_Double:
		doubleVal, ok := val.(float64)
		if !ok {
			return merr.WrapErrServiceInternalMsg("type assertion failed: expected float64, got %T", val)
		}
		fieldData.GetScalars().GetDoubleData().Data = append(fieldData.GetScalars().GetDoubleData().GetData(), doubleVal)
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		stringVal, ok := val.(string)
		if !ok {
			return merr.WrapErrServiceInternalMsg("type assertion failed: expected string, got %T", val)
		}
		fieldData.GetScalars().GetStringData().Data = append(fieldData.GetScalars().GetStringData().GetData(), stringVal)
	case schemapb.DataType_Array:
		arrayVal, ok := val.(*schemapb.ScalarField)
		if !ok {
			return merr.WrapErrServiceInternalMsg("type assertion failed: expected array ScalarField, got %T", val)
		}
		fieldData.GetScalars().GetArrayData().Data = append(fieldData.GetScalars().GetArrayData().GetData(), arrayVal)
	default:
		return merr.WrapErrParameterInvalidMsg("unsupported DataType:%d", fieldData.GetType())
	}
	return nil
}

type AggregationFieldMap struct {
	percentiles                  []*PercentileAggregate
	percentileSlots              []int
	userOriginalOutputFields     []string
	userOriginalOutputFieldIdxes [][]int // Each user output field can map to multiple field indices (e.g., avg maps to sum and count)
}

// EmptyOutput resolves the projected names and types with the same finalizers
// as a populated result. It also supplies typed columns for an empty page.
func (aggMap *AggregationFieldMap) EmptyOutput(reducer *GroupAggReducer) ([]*schemapb.FieldData, error) {
	fields, err := reducer.emptyFields()
	if err != nil {
		return nil, err
	}
	return aggMap.Finalize(fields)
}

func (aggMap *AggregationFieldMap) Count() int {
	return len(aggMap.userOriginalOutputFields)
}

// IndexAt returns the first index for the given user output field index.
// For avg this returns the sum index, and for variance aggregations the mean index.
// For backward compatibility, this method is kept.
func (aggMap *AggregationFieldMap) IndexAt(idx int) int {
	if len(aggMap.userOriginalOutputFieldIdxes[idx]) > 0 {
		return aggMap.userOriginalOutputFieldIdxes[idx][0]
	}
	return -1
}

// IndexesAt returns all indices for the given user output field index.
// For avg aggregation, this returns the sum and count indices, and for variance
// aggregations the mean, count and m2 indices.
// For other aggregations, this returns a slice with a single index.
func (aggMap *AggregationFieldMap) IndexesAt(idx int) []int {
	return aggMap.userOriginalOutputFieldIdxes[idx]
}

func (aggMap *AggregationFieldMap) NameAt(idx int) string {
	return aggMap.userOriginalOutputFields[idx]
}

func NewAggregationFieldMap(originalUserOutputFields []string, groupByFields []string, aggs []AggregateBase) (*AggregationFieldMap, error) {
	numGroupingKeys := len(groupByFields)

	groupByFieldMap := make(map[string]int, len(groupByFields))
	for i, field := range groupByFields {
		groupByFieldMap[field] = i
	}

	// Build a map from originalName to all indices (for avg, this will include both sum and count indices)
	aggFieldMap := make(map[string][]int, len(aggs))
	scalarIndex := numGroupingKeys
	for _, agg := range aggs {
		if _, ok := agg.(*PercentileAggregate); ok {
			continue
		}
		originalName := agg.OriginalName()
		idx := scalarIndex
		scalarIndex++

		// Check if this aggregate is part of an avg or variance aggregation
		var partial bool
		switch a := agg.(type) {
		case *SumAggregate:
			partial = a.partial
		case *CountAggregate:
			partial = a.partial
		case *varianceSlotAggregate:
			partial = true
		}

		if partial {
			// For avg and variance aggregates, all state columns share the same originalName
			// Add this index to the list for this originalName
			aggFieldMap[originalName] = append(aggFieldMap[originalName], idx)
		} else {
			// For non-avg aggregates, each originalName maps to a single index
			aggFieldMap[originalName] = []int{idx}
		}
	}

	percentiles := make([]*PercentileAggregate, 0)
	percentileSlots := make([]int, 0)
	physicalSlot := 0
	physicalPercentileSlots := make(map[int64]int)
	for _, aggregate := range aggs {
		percentile, ok := aggregate.(*PercentileAggregate)
		if !ok {
			physicalSlot++
			continue
		}
		slot, exists := physicalPercentileSlots[percentile.fieldID]
		if !exists {
			slot = physicalSlot
			physicalPercentileSlots[percentile.fieldID] = slot
			physicalSlot++
		}
		if _, exists := aggFieldMap[percentile.originalName]; exists {
			continue
		}
		aggFieldMap[percentile.originalName] = []int{scalarIndex + len(percentiles)}
		percentiles = append(percentiles, percentile)
		percentileSlots = append(percentileSlots, slot)
	}
	userOriginalOutputFieldIdxes := make([][]int, len(originalUserOutputFields))
	for i, outputField := range originalUserOutputFields {
		outputField = strings.TrimSpace(outputField)
		if idx, exist := groupByFieldMap[outputField]; exist {
			// Group by field maps to a single index
			userOriginalOutputFieldIdxes[i] = []int{idx}
		} else if indices, exist := aggFieldMap[outputField]; exist {
			// Aggregate field may map to multiple indices (for avg: sum and count)
			userOriginalOutputFieldIdxes[i] = indices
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

	return &AggregationFieldMap{
		userOriginalOutputFields:     originalUserOutputFields,
		userOriginalOutputFieldIdxes: userOriginalOutputFieldIdxes,
		percentiles:                  percentiles,
		percentileSlots:              percentileSlots,
	}, nil
}

// Finalize builds the user output fields from the reduced state columns: avg
// from sum and count, a variance function from count and m2, and any other
// field from its single column.
func (aggMap *AggregationFieldMap) Finalize(cols []*schemapb.FieldData) ([]*schemapb.FieldData, error) {
	out := make([]*schemapb.FieldData, aggMap.Count())
	for i, idxs := range aggMap.userOriginalOutputFieldIdxes {
		name := aggMap.userOriginalOutputFields[i]
		_, op, _ := MatchAggregationExpression(name)
		variance := op == kVarPop || op == kVarSamp || op == kStddevPop || op == kStddevSamp
		var fd *schemapb.FieldData
		var err error
		switch {
		case op == kAvg && len(idxs) == 2:
			fd, err = ComputeAvgFromSumAndCount(cols[idxs[0]], cols[idxs[1]])
		case variance && len(idxs) == 3:
			fd, err = ComputeVarianceFromCountAndM2(op, cols[idxs[1]], cols[idxs[2]])
		case op != kAvg && !variance && len(idxs) == 1:
			fd = cols[idxs[0]]
		default:
			err = merr.WrapErrServiceInternalMsg("output field %s has %d state columns", name, len(idxs))
		}
		if err != nil {
			return nil, merr.Wrapf(err, "failed to finalize output field %s", name)
		}
		fd.FieldName = name
		out[i] = fd
	}
	return out, nil
}

// ComputeAvgFromSumAndCount computes average from sum and count field data.
// It takes sumFieldData and countFieldData, computes avg = sum / count for each row,
// and returns a new Double FieldData containing the average values.
func ComputeAvgFromSumAndCount(sumFieldData *schemapb.FieldData, countFieldData *schemapb.FieldData) (*schemapb.FieldData, error) {
	if sumFieldData == nil || countFieldData == nil {
		return nil, merr.WrapErrServiceInternalMsg("sumFieldData and countFieldData cannot be nil")
	}

	sumType := sumFieldData.GetType()
	countType := countFieldData.GetType()

	if countType != schemapb.DataType_Int64 {
		return nil, merr.WrapErrParameterInvalidMsg("count field must be Int64 type, got %s", countType.String())
	}

	countData := countFieldData.GetScalars().GetLongData().GetData()

	// Create result FieldData with Double type
	result := &schemapb.FieldData{
		Type: schemapb.DataType_Double,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_DoubleData{
					DoubleData: &schemapb.DoubleArray{},
				},
			},
		},
	}

	sumValid := typeutil.GetFieldDataValidData(sumFieldData)
	countValid := typeutil.GetFieldDataValidData(countFieldData)
	var values []float64
	var validity []bool
	var err error
	switch sumType {
	case schemapb.DataType_Int64:
		values, validity, err = computeAvgValues(sumFieldData.GetScalars().GetLongData().GetData(), countData, sumValid, countValid)
	case schemapb.DataType_Double:
		values, validity, err = computeAvgValues(sumFieldData.GetScalars().GetDoubleData().GetData(), countData, sumValid, countValid)
	default:
		return nil, merr.WrapErrParameterInvalidMsg("unsupported sum field type for avg computation: %s", sumType.String())
	}
	if err != nil {
		return nil, err
	}
	result.GetScalars().GetDoubleData().Data = values
	typeutil.SetFieldDataValidData(result, validity)
	return result, nil
}

// ComputeVarianceFromCountAndM2 finalizes var_pop, var_samp, stddev_pop or
// stddev_samp from the reduced count and m2 columns of a variance aggregate.
// Rows with no values, or with 1 value for the sample functions, are NULL.
func ComputeVarianceFromCountAndM2(op string, countFieldData *schemapb.FieldData,
	m2FieldData *schemapb.FieldData,
) (*schemapb.FieldData, error) {
	counts := countFieldData.GetScalars().GetLongData().GetData()
	m2s := m2FieldData.GetScalars().GetDoubleData().GetData()
	m2Valid := typeutil.GetFieldDataValidData(m2FieldData)
	if countFieldData.GetType() != schemapb.DataType_Int64 || m2FieldData.GetType() != schemapb.DataType_Double ||
		len(counts) != len(m2s) {
		return nil, merr.WrapErrServiceInternalMsg("invalid variance state: count %s with %d rows, m2 %s with %d rows",
			countFieldData.GetType(), len(counts), m2FieldData.GetType(), len(m2s))
	}
	sample := op == kVarSamp || op == kStddevSamp
	data := make([]float64, len(counts))
	valid := make([]bool, len(counts))
	for i, n := range counts {
		if n == 0 || (sample && n == 1) {
			continue
		}
		if n < 0 || !(m2s[i] >= 0) || (len(m2Valid) > 0 && !m2Valid[i]) {
			return nil, merr.WrapErrServiceInternalMsg("invalid variance state at row %d: count %d, m2 %v", i, n, m2s[i])
		}
		denom := float64(n)
		if sample {
			denom--
		}
		data[i], valid[i] = m2s[i]/denom, true
		if op == kStddevPop || op == kStddevSamp {
			data[i] = math.Sqrt(data[i])
		}
	}
	result := &schemapb.FieldData{
		Type: schemapb.DataType_Double,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: data}},
			},
		},
	}
	typeutil.SetFieldDataValidData(result, valid)
	return result, nil
}

func computeAvgValues[T int64 | float64](sums []T, counts []int64, sumValid, countValid []bool) ([]float64, []bool, error) {
	if len(sums) != len(counts) {
		return nil, nil, merr.WrapErrParameterInvalidMsg("sum and count field data must have the same length, got sum:%d, count:%d", len(sums), len(counts))
	}
	values := make([]float64, len(counts))
	validity := make([]bool, len(counts))
	for i, count := range counts {
		// Match terminateAvg: a group with no contributors has no average.
		// Keep its row and a dense placeholder; validity distinguishes it from 0.
		if count == 0 || (len(sumValid) > 0 && !sumValid[i]) || (len(countValid) > 0 && !countValid[i]) {
			continue
		}
		values[i] = float64(sums[i]) / float64(count)
		validity[i] = true
	}
	return values, validity, nil
}
