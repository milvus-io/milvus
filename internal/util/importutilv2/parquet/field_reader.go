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

package parquet

import (
	"context"
	"fmt"
	"math"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"golang.org/x/exp/constraints"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/internal/util/nullutil"
	pkgcommon "github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/parameterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/timestamptz"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// columnReader is where a FieldReader gets the data of its column from: a
// pqarrow.ColumnReader for a Parquet file, or an arrowColumn.
type columnReader interface {
	NextBatch(size int64) (*arrow.Chunked, error)
	Field() *arrow.Field
	Release()
}

type FieldReader struct {
	columnIndex  int
	columnReader columnReader

	dim            int
	field          *schemapb.FieldSchema
	sparseIsString bool

	// timezone is the collection's default timezone
	timezone string

	// structReader is non-nil when Struct Array field exists
	structReader *StructFieldReader

	// destination is set only on the local copy used by appendNext.
	destination storage.FieldData
}

func NewFieldReader(ctx context.Context, reader *pqarrow.FileReader, columnIndex int, field *schemapb.FieldSchema, timezone string) (*FieldReader, error) {
	columnReader, err := reader.GetColumn(ctx, columnIndex)
	if err != nil {
		return nil, err
	}
	cr, err := newFieldReader(columnReader, columnIndex, field, timezone)
	if err != nil {
		columnReader.Release()
		return nil, err
	}
	return cr, nil
}

func newFieldReader(column columnReader, columnIndex int, field *schemapb.FieldSchema, timezone string) (*FieldReader, error) {
	var dim int64 = 1
	if typeutil.IsVectorType(field.GetDataType()) && !typeutil.IsSparseFloatVectorType(field.GetDataType()) {
		var err error
		dim, err = typeutil.GetDim(field)
		if err != nil {
			return nil, err
		}
	}

	// set a flag here to know whether a sparse vector is stored as JSON-format string or parquet struct
	// because we don't intend to check it every time the Next() is called
	sparseIsString := true
	if field.GetDataType() == schemapb.DataType_SparseFloatVector {
		_, sparseIsString = IsValidSparseVectorSchema(column.Field().Type)
	}

	cr := &FieldReader{
		columnIndex:    columnIndex,
		columnReader:   column,
		dim:            int(dim),
		field:          field,
		sparseIsString: sparseIsString,
		timezone:       timezone,
	}
	return cr, nil
}

// wrapParquetErr classifies a failure raised while decoding one column's data.
//
// A Milvus error keeps its code and retry class: the retryable reader in front
// of the decoder maps transient object-store faults to typed IO errors, and
// Arrow wraps them with %w, so a persistent outage must stay retriable. Any
// other error is a property of the immutable file -- a corrupt data page, a
// bad dictionary, an invalid JSON/WKT value -- which a retry cannot fix, so it
// becomes a terminal input error like the header/footer checks.
func wrapParquetErr(err error) error {
	if err == nil {
		return nil
	}
	if merr.IsMilvusError(err) {
		return err
	}
	return common.WrapDecodeErr(err, "read column data")
}

// appendNext lets column decoders fill the unused tail of the destination.
// AppendRows commits the lengths, validity and memory accounting together
// after validation. A failed decode never changes the visible rows.
func (c FieldReader) appendNext(dst storage.FieldData, count int64) (bool, error) {
	c.destination = dst
	data, valid, err := c.Next(count)
	if err != nil || data == nil {
		return false, err
	}
	return true, dst.AppendRows(data, valid)
}

func columnValues[T any](c *FieldReader, count int) []T {
	if c.destination != nil {
		if values, ok := c.destination.GetDataRows().([]T); ok && cap(values)-len(values) >= count {
			return values[len(values):]
		}
	}
	return make([]T, 0, count)
}

func columnValidity(c *FieldReader, count int64) []bool {
	if c.destination != nil {
		valid := c.destination.GetValidData()
		if int64(cap(valid)-len(valid)) >= count {
			return valid[len(valid):]
		}
	}
	return make([]bool, 0, count)
}

func (c *FieldReader) Next(count int64) (any, any, error) {
	data, validData, err := c.next(count)
	return data, validData, wrapParquetErr(err)
}

func (c *FieldReader) next(count int64) (any, any, error) {
	// Check if this FieldReader wraps a StructFieldReader
	if c.structReader != nil {
		return c.structReader.Next(count)
	}

	switch c.field.GetDataType() {
	case schemapb.DataType_Bool:
		if c.field.GetNullable() || c.field.GetDefaultValue() != nil {
			return ReadNullableBoolData(c, count)
		}
		data, err := ReadBoolData(c, count)
		return data, nil, err
	case schemapb.DataType_Int8:
		if c.field.GetNullable() || c.field.GetDefaultValue() != nil {
			return ReadNullableIntegerOrFloatData[int8](c, count)
		}
		data, err := ReadIntegerOrFloatData[int8](c, count)
		return data, nil, err
	case schemapb.DataType_Int16:
		if c.field.GetNullable() || c.field.GetDefaultValue() != nil {
			return ReadNullableIntegerOrFloatData[int16](c, count)
		}
		data, err := ReadIntegerOrFloatData[int16](c, count)
		return data, nil, err
	case schemapb.DataType_Int32:
		if c.field.GetNullable() || c.field.GetDefaultValue() != nil {
			return ReadNullableIntegerOrFloatData[int32](c, count)
		}
		data, err := ReadIntegerOrFloatData[int32](c, count)
		return data, nil, err
	case schemapb.DataType_Int64:
		if c.field.GetNullable() || c.field.GetDefaultValue() != nil {
			return ReadNullableIntegerOrFloatData[int64](c, count)
		}
		data, err := ReadIntegerOrFloatData[int64](c, count)
		return data, nil, err
	case schemapb.DataType_Float:
		if c.field.GetNullable() || c.field.GetDefaultValue() != nil {
			data, validData, err := ReadNullableIntegerOrFloatData[float32](c, count)
			if err != nil {
				return nil, nil, err
			}
			if data == nil {
				return nil, nil, nil
			}
			return data, validData, typeutil.VerifyFloats32(data.([]float32))
		}
		data, err := ReadIntegerOrFloatData[float32](c, count)
		if err != nil {
			return nil, nil, err
		}
		if data == nil {
			return nil, nil, nil
		}
		return data, nil, typeutil.VerifyFloats32(data.([]float32))
	case schemapb.DataType_Double:
		if c.field.GetNullable() || c.field.GetDefaultValue() != nil {
			data, validData, err := ReadNullableIntegerOrFloatData[float64](c, count)
			if err != nil {
				return nil, nil, err
			}
			if data == nil {
				return nil, nil, nil
			}
			return data, validData, typeutil.VerifyFloats64(data.([]float64))
		}
		data, err := ReadIntegerOrFloatData[float64](c, count)
		if err != nil {
			return nil, nil, err
		}
		if data == nil {
			return nil, nil, nil
		}
		return data, nil, typeutil.VerifyFloats64(data.([]float64))
	case schemapb.DataType_VarChar, schemapb.DataType_String, schemapb.DataType_Text:
		if c.field.GetNullable() || c.field.GetDefaultValue() != nil {
			return ReadNullableStringData(c, count)
		}
		isVarcharField := c.field.GetDataType() != schemapb.DataType_Text
		data, err := ReadStringData(c, count, isVarcharField)
		return data, nil, err
	case schemapb.DataType_JSON:
		// json has not support default_value
		if c.field.GetNullable() {
			return ReadNullableJSONData(c, count)
		}
		data, err := ReadJSONData(c, count)
		return data, nil, err
	case schemapb.DataType_Geometry:
		if c.field.GetNullable() || c.field.GetDefaultValue() != nil {
			return ReadNullableGeometryData(c, count)
		}
		data, err := ReadGeometryData(c, count)
		return data, nil, err
	case schemapb.DataType_Timestamptz:
		if c.field.GetNullable() || c.field.GetDefaultValue() != nil {
			return ReadNullableTimestamptzData(c, count)
		}
		data, err := ReadTimestamptzData(c, count)
		return data, nil, err
	case schemapb.DataType_BinaryVector:
		return c.readByteVectors(count)
	case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		if !isFP16BF16FloatArrowType(c.columnReader.Field().Type) {
			return c.readByteVectors(count)
		}
		if c.field.GetNullable() {
			return ReadNullableFP16BF16FloatVectorData(c, count)
		}
		data, err := ReadFP16BF16FloatVectorData(c, count)
		return data, nil, err
	case schemapb.DataType_FloatVector:
		if c.field.GetNullable() {
			return ReadNullableFloatVectorData(c, count)
		}
		data, err := ReadIntegerOrFloatFlatData[float32](c, count)
		if err != nil {
			return nil, nil, err
		}
		if data == nil {
			return nil, nil, nil
		}
		return data, nil, typeutil.VerifyFloats32(data)
	case schemapb.DataType_SparseFloatVector:
		if c.field.GetNullable() {
			return ReadNullableSparseFloatVectorData(c, count)
		}
		data, err := ReadSparseFloatVectorData(c, count)
		return data, nil, err
	case schemapb.DataType_Int8Vector:
		if c.field.GetNullable() {
			return ReadNullableInt8VectorData(c, count)
		}
		data, err := ReadIntegerOrFloatFlatData[int8](c, count)
		if err != nil {
			return nil, nil, err
		}
		if data == nil {
			return nil, nil, nil
		}
		return data, nil, nil
	case schemapb.DataType_Array:
		if c.field.GetElementNullable() {
			chunked, err := c.columnReader.NextBatch(count)
			if err != nil {
				return nil, nil, err
			}
			defer chunked.Release()
			if chunked.Len() == 0 {
				return nil, nil, nil
			}
			return readScalarArrayRows(chunked, c.field, nil)
		}
		// array has not supported default_value
		if c.field.GetNullable() {
			return ReadNullableArrayData(c, count)
		}
		data, err := ReadArrayData(c, count)
		return data, nil, err
	case schemapb.DataType_ArrayOfVector:
		if c.field.GetNullable() {
			return ReadNullableVectorArrayData(c, count)
		}
		data, err := ReadVectorArrayData(c, count)
		return data, nil, err
	default:
		return nil, nil, merr.WrapErrImportFailedMsg("unsupported data type '%s' for field '%s'",
			c.field.GetDataType().String(), c.field.GetName())
	}
}

func ReadBoolData(pcr *FieldReader, count int64) (any, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, err
	}
	defer chunked.Release()
	data := columnValues[bool](pcr, int(count))
	for _, chunk := range chunked.Chunks() {
		dataNums := chunk.Data().Len()
		if chunk.NullN() > 0 {
			return nil, WrapNullRowErr(pcr.field)
		}
		boolReader, ok := chunk.(*array.Boolean)

		if !ok {
			return nil, WrapTypeErr(pcr.field, chunk.DataType().Name())
		}
		for i := 0; i < dataNums; i++ {
			data = append(data, boolReader.Value(i))
		}
	}
	if len(data) == 0 {
		return nil, nil
	}
	return data, nil
}

func fillWithDefaultValueImpl[T any](array []T, value T, validData []bool, field *schemapb.FieldSchema) (any, []bool, error) {
	rowNum := len(validData)
	for i, v := range validData {
		if !v {
			array[i] = value
		}
	}
	if !typeutil.IsVectorType(field.GetDataType()) {
		if field.GetNullable() {
			for i := range validData {
				validData[i] = true
			}
		} else {
			validData = []bool{}
		}
	}

	err := nullutil.CheckValidData(validData, field, rowNum)
	if err != nil {
		return nil, nil, err
	}
	return array, validData, nil
}

func ReadNullableBoolData(pcr *FieldReader, count int64) (any, []bool, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()
	data := columnValues[bool](pcr, int(count))
	validData := columnValidity(pcr, count)
	for _, chunk := range chunked.Chunks() {
		dataNums := chunk.Data().Len()
		boolReader, ok := chunk.(*array.Boolean)
		if !ok {
			// the chunk type may be *array.Null if the data in chunk is all null
			_, ok := chunk.(*array.Null)
			if !ok {
				return nil, nil, WrapTypeErr(pcr.field, chunk.DataType().Name())
			}
			validData = append(validData, make([]bool, dataNums)...)
			data = append(data, make([]bool, dataNums)...)
		} else {
			for i := 0; i < dataNums; i++ {
				valid := boolReader.IsValid(i)
				validData = append(validData, valid)
				data = append(data, valid && boolReader.Value(i))
			}
		}
	}
	if len(data) == 0 {
		return nil, nil, nil
	}
	if pcr.field.GetDefaultValue() != nil {
		defaultValue := pcr.field.GetDefaultValue().GetBoolData()
		return fillWithDefaultValueImpl(data, defaultValue, validData, pcr.field)
	}
	return data, validData, nil
}

func ReadIntegerOrFloatData[T constraints.Integer | constraints.Float](pcr *FieldReader, count int64) (any, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, err
	}
	defer chunked.Release()
	data := columnValues[T](pcr, int(count))
	for _, chunk := range chunked.Chunks() {
		dataNums := chunk.Data().Len()
		if chunk.NullN() > 0 {
			return nil, WrapNullRowErr(pcr.field)
		}
		switch chunk.DataType().ID() {
		case arrow.INT8:
			int8Reader := chunk.(*array.Int8)
			for i := 0; i < dataNums; i++ {
				data = append(data, T(int8Reader.Value(i)))
			}
		case arrow.INT16:
			int16Reader := chunk.(*array.Int16)
			for i := 0; i < dataNums; i++ {
				data = append(data, T(int16Reader.Value(i)))
			}
		case arrow.INT32:
			int32Reader := chunk.(*array.Int32)
			for i := 0; i < dataNums; i++ {
				data = append(data, T(int32Reader.Value(i)))
			}
		case arrow.INT64:
			int64Reader := chunk.(*array.Int64)
			for i := 0; i < dataNums; i++ {
				data = append(data, T(int64Reader.Value(i)))
			}
		case arrow.FLOAT32:
			float32Reader := chunk.(*array.Float32)
			for i := 0; i < dataNums; i++ {
				data = append(data, T(float32Reader.Value(i)))
			}
		case arrow.FLOAT64:
			float64Reader := chunk.(*array.Float64)
			for i := 0; i < dataNums; i++ {
				data = append(data, T(float64Reader.Value(i)))
			}
		default:
			return nil, WrapTypeErr(pcr.field, chunk.DataType().Name())
		}
	}
	if len(data) == 0 {
		return nil, nil
	}
	return data, nil
}

// appendNullableNumbers appends the values of a column, with 0 for a null row. What the
// column holds for a null row can be anything, such as the NaN of a pandas table.
func appendNullableNumbers[T, V constraints.Integer | constraints.Float](data []T, validData []bool, column arrow.Array, values []V) ([]T, []bool) {
	for i, value := range values {
		valid := column.IsValid(i)
		validData = append(validData, valid)
		if !valid {
			value = 0
		}
		data = append(data, T(value))
	}
	return data, validData
}

func ReadNullableIntegerOrFloatData[T constraints.Integer | constraints.Float](pcr *FieldReader, count int64) (any, []bool, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()
	data := columnValues[T](pcr, int(count))
	validData := columnValidity(pcr, count)
	for _, chunk := range chunked.Chunks() {
		switch column := chunk.(type) {
		case *array.Int8:
			data, validData = appendNullableNumbers(data, validData, column, column.Int8Values())
		case *array.Int16:
			data, validData = appendNullableNumbers(data, validData, column, column.Int16Values())
		case *array.Int32:
			data, validData = appendNullableNumbers(data, validData, column, column.Int32Values())
		case *array.Int64:
			data, validData = appendNullableNumbers(data, validData, column, column.Int64Values())
		case *array.Float32:
			data, validData = appendNullableNumbers(data, validData, column, column.Float32Values())
		case *array.Float64:
			data, validData = appendNullableNumbers(data, validData, column, column.Float64Values())
		case *array.Null:
			// the chunk type may be *array.Null if the data in chunk is all null
			validData = append(validData, make([]bool, column.Len())...)
			data = append(data, make([]T, column.Len())...)
		default:
			return nil, nil, WrapTypeErr(pcr.field, chunk.DataType().Name())
		}
	}
	if len(data) == 0 {
		return nil, nil, nil
	}

	if pcr.field.GetDefaultValue() != nil {
		defaultValue, err := nullutil.GetDefaultValue(pcr.field)
		if err != nil {
			// won't happen
			return nil, nil, err
		}
		return fillWithDefaultValueImpl(data, defaultValue.(T), validData, pcr.field)
	}
	return data, validData, nil
}

// This method returns a []map[string]arrow.Array
// map[string]arrow.Array represents a struct
// For example 1:
//
//	  struct {
//		 name string
//	     age  int
//	  }
//
// The ReadStructData() will return a list like:
//
//	  [
//		 {"name": ["a", "b", "c"], "age": [4, 5, 6]},
//	     {"name": ["e", "f"], "age": [7, 8]}
//	  ]
//
// Value type of "name" is array.String, value type of "age" is array.Int32
// The length of the list is equal to the length of chunked.Chunks()
//
// For sparse vector, the map[string]arrow.Array is like {"indices": array.List, "values": array.List}
// For example 2:
//
//	  struct {
//		 indices []uint32
//	     values  []float32
//	  }
//
// The ReadStructData() will return a list like:
//
//	  [
//		 {"indices": [[1, 2, 3], [4, 5], [6, 7]], "values": [[0.1, 0.2, 0.3], [0.4, 0.5], [0.6, 0.7]]},
//	     {"indices": [[8], [9, 10]], "values": [[0.8], [0.9, 1.0]]}
//	  ]
//
// Value type of "indices" is array.List, element type is array.Uint32
// Value type of "values" is array.List, element type is array.Float32
// The length of the list is equal to the length of chunked.Chunks()
// The caller owns a reference to each returned child array.
func ReadStructData(pcr *FieldReader, count int64) ([]map[string]arrow.Array, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, err
	}
	defer chunked.Release()
	data := make([]map[string]arrow.Array, 0, len(chunked.Chunks()))
	for _, chunk := range chunked.Chunks() {
		structReader, ok := chunk.(*array.Struct)
		if !ok {
			return nil, WrapTypeErr(pcr.field, chunk.DataType().Name())
		}
		if structReader.NullN() > 0 {
			return nil, WrapNullRowErr(pcr.field)
		}

		structType := structReader.DataType().(*arrow.StructType)
		st := make(map[string]arrow.Array)
		for k, field := range structType.Fields() {
			st[field.Name] = structReader.Field(k)
		}
		data = append(data, st)
	}
	if len(data) == 0 {
		return nil, nil
	}
	for _, fields := range data {
		for _, child := range fields {
			child.Retain()
		}
	}
	return data, nil
}

// ReadNullableStructData returns retained child arrays for non-null rows.
func ReadNullableStructData(pcr *FieldReader, count int64) ([]map[string]arrow.Array, []bool, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()
	data := make([]map[string]arrow.Array, 0, len(chunked.Chunks()))
	validData := columnValidity(pcr, count)

	for _, chunk := range chunked.Chunks() {
		structReader, ok := chunk.(*array.Struct)
		if !ok {
			return nil, nil, WrapTypeErr(pcr.field, chunk.DataType().Name())
		}

		structType := structReader.DataType().(*arrow.StructType)
		rows := structReader.Len()
		// Sparse storage: only store valid rows' data
		for i := 0; i < rows; i++ {
			validData = append(validData, !structReader.IsNull(i))
			if !structReader.IsNull(i) {
				st := make(map[string]arrow.Array)
				for k, field := range structType.Fields() {
					st[field.Name] = structReader.Field(k)
				}
				data = append(data, st)
			}
		}
	}
	if len(data) == 0 && len(validData) == 0 {
		return nil, nil, nil
	}
	for _, fields := range data {
		for _, child := range fields {
			child.Retain()
		}
	}
	return data, validData, nil
}

func ReadStringData(pcr *FieldReader, count int64, isVarcharField bool) (any, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, err
	}
	defer chunked.Release()
	data := columnValues[string](pcr, int(count))
	var maxLength int64
	if isVarcharField {
		maxLength, err = parameterutil.GetMaxLength(pcr.field)
		if err != nil {
			return nil, err
		}
	}
	for _, chunk := range chunked.Chunks() {
		dataNums := chunk.Data().Len()
		if chunk.NullN() > 0 {
			return nil, WrapNullRowErr(pcr.field)
		}
		stringReader, ok := chunk.(*array.String)
		if !ok {
			return nil, WrapTypeErr(pcr.field, chunk.DataType().Name())
		}
		values := string(stringReader.ValueBytes())
		offsets := stringReader.ValueOffsets()
		for i := 0; i < dataNums; i++ {
			value := values[offsets[i]-offsets[0] : offsets[i+1]-offsets[0]]
			if isVarcharField {
				if err = common.CheckValidString(value, maxLength, pcr.field); err != nil {
					return nil, err
				}
			}
			data = append(data, value)
		}
	}
	if len(data) == 0 {
		return nil, nil
	}
	return data, nil
}

// readRawStringDataFromParquet handles the low-level logic of reading string chunks
// from the Parquet column, extracting data, validity mask, and performing VARCHAR length checks.
// It returns the raw string data and the corresponding validity mask.
func readRawStringDataFromParquet(pcr *FieldReader, count int64) ([]string, []bool, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()
	dataType := pcr.field.GetDataType()
	data := columnValues[string](pcr, int(count))
	validData := columnValidity(pcr, count)
	var maxLength int64
	isVarcharField := typeutil.IsStringType(dataType) && !typeutil.IsTextType(dataType)
	if isVarcharField {
		maxLength, err = parameterutil.GetMaxLength(pcr.field)
		if err != nil {
			return nil, nil, err
		}
	}
	for _, chunk := range chunked.Chunks() {
		dataNums := chunk.Data().Len()
		stringReader, ok := chunk.(*array.String)
		if !ok {
			// the chunk type may be *array.Null if the data in chunk is all null
			_, ok := chunk.(*array.Null)
			if !ok {
				return nil, nil, WrapTypeErr(pcr.field, chunk.DataType().Name())
			}
			validData = append(validData, make([]bool, dataNums)...)
			data = append(data, make([]string, dataNums)...)
		} else {
			validData = append(validData, bytesToValidData(dataNums, stringReader.NullBitmapBytes())...)
			values := string(stringReader.ValueBytes())
			offsets := stringReader.ValueOffsets()
			for i := 0; i < dataNums; i++ {
				if stringReader.IsNull(i) {
					data = append(data, "")
					continue
				}
				value := values[offsets[i]-offsets[0] : offsets[i+1]-offsets[0]]
				if isVarcharField {
					if err = common.CheckValidString(value, maxLength, pcr.field); err != nil {
						return nil, nil, err
					}
				}
				data = append(data, value)
			}
		}
	}
	if len(data) != len(validData) {
		return nil, nil, merr.WrapErrParameterInvalid(len(data), len(validData), "length of data is not equal to length of valid_data")
	}
	if len(data) == 0 {
		return nil, nil, nil
	}
	return data, validData, nil
}

func ReadNullableStringData(pcr *FieldReader, count int64) (any, []bool, error) {
	// Delegate I/O, Arrow iteration, and VARCHAR validation to the helper function.
	data, validData, err := readRawStringDataFromParquet(pcr, count)
	if err != nil {
		return nil, nil, err
	}
	if data == nil {
		return nil, nil, nil
	}
	if pcr.field.GetDefaultValue() != nil {
		// Fill default values for standard string fields (VARCHAR, String, Geometry).
		defaultValue := pcr.field.GetDefaultValue().GetStringData()
		// Assuming fillWithDefaultValueImpl is available
		return fillWithDefaultValueImpl(data, defaultValue, validData, pcr.field)
	}

	// Return raw data for convertible types or non-defaulted fields.
	return data, validData, nil
}

// validateJSONRow validates one row of raw JSON bytes: it must be valid JSON and,
// for the dynamic field, a JSON object. The dynamic parse goes straight into the
// map because being a JSON object already implies valid JSON, so one parse
// covers both checks and no row is parsed twice.
func validateJSONRow(field *schemapb.FieldSchema, str string) error {
	if field.GetIsDynamic() {
		var obj map[string]interface{}
		return json.Unmarshal([]byte(str), &obj)
	}
	var value interface{}
	return json.Unmarshal([]byte(str), &value)
}

func ReadJSONData(pcr *FieldReader, count int64) (any, error) {
	// JSON field read data from string array Parquet
	data, err := ReadStringData(pcr, count, false)
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, nil
	}
	byteArr := make([][]byte, 0)
	for _, str := range data.([]string) {
		if err = validateJSONRow(pcr.field, str); err != nil {
			return nil, err
		}
		byteArr = append(byteArr, []byte(str))
	}
	return byteArr, nil
}

func ReadNullableJSONData(pcr *FieldReader, count int64) (any, []bool, error) {
	// JSON field read data from string array Parquet
	data, validData, err := readRawStringDataFromParquet(pcr, count)
	if err != nil {
		return nil, nil, err
	}
	if data == nil {
		return nil, nil, nil
	}
	byteArr := make([][]byte, 0)
	defaultValue := []byte(nil)
	for i, str := range data {
		if !validData[i] {
			byteArr = append(byteArr, defaultValue)
			continue
		}
		if err = validateJSONRow(pcr.field, str); err != nil {
			return nil, nil, err
		}
		byteArr = append(byteArr, []byte(str))
	}
	return byteArr, validData, nil
}

// ReadNullableTimestamptzData reads Timestamptz data from the Parquet column,
// handling nullability by parsing the time string and converting it to the internal int64 format.
func ReadNullableTimestamptzData(pcr *FieldReader, count int64) (any, []bool, error) {
	// 1. Read the raw data as strings from the underlying Parquet column.
	// This is because Timestamptz data is initially stored as strings in the insertion layer
	// or represented as strings in the Parquet file for ease of parsing/validation.
	data, validData, err := readRawStringDataFromParquet(pcr, count)
	if err != nil {
		return nil, nil, err
	}
	// If no data was read (e.g., end of file), return nil.
	if data == nil {
		return nil, nil, nil
	}

	// 2. Initialize the target array for internal int64 timestamps (UTC microseconds).
	int64Ts := make([]int64, 0, len(data))

	// 3. Iterate over the string array and convert each timestamp.
	for i, strValue := range data {
		// Check the validity mask: If it's null, append the zero value (0) and continue.
		if !validData[i] {
			int64Ts = append(int64Ts, 0)
			continue
		}

		// Convert the ISO 8601 string to int64 (UTC microseconds).
		// The pcr.timezone is used as the default timezone if the string (strValue)
		// does not contain an explicit UTC offset (e.g., "+08:00").
		tz, err := timestamptz.ValidateAndReturnUnixMicroTz(strValue, pcr.timezone)
		if err != nil {
			return nil, nil, err
		}
		int64Ts = append(int64Ts, tz)
	}
	if pcr.field.GetDefaultValue() != nil {
		defaultValue := pcr.field.GetDefaultValue().GetTimestamptzData()
		return fillWithDefaultValueImpl(int64Ts, defaultValue, validData, pcr.field)
	}
	return int64Ts, validData, nil
}

// ReadTimestamptzData reads non-nullable Timestamptz data from the Parquet column.
// It assumes all values are present (non-null) and converts them to the internal int64 format.
func ReadTimestamptzData(pcr *FieldReader, count int64) (any, error) {
	// Read the raw data as strings. Since this is a non-nullable field, we use ReadStringData.
	data, err := ReadStringData(pcr, count, false)
	if err != nil {
		return nil, err
	}
	// If no data was read (e.g., end of file), return nil.
	if data == nil {
		return nil, nil
	}

	int64Ts := make([]int64, 0, len(data.([]string)))
	for _, strValue := range data.([]string) {
		// Convert the ISO 8601 string to int64 (UTC microseconds).
		// The pcr.timezone is used as the default if the string lacks an explicit offset.
		tz, err := timestamptz.ValidateAndReturnUnixMicroTz(strValue, pcr.timezone)
		if err != nil {
			return nil, err
		}
		int64Ts = append(int64Ts, tz)
	}

	// Return the converted int64 array.
	return int64Ts, nil
}

func ReadNullableGeometryData(pcr *FieldReader, count int64) (any, []bool, error) {
	// Geometry field read data from string array Parquet
	data, validData, err := readRawStringDataFromParquet(pcr, count)
	if err != nil {
		return nil, nil, err
	}
	if data == nil {
		return nil, nil, nil
	}
	wkbValues := make([][]byte, len(data))
	for i, wktValue := range data {
		if !validData[i] {
			continue
		}
		wkbValue, err := pkgcommon.ConvertWKTToWKB(wktValue)
		if err != nil {
			return nil, nil, err
		}
		wkbValues[i] = wkbValue
	}
	if pcr.field.GetDefaultValue() != nil {
		defaultValue, err := pkgcommon.ConvertWKTToWKB(pcr.field.GetDefaultValue().GetStringData())
		if err != nil {
			return nil, nil, merr.WrapErrImportSysFailedMsg("invalid default value for geometry field %s", pcr.field.GetName())
		}
		return fillWithDefaultValueImpl(wkbValues, defaultValue, validData, pcr.field)
	}
	return wkbValues, validData, nil
}

func ReadGeometryData(pcr *FieldReader, count int64) (any, error) {
	// Geometry field read data from string array Parquet
	data, err := ReadStringData(pcr, count, false)
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, nil
	}

	wkbValues := make([][]byte, 0)
	for _, wktValue := range data.([]string) {
		wkbValue, err := pkgcommon.ConvertWKTToWKB(wktValue)
		if err != nil {
			return nil, err
		}
		wkbValues = append(wkbValues, wkbValue)
	}
	return wkbValues, nil
}

// Binary vectors and packed FP16/BF16 share the same byte layout. Null
// rows contribute a validity bit but no bytes.
func (c *FieldReader) readByteVectors(count int64) (any, any, error) {
	width, err := expectedVectorListLength(c.dim, c.field.GetDataType(), arrow.UINT8)
	if err != nil {
		return nil, nil, err
	}
	chunked, err := c.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()
	// A fixed width is part of the type, even for an empty or all-null batch.
	if fixed, ok := chunked.DataType().(*arrow.FixedSizeListType); ok && fixed.Len() != width {
		return nil, nil, merr.WrapErrImportFailedMsg("vector row width mismatch: field %s, expected %d bytes but got %d bytes", c.field.GetName(), width, fixed.Len())
	}
	if chunked.Len() == 0 {
		return nil, nil, nil
	}

	nullable := c.field.GetNullable()
	if !nullable && chunked.NullN() > 0 {
		return nil, nil, WrapNullRowErr(c.field)
	}
	// Only non-null vectors occupy bytes. Bound the reservation by the input
	// buffers in case the rows are shorter than the schema declares.
	packedBytes := uint64(chunked.Len()-chunked.NullN()) * uint64(width)
	var inputBytes uint64
	for _, chunk := range chunked.Chunks() {
		inputBytes += chunk.Data().SizeInBytes()
	}
	data := columnValues[byte](c, int(min(packedBytes, inputBytes)))
	var valid []bool
	if nullable {
		valid = columnValidity(c, int64(chunked.Len()))
	}
	widthMismatch := func(row int, got int64) error {
		return merr.WrapErrImportFailedMsg("vector row width mismatch: field %s, row %d, expected %d bytes but got %d bytes", c.field.GetName(), row, width, got)
	}
	nextRow := 0
	for _, chunk := range chunked.Chunks() {
		firstRow := nextRow
		nextRow += chunk.Len()
		if chunk.Len() == 0 {
			continue
		}
		if chunk.DataType().ID() == arrow.NULL {
			valid = append(valid, make([]bool, chunk.Len())...)
			continue
		}

		binary, ok := chunk.(*array.Binary)
		var list *listLikeArray
		var values *array.Uint8
		if !ok {
			list, err = newListLikeArray(chunk, c.field)
			if err != nil {
				return nil, nil, err
			}
			values, ok = list.ListValues().(*array.Uint8)
			if !ok {
				return nil, nil, WrapTypeErr(c.field, list.ListValues().DataType().Name())
			}
			if !nullable && canBulkCopyUint8ListValues(list, values) {
				if i, got := list.firstWidthMismatch(width); i >= 0 {
					return nil, nil, widthMismatch(firstRow+i, got)
				}
				start, _ := list.ValueOffsets(0)
				_, end := list.ValueOffsets(list.Len() - 1)
				data = append(data, values.Uint8Values()[start:end]...)
				continue
			}
		}
		for i := range chunk.Len() {
			if nullable {
				present := chunk.IsValid(i)
				valid = append(valid, present)
				if !present {
					continue
				}
			}
			var row []byte
			if binary != nil {
				row = binary.Value(i)
				if len(row) != int(width) {
					return nil, nil, widthMismatch(firstRow+i, int64(len(row)))
				}
			} else {
				start, end := list.ValueOffsets(i)
				if end-start != int64(width) {
					return nil, nil, widthMismatch(firstRow+i, end-start)
				}
				if hasNullInRange(values, start, end) {
					return nil, nil, WrapNullElementErr(c.field)
				}
				row = values.Uint8Values()[start:end]
			}
			data = append(data, row...)
		}
	}
	if !nullable {
		return data, nil, nil
	}
	return data, valid, nil
}

// Only inspect children of the current row. A null parent may hide arbitrary values.
func hasNullInRange(values arrow.Array, start, end int64) bool {
	if values.NullN() == 0 {
		return false
	}
	for i := start; i < end; i++ {
		if values.IsNull(int(i)) {
			return true
		}
	}
	return false
}

func parseSparseFloatRowVector(str string) ([]byte, uint32, error) {
	rowVec, err := typeutil.CreateSparseFloatRowFromJSON([]byte(str))
	if err != nil {
		return nil, 0, merr.WrapErrImportFailedMsg("Invalid JSON string for SparseFloatVector: '%s', err = %v", str, err)
	}
	return rowVec, uint32(typeutil.SparseFloatRowDim(rowVec)), nil
}

// Validate the original index before narrowing. MaxUint32 is reserved
// because the sparse dimension is the largest index plus one.
func sparseRowIndices[T constraints.Integer](src []T, row int) ([]uint32, error) {
	// SortSparseFloatRow leaves its inputs intact, so uint32 indices can stay in Arrow.
	indices, borrowed := any(src).([]uint32)
	if !borrowed {
		indices = make([]uint32, len(src))
	}
	for i, idx := range src {
		if idx < 0 || uint64(idx) >= math.MaxUint32 {
			return nil, merr.WrapErrImportFailedMsg(
				"invalid sparse vector index %d at row %d, element %d: expected 0 <= index < %d",
				idx, row, i, uint64(math.MaxUint32))
		}
		if !borrowed {
			indices[i] = uint32(idx)
		}
	}
	return indices, nil
}

// parseSparseFloatVectorStructRow reads a non-null struct with two list children.
func parseSparseFloatVectorStructRow(st map[string]arrow.Array, row int) ([]byte, uint32, error) {
	indices, ok1 := st[sparseVectorIndice]
	values, ok2 := st[sparseVectorValues]
	if !ok1 || !ok2 {
		return nil, 0, merr.WrapErrImportFailed("Invalid parquet struct for SparseFloatVector: 'indices' or 'values' missed")
	}

	indicesList, ok1 := indices.(*array.List)
	valuesList, ok2 := values.(*array.List)
	if !ok1 || !ok2 {
		return nil, 0, merr.WrapErrImportFailed("Invalid parquet struct for SparseFloatVector: 'indices' or 'values' is not list")
	}

	// Len() is the number of rows in this row group
	if indices.Len() != values.Len() {
		msg := fmt.Sprintf("Invalid parquet struct for SparseFloatVector: number of rows of 'indices' and 'values' mismatched, '%d' vs '%d'", indices.Len(), values.Len())
		return nil, 0, merr.WrapErrImportFailed(msg)
	}
	if row < 0 || row >= indicesList.Len() {
		msg := fmt.Sprintf("Invalid parquet struct for SparseFloatVector: row index %d out of range, rows=%d", row, indicesList.Len())
		return nil, 0, merr.WrapErrImportFailed(msg)
	}
	if indicesList.IsNull(row) || valuesList.IsNull(row) {
		return nil, 0, merr.WrapErrImportFailed("Invalid parquet struct for SparseFloatVector: 'indices' or 'values' is null for a valid sparse row")
	}

	// A skipped null row can leave the two lists at different offsets.
	indexStart, indexEnd := indicesList.ValueOffsets(row)
	valueStart, valueEnd := valuesList.ValueOffsets(row)
	if indexEnd-indexStart != valueEnd-valueStart {
		return nil, 0, merr.WrapErrImportFailedMsg(
			"Invalid parquet struct for SparseFloatVector: number of elements of 'indices' and 'values' mismatched, '%d' vs '%d'",
			indexEnd-indexStart, valueEnd-valueStart)
	}

	indexData, valueData := indicesList.ListValues(), valuesList.ListValues()
	if hasNullInRange(indexData, indexStart, indexEnd) {
		return nil, 0, merr.WrapErrImportFailedMsg("null index in sparse vector at row %d", row)
	}
	if hasNullInRange(valueData, valueStart, valueEnd) {
		return nil, 0, merr.WrapErrImportFailedMsg("null value in sparse vector at row %d", row)
	}

	var rowIndices []uint32
	var err error
	switch a := indexData.(type) {
	case *array.Int32:
		rowIndices, err = sparseRowIndices(a.Int32Values()[indexStart:indexEnd], row)
	case *array.Uint32:
		rowIndices, err = sparseRowIndices(a.Uint32Values()[indexStart:indexEnd], row)
	case *array.Int64:
		rowIndices, err = sparseRowIndices(a.Int64Values()[indexStart:indexEnd], row)
	case *array.Uint64:
		rowIndices, err = sparseRowIndices(a.Uint64Values()[indexStart:indexEnd], row)
	default:
		return nil, 0, merr.WrapErrImportFailedMsg("Invalid parquet struct for SparseFloatVector: index type must be uint32/int32/uint64/int64 but actual type is '%s'", indexData.DataType().Name())
	}
	if err != nil {
		return nil, 0, err
	}

	var rowValues []float32
	switch a := valueData.(type) {
	case *array.Float32:
		rowValues = a.Float32Values()[valueStart:valueEnd]
	case *array.Float64:
		rowValues = make([]float32, len(rowIndices))
		for i, v := range a.Float64Values()[valueStart:valueEnd] {
			// Narrowing can round an out-of-range weight to zero or MaxFloat32.
			if v < 0 {
				return nil, 0, merr.WrapErrImportFailedMsg("negative value in sparse vector at row %d, element %d", row, i)
			}
			if v > math.MaxFloat32 {
				return nil, 0, merr.WrapErrImportFailedMsg("value exceeds float32 range in sparse vector at row %d, element %d", row, i)
			}
			rowValues[i] = float32(v)
		}
	default:
		return nil, 0, merr.WrapErrImportFailedMsg("Invalid parquet struct for SparseFloatVector: value type must be float32 or float64 but actual type is '%s'", valueData.DataType().Name())
	}

	// ensure the indices is sorted
	sortedIndices, sortedValues := typeutil.SortSparseFloatRow(rowIndices, rowValues)
	rowVec := typeutil.CreateSparseFloatRow(sortedIndices, sortedValues)
	if err := typeutil.ValidateSparseFloatRows(rowVec); err != nil {
		return nil, 0, err
	}

	return rowVec, uint32(typeutil.SparseFloatRowDim(rowVec)), nil
}

func parseSparseFloatVectorStructs(structs []map[string]arrow.Array) ([][]byte, uint32, error) {
	byteArr := make([][]byte, 0)
	maxDim := uint32(0)
	for _, st := range structs {
		indices, ok := st[sparseVectorIndice]
		if !ok {
			return nil, 0, merr.WrapErrImportFailed("Invalid parquet struct for SparseFloatVector: 'indices' or 'values' missed")
		}
		for i := 0; i < indices.Len(); i++ {
			rowVec, rowMaxDim, err := parseSparseFloatVectorStructRow(st, i)
			if err != nil {
				return byteArr, maxDim, err
			}
			if rowMaxDim > maxDim {
				maxDim = rowMaxDim
			}
			byteArr = append(byteArr, rowVec)
		}
	}
	return byteArr, maxDim, nil
}

func ReadSparseFloatVectorData(pcr *FieldReader, count int64) (any, error) {
	// read sparse vector from JSON-format string
	if pcr.sparseIsString {
		data, err := ReadStringData(pcr, count, false)
		if err != nil {
			return nil, err
		}
		if data == nil {
			return nil, nil
		}

		byteArr := make([][]byte, 0, count)
		maxDim := uint32(0)

		for _, str := range data.([]string) {
			rowVec, rowMaxIdx, err := parseSparseFloatRowVector(str)
			if err != nil {
				return nil, err
			}

			byteArr = append(byteArr, rowVec)
			if rowMaxIdx > maxDim {
				maxDim = rowMaxIdx
			}
		}

		return &storage.SparseFloatVectorFieldData{
			SparseFloatArray: schemapb.SparseFloatArray{
				Dim:      int64(maxDim),
				Contents: byteArr,
			},
		}, nil
	}

	// read sparse vector from parquet struct
	data, err := ReadStructData(pcr, count)
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, nil
	}

	defer func() {
		for _, fields := range data {
			for _, child := range fields {
				child.Release()
			}
		}
	}()
	byteArr, maxDim, err := parseSparseFloatVectorStructs(data)
	if err != nil {
		return nil, err
	}

	return &storage.SparseFloatVectorFieldData{
		SparseFloatArray: schemapb.SparseFloatArray{
			Dim:      int64(maxDim),
			Contents: byteArr,
		},
	}, nil
}

func ReadNullableSparseFloatVectorData(pcr *FieldReader, count int64) (any, []bool, error) {
	if pcr.sparseIsString {
		data, validData, err := ReadNullableStringData(pcr, count)
		if err != nil {
			return nil, nil, err
		}
		if data == nil {
			return nil, nil, nil
		}

		// Sparse storage: only store valid rows' data
		byteArr := make([][]byte, 0, count)
		maxDim := uint32(0)

		for i, str := range data.([]string) {
			if validData[i] {
				rowVec, rowMaxIdx, err := parseSparseFloatRowVector(str)
				if err != nil {
					return nil, nil, err
				}
				byteArr = append(byteArr, rowVec)
				if rowMaxIdx > maxDim {
					maxDim = rowMaxIdx
				}
			}
		}

		return &storage.SparseFloatVectorFieldData{
			SparseFloatArray: schemapb.SparseFloatArray{
				Dim:      int64(maxDim),
				Contents: byteArr,
			},
			ValidData: validData,
			Nullable:  true,
		}, validData, nil
	}

	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()
	if chunked == nil || len(chunked.Chunks()) == 0 {
		return nil, nil, nil
	}

	// Sparse storage: only store valid rows' data
	byteArr := make([][]byte, 0, count)
	validData := columnValidity(pcr, count)
	maxDim := uint32(0)

	for _, chunk := range chunked.Chunks() {
		structReader, ok := chunk.(*array.Struct)
		if !ok {
			return nil, nil, WrapTypeErr(pcr.field, chunk.DataType().Name())
		}

		structType := structReader.DataType().(*arrow.StructType)
		st := make(map[string]arrow.Array)
		for k, field := range structType.Fields() {
			st[field.Name] = structReader.Field(k)
		}

		for i := 0; i < structReader.Len(); i++ {
			valid := !structReader.IsNull(i)
			validData = append(validData, valid)
			if !valid {
				continue
			}
			rowVec, rowMaxDim, err := parseSparseFloatVectorStructRow(st, i)
			if err != nil {
				return nil, nil, err
			}
			byteArr = append(byteArr, rowVec)
			if rowMaxDim > maxDim {
				maxDim = rowMaxDim
			}
		}
	}
	if len(validData) == 0 {
		return nil, nil, nil
	}

	return &storage.SparseFloatVectorFieldData{
		SparseFloatArray: schemapb.SparseFloatArray{
			Dim:      int64(maxDim),
			Contents: byteArr,
		},
		ValidData: validData,
		Nullable:  true,
	}, validData, nil
}

func ReadBoolArrayData(pcr *FieldReader, count int64) (any, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, err
	}
	defer chunked.Release()
	data := make([][]bool, 0, count)
	for _, chunk := range chunked.Chunks() {
		if chunk.NullN() > 0 {
			// Array field is not nullable, but some arrays are null
			return nil, WrapNullRowErr(pcr.field)
		}
		listReader, err := newListLikeArray(chunk, pcr.field)
		if err != nil {
			return nil, err
		}
		err = readBoolListLikeData(pcr.field, listReader, func(arr []bool, valid bool) {
			data = append(data, arr)
		})
		if err != nil {
			return nil, err
		}
	}
	if len(data) == 0 {
		return nil, nil
	}
	return data, nil
}

func ReadNullableBoolArrayData(pcr *FieldReader, count int64) (any, []bool, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()
	data := make([][]bool, 0, count)
	validData := columnValidity(pcr, count)
	for _, chunk := range chunked.Chunks() {
		if _, ok := chunk.(*array.Null); ok {
			// the chunk type may be *array.Null if the data in chunk is all null
			dataNums := chunk.Data().Len()
			validData = append(validData, make([]bool, dataNums)...)
			data = append(data, make([][]bool, dataNums)...)
		} else {
			listReader, err := newListLikeArray(chunk, pcr.field)
			if err != nil {
				return nil, nil, err
			}
			err = readBoolListLikeData(pcr.field, listReader, func(arr []bool, valid bool) {
				data = append(data, arr)
				validData = append(validData, valid)
			})
			if err != nil {
				return nil, nil, err
			}
		}
	}
	if len(data) != len(validData) {
		return nil, nil, merr.WrapErrParameterInvalid(len(data), len(validData), "length of data is not equal to length of valid_data")
	}
	if len(data) == 0 {
		return nil, nil, nil
	}
	return data, validData, nil
}

func ReadIntegerOrFloatArrayData[T constraints.Integer | constraints.Float](pcr *FieldReader, count int64) (any, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, err
	}
	defer chunked.Release()
	data := make([][]T, 0, count)

	for _, chunk := range chunked.Chunks() {
		if chunk.NullN() > 0 {
			// Array field is not nullable, but some arrays are null
			return nil, WrapNullRowErr(pcr.field)
		}
		listReader, err := newListLikeArray(chunk, pcr.field)
		if err != nil {
			return nil, err
		}
		dataType := pcr.field.GetDataType()
		if typeutil.IsVectorType(dataType) {
			if err = checkListLikeVectorAligned(listReader, pcr.dim, dataType); err != nil {
				return nil, merr.WrapErrImportFailedMsg("length of vector is not aligned: %s, data type: %s", err.Error(), dataType.String())
			}
		}
		if err = readIntegerOrFloatListLikeData(pcr.field, listReader, func(arr []T, valid bool) {
			data = append(data, arr)
		}); err != nil {
			return nil, err
		}
	}
	if len(data) == 0 {
		return nil, nil
	}
	return data, nil
}

// denseVectorCapacity counts elements, not bytes: Arrow may store a narrower
// numeric type. Cap each reservation by the available values until the row
// widths are checked. Null rows only need a validity bit.
func denseVectorCapacity(chunked *arrow.Chunked, dim int) int {
	var elements int
	for _, chunk := range chunked.Chunks() {
		list, ok := chunk.(array.ListLike)
		if !ok || !isArrowArithmeticType(list.ListValues().DataType().ID()) {
			continue
		}
		elements += min((list.Len()-list.NullN())*dim, list.ListValues().Len())
	}
	return elements
}

// ReadIntegerOrFloatFlatData reads list-like vector columns directly into one
// flat slice, avoiding the per-row slices and the flatten pass.
func ReadIntegerOrFloatFlatData[T constraints.Integer | constraints.Float](pcr *FieldReader, count int64) ([]T, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, err
	}
	defer chunked.Release()
	data := columnValues[T](pcr, denseVectorCapacity(chunked, pcr.dim))

	for _, chunk := range chunked.Chunks() {
		if chunk.NullN() > 0 {
			return nil, WrapNullRowErr(pcr.field)
		}
		listReader, err := newListLikeArray(chunk, pcr.field)
		if err != nil {
			return nil, err
		}
		dataType := pcr.field.GetDataType()
		if typeutil.IsVectorType(dataType) {
			if err = checkListLikeVectorAligned(listReader, pcr.dim, dataType); err != nil {
				return nil, merr.WrapErrImportFailedMsg("length of vector is not aligned: %s, data type: %s", err.Error(), dataType.String())
			}
		}
		if data, err = appendFlatIntegerOrFloatListLike(pcr.field, listReader, data); err != nil {
			return nil, err
		}
	}
	if len(data) == 0 {
		return nil, nil
	}
	return data, nil
}

func ReadNullableIntegerOrFloatArrayData[T constraints.Integer | constraints.Float](pcr *FieldReader, count int64) (any, []bool, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()
	data := make([][]T, 0, count)
	validData := columnValidity(pcr, count)

	for _, chunk := range chunked.Chunks() {
		if _, ok := chunk.(*array.Null); ok {
			// the chunk type may be *array.Null if the data in chunk is all null
			dataNums := chunk.Data().Len()
			validData = append(validData, make([]bool, dataNums)...)
			data = append(data, make([][]T, dataNums)...)
		} else {
			listReader, err := newListLikeArray(chunk, pcr.field)
			if err != nil {
				return nil, nil, err
			}
			dataType := pcr.field.GetDataType()
			if typeutil.IsVectorType(dataType) {
				if err = checkListLikeVectorAligned(listReader, pcr.dim, dataType); err != nil {
					return nil, nil, merr.WrapErrImportFailedMsg("length of vector is not aligned: %s, data type: %s", err.Error(), dataType.String())
				}
			}
			if err = readIntegerOrFloatListLikeData(pcr.field, listReader, func(arr []T, valid bool) {
				data = append(data, arr)
				validData = append(validData, valid)
			}); err != nil {
				return nil, nil, err
			}
		}
	}
	if len(data) != len(validData) {
		return nil, nil, merr.WrapErrParameterInvalid(len(data), len(validData), "length of data is not equal to length of valid_data")
	}
	if len(data) == 0 {
		return nil, nil, nil
	}
	return data, validData, nil
}

func ReadNullableFloatVectorData(pcr *FieldReader, count int64) (any, []bool, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()
	data := columnValues[float32](pcr, denseVectorCapacity(chunked, pcr.dim))
	validData := columnValidity(pcr, int64(chunked.Len()))

	for _, chunk := range chunked.Chunks() {
		if _, ok := chunk.(*array.Null); ok {
			// the chunk type may be *array.Null if the data in chunk is all null
			dataNums := chunk.Data().Len()
			validData = append(validData, make([]bool, dataNums)...)
			continue
		}
		listReader, err := newListLikeArray(chunk, pcr.field)
		if err != nil {
			return nil, nil, err
		}

		dataType := pcr.field.GetDataType()
		if err = checkListLikeVectorAligned(listReader, pcr.dim, dataType); err != nil {
			return nil, nil, merr.WrapErrImportFailedMsg("length of vector is not aligned: %s, data type: %s", err.Error(), dataType.String())
		}

		// Use the same numeric conversions as required vectors, skipping null rows.
		values := listReader.ListValues()
		floats, native := values.(*array.Float32)
		bulk := native && values.NullN() == 0
		var getElement func(int) (float32, error)
		if !bulk {
			getElement, err = integerOrFloatElementGetter[float32](pcr.field, values)
			if err != nil {
				return nil, nil, err
			}
		}
		for i := range listReader.Len() {
			valid := !listReader.IsNull(i)
			validData = append(validData, valid)
			if !valid {
				continue
			}
			start, end := listReader.ValueOffsets(i)
			if bulk {
				data = append(data, floats.Float32Values()[start:end]...)
				continue
			}
			for j := start; j < end; j++ {
				value, err := getElement(int(j))
				if err != nil {
					return nil, nil, err
				}
				data = append(data, value)
			}
		}
	}
	if len(data) == 0 && len(validData) == 0 {
		return nil, nil, nil
	}
	return data, validData, typeutil.VerifyFloats32(data)
}

func isFP16BF16FloatArrowType(dataType arrow.DataType) bool {
	switch dataType.ID() {
	case arrow.LIST:
		elemType := dataType.(*arrow.ListType).Elem().ID()
		return elemType == arrow.FLOAT32 || elemType == arrow.FLOAT64
	case arrow.FIXED_SIZE_LIST:
		elemType := dataType.(*arrow.FixedSizeListType).Elem().ID()
		return elemType == arrow.FLOAT32 || elemType == arrow.FLOAT64
	default:
		return false
	}
}

func ReadFP16BF16FloatVectorData(pcr *FieldReader, count int64) (any, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, err
	}
	defer chunked.Release()
	data := columnValues[byte](pcr, denseVectorCapacity(chunked, pcr.dim)*2)
	for _, chunk := range chunked.Chunks() {
		if chunk.NullN() > 0 {
			return nil, WrapNullRowErr(pcr.field)
		}
		listReader, err := newListLikeArray(chunk, pcr.field)
		if err != nil {
			return nil, err
		}
		if err = listReader.checkWidth(int32(pcr.dim)); err != nil {
			return nil, merr.WrapErrImportFailedMsg("length of vector is not aligned: %s, data type: %s", err.Error(), pcr.field.GetDataType().String())
		}
		floatFlat := make([]float32, 0, listReader.Len()*pcr.dim)
		if floatFlat, err = appendFlatFloatListLikeDataAsFloat32(pcr.field, listReader, floatFlat); err != nil {
			return nil, err
		}
		converted, err := typeutil.ConvertFloat32ToFP16BF16Bytes(floatFlat, pcr.field.GetDataType())
		if err != nil {
			return nil, err
		}
		data = append(data, converted...)
	}
	if len(data) == 0 {
		return nil, nil
	}
	return data, nil
}

func ReadNullableFP16BF16FloatVectorData(pcr *FieldReader, count int64) (any, []bool, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()
	data := columnValues[byte](pcr, denseVectorCapacity(chunked, pcr.dim)*2)
	validData := columnValidity(pcr, int64(chunked.Len()))
	for _, chunk := range chunked.Chunks() {
		if _, ok := chunk.(*array.Null); ok {
			rows := chunk.Data().Len()
			validData = append(validData, make([]bool, rows)...)
			continue
		}
		listReader, err := newListLikeArray(chunk, pcr.field)
		if err != nil {
			return nil, nil, err
		}
		if err = listReader.checkWidth(int32(pcr.dim)); err != nil {
			return nil, nil, merr.WrapErrImportFailedMsg("length of vector is not aligned: %s, data type: %s", err.Error(), pcr.field.GetDataType().String())
		}
		floatFlat := make([]float32, 0, (chunk.Len()-chunk.NullN())*pcr.dim)
		if floatFlat, validData, err = appendFlatNullableFloatListLikeDataAsFloat32(pcr.field, listReader, floatFlat, validData); err != nil {
			return nil, nil, err
		}
		converted, err := typeutil.ConvertFloat32ToFP16BF16Bytes(floatFlat, pcr.field.GetDataType())
		if err != nil {
			return nil, nil, err
		}
		data = append(data, converted...)
	}
	if len(data) == 0 && len(validData) == 0 {
		return nil, nil, nil
	}
	return data, validData, nil
}

func ReadNullableInt8VectorData(pcr *FieldReader, count int64) (any, []bool, error) {
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()
	data := columnValues[int8](pcr, denseVectorCapacity(chunked, pcr.dim))
	validData := columnValidity(pcr, int64(chunked.Len()))

	for _, chunk := range chunked.Chunks() {
		if _, ok := chunk.(*array.Null); ok {
			// the chunk type may be *array.Null if the data in chunk is all null
			dataNums := chunk.Data().Len()
			validData = append(validData, make([]bool, dataNums)...)
			continue
		}
		listReader, err := newListLikeArray(chunk, pcr.field)
		if err != nil {
			return nil, nil, err
		}

		dataType := pcr.field.GetDataType()
		if err = checkListLikeVectorAligned(listReader, pcr.dim, dataType); err != nil {
			return nil, nil, merr.WrapErrImportFailedMsg("length of vector is not aligned: %s, data type: %s", err.Error(), dataType.String())
		}

		valueReader := listReader.ListValues()
		rows := listReader.Len()

		// Sparse storage: only store valid rows' data
		int8Reader, ok := valueReader.(*array.Int8)
		if !ok {
			return nil, nil, WrapTypeErr(pcr.field, valueReader.DataType().Name())
		}
		for i := 0; i < rows; i++ {
			validData = append(validData, !listReader.IsNull(i))
			if !listReader.IsNull(i) {
				start, end := listReader.ValueOffsets(i)
				for j := start; j < end; j++ {
					if int8Reader.IsNull(int(j)) {
						return nil, nil, WrapNullElementErr(pcr.field)
					}
					data = append(data, int8Reader.Value(int(j)))
				}
			}
		}
	}
	if len(data) == 0 && len(validData) == 0 {
		return nil, nil, nil
	}
	return data, validData, nil
}

func ReadStringArrayData(pcr *FieldReader, count int64) (any, error) {
	maxLength, err := parameterutil.GetMaxLength(pcr.field)
	if err != nil {
		return nil, err
	}
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, err
	}
	defer chunked.Release()
	data := make([][]string, 0, count)
	for _, chunk := range chunked.Chunks() {
		if chunk.NullN() > 0 {
			// Array field is not nullable, but some arrays are null
			return nil, WrapNullRowErr(pcr.field)
		}
		listReader, err := newListLikeArray(chunk, pcr.field)
		if err != nil {
			return nil, err
		}
		err = readStringListLikeData(pcr.field, listReader, func(val string) error {
			return common.CheckValidString(val, maxLength, pcr.field)
		}, func(arr []string, valid bool) {
			data = append(data, arr)
		})
		if err != nil {
			return nil, err
		}
	}
	if len(data) == 0 {
		return nil, nil
	}
	return data, nil
}

func ReadNullableStringArrayData(pcr *FieldReader, count int64) (any, []bool, error) {
	maxLength, err := parameterutil.GetMaxLength(pcr.field)
	if err != nil {
		return nil, nil, err
	}
	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()
	data := make([][]string, 0, count)
	validData := columnValidity(pcr, count)
	for _, chunk := range chunked.Chunks() {
		if _, ok := chunk.(*array.Null); ok {
			// the chunk type may be *array.Null if the data in chunk is all null
			dataNums := chunk.Data().Len()
			validData = append(validData, make([]bool, dataNums)...)
			data = append(data, make([][]string, dataNums)...)
		} else {
			listReader, err := newListLikeArray(chunk, pcr.field)
			if err != nil {
				return nil, nil, err
			}
			err = readStringListLikeData(pcr.field, listReader, func(val string) error {
				return common.CheckValidString(val, maxLength, pcr.field)
			}, func(arr []string, valid bool) {
				data = append(data, arr)
				validData = append(validData, valid)
			})
			if err != nil {
				return nil, nil, err
			}
		}
	}

	if len(data) != len(validData) {
		return nil, nil, merr.WrapErrImportFailed(
			fmt.Sprintf("length(%d) of data is not equal to length(%d) of valid_data for field '%s'",
				len(data), len(validData), pcr.field.GetName()))
	}
	if len(data) == 0 {
		return nil, nil, nil
	}
	return data, validData, nil
}

func ReadArrayData(pcr *FieldReader, count int64) (any, error) {
	data := make([]*schemapb.ScalarField, 0, count)
	maxCapacity, err := parameterutil.GetMaxCapacity(pcr.field)
	if err != nil {
		return nil, err
	}
	elementType := pcr.field.GetElementType()
	switch elementType {
	case schemapb.DataType_Bool:
		boolArray, err := ReadBoolArrayData(pcr, count)
		if err != nil {
			return nil, err
		}
		if boolArray == nil {
			return nil, nil
		}
		for _, elementArray := range boolArray.([][]bool) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_BoolData{
					BoolData: &schemapb.BoolArray{
						Data: elementArray,
					},
				},
			})
		}
	case schemapb.DataType_Int8:
		int8Array, err := ReadIntegerOrFloatArrayData[int32](pcr, count)
		if err != nil {
			return nil, err
		}
		if int8Array == nil {
			return nil, nil
		}
		for _, elementArray := range int8Array.([][]int32) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{
					IntData: &schemapb.IntArray{
						Data: elementArray,
					},
				},
			})
		}
	case schemapb.DataType_Int16:
		int16Array, err := ReadIntegerOrFloatArrayData[int32](pcr, count)
		if err != nil {
			return nil, err
		}
		if int16Array == nil {
			return nil, nil
		}
		for _, elementArray := range int16Array.([][]int32) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{
					IntData: &schemapb.IntArray{
						Data: elementArray,
					},
				},
			})
		}
	case schemapb.DataType_Int32:
		int32Array, err := ReadIntegerOrFloatArrayData[int32](pcr, count)
		if err != nil {
			return nil, err
		}
		if int32Array == nil {
			return nil, nil
		}
		for _, elementArray := range int32Array.([][]int32) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{
					IntData: &schemapb.IntArray{
						Data: elementArray,
					},
				},
			})
		}
	case schemapb.DataType_Int64:
		int64Array, err := ReadIntegerOrFloatArrayData[int64](pcr, count)
		if err != nil {
			return nil, err
		}
		if int64Array == nil {
			return nil, nil
		}
		for _, elementArray := range int64Array.([][]int64) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{
						Data: elementArray,
					},
				},
			})
		}
	case schemapb.DataType_Float:
		float32Array, err := ReadIntegerOrFloatArrayData[float32](pcr, count)
		if err != nil {
			return nil, err
		}
		if float32Array == nil {
			return nil, nil
		}
		for _, elementArray := range float32Array.([][]float32) {
			if err := typeutil.VerifyFloats32(elementArray); err != nil {
				return nil, merr.Wrap(err, "float32 verification failed")
			}
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_FloatData{
					FloatData: &schemapb.FloatArray{
						Data: elementArray,
					},
				},
			})
		}
	case schemapb.DataType_Double:
		float64Array, err := ReadIntegerOrFloatArrayData[float64](pcr, count)
		if err != nil {
			return nil, err
		}
		if float64Array == nil {
			return nil, nil
		}
		for _, elementArray := range float64Array.([][]float64) {
			if err := typeutil.VerifyFloats64(elementArray); err != nil {
				return nil, merr.Wrap(err, "float64 verification failed")
			}
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_DoubleData{
					DoubleData: &schemapb.DoubleArray{
						Data: elementArray,
					},
				},
			})
		}
	case schemapb.DataType_Timestamptz:
		int64Array, err := ReadIntegerOrFloatArrayData[int64](pcr, count)
		if err != nil {
			return nil, err
		}
		if int64Array == nil {
			return nil, nil
		}
		for _, elementArray := range int64Array.([][]int64) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_TimestamptzData{
					TimestamptzData: &schemapb.TimestamptzArray{
						Data: elementArray,
					},
				},
			})
		}
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		stringArray, err := ReadStringArrayData(pcr, count)
		if err != nil {
			return nil, err
		}
		if stringArray == nil {
			return nil, nil
		}
		for _, elementArray := range stringArray.([][]string) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{
					StringData: &schemapb.StringArray{
						Data: elementArray,
					},
				},
			})
		}
	default:
		return nil, merr.WrapErrImportFailedMsg("unsupported data type '%s' for array field '%s'",
			elementType.String(), pcr.field.GetName())
	}
	return data, nil
}

func ReadNullableArrayData(pcr *FieldReader, count int64) (any, []bool, error) {
	data := make([]*schemapb.ScalarField, 0, count)
	maxCapacity, err := parameterutil.GetMaxCapacity(pcr.field)
	if err != nil {
		return nil, nil, err
	}
	elementType := pcr.field.GetElementType()
	switch elementType {
	case schemapb.DataType_Bool:
		boolArray, validData, err := ReadNullableBoolArrayData(pcr, count)
		if err != nil {
			return nil, nil, err
		}
		if boolArray == nil {
			return nil, nil, nil
		}
		for _, elementArray := range boolArray.([][]bool) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_BoolData{
					BoolData: &schemapb.BoolArray{
						Data: elementArray,
					},
				},
			})
		}
		return data, validData, nil
	case schemapb.DataType_Int8:
		int8Array, validData, err := ReadNullableIntegerOrFloatArrayData[int32](pcr, count)
		if err != nil {
			return nil, nil, err
		}
		if int8Array == nil {
			return nil, nil, nil
		}
		for _, elementArray := range int8Array.([][]int32) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{
					IntData: &schemapb.IntArray{
						Data: elementArray,
					},
				},
			})
		}
		return data, validData, nil
	case schemapb.DataType_Int16:
		int16Array, validData, err := ReadNullableIntegerOrFloatArrayData[int32](pcr, count)
		if err != nil {
			return nil, nil, err
		}
		if int16Array == nil {
			return nil, nil, nil
		}
		for _, elementArray := range int16Array.([][]int32) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{
					IntData: &schemapb.IntArray{
						Data: elementArray,
					},
				},
			})
		}
		return data, validData, nil
	case schemapb.DataType_Int32:
		int32Array, validData, err := ReadNullableIntegerOrFloatArrayData[int32](pcr, count)
		if err != nil {
			return nil, nil, err
		}
		if int32Array == nil {
			return nil, nil, nil
		}
		for _, elementArray := range int32Array.([][]int32) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{
					IntData: &schemapb.IntArray{
						Data: elementArray,
					},
				},
			})
		}
		return data, validData, nil
	case schemapb.DataType_Int64:
		int64Array, validData, err := ReadNullableIntegerOrFloatArrayData[int64](pcr, count)
		if err != nil {
			return nil, nil, err
		}
		if int64Array == nil {
			return nil, nil, nil
		}
		for _, elementArray := range int64Array.([][]int64) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{
						Data: elementArray,
					},
				},
			})
		}
		return data, validData, nil
	case schemapb.DataType_Float:
		float32Array, validData, err := ReadNullableIntegerOrFloatArrayData[float32](pcr, count)
		if err != nil {
			return nil, nil, err
		}
		if float32Array == nil {
			return nil, nil, nil
		}
		for _, elementArray := range float32Array.([][]float32) {
			if err := typeutil.VerifyFloats32(elementArray); err != nil {
				return nil, nil, merr.Wrap(err, "float32 verification failed")
			}
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_FloatData{
					FloatData: &schemapb.FloatArray{
						Data: elementArray,
					},
				},
			})
		}
		return data, validData, nil
	case schemapb.DataType_Double:
		float64Array, validData, err := ReadNullableIntegerOrFloatArrayData[float64](pcr, count)
		if err != nil {
			return nil, nil, err
		}
		if float64Array == nil {
			return nil, nil, nil
		}
		for _, elementArray := range float64Array.([][]float64) {
			if err := typeutil.VerifyFloats64(elementArray); err != nil {
				return nil, nil, merr.Wrap(err, "float64 verification failed")
			}
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_DoubleData{
					DoubleData: &schemapb.DoubleArray{
						Data: elementArray,
					},
				},
			})
		}
		return data, validData, nil
	case schemapb.DataType_Timestamptz:
		int64Array, validData, err := ReadNullableIntegerOrFloatArrayData[int64](pcr, count)
		if err != nil {
			return nil, nil, err
		}
		if int64Array == nil {
			return nil, nil, nil
		}
		for _, elementArray := range int64Array.([][]int64) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_TimestamptzData{
					TimestamptzData: &schemapb.TimestamptzArray{
						Data: elementArray,
					},
				},
			})
		}
		return data, validData, nil
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		stringArray, validData, err := ReadNullableStringArrayData(pcr, count)
		if err != nil {
			return nil, nil, err
		}
		if stringArray == nil {
			return nil, nil, nil
		}
		for _, elementArray := range stringArray.([][]string) {
			if err = common.CheckArrayCapacity(len(elementArray), maxCapacity, pcr.field); err != nil {
				return nil, nil, err
			}
			data = append(data, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{
					StringData: &schemapb.StringArray{
						Data: elementArray,
					},
				},
			})
		}
		return data, validData, nil
	default:
		return nil, nil, merr.WrapErrImportFailedMsg("unsupported data type '%s' for array field '%s'",
			elementType.String(), pcr.field.GetName())
	}
}

func ReadVectorArrayData(pcr *FieldReader, count int64) (any, error) {
	data, _, err := readVectorArrayData(pcr, count, false)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func ReadNullableVectorArrayData(pcr *FieldReader, count int64) (any, []bool, error) {
	return readVectorArrayData(pcr, count, true)
}

func readVectorArrayData(pcr *FieldReader, count int64, nullable bool) ([]*schemapb.VectorField, []bool, error) {
	data := make([]*schemapb.VectorField, 0, count)
	var validData []bool
	if nullable {
		validData = make([]bool, 0, count)
	}

	maxCapacity, err := parameterutil.GetMaxCapacity(pcr.field)
	if err != nil {
		return nil, nil, err
	}

	dim, err := typeutil.GetDim(pcr.field)
	if err != nil {
		return nil, nil, err
	}
	if _, err = vectorArrayBytesPerVector(pcr.field.GetElementType(), dim); err != nil {
		return nil, nil, err
	}

	chunked, err := pcr.columnReader.NextBatch(count)
	if err != nil {
		return nil, nil, err
	}
	defer chunked.Release()

	if chunked == nil || chunked.Len() == 0 {
		return nil, nil, nil
	}

	for _, chunk := range chunked.Chunks() {
		switch reader := chunk.(type) {
		case *array.Null:
			if !nullable {
				return nil, nil, WrapNullRowErr(pcr.field)
			}
			for i := 0; i < reader.Len(); i++ {
				data = append(data, emptyVectorArrayRow(dim, pcr.field.GetElementType()))
				validData = append(validData, false)
			}

		case *array.List:
			if !nullable && reader.NullN() > 0 {
				return nil, nil, WrapNullRowErr(pcr.field)
			}

			for i := 0; i < reader.Len(); i++ {
				if reader.IsNull(i) {
					data = append(data, emptyVectorArrayRow(dim, pcr.field.GetElementType()))
					validData = append(validData, false)
					continue
				}
				start, end := reader.ValueOffsets(i)
				vectorCount := end - start

				if err = common.CheckArrayCapacity(int(vectorCount), maxCapacity, pcr.field); err != nil {
					return nil, nil, err
				}

				var rowData *schemapb.VectorField
				switch values := reader.ListValues().(type) {
				case *array.List:
					rowData, err = buildVectorArrayFieldFromList(pcr.field, dim, values, start, end)
				case *array.FixedSizeBinary:
					rowData, err = buildVectorArrayFieldFromFixedSizeBinary(pcr.field, dim, values, start, end)
				default:
					return nil, nil, WrapTypeErr(pcr.field, reader.ListValues().DataType().Name())
				}
				if err != nil {
					return nil, nil, err
				}

				data = append(data, rowData)
				if nullable {
					validData = append(validData, true)
				}
			}

		default:
			return nil, nil, WrapTypeErr(pcr.field, chunk.DataType().Name())
		}
	}

	if len(data) == 0 {
		return nil, nil, nil
	}
	return data, validData, nil
}

func emptyVectorArrayRow(dim int64, elementType schemapb.DataType) *schemapb.VectorField {
	vectorField := &schemapb.VectorField{Dim: dim}
	switch elementType {
	case schemapb.DataType_FloatVector:
		vectorField.Data = &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{}}
	case schemapb.DataType_BinaryVector:
		vectorField.Data = &schemapb.VectorField_BinaryVector{BinaryVector: []byte{}}
	case schemapb.DataType_Float16Vector:
		vectorField.Data = &schemapb.VectorField_Float16Vector{Float16Vector: []byte{}}
	case schemapb.DataType_BFloat16Vector:
		vectorField.Data = &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: []byte{}}
	case schemapb.DataType_Int8Vector:
		vectorField.Data = &schemapb.VectorField_Int8Vector{Int8Vector: []byte{}}
	}
	return vectorField
}

func vectorArrayBytesPerVector(elementType schemapb.DataType, dim int64) (int, error) {
	switch elementType {
	case schemapb.DataType_FloatVector:
		return int(dim) * 4, nil
	case schemapb.DataType_BinaryVector:
		return int((dim + 7) / 8), nil
	case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		return int(dim) * 2, nil
	case schemapb.DataType_Int8Vector:
		return int(dim), nil
	case schemapb.DataType_SparseFloatVector:
		return 0, merr.WrapErrImportFailed("ArrayOfVector with SparseFloatVector element type is not implemented yet")
	default:
		return 0, merr.WrapErrImportFailedMsg("unsupported ArrayOfVector element type: %v", elementType)
	}
}

func buildVectorArrayFieldFromFixedSizeBinary(field *schemapb.FieldSchema, dim int64, values *array.FixedSizeBinary, start, end int64) (*schemapb.VectorField, error) {
	bytesPerVector, err := vectorArrayBytesPerVector(field.GetElementType(), dim)
	if err != nil {
		return nil, err
	}
	actualByteSize := values.DataType().(*arrow.FixedSizeBinaryType).ByteWidth
	if actualByteSize != bytesPerVector {
		return nil, merr.WrapErrImportFailedMsg("vector byte size mismatch: expected %d, got %d for field '%s'",
			bytesPerVector, actualByteSize, field.GetName())
	}

	switch field.GetElementType() {
	case schemapb.DataType_FloatVector:
		floatData := make([]float32, 0, int(end-start)*int(dim))
		for vectorIndex := start; vectorIndex < end; vectorIndex++ {
			if values.IsNull(int(vectorIndex)) {
				return nil, WrapNullElementErr(field)
			}
			vectorFloats := arrow.Float32Traits.CastFromBytes(values.Value(int(vectorIndex)))
			floatData = append(floatData, vectorFloats...)
		}
		if err := typeutil.VerifyFloats32(floatData); err != nil {
			return nil, err
		}
		return &schemapb.VectorField{
			Dim: dim,
			Data: &schemapb.VectorField_FloatVector{
				FloatVector: &schemapb.FloatArray{Data: floatData},
			},
		}, nil
	case schemapb.DataType_BinaryVector:
		binaryData := make([]byte, 0, int(end-start)*bytesPerVector)
		for vectorIndex := start; vectorIndex < end; vectorIndex++ {
			if values.IsNull(int(vectorIndex)) {
				return nil, WrapNullElementErr(field)
			}
			binaryData = append(binaryData, values.Value(int(vectorIndex))...)
		}
		return &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_BinaryVector{BinaryVector: binaryData},
		}, nil
	case schemapb.DataType_Float16Vector:
		float16Data := make([]byte, 0, int(end-start)*bytesPerVector)
		for vectorIndex := start; vectorIndex < end; vectorIndex++ {
			if values.IsNull(int(vectorIndex)) {
				return nil, WrapNullElementErr(field)
			}
			float16Data = append(float16Data, values.Value(int(vectorIndex))...)
		}
		return &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_Float16Vector{Float16Vector: float16Data},
		}, nil
	case schemapb.DataType_BFloat16Vector:
		bfloat16Data := make([]byte, 0, int(end-start)*bytesPerVector)
		for vectorIndex := start; vectorIndex < end; vectorIndex++ {
			if values.IsNull(int(vectorIndex)) {
				return nil, WrapNullElementErr(field)
			}
			bfloat16Data = append(bfloat16Data, values.Value(int(vectorIndex))...)
		}
		return &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: bfloat16Data},
		}, nil
	case schemapb.DataType_Int8Vector:
		int8Data := make([]byte, 0, int(end-start)*bytesPerVector)
		for vectorIndex := start; vectorIndex < end; vectorIndex++ {
			if values.IsNull(int(vectorIndex)) {
				return nil, WrapNullElementErr(field)
			}
			int8Data = append(int8Data, values.Value(int(vectorIndex))...)
		}
		return &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_Int8Vector{Int8Vector: int8Data},
		}, nil
	default:
		return nil, merr.WrapErrImportFailedMsg("unsupported ArrayOfVector element type: %v", field.GetElementType())
	}
}

// buildVectorArrayFieldFromList builds one ArrayOfVector row from the vectors
// [start, end) of a list<list<T>> column. The payload holds only the non-null
// vectors. An element-nullable field accepts null vectors and carries element
// valid_data of the full row length; any other field rejects them.
func buildVectorArrayFieldFromList(field *schemapb.FieldSchema, dim int64, vectors *array.List, start, end int64) (*schemapb.VectorField, error) {
	row, validData, err := buildVectorArrayPayloadFromList(field, dim, vectors, start, end)
	if err != nil {
		return nil, err
	}
	if field.GetElementNullable() {
		typeutil.SetVectorArrayElementValidData(row, validData)
	}
	return row, nil
}

// vectorArrayElementValid reports whether vector vectorIndex is present. A null
// vector is an error unless the field is element-nullable.
func vectorArrayElementValid(field *schemapb.FieldSchema, vectors *array.List, vectorIndex int64) (bool, error) {
	if !vectors.IsNull(int(vectorIndex)) {
		return true, nil
	}
	if !field.GetElementNullable() {
		return false, WrapNullElementErr(field)
	}
	return false, nil
}

// presentVectorCount returns how many of the vectors [start, end) are not
// null. The payload of a row holds only these, so it is the capacity to
// preallocate: sizing it by the logical element count would keep the backing
// array of every null vector, memory the batch size accounting never sees.
func presentVectorCount(vectors *array.List, start, end int64) int {
	if vectors.NullN() == 0 {
		return int(end - start)
	}
	count := 0
	for i := start; i < end; i++ {
		if !vectors.IsNull(int(i)) {
			count++
		}
	}
	return count
}

func buildVectorArrayPayloadFromList(field *schemapb.FieldSchema, dim int64, vectors *array.List, start, end int64) (*schemapb.VectorField, []bool, error) {
	validData := make([]bool, 0, end-start)
	switch field.GetElementType() {
	case schemapb.DataType_FloatVector:
		floatData := make([]float32, 0, presentVectorCount(vectors, start, end)*int(dim))
		appendFloat := func(pos int) error {
			switch values := vectors.ListValues().(type) {
			case *array.Float32:
				if values.IsNull(pos) {
					return WrapNullElementErr(field)
				}
				floatData = append(floatData, values.Value(pos))
			case *array.Float64:
				if values.IsNull(pos) {
					return WrapNullElementErr(field)
				}
				floatData = append(floatData, float32(values.Value(pos)))
			default:
				return WrapTypeErr(field, vectors.ListValues().DataType().Name())
			}
			return nil
		}
		for vectorIndex := start; vectorIndex < end; vectorIndex++ {
			valid, err := vectorArrayElementValid(field, vectors, vectorIndex)
			if err != nil {
				return nil, nil, err
			}
			validData = append(validData, valid)
			if !valid {
				continue
			}
			vecStart, vecEnd, err := vectorArrayValueOffsets(field, dim, vectors, vectorIndex, int(dim))
			if err != nil {
				return nil, nil, err
			}
			for pos := vecStart; pos < vecEnd; pos++ {
				if err := appendFloat(int(pos)); err != nil {
					return nil, nil, err
				}
			}
		}
		if err := typeutil.VerifyFloats32(floatData); err != nil {
			return nil, nil, err
		}
		return &schemapb.VectorField{
			Dim: dim,
			Data: &schemapb.VectorField_FloatVector{
				FloatVector: &schemapb.FloatArray{Data: floatData},
			},
		}, validData, nil
	case schemapb.DataType_BinaryVector:
		return buildByteVectorArrayFieldFromList(field, dim, vectors, start, end, int((dim+7)/8), func(data []byte) *schemapb.VectorField {
			return &schemapb.VectorField{
				Dim:  dim,
				Data: &schemapb.VectorField_BinaryVector{BinaryVector: data},
			}
		})
	case schemapb.DataType_Float16Vector:
		return buildByteVectorArrayFieldFromList(field, dim, vectors, start, end, int(dim)*2, func(data []byte) *schemapb.VectorField {
			return &schemapb.VectorField{
				Dim:  dim,
				Data: &schemapb.VectorField_Float16Vector{Float16Vector: data},
			}
		})
	case schemapb.DataType_BFloat16Vector:
		return buildByteVectorArrayFieldFromList(field, dim, vectors, start, end, int(dim)*2, func(data []byte) *schemapb.VectorField {
			return &schemapb.VectorField{
				Dim:  dim,
				Data: &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: data},
			}
		})
	case schemapb.DataType_Int8Vector:
		int8Values, ok := vectors.ListValues().(*array.Int8)
		if !ok {
			return nil, nil, WrapTypeErr(field, vectors.ListValues().DataType().Name())
		}
		int8Data := make([]byte, 0, presentVectorCount(vectors, start, end)*int(dim))
		for vectorIndex := start; vectorIndex < end; vectorIndex++ {
			valid, err := vectorArrayElementValid(field, vectors, vectorIndex)
			if err != nil {
				return nil, nil, err
			}
			validData = append(validData, valid)
			if !valid {
				continue
			}
			vecStart, vecEnd, err := vectorArrayValueOffsets(field, dim, vectors, vectorIndex, int(dim))
			if err != nil {
				return nil, nil, err
			}
			for pos := vecStart; pos < vecEnd; pos++ {
				if int8Values.IsNull(int(pos)) {
					return nil, nil, WrapNullElementErr(field)
				}
				int8Data = append(int8Data, byte(int8Values.Value(int(pos))))
			}
		}
		return &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_Int8Vector{Int8Vector: int8Data},
		}, validData, nil
	case schemapb.DataType_SparseFloatVector:
		return nil, nil, merr.WrapErrImportFailed("ArrayOfVector with SparseFloatVector element type is not implemented yet")
	default:
		return nil, nil, merr.WrapErrImportFailedMsg("unsupported ArrayOfVector element type: %v", field.GetElementType())
	}
}

func vectorArrayValueOffsets(field *schemapb.FieldSchema, dim int64, vectors *array.List, vectorIndex int64, expected int) (int64, int64, error) {
	if vectors.IsNull(int(vectorIndex)) {
		return 0, 0, WrapNullElementErr(field)
	}
	start, end := vectors.ValueOffsets(int(vectorIndex))
	if int(end-start) != expected {
		return 0, 0, merr.WrapErrImportFailed(
			fmt.Sprintf("vector dimension mismatch for field '%s': position=%d, actual=%d, expected=%d",
				field.GetName(), vectorIndex, end-start, dim))
	}
	return start, end, nil
}

func buildByteVectorArrayFieldFromList(
	field *schemapb.FieldSchema,
	dim int64,
	vectors *array.List,
	start int64,
	end int64,
	expectedBytes int,
	build func([]byte) *schemapb.VectorField,
) (*schemapb.VectorField, []bool, error) {
	values, ok := vectors.ListValues().(*array.Uint8)
	if !ok {
		return nil, nil, WrapTypeErr(field, vectors.ListValues().DataType().Name())
	}
	validData := make([]bool, 0, end-start)
	data := make([]byte, 0, presentVectorCount(vectors, start, end)*expectedBytes)
	for vectorIndex := start; vectorIndex < end; vectorIndex++ {
		valid, err := vectorArrayElementValid(field, vectors, vectorIndex)
		if err != nil {
			return nil, nil, err
		}
		validData = append(validData, valid)
		if !valid {
			continue
		}
		vecStart, vecEnd, err := vectorArrayValueOffsets(field, dim, vectors, vectorIndex, expectedBytes)
		if err != nil {
			return nil, nil, err
		}
		for pos := vecStart; pos < vecEnd; pos++ {
			if values.IsNull(int(pos)) {
				return nil, nil, WrapNullElementErr(field)
			}
		}
		data = append(data, values.Uint8Values()[int(vecStart):int(vecEnd)]...)
	}
	return build(data), validData, nil
}
