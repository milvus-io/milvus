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

package storage

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/bitutil"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/compress"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type Record interface {
	Column(i FieldID) arrow.Array
	Len() int
	Release()
	Retain()
}

type RecordWriter interface {
	Write(r Record) error
	GetWrittenUncompressed() uint64
	Close() error
}

type (
	Serializer[T any]   func([]T) (Record, error)
	Deserializer[T any] func(Record, []T) error
)

func validateVectorArrayElementCount(payloadLength int, elementsPerVector int) (int, error) {
	if elementsPerVector <= 0 {
		return 0, merr.WrapErrServiceInternalMsg("invalid vector width %d for ArrayOfVector", elementsPerVector)
	}
	if payloadLength%elementsPerVector != 0 {
		return 0, merr.WrapErrServiceInternalMsg("ArrayOfVector payload length %d is not divisible by vector width %d", payloadLength, elementsPerVector)
	}
	return payloadLength / elementsPerVector, nil
}

func validateNonElementNullableVectorArrayValidity(elementValidData []bool) error {
	if len(elementValidData) > 0 {
		return merr.WrapErrServiceInternalMsg("non-element-nullable ArrayOfVector row cannot carry element valid_data")
	}
	return nil
}

func validateElementNullableVectorArrayValidity(elementValidData []bool, physicalVectors int) error {
	if len(elementValidData) == 0 {
		if physicalVectors > 0 {
			return merr.WrapErrServiceInternalMsg("element-nullable ArrayOfVector row with %d physical vectors requires element valid_data", physicalVectors)
		}
		return nil
	}

	validVectors := 0
	for _, valid := range elementValidData {
		if valid {
			validVectors++
		}
	}
	if validVectors != physicalVectors {
		return merr.WrapErrServiceInternalMsg(
			"ArrayOfVector element valid_data has %d valid vectors, but compact physical payload has %d vectors",
			validVectors,
			physicalVectors,
		)
	}
	return nil
}

func getArrayOfVectorElementByteWidth(elementType schemapb.DataType, dim int) (int, error) {
	if dim <= 0 {
		return 0, merr.WrapErrServiceInternalMsg("invalid dimension %d for ArrayOfVector", dim)
	}

	switch elementType {
	case schemapb.DataType_FloatVector:
		return dim * 4, nil
	case schemapb.DataType_BinaryVector:
		return (dim + 7) / 8, nil
	case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		return dim * 2, nil
	case schemapb.DataType_Int8Vector:
		return dim, nil
	default:
		return 0, merr.WrapErrServiceInternalMsg("unsupported element type for ArrayOfVector: %s", elementType.String())
	}
}

// compositeRecord is a record being composed of multiple records, in which each only have 1 column
type compositeRecord struct {
	index map[FieldID]int16
	recs  []arrow.Array
}

var _ Record = (*compositeRecord)(nil)

func (r *compositeRecord) Column(i FieldID) arrow.Array {
	if _, ok := r.index[i]; !ok {
		return nil
	}
	return r.recs[r.index[i]]
}

func (r *compositeRecord) Len() int {
	return r.recs[0].Len()
}

func (r *compositeRecord) Release() {
	for _, rec := range r.recs {
		rec.Release()
	}
}

func (r *compositeRecord) Retain() {
	for _, rec := range r.recs {
		rec.Retain()
	}
}

type serdeEntry struct {
	// legacyArrowType is used by scalar/vector fields and the legacy Array formats.
	legacyArrowType func(dim int, elementType schemapb.DataType, elementNullable bool) arrow.DataType
	// deserialize deserializes the i-th element in the array, returns the value and error.
	//	null is deserialized to nil without checking the type nullability.
	//	if shouldCopy is true, the returned value is copied rather than referenced from arrow array.
	//	elementType is only used for ArrayOfVector
	//	elementNullable is only used for ArrayOfVector
	deserialize func(a arrow.Array, i int, elementType schemapb.DataType, dim int, shouldCopy bool, elementNullable bool) (any, error)
	// serialize serializes the value to the builder, returns error.
	// 	nil is serialized to null without checking the type nullability.
	//	elementType, schemaDim, and elementNullable are only used for ArrayOfVector
	serialize func(b array.Builder, v any, elementType schemapb.DataType, schemaDim int, elementNullable bool) error
	// serializeBatch serializes complete field data through Arrow batch APIs.
	// If nil, BuildRecord falls back to serialize one row at a time.
	serializeBatch func(b array.Builder, data FieldData, nullable bool) error
}

type TextLobRef []byte

type batchValuesBuilder[T any] interface {
	AppendValues([]T, []bool)
}

func validateBatchNullability(data FieldData, nullable bool) error {
	if data.GetNullable() != nullable {
		return merr.WrapErrServiceInternalMsg(
			"field nullable mismatch, schema=%t, data=%t, fieldData=%T",
			nullable,
			data.GetNullable(),
			data,
		)
	}
	return nil
}

func batchValidity(data FieldData, nullable bool, rowCount int) ([]bool, error) {
	if err := validateBatchNullability(data, nullable); err != nil {
		return nil, err
	}
	if !nullable {
		return nil, nil
	}

	validData := data.GetValidData()
	if len(validData) != rowCount {
		return nil, merr.WrapErrServiceInternalMsg(
			"field validity length mismatch, rows=%d, validity=%d, fieldData=%T",
			rowCount,
			len(validData),
			data,
		)
	}
	return validData, nil
}

func serializePrimitiveFieldData[T any](
	builder array.Builder,
	data FieldData,
	nullable bool,
) error {
	values, ok := data.GetDataRows().([]T)
	if !ok {
		return merr.WrapErrServiceInternalMsg(
			"unexpected field rows type %T for field data %T",
			data.GetDataRows(),
			data,
		)
	}
	validData, err := batchValidity(data, nullable, len(values))
	if err != nil {
		return err
	}
	batchBuilder, ok := builder.(batchValuesBuilder[T])
	if !ok {
		return merr.WrapErrServiceInternalMsg(
			"builder %T does not support batch values for field data %T",
			builder,
			data,
		)
	}
	// Reserve the first payload only. A reused builder must keep Arrow's
	// amortized growth instead of copying the entire prefix on each append.
	if strings, ok := builder.(*array.StringBuilder); ok {
		var size int
		for _, v := range any(values).([]string) {
			size += len(v)
		}
		if err := checkArrowOffset(strings.DataLen(), size); err != nil {
			return err
		}
		if strings.Len() == 0 {
			strings.ReserveData(size)
		}
	}
	batchBuilder.AppendValues(values, validData)
	return nil
}

func appendBinaryValue(b *array.BinaryBuilder, v []byte) error {
	if err := checkArrowOffset(b.DataLen(), len(v)); err != nil {
		return err
	}
	b.Append(v)
	return nil
}

func serializeSparseFloatVectorFieldData(
	builder array.Builder,
	data FieldData,
	nullable bool,
) error {
	sparseData, ok := data.(*SparseFloatVectorFieldData)
	if !ok {
		return merr.WrapErrServiceInternalMsg("expected sparse float vector field data, got %T", data)
	}

	logicalRows := len(sparseData.Contents)
	if nullable {
		logicalRows = len(sparseData.ValidData)
	}
	validData, err := batchValidity(sparseData, nullable, logicalRows)
	if err != nil {
		return err
	}

	values := sparseData.Contents
	if nullable {
		physicalRows := 0
		values = make([][]byte, logicalRows)
		for logicalIdx, valid := range validData {
			if !valid {
				continue
			}
			if physicalRows >= len(sparseData.Contents) {
				return merr.WrapErrServiceInternalMsg(
					"sparse float vector data length mismatch, valid rows exceed physical rows %d",
					len(sparseData.Contents),
				)
			}
			values[logicalIdx] = sparseData.Contents[physicalRows]
			physicalRows++
		}
		if physicalRows != len(sparseData.Contents) {
			return merr.WrapErrServiceInternalMsg(
				"sparse float vector data length mismatch, valid rows=%d, physical rows=%d",
				physicalRows,
				len(sparseData.Contents),
			)
		}
	}

	binaryBuilder, ok := builder.(*array.BinaryBuilder)
	if !ok {
		return merr.WrapErrServiceInternalMsg("expected sparse float vector binary builder, got %T", builder)
	}
	var size int
	for _, value := range values {
		size += len(value)
	}
	if err := checkArrowOffset(binaryBuilder.DataLen(), size); err != nil {
		return err
	}
	binaryBuilder.AppendValues(values, validData)
	return nil
}

func denseVectorBatchSerializer(dataType schemapb.DataType) func(
	array.Builder,
	FieldData,
	bool,
) error {
	return func(builder array.Builder, data FieldData, nullable bool) error {
		return serializeDenseVectorFieldData(builder, data, nullable, dataType, nil)
	}
}

func serializeDenseVectorFieldData(
	builder array.Builder,
	data FieldData,
	nullable bool,
	dataType schemapb.DataType,
	rows []int,
) error {
	var (
		rawData   []byte
		validData []bool
		dim       int
		byteWidth int
	)

	switch dataType {
	case schemapb.DataType_BinaryVector:
		vectorData, ok := data.(*BinaryVectorFieldData)
		if !ok {
			return merr.WrapErrServiceInternalMsg("expected binary vector field data, got %T", data)
		}
		rawData, validData, dim = vectorData.Data, vectorData.ValidData, vectorData.Dim
		byteWidth = (dim + 7) / 8
	case schemapb.DataType_FloatVector:
		vectorData, ok := data.(*FloatVectorFieldData)
		if !ok {
			return merr.WrapErrServiceInternalMsg("expected float vector field data, got %T", data)
		}
		// Milvus' supported amd64 and arm64 targets are little-endian, matching
		// the existing Arrow float-vector representation. This is zero-copy.
		rawData = arrow.Float32Traits.CastToBytes(vectorData.Data)
		validData, dim = vectorData.ValidData, vectorData.Dim
		byteWidth = dim * arrow.Float32SizeBytes
	case schemapb.DataType_Float16Vector:
		vectorData, ok := data.(*Float16VectorFieldData)
		if !ok {
			return merr.WrapErrServiceInternalMsg("expected float16 vector field data, got %T", data)
		}
		rawData, validData, dim = vectorData.Data, vectorData.ValidData, vectorData.Dim
		byteWidth = dim * 2
	case schemapb.DataType_BFloat16Vector:
		vectorData, ok := data.(*BFloat16VectorFieldData)
		if !ok {
			return merr.WrapErrServiceInternalMsg("expected bfloat16 vector field data, got %T", data)
		}
		rawData, validData, dim = vectorData.Data, vectorData.ValidData, vectorData.Dim
		byteWidth = dim * 2
	case schemapb.DataType_Int8Vector:
		vectorData, ok := data.(*Int8VectorFieldData)
		if !ok {
			return merr.WrapErrServiceInternalMsg("expected int8 vector field data, got %T", data)
		}
		rawData = arrow.Int8Traits.CastToBytes(vectorData.Data)
		validData, dim = vectorData.ValidData, vectorData.Dim
		byteWidth = dim
	default:
		return merr.WrapErrServiceInternalMsg("unsupported dense vector data type %s", dataType.String())
	}

	if dim <= 0 || byteWidth <= 0 {
		return merr.WrapErrServiceInternalMsg("invalid %s dimension %d", dataType.String(), dim)
	}
	if err := validateBatchNullability(data, nullable); err != nil {
		return err
	}

	logicalRows := 0
	physicalRows := 0
	if nullable {
		logicalRows = len(validData)
		for _, valid := range validData {
			if valid {
				physicalRows++
			}
		}
	} else {
		if len(rawData)%byteWidth != 0 {
			return merr.WrapErrServiceInternalMsg(
				"%s data length %d is not divisible by row width %d",
				dataType.String(),
				len(rawData),
				byteWidth,
			)
		}
		logicalRows = len(rawData) / byteWidth
		physicalRows = logicalRows
		validData = nil
	}

	if len(rawData) != physicalRows*byteWidth {
		return merr.WrapErrServiceInternalMsg(
			"%s data length mismatch, dim=%d, rows=%d, data bytes=%d",
			dataType.String(),
			dim,
			physicalRows,
			len(rawData),
		)
	}

	if rows != nil {
		out, ok := builder.(*array.FixedSizeBinaryBuilder)
		if !ok || out.Type().(*arrow.FixedSizeBinaryType).ByteWidth != byteWidth {
			return merr.WrapErrServiceInternalMsg("invalid vector builder for %s", dataType)
		}
		// Selected records start with a fresh builder. Resize allocates the
		// fixed-width payload once, while Reserve only grows the bitmap.
		out.Resize(len(rows))
		for _, row := range rows {
			start := row * byteWidth
			out.Append(rawData[start : start+byteWidth])
		}
		return nil
	}

	values := make([][]byte, logicalRows)
	physicalIdx := 0
	for logicalIdx := range values {
		if nullable && !validData[logicalIdx] {
			continue
		}
		start := physicalIdx * byteWidth
		values[logicalIdx] = rawData[start : start+byteWidth]
		physicalIdx++
	}

	switch typedBuilder := builder.(type) {
	case *array.FixedSizeBinaryBuilder:
		actualByteWidth := typedBuilder.Type().(*arrow.FixedSizeBinaryType).ByteWidth
		if actualByteWidth != byteWidth {
			return merr.WrapErrServiceInternalMsg(
				"%s arrow byte width mismatch, expected=%d, actual=%d",
				dataType.String(),
				byteWidth,
				actualByteWidth,
			)
		}
		// Arrow Go v17 initializes the payload on the first Resize. Reserve
		// alone grows only the validity bitmap for fixed-size binary.
		if typedBuilder.Cap() == 0 && logicalRows > 0 {
			typedBuilder.Resize(logicalRows)
		}
		typedBuilder.AppendValues(values, validData)
	case *array.BinaryBuilder:
		if err := checkArrowOffset(typedBuilder.DataLen(), len(rawData)); err != nil {
			return err
		}
		if typedBuilder.Len() == 0 {
			typedBuilder.ReserveData(len(rawData))
		}
		typedBuilder.AppendValues(values, validData)
	default:
		return merr.WrapErrServiceInternalMsg("expected %s binary builder, got %T", dataType.String(), builder)
	}
	return nil
}

var serdeMap = func() map[schemapb.DataType]serdeEntry {
	m := make(map[schemapb.DataType]serdeEntry)
	m[schemapb.DataType_Bool] = serdeEntry{
		legacyArrowType: func(_ int, _ schemapb.DataType, _ bool) arrow.DataType {
			return arrow.FixedWidthTypes.Boolean
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, dim int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			if arr, ok := a.(*array.Boolean); ok && i < arr.Len() {
				return arr.Value(i), nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.Boolean, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			if builder, ok := b.(*array.BooleanBuilder); ok {
				if v, ok := v.(bool); ok {
					builder.Append(v)
					return nil
				}
				return merr.WrapErrServiceInternalMsg("expected bool value, got %T", v)
			}
			return merr.WrapErrServiceInternalMsg("expected *array.BooleanBuilder, got %T", b)
		},
		serializeBatch: serializePrimitiveFieldData[bool],
	}
	m[schemapb.DataType_Int8] = serdeEntry{
		legacyArrowType: func(_ int, _ schemapb.DataType, _ bool) arrow.DataType {
			return arrow.PrimitiveTypes.Int8
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, dim int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			if arr, ok := a.(*array.Int8); ok && i < arr.Len() {
				return arr.Value(i), nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.Int8, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			if builder, ok := b.(*array.Int8Builder); ok {
				if v, ok := v.(int8); ok {
					builder.Append(v)
					return nil
				}
				return merr.WrapErrServiceInternalMsg("expected int8 value, got %T", v)
			}
			return merr.WrapErrServiceInternalMsg("expected *array.Int8Builder, got %T", b)
		},
		serializeBatch: serializePrimitiveFieldData[int8],
	}
	m[schemapb.DataType_Int16] = serdeEntry{
		legacyArrowType: func(_ int, _ schemapb.DataType, _ bool) arrow.DataType {
			return arrow.PrimitiveTypes.Int16
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, dim int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			if arr, ok := a.(*array.Int16); ok && i < arr.Len() {
				return arr.Value(i), nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.Int16, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			if builder, ok := b.(*array.Int16Builder); ok {
				if v, ok := v.(int16); ok {
					builder.Append(v)
					return nil
				}
				return merr.WrapErrServiceInternalMsg("expected int16 value, got %T", v)
			}
			return merr.WrapErrServiceInternalMsg("expected *array.Int16Builder, got %T", b)
		},
		serializeBatch: serializePrimitiveFieldData[int16],
	}
	m[schemapb.DataType_Int32] = serdeEntry{
		legacyArrowType: func(_ int, _ schemapb.DataType, _ bool) arrow.DataType {
			return arrow.PrimitiveTypes.Int32
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, dim int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			if arr, ok := a.(*array.Int32); ok && i < arr.Len() {
				return arr.Value(i), nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.Int32, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			if builder, ok := b.(*array.Int32Builder); ok {
				if v, ok := v.(int32); ok {
					builder.Append(v)
					return nil
				}
				return merr.WrapErrServiceInternalMsg("expected int32 value, got %T", v)
			}
			return merr.WrapErrServiceInternalMsg("expected *array.Int32Builder, got %T", b)
		},
		serializeBatch: serializePrimitiveFieldData[int32],
	}
	m[schemapb.DataType_Int64] = serdeEntry{
		legacyArrowType: func(_ int, _ schemapb.DataType, _ bool) arrow.DataType {
			return arrow.PrimitiveTypes.Int64
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, dim int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			if arr, ok := a.(*array.Int64); ok && i < arr.Len() {
				return arr.Value(i), nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.Int64, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			if builder, ok := b.(*array.Int64Builder); ok {
				if v, ok := v.(int64); ok {
					builder.Append(v)
					return nil
				}
				return merr.WrapErrServiceInternalMsg("expected int64 value, got %T", v)
			}
			return merr.WrapErrServiceInternalMsg("expected *array.Int64Builder, got %T", b)
		},
		serializeBatch: serializePrimitiveFieldData[int64],
	}
	m[schemapb.DataType_Float] = serdeEntry{
		legacyArrowType: func(_ int, _ schemapb.DataType, _ bool) arrow.DataType {
			return arrow.PrimitiveTypes.Float32
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, dim int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			if arr, ok := a.(*array.Float32); ok && i < arr.Len() {
				return arr.Value(i), nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.Float32, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			if builder, ok := b.(*array.Float32Builder); ok {
				if v, ok := v.(float32); ok {
					builder.Append(v)
					return nil
				}
				return merr.WrapErrServiceInternalMsg("expected float32 value, got %T", v)
			}
			return merr.WrapErrServiceInternalMsg("expected *array.Float32Builder, got %T", b)
		},
		serializeBatch: serializePrimitiveFieldData[float32],
	}
	m[schemapb.DataType_Double] = serdeEntry{
		legacyArrowType: func(_ int, _ schemapb.DataType, _ bool) arrow.DataType {
			return arrow.PrimitiveTypes.Float64
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, dim int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			if arr, ok := a.(*array.Float64); ok && i < arr.Len() {
				return arr.Value(i), nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.Float64, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			if builder, ok := b.(*array.Float64Builder); ok {
				if v, ok := v.(float64); ok {
					builder.Append(v)
					return nil
				}
				return merr.WrapErrServiceInternalMsg("expected float64 value, got %T", v)
			}
			return merr.WrapErrServiceInternalMsg("expected *array.Float64Builder, got %T", b)
		},
		serializeBatch: serializePrimitiveFieldData[float64],
	}
	m[schemapb.DataType_Timestamptz] = serdeEntry{
		legacyArrowType: func(_ int, _ schemapb.DataType, _ bool) arrow.DataType {
			return arrow.PrimitiveTypes.Int64
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, _ int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			if arr, ok := a.(*array.Int64); ok && i < arr.Len() {
				return arr.Value(i), nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.Int64, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			if builder, ok := b.(*array.Int64Builder); ok {
				if v, ok := v.(int64); ok {
					builder.Append(v)
					return nil
				}
				return merr.WrapErrServiceInternalMsg("expected int64 value, got %T", v)
			}
			return merr.WrapErrServiceInternalMsg("expected *array.Int64Builder, got %T", b)
		},
		serializeBatch: serializePrimitiveFieldData[int64],
	}
	stringEntry := serdeEntry{
		legacyArrowType: func(_ int, _ schemapb.DataType, _ bool) arrow.DataType {
			return arrow.BinaryTypes.String
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, dim int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			if arr, ok := a.(*array.String); ok && i < arr.Len() {
				value := arr.Value(i)
				if shouldCopy {
					return strings.Clone(value), nil
				}
				return value, nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.String, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			if builder, ok := b.(*array.StringBuilder); ok {
				if v, ok := v.(string); ok {
					if err := checkArrowOffset(builder.DataLen(), len(v)); err != nil {
						return err
					}
					builder.Append(v)
					return nil
				}
				return merr.WrapErrServiceInternalMsg("expected string value, got %T", v)
			}
			return merr.WrapErrServiceInternalMsg("expected *array.StringBuilder, got %T", b)
		},
		serializeBatch: serializePrimitiveFieldData[string],
	}

	m[schemapb.DataType_VarChar] = stringEntry
	m[schemapb.DataType_String] = stringEntry
	m[schemapb.DataType_Text] = serdeEntry{
		legacyArrowType: stringEntry.legacyArrowType,
		deserialize: func(a arrow.Array, i int, elementType schemapb.DataType, dim int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			if arr, ok := a.(*array.String); ok && i < arr.Len() {
				value := arr.Value(i)
				if shouldCopy {
					return strings.Clone(value), nil
				}
				return value, nil
			}
			if arr, ok := a.(*array.Binary); ok && i < arr.Len() {
				value := arr.Value(i)
				if shouldCopy {
					value = append([]byte(nil), value...)
				}
				return TextLobRef(value), nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.String or *array.Binary, got %T", a)
		},
		serialize: func(b array.Builder, v any, elementType schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			if builder, ok := b.(*array.StringBuilder); ok {
				if v, ok := v.(string); ok {
					if err := checkArrowOffset(builder.DataLen(), len(v)); err != nil {
						return err
					}
					builder.Append(v)
					return nil
				}
				return merr.WrapErrServiceInternalMsg("expected string value, got %T", v)
			}
			if builder, ok := b.(*array.BinaryBuilder); ok {
				switch v := v.(type) {
				case TextLobRef:
					return appendBinaryValue(builder, []byte(v))
				default:
					return merr.WrapErrServiceInternalMsg("expected TEXT LOB reference value, got %T", v)
				}
			}
			return merr.WrapErrServiceInternalMsg("expected *array.StringBuilder or *array.BinaryBuilder, got %T", b)
		},
	}

	// We're not using the deserialized data in go, so we can skip the heavy pb serde.
	// If there is need in the future, just assign it to m[schemapb.DataType_Array]
	eagerArrayEntry := serdeEntry{
		legacyArrowType: func(_ int, _ schemapb.DataType, _ bool) arrow.DataType {
			return arrow.BinaryTypes.Binary
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, dim int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			if arr, ok := a.(*array.Binary); ok && i < arr.Len() {
				v := &schemapb.ScalarField{}
				if err := proto.Unmarshal(arr.Value(i), v); err == nil {
					return v, nil
				} else {
					return nil, merr.WrapErrSerializationFailed(err, "failed to unmarshal ScalarField")
				}
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.Binary, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			if builder, ok := b.(*array.BinaryBuilder); ok {
				if vv, ok := v.(*schemapb.ScalarField); ok {
					if bytes, err := proto.Marshal(vv); err == nil {
						return appendBinaryValue(builder, bytes)
					} else {
						return merr.WrapErrSerializationFailed(err, "failed to marshal ScalarField")
					}
				}
				return merr.WrapErrServiceInternalMsg("expected *schemapb.ScalarField value, got %T", v)
			}
			return merr.WrapErrServiceInternalMsg("expected *array.BinaryBuilder, got %T", b)
		},
	}
	_ = eagerArrayEntry

	byteEntry := serdeEntry{
		legacyArrowType: func(_ int, _ schemapb.DataType, _ bool) arrow.DataType {
			return arrow.BinaryTypes.Binary
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, dim int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			if arr, ok := a.(*array.Binary); ok && i < arr.Len() {
				value := arr.Value(i)
				if shouldCopy {
					result := make([]byte, len(value))
					copy(result, value)
					return result, nil
				}
				return value, nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.Binary, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			if builder, ok := b.(*array.BinaryBuilder); ok {
				if vv, ok := v.([]byte); ok {
					return appendBinaryValue(builder, vv)
				}
				if vv, ok := v.(*schemapb.ScalarField); ok {
					if bytes, err := proto.Marshal(vv); err == nil {
						return appendBinaryValue(builder, bytes)
					} else {
						return merr.WrapErrSerializationFailed(err, "failed to marshal ScalarField")
					}
				}
				if vv, ok := v.(*schemapb.VectorField); ok {
					if bytes, err := proto.Marshal(vv); err == nil {
						return appendBinaryValue(builder, bytes)
					} else {
						return merr.WrapErrStorage(err, "failed to marshal VectorField")
					}
				}
				return merr.WrapErrServiceInternalMsg("expected []byte, *schemapb.ScalarField or *schemapb.VectorField value, got %T", v)
			}
			return merr.WrapErrServiceInternalMsg("expected *array.BinaryBuilder, got %T", b)
		},
	}

	m[schemapb.DataType_Array] = eagerArrayEntry
	jsonEntry := byteEntry
	jsonEntry.serializeBatch = serializePrimitiveFieldData[[]byte]
	m[schemapb.DataType_JSON] = jsonEntry
	geometryEntry := byteEntry
	geometryEntry.serializeBatch = serializePrimitiveFieldData[[]byte]
	m[schemapb.DataType_Geometry] = geometryEntry

	// ArrayOfVector uses the element schema to select its Arrow child representation.
	m[schemapb.DataType_ArrayOfVector] = serdeEntry{
		legacyArrowType: func(dim int, elementType schemapb.DataType, elementNullable bool) arrow.DataType {
			return getArrayOfVectorArrowType(elementType, dim, elementNullable)
		},
		deserialize: func(a arrow.Array, i int, elementType schemapb.DataType, dim int, shouldCopy bool, elementNullable bool) (any, error) {
			return deserializeArrayOfVector(a, i, elementType, int64(dim), shouldCopy, elementNullable)
		},
		serialize: serializeArrayOfVector,
	}

	fixedSizeDeserializer := func(a arrow.Array, i int, _ schemapb.DataType, _ int, shouldCopy bool, _ bool) (any, error) {
		if a.IsNull(i) {
			return nil, nil
		}
		if arr, ok := a.(*array.FixedSizeBinary); ok && i < arr.Len() {
			value := arr.Value(i)
			if shouldCopy {
				result := make([]byte, len(value))
				copy(result, value)
				return result, nil
			}
			return value, nil
		}
		if arr, ok := a.(*array.Binary); ok && i < arr.Len() {
			value := arr.Value(i)
			if shouldCopy {
				result := make([]byte, len(value))
				copy(result, value)
				return result, nil
			}
			return value, nil
		}
		return nil, merr.WrapErrServiceInternalMsg("expected *array.FixedSizeBinary or *array.Binary, got %T", a)
	}
	fixedSizeSerializer := func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
		if v == nil {
			b.AppendNull()
			return nil
		}
		if v, ok := v.([]byte); ok {
			if builder, ok := b.(*array.FixedSizeBinaryBuilder); ok {
				builder.Append(v)
				return nil
			}
			if builder, ok := b.(*array.BinaryBuilder); ok {
				return appendBinaryValue(builder, v)
			}
			return merr.WrapErrServiceInternalMsg("expected []byte value, got %T", v)
		}
		return merr.WrapErrServiceInternalMsg("expected *array.FixedSizeBinaryBuilder, got %T", b)
	}

	m[schemapb.DataType_BinaryVector] = serdeEntry{
		legacyArrowType: func(dim int, _ schemapb.DataType, _ bool) arrow.DataType {
			return &arrow.FixedSizeBinaryType{ByteWidth: (dim + 7) / 8}
		},
		deserialize: fixedSizeDeserializer,
		serialize:   fixedSizeSerializer,
		serializeBatch: denseVectorBatchSerializer(
			schemapb.DataType_BinaryVector,
		),
	}
	m[schemapb.DataType_Float16Vector] = serdeEntry{
		legacyArrowType: func(dim int, _ schemapb.DataType, _ bool) arrow.DataType {
			return &arrow.FixedSizeBinaryType{ByteWidth: dim * 2}
		},
		deserialize: fixedSizeDeserializer,
		serialize:   fixedSizeSerializer,
		serializeBatch: denseVectorBatchSerializer(
			schemapb.DataType_Float16Vector,
		),
	}
	m[schemapb.DataType_BFloat16Vector] = serdeEntry{
		legacyArrowType: func(dim int, _ schemapb.DataType, _ bool) arrow.DataType {
			return &arrow.FixedSizeBinaryType{ByteWidth: dim * 2}
		},
		deserialize: fixedSizeDeserializer,
		serialize:   fixedSizeSerializer,
		serializeBatch: denseVectorBatchSerializer(
			schemapb.DataType_BFloat16Vector,
		),
	}
	m[schemapb.DataType_Int8Vector] = serdeEntry{
		legacyArrowType: func(dim int, _ schemapb.DataType, _ bool) arrow.DataType {
			return &arrow.FixedSizeBinaryType{ByteWidth: dim}
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, _ int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			var bytes []byte
			switch arr := a.(type) {
			case *array.FixedSizeBinary:
				if i < arr.Len() {
					bytes = arr.Value(i)
				}
			case *array.Binary:
				if i < arr.Len() {
					bytes = arr.Value(i)
				}
			}
			if bytes != nil {
				int8s := make([]int8, len(bytes))
				for i, b := range bytes {
					int8s[i] = int8(b)
				}
				return int8s, nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.FixedSizeBinary or *array.Binary, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			var bytesData []byte
			if vv, ok := v.([]byte); ok {
				bytesData = vv
			} else if vv, ok := v.([]int8); ok {
				bytesData = arrow.Int8Traits.CastToBytes(vv)
			} else {
				return merr.WrapErrServiceInternalMsg("expected []byte or []int8 value, got %T", v)
			}
			if builder, ok := b.(*array.FixedSizeBinaryBuilder); ok {
				builder.Append(bytesData)
				return nil
			}
			if builder, ok := b.(*array.BinaryBuilder); ok {
				return appendBinaryValue(builder, bytesData)
			}
			return merr.WrapErrServiceInternalMsg("expected *array.FixedSizeBinaryBuilder, got %T", b)
		},
		serializeBatch: denseVectorBatchSerializer(schemapb.DataType_Int8Vector),
	}
	m[schemapb.DataType_FloatVector] = serdeEntry{
		legacyArrowType: func(dim int, _ schemapb.DataType, _ bool) arrow.DataType {
			return &arrow.FixedSizeBinaryType{ByteWidth: dim * 4}
		},
		deserialize: func(a arrow.Array, i int, _ schemapb.DataType, _ int, shouldCopy bool, _ bool) (any, error) {
			if a.IsNull(i) {
				return nil, nil
			}
			var bytes []byte
			switch arr := a.(type) {
			case *array.FixedSizeBinary:
				if i < arr.Len() {
					bytes = arr.Value(i)
				}
			case *array.Binary:
				if i < arr.Len() {
					bytes = arr.Value(i)
				}
			}
			if bytes != nil {
				vector := arrow.Float32Traits.CastFromBytes(bytes)
				if shouldCopy {
					vectorCopy := make([]float32, len(vector))
					copy(vectorCopy, vector)
					return vectorCopy, nil
				}
				return vector, nil
			}
			return nil, merr.WrapErrServiceInternalMsg("expected *array.FixedSizeBinary or *array.Binary, got %T", a)
		},
		serialize: func(b array.Builder, v any, _ schemapb.DataType, _ int, _ bool) error {
			if v == nil {
				b.AppendNull()
				return nil
			}
			vv, ok := v.([]float32)
			if !ok {
				return merr.WrapErrServiceInternalMsg("expected []float32, got %T", v)
			}
			// Binlogs hold little-endian IEEE 754 floats, which is the in-memory
			// layout on every supported target (deserialize casts the bytes back
			// the same way), so the row's backing array is appended as is instead
			// of being encoded into a new buffer per row.
			bytesData := arrow.Float32Traits.CastToBytes(vv)
			switch builder := b.(type) {
			case *array.FixedSizeBinaryBuilder:
				builder.Append(bytesData)
			case *array.BinaryBuilder:
				return appendBinaryValue(builder, bytesData)
			default:
				return merr.WrapErrServiceInternalMsg("expected *array.FixedSizeBinaryBuilder or *array.BinaryBuilder, got %T", b)
			}
			return nil
		},
		serializeBatch: denseVectorBatchSerializer(schemapb.DataType_FloatVector),
	}
	sparseFloatVectorEntry := byteEntry
	sparseFloatVectorEntry.serializeBatch = serializeSparseFloatVectorFieldData
	m[schemapb.DataType_SparseFloatVector] = sparseFloatVectorEntry
	return m
}()

// Since parquet does not support custom fallback encoding for now,
// we disable dict encoding for primary key.
// It can be scale to all fields once parquet fallback encoding is available.
func getFieldWriterProps(field *schemapb.FieldSchema, opts ...parquet.WriterProperty) *parquet.WriterProperties {
	if field.GetIsPrimaryKey() {
		opts = append(opts, parquet.WithDictionaryDefault(false))
	}
	return parquet.NewWriterProperties(append(opts,
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithCompressionLevel(3),
	)...)
}

type DeserializeReader[T any] interface {
	NextValue() (*T, error)
	Close() error
}

type DeserializeReaderImpl[T any] struct {
	rr           RecordReader
	deserializer Deserializer[T]
	values       []T
	pos          int
}

func (deser *DeserializeReaderImpl[T]) nextBatch() ([]T, error) {
	r, err := deser.rr.Next()
	if err != nil {
		return nil, err
	}
	values := make([]T, r.Len())
	if err := deser.deserializer(r, values); err != nil {
		return nil, err
	}
	return values, nil
}

func (deser *DeserializeReaderImpl[T]) NextValue() (*T, error) {
	if deser.pos >= len(deser.values) {
		values, err := deser.nextBatch()
		if err != nil {
			return nil, err
		}
		deser.pos = 0
		deser.values = values
	}
	ret := &deser.values[deser.pos]
	deser.pos++
	return ret, nil
}

func (deser *DeserializeReaderImpl[T]) Close() error {
	return deser.rr.Close()
}

func NewDeserializeReader[T any](rr RecordReader, deserializer Deserializer[T]) *DeserializeReaderImpl[T] {
	return &DeserializeReaderImpl[T]{
		rr:           rr,
		deserializer: deserializer,
	}
}

var _ Record = (*selectiveRecord)(nil)

// selectiveRecord is a Record that only contains a single field, reusing existing Record.
type selectiveRecord struct {
	r       Record
	fieldId FieldID
}

func (r *selectiveRecord) Column(i FieldID) arrow.Array {
	if i == r.fieldId {
		return r.r.Column(i)
	}
	return nil
}

func (r *selectiveRecord) Len() int {
	return r.r.Len()
}

func (r *selectiveRecord) Release() {
	// do nothing.
}

func (r *selectiveRecord) Retain() {
	// do nothing
}

func newSelectiveRecord(r Record, selectedFieldId FieldID) Record {
	return &selectiveRecord{
		r:       r,
		fieldId: selectedFieldId,
	}
}

var _ RecordWriter = (*CompositeRecordWriter)(nil)

type CompositeRecordWriter struct {
	writers map[FieldID]RecordWriter
}

func (crw *CompositeRecordWriter) GetWrittenUncompressed() uint64 {
	s := uint64(0)
	for _, w := range crw.writers {
		s += w.GetWrittenUncompressed()
	}
	return s
}

func (crw *CompositeRecordWriter) Write(r Record) error {
	for fieldId, w := range crw.writers {
		sr := newSelectiveRecord(r, fieldId)
		if err := w.Write(sr); err != nil {
			return err
		}
	}
	return nil
}

func (crw *CompositeRecordWriter) Close() error {
	if crw != nil {
		for _, w := range crw.writers {
			if w != nil {
				if err := w.Close(); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func NewCompositeRecordWriter(writers map[FieldID]RecordWriter) *CompositeRecordWriter {
	return &CompositeRecordWriter{
		writers: writers,
	}
}

var _ RecordWriter = (*singleFieldRecordWriter)(nil)

type RecordWriterOptions func(*singleFieldRecordWriter)

func WithRecordWriterProps(writerProps *parquet.WriterProperties) RecordWriterOptions {
	return func(w *singleFieldRecordWriter) {
		w.writerProps = writerProps
	}
}

type singleFieldRecordWriter struct {
	fw          *pqarrow.FileWriter
	fieldId     FieldID
	schema      *arrow.Schema
	writerProps *parquet.WriterProperties

	numRows              int
	writtenUncompressed  uint64
	memoryExpansionRatio int
}

func (sfw *singleFieldRecordWriter) Write(r Record) error {
	sfw.numRows += r.Len()
	a := r.Column(sfw.fieldId)

	sfw.writtenUncompressed += calculateActualDataSize(a)
	rec := array.NewRecord(sfw.schema, []arrow.Array{a}, int64(r.Len()))
	defer rec.Release()
	return sfw.fw.WriteBuffered(rec)
}

func (sfw *singleFieldRecordWriter) GetWrittenUncompressed() uint64 {
	return sfw.writtenUncompressed * uint64(sfw.memoryExpansionRatio)
}

func (sfw *singleFieldRecordWriter) Close() error {
	return sfw.fw.Close()
}

func serializeArrayOfVector(
	b array.Builder,
	v any,
	elementType schemapb.DataType,
	schemaDim int,
	elementNullable bool,
) error {
	if v == nil {
		b.AppendNull()
		return nil
	}

	vf, ok := v.(*schemapb.VectorField)
	if !ok {
		return merr.WrapErrServiceInternalMsg("expected *schemapb.VectorField, got %T", v)
	}
	if vf == nil {
		b.AppendNull()
		return nil
	}

	builder, ok := b.(*array.ListBuilder)
	if !ok {
		return merr.WrapErrServiceInternalMsg("expected *array.ListBuilder, got %T", b)
	}

	if elementNullable {
		return serializeElementNullableArrayOfVector(builder, vf, elementType, schemaDim)
	}
	return serializeNonElementNullableArrayOfVector(builder, vf, elementType)
}

func serializeNonElementNullableArrayOfVector(
	builder *array.ListBuilder,
	vf *schemapb.VectorField,
	elementType schemapb.DataType,
) error {
	if err := validateNonElementNullableVectorArrayValidity(
		typeutil.GetVectorArrayElementValidData(vf),
	); err != nil {
		return err
	}

	valueBuilder, ok := builder.ValueBuilder().(*array.FixedSizeBinaryBuilder)
	if !ok {
		return merr.WrapErrServiceInternalMsg(
			"non-element-nullable ArrayOfVector requires FixedSizeBinary child storage, got %T",
			builder.ValueBuilder(),
		)
	}
	bytesPerVector := valueBuilder.Type().(*arrow.FixedSizeBinaryType).ByteWidth

	appendVectorChunks := func(data []byte) error {
		numVectors, err := validateVectorArrayElementCount(len(data), bytesPerVector)
		if err != nil {
			return err
		}
		if err := checkArrowOffset(valueBuilder.Len(), numVectors); err != nil {
			return err
		}
		valueBuilder.Reserve(numVectors)
		builder.Append(true)
		for i := 0; i < numVectors; i++ {
			start := i * bytesPerVector
			valueBuilder.Append(data[start : start+bytesPerVector])
		}
		return nil
	}

	switch elementType {
	case schemapb.DataType_FloatVector:
		if vf.GetFloatVector() == nil {
			return merr.WrapErrServiceInternalMsg("FloatVector data is nil for elementType FloatVector")
		}
		data := vf.GetFloatVector().GetData()
		floatsPerVector := bytesPerVector / 4
		numVectors, err := validateVectorArrayElementCount(len(data), floatsPerVector)
		if err != nil {
			return err
		}
		if err := checkArrowOffset(valueBuilder.Len(), numVectors); err != nil {
			return err
		}
		valueBuilder.Reserve(numVectors)
		builder.Append(true)

		bytes := make([]byte, bytesPerVector)
		for i := 0; i < numVectors; i++ {
			start := i * floatsPerVector
			for j, value := range data[start : start+floatsPerVector] {
				binary.LittleEndian.PutUint32(bytes[j*4:], math.Float32bits(value))
			}
			valueBuilder.Append(bytes)
		}
		return nil

	case schemapb.DataType_BinaryVector:
		binaryVector, ok := vf.GetData().(*schemapb.VectorField_BinaryVector)
		if !ok || binaryVector == nil {
			return merr.WrapErrServiceInternalMsg("BinaryVector data is nil for elementType BinaryVector")
		}
		return appendVectorChunks(binaryVector.BinaryVector)

	case schemapb.DataType_Float16Vector:
		float16Vector, ok := vf.GetData().(*schemapb.VectorField_Float16Vector)
		if !ok || float16Vector == nil {
			return merr.WrapErrServiceInternalMsg("Float16Vector data is nil for elementType Float16Vector")
		}
		return appendVectorChunks(float16Vector.Float16Vector)

	case schemapb.DataType_BFloat16Vector:
		bfloat16Vector, ok := vf.GetData().(*schemapb.VectorField_Bfloat16Vector)
		if !ok || bfloat16Vector == nil {
			return merr.WrapErrServiceInternalMsg("BFloat16Vector data is nil for elementType BFloat16Vector")
		}
		return appendVectorChunks(bfloat16Vector.Bfloat16Vector)

	case schemapb.DataType_Int8Vector:
		int8Vector, ok := vf.GetData().(*schemapb.VectorField_Int8Vector)
		if !ok || int8Vector == nil {
			return merr.WrapErrServiceInternalMsg("Int8Vector data is nil for elementType Int8Vector")
		}
		return appendVectorChunks(int8Vector.Int8Vector)

	case schemapb.DataType_SparseFloatVector:
		return merr.WrapErrServiceInternalMsg("SparseFloatVector in VectorArray not implemented yet")
	default:
		return merr.WrapErrServiceInternalMsg("unsupported elementType for ArrayOfVector: %s", elementType.String())
	}
}

func serializeElementNullableArrayOfVector(
	builder *array.ListBuilder,
	vf *schemapb.VectorField,
	elementType schemapb.DataType,
	schemaDim int,
) error {
	valueBuilder, ok := builder.ValueBuilder().(*array.BinaryBuilder)
	if !ok {
		return merr.WrapErrServiceInternalMsg(
			"element-nullable ArrayOfVector requires Binary child storage, got %T",
			builder.ValueBuilder(),
		)
	}
	bytesPerVector, err := getArrayOfVectorElementByteWidth(elementType, schemaDim)
	if err != nil {
		return err
	}
	elementValidData := typeutil.GetVectorArrayElementValidData(vf)

	prepareRow := func(physicalVectors int) error {
		if err := validateElementNullableVectorArrayValidity(elementValidData, physicalVectors); err != nil {
			return err
		}
		if err := checkArrowOffset(valueBuilder.Len(), len(elementValidData)); err != nil {
			return err
		}
		if err := checkArrowOffset(valueBuilder.DataLen(), physicalVectors*bytesPerVector); err != nil {
			return err
		}
		valueBuilder.Reserve(len(elementValidData))
		valueBuilder.ReserveData(physicalVectors * bytesPerVector)
		builder.Append(true)
		return nil
	}

	appendVectorChunks := func(data []byte) error {
		numVectors, err := validateVectorArrayElementCount(len(data), bytesPerVector)
		if err != nil {
			return err
		}
		if err := prepareRow(numVectors); err != nil {
			return err
		}

		physicalIdx := 0
		for _, valid := range elementValidData {
			if !valid {
				valueBuilder.AppendNull()
				continue
			}
			start := physicalIdx * bytesPerVector
			valueBuilder.Append(data[start : start+bytesPerVector])
			physicalIdx++
		}
		return nil
	}

	switch elementType {
	case schemapb.DataType_FloatVector:
		if vf.GetFloatVector() == nil {
			return merr.WrapErrServiceInternalMsg("FloatVector data is nil for elementType FloatVector")
		}
		data := vf.GetFloatVector().GetData()
		floatsPerVector := bytesPerVector / 4
		numVectors, err := validateVectorArrayElementCount(len(data), floatsPerVector)
		if err != nil {
			return err
		}
		if err := prepareRow(numVectors); err != nil {
			return err
		}

		bytes := make([]byte, bytesPerVector)
		physicalIdx := 0
		for _, valid := range elementValidData {
			if !valid {
				valueBuilder.AppendNull()
				continue
			}
			start := physicalIdx * floatsPerVector
			for j, value := range data[start : start+floatsPerVector] {
				binary.LittleEndian.PutUint32(bytes[j*4:], math.Float32bits(value))
			}
			valueBuilder.Append(bytes)
			physicalIdx++
		}
		return nil

	case schemapb.DataType_BinaryVector:
		binaryVector, ok := vf.GetData().(*schemapb.VectorField_BinaryVector)
		if !ok || binaryVector == nil {
			return merr.WrapErrServiceInternalMsg("BinaryVector data is nil for elementType BinaryVector")
		}
		return appendVectorChunks(binaryVector.BinaryVector)

	case schemapb.DataType_Float16Vector:
		float16Vector, ok := vf.GetData().(*schemapb.VectorField_Float16Vector)
		if !ok || float16Vector == nil {
			return merr.WrapErrServiceInternalMsg("Float16Vector data is nil for elementType Float16Vector")
		}
		return appendVectorChunks(float16Vector.Float16Vector)

	case schemapb.DataType_BFloat16Vector:
		bfloat16Vector, ok := vf.GetData().(*schemapb.VectorField_Bfloat16Vector)
		if !ok || bfloat16Vector == nil {
			return merr.WrapErrServiceInternalMsg("BFloat16Vector data is nil for elementType BFloat16Vector")
		}
		return appendVectorChunks(bfloat16Vector.Bfloat16Vector)

	case schemapb.DataType_Int8Vector:
		int8Vector, ok := vf.GetData().(*schemapb.VectorField_Int8Vector)
		if !ok || int8Vector == nil {
			return merr.WrapErrServiceInternalMsg("Int8Vector data is nil for elementType Int8Vector")
		}
		return appendVectorChunks(int8Vector.Int8Vector)

	case schemapb.DataType_SparseFloatVector:
		return merr.WrapErrServiceInternalMsg("SparseFloatVector in VectorArray not implemented yet")
	default:
		return merr.WrapErrServiceInternalMsg("unsupported elementType for ArrayOfVector: %s", elementType.String())
	}
}

// getArrayOfVectorArrowType returns the appropriate Arrow type for ArrayOfVector.
// A variable-width child keeps null elements from reserving a full vector-sized value slot.
func getArrayOfVectorArrowType(elementType schemapb.DataType, dim int, elementNullable bool) arrow.DataType {
	byteWidth, err := getArrayOfVectorElementByteWidth(elementType, dim)
	if err != nil {
		panic(err)
	}

	if elementNullable {
		// FixedSizeBinary advances by ByteWidth even for null children. Use
		// variable-width Binary so null elements only consume offset/validity
		// metadata; serde validates every non-null child against byteWidth.
		return arrow.ListOfField(arrow.Field{Name: "item", Type: arrow.BinaryTypes.Binary, Nullable: true})
	}
	// Keep the published list<FixedSizeBinary> child nullable by using Arrow's default.
	return arrow.ListOf(&arrow.FixedSizeBinaryType{ByteWidth: byteWidth})
}

func deserializeArrayOfVector(
	a arrow.Array,
	i int,
	elementType schemapb.DataType,
	dim int64,
	_ bool,
	elementNullable bool,
) (any, error) {
	arr, ok := a.(*array.List)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("expected *array.List for ArrayOfVector, got %T", a)
	}
	if i >= arr.Len() {
		return nil, merr.WrapErrServiceInternalMsg("index %d out of bounds for array of length %d", i, arr.Len())
	}
	if arr.IsNull(i) {
		return nil, nil
	}

	if elementNullable {
		return deserializeElementNullableArrayOfVector(arr, i, elementType, dim)
	}
	return deserializeNonElementNullableArrayOfVector(arr, i, elementType, dim)
}

func deserializeNonElementNullableArrayOfVector(
	arr *array.List,
	i int,
	elementType schemapb.DataType,
	dim int64,
) (any, error) {
	byteWidth, err := getArrayOfVectorElementByteWidth(elementType, int(dim))
	if err != nil {
		return nil, err
	}

	start, end := arr.ValueOffsets(i)
	valuesArray := arr.ListValues()
	binaryArray, ok := valuesArray.(*array.FixedSizeBinary)
	if !ok {
		return nil, merr.WrapErrDataIntegrityMsg(
			"non-element-nullable ArrayOfVector requires FixedSizeBinary child storage, got %T",
			valuesArray,
		)
	}
	storedByteWidth := binaryArray.DataType().(*arrow.FixedSizeBinaryType).ByteWidth
	if storedByteWidth != byteWidth {
		return nil, merr.WrapErrDataIntegrityMsg(
			"ArrayOfVector child byte width %d does not match expected width %d",
			storedByteWidth,
			byteWidth,
		)
	}
	if binaryArray.NullN() > 0 {
		for j := start; j < end; j++ {
			if binaryArray.IsNull(int(j)) {
				return nil, merr.WrapErrDataIntegrityMsg(
					"non-element-nullable ArrayOfVector contains null child at logical element %d",
					j-start,
				)
			}
		}
	}

	numVectors := int(end - start)
	extractByteVectors := func() []byte {
		data := make([]byte, numVectors*byteWidth)
		for j := 0; j < numVectors; j++ {
			copy(data[j*byteWidth:], binaryArray.Value(int(start)+j))
		}
		return data
	}

	switch elementType {
	case schemapb.DataType_FloatVector:
		floatData := make([]float32, numVectors*int(dim))
		for j := 0; j < numVectors; j++ {
			vector := arrow.Float32Traits.CastFromBytes(binaryArray.Value(int(start) + j))
			copy(floatData[j*int(dim):], vector)
		}
		return &schemapb.VectorField{
			Dim: dim,
			Data: &schemapb.VectorField_FloatVector{
				FloatVector: &schemapb.FloatArray{Data: floatData},
			},
		}, nil
	case schemapb.DataType_BinaryVector:
		return &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_BinaryVector{BinaryVector: extractByteVectors()},
		}, nil
	case schemapb.DataType_Float16Vector:
		return &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_Float16Vector{Float16Vector: extractByteVectors()},
		}, nil
	case schemapb.DataType_BFloat16Vector:
		return &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: extractByteVectors()},
		}, nil
	case schemapb.DataType_Int8Vector:
		return &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_Int8Vector{Int8Vector: extractByteVectors()},
		}, nil
	default:
		return nil, merr.WrapErrServiceInternalMsg("unsupported element type for ArrayOfVector deserialization: %s", elementType.String())
	}
}

func deserializeElementNullableArrayOfVector(
	arr *array.List,
	i int,
	elementType schemapb.DataType,
	dim int64,
) (any, error) {
	byteWidth, err := getArrayOfVectorElementByteWidth(elementType, int(dim))
	if err != nil {
		return nil, err
	}

	start, end := arr.ValueOffsets(i)
	valuesArray := arr.ListValues()
	binaryArray, ok := valuesArray.(*array.Binary)
	if !ok {
		return nil, merr.WrapErrDataIntegrityMsg(
			"element-nullable ArrayOfVector requires Binary child storage, got %T",
			valuesArray,
		)
	}

	totalBytes := 0
	if start < end {
		offsets := binaryArray.ValueOffsets()
		totalBytes = int(offsets[end] - offsets[start])
	}
	isFloatVector := elementType == schemapb.DataType_FloatVector
	var floatData []float32
	var byteData []byte
	// The byte span is only a capacity hint; null children are never copied.
	if isFloatVector {
		floatData = make([]float32, 0, totalBytes/4)
	} else {
		byteData = make([]byte, 0, totalBytes)
	}
	validData := make([]bool, 0, int(end-start))
	for j := start; j < end; j++ {
		idx := int(j)
		valid := !binaryArray.IsNull(idx)
		validData = append(validData, valid)
		if !valid {
			continue
		}
		vector := binaryArray.Value(idx)
		if actualByteWidth := len(vector); actualByteWidth != byteWidth {
			return nil, merr.WrapErrDataIntegrityMsg(
				"ArrayOfVector child at logical element %d has byte width %d, expected %d",
				j-start,
				actualByteWidth,
				byteWidth,
			)
		}
		if isFloatVector {
			floatData = append(floatData, arrow.Float32Traits.CastFromBytes(vector)...)
		} else {
			byteData = append(byteData, vector...)
		}
	}

	var field *schemapb.VectorField
	switch elementType {
	case schemapb.DataType_FloatVector:
		field = &schemapb.VectorField{
			Dim: dim,
			Data: &schemapb.VectorField_FloatVector{
				FloatVector: &schemapb.FloatArray{Data: floatData},
			},
		}
	case schemapb.DataType_BinaryVector:
		field = &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_BinaryVector{BinaryVector: byteData},
		}
	case schemapb.DataType_Float16Vector:
		field = &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_Float16Vector{Float16Vector: byteData},
		}
	case schemapb.DataType_BFloat16Vector:
		field = &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: byteData},
		}
	case schemapb.DataType_Int8Vector:
		field = &schemapb.VectorField{
			Dim:  dim,
			Data: &schemapb.VectorField_Int8Vector{Int8Vector: byteData},
		}
	default:
		return nil, merr.WrapErrServiceInternalMsg("unsupported element type for ArrayOfVector deserialization: %s", elementType.String())
	}

	typeutil.SetVectorArrayElementValidData(field, validData)
	return field, nil
}

func newSingleFieldRecordWriter(field *schemapb.FieldSchema, writer io.Writer, opts ...RecordWriterOptions) (*singleFieldRecordWriter, error) {
	// calculate memory expansion ratio
	// arrays are serialized by protobuf, where int values may be compacted, see https://protobuf.dev/reference/go/size
	// to correct the actual size, we need to multiply the memory expansion ratio accordingly.
	determineMemoryExpansionRatio := func(field *schemapb.FieldSchema) int {
		if field.DataType == schemapb.DataType_Array {
			if typeutil.IsNativeListArrayField(field) {
				return 1
			}
			elementType := field.GetElementType()
			if typeutil.IsNestedArrayTypeSchema(field.GetTypeSchema()) {
				typeSchema := field.GetTypeSchema()
				for typeSchema.GetArrayElement() != nil {
					typeSchema = typeSchema.GetArrayElement()
				}
				elementType = typeSchema.GetLeafType()
			}
			switch elementType {
			case schemapb.DataType_Int16:
				return 2
			case schemapb.DataType_Int32:
				return 4
			case schemapb.DataType_Int64, schemapb.DataType_Timestamptz:
				return 8
			}
		}
		return 1
	}
	dim, _ := typeutil.GetDim(field)

	var fieldMetadata arrow.Metadata
	var arrowType arrow.DataType
	if field.DataType == schemapb.DataType_ArrayOfVector {
		elementType := field.GetElementType()
		fieldMetadata = arrow.NewMetadata(
			[]string{"elementType", "dim"},
			[]string{fmt.Sprintf("%d", int32(elementType)), fmt.Sprintf("%d", dim)},
		)
	}

	if field.GetNullable() && typeutil.IsSupportedNullableVectorType(field.DataType) && !typeutil.IsSparseFloatVectorType(field.DataType) {
		arrowType = arrow.BinaryTypes.Binary
		fieldMetadata = arrow.NewMetadata(
			[]string{"dim"},
			[]string{fmt.Sprintf("%d", dim)},
		)
	} else {
		var err error
		arrowType, err = ArrowTypeForField(field)
		if err != nil {
			return nil, err
		}
	}

	w := &singleFieldRecordWriter{
		fieldId: field.FieldID,
		schema: arrow.NewSchema([]arrow.Field{
			{
				Name:     strconv.Itoa(int(field.FieldID)),
				Type:     arrowType,
				Nullable: true, // No nullable check here.
				Metadata: fieldMetadata,
			},
		}, nil),
		writerProps: parquet.NewWriterProperties(
			parquet.WithMaxRowGroupLength(math.MaxInt64), // No additional grouping for now.
			parquet.WithCompression(compress.Codecs.Zstd),
			parquet.WithCompressionLevel(3)),
		memoryExpansionRatio: determineMemoryExpansionRatio(field),
	}
	for _, o := range opts {
		o(w)
	}

	// Use appropriate Arrow writer properties for ArrayOfVector
	arrowWriterProps := pqarrow.DefaultWriterProps()
	if field.DataType == schemapb.DataType_ArrayOfVector ||
		(field.GetNullable() && isNullableDenseVectorArrowType(field.DataType)) {
		// Preserve dim/elementType metadata required by binary-backed vector layouts.
		arrowWriterProps = pqarrow.NewArrowWriterProperties(
			pqarrow.WithStoreSchema(),
		)
	}

	fw, err := pqarrow.NewFileWriter(w.schema, writer, w.writerProps, arrowWriterProps)
	if err != nil {
		return nil, err
	}
	w.fw = fw
	return w, nil
}

var _ RecordWriter = (*multiFieldRecordWriter)(nil)

type multiFieldRecordWriter struct {
	fw       *pqarrow.FileWriter
	fieldIDs []FieldID
	schema   *arrow.Schema

	numRows             int
	writtenUncompressed uint64
}

func (mfw *multiFieldRecordWriter) Write(r Record) error {
	mfw.numRows += r.Len()
	columns := make([]arrow.Array, len(mfw.fieldIDs))
	for i, fieldId := range mfw.fieldIDs {
		columns[i] = r.Column(fieldId)
		mfw.writtenUncompressed += calculateActualDataSize(columns[i])
	}
	rec := array.NewRecord(mfw.schema, columns, int64(r.Len()))
	defer rec.Release()
	return mfw.fw.WriteBuffered(rec)
}

func (mfw *multiFieldRecordWriter) GetWrittenUncompressed() uint64 {
	return mfw.writtenUncompressed
}

func (mfw *multiFieldRecordWriter) Close() error {
	return mfw.fw.Close()
}

func newMultiFieldRecordWriter(fieldIDs []FieldID, fields []arrow.Field, writer io.Writer) (*multiFieldRecordWriter, error) {
	schema := arrow.NewSchema(fields, nil)
	fw, err := pqarrow.NewFileWriter(schema, writer,
		parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(math.MaxInt64)), // No additional grouping for now.
		pqarrow.DefaultWriterProps())
	if err != nil {
		return nil, err
	}
	return &multiFieldRecordWriter{
		fw:       fw,
		fieldIDs: fieldIDs,
		schema:   schema,
	}, nil
}

type SerializeWriter[T any] interface {
	WriteValue(value T) error
	Flush() error
	Close() error
}

type SerializeWriterImpl[T any] struct {
	rw         RecordWriter
	serializer Serializer[T]
	batchSize  int

	buffer []T
	pos    int
}

func (sw *SerializeWriterImpl[T]) Flush() error {
	if sw.pos == 0 {
		return nil
	}
	buf := sw.buffer[:sw.pos]
	r, err := sw.serializer(buf)
	if err != nil {
		return err
	}
	defer r.Release()
	if err := sw.rw.Write(r); err != nil {
		return err
	}
	sw.pos = 0
	return nil
}

func (sw *SerializeWriterImpl[T]) WriteValue(value T) error {
	if sw.buffer == nil {
		sw.buffer = make([]T, sw.batchSize)
	}
	sw.buffer[sw.pos] = value
	sw.pos++
	if sw.pos == sw.batchSize {
		if err := sw.Flush(); err != nil {
			return err
		}
	}
	return nil
}

func (sw *SerializeWriterImpl[T]) Close() error {
	if err := sw.Flush(); err != nil {
		return err
	}
	return sw.rw.Close()
}

func NewSerializeRecordWriter[T any](rw RecordWriter, serializer Serializer[T], batchSize int) *SerializeWriterImpl[T] {
	return &SerializeWriterImpl[T]{
		rw:         rw,
		serializer: serializer,
		batchSize:  batchSize,
	}
}

type simpleArrowRecord struct {
	r arrow.Record

	field2Col map[FieldID]int
}

var _ Record = (*simpleArrowRecord)(nil)

func (sr *simpleArrowRecord) Column(i FieldID) arrow.Array {
	colIdx, ok := sr.field2Col[i]
	if !ok {
		panic(fmt.Sprintf("no such field: %d, having %v", i, sr.field2Col))
	}
	return sr.r.Column(colIdx)
}

func (sr *simpleArrowRecord) Len() int {
	return int(sr.r.NumRows())
}

func (sr *simpleArrowRecord) Release() {
	sr.r.Release()
}

func (sr *simpleArrowRecord) Retain() {
	sr.r.Retain()
}

func (sr *simpleArrowRecord) ArrowSchema() *arrow.Schema {
	return sr.r.Schema()
}

func NewSimpleArrowRecord(r arrow.Record, field2Col map[FieldID]int) *simpleArrowRecord {
	return &simpleArrowRecord{
		r:         r,
		field2Col: field2Col,
	}
}

func appendSelectedValues[T any](builder interface {
	Append(T)
	AppendNull()
}, src FieldData, valid []bool, rows []int,
) error {
	values, ok := src.GetDataRows().([]T)
	if !ok {
		return merr.WrapErrParameterInvalidMsg("cannot append %T to %T", src, builder)
	}
	if strings, ok := any(builder).(*array.StringBuilder); ok {
		var size int
		data := any(values).([]string)
		for _, row := range rows {
			size += len(data[row])
		}
		if err := checkArrowOffset(strings.DataLen(), size); err != nil {
			return err
		}
		if strings.Len() == 0 {
			strings.ReserveData(size)
		}
	}
	for _, row := range rows {
		if len(valid) > 0 && !valid[row] {
			builder.AppendNull()
		} else {
			builder.Append(values[row])
		}
	}
	return nil
}

// Gather directly for primitive and fixed-width columns. A compact nullable
// vector needs the source's logical-to-physical mapping, so use its typed
// CopyFrom implementation and discard that column before moving to the next.
func serializeSelectedBatch(builder array.Builder, src FieldData, field *schemapb.FieldSchema, rows []int) error {
	valid, err := batchValidity(src, field.GetNullable(), src.RowNum())
	if err != nil {
		return err
	}
	if _, fixed := builder.(*array.FixedSizeBinaryBuilder); fixed && !field.GetNullable() {
		return serializeDenseVectorFieldData(builder, src, false, field.GetDataType(), rows)
	}
	builder.Reserve(len(rows))
	switch b := builder.(type) {
	case *array.BooleanBuilder:
		return appendSelectedValues(b, src, valid, rows)
	case *array.Int8Builder:
		return appendSelectedValues(b, src, valid, rows)
	case *array.Int16Builder:
		return appendSelectedValues(b, src, valid, rows)
	case *array.Int32Builder:
		return appendSelectedValues(b, src, valid, rows)
	case *array.Int64Builder:
		return appendSelectedValues(b, src, valid, rows)
	case *array.Float32Builder:
		return appendSelectedValues(b, src, valid, rows)
	case *array.Float64Builder:
		return appendSelectedValues(b, src, valid, rows)
	case *array.StringBuilder:
		return appendSelectedValues(b, src, valid, rows)
	default:
		column, err := NewFieldDataBuilder(field.DataType, field).WithCapacity(len(rows)).Build()
		if err != nil {
			return err
		}
		if err := column.CopyFrom(src, rows); err != nil {
			return err
		}
		return serdeMap[field.DataType].serializeBatch(builder, column, field.GetNullable())
	}
}

func BuildRecord(b *array.RecordBuilder, data *InsertData, schema *schemapb.CollectionSchema) error {
	return buildRecord(b, data, schema, nil)
}

func buildRecord(b *array.RecordBuilder, data *InsertData, schema *schemapb.CollectionSchema, rows []int) error {
	if data == nil {
		return nil
	}
	idx := 0
	serializeField := func(field *schemapb.FieldSchema) error {
		fBuilder := b.Field(idx)
		idx++
		typeEntry, ok := serdeMap[field.DataType]
		if !ok {
			panic("unknown type")
		}
		fieldData, exists := data.Data[field.FieldID]
		if !exists {
			return merr.WrapErrFieldNotFound(field.FieldID, fmt.Sprintf("field %s not found", field.Name))
		}

		if fieldData.RowNum() == 0 {
			return merr.WrapErrServiceInternalMsg("row num is 0 for field %s", field.Name)
		}

		switch fd := fieldData.(type) {
		case *ArrayFieldData:
			if fd.GetElementNullable() != field.GetElementNullable() {
				return merr.WrapErrServiceInternalMsg(
					"element_nullable mismatch for array field %s: schema=%t, data=%t",
					field.GetName(), field.GetElementNullable(), fd.GetElementNullable())
			}
		case *VectorArrayFieldData:
			if fd.GetElementNullable() != field.GetElementNullable() {
				return merr.WrapErrServiceInternalMsg(
					"element_nullable mismatch for array of vector field %s: schema=%t, data=%t",
					field.GetName(), field.GetElementNullable(), fd.GetElementNullable())
			}
		}

		if typeEntry.serializeBatch != nil {
			if rows != nil {
				return serializeSelectedBatch(fBuilder, fieldData, field, rows)
			}
			if err := typeEntry.serializeBatch(fBuilder, fieldData, field.GetNullable()); err != nil {
				return merr.Wrapf(err, "serialize error on type %s", field.DataType.String())
			}
			return nil
		}

		// Get element type for ArrayOfVector, otherwise use None.
		elementType := schemapb.DataType_None
		dim := 0
		if field.DataType == schemapb.DataType_ArrayOfVector {
			elementType = field.GetElementType()
			fieldDim, err := typeutil.GetDim(field)
			if err != nil {
				return merr.WrapErrAsSysError(
					merr.Wrapf(err, "get dimension for ArrayOfVector field %s", field.GetName()),
				)
			}
			dim = int(fieldDim)
		}

		count := fieldData.RowNum()
		if rows != nil {
			count = len(rows)
		}
		for i := 0; i < count; i++ {
			row := i
			if rows != nil {
				row = rows[i]
			}
			rowData := fieldData.GetRow(row)
			var err error
			if field.GetDataType() == schemapb.DataType_Array && typeutil.IsNativeListArrayField(field) {
				err = SerializeNativeArrayRow(fBuilder, rowData, field)
			} else {
				err = typeEntry.serialize(fBuilder, rowData, elementType, dim, field.GetElementNullable())
			}
			if err != nil {
				return merr.Wrapf(err, "serialize error on type %s", field.DataType.String())
			}
		}
		return nil
	}
	for _, field := range schema.GetFields() {
		if err := serializeField(field); err != nil {
			return err
		}
	}
	for _, structField := range schema.GetStructArrayFields() {
		for _, field := range structField.GetFields() {
			if err := serializeField(field); err != nil {
				return err
			}
		}
	}
	return nil
}

func calculateActualDataSize(a arrow.Array) uint64 {
	data := a.Data()
	if data == nil {
		return 0
	}

	return ActualSizeInBytes(data)
}

// RecordRangeSize returns the uncompressed size of rows [start, end) of r over
// the fields of schema, counted the way the record writers count the bytes
// they have written (GetWrittenUncompressed). Fields absent from r count as 0.
// The rows are measured on slice views, no data is copied.
func RecordRangeSize(schema *schemapb.CollectionSchema, r Record, start, end int) uint64 {
	if start >= end {
		return 0
	}
	var size uint64
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		col, ok := TryRecordColumn(r, field.GetFieldID())
		if !ok || col == nil {
			continue
		}
		if start == 0 && end == col.Len() {
			size += calculateActualDataSize(col)
			continue
		}
		slice := array.NewSlice(col, int64(start), int64(end))
		size += calculateActualDataSize(slice)
		slice.Release()
	}
	return size
}

// calculate preciese data size of sliced ArrayData
func ActualSizeInBytes(data arrow.ArrayData) uint64 {
	return arrayRangeBytes(data, 0, data.Len())
}

// Measure a borrowed range without allocating a slice for each list cell.
func arrayRangeBytes(data arrow.ArrayData, start, length int) uint64 {
	var size uint64
	dt := data.DataType()
	offset := data.Offset() + start
	buffers := data.Buffers()

	switch dt.ID() {
	case arrow.NULL:
		return 0

	case arrow.BOOL:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}

	case arrow.UINT8, arrow.INT8:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64(length)
		}

	case arrow.UINT16, arrow.INT16, arrow.FLOAT16:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64(length * 2)
		}

	case arrow.UINT32, arrow.INT32, arrow.FLOAT32, arrow.DATE32, arrow.TIME32,
		arrow.INTERVAL_MONTHS:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64(length * 4)
		}

	case arrow.UINT64, arrow.INT64, arrow.FLOAT64, arrow.DATE64, arrow.TIME64,
		arrow.TIMESTAMP, arrow.DURATION, arrow.INTERVAL_DAY_TIME:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64(length * 8)
		}

	case arrow.INTERVAL_MONTH_DAY_NANO:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64(length * 16)
		}

	case arrow.DECIMAL128:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64(length * 16)
		}

	case arrow.DECIMAL256:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64(length * 32)
		}

	case arrow.FIXED_SIZE_BINARY:
		fsbType := dt.(*arrow.FixedSizeBinaryType)
		byteWidth := fsbType.ByteWidth
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64(length * byteWidth)
		}

	case arrow.STRING, arrow.BINARY:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil && buffers[2] != nil {
			size += uint64((length + 1) * 4)
			offsets := arrow.Int32Traits.CastFromBytes(buffers[1].Bytes())
			if offset+length < len(offsets) {
				dataStart := offsets[offset]
				dataEnd := offsets[offset+length]
				size += uint64(dataEnd - dataStart)
			}
		}

	case arrow.LARGE_STRING, arrow.LARGE_BINARY:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil && buffers[2] != nil {
			size += uint64((length + 1) * 8)
			offsets := arrow.Int64Traits.CastFromBytes(buffers[1].Bytes())
			if offset+length < len(offsets) {
				dataStart := offsets[offset]
				dataEnd := offsets[offset+length]
				size += uint64(dataEnd - dataStart)
			}
		}

	case arrow.STRING_VIEW, arrow.BINARY_VIEW:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64(length * arrow.ViewHeaderSizeBytes)
		}
		for i := 2; i < len(buffers); i++ {
			if buffers[i] != nil {
				size += uint64(buffers[i].Len())
			}
		}

	case arrow.LIST, arrow.MAP:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64((length + 1) * 4)
		}
		if len(data.Children()) > 0 && buffers[1] != nil {
			offsets := arrow.Int32Traits.CastFromBytes(buffers[1].Bytes())
			if offset+length < len(offsets) {
				start, end := offsets[offset], offsets[offset+length]
				size += arrayRangeBytes(data.Children()[0], int(start), int(end-start))
			}
		}

	case arrow.LARGE_LIST:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64((length + 1) * 8)
		}
		if len(data.Children()) > 0 && buffers[1] != nil {
			offsets := arrow.Int64Traits.CastFromBytes(buffers[1].Bytes())
			if offset+length < len(offsets) {
				start, end := offsets[offset], offsets[offset+length]
				size += arrayRangeBytes(data.Children()[0], int(start), int(end-start))
			}
		}

	case arrow.LIST_VIEW:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64(length * 4)
		}
		if buffers[2] != nil {
			size += uint64(length * 4)
		}
		for _, child := range data.Children() {
			size += ActualSizeInBytes(child)
		}

	case arrow.LARGE_LIST_VIEW:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		if buffers[1] != nil {
			size += uint64(length * 8)
		}
		if buffers[2] != nil {
			size += uint64(length * 8)
		}
		for _, child := range data.Children() {
			size += ActualSizeInBytes(child)
		}

	case arrow.FIXED_SIZE_LIST:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		for _, child := range data.Children() {
			size += ActualSizeInBytes(child)
		}

	case arrow.STRUCT:
		if buffers[0] != nil {
			size += uint64(bitutil.BytesForBits(int64(length)))
		}
		for _, child := range data.Children() {
			size += ActualSizeInBytes(child)
		}

	case arrow.SPARSE_UNION:
		if buffers[0] != nil {
			size += uint64(length)
		}
		for _, child := range data.Children() {
			size += ActualSizeInBytes(child)
		}

	case arrow.DENSE_UNION:
		if buffers[0] != nil {
			size += uint64(length)
		}
		if buffers[1] != nil {
			size += uint64(length * 4)
		}
		for _, child := range data.Children() {
			size += ActualSizeInBytes(child)
		}

	case arrow.DICTIONARY:
		for _, buf := range buffers {
			if buf != nil {
				size += uint64(buf.Len())
			}
		}
		if dict := data.Dictionary(); dict != nil {
			size += ActualSizeInBytes(dict)
		}

	case arrow.RUN_END_ENCODED:
		for _, child := range data.Children() {
			size += ActualSizeInBytes(child)
		}

	case arrow.EXTENSION:
		extType := dt.(arrow.ExtensionType)
		storageData := array.NewData(extType.StorageType(), length, buffers, data.Children(), data.NullN(), offset)
		size = ActualSizeInBytes(storageData)
		storageData.Release()

	default:
		for _, buf := range buffers {
			if buf != nil {
				size += uint64(buf.Len())
			}
		}
		for _, child := range data.Children() {
			size += ActualSizeInBytes(child)
		}
	}

	return size
}
