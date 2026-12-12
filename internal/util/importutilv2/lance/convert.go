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

package lance

import (
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/parameterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// isSupportedType reports whether Lance import can read a field of this type:
// scalars and FP32 vectors.
func isSupportedType(dataType schemapb.DataType) bool {
	switch dataType {
	case schemapb.DataType_Bool,
		schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64,
		schemapb.DataType_Float, schemapb.DataType_Double,
		schemapb.DataType_VarChar, schemapb.DataType_String,
		schemapb.DataType_FloatVector:
		return true
	default:
		return false
	}
}

// appendRecord appends every row of rec to insertData. It copies each value,
// because rec is backed by memory that is released after the next read.
func appendRecord(insertData *storage.InsertData, fields []*schemapb.FieldSchema, rec arrow.Record) error {
	for _, field := range fields {
		idx, err := columnIndex(rec, field)
		if err != nil {
			return err
		}
		fieldData, ok := insertData.Data[field.GetFieldID()]
		if !ok {
			return merr.WrapErrServiceInternalMsg("field '%s' is missing from the insert data", field.GetName())
		}
		if err := appendColumn(fieldData, field, rec.Column(idx)); err != nil {
			return err
		}
	}
	return nil
}

func appendColumn(fieldData storage.FieldData, field *schemapb.FieldSchema, col arrow.Array) error {
	switch field.GetDataType() {
	case schemapb.DataType_Bool:
		arr, ok := col.(*array.Boolean)
		if !ok {
			return typeErr(field, col)
		}
		return appendRows(fieldData, field, col, func(i int) any { return arr.Value(i) })
	case schemapb.DataType_Int8:
		arr, ok := col.(*array.Int8)
		if !ok {
			return typeErr(field, col)
		}
		return appendRows(fieldData, field, col, func(i int) any { return arr.Value(i) })
	case schemapb.DataType_Int16:
		arr, ok := col.(*array.Int16)
		if !ok {
			return typeErr(field, col)
		}
		return appendRows(fieldData, field, col, func(i int) any { return arr.Value(i) })
	case schemapb.DataType_Int32:
		arr, ok := col.(*array.Int32)
		if !ok {
			return typeErr(field, col)
		}
		return appendRows(fieldData, field, col, func(i int) any { return arr.Value(i) })
	case schemapb.DataType_Int64:
		arr, ok := col.(*array.Int64)
		if !ok {
			return typeErr(field, col)
		}
		return appendRows(fieldData, field, col, func(i int) any { return arr.Value(i) })
	case schemapb.DataType_Float:
		arr, ok := col.(*array.Float32)
		if !ok {
			return typeErr(field, col)
		}
		if err := verifyFloats(field, col, func(i int) float64 { return float64(arr.Value(i)) }); err != nil {
			return err
		}
		return appendRows(fieldData, field, col, func(i int) any { return arr.Value(i) })
	case schemapb.DataType_Double:
		arr, ok := col.(*array.Float64)
		if !ok {
			return typeErr(field, col)
		}
		if err := verifyFloats(field, col, func(i int) float64 { return arr.Value(i) }); err != nil {
			return err
		}
		return appendRows(fieldData, field, col, func(i int) any { return arr.Value(i) })
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		return appendStrings(fieldData, field, col)
	case schemapb.DataType_FloatVector:
		return appendFloatVectors(fieldData, field, col)
	default:
		return merr.WrapErrImportFailedMsg("lance import does not support data type %s of field '%s' yet",
			field.GetDataType().String(), field.GetName())
	}
}

// appendRows appends each row of col; a null row is appended as nil, which a
// nullable field stores as null.
func appendRows(fieldData storage.FieldData, field *schemapb.FieldSchema, col arrow.Array, value func(i int) any) error {
	for i := 0; i < col.Len(); i++ {
		if col.IsNull(i) {
			if !field.GetNullable() {
				return nullErr(field)
			}
			if err := fieldData.AppendRow(nil); err != nil {
				return err
			}
			continue
		}
		if err := fieldData.AppendRow(value(i)); err != nil {
			return err
		}
	}
	return nil
}

// verifyFloats rejects NaN and infinity in the non-null rows of col, as the
// other import readers do.
func verifyFloats(field *schemapb.FieldSchema, col arrow.Array, value func(i int) float64) error {
	for i := 0; i < col.Len(); i++ {
		if col.IsNull(i) {
			continue
		}
		if err := typeutil.VerifyFloat(value(i)); err != nil {
			return merr.Wrapf(err, "invalid value of field '%s'", field.GetName())
		}
	}
	return nil
}

func appendStrings(fieldData storage.FieldData, field *schemapb.FieldSchema, col arrow.Array) error {
	var value func(i int) string
	switch arr := col.(type) {
	case *array.String:
		value = arr.Value
	case *array.LargeString:
		value = arr.Value
	default:
		return typeErr(field, col)
	}
	// VarChar and String are both checked for UTF-8 and max_length, as the
	// parquet reader does.
	maxLength, err := parameterutil.GetMaxLength(field)
	if err != nil {
		return err
	}
	for i := 0; i < col.Len(); i++ {
		if col.IsNull(i) {
			continue
		}
		if err := common.CheckValidString(value(i), maxLength, field); err != nil {
			return err
		}
	}
	return appendRows(fieldData, field, col, func(i int) any {
		// Value points into Arrow memory, so clone it.
		return strings.Clone(value(i))
	})
}

// appendFloatVectors reads FP32 vectors stored as fixed_size_list<float32>
// (Lance's vector type) or list<float32>; every vector must have dim values.
func appendFloatVectors(fieldData storage.FieldData, field *schemapb.FieldSchema, col arrow.Array) error {
	dim, err := typeutil.GetDim(field)
	if err != nil {
		return err
	}
	var (
		values  arrow.Array
		offsets func(i int) (int64, int64)
	)
	switch arr := col.(type) {
	case *array.FixedSizeList:
		values, offsets = arr.ListValues(), arr.ValueOffsets
	case *array.List:
		values, offsets = arr.ListValues(), arr.ValueOffsets
	case *array.LargeList:
		values, offsets = arr.ListValues(), arr.ValueOffsets
	default:
		return typeErr(field, col)
	}
	floats, ok := values.(*array.Float32)
	if !ok {
		return merr.WrapErrImportFailedMsg("lance column '%s' must hold float32 values for field '%s', got %s",
			field.GetName(), field.GetName(), values.DataType().String())
	}
	data := floats.Float32Values()
	for i := 0; i < col.Len(); i++ {
		if col.IsNull(i) {
			continue
		}
		start, end := offsets(i)
		// Check the offsets before using them, so a malformed batch returns
		// an error instead of panicking.
		if start < 0 || start > end || end > int64(len(data)) {
			return merr.WrapErrServiceInternalMsg("vector of field '%s' is out of range of its values", field.GetName())
		}
		if end-start != dim {
			return merr.WrapErrImportFailedMsg("vector of field '%s' has %d values, expected dim %d",
				field.GetName(), end-start, dim)
		}
		if floats.NullN() > 0 {
			for j := start; j < end; j++ {
				if floats.IsNull(int(j)) {
					return merr.WrapErrImportFailedMsg("vector of field '%s' contains a null value", field.GetName())
				}
			}
		}
		if err := typeutil.VerifyFloats32(data[start:end]); err != nil {
			return merr.Wrapf(err, "invalid vector of field '%s'", field.GetName())
		}
	}
	return appendRows(fieldData, field, col, func(i int) any {
		start, end := offsets(i)
		// Copy out of Arrow memory.
		return append([]float32(nil), data[start:end]...)
	})
}

func typeErr(field *schemapb.FieldSchema, col arrow.Array) error {
	return merr.WrapErrImportFailedMsg("lance column '%s' has type %s, which cannot be imported into field '%s' of type %s",
		field.GetName(), col.DataType().String(), field.GetName(), field.GetDataType().String())
}

func nullErr(field *schemapb.FieldSchema) error {
	return merr.WrapErrImportFailedMsg("lance column '%s' has a null value, but field '%s' is not nullable",
		field.GetName(), field.GetName())
}
