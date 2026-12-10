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
		// Arrow packs booleans into bits, so they are unpacked once per column.
		values := make([]bool, arr.Len())
		for i := range values {
			values[i] = arr.IsValid(i) && arr.Value(i)
		}
		return appendValues(fieldData, field, col, values, field.GetDefaultValue().GetBoolData())
	case schemapb.DataType_Int8:
		arr, ok := col.(*array.Int8)
		if !ok {
			return typeErr(field, col)
		}
		return appendValues(fieldData, field, col, arr.Int8Values(), int8(field.GetDefaultValue().GetIntData()))
	case schemapb.DataType_Int16:
		arr, ok := col.(*array.Int16)
		if !ok {
			return typeErr(field, col)
		}
		return appendValues(fieldData, field, col, arr.Int16Values(), int16(field.GetDefaultValue().GetIntData()))
	case schemapb.DataType_Int32:
		arr, ok := col.(*array.Int32)
		if !ok {
			return typeErr(field, col)
		}
		return appendValues(fieldData, field, col, arr.Int32Values(), field.GetDefaultValue().GetIntData())
	case schemapb.DataType_Int64:
		arr, ok := col.(*array.Int64)
		if !ok {
			return typeErr(field, col)
		}
		return appendValues(fieldData, field, col, arr.Int64Values(), field.GetDefaultValue().GetLongData())
	case schemapb.DataType_Float:
		arr, ok := col.(*array.Float32)
		if !ok {
			return typeErr(field, col)
		}
		if err := verifyFloats(field, col, arr.Float32Values(), typeutil.VerifyFloats32); err != nil {
			return err
		}
		return appendValues(fieldData, field, col, arr.Float32Values(), field.GetDefaultValue().GetFloatData())
	case schemapb.DataType_Double:
		arr, ok := col.(*array.Float64)
		if !ok {
			return typeErr(field, col)
		}
		if err := verifyFloats(field, col, arr.Float64Values(), typeutil.VerifyFloats64); err != nil {
			return err
		}
		return appendValues(fieldData, field, col, arr.Float64Values(), field.GetDefaultValue().GetDoubleData())
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		switch arr := col.(type) {
		case *array.String:
			return appendStrings(fieldData, field, col, arr.ValueBytes(), arr.ValueOffsets())
		case *array.LargeString:
			return appendStrings(fieldData, field, col, arr.ValueBytes(), arr.ValueOffsets())
		default:
			return typeErr(field, col)
		}
	case schemapb.DataType_FloatVector:
		return appendFloatVectors(fieldData, field, col)
	default:
		return merr.WrapErrImportFailedMsg("lance import does not support data type %s of field '%s' yet",
			field.GetDataType().String(), field.GetName())
	}
}

// validity returns how the rows of col are stored: the validity of every row
// for a nullable field, and nil for a field that is not nullable.
//
// A field with a default value stores the default in place of every null, so
// all of its rows are valid. This is what the insert path and the other import
// readers do (parquet's fillWithDefaultValueImpl). Otherwise a nullable field
// stores nulls, and a null in a field that is not nullable is an error.
func validity(field *schemapb.FieldSchema, col arrow.Array) ([]bool, error) {
	hasDefault := field.GetDefaultValue() != nil
	if !field.GetNullable() {
		if col.NullN() > 0 && !hasDefault {
			return nil, nullErr(field)
		}
		return nil, nil
	}
	valid := make([]bool, col.Len())
	for i := range valid {
		valid[i] = hasDefault || col.IsValid(i)
	}
	return valid, nil
}

// appendValues appends a whole column of fixed-width values with one
// AppendRows call. values may point into Arrow memory, which AppendRows copies.
// A null row holds nullValue: the field's default value when it has one, and
// otherwise the zero value, as AppendRow(nil) stores.
func appendValues[T any](fieldData storage.FieldData, field *schemapb.FieldSchema, col arrow.Array, values []T, nullValue T) error {
	valid, err := validity(field, col)
	if err != nil {
		return err
	}
	if col.NullN() > 0 {
		// Arrow leaves the value of a null slot undefined. Set it in a copy, so
		// the Arrow buffer itself is never written.
		values = append([]T(nil), values...)
		for i := range values {
			if col.IsNull(i) {
				values[i] = nullValue
			}
		}
	}
	return fieldData.AppendRows(values, valid)
}

// verifyFloats rejects NaN and infinity in the non-null rows of col, as the
// other import readers do.
func verifyFloats[T float32 | float64](field *schemapb.FieldSchema, col arrow.Array, values []T, verifyAll func([]T) error) error {
	if col.NullN() == 0 {
		if err := verifyAll(values); err != nil {
			return merr.Wrapf(err, "invalid value of field '%s'", field.GetName())
		}
		return nil
	}
	for i, v := range values {
		if col.IsNull(i) {
			continue
		}
		if err := typeutil.VerifyFloat(float64(v)); err != nil {
			return merr.Wrapf(err, "invalid value of field '%s'", field.GetName())
		}
	}
	return nil
}

// appendStrings appends a utf8 or large_utf8 column. The column's value bytes
// are copied into one Go string and every row is a substring of it: one
// allocation per column instead of one per row, and no row points into Arrow
// memory. valueBytes and offsets are the column's own, so offsets[0] is the
// start of valueBytes.
func appendStrings[O int32 | int64](fieldData storage.FieldData, field *schemapb.FieldSchema, col arrow.Array,
	valueBytes []byte, offsets []O,
) error {
	valid, err := validity(field, col)
	if err != nil {
		return err
	}
	// VarChar and String are both checked for UTF-8 and max_length, as the
	// parquet reader does.
	maxLength, err := parameterutil.GetMaxLength(field)
	if err != nil {
		return err
	}
	if len(offsets) != col.Len()+1 {
		return merr.WrapErrServiceInternalMsg("string column of field '%s' has %d offsets for %d rows",
			field.GetName(), len(offsets), col.Len())
	}
	data := string(valueBytes)
	// A null row holds the default value when the field has one, otherwise "".
	nullValue := field.GetDefaultValue().GetStringData()
	values := make([]string, col.Len())
	for i := range values {
		if col.IsNull(i) {
			values[i] = nullValue
			continue
		}
		start, end := int64(offsets[i]-offsets[0]), int64(offsets[i+1]-offsets[0])
		if start < 0 || start > end || end > int64(len(data)) {
			return merr.WrapErrServiceInternalMsg("string of field '%s' is out of range of its values", field.GetName())
		}
		values[i] = data[start:end]
		if err := common.CheckValidString(values[i], maxLength, field); err != nil {
			return err
		}
	}
	return fieldData.AppendRows(values, valid)
}

// appendFloatVectors reads FP32 vectors stored as fixed_size_list<float32>
// (Lance's vector type) or list<float32>; every vector must have dim values.
// A nullable vector field stores only its valid rows, so null rows add no
// values.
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
	valid, err := validity(field, col)
	if err != nil {
		return err
	}
	data := floats.Float32Values()
	rows := col.Len()
	for i := 0; i < rows; i++ {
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
	if rows == 0 {
		return nil
	}
	if col.NullN() == 0 {
		// Consecutive rows are adjacent in the values array, so the whole column
		// is one range: AppendRows copies it once.
		first, _ := offsets(0)
		_, last := offsets(rows - 1)
		if last-first == int64(rows)*dim {
			return fieldData.AppendRows(data[first:last], valid)
		}
	}
	compact := make([]float32, 0, int64(rows-col.NullN())*dim)
	for i := 0; i < rows; i++ {
		if col.IsNull(i) {
			continue
		}
		start, end := offsets(i)
		compact = append(compact, data[start:end]...)
	}
	return fieldData.AppendRows(compact, valid)
}

func typeErr(field *schemapb.FieldSchema, col arrow.Array) error {
	return merr.WrapErrImportFailedMsg("lance column '%s' has type %s, which cannot be imported into field '%s' of type %s",
		field.GetName(), col.DataType().String(), field.GetName(), field.GetDataType().String())
}

func nullErr(field *schemapb.FieldSchema) error {
	return merr.WrapErrImportFailedMsg("lance column '%s' has a null value, but field '%s' is not nullable",
		field.GetName(), field.GetName())
}
