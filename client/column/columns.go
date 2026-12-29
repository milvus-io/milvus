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

package column

import (
	"fmt"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/entity"
)

// Column interface field type for column-based data frame
type Column interface {
	Name() string
	Type() entity.FieldType
	Len() int
	Slice(int, int) Column
	FieldData() *schemapb.FieldData
	AppendValue(interface{}) error
	Get(int) (interface{}, error)
	GetAsInt64(int) (int64, error)
	GetAsString(int) (string, error)
	GetAsDouble(int) (float64, error)
	GetAsBool(int) (bool, error)
	// nullable related API
	AppendNull() error
	IsNull(int) (bool, error)
	Nullable() bool
	SetNullable(bool)
	ValidateNullable() error
	CompactNullableValues()
	ValidCount() int
}

var errFieldDataTypeNotMatch = errors.New("FieldData type not matched")

// IDColumns converts schemapb.IDs to corresponding column
// currently Int64 / string may be in IDs
// Cap each bounded slice at its end so appending IDs cannot overwrite the next query.
func IDColumns(schema *entity.Schema, ids *schemapb.IDs, begin, end int) (Column, error) {
	var idColumn Column
	pkField := schema.PKField()
	if pkField == nil {
		return nil, errors.New("PK Field not found")
	}
	switch pkField.DataType {
	case entity.FieldTypeInt64:
		data := ids.GetIntId().GetData()
		if data == nil {
			return NewColumnInt64(pkField.Name, nil), nil
		}
		if end >= 0 {
			idColumn = NewColumnInt64(pkField.Name, data[begin:end:end])
		} else {
			idColumn = NewColumnInt64(pkField.Name, data[begin:])
		}
	case entity.FieldTypeVarChar, entity.FieldTypeString:
		data := ids.GetStrId().GetData()
		if data == nil {
			return NewColumnVarChar(pkField.Name, nil), nil
		}
		if end >= 0 {
			idColumn = NewColumnVarChar(pkField.Name, data[begin:end:end])
		} else {
			idColumn = NewColumnVarChar(pkField.Name, data[begin:])
		}
	default:
		return nil, fmt.Errorf("unsupported id type %v", pkField.DataType)
	}
	return idColumn, nil
}

func parseScalarData[T any, COL Column, NCOL Column](
	name string,
	data []T,
	start, end int,
	validData []bool,
	creator func(string, []T) COL,
	nullableCreator func(string, []T, []bool, ...ColumnOption[T]) (NCOL, error),
) (Column, error) {
	logicalLen := len(data)
	if validData != nil {
		logicalLen = len(validData)
	}
	start, end, err := normalizeFieldDataRange(name, start, end, logicalLen)
	if err != nil {
		return nil, err
	}

	if validData != nil {
		sparseMode := len(data) == logicalLen
		valueStart, valueEnd := start, end
		if !sparseMode {
			var validCount int
			valueStart, valueEnd, validCount = countValidBounds(validData, start, end)
			if len(data) != validCount {
				return nil, fmt.Errorf("scalar field %q payload row count %d does not match logical row count %d or valid count %d",
					name, len(data), logicalLen, validCount)
			}
		}

		selectedValidData := validData[start:end]
		if sparseMode {
			data = data[start:end]
		} else {
			data = data[valueStart:valueEnd]
		}
		ncol, err := nullableCreator(name, data, selectedValidData, WithSparseNullableMode[T](sparseMode))
		if err != nil {
			return nil, err
		}
		// An empty nullable slice has no validity bits, but it must retain the
		// nullable schema state for its parent struct array.
		ncol.SetNullable(true)
		return ncol, ncol.ValidateNullable()
	}

	data = data[start:end]
	return creator(name, data), nil
}

func countValidBounds(validData []bool, start, end int) (int, int, int) {
	valueStart := 0
	valueEnd := 0
	validCount := 0
	for idx, valid := range validData {
		if !valid {
			continue
		}
		validCount++
		if idx < start {
			valueStart++
		}
		if idx < end {
			valueEnd++
		}
	}
	return valueStart, valueEnd, validCount
}

func normalizeFieldDataRange(fieldName string, start, end, logicalLen int) (int, int, error) {
	if start < 0 || start > logicalLen {
		return 0, 0, fmt.Errorf("field %q row range start %d is outside [0, %d]", fieldName, start, logicalLen)
	}
	if end == -1 {
		end = logicalLen
	} else if end < 0 || end > logicalLen {
		return 0, 0, fmt.Errorf("field %q row range end %d is outside [0, %d]", fieldName, end, logicalLen)
	}
	if start > end {
		return 0, 0, fmt.Errorf("field %q row range [%d, %d) has start after end", fieldName, start, end)
	}
	return start, end, nil
}

// vectorRows computes the logical row count of a flat vector slice given the
// per-row byte/element size. An empty payload yields 0 rows; a non-empty
// payload with a non-positive row size (e.g. Dim == 0 carried by a malformed
// server response) is an error, because silently returning an empty column
// would discard data the caller cannot distinguish from a valid empty result.
func vectorRows(fieldName string, dataLen, rowSize int) (int, error) {
	if dataLen == 0 {
		return 0, nil
	}
	if rowSize <= 0 {
		return 0, fmt.Errorf("field %q has non-empty vector payload of length %d with non-positive row size %d", fieldName, dataLen, rowSize)
	}
	return dataLen / rowSize, nil
}

func parseArrayData(fieldName string, elementType schemapb.DataType, fieldDataList []*schemapb.ScalarField, validData []bool, begin, end int) (Column, error) {
	if elementType == schemapb.DataType_Array {
		return parseNestedArrayData(fieldName, fieldDataList, validData, begin, end)
	}
	// Element-nullable rows carry their element validity; rows of a column whose elements
	// cannot be null never do.
	elementNullable := hasScalarElementValidData(fieldDataList)
	switch elementType {
	case schemapb.DataType_Bool:
		get := func(fd *schemapb.ScalarField) []bool {
			return fd.GetBoolData().GetData()
		}
		if elementNullable {
			col := NewColumnBoolArray(fieldName, nil)
			return col, parseElementNullableArray(col.columnArrayBase, fieldDataList, get, validData, begin, end)
		}
		return parseScalarData(fieldName, lo.Map(fieldDataList, func(fd *schemapb.ScalarField, _ int) []bool { return get(fd) }),
			begin, end, validData, NewColumnBoolArray, NewNullableColumnBoolArray)

	case schemapb.DataType_Int8:
		get := func(fd *schemapb.ScalarField) []int8 {
			return int32ToType[int8](fd.GetIntData().GetData())
		}
		if elementNullable {
			col := NewColumnInt8Array(fieldName, nil)
			return col, parseElementNullableArray(col.columnArrayBase, fieldDataList, get, validData, begin, end)
		}
		return parseScalarData(fieldName, lo.Map(fieldDataList, func(fd *schemapb.ScalarField, _ int) []int8 { return get(fd) }),
			begin, end, validData, NewColumnInt8Array, NewNullableColumnInt8Array)

	case schemapb.DataType_Int16:
		get := func(fd *schemapb.ScalarField) []int16 {
			return int32ToType[int16](fd.GetIntData().GetData())
		}
		if elementNullable {
			col := NewColumnInt16Array(fieldName, nil)
			return col, parseElementNullableArray(col.columnArrayBase, fieldDataList, get, validData, begin, end)
		}
		return parseScalarData(fieldName, lo.Map(fieldDataList, func(fd *schemapb.ScalarField, _ int) []int16 { return get(fd) }),
			begin, end, validData, NewColumnInt16Array, NewNullableColumnInt16Array)

	case schemapb.DataType_Int32:
		get := func(fd *schemapb.ScalarField) []int32 {
			return fd.GetIntData().GetData()
		}
		if elementNullable {
			col := NewColumnInt32Array(fieldName, nil)
			return col, parseElementNullableArray(col.columnArrayBase, fieldDataList, get, validData, begin, end)
		}
		return parseScalarData(fieldName, lo.Map(fieldDataList, func(fd *schemapb.ScalarField, _ int) []int32 { return get(fd) }),
			begin, end, validData, NewColumnInt32Array, NewNullableColumnInt32Array)

	case schemapb.DataType_Int64:
		get := func(fd *schemapb.ScalarField) []int64 {
			return fd.GetLongData().GetData()
		}
		if elementNullable {
			col := NewColumnInt64Array(fieldName, nil)
			return col, parseElementNullableArray(col.columnArrayBase, fieldDataList, get, validData, begin, end)
		}
		return parseScalarData(fieldName, lo.Map(fieldDataList, func(fd *schemapb.ScalarField, _ int) []int64 { return get(fd) }),
			begin, end, validData, NewColumnInt64Array, NewNullableColumnInt64Array)

	case schemapb.DataType_Float:
		get := func(fd *schemapb.ScalarField) []float32 {
			return fd.GetFloatData().GetData()
		}
		if elementNullable {
			col := NewColumnFloatArray(fieldName, nil)
			return col, parseElementNullableArray(col.columnArrayBase, fieldDataList, get, validData, begin, end)
		}
		return parseScalarData(fieldName, lo.Map(fieldDataList, func(fd *schemapb.ScalarField, _ int) []float32 { return get(fd) }),
			begin, end, validData, NewColumnFloatArray, NewNullableColumnFloatArray)

	case schemapb.DataType_Double:
		get := func(fd *schemapb.ScalarField) []float64 {
			return fd.GetDoubleData().GetData()
		}
		if elementNullable {
			col := NewColumnDoubleArray(fieldName, nil)
			return col, parseElementNullableArray(col.columnArrayBase, fieldDataList, get, validData, begin, end)
		}
		return parseScalarData(fieldName, lo.Map(fieldDataList, func(fd *schemapb.ScalarField, _ int) []float64 { return get(fd) }),
			begin, end, validData, NewColumnDoubleArray, NewNullableColumnDoubleArray)

	case schemapb.DataType_VarChar, schemapb.DataType_String:
		get := func(fd *schemapb.ScalarField) []string {
			return fd.GetStringData().GetData()
		}
		if elementNullable {
			col := NewColumnVarCharArray(fieldName, nil)
			return col, parseElementNullableArray(col.columnArrayBase, fieldDataList, get, validData, begin, end)
		}
		return parseScalarData(fieldName, lo.Map(fieldDataList, func(fd *schemapb.ScalarField, _ int) []string { return get(fd) }),
			begin, end, validData, NewColumnVarCharArray, NewNullableColumnVarCharArray)

	default:
		return nil, fmt.Errorf("unsupported element type %s", elementType)
	}
}

func hasScalarElementValidData(rows []*schemapb.ScalarField) bool {
	for _, row := range rows {
		if len(getArrayElementValidData(row)) > 0 {
			return true
		}
	}
	return false
}

// selectPayloadRows returns the payload rows of logical rows [begin, end) together with their row
// validity and whether the payload is row-dense (sparse mode).
func selectPayloadRows[R any](fieldName string, rows []R, validData []bool, begin, end int) ([]R, []bool, bool, error) {
	logicalLen := len(rows)
	if validData != nil {
		logicalLen = len(validData)
	}
	begin, end, err := normalizeFieldDataRange(fieldName, begin, end, logicalLen)
	if err != nil {
		return nil, nil, false, err
	}
	if validData == nil {
		return rows[begin:end], nil, false, nil
	}
	if len(rows) == logicalLen {
		return rows[begin:end], validData[begin:end], true, nil
	}
	valueBegin, valueEnd, validCount := countValidBounds(validData, begin, end)
	if len(rows) != validCount {
		return nil, nil, false, fmt.Errorf("field %q payload row count %d does not match logical row count %d or valid count %d",
			fieldName, len(rows), logicalLen, validCount)
	}
	return rows[valueBegin:valueEnd], validData[begin:end], false, nil
}

// parseElementNullableArray fills an element-nullable array column from result rows. Elements are
// kept in sparse form: a null element holds the zero value.
func parseElementNullableArray[T any](
	base *columnArrayBase[T],
	rows []*schemapb.ScalarField,
	get func(*schemapb.ScalarField) []T,
	validData []bool,
	begin, end int,
) error {
	selected, selectedValid, rowSparse, err := selectPayloadRows(base.name, rows, validData, begin, end)
	if err != nil {
		return err
	}
	values := make([][]T, len(selected))
	elementValid := make([][]bool, len(selected))
	for i, row := range selected {
		if rowSparse && !selectedValid[i] {
			continue
		}
		values[i], elementValid[i], err = denseRow(base.name, i, get(row), getArrayElementValidData(row))
		if err != nil {
			return err
		}
	}
	base.values = values
	base.setElementValidData(elementValid)
	if validData != nil {
		base.nullable = true
		base.validData = selectedValid
		base.sparseMode = rowSparse
	}
	return base.ValidateNullable()
}

// parseNestedArrayData converts the rows of an Array<T> sub-field. The outer element type is Array;
// each row carries its leaf type and the validity of its inner arrays, and each inner array the
// validity of its leaves.
func parseNestedArrayData(fieldName string, rows []*schemapb.ScalarField, validData []bool, begin, end int) (Column, error) {
	var leafType schemapb.DataType
	for _, row := range rows {
		if arrayData := row.GetArrayData(); arrayData != nil && arrayData.GetElementType() != schemapb.DataType_None {
			leafType = arrayData.GetElementType()
			break
		}
	}
	switch leafType {
	case schemapb.DataType_Bool:
		col := NewColumnBoolArrayArray(fieldName, nil)
		return col, parseNestedArray(col.columnNestedArrayBase, rows, func(fd *schemapb.ScalarField) []bool {
			return fd.GetBoolData().GetData()
		}, validData, begin, end)
	case schemapb.DataType_Int8:
		col := NewColumnInt8ArrayArray(fieldName, nil)
		return col, parseNestedArray(col.columnNestedArrayBase, rows, func(fd *schemapb.ScalarField) []int8 {
			return int32ToType[int8](fd.GetIntData().GetData())
		}, validData, begin, end)
	case schemapb.DataType_Int16:
		col := NewColumnInt16ArrayArray(fieldName, nil)
		return col, parseNestedArray(col.columnNestedArrayBase, rows, func(fd *schemapb.ScalarField) []int16 {
			return int32ToType[int16](fd.GetIntData().GetData())
		}, validData, begin, end)
	case schemapb.DataType_Int32:
		col := NewColumnInt32ArrayArray(fieldName, nil)
		return col, parseNestedArray(col.columnNestedArrayBase, rows, func(fd *schemapb.ScalarField) []int32 {
			return fd.GetIntData().GetData()
		}, validData, begin, end)
	case schemapb.DataType_Int64:
		col := NewColumnInt64ArrayArray(fieldName, nil)
		return col, parseNestedArray(col.columnNestedArrayBase, rows, func(fd *schemapb.ScalarField) []int64 {
			return fd.GetLongData().GetData()
		}, validData, begin, end)
	case schemapb.DataType_Float:
		col := NewColumnFloatArrayArray(fieldName, nil)
		return col, parseNestedArray(col.columnNestedArrayBase, rows, func(fd *schemapb.ScalarField) []float32 {
			return fd.GetFloatData().GetData()
		}, validData, begin, end)
	case schemapb.DataType_Double:
		col := NewColumnDoubleArrayArray(fieldName, nil)
		return col, parseNestedArray(col.columnNestedArrayBase, rows, func(fd *schemapb.ScalarField) []float64 {
			return fd.GetDoubleData().GetData()
		}, validData, begin, end)
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		col := NewColumnVarCharArrayArray(fieldName, nil)
		return col, parseNestedArray(col.columnNestedArrayBase, rows, func(fd *schemapb.ScalarField) []string {
			return fd.GetStringData().GetData()
		}, validData, begin, end)
	case schemapb.DataType_None:
		col := &columnUntypedArrayArray{columnNestedArrayBase: newNestedArrayBase[any](fieldName, nil, entity.FieldTypeNone)}
		return col, parseNestedArray(col.columnNestedArrayBase, rows, func(fd *schemapb.ScalarField) []any {
			return nil
		}, validData, begin, end)
	default:
		return nil, fmt.Errorf("unsupported nested array leaf type %s", leafType)
	}
}

// parseNestedArray fills a nested array column from result rows in sparse form: every inner array
// is kept (a null one is nil) and leaves are dense.
func parseNestedArray[T any](
	base *columnNestedArrayBase[T],
	rows []*schemapb.ScalarField,
	get func(*schemapb.ScalarField) []T,
	validData []bool,
	begin, end int,
) error {
	selected, selectedValid, rowSparse, err := selectPayloadRows(base.name, rows, validData, begin, end)
	if err != nil {
		return err
	}
	elementNullable := hasScalarElementValidData(selected)
	leafNullable := false
	for _, row := range selected {
		if hasScalarElementValidData(row.GetArrayData().GetData()) {
			leafNullable = true
			break
		}
	}

	values := make([][][]T, len(selected))
	elementValid := make([][]bool, len(selected))
	leafValid := make([][][]bool, len(selected))
	for i, row := range selected {
		if rowSparse && !selectedValid[i] {
			continue
		}
		inner := row.GetArrayData().GetData()
		innerValid := getArrayElementValidData(row)
		n := len(inner)
		if len(innerValid) > 0 {
			n = len(innerValid)
		}
		dense := len(inner) == n
		if !dense && len(inner) != countValid(innerValid) {
			return fmt.Errorf("nested array %q row %d has %d inner arrays for %d elements with %d valid",
				base.name, i, len(inner), n, countValid(innerValid))
		}
		rowValues := make([][]T, n)
		rowElementValid := make([]bool, n)
		rowLeafValid := make([][]bool, n)
		next := 0
		for j := 0; j < n; j++ {
			valid := len(innerValid) == 0 || innerValid[j]
			var sf *schemapb.ScalarField
			if dense {
				sf = inner[j]
			} else if valid {
				sf = inner[next]
				next++
			}
			if !valid {
				continue
			}
			leaves, leafValidity, err := denseRow(base.name, i, get(sf), getArrayElementValidData(sf))
			if err != nil {
				return errors.Wrapf(err, "nested array %q element %d", base.name, j)
			}
			if leaves == nil {
				leaves = []T{}
			}
			rowValues[j] = leaves
			rowElementValid[j] = true
			rowLeafValid[j] = leafValidity
		}
		values[i] = rowValues
		elementValid[i] = rowElementValid
		leafValid[i] = rowLeafValid
	}

	base.values = values
	base.elementSparse = true
	if elementNullable {
		base.elementNullable = true
		base.elementValid = elementValid
	}
	if leafNullable {
		base.leafNullable = true
		base.leafValid = leafValid
	}
	if validData != nil {
		base.nullable = true
		base.validData = selectedValid
		base.sparseMode = rowSparse
	}
	return base.ValidateNullable()
}

func parseStructArrayData(fieldName string, structArray *schemapb.StructArrayField, begin, end int) (Column, error) {
	var fields []Column
	for _, field := range structArray.GetFields() {
		field, err := FieldDataColumn(field, begin, end)
		if err != nil {
			return nil, err
		}
		fields = append(fields, field)
	}
	column := NewColumnStructArray(fieldName, fields)
	if err := column.ValidateNullable(); err != nil {
		return nil, errors.Wrapf(err, "invalid struct array %q", fieldName)
	}
	return column, nil
}

// parseVectorArrayData converts schemapb.VectorArray (per-row list of vectors) into the
// matching ColumnXxxVectorArray. Used for ArrayOfVector sub-fields of struct arrays.
func parseVectorArrayData(fieldName string, va *schemapb.VectorArray, outerDim int64, validData []bool, begin, end int) (Column, error) {
	rows := va.GetData()
	// VectorArray.Dim may be 0 in server search responses. Prefer the outer
	// VectorField dimension, which remains available when every row is null,
	// then fall back to a non-empty inner row.
	dim := int(va.GetDim())
	if dim == 0 {
		dim = int(outerDim)
	}
	if dim == 0 {
		for _, vf := range rows {
			if d := int(vf.GetDim()); d > 0 {
				dim = d
				break
			}
		}
	}
	if dim == 0 {
		return nil, fmt.Errorf("vector array %q has unknown dim", fieldName)
	}

	nullable := validData != nil
	sparseMode := false
	logicalLen := len(rows)
	if nullable {
		logicalLen = len(validData)
	}
	begin, end, err := normalizeFieldDataRange(fieldName, begin, end, logicalLen)
	if err != nil {
		return nil, err
	}

	valueBegin, valueEnd := begin, end
	if nullable {
		// Query results are row-dense and keep an empty placeholder for null rows.
		sparseMode = len(rows) == logicalLen
		if !sparseMode {
			var validCount int
			valueBegin, valueEnd, validCount = countValidBounds(validData, begin, end)
			if len(rows) != validCount {
				return nil, fmt.Errorf("vector array %q payload row count %d does not match logical row count %d or valid count %d",
					fieldName, len(rows), logicalLen, validCount)
			}
		}
	}
	selectedValidData := validData
	if nullable {
		selectedValidData = validData[begin:end]
		if sparseMode {
			rows = rows[begin:end]
		} else {
			rows = rows[valueBegin:valueEnd]
		}
	} else {
		rows = rows[begin:end]
	}
	elementNullable := hasVectorElementValidData(rows)
	finish := func(column Column, elementValid [][]bool) (Column, error) {
		if elementNullable {
			vectorColumn, ok := column.(interface{ setElementValidData([][]bool) })
			if !ok {
				return nil, fmt.Errorf("vector array %q column does not support element nullable data", fieldName)
			}
			vectorColumn.setElementValidData(elementValid)
		}
		if !nullable {
			if err := column.ValidateNullable(); err != nil {
				return nil, errors.Wrapf(err, "invalid vector array %q element nullable data", fieldName)
			}
			return column, nil
		}
		vectorColumn, ok := column.(interface {
			setNullableData([]bool, bool) error
		})
		if !ok {
			return nil, fmt.Errorf("vector array %q column does not support nullable data", fieldName)
		}
		if err := vectorColumn.setNullableData(selectedValidData, sparseMode); err != nil {
			return nil, errors.Wrapf(err, "invalid vector array %q nullable data", fieldName)
		}
		return column, nil
	}

	switch va.GetElementType() {
	case schemapb.DataType_FloatVector:
		out, err := splitVectorArrayRows(fieldName, rows, dim, func(vf *schemapb.VectorField) []float32 {
			return vf.GetFloatVector().GetData()
		}, func(data []float32, j, w int) []float32 {
			v := make([]float32, w)
			copy(v, data[j:j+w])
			return v
		})
		if err != nil {
			return nil, err
		}
		out, elementValid, err := expandVectorArrayRows(fieldName, out, rows, elementNullable)
		if err != nil {
			return nil, err
		}
		return finish(NewColumnFloatVectorArray(fieldName, dim, out), elementValid)

	case schemapb.DataType_Float16Vector:
		out, err := splitVectorArrayRows(fieldName, rows, dim*2, func(vf *schemapb.VectorField) []byte {
			return vf.GetFloat16Vector()
		}, copyByteVector)
		if err != nil {
			return nil, err
		}
		out, elementValid, err := expandVectorArrayRows(fieldName, out, rows, elementNullable)
		if err != nil {
			return nil, err
		}
		return finish(NewColumnFloat16VectorArray(fieldName, dim, out), elementValid)

	case schemapb.DataType_BFloat16Vector:
		out, err := splitVectorArrayRows(fieldName, rows, dim*2, func(vf *schemapb.VectorField) []byte {
			return vf.GetBfloat16Vector()
		}, copyByteVector)
		if err != nil {
			return nil, err
		}
		out, elementValid, err := expandVectorArrayRows(fieldName, out, rows, elementNullable)
		if err != nil {
			return nil, err
		}
		return finish(NewColumnBFloat16VectorArray(fieldName, dim, out), elementValid)

	case schemapb.DataType_BinaryVector:
		if dim%8 != 0 {
			return nil, fmt.Errorf("binary vector array %q requires dim multiple of 8, got %d", fieldName, dim)
		}
		out, err := splitVectorArrayRows(fieldName, rows, dim/8, func(vf *schemapb.VectorField) []byte {
			return vf.GetBinaryVector()
		}, copyByteVector)
		if err != nil {
			return nil, err
		}
		out, elementValid, err := expandVectorArrayRows(fieldName, out, rows, elementNullable)
		if err != nil {
			return nil, err
		}
		return finish(NewColumnBinaryVectorArray(fieldName, dim, out), elementValid)

	case schemapb.DataType_Int8Vector:
		out, err := splitVectorArrayRows(fieldName, rows, dim, func(vf *schemapb.VectorField) []byte {
			return vf.GetInt8Vector()
		}, func(data []byte, j, w int) []int8 {
			v := make([]int8, w)
			for k := 0; k < w; k++ {
				v[k] = int8(data[j+k])
			}
			return v
		})
		if err != nil {
			return nil, err
		}
		out, elementValid, err := expandVectorArrayRows(fieldName, out, rows, elementNullable)
		if err != nil {
			return nil, err
		}
		return finish(NewColumnInt8VectorArray(fieldName, dim, out), elementValid)

	default:
		return nil, fmt.Errorf("unsupported vector array element type %s", va.GetElementType())
	}
}

func hasVectorElementValidData(rows []*schemapb.VectorField) bool {
	for _, row := range rows {
		if len(getVectorArrayElementValidData(row)) > 0 {
			return true
		}
	}
	return false
}

// expandVectorArrayRows places the compact vectors of element-nullable rows at their logical
// positions; a null vector is nil. A row's payload must hold exactly its valid vectors. It returns
// the rows unchanged for a column whose vectors cannot be null.
func expandVectorArrayRows[E any](fieldName string, out [][][]E, rows []*schemapb.VectorField, elementNullable bool) ([][][]E, [][]bool, error) {
	if !elementNullable {
		return out, nil, nil
	}
	elementValid := make([][]bool, len(out))
	for i, vectors := range out {
		valid := getVectorArrayElementValidData(rows[i])
		if len(valid) == 0 {
			elementValid[i] = allValid(len(vectors))
			continue
		}
		if len(vectors) != countValid(valid) {
			return nil, nil, fmt.Errorf("vector array %q row %d has %d vectors for %d elements with %d valid",
				fieldName, i, len(vectors), len(valid), countValid(valid))
		}
		out[i] = denseElements(vectors, valid)
		elementValid[i] = valid
	}
	return out, elementValid, nil
}

// splitVectorArrayRows extracts per-row flat payloads via `get` and splits each by `width` using
// `copyVector`. It validates that the flat payload length is a positive multiple of `width`, so
// that server-side protocol errors surface as clear errors instead of silent truncation or panics.
// The result is shaped as [row][vector][element].
func splitVectorArrayRows[D any, E any](
	fieldName string,
	rows []*schemapb.VectorField,
	width int,
	get func(*schemapb.VectorField) []D,
	copyVector func(data []D, offset, width int) []E,
) ([][][]E, error) {
	if width <= 0 {
		return nil, fmt.Errorf("vector array %q has invalid row width %d", fieldName, width)
	}
	out := make([][][]E, 0, len(rows))
	for i, vf := range rows {
		if vf == nil {
			return nil, fmt.Errorf("vector array %q row %d is nil", fieldName, i)
		}
		data := get(vf)
		if len(data)%width != 0 {
			return nil, fmt.Errorf("vector array %q row %d payload length %d not a multiple of row width %d",
				fieldName, i, len(data), width)
		}
		row := make([][]E, 0, len(data)/width)
		for j := 0; j+width <= len(data); j += width {
			row = append(row, copyVector(data, j, width))
		}
		out = append(out, row)
	}
	return out, nil
}

func copyByteVector(data []byte, offset, width int) []byte {
	v := make([]byte, width)
	copy(v, data[offset:offset+width])
	return v
}

func int32ToType[T ~int8 | int16](data []int32) []T {
	return lo.Map(data, func(i32 int32, _ int) T {
		return T(i32)
	})
}

// FieldDataColumn converts schemapb.FieldData to Column, used int search result conversion logic
// begin, end specifies the start and end positions
func FieldDataColumn(fd *schemapb.FieldData, begin, end int) (Column, error) {
	validData := getFieldDataValidData(fd)

	switch fd.GetType() {
	case schemapb.DataType_Bool:
		return parseScalarData(fd.GetFieldName(), fd.GetScalars().GetBoolData().GetData(), begin, end, validData, NewColumnBool, NewNullableColumnBool)

	case schemapb.DataType_Int8:
		data := int32ToType[int8](fd.GetScalars().GetIntData().GetData())
		return parseScalarData(fd.GetFieldName(), data, begin, end, validData, NewColumnInt8, NewNullableColumnInt8)

	case schemapb.DataType_Int16:
		data := int32ToType[int16](fd.GetScalars().GetIntData().GetData())
		return parseScalarData(fd.GetFieldName(), data, begin, end, validData, NewColumnInt16, NewNullableColumnInt16)

	case schemapb.DataType_Int32:
		return parseScalarData(fd.GetFieldName(), fd.GetScalars().GetIntData().GetData(), begin, end, validData, NewColumnInt32, NewNullableColumnInt32)

	case schemapb.DataType_Int64:
		return parseScalarData(fd.GetFieldName(), fd.GetScalars().GetLongData().GetData(), begin, end, validData, NewColumnInt64, NewNullableColumnInt64)

	case schemapb.DataType_Float:
		return parseScalarData(fd.GetFieldName(), fd.GetScalars().GetFloatData().GetData(), begin, end, validData, NewColumnFloat, NewNullableColumnFloat)

	case schemapb.DataType_Double:
		return parseScalarData(fd.GetFieldName(), fd.GetScalars().GetDoubleData().GetData(), begin, end, validData, NewColumnDouble, NewNullableColumnDouble)

	case schemapb.DataType_Timestamptz:
		return parseScalarData(fd.GetFieldName(), fd.GetScalars().GetStringData().GetData(), begin, end, validData, NewColumnTimestamptzIsoString, NewNullableColumnTimestamptzIsoString)

	case schemapb.DataType_String:
		return parseScalarData(fd.GetFieldName(), fd.GetScalars().GetStringData().GetData(), begin, end, validData, NewColumnString, NewNullableColumnString)

	case schemapb.DataType_VarChar:
		return parseScalarData(fd.GetFieldName(), fd.GetScalars().GetStringData().GetData(), begin, end, validData, NewColumnVarChar, NewNullableColumnVarChar)

	case schemapb.DataType_Text:
		return parseScalarData(fd.GetFieldName(), fd.GetScalars().GetStringData().GetData(), begin, end, validData, NewColumnText, NewNullableColumnText)

	case schemapb.DataType_Array:
		// handle struct array field (legacy server may use DataType_Array as top-level)
		if fd.GetStructArrays() != nil {
			return parseStructArrayData(fd.GetFieldName(), fd.GetStructArrays(), begin, end)
		}
		data := fd.GetScalars().GetArrayData()
		return parseArrayData(fd.GetFieldName(), data.GetElementType(), data.GetData(), validData, begin, end)

	case schemapb.DataType_ArrayOfStruct:
		return parseStructArrayData(fd.GetFieldName(), fd.GetStructArrays(), begin, end)

	case schemapb.DataType_ArrayOfVector:
		vectors := fd.GetVectors()
		va := vectors.GetVectorArray()
		if va == nil {
			return nil, errFieldDataTypeNotMatch
		}
		return parseVectorArrayData(fd.GetFieldName(), va, vectors.GetDim(), validData, begin, end)

	case schemapb.DataType_JSON:
		return parseScalarData(fd.GetFieldName(), fd.GetScalars().GetJsonData().GetData(), begin, end, validData, NewColumnJSONBytes, NewNullableColumnJSONBytes)

	case schemapb.DataType_Geometry:
		return parseScalarData(fd.GetFieldName(), fd.GetScalars().GetGeometryWktData().GetData(), begin, end, validData, NewColumnGeometryWKT, NewNullableColumnGeometryWKT)

	case schemapb.DataType_FloatVector:
		vectors := fd.GetVectors()
		x, ok := vectors.GetData().(*schemapb.VectorField_FloatVector)
		if !ok {
			return nil, errFieldDataTypeNotMatch
		}
		data := x.FloatVector.GetData()
		dim := int(vectors.GetDim())

		if len(validData) > 0 {
			if end < 0 {
				end = len(validData)
			}
			vector := make([][]float32, 0, end-begin)
			dataIdx := 0
			for i := 0; i < begin; i++ {
				if validData[i] {
					dataIdx++
				}
			}
			for i := begin; i < end; i++ {
				if validData[i] {
					v := make([]float32, dim)
					copy(v, data[dataIdx*dim:(dataIdx+1)*dim])
					vector = append(vector, v)
					dataIdx++
				} else {
					vector = append(vector, nil)
				}
			}
			col := NewColumnFloatVector(fd.GetFieldName(), dim, vector)
			col.withValidData(validData[begin:end])
			col.nullable = true
			col.sparseMode = true
			return col, nil
		}

		logicalLen, err := vectorRows(fd.GetFieldName(), len(data), dim)
		if err != nil {
			return nil, err
		}
		if end < 0 {
			begin, end, err = normalizeFieldDataRange(fd.GetFieldName(), begin, end, logicalLen)
			if err != nil {
				return nil, err
			}
		}
		vector := make([][]float32, 0, end-begin)
		for i := begin; i < end; i++ {
			v := make([]float32, dim)
			copy(v, data[i*dim:(i+1)*dim])
			vector = append(vector, v)
		}
		return NewColumnFloatVector(fd.GetFieldName(), dim, vector), nil

	case schemapb.DataType_BinaryVector:
		vectors := fd.GetVectors()
		x, ok := vectors.GetData().(*schemapb.VectorField_BinaryVector)
		if !ok {
			return nil, errFieldDataTypeNotMatch
		}
		data := x.BinaryVector
		if data == nil {
			return nil, errFieldDataTypeNotMatch
		}
		dim := int(vectors.GetDim())
		blen := dim / 8

		if len(validData) > 0 {
			if end < 0 {
				end = len(validData)
			}
			vector := make([][]byte, 0, end-begin)
			dataIdx := 0
			for i := 0; i < begin; i++ {
				if validData[i] {
					dataIdx++
				}
			}
			for i := begin; i < end; i++ {
				if validData[i] {
					v := make([]byte, blen)
					copy(v, data[dataIdx*blen:(dataIdx+1)*blen])
					vector = append(vector, v)
					dataIdx++
				} else {
					vector = append(vector, nil)
				}
			}
			col := NewColumnBinaryVector(fd.GetFieldName(), dim, vector)
			col.withValidData(validData[begin:end])
			col.nullable = true
			col.sparseMode = true
			return col, nil
		}

		logicalLen, err := vectorRows(fd.GetFieldName(), len(data), blen)
		if err != nil {
			return nil, err
		}
		if end < 0 {
			begin, end, err = normalizeFieldDataRange(fd.GetFieldName(), begin, end, logicalLen)
			if err != nil {
				return nil, err
			}
		}
		vector := make([][]byte, 0, end-begin)
		for i := begin; i < end; i++ {
			v := make([]byte, blen)
			copy(v, data[i*blen:(i+1)*blen])
			vector = append(vector, v)
		}
		return NewColumnBinaryVector(fd.GetFieldName(), dim, vector), nil

	case schemapb.DataType_Float16Vector:
		vectors := fd.GetVectors()
		x, ok := vectors.GetData().(*schemapb.VectorField_Float16Vector)
		if !ok {
			return nil, errFieldDataTypeNotMatch
		}
		data := x.Float16Vector
		dim := int(vectors.GetDim())
		bytePerRow := dim * 2

		if len(validData) > 0 {
			if end < 0 {
				end = len(validData)
			}
			vector := make([][]byte, 0, end-begin)
			dataIdx := 0
			for i := 0; i < begin; i++ {
				if validData[i] {
					dataIdx++
				}
			}
			for i := begin; i < end; i++ {
				if validData[i] {
					v := make([]byte, bytePerRow)
					copy(v, data[dataIdx*bytePerRow:(dataIdx+1)*bytePerRow])
					vector = append(vector, v)
					dataIdx++
				} else {
					vector = append(vector, nil)
				}
			}
			col := NewColumnFloat16Vector(fd.GetFieldName(), dim, vector)
			col.withValidData(validData[begin:end])
			col.nullable = true
			col.sparseMode = true
			return col, nil
		}

		logicalLen, err := vectorRows(fd.GetFieldName(), len(data), bytePerRow)
		if err != nil {
			return nil, err
		}
		if end < 0 {
			begin, end, err = normalizeFieldDataRange(fd.GetFieldName(), begin, end, logicalLen)
			if err != nil {
				return nil, err
			}
		}
		vector := make([][]byte, 0, end-begin)
		for i := begin; i < end; i++ {
			v := make([]byte, bytePerRow)
			copy(v, data[i*bytePerRow:(i+1)*bytePerRow])
			vector = append(vector, v)
		}
		return NewColumnFloat16Vector(fd.GetFieldName(), dim, vector), nil

	case schemapb.DataType_BFloat16Vector:
		vectors := fd.GetVectors()
		x, ok := vectors.GetData().(*schemapb.VectorField_Bfloat16Vector)
		if !ok {
			return nil, errFieldDataTypeNotMatch
		}
		data := x.Bfloat16Vector
		dim := int(vectors.GetDim())
		bytePerRow := dim * 2

		if len(validData) > 0 {
			if end < 0 {
				end = len(validData)
			}
			vector := make([][]byte, 0, end-begin)
			dataIdx := 0
			for i := 0; i < begin; i++ {
				if validData[i] {
					dataIdx++
				}
			}
			for i := begin; i < end; i++ {
				if validData[i] {
					v := make([]byte, bytePerRow)
					copy(v, data[dataIdx*bytePerRow:(dataIdx+1)*bytePerRow])
					vector = append(vector, v)
					dataIdx++
				} else {
					vector = append(vector, nil)
				}
			}
			col := NewColumnBFloat16Vector(fd.GetFieldName(), dim, vector)
			col.withValidData(validData[begin:end])
			col.nullable = true
			col.sparseMode = true
			return col, nil
		}

		logicalLen, err := vectorRows(fd.GetFieldName(), len(data), bytePerRow)
		if err != nil {
			return nil, err
		}
		if end < 0 {
			begin, end, err = normalizeFieldDataRange(fd.GetFieldName(), begin, end, logicalLen)
			if err != nil {
				return nil, err
			}
		}
		vector := make([][]byte, 0, end-begin)
		for i := begin; i < end; i++ {
			v := make([]byte, bytePerRow)
			copy(v, data[i*bytePerRow:(i+1)*bytePerRow])
			vector = append(vector, v)
		}
		return NewColumnBFloat16Vector(fd.GetFieldName(), dim, vector), nil

	case schemapb.DataType_SparseFloatVector:
		sparseVectors := fd.GetVectors().GetSparseFloatVector()
		if sparseVectors == nil {
			return nil, errFieldDataTypeNotMatch
		}
		data := sparseVectors.Contents

		if len(validData) > 0 {
			if end < 0 {
				end = len(validData)
			}
			vectors := make([]entity.SparseEmbedding, 0, end-begin)
			dataIdx := 0
			for i := 0; i < begin; i++ {
				if validData[i] {
					dataIdx++
				}
			}
			for i := begin; i < end; i++ {
				if validData[i] {
					vector, err := entity.DeserializeSliceSparseEmbedding(data[dataIdx])
					if err != nil {
						return nil, err
					}
					vectors = append(vectors, vector)
					dataIdx++
				} else {
					vectors = append(vectors, nil)
				}
			}
			col := NewColumnSparseVectors(fd.GetFieldName(), vectors)
			col.withValidData(validData[begin:end])
			col.nullable = true
			col.sparseMode = true
			return col, nil
		}

		if end < 0 {
			end = len(data)
		}
		data = data[begin:end]
		vectors := make([]entity.SparseEmbedding, 0, len(data))
		for _, bs := range data {
			vector, err := entity.DeserializeSliceSparseEmbedding(bs)
			if err != nil {
				return nil, err
			}
			vectors = append(vectors, vector)
		}
		return NewColumnSparseVectors(fd.GetFieldName(), vectors), nil

	case schemapb.DataType_Int8Vector:
		vectors := fd.GetVectors()
		x, ok := vectors.GetData().(*schemapb.VectorField_Int8Vector)
		if !ok {
			return nil, errFieldDataTypeNotMatch
		}
		data := x.Int8Vector
		dim := int(vectors.GetDim())

		if len(validData) > 0 {
			if end < 0 {
				end = len(validData)
			}
			vector := make([][]int8, 0, end-begin)
			dataIdx := 0
			for i := 0; i < begin; i++ {
				if validData[i] {
					dataIdx++
				}
			}
			for i := begin; i < end; i++ {
				if validData[i] {
					v := make([]int8, dim)
					for j := 0; j < dim; j++ {
						v[j] = int8(data[dataIdx*dim+j])
					}
					vector = append(vector, v)
					dataIdx++
				} else {
					vector = append(vector, nil)
				}
			}
			col := NewColumnInt8Vector(fd.GetFieldName(), dim, vector)
			col.withValidData(validData[begin:end])
			col.nullable = true
			col.sparseMode = true
			return col, nil
		}

		logicalLen, err := vectorRows(fd.GetFieldName(), len(data), dim)
		if err != nil {
			return nil, err
		}
		if end < 0 {
			begin, end, err = normalizeFieldDataRange(fd.GetFieldName(), begin, end, logicalLen)
			if err != nil {
				return nil, err
			}
		}
		vector := make([][]int8, 0, end-begin)
		for i := begin; i < end; i++ {
			v := make([]int8, dim)
			for j := 0; j < dim; j++ {
				v[j] = int8(data[i*dim+j])
			}
			vector = append(vector, v)
		}
		return NewColumnInt8Vector(fd.GetFieldName(), dim, vector), nil

	default:
		return nil, fmt.Errorf("unsupported data type %s", fd.GetType())
	}
}

// getIntData get int32 slice from result field data
// also handles LongData bug (see also https://github.com/milvus-io/milvus/issues/23850)
func getIntData(fd *schemapb.FieldData) (*schemapb.ScalarField_IntData, bool) {
	switch data := fd.GetScalars().GetData().(type) {
	case *schemapb.ScalarField_IntData:
		return data, true
	case *schemapb.ScalarField_LongData:
		// only alway empty LongData for backward compatibility
		if len(data.LongData.GetData()) == 0 {
			return &schemapb.ScalarField_IntData{
				IntData: &schemapb.IntArray{},
			}, true
		}
		return nil, false
	default:
		return nil, false
	}
}
