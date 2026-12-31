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
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// newColumn builds a column from its rows in JSON.
func newColumn(t *testing.T, dataType arrow.DataType, rows string) arrow.Array {
	t.Helper()
	col, _, err := array.FromJSON(memory.NewGoAllocator(), dataType, strings.NewReader(rows))
	require.NoError(t, err)
	return col
}

// sliceOfBatch returns col as Lance does: as a slice of a longer batch, here one that
// has other rows of col before it.
func sliceOfBatch(t *testing.T, col arrow.Array) arrow.Array {
	t.Helper()
	mem, rows := memory.NewGoAllocator(), int64(col.Len())
	batch, err := array.Concatenate([]arrow.Array{
		array.NewSlice(col, 1, rows), array.MakeArrayOfNull(mem, col.DataType(), 1), col, col,
	}, mem)
	require.NoError(t, err)
	return array.NewSlice(batch, rows, 2*rows)
}

// overwrite changes all memory of data, as the next read of the dataset can.
func overwrite(data arrow.ArrayData) {
	for _, buffer := range data.Buffers() {
		if buffer != nil {
			for i := range buffer.Bytes() {
				buffer.Bytes()[i] ^= 0xff
			}
		}
	}
	for _, child := range data.Children() {
		overwrite(child)
	}
}

func typeParams(dim string) []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{
		{Key: common.DimKey, Value: dim}, {Key: common.MaxLengthKey, Value: "8"}, {Key: common.MaxCapacityKey, Value: "4"},
	}
}

// arrayOf returns a value of an Array field.
func arrayOf[T int32 | bool | string](values ...T) *schemapb.ScalarField {
	switch values := any(values).(type) {
	case []int32:
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: values}}}
	case []bool:
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: values}}}
	default:
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: values.([]string)}}}
	}
}

func sparseColumnType(indices, values arrow.DataType) arrow.DataType {
	return arrow.StructOf(arrow.Field{Name: "indices", Type: indices}, arrow.Field{Name: "values", Type: values})
}

// TestAppendColumn reads every field type from Lance types that fit it. Each column
// is read as a whole and as a slice of a batch, with null rows and without, and its
// memory is overwritten before the result is checked.
func TestAppendColumn(t *testing.T) {
	var (
		types    = arrow.PrimitiveTypes
		str      = arrow.BinaryTypes.String
		largeStr = arrow.BinaryTypes.LargeString
		list     = arrow.ListOf
		large    = arrow.LargeListOf
		fixed    = arrow.FixedSizeListOf
	)
	sparseRows := []any{typeutil.CreateSparseFloatRow([]uint32{1, 5}, []float32{1.5, 0.5}), nil, []byte{}}

	for _, tt := range []struct {
		field   *schemapb.FieldSchema
		columns []arrow.DataType // columns that hold the same rows
		rows    string
		want    []any
	}{
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_Bool},
			columns: []arrow.DataType{arrow.FixedWidthTypes.Boolean},
			rows:    `[true, null, false, true]`, want: []any{true, nil, false, true},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_Int64},
			columns: []arrow.DataType{types.Int8, types.Int16, types.Int32, types.Int64},
			rows:    `[1, null, -3]`, want: []any{int64(1), nil, int64(-3)},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_Double},
			columns: []arrow.DataType{types.Int32, types.Float32, types.Float64},
			rows:    `[1, null, -3]`, want: []any{1.0, nil, -3.0},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_VarChar, TypeParams: typeParams("2")},
			columns: []arrow.DataType{str, largeStr},
			rows:    `["ab", null, "", "é"]`, want: []any{"ab", nil, "", "é"},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_JSON},
			columns: []arrow.DataType{str, largeStr},
			rows:    `["{\"a\":[1]}", null, "[1, 2]", "3"]`, want: []any{[]byte(`{"a":[1]}`), nil, []byte(`[1, 2]`), []byte(`3`)},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_JSON, IsDynamic: true},
			columns: []arrow.DataType{str, largeStr},
			rows:    `["{\"a\":[1]}", null, "{}"]`, want: []any{[]byte(`{"a":[1]}`), nil, []byte(`{}`)},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_Timestamptz},
			columns: []arrow.DataType{str, largeStr},
			rows:    `["1970-01-01T00:00:02Z", null, "1970-01-01T08:00:00"]`, // the second is in the collection's timezone
			want:    []any{2 * time.Second.Microseconds(), nil, int64(0)},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32, TypeParams: typeParams("2")},
			columns: []arrow.DataType{list(types.Int32), list(types.Int8), large(types.Int16)},
			rows:    `[[1, 2], null, [], [3]]`, want: []any{arrayOf[int32](1, 2), nil, arrayOf[int32](), arrayOf[int32](3)},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32, TypeParams: typeParams("2")},
			columns: []arrow.DataType{fixed(2, types.Int32), list(types.Int32)},
			rows:    `[[1, 2], null, [3, 4]]`, want: []any{arrayOf[int32](1, 2), nil, arrayOf[int32](3, 4)},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Bool, TypeParams: typeParams("2")},
			columns: []arrow.DataType{list(arrow.FixedWidthTypes.Boolean)},
			rows:    `[[true, false, true], null, [], [false]]`, want: []any{arrayOf(true, false, true), nil, arrayOf[bool](), arrayOf(false)},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, TypeParams: typeParams("2")},
			columns: []arrow.DataType{list(str), large(largeStr), large(str)},
			rows:    `[["a", "bc"], null, [], [""]]`, want: []any{arrayOf("a", "bc"), nil, arrayOf[string](), arrayOf("")},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_FloatVector, TypeParams: typeParams("2")},
			columns: []arrow.DataType{fixed(2, types.Float32), list(types.Float32), large(types.Float32)},
			rows:    `[[1, 2], null, [3, 4]]`, want: []any{[]float32{1, 2}, nil, []float32{3, 4}},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_Float16Vector, TypeParams: typeParams("2")},
			columns: []arrow.DataType{fixed(2, arrow.FixedWidthTypes.Float16), fixed(2, types.Float32), list(types.Float64)},
			rows:    `[[1, 2], null, [-2, 0.5]]`,
			want:    []any{typeutil.Float32ArrayToFloat16Bytes([]float32{1, 2}), nil, typeutil.Float32ArrayToFloat16Bytes([]float32{-2, 0.5})},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_BFloat16Vector, TypeParams: typeParams("2")},
			columns: []arrow.DataType{fixed(2, types.Float32), list(types.Float64)},
			rows:    `[[1, 2], null, [-2, 0.5]]`,
			want:    []any{typeutil.Float32ArrayToBFloat16Bytes([]float32{1, 2}), nil, typeutil.Float32ArrayToBFloat16Bytes([]float32{-2, 0.5})},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_BinaryVector, TypeParams: typeParams("16")},
			columns: []arrow.DataType{fixed(2, types.Uint8), list(types.Uint8), large(types.Uint8)},
			rows:    `[[1, 2], null, [3, 255]]`, want: []any{[]byte{1, 2}, nil, []byte{3, 255}},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_BinaryVector, TypeParams: typeParams("16")},
			columns: []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary},
			rows:    `["AQI=", null, "A/8="]`, want: []any{[]byte{1, 2}, nil, []byte{3, 255}},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_Int8Vector, TypeParams: typeParams("2")},
			columns: []arrow.DataType{fixed(2, types.Int8), list(types.Int8)},
			rows:    `[[1, -2], null, [3, 4]]`, want: []any{[]int8{1, -2}, nil, []int8{3, 4}},
		},
		{
			field: &schemapb.FieldSchema{DataType: schemapb.DataType_SparseFloatVector},
			columns: []arrow.DataType{
				sparseColumnType(list(types.Uint32), list(types.Float32)), sparseColumnType(large(types.Int64), large(types.Float64)),
				sparseColumnType(list(types.Int32), list(types.Float32)), sparseColumnType(list(types.Uint64), list(types.Float64)),
			},
			rows: `[{"indices": [5, 1], "values": [0.5, 1.5]}, null, {"indices": [], "values": []}]`, want: sparseRows,
		},
		{
			field: &schemapb.FieldSchema{DataType: schemapb.DataType_SparseFloatVector},
			columns: []arrow.DataType{
				sparseColumnType(list(types.Int64), list(types.Float32)),
				sparseColumnType(large(types.Uint64), large(types.Float64)),
			},
			rows: `[{"indices": [4294967294, 0], "values": [1.5, 0.5]}, null]`,
			want: []any{typeutil.CreateSparseFloatRow([]uint32{0, math.MaxUint32 - 1}, []float32{0.5, 1.5}), nil},
		},
		{
			field:   &schemapb.FieldSchema{DataType: schemapb.DataType_SparseFloatVector},
			columns: []arrow.DataType{str, largeStr},
			rows:    `["{\"5\": 0.5, \"1\": 1.5}", null, "{}"]`, want: sparseRows,
		},
	} {
		for _, column := range tt.columns {
			t.Run(tt.field.GetDataType().String()+" from "+column.String(), func(t *testing.T) {
				check := func(field *schemapb.FieldSchema, col arrow.Array, want []any) {
					data, err := storage.NewFieldData(field.GetDataType(), field)
					require.NoError(t, err)
					// Two records follow each other.
					require.NoError(t, appendColumn(data, field, "Asia/Shanghai", col))
					require.NoError(t, appendColumn(data, field, "Asia/Shanghai", col))
					overwrite(col.Data())
					require.Equal(t, 2*len(want), data.RowNum())
					for i := range data.RowNum() {
						want := want[i%len(want)]
						if message, ok := want.(proto.Message); ok {
							assert.True(t, proto.Equal(message, data.GetRow(i).(proto.Message)), "row %d: %v", i, data.GetRow(i))
							continue
						}
						assert.Equal(t, want, data.GetRow(i), "row %d", i)
					}
				}
				nullable := proto.Clone(tt.field).(*schemapb.FieldSchema)
				nullable.Nullable = true
				check(nullable, newColumn(t, column, tt.rows), tt.want)
				check(nullable, sliceOfBatch(t, newColumn(t, column, tt.rows)), tt.want)

				var rows []json.RawMessage
				require.NoError(t, json.Unmarshal([]byte(tt.rows), &rows))
				valid, err := json.Marshal(lo.Filter(rows, func(row json.RawMessage, _ int) bool { return string(row) != "null" }))
				require.NoError(t, err)
				check(tt.field, newColumn(t, column, string(valid)), lo.Compact(tt.want))
				check(tt.field, sliceOfBatch(t, newColumn(t, column, string(valid))), lo.Compact(tt.want))
			})
		}
	}
}

// TestAppendColumnNulls checks the rules for a null: it is stored as the default value
// if the field has one, and refused if the field is not nullable either. A column can be
// of the type null, which a writer stores when it never saw a value.
func TestAppendColumnNulls(t *testing.T) {
	appendRows := func(field *schemapb.FieldSchema, column arrow.DataType, rows string) (storage.FieldData, error) {
		data, err := storage.NewFieldData(field.GetDataType(), field)
		require.NoError(t, err)
		return data, appendColumn(data, field, "", sliceOfBatch(t, newColumn(t, column, rows)))
	}
	for _, dataType := range []schemapb.DataType{
		schemapb.DataType_Bool, schemapb.DataType_Int32, schemapb.DataType_VarChar, schemapb.DataType_JSON,
		schemapb.DataType_Array, schemapb.DataType_FloatVector, schemapb.DataType_Float16Vector, schemapb.DataType_SparseFloatVector,
	} {
		field := &schemapb.FieldSchema{
			Name: "f", DataType: dataType, ElementType: schemapb.DataType_VarChar, Nullable: true, TypeParams: typeParams("2"),
		}
		data, err := appendRows(field, arrow.Null, `[null, null]`)
		require.NoError(t, err, dataType)
		assert.Equal(t, []bool{false, false}, data.GetValidData(), dataType)
	}

	rank := &schemapb.FieldSchema{
		Name: "rank", DataType: schemapb.DataType_Int32,
		DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 7}},
	}
	for column, want := range map[arrow.DataType][]int32{arrow.PrimitiveTypes.Int32: {1, 7}, arrow.Null: {7, 7}} {
		data, err := appendRows(rank, column, lo.Ternary(column == arrow.Null, `[null, null]`, `[1, null]`))
		require.NoError(t, err)
		assert.Equal(t, want, data.GetDataRows())
	}
	rank.DefaultValue = nil
	_, err := appendRows(rank, arrow.PrimitiveTypes.Int32, `[1, null]`)
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	assert.ErrorContains(t, err, "'rank' is not nullable")

	// The elements of an array can be null as well.
	tags := &schemapb.FieldSchema{
		Name: "tags", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, ElementNullable: true,
		TypeParams: typeParams("2"),
	}
	data, err := appendRows(tags, arrow.LargeListOf(arrow.BinaryTypes.LargeString), `[["a", null], [], [null]]`)
	require.NoError(t, err)
	require.Equal(t, 3, data.RowNum())
	first := data.GetRow(0).(*schemapb.ScalarField)
	assert.Equal(t, []string{"a", ""}, first.GetStringData().GetData())
	assert.Equal(t, []bool{true, false}, typeutil.GetArrayElementValidData(first))
}

// TestAppendColumnRefuses checks values that cannot be imported.
func TestAppendColumnRefuses(t *testing.T) {
	var (
		float16 = arrow.FixedWidthTypes.Float16
		float32 = arrow.PrimitiveTypes.Float32
		int32s  = arrow.ListOf(arrow.PrimitiveTypes.Int32)
		str     = arrow.BinaryTypes.LargeString
	)
	for _, tt := range []struct {
		dataType schemapb.DataType
		column   arrow.DataType
		rows     string
		wantErr  string
	}{
		{schemapb.DataType_Float, float32, `[1, "NaN"]`, "infinity"},
		{schemapb.DataType_Double, float32, `["Inf"]`, "infinity"},
		{schemapb.DataType_FloatVector, arrow.FixedSizeListOf(2, float32), `[[1, "NaN"]]`, "infinity"},
		{schemapb.DataType_FloatVector, arrow.FixedSizeListOf(2, float32), `[[1, null]]`, "not allowed to be null"},
		{schemapb.DataType_FloatVector, arrow.FixedSizeListOf(2, float32), `[null]`, "not nullable"},
		{schemapb.DataType_FloatVector, arrow.FixedSizeListOf(3, float32), `[[1, 2, 3]]`, "not aligned"},
		{schemapb.DataType_FloatVector, arrow.LargeListOf(float32), `[[1], [2, 3, 4]]`, "not aligned"},
		{schemapb.DataType_Float16Vector, arrow.FixedSizeListOf(2, float16), `[[1, "NaN"]]`, "infinity"},
		{schemapb.DataType_Float16Vector, arrow.FixedSizeListOf(2, float16), `[[1, "Inf"]]`, "infinity"},
		{schemapb.DataType_Float16Vector, arrow.FixedSizeListOf(2, float16), `[[1, null]]`, "not allowed to be null"},
		{schemapb.DataType_Float16Vector, arrow.FixedSizeListOf(2, float16), `[null]`, "not nullable"},
		{schemapb.DataType_Float16Vector, arrow.FixedSizeListOf(3, float16), `[[1, 2, 3]]`, "width mismatch"},
		{schemapb.DataType_BinaryVector, arrow.BinaryTypes.LargeBinary, `["AQ==", "AQID"]`, "width mismatch"},
		{schemapb.DataType_BinaryVector, arrow.BinaryTypes.LargeBinary, `[null]`, "not nullable"},
		{schemapb.DataType_VarChar, str, `["more than 8"]`, "exceeds max_length(8)"},
		{schemapb.DataType_JSON, str, `["{}", "{"]`, "read column data"},
		{schemapb.DataType_SparseFloatVector, str, `["x"]`, "Invalid JSON string"},
		{schemapb.DataType_Array, int32s, `[[1, null]]`, "not allowed to be null"},
		{schemapb.DataType_Array, int32s, `[[1, 2, 3, 4, 5]]`, "exceeds max_capacity(4)"},
		// checkColumns refuses these types first, but appendColumn has to return an error as well.
		{schemapb.DataType_Int64, str, `["1"]`, "expect  ' Int64' type"},
		{schemapb.DataType_Int64, &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}, `["a"]`, "expect  ' Int64' type"},
	} {
		t.Run(tt.dataType.String()+" from "+tt.rows, func(t *testing.T) {
			field := &schemapb.FieldSchema{
				Name: "f", DataType: tt.dataType, ElementType: schemapb.DataType_Int32,
				TypeParams: typeParams(lo.Ternary(tt.dataType == schemapb.DataType_BinaryVector, "16", "2")),
			}
			for _, col := range []arrow.Array{newColumn(t, tt.column, tt.rows), sliceOfBatch(t, newColumn(t, tt.column, tt.rows))} {
				data, err := storage.NewFieldData(field.GetDataType(), field)
				require.NoError(t, err)
				err = appendColumn(data, field, "", col)
				assert.True(t, merr.IsMilvusError(err), "%v", err)
				assert.Equal(t, merr.InputError, merr.GetErrorType(err))
				assert.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}

func TestAppendSparseColumnInvalidElements(t *testing.T) {
	types := arrow.PrimitiveTypes
	for _, tt := range []struct {
		name    string
		indices arrow.DataType
		rows    string
	}{
		{"negative int32", arrow.ListOf(types.Int32), `[{"indices": [-2], "values": [1]}]`},
		{"negative int64", arrow.LargeListOf(types.Int64), `[{"indices": [-4294967296], "values": [1]}]`},
		{"reserved index", arrow.ListOf(types.Uint32), `[{"indices": [4294967295], "values": [1]}]`},
		{"overflow int64", arrow.ListOf(types.Int64), `[{"indices": [4294967297], "values": [1]}]`},
		{"overflow uint64", arrow.LargeListOf(types.Uint64), `[{"indices": [4294967297], "values": [1]}]`},
		{"null index", arrow.ListOf(types.Uint32), `[{"indices": [7, null], "values": [1, 2]}]`},
		{"null value", arrow.LargeListOf(types.Int64), `[{"indices": [7, 8], "values": [1, null]}]`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			typ := sparseColumnType(tt.indices, arrow.LargeListOf(types.Float32))
			col := newColumn(t, typ, tt.rows)
			defer col.Release()
			slice := sliceOfBatch(t, col)
			defer slice.Release()
			for _, nullable := range []bool{false, true} {
				field := &schemapb.FieldSchema{Name: "v", DataType: schemapb.DataType_SparseFloatVector, Nullable: nullable}
				data, err := storage.NewFieldData(field.GetDataType(), field)
				require.NoError(t, err)
				require.ErrorIs(t, appendColumn(data, field, "", slice), merr.ErrImportFailed, "nullable=%t", nullable)
				require.Zero(t, data.RowNum())
			}
		})
	}
}

// TestAppendColumnUnderNulls checks that only the validity tells whether a row is null, and
// that what the column holds for a null row does not matter. A missing number of a pandas
// table is a null above a NaN, and a null list can still have elements.
func TestAppendColumnUnderNulls(t *testing.T) {
	// Packed bytes and nullable floating-point arrays follow the Parquet reader.
	// Native float16 values are checked before conversion to bytes.
	const zeroBytes = `[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]`
	const nanBytes = `[0,0,0,0,0,0,0,0,0,0,0,0,0,0,192,127]`
	var (
		types = arrow.PrimitiveTypes
		str   = arrow.BinaryTypes.String
		list  = arrow.ListOf
		fixed = arrow.FixedSizeListOf
	)
	sparse := sparseColumnType(list(types.Uint32), list(types.Float32))
	largeSparse := sparseColumnType(arrow.LargeListOf(types.Int64), arrow.LargeListOf(types.Float64))
	for _, tt := range []struct {
		dataType    schemapb.DataType
		elementType schemapb.DataType
		column      arrow.DataType
		row, under  string // a row, and what the column holds for the null row after it
		valid       bool   // the shared decoder accepts the payload in a non-null row
	}{
		{dataType: schemapb.DataType_Bool, column: arrow.FixedWidthTypes.Boolean, row: `true`, under: `true`, valid: true},
		{dataType: schemapb.DataType_Int8, column: types.Int8, row: `1`, under: `2`, valid: true},
		{dataType: schemapb.DataType_Int16, column: types.Int16, row: `1`, under: `2`, valid: true},
		{dataType: schemapb.DataType_Int32, column: types.Int32, row: `1`, under: `2`, valid: true},
		{dataType: schemapb.DataType_Int64, column: types.Int64, row: `1`, under: `2`, valid: true},
		{dataType: schemapb.DataType_Float, column: types.Float32, row: `1`, under: `"NaN"`},
		{dataType: schemapb.DataType_Double, column: types.Float64, row: `1`, under: `"NaN"`},
		{dataType: schemapb.DataType_VarChar, column: str, row: `"a"`, under: `"more than 8"`},
		{dataType: schemapb.DataType_VarChar, column: arrow.BinaryTypes.LargeString, row: `"a"`, under: `"more than 8"`},
		{dataType: schemapb.DataType_JSON, column: str, row: `"[1]"`, under: `"[1"`},
		{dataType: schemapb.DataType_Timestamptz, column: str, row: `"1970-01-01T00:00:02Z"`, under: `"never"`},
		{dataType: schemapb.DataType_Geometry, column: str, row: `"POINT (1 2)"`, under: `"nowhere"`},
		{dataType: schemapb.DataType_Array, elementType: schemapb.DataType_Bool, column: list(arrow.FixedWidthTypes.Boolean), row: `[true]`, under: `[null]`},
		{dataType: schemapb.DataType_Array, elementType: schemapb.DataType_Int32, column: list(types.Int32), row: `[1]`, under: `[1, 2, 3, 4, 5]`},
		{dataType: schemapb.DataType_Array, elementType: schemapb.DataType_Float, column: arrow.LargeListOf(types.Float64), row: `[1.5]`, under: `[1e40]`},
		{dataType: schemapb.DataType_Array, elementType: schemapb.DataType_Float, column: list(types.Float32), row: `[-2]`, under: `["Inf"]`},
		{dataType: schemapb.DataType_Array, elementType: schemapb.DataType_Double, column: list(types.Float64), row: `[1e40]`, under: `["NaN"]`},
		{dataType: schemapb.DataType_Array, elementType: schemapb.DataType_Double, column: fixed(1, types.Float64), row: `[1]`, under: `[null]`},
		{dataType: schemapb.DataType_Array, elementType: schemapb.DataType_VarChar, column: list(str), row: `["a"]`, under: `["more than 8"]`},
		{dataType: schemapb.DataType_FloatVector, column: fixed(8, types.Float32), row: `[1, 2, 3, 4, 5, 6, 7, 8]`, under: `["NaN", 0, 0, 0, 0, 0, 0, 0]`},
		{dataType: schemapb.DataType_FloatVector, column: list(types.Float32), row: `[1, 2, 3, 4, 5, 6, 7, 8]`, under: `[9]`},
		{dataType: schemapb.DataType_Float16Vector, column: fixed(8, arrow.FixedWidthTypes.Float16), row: `[1, 2, 3, 4, 5, 6, 7, 8]`, under: `["NaN", 0, 0, 0, 0, 0, 0, 0]`},
		{dataType: schemapb.DataType_Float16Vector, column: list(types.Float32), row: `[1, 2, 3, 4, 5, 6, 7, 8]`, under: `[8, 7, 6, 5, 4, 3, 2, 1]`, valid: true},
		{dataType: schemapb.DataType_BFloat16Vector, column: list(types.Float64), row: `[1, 2, 3, 4, 5, 6, 7, 8]`, under: `[9]`},
		{dataType: schemapb.DataType_Float16Vector, column: arrow.LargeListOf(types.Uint8), row: zeroBytes, under: nanBytes, valid: true},
		{dataType: schemapb.DataType_BFloat16Vector, column: fixed(16, types.Uint8), row: zeroBytes, under: nanBytes, valid: true},
		{dataType: schemapb.DataType_BinaryVector, column: list(types.Uint8), row: `[1]`, under: `[1, 2]`},
		{dataType: schemapb.DataType_BinaryVector, column: arrow.BinaryTypes.Binary, row: `"AQ=="`, under: `"AQI="`},
		{dataType: schemapb.DataType_Int8Vector, column: list(types.Int8), row: `[1, 2, 3, 4, 5, 6, 7, 8]`, under: `[9]`},
		{dataType: schemapb.DataType_SparseFloatVector, column: sparse, row: `{"indices": [1], "values": [0.5]}`, under: `{"indices": [1], "values": []}`},
		// A null struct can hide null elements and advance the two lists by different amounts.
		{dataType: schemapb.DataType_SparseFloatVector, column: largeSparse, row: `{"indices": [1], "values": [0.5]}`, under: `{"indices": [null], "values": [null, null]}`},
		{dataType: schemapb.DataType_SparseFloatVector, column: str, row: `"{\"1\": 0.5}"`, under: `"{"`},
	} {
		t.Run(tt.dataType.String()+" from "+tt.column.String(), func(t *testing.T) {
			field := &schemapb.FieldSchema{DataType: tt.dataType, ElementType: tt.elementType, Nullable: true, TypeParams: typeParams("8")}
			appendTo := func(col arrow.Array) (storage.FieldData, error) {
				data, err := storage.NewFieldData(tt.dataType, field)
				require.NoError(t, err)
				return data, appendColumn(data, field, "", col)
			}
			col := newColumn(t, tt.column, fmt.Sprintf(`[%s, %s, %s]`, tt.row, tt.under, tt.row))
			_, err := appendTo(col)
			assert.Equal(t, tt.valid, err == nil, "as a valid row: %v", err)

			// The same column with a null in the second row.
			buffers := append([]*memory.Buffer{memory.NewBufferBytes([]byte{0b101})}, col.Data().Buffers()[1:]...)
			col = array.MakeFromData(array.NewData(tt.column, 3, buffers, col.Data().Children(), 1, 0))
			want, err := appendTo(newColumn(t, tt.column, fmt.Sprintf(`[%s, null, %s]`, tt.row, tt.row)))
			require.NoError(t, err)
			for _, col := range []arrow.Array{col, sliceOfBatch(t, col)} {
				data, err := appendTo(col)
				require.NoError(t, err)
				assert.Equal(t, []bool{true, false, true}, data.GetValidData())
				assert.Nil(t, data.GetRow(1))
				assert.Equal(t, want.GetDataRows(), data.GetDataRows())
			}
		})
	}
}

// TestAppendColumnReleases checks that nothing keeps the memory of a batch, also when a
// struct has a member that is not read.
func TestAppendColumnReleases(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	col, _, err := array.FromJSON(mem, arrow.StructOf(
		arrow.Field{Name: "indices", Type: arrow.ListOf(arrow.PrimitiveTypes.Uint32)},
		arrow.Field{Name: "values", Type: arrow.ListOf(arrow.PrimitiveTypes.Float32)},
		arrow.Field{Name: "day", Type: arrow.FixedWidthTypes.Date32},
	), strings.NewReader(`[{"indices": [1], "values": [0.5], "day": "2026-12-25"}]`))
	require.NoError(t, err)
	defer col.Release()

	field := &schemapb.FieldSchema{DataType: schemapb.DataType_SparseFloatVector}
	data, err := storage.NewFieldData(field.GetDataType(), field)
	require.NoError(t, err)
	require.NoError(t, appendColumn(data, field, "", col))
	assert.Equal(t, typeutil.CreateSparseFloatRow([]uint32{1}, []float32{0.5}), data.GetRow(0))
}

// TestPlainDataChildOffset checks lists and structs whose values are a slice as well.
func TestPlainDataChildOffset(t *testing.T) {
	int32s := arrow.PrimitiveTypes.Int32
	numbers := newColumn(t, int32s, `[9, 9, 9, 1, 2, null, 4]`)
	child := []arrow.ArrayData{array.NewSliceData(numbers.Data(), 3, 7)}
	valid := memory.NewBufferBytes([]byte{0xff})
	for _, data := range []arrow.ArrayData{
		array.NewData(arrow.ListOf(int32s), 2, []*memory.Buffer{
			valid, memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 2, 4})),
		}, child, 0, 0),
		array.NewData(arrow.FixedSizeListOf(2, int32s), 2, []*memory.Buffer{valid}, child, 0, 0),
	} {
		plain, err := plainData(data, 1, 1)
		require.NoError(t, err)
		assert.Equal(t, "[[(null) 4]]", array.MakeFromData(plain).String())
	}
	data := array.NewData(arrow.StructOf(arrow.Field{Name: "a", Type: int32s}), 3, []*memory.Buffer{valid}, child, 0, 1)
	plain, err := plainData(data, data.Offset(), data.Len())
	require.NoError(t, err)
	assert.Equal(t, "[2 (null) 4]", array.NewStructData(plain).Field(0).String())
}

// TestPlainDataDamaged checks that offsets that point outside the values are an error
// and not a crash: Lance does not check them.
func TestPlainDataDamaged(t *testing.T) {
	var (
		str     = arrow.BinaryTypes.String
		int32s  = arrow.PrimitiveTypes.Int32
		offsets = func(values ...int32) *memory.Buffer {
			return memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(values))
		}
		largeOffsets = func(values ...int64) *memory.Buffer {
			return memory.NewBufferBytes(arrow.Int64Traits.CastToBytes(values))
		}
		values = memory.NewBufferBytes(make([]byte, 16)) // 16 characters or 4 numbers
		number = array.NewData(int32s, 4, []*memory.Buffer{nil, values}, nil, 0, 0)
	)
	build := func(dataType arrow.DataType, bad *memory.Buffer) arrow.ArrayData {
		switch dataType.(type) {
		case *arrow.ListType, *arrow.LargeListType:
			return array.NewData(dataType, 3, []*memory.Buffer{nil, bad}, []arrow.ArrayData{number}, 0, 0)
		default:
			return array.NewData(dataType, 3, []*memory.Buffer{nil, bad, values}, nil, 0, 0)
		}
	}
	for _, bad := range [][]int32{{-1, 1, 2, 3}, {0, 3, 2, 4}, {0, 1, 2, 17}, {0, 99, 2, 3}, {0, 1, math.MinInt32, 3}, {3, 2, 1, 0}} {
		wide := lo.Map(bad, func(offset int32, _ int) int64 { return int64(offset) })
		for _, data := range []arrow.ArrayData{
			build(str, offsets(bad...)), build(arrow.BinaryTypes.Binary, offsets(bad...)), build(arrow.ListOf(int32s), offsets(bad...)),
			build(arrow.BinaryTypes.LargeString, largeOffsets(wide...)), build(arrow.LargeListOf(int32s), largeOffsets(wide...)),
			// The damage is one level deeper.
			array.NewData(arrow.ListOf(str), 1, []*memory.Buffer{nil, offsets(0, 3)}, []arrow.ArrayData{build(str, offsets(bad...))}, 0, 0),
		} {
			_, err := plainData(data, 0, data.Len())
			assert.ErrorIs(t, err, merr.ErrImportFailed, "%s %v", data.DataType(), bad)
			assert.ErrorContains(t, err, "is damaged")
		}
	}
	// Fewer values than the rows need. Cut to 32 bits, the offsets of the first would fit.
	for _, data := range []arrow.ArrayData{
		build(arrow.BinaryTypes.LargeString, largeOffsets(0, 1<<32+1, 2, 3)),
		array.NewData(arrow.FixedSizeListOf(2, int32s), 3, []*memory.Buffer{nil}, []arrow.ArrayData{number}, 0, 0),
		array.NewData(arrow.StructOf(arrow.Field{Name: "a", Type: int32s}), 5, []*memory.Buffer{nil}, []arrow.ArrayData{number}, 0, 0),
	} {
		_, err := plainData(data, 0, data.Len())
		assert.ErrorContains(t, err, "is damaged")
	}

	_, _, err := moveOffsets(make([]int32, 2), []int64{5, 5 + math.MaxInt32}, math.MaxInt)
	assert.NoError(t, err)
	_, _, err = moveOffsets(make([]int32, 2), []int64{5, 6 + math.MaxInt32}, math.MaxInt)
	assert.ErrorContains(t, err, "too many values")
}

// lanceColumns is the schema of a dataset with a column for every field of testSchema.
func lanceColumns() []arrow.Field {
	return []arrow.Field{
		{Name: "vec", Type: arrow.FixedSizeListOf(testDim, arrow.PrimitiveTypes.Float32)},
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "flag", Type: arrow.FixedWidthTypes.Boolean},
		{Name: "score", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "title", Type: arrow.BinaryTypes.LargeString},
	}
}

// TestCheckColumns checks the types that a Parquet file does not have. The rules are
// those of parquet.ValidateSchema.
func TestCheckColumns(t *testing.T) {
	check := func(field *schemapb.FieldSchema, column arrow.DataType) error {
		field.FieldID, field.Name, field.TypeParams = 110, "x", typeParams("8")
		schema := testSchema()
		schema.Fields = append(schema.Fields, field)
		return checkColumns(schema, arrow.NewSchema(append(lanceColumns(), arrow.Field{Name: "x", Type: column}), nil))
	}
	largeStrings := arrow.LargeListOf(arrow.BinaryTypes.LargeString)
	float16s := arrow.FixedSizeListOf(8, arrow.FixedWidthTypes.Float16)

	assert.NoError(t, check(&schemapb.FieldSchema{DataType: schemapb.DataType_JSON}, arrow.BinaryTypes.LargeString))
	assert.NoError(t, check(&schemapb.FieldSchema{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar}, largeStrings))
	assert.NoError(t, check(&schemapb.FieldSchema{DataType: schemapb.DataType_Float16Vector}, float16s))
	assert.ErrorContains(t, check(&schemapb.FieldSchema{DataType: schemapb.DataType_Float16Vector},
		arrow.FixedSizeListOf(7, arrow.FixedWidthTypes.Float16)), "not aligned")
	for _, refused := range []error{
		check(&schemapb.FieldSchema{DataType: schemapb.DataType_BFloat16Vector}, float16s),
		check(&schemapb.FieldSchema{DataType: schemapb.DataType_FloatVector}, float16s),
		check(&schemapb.FieldSchema{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32}, largeStrings),
		check(&schemapb.FieldSchema{DataType: schemapb.DataType_JSON}, arrow.BinaryTypes.LargeBinary), // Lance's own JSON type
	} {
		assert.ErrorIs(t, refused, merr.ErrImportFailed)
		assert.ErrorContains(t, refused, "field 'x' type mis-match")
	}
	assert.ErrorContains(t, checkColumns(testSchema(), arrow.NewSchema(lanceColumns()[1:], nil)), "field 'vec' not in arrow schema")

	// A generated field that the dataset provides is checked as any other field.
	schema := testSchema()
	schema.Properties = []*commonpb.KeyValuePair{{Key: common.AllowInsertAutoIDKey, Value: "true"}}
	schema.Fields[0].AutoID = true
	columns := lanceColumns()
	assert.NoError(t, checkColumns(schema, arrow.NewSchema(columns, nil)))
	columns[1].Type = arrow.PrimitiveTypes.Float64
	assert.ErrorContains(t, checkColumns(schema, arrow.NewSchema(columns, nil)), "field 'id' type mis-match")
	assert.NoError(t, checkColumns(schema, arrow.NewSchema(append(columns[:1:1], columns[2:]...), nil)))
}

func TestAppendRecord(t *testing.T) {
	schema := testSchema()
	columns := append(lanceColumns(), arrow.Field{Name: "extra", Type: arrow.PrimitiveTypes.Int32})
	rec, _, err := array.RecordFromJSON(memory.NewGoAllocator(), arrow.NewSchema(columns, nil), strings.NewReader(`[
		{"id": 1, "flag": true, "score": 0.5, "title": "a", "vec": [1, 2, 3, 4], "extra": 0},
		{"id": 2, "flag": false, "score": null, "title": "bb", "vec": [5, 6, 7, 8], "extra": 0}]`))
	require.NoError(t, err)
	defer rec.Release()
	newData := func() *storage.InsertData {
		data, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
		require.NoError(t, err)
		return data
	}

	data := newData()
	require.NoError(t, appendRecord(data, schema, schema.GetFields(), rec))
	assert.Equal(t, []int64{1, 2}, data.Data[100].GetDataRows())
	assert.Equal(t, []bool{true, false}, data.Data[101].GetDataRows())
	assert.Equal(t, []bool{true, false}, data.Data[102].GetValidData())
	assert.Equal(t, []string{"a", "bb"}, data.Data[103].GetDataRows())
	assert.Equal(t, []float32{1, 2, 3, 4, 5, 6, 7, 8}, data.Data[104].GetDataRows())

	schema.Fields[3].TypeParams[0].Value = "1"
	err = appendRecord(newData(), schema, schema.GetFields(), rec)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.ErrorContains(t, err, "lance column 'title'")
	schema.Fields[3].Name = "other"
	assert.ErrorContains(t, appendRecord(newData(), schema, schema.GetFields(), rec), "exactly one column named 'other'")
}
