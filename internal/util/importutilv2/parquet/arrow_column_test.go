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
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestAppendArrowColumn(t *testing.T) {
	newColumn := func(dataType arrow.DataType, rows string) arrow.Array {
		col, _, err := array.FromJSON(memory.NewGoAllocator(), dataType, strings.NewReader(rows))
		require.NoError(t, err)
		t.Cleanup(col.Release)
		return col
	}
	appendTo := func(field *schemapb.FieldSchema, cols ...arrow.Array) (storage.FieldData, error) {
		data, err := storage.NewFieldData(field.GetDataType(), field)
		require.NoError(t, err)
		for _, col := range cols {
			if err := AppendArrowColumn(data, field, common.DefaultTimezone, col); err != nil {
				return data, err
			}
		}
		return data, nil
	}

	ids := &schemapb.FieldSchema{Name: "id", DataType: schemapb.DataType_Int64}
	data, err := appendTo(ids, newColumn(arrow.PrimitiveTypes.Int64, `[1, 2]`), newColumn(arrow.PrimitiveTypes.Int8, `[]`),
		newColumn(arrow.PrimitiveTypes.Int8, `[3]`))
	require.NoError(t, err)
	assert.Equal(t, []int64{1, 2, 3}, data.GetDataRows())

	// An error of a value is the input's, not one to retry.
	_, err = appendTo(&schemapb.FieldSchema{Name: "doc", DataType: schemapb.DataType_JSON}, newColumn(arrow.BinaryTypes.String, `["{"]`))
	assert.ErrorIs(t, err, merr.ErrImportFailed)

	// Binary vectors have dim/8 bytes, also when the bytes of all rows add up.
	field := &schemapb.FieldSchema{
		Name: "vec", DataType: schemapb.DataType_BinaryVector,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "16"}},
	}
	for _, nullable := range []bool{false, true} {
		field.Nullable = nullable
		_, err = appendTo(field, newColumn(arrow.BinaryTypes.Binary, `["AQ==", "AQID"]`))
		assert.ErrorIs(t, err, merr.ErrImportFailed)
		assert.ErrorContains(t, err, "vector row width mismatch")
	}

	// A malformed list must not commit a partial batch or its validity bits.
	field.Nullable = true
	list := arrow.ListOf(arrow.PrimitiveTypes.Uint8)
	data, err = appendTo(field, newColumn(list, "[[1,2],null,[3,4]]"), newColumn(list, "[[1],null,[2,3,4]]"))
	require.ErrorIs(t, err, merr.ErrImportFailed)
	require.Equal(t, []bool{true, false, true}, data.GetValidData())
	require.Equal(t, []byte{1, 2, 3, 4}, data.GetDataRows())
}

type chunkedTestColumn struct{ *arrow.Chunked }

func (c chunkedTestColumn) Field() *arrow.Field {
	return &arrow.Field{Type: c.DataType()}
}

func (c chunkedTestColumn) NextBatch(int64) (*arrow.Chunked, error) {
	c.Retain()
	return c.Chunked, nil
}

func TestByteVectorWidthAcrossChunks(t *testing.T) {
	list := arrow.ListOf(arrow.PrimitiveTypes.Uint8)
	for _, tc := range []struct {
		name                string
		typ                 arrow.DataType
		nullable            bool
		first, second, want string
	}{
		{"binary", arrow.BinaryTypes.Binary, true, `["AQI=",null]`, `["AwQ=","BQ=="]`, "row 3, expected 2 bytes but got 1"},
		{"bulk copy", list, false, "[[1,2],[3,4]]", "[[5]]", "row 2, expected 2 bytes but got 1"},
		{"width before child null", list, true, "[[1,2],null]", "[null,[3,4,null]]", "row 3, expected 2 bytes but got 3"},
		{"correct width with child null", list, true, "[[1,2],null]", "[null,[3,null]]", "array element is not allowed to be null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chunk := func(rows string) arrow.Array {
				col, _, err := array.FromJSON(memory.DefaultAllocator, tc.typ, strings.NewReader(rows))
				require.NoError(t, err)
				t.Cleanup(col.Release)
				return col
			}
			col := chunkedTestColumn{arrow.NewChunked(tc.typ, []arrow.Array{chunk(tc.first), chunk(tc.second)})}
			defer col.Release()
			reader := FieldReader{
				columnReader: col, dim: 16,
				field: &schemapb.FieldSchema{Name: "vec", DataType: schemapb.DataType_BinaryVector, Nullable: tc.nullable},
			}
			_, _, err := reader.Next(int64(col.Len()))
			require.ErrorIs(t, err, merr.ErrImportFailed)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestByteVectorBatchReusesDestination(t *testing.T) {
	field := &schemapb.FieldSchema{
		Name: "vec", DataType: schemapb.DataType_BinaryVector, Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "16"}},
	}
	col, _, err := array.FromJSON(memory.DefaultAllocator, arrow.BinaryTypes.Binary, strings.NewReader(`["AQI=",null,"AwQ="]`))
	require.NoError(t, err)
	defer col.Release()
	reader, err := newFieldReader(arrowColumn{col}, 0, field, "")
	require.NoError(t, err)

	// The last batch has just two non-null vectors. Both fit in the unused tail.
	buf := []byte{9, 9, 0, 0, 0, 0}
	reader.destination = &storage.BinaryVectorFieldData{Dim: 16, Nullable: true, Data: buf[:2]}
	data, valid, err := reader.Next(1024)
	require.NoError(t, err)
	require.Equal(t, []bool{true, false, true}, valid)
	require.Equal(t, []byte{1, 2, 3, 4}, data)
	require.Same(t, &buf[2], &data.([]byte)[0])
	require.Equal(t, []byte{9, 9}, reader.destination.GetDataRows())
}

func TestNullableFloatArrayRows(t *testing.T) {
	field := &schemapb.FieldSchema{
		Name: "values", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float, Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "4"}},
	}
	data, err := storage.NewFieldData(field.GetDataType(), field)
	require.NoError(t, err)
	col, _, err := array.FromJSON(memory.DefaultAllocator, arrow.ListOf(arrow.PrimitiveTypes.Float64), strings.NewReader("[[1.5],null,[]]"))
	require.NoError(t, err)
	defer col.Release()
	require.NoError(t, AppendArrowColumn(data, field, "", col))
	require.Equal(t, []bool{true, false, true}, data.GetValidData())
	require.Equal(t, 3, data.RowNum())
}

func TestNullableFloatArrayRejectsNonFinite(t *testing.T) {
	for _, tc := range []struct {
		name    string
		element schemapb.DataType
		source  arrow.DataType
		rows    string
	}{
		{"float32 overflow", schemapb.DataType_Float, arrow.PrimitiveTypes.Float64, `[[1.5],null,[1e40]]`},
		{"infinity", schemapb.DataType_Float, arrow.PrimitiveTypes.Float32, `[[1.5],null,["Inf"]]`},
		{"nan", schemapb.DataType_Double, arrow.PrimitiveTypes.Float64, `[[1e40],null,["NaN"]]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field := &schemapb.FieldSchema{
				Name: "values", DataType: schemapb.DataType_Array, ElementType: tc.element, Nullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "4"}},
			}
			data, err := storage.NewFieldData(field.GetDataType(), field)
			require.NoError(t, err)
			col, _, err := array.FromJSON(memory.DefaultAllocator, arrow.ListOf(tc.source), strings.NewReader(tc.rows))
			require.NoError(t, err)
			defer col.Release()
			err = AppendArrowColumn(data, field, "", col)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Zero(t, data.RowNum())
		})
	}
}

func TestFixedSizeVectorWidthWithoutValues(t *testing.T) {
	types := arrow.PrimitiveTypes
	for _, tc := range []struct {
		kind  schemapb.DataType
		elem  arrow.DataType
		dim   string
		width int32
	}{
		{schemapb.DataType_FloatVector, types.Float32, "2", 2},
		{schemapb.DataType_Int8Vector, types.Int8, "2", 2},
		{schemapb.DataType_BinaryVector, types.Uint8, "16", 2},
		{schemapb.DataType_Float16Vector, types.Float32, "2", 2},
		{schemapb.DataType_Float16Vector, types.Uint8, "2", 4},
		{schemapb.DataType_BFloat16Vector, types.Uint8, "2", 4},
	} {
		for _, rows := range []string{"[]", "[null,null]"} {
			t.Run(tc.kind.String()+"/"+tc.elem.Name()+"/"+rows, func(t *testing.T) {
				field := &schemapb.FieldSchema{
					Name: "vec", DataType: tc.kind, Nullable: true,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: tc.dim}},
				}
				data, err := storage.NewFieldData(tc.kind, field)
				require.NoError(t, err)
				appendWidth := func(width int32) error {
					typ := arrow.FixedSizeListOf(width, tc.elem)
					col, _, err := array.FromJSON(memory.DefaultAllocator, typ, strings.NewReader(rows))
					require.NoError(t, err)
					defer col.Release()
					return AppendArrowColumn(data, field, "", col)
				}
				require.ErrorIs(t, appendWidth(tc.width+1), merr.ErrImportFailed)
				require.Zero(t, data.RowNum())
				require.NoError(t, appendWidth(tc.width))
			})
		}
	}
}

func TestNullableDenseVectorCapacity(t *testing.T) {
	types := arrow.PrimitiveTypes
	for _, tc := range []struct {
		kind   schemapb.DataType
		column arrow.DataType
		width  int
	}{
		{schemapb.DataType_FloatVector, arrow.ListOf(types.Int8), 2},
		{schemapb.DataType_Int8Vector, arrow.FixedSizeListOf(2, types.Int8), 2},
		{schemapb.DataType_Float16Vector, arrow.ListOf(types.Float32), 4},
		{schemapb.DataType_BFloat16Vector, arrow.FixedSizeListOf(2, types.Float64), 4},
	} {
		t.Run(tc.kind.String(), func(t *testing.T) {
			field := &schemapb.FieldSchema{
				Name: "vec", DataType: tc.kind, Nullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
			}
			for _, rows := range []string{"[null,null]", "[null,[1,2]]"} {
				col, _, err := array.FromJSON(memory.DefaultAllocator, tc.column, strings.NewReader(rows))
				require.NoError(t, err)
				defer col.Release()
				reader, err := newFieldReader(arrowColumn{col}, 0, field, "")
				require.NoError(t, err)
				// Only the non-null rows of this short batch need vector storage.
				data, valid, err := reader.Next(1024)
				require.NoError(t, err)
				require.Equal(t, []bool{false, !col.IsNull(1)}, valid)
				want := (col.Len() - col.NullN()) * tc.width
				require.Len(t, data, want)
				require.Equal(t, want, reflect.ValueOf(data).Cap())
			}
		})
	}
}

func TestDenseVectorCapacityBeforeWidthCheck(t *testing.T) {
	col, _, err := array.FromJSON(memory.DefaultAllocator, arrow.ListOf(arrow.PrimitiveTypes.Int8), strings.NewReader("[[1],[2]]"))
	require.NoError(t, err)
	defer col.Release()
	chunked := arrow.NewChunked(col.DataType(), []arrow.Array{col})
	defer chunked.Release()
	require.Equal(t, 2, denseVectorCapacity(chunked, 1536))
}

func TestFloatVectorNumericConversion(t *testing.T) {
	types := arrow.PrimitiveTypes
	for _, elem := range []arrow.DataType{types.Int8, types.Int16, types.Int32, types.Int64, types.Float32, types.Float64} {
		for _, typ := range []arrow.DataType{arrow.ListOf(elem), arrow.FixedSizeListOf(2, elem)} {
			t.Run(typ.String(), func(t *testing.T) {
				for _, nullable := range []bool{false, true} {
					field := &schemapb.FieldSchema{
						Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: nullable,
						TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
					}
					schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
					_, err := ValidateSchema(schema, arrow.NewSchema([]arrow.Field{{Name: "vec", Type: typ, Nullable: nullable}}, nil))
					require.NoError(t, err)
					rows := "[[1,-2],[3,4]]"
					if nullable {
						rows = "[[1,-2],null,[3,4]]"
					}
					col, _, err := array.FromJSON(memory.DefaultAllocator, typ, strings.NewReader(rows))
					require.NoError(t, err)
					defer col.Release()
					data, err := storage.NewFieldData(field.GetDataType(), field)
					require.NoError(t, err)
					require.NoError(t, AppendArrowColumn(data, field, "", col))
					require.Equal(t, []float32{1, -2, 3, 4}, data.GetDataRows())
					if nullable {
						require.Equal(t, []bool{true, false, true}, data.GetValidData())
					}
				}
			})
		}
	}
}

func TestNullableFloatVectorInvalidElements(t *testing.T) {
	field := &schemapb.FieldSchema{
		Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
	}
	for rows, want := range map[string]string{
		"[null,[1,null]]": "array element is not allowed to be null",
		"[null,[1,1e40]]": "infinity",
		"[null,[1]]":      "expected 2 but got 1",
	} {
		col, _, err := array.FromJSON(memory.DefaultAllocator, arrow.ListOf(arrow.PrimitiveTypes.Float64), strings.NewReader(rows))
		require.NoError(t, err)
		defer col.Release()
		data, err := storage.NewFieldData(field.GetDataType(), field)
		require.NoError(t, err)
		require.ErrorContains(t, AppendArrowColumn(data, field, "", col), want)
		require.Zero(t, data.RowNum())
	}
}

func TestValidateSchemaProvidedGeneratedColumns(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
			{Name: "vec", DataType: schemapb.DataType_FloatVector, IsFunctionOutput: true},
		},
		Properties: []*commonpb.KeyValuePair{
			{Key: common.AllowInsertAutoIDKey, Value: "true"},
			{Key: common.CollectionAllowInsertNonBM25FunctionOutputs, Value: "true"},
		},
	}
	for _, field := range []arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Float64}, {Name: "vec", Type: arrow.BinaryTypes.String}} {
		_, err := ValidateSchema(schema, arrow.NewSchema([]arrow.Field{field}, nil))
		require.ErrorIs(t, err, merr.ErrImportFailed)
		require.ErrorContains(t, err, field.Name)
	}
	_, err := ValidateSchema(schema, arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "vec", Type: arrow.ListOf(arrow.PrimitiveTypes.Float32)},
	}, nil))
	require.NoError(t, err)
}
