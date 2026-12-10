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
	"context"
	"io"
	"math"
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
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const testDim = 4

func testSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "flag", DataType: schemapb.DataType_Bool},
			{FieldID: 102, Name: "score", DataType: schemapb.DataType_Float, Nullable: true},
			{
				FieldID: 103, Name: "title", DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "8"}},
			},
			{
				FieldID: 104, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
			},
		},
	}
}

// buildRecord builds a Lance-like batch: vectors are fixed_size_list<float32>.
func buildRecord(t *testing.T, titles []string, vectors [][]float32, scoreNull []bool) arrow.Record {
	t.Helper()
	mem := memory.NewGoAllocator()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "flag", Type: arrow.FixedWidthTypes.Boolean},
		{Name: "score", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "title", Type: arrow.BinaryTypes.String},
		{Name: "vec", Type: arrow.FixedSizeListOf(testDim, arrow.PrimitiveTypes.Float32)},
		{Name: "extra", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	require.Len(t, vectors, len(titles), "buildRecord needs one vector per title")
	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()
	for i, title := range titles {
		b.Field(0).(*array.Int64Builder).Append(int64(i))
		b.Field(1).(*array.BooleanBuilder).Append(i%2 == 0)
		if scoreNull != nil && scoreNull[i] {
			b.Field(2).(*array.Float32Builder).AppendNull()
		} else {
			b.Field(2).(*array.Float32Builder).Append(float32(i) + 0.5)
		}
		b.Field(3).(*array.StringBuilder).Append(title)
		b.Field(5).(*array.Int32Builder).Append(int32(i))
	}
	vb := b.Field(4).(*array.FixedSizeListBuilder)
	for _, vector := range vectors {
		vb.Append(true)
		vb.ValueBuilder().(*array.Float32Builder).AppendValues(vector, nil)
	}
	return b.NewRecord()
}

func TestReadFields(t *testing.T) {
	schema := testSchema()
	schema.Fields[0].AutoID = true
	schema.Fields = append(schema.Fields,
		&schemapb.FieldSchema{FieldID: 105, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
		&schemapb.FieldSchema{FieldID: 106, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
	)
	fields, err := readFields(schema)
	require.NoError(t, err)
	names := make([]string, 0, len(fields))
	for _, f := range fields {
		names = append(names, f.GetName())
	}
	// Auto-ID primary key, dynamic field and function output are not read.
	assert.Equal(t, []string{"flag", "score", "title", "vec"}, names)

	_, err = readFields(nil)
	assert.Error(t, err)

	unsupported := testSchema()
	unsupported.Fields = append(unsupported.Fields,
		&schemapb.FieldSchema{FieldID: 107, Name: "meta", DataType: schemapb.DataType_JSON})
	_, err = readFields(unsupported)
	assert.ErrorIs(t, err, merr.ErrImportFailed)

	withStruct := testSchema()
	withStruct.StructArrayFields = []*schemapb.StructArrayFieldSchema{{FieldID: 200, Name: "s"}}
	_, err = readFields(withStruct)
	assert.ErrorIs(t, err, merr.ErrImportFailed)
}

func TestAppendRecord(t *testing.T) {
	schema := testSchema()
	fields, err := readFields(schema)
	require.NoError(t, err)

	vectors := [][]float32{{1, 2, 3, 4}, {5, 6, 7, 8}, {9, 10, 11, 12}}
	rec := buildRecord(t, []string{"a", "bb", "ccc"}, vectors, []bool{false, true, false})
	defer rec.Release()

	insertData, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
	require.NoError(t, err)
	require.NoError(t, appendRecord(insertData, fields, rec))

	assert.Equal(t, []int64{0, 1, 2}, insertData.Data[100].GetDataRows())
	assert.Equal(t, []bool{true, false, true}, insertData.Data[101].GetDataRows())
	assert.Equal(t, []float32{0.5, 0, 2.5}, insertData.Data[102].GetDataRows())
	assert.Equal(t, []bool{true, false, true}, insertData.Data[102].(*storage.FloatFieldData).ValidData)
	assert.Equal(t, []string{"a", "bb", "ccc"}, insertData.Data[103].GetDataRows())
	assert.Equal(t, []float32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}, insertData.Data[104].GetDataRows())
	assert.Equal(t, 3, insertData.Data[104].RowNum())
}

func TestAppendRecordCopiesValues(t *testing.T) {
	schema := testSchema()
	fields, err := readFields(schema)
	require.NoError(t, err)

	rec := buildRecord(t, []string{"abc"}, [][]float32{{1, 2, 3, 4}}, nil)
	insertData, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
	require.NoError(t, err)
	require.NoError(t, appendRecord(insertData, fields, rec))

	// Overwrite the Arrow buffers, as reusing the memory after release would.
	title := rec.Column(3).(*array.String)
	for _, buf := range title.Data().Buffers() {
		if buf != nil && strings.Contains(string(buf.Bytes()), "abc") {
			copy(buf.Bytes(), "xyz")
		}
	}
	floats := rec.Column(4).(*array.FixedSizeList).ListValues().(*array.Float32).Float32Values()
	for i := range floats {
		floats[i] = -1
	}
	rec.Release()

	assert.Equal(t, []string{"abc"}, insertData.Data[103].GetDataRows())
	assert.Equal(t, []float32{1, 2, 3, 4}, insertData.Data[104].GetDataRows())
}

func TestAppendRecordErrors(t *testing.T) {
	schema := testSchema()
	fields, err := readFields(schema)
	require.NoError(t, err)

	appendTo := func(rec arrow.Record) error {
		defer rec.Release()
		insertData, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
		require.NoError(t, err)
		return appendRecord(insertData, fields, rec)
	}

	// VarChar longer than max_length.
	err = appendTo(buildRecord(t, []string{"too long title"}, [][]float32{{1, 2, 3, 4}}, nil))
	assert.Error(t, err)

	// Wrong vector dim.
	mem := memory.NewGoAllocator()
	wrongDim := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "flag", Type: arrow.FixedWidthTypes.Boolean},
		{Name: "score", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "title", Type: arrow.BinaryTypes.String},
		{Name: "vec", Type: arrow.FixedSizeListOf(3, arrow.PrimitiveTypes.Float32)},
	}, nil)
	b := array.NewRecordBuilder(mem, wrongDim)
	b.Field(0).(*array.Int64Builder).Append(1)
	b.Field(1).(*array.BooleanBuilder).Append(true)
	b.Field(2).(*array.Float32Builder).Append(1)
	b.Field(3).(*array.StringBuilder).Append("a")
	vb := b.Field(4).(*array.FixedSizeListBuilder)
	vb.Append(true)
	vb.ValueBuilder().(*array.Float32Builder).AppendValues([]float32{1, 2, 3}, nil)
	rec := b.NewRecord()
	b.Release()
	assert.ErrorIs(t, appendTo(rec), merr.ErrImportFailed)

	// Wrong column type and null in a non-nullable field.
	badTypes := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	b = array.NewRecordBuilder(mem, badTypes)
	b.Field(0).(*array.Int32Builder).Append(1)
	rec = b.NewRecord()
	b.Release()
	insertData, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
	require.NoError(t, err)
	err = appendColumn(insertData.Data[100], schema.Fields[0], rec.Column(0))
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	rec.Release()

	nulls := arrow.NewSchema([]arrow.Field{{Name: "flag", Type: arrow.FixedWidthTypes.Boolean, Nullable: true}}, nil)
	b = array.NewRecordBuilder(mem, nulls)
	b.Field(0).(*array.BooleanBuilder).AppendNull()
	rec = b.NewRecord()
	b.Release()
	err = appendColumn(insertData.Data[101], schema.Fields[1], rec.Column(0))
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	rec.Release()

	// A missing column.
	missing := arrow.NewSchema([]arrow.Field{{Name: "other", Type: arrow.PrimitiveTypes.Int64}}, nil)
	b = array.NewRecordBuilder(mem, missing)
	b.Field(0).(*array.Int64Builder).Append(1)
	assert.ErrorIs(t, appendTo(b.NewRecord()), merr.ErrImportFailed)
	b.Release()
}

func TestAppendColumnRejectsInvalidValues(t *testing.T) {
	schema := testSchema()
	insertData, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
	require.NoError(t, err)
	mem := memory.NewGoAllocator()

	// NaN and infinity are rejected in float scalars and in vectors.
	fb := array.NewFloat32Builder(mem)
	fb.AppendValues([]float32{1, float32(math.NaN())}, nil)
	floats := fb.NewArray()
	fb.Release()
	defer floats.Release()
	assert.ErrorIs(t, appendColumn(insertData.Data[102], schema.Fields[2], floats), merr.ErrParameterInvalid)

	vb := array.NewFixedSizeListBuilder(mem, testDim, arrow.PrimitiveTypes.Float32)
	vb.Append(true)
	vb.ValueBuilder().(*array.Float32Builder).AppendValues([]float32{1, 2, float32(math.Inf(1)), 4}, nil)
	vectors := vb.NewArray()
	vb.Release()
	defer vectors.Release()
	assert.ErrorIs(t, appendColumn(insertData.Data[104], schema.Fields[4], vectors), merr.ErrParameterInvalid)

	// A String field is checked against max_length like a VarChar field.
	stringField := &schemapb.FieldSchema{
		FieldID: 105, Name: "note", DataType: schemapb.DataType_String,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "3"}},
	}
	sb := array.NewStringBuilder(mem)
	sb.Append("too long")
	strs := sb.NewArray()
	sb.Release()
	defer strs.Release()
	assert.ErrorIs(t, appendColumn(insertData.Data[103], stringField, strs), merr.ErrParameterInvalid)
}

func TestReaderWithoutFragments(t *testing.T) {
	r := &reader{ctx: context.Background()}
	data, err := r.Read()
	assert.Nil(t, data)
	assert.ErrorIs(t, err, io.EOF)
	r.Close() // no inner reader: must not panic
}

func TestExploreDirForChunkManager(t *testing.T) {
	local := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	dir := exploreDirForChunkManager(local, "id")
	assert.True(t, strings.HasPrefix(dir, local.RootPath()))
	assert.True(t, strings.HasSuffix(dir, common.ExploreTempRootPath+"/lance_import/id"))
}

func TestNewReaderRejectsUnsupportedSchema(t *testing.T) {
	schema := testSchema()
	schema.Fields = append(schema.Fields,
		&schemapb.FieldSchema{FieldID: 107, Name: "meta", DataType: schemapb.DataType_JSON})
	r, err := NewReader(context.Background(), nil, schema, "data/ds.lance/", 1, 1024, nil)
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	assert.Nil(t, r)
}
