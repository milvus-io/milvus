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
	"encoding/json"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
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
	r, err := NewReader(context.Background(), nil, schema, "data/ds.lance/", 1, 1024, nil, nil)
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	assert.Nil(t, r)
}

// TestAppendColumnBulk covers the column-at-a-time append: sliced arrays (a
// non-zero Arrow offset), null slots holding garbage, large_utf8, list<float32>
// and nullable vectors, which store only their valid rows.
func TestAppendColumnBulk(t *testing.T) {
	mem := memory.NewGoAllocator()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "n32", DataType: schemapb.DataType_Int32, Nullable: true},
		{
			FieldID: 102, Name: "title", DataType: schemapb.DataType_VarChar, Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "8"}},
		},
		{
			FieldID: 103, Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
		},
		{
			FieldID: 104, Name: "listvec", DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
		},
	}}
	insertData, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
	require.NoError(t, err)

	// Int64, sliced to rows [1, 3).
	ib := array.NewInt64Builder(mem)
	ib.AppendValues([]int64{10, 11, 12, 13}, nil)
	ids := ib.NewInt64Array()
	defer ids.Release()
	idSlice := array.NewSlice(ids, 1, 3)
	defer idSlice.Release()
	require.NoError(t, appendColumn(insertData.Data[100], schema.Fields[0], idSlice))
	assert.Equal(t, []int64{11, 12}, insertData.Data[100].GetDataRows())

	// Nullable Int32 whose null slot holds 99 in the Arrow buffer.
	nb := array.NewInt32Builder(mem)
	nb.AppendValues([]int32{1, 99, 3}, []bool{true, false, true})
	n32 := nb.NewInt32Array()
	defer n32.Release()
	require.NoError(t, appendColumn(insertData.Data[101], schema.Fields[1], n32))
	assert.Equal(t, []int32{1, 0, 3}, insertData.Data[101].GetDataRows())
	assert.Equal(t, []bool{true, false, true}, insertData.Data[101].(*storage.Int32FieldData).ValidData)
	assert.Equal(t, []int32{1, 99, 3}, n32.Int32Values(), "the Arrow buffer must not be written")

	// Sliced large_utf8 with a null row.
	sb := array.NewLargeStringBuilder(mem)
	sb.AppendValues([]string{"skip", "ab", "", "cde"}, []bool{true, true, false, true})
	strs := sb.NewLargeStringArray()
	defer strs.Release()
	strSlice := array.NewSlice(strs, 1, 4)
	defer strSlice.Release()
	require.NoError(t, appendColumn(insertData.Data[102], schema.Fields[2], strSlice))
	assert.Equal(t, []string{"ab", "", "cde"}, insertData.Data[102].GetDataRows())
	assert.Equal(t, []bool{true, false, true}, insertData.Data[102].(*storage.StringFieldData).ValidData)

	// Nullable fixed_size_list vector with a null row: only valid rows are stored.
	vb := array.NewFixedSizeListBuilder(mem, 2, arrow.PrimitiveTypes.Float32)
	vvb := vb.ValueBuilder().(*array.Float32Builder)
	vb.Append(true)
	vvb.AppendValues([]float32{1, 2}, nil)
	vb.AppendNull()
	vb.Append(true)
	vvb.AppendValues([]float32{5, 6}, nil)
	vecs := vb.NewArray()
	defer vecs.Release()
	require.NoError(t, appendColumn(insertData.Data[103], schema.Fields[3], vecs))
	vecData := insertData.Data[103].(*storage.FloatVectorFieldData)
	assert.Equal(t, []float32{1, 2, 5, 6}, vecData.Data)
	assert.Equal(t, []bool{true, false, true}, vecData.ValidData)
	assert.Equal(t, 3, vecData.RowNum())

	// list<float32>, sliced to rows [1, 3), appended as one range.
	lb := array.NewListBuilder(mem, arrow.PrimitiveTypes.Float32)
	lvb := lb.ValueBuilder().(*array.Float32Builder)
	for _, v := range [][]float32{{0, 0}, {1, 2}, {3, 4}} {
		lb.Append(true)
		lvb.AppendValues(v, nil)
	}
	lists := lb.NewArray()
	defer lists.Release()
	listSlice := array.NewSlice(lists, 1, 3)
	defer listSlice.Release()
	require.NoError(t, appendColumn(insertData.Data[104], schema.Fields[4], listSlice))
	assert.Equal(t, []float32{1, 2, 3, 4}, insertData.Data[104].GetDataRows())

	// A null in a field that is not nullable is still rejected.
	nn := array.NewInt64Builder(mem)
	nn.AppendNull()
	nulls := nn.NewInt64Array()
	defer nulls.Release()
	assert.ErrorIs(t, appendColumn(insertData.Data[100], schema.Fields[0], nulls), merr.ErrImportFailed)
}

// TestAppendColumnDefaultValue checks that a null row of a field with a default
// value stores the default and is valid, as the insert path and the parquet
// reader store it, for both nullable fields and fields that are not nullable.
func TestAppendColumnDefaultValue(t *testing.T) {
	mem := memory.NewGoAllocator()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		{
			FieldID: 101, Name: "n64", DataType: schemapb.DataType_Int64, Nullable: true,
			DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 7}},
		},
		{
			FieldID: 102, Name: "i32", DataType: schemapb.DataType_Int32,
			DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 5}},
		},
		{
			FieldID: 103, Name: "flag", DataType: schemapb.DataType_Bool,
			DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_BoolData{BoolData: true}},
		},
		{
			FieldID: 104, Name: "title", DataType: schemapb.DataType_VarChar, Nullable: true,
			TypeParams:   []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "8"}},
			DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "dflt"}},
		},
		{
			FieldID: 105, Name: "score", DataType: schemapb.DataType_Double, Nullable: true,
			DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_DoubleData{DoubleData: 1.5}},
		},
	}}
	insertData, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
	require.NoError(t, err)

	b64 := array.NewInt64Builder(mem)
	b64.AppendValues([]int64{1, 99, 3}, []bool{true, false, true})
	n64 := b64.NewInt64Array()
	defer n64.Release()
	require.NoError(t, appendColumn(insertData.Data[101], schema.Fields[1], n64))
	assert.Equal(t, []int64{1, 7, 3}, insertData.Data[101].GetDataRows())
	assert.Equal(t, []bool{true, true, true}, insertData.Data[101].(*storage.Int64FieldData).ValidData)

	b32 := array.NewInt32Builder(mem)
	b32.AppendValues([]int32{99, 2}, []bool{false, true})
	i32 := b32.NewInt32Array()
	defer i32.Release()
	require.NoError(t, appendColumn(insertData.Data[102], schema.Fields[2], i32))
	assert.Equal(t, []int32{5, 2}, insertData.Data[102].GetDataRows())
	assert.Empty(t, insertData.Data[102].(*storage.Int32FieldData).ValidData)

	bb := array.NewBooleanBuilder(mem)
	bb.AppendValues([]bool{false, false}, []bool{true, false})
	flags := bb.NewBooleanArray()
	defer flags.Release()
	require.NoError(t, appendColumn(insertData.Data[103], schema.Fields[3], flags))
	assert.Equal(t, []bool{false, true}, insertData.Data[103].GetDataRows())

	sb := array.NewStringBuilder(mem)
	sb.AppendValues([]string{"a", ""}, []bool{true, false})
	titles := sb.NewStringArray()
	defer titles.Release()
	require.NoError(t, appendColumn(insertData.Data[104], schema.Fields[4], titles))
	assert.Equal(t, []string{"a", "dflt"}, insertData.Data[104].GetDataRows())
	assert.Equal(t, []bool{true, true}, insertData.Data[104].(*storage.StringFieldData).ValidData)

	bf := array.NewFloat64Builder(mem)
	bf.AppendValues([]float64{math.NaN(), 2}, []bool{false, true})
	scores := bf.NewFloat64Array()
	defer scores.Release()
	// The NaN sits in a null slot, so it is neither validated nor stored.
	require.NoError(t, appendColumn(insertData.Data[105], schema.Fields[5], scores))
	assert.Equal(t, []float64{1.5, 2}, insertData.Data[105].GetDataRows())
}

// TestReaderSizeSamplesFirstBatch checks that Size estimates the pinned version
// from its row count and the first batch, and that Read then returns that
// batch instead of losing it.
func TestReaderSizeSamplesFirstBatch(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
	}}
	batch, err := storage.NewInsertDataBuilder(schema).Build()
	require.NoError(t, err)
	require.NoError(t, batch.Data[100].AppendRows([]int64{1, 2}, nil))

	r := &reader{ctx: context.Background(), totalRows: 10, pending: batch, fileSize: atomic.NewInt64(0)}
	size, err := r.Size()
	require.NoError(t, err)
	assert.Equal(t, int64(math.Ceil(float64(batch.GetMemorySize())/2*10)), size)
	assert.Equal(t, int64(10), r.NumRows())

	data, err := r.Read()
	require.NoError(t, err)
	assert.Same(t, batch, data)
	_, err = r.Read()
	assert.ErrorIs(t, err, io.EOF)

	empty := &reader{ctx: context.Background(), fileSize: atomic.NewInt64(0)}
	size, err = empty.Size()
	require.NoError(t, err)
	assert.Zero(t, size)
}

func TestExternalSpecContext(t *testing.T) {
	extfs, err := externalSpecContext(nil, "ds.lance", 3)
	require.NoError(t, err)
	assert.Empty(t, extfs.Source, "no external source: read through Milvus's storage")

	source := &ExternalSource{
		Endpoint: "minio.example.com:9000", Bucket: "lake", AccessKeyID: "ak", SecretAccessKey: "sk",
		Region: "us-west-2",
	}
	extfs, err = externalSpecContext(source, "/data/ds.lance", 3)
	require.NoError(t, err)
	assert.Equal(t, "minio://minio.example.com:9000/lake/data/ds.lance", extfs.Source, "plain HTTP uses the minio scheme")
	var spec struct {
		Format     string            `json:"format"`
		SnapshotID uint64            `json:"snapshot_id"`
		Extfs      map[string]string `json:"extfs"`
	}
	require.NoError(t, json.Unmarshal([]byte(extfs.Spec), &spec))
	assert.Equal(t, "lance-table", spec.Format)
	assert.Equal(t, uint64(3), spec.SnapshotID)
	assert.Equal(t, map[string]string{
		"cloud_provider": "minio", "access_key_id": "ak", "access_key_value": "sk",
		"use_ssl": "false", "use_virtual_host": "false", "region": "us-west-2",
	}, spec.Extfs)
	_, err = specutil.NormalizeExternalSpec(extfs.Spec)
	require.NoError(t, err, "the spec must pass external spec validation")

	source.UseSSL = true
	extfs, err = externalSpecContext(source, "ds.lance", 3)
	require.NoError(t, err)
	assert.Equal(t, "s3://minio.example.com:9000/lake/ds.lance", extfs.Source, "HTTPS uses the s3 scheme")

	_, err = externalSpecContext(&ExternalSource{Bucket: "lake"}, "ds.lance", 3)
	assert.Error(t, err)
}
