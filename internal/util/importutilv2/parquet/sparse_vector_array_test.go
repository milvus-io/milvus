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
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func sparseVectorArrayTestField(nullable bool) *schemapb.FieldSchema {
	return &schemapb.FieldSchema{
		FieldID:     203,
		Name:        "struct_array[sparse]",
		DataType:    schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_SparseFloatVector,
		Nullable:    nullable,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.MaxCapacityKey, Value: "8"},
		},
	}
}

func sparseStructArrowType() arrow.DataType {
	return arrow.StructOf(
		arrow.Field{Name: sparseVectorIndice, Type: arrow.ListOf(arrow.PrimitiveTypes.Uint32)},
		arrow.Field{Name: sparseVectorValues, Type: arrow.ListOf(arrow.PrimitiveTypes.Float32)},
	)
}

type sparseTestVector struct {
	indices []uint32
	values  []float32
	json    string
}

// sparseTestRows is the data shared by the round-trip tests. A nil entry is a
// null row; an empty slice is a row with no sparse vectors.
var sparseTestRows = [][]sparseTestVector{
	{
		{indices: []uint32{7, 2}, values: []float32{0.5, 0.25}, json: `{"indices": [7, 2], "values": [0.5, 0.25]}`},
		{indices: []uint32{10}, values: []float32{1.5}, json: `{"10": 1.5}`},
	},
	nil,
	{
		{indices: []uint32{}, values: []float32{}, json: `{}`},
	},
	{},
}

// writeSparseVectorArrayParquet writes a single list<struct<sparse: elemType>>
// column holding sparseTestRows and returns the file path.
func writeSparseVectorArrayParquet(t *testing.T, elemType arrow.DataType, appendVector func(b array.Builder, v sparseTestVector)) string {
	mem := memory.NewGoAllocator()
	structType := arrow.StructOf(arrow.Field{Name: "sparse", Type: elemType, Nullable: true})
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "struct_array", Type: arrow.ListOf(structType), Nullable: true},
	}, nil)

	listBuilder := array.NewListBuilder(mem, structType)
	defer listBuilder.Release()
	structBuilder := listBuilder.ValueBuilder().(*array.StructBuilder)
	for _, row := range sparseTestRows {
		if row == nil {
			listBuilder.AppendNull()
			continue
		}
		listBuilder.Append(true)
		for _, v := range row {
			structBuilder.Append(true)
			appendVector(structBuilder.FieldBuilder(0), v)
		}
	}
	column := listBuilder.NewArray()
	defer column.Release()

	record := array.NewRecord(schema, []arrow.Array{column}, int64(len(sparseTestRows)))
	defer record.Release()

	filePath := filepath.Join(t.TempDir(), "sparse_vector_array.parquet")
	wf, err := os.Create(filePath)
	require.NoError(t, err)
	fw, err := pqarrow.NewFileWriter(schema, wf, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, fw.Write(record))
	require.NoError(t, fw.Close())
	return filePath
}

func readSparseVectorArrayParquet(t *testing.T, filePath string) ([]*schemapb.VectorField, []bool) {
	ctx := context.Background()
	pf, err := file.OpenParquetFile(filePath, false)
	require.NoError(t, err)
	defer pf.Close()
	fileReader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 16}, memory.DefaultAllocator)
	require.NoError(t, err)

	field := sparseVectorArrayTestField(true)

	// The file's sub-field type must pass the import schema check.
	subFieldType := fileReader.Manifest.Fields[0].Field.Type.(*arrow.ListType).Elem().(*arrow.StructType).Field(0).Type
	expected, err := convertElementTypeOfVectorArrayToArrowType(field)
	require.NoError(t, err)
	require.True(t, isArrowDataTypeConvertible(subFieldType, expected, field, false))

	reader, err := NewStructFieldReader(ctx, fileReader, 0, 0, "struct_array", field)
	require.NoError(t, err)

	data, validData, err := reader.Next(int64(len(sparseTestRows)))
	require.NoError(t, err)
	return data.([]*schemapb.VectorField), validData.([]bool)
}

func assertSparseTestRows(t *testing.T, rows []*schemapb.VectorField, validData []bool) {
	require.Len(t, rows, len(sparseTestRows))
	require.Equal(t, []bool{true, false, true, true}, validData)

	// Row 0: indices are sorted on read; Dim is the largest index plus one.
	require.Equal(t, int64(11), rows[0].GetDim())
	require.Equal(t, int64(11), rows[0].GetSparseFloatVector().GetDim())
	require.Equal(t, [][]byte{
		typeutil.CreateSparseFloatRow([]uint32{2, 7}, []float32{0.25, 0.5}),
		typeutil.CreateSparseFloatRow([]uint32{10}, []float32{1.5}),
	}, rows[0].GetSparseFloatVector().GetContents())

	// Row 1: null row becomes an empty sparse placeholder.
	require.NotNil(t, rows[1].GetSparseFloatVector())
	require.Empty(t, rows[1].GetSparseFloatVector().GetContents())

	// Row 2: one empty sparse vector.
	require.Equal(t, int64(0), rows[2].GetDim())
	require.Equal(t, [][]byte{typeutil.CreateSparseFloatRow(nil, nil)}, rows[2].GetSparseFloatVector().GetContents())

	// Row 3: no sparse vectors.
	require.NotNil(t, rows[3].GetSparseFloatVector())
	require.Empty(t, rows[3].GetSparseFloatVector().GetContents())
}

func TestStructFieldReader_SparseArrayOfVector_StructFormat(t *testing.T) {
	filePath := writeSparseVectorArrayParquet(t, sparseStructArrowType(), func(b array.Builder, v sparseTestVector) {
		sb := b.(*array.StructBuilder)
		sb.Append(true)
		indices := sb.FieldBuilder(0).(*array.ListBuilder)
		indices.Append(true)
		indices.ValueBuilder().(*array.Uint32Builder).AppendValues(v.indices, nil)
		values := sb.FieldBuilder(1).(*array.ListBuilder)
		values.Append(true)
		values.ValueBuilder().(*array.Float32Builder).AppendValues(v.values, nil)
	})

	rows, validData := readSparseVectorArrayParquet(t, filePath)
	assertSparseTestRows(t, rows, validData)
}

func TestStructFieldReader_SparseArrayOfVector_JSONStringFormat(t *testing.T) {
	filePath := writeSparseVectorArrayParquet(t, arrow.BinaryTypes.String, func(b array.Builder, v sparseTestVector) {
		b.(*array.StringBuilder).Append(v.json)
	})

	rows, validData := readSparseVectorArrayParquet(t, filePath)
	assertSparseTestRows(t, rows, validData)
}

func TestStructFieldReader_SparseArrayOfVector_NullRowNotNullable(t *testing.T) {
	mem := memory.NewGoAllocator()
	structType := arrow.StructOf(arrow.Field{Name: "sparse", Type: arrow.BinaryTypes.String, Nullable: true})
	listBuilder := array.NewListBuilder(mem, structType)
	defer listBuilder.Release()
	listBuilder.AppendNull()
	arr := listBuilder.NewArray()
	defer arr.Release()
	chunked := arrow.NewChunked(arr.DataType(), []arrow.Array{arr})
	defer chunked.Release()

	reader := &StructFieldReader{field: sparseVectorArrayTestField(false), fieldIndex: 0}
	_, _, err := reader.readArrayOfVectorField(chunked)
	require.Error(t, err)
	require.True(t, errors.Is(err, merr.ErrImportFailed))
}

func TestBuildSparseVectorArrayField_Errors(t *testing.T) {
	field := sparseVectorArrayTestField(false)
	mem := memory.NewGoAllocator()

	t.Run("null sparse vector element", func(t *testing.T) {
		b := array.NewStringBuilder(mem)
		defer b.Release()
		b.Append(`{"1": 0.5}`)
		b.AppendNull()
		arr := b.NewArray()
		defer arr.Release()

		_, err := buildSparseVectorArrayField(field, arr, 0, 2)
		require.Error(t, err)
		require.True(t, errors.Is(err, merr.ErrImportFailed))
		require.Contains(t, err.Error(), "not allowed to be null")
	})

	t.Run("null sparse vector element in element-nullable field", func(t *testing.T) {
		nullableField := sparseVectorArrayTestField(false)
		nullableField.ElementNullable = true

		b := array.NewStringBuilder(mem)
		defer b.Release()
		b.Append(`{"1": 0.5}`)
		b.AppendNull()
		b.Append(`{"4": 2}`)
		arr := b.NewArray()
		defer arr.Release()

		row, err := buildSparseVectorArrayField(nullableField, arr, 0, 3)
		require.NoError(t, err)
		// The payload holds only the non-null vectors; valid_data covers every element.
		require.Equal(t, [][]byte{
			typeutil.CreateSparseFloatRow([]uint32{1}, []float32{0.5}),
			typeutil.CreateSparseFloatRow([]uint32{4}, []float32{2}),
		}, row.GetSparseFloatVector().GetContents())
		require.Equal(t, []bool{true, false, true}, typeutil.GetVectorArrayElementValidData(row))
		require.Equal(t, int64(5), row.GetDim())
	})

	t.Run("invalid JSON string", func(t *testing.T) {
		b := array.NewStringBuilder(mem)
		defer b.Release()
		b.Append(`not a json`)
		arr := b.NewArray()
		defer arr.Release()

		_, err := buildSparseVectorArrayField(field, arr, 0, 1)
		require.Error(t, err)
		require.True(t, errors.Is(err, merr.ErrImportFailed))
	})

	t.Run("indices and values length mismatch", func(t *testing.T) {
		b := array.NewStructBuilder(mem, sparseStructArrowType().(*arrow.StructType))
		defer b.Release()
		b.Append(true)
		indices := b.FieldBuilder(0).(*array.ListBuilder)
		indices.Append(true)
		indices.ValueBuilder().(*array.Uint32Builder).AppendValues([]uint32{1, 2}, nil)
		values := b.FieldBuilder(1).(*array.ListBuilder)
		values.Append(true)
		values.ValueBuilder().(*array.Float32Builder).AppendValues([]float32{0.5}, nil)
		arr := b.NewArray()
		defer arr.Release()

		_, err := buildSparseVectorArrayField(field, arr, 0, 1)
		require.Error(t, err)
		require.True(t, errors.Is(err, merr.ErrImportFailed))
	})

	t.Run("list of primitives is not a sparse layout", func(t *testing.T) {
		b := array.NewListBuilder(mem, arrow.PrimitiveTypes.Float32)
		defer b.Release()
		b.Append(true)
		b.ValueBuilder().(*array.Float32Builder).AppendValues([]float32{1, 2}, nil)
		arr := b.NewArray().(*array.List)
		defer arr.Release()

		_, err := buildVectorArrayFieldFromList(field, 0, arr, 0, 1)
		require.Error(t, err)
		require.True(t, errors.Is(err, merr.ErrImportFailed))
		require.Contains(t, err.Error(), "list")
	})
}

func TestSparseVectorArraySchema(t *testing.T) {
	field := sparseVectorArrayTestField(false)

	elemType, err := convertElementTypeOfVectorArrayToArrowType(field)
	require.NoError(t, err)
	require.Equal(t, arrow.STRING, elemType.ID())

	// Both layouts accepted for a SparseFloatVector field are accepted here.
	require.True(t, isArrowDataTypeConvertible(arrow.BinaryTypes.String, elemType, field, false))
	require.True(t, isArrowDataTypeConvertible(sparseStructArrowType(), elemType, field, false))

	// A struct without 'values', or a list of primitives, is rejected.
	missingValues := arrow.StructOf(arrow.Field{Name: sparseVectorIndice, Type: arrow.ListOf(arrow.PrimitiveTypes.Uint32)})
	require.False(t, isArrowDataTypeConvertible(missingValues, elemType, field, false))
	require.False(t, isArrowDataTypeConvertible(arrow.ListOf(arrow.PrimitiveTypes.Float32), elemType, field, false))

	// A struct is still rejected for a dense ArrayOfVector field.
	denseField := &schemapb.FieldSchema{
		Name:        "struct_array[dense]",
		DataType:    schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_FloatVector,
	}
	require.False(t, isArrowDataTypeConvertible(sparseStructArrowType(), arrow.ListOf(arrow.PrimitiveTypes.Float32), denseField, false))

	// Sparse vectors have no fixed byte width.
	_, err = vectorArrayBytesPerVector(schemapb.DataType_SparseFloatVector, 0)
	require.Error(t, err)

	empty := emptyVectorArrayRow(0, schemapb.DataType_SparseFloatVector)
	require.NotNil(t, empty.GetSparseFloatVector())
	require.Empty(t, empty.GetSparseFloatVector().GetContents())
}
