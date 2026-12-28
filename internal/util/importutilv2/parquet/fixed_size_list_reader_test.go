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
	"encoding/base64"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/bitutil"
	"github.com/apache/arrow/go/v17/arrow/flight"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
)

const (
	fixedSizeListPKFieldID   = int64(100)
	fixedSizeListDataFieldID = int64(101)
)

var fixedSizeListTestEncodings = []struct {
	name      string
	canonical bool
}{
	{name: "pqarrow_fixed_size_list", canonical: false},
	{name: "canonical_zero_element_null", canonical: true},
}

type fixedSizeInt32Row struct {
	valid  bool
	values []*int32
}

type fixedSizeStringRow struct {
	valid  bool
	values []*string
}

type fixedSizeFloat32Row struct {
	valid  bool
	values []*float32
}

func TestImportFixedSizeList_Int32Array(t *testing.T) {
	schema := fixedSizeListArraySchema(schemapb.DataType_Int32, 3, false)
	rows := []fixedSizeInt32Row{
		{valid: true, values: int32Ptrs(1, 2, 3)},
		{valid: true, values: int32Ptrs(4, 5, 6)},
	}

	insertData := readFixedSizeListParquet(t, schema, fixedSizeInt32ListArray(t, 3, rows))

	require.Equal(t, 2, insertData.Data[fixedSizeListDataFieldID].RowNum())
	require.EqualValues(t, []int32{1, 2, 3}, insertData.Data[fixedSizeListDataFieldID].GetRow(0).(*schemapb.ScalarField).GetIntData().GetData())
	require.EqualValues(t, []int32{4, 5, 6}, insertData.Data[fixedSizeListDataFieldID].GetRow(1).(*schemapb.ScalarField).GetIntData().GetData())
}

func TestImportFixedSizeList_StringArray(t *testing.T) {
	schema := fixedSizeListArraySchema(schemapb.DataType_VarChar, 3, false)
	rows := []fixedSizeStringRow{
		{valid: true, values: stringPtrs("red", "green", "blue")},
		{valid: true, values: stringPtrs("cyan", "magenta", "yellow")},
	}

	insertData := readFixedSizeListParquet(t, schema, fixedSizeStringListArray(t, 3, rows))

	require.Equal(t, 2, insertData.Data[fixedSizeListDataFieldID].RowNum())
	require.EqualValues(t, []string{"red", "green", "blue"}, insertData.Data[fixedSizeListDataFieldID].GetRow(0).(*schemapb.ScalarField).GetStringData().GetData())
	require.EqualValues(t, []string{"cyan", "magenta", "yellow"}, insertData.Data[fixedSizeListDataFieldID].GetRow(1).(*schemapb.ScalarField).GetStringData().GetData())
}

func TestImportFixedSizeList_FloatVector(t *testing.T) {
	schema := fixedSizeListFloatVectorSchema(4, false)
	rows := []fixedSizeFloat32Row{
		{valid: true, values: float32Ptrs(1, 2, 3, 4)},
		{valid: true, values: float32Ptrs(5, 6, 7, 8)},
	}

	insertData := readFixedSizeListParquet(t, schema, fixedSizeFloat32ListArray(t, 4, rows))

	require.Equal(t, 2, insertData.Data[fixedSizeListDataFieldID].RowNum())
	require.EqualValues(t, []float32{1, 2, 3, 4}, insertData.Data[fixedSizeListDataFieldID].GetRow(0))
	require.EqualValues(t, []float32{5, 6, 7, 8}, insertData.Data[fixedSizeListDataFieldID].GetRow(1))
}

func TestImportFixedSizeList_FloatVectorRejectsNonFiniteValues(t *testing.T) {
	tests := []struct {
		name  string
		value float32
	}{
		{name: "nan", value: float32(math.NaN())},
		{name: "positive infinity", value: float32(math.Inf(1))},
		{name: "negative infinity", value: float32(math.Inf(-1))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := fixedSizeListFloatVectorSchema(4, false)
			rows := []fixedSizeFloat32Row{
				{valid: true, values: float32Ptrs(1, 2, tt.value, 4)},
			}

			_, err := tryReadFixedSizeListParquet(t, schema, fixedSizeFloat32ListArray(t, 4, rows))
			require.Error(t, err)
			require.Contains(t, err.Error(), "not a number or infinity")
		})
	}
}

func TestImportFixedSizeList_NullableFloatVector(t *testing.T) {
	tests := []struct {
		name                string
		rows                []fixedSizeFloat32Row
		supportsDirectWrite bool
	}{
		{
			name: "trailing null",
			rows: []fixedSizeFloat32Row{
				{valid: true, values: float32Ptrs(1, 2, 3, 4)},
				{valid: true, values: float32Ptrs(5, 6, 7, 8)},
				{valid: false},
			},
			supportsDirectWrite: true,
		},
		{
			name: "first row null",
			rows: []fixedSizeFloat32Row{
				{valid: false},
				{valid: true, values: float32Ptrs(1, 2, 3, 4)},
				{valid: true, values: float32Ptrs(5, 6, 7, 8)},
			},
			supportsDirectWrite: true,
		},
		{
			name: "middle row null",
			rows: []fixedSizeFloat32Row{
				{valid: true, values: float32Ptrs(1, 2, 3, 4)},
				{valid: false},
				{valid: true, values: float32Ptrs(5, 6, 7, 8)},
			},
		},
		{
			name: "all null",
			rows: []fixedSizeFloat32Row{
				{valid: false},
				{valid: false},
				{valid: false},
			},
			supportsDirectWrite: true,
		},
		{
			name: "mixed nulls",
			rows: []fixedSizeFloat32Row{
				{valid: false},
				{valid: true, values: float32Ptrs(1, 2, 3, 4)},
				{valid: false},
				{valid: false},
				{valid: true, values: float32Ptrs(5, 6, 7, 8)},
				{valid: false},
			},
		},
	}

	schema := fixedSizeListFloatVectorSchema(4, true)
	for _, enc := range fixedSizeListTestEncodings {
		for _, tt := range tests {
			if !enc.canonical && !tt.supportsDirectWrite {
				// Arrow Go v17's FixedSizeList writer rejects non-contiguous valid
				// ranges ("lists with non-zero length null components are not
				// supported"); those patterns are tested via canonical 0-element
				// null Parquet encoding (matching Arrow >=18 / PyArrow / parquet-rs).
				continue
			}
			t.Run(enc.name+"/"+tt.name, func(t *testing.T) {
				arr := fixedSizeFloat32ListArray(t, 4, tt.rows)
				insertData := readFixedSizeListParquetWithEncoding(t, schema, arr, enc.canonical)

				require.Equal(t, len(tt.rows), insertData.Data[fixedSizeListDataFieldID].RowNum())
				for i, row := range tt.rows {
					got := insertData.Data[fixedSizeListDataFieldID].GetRow(i)
					if !row.valid {
						require.Nil(t, got)
						continue
					}
					expected := make([]float32, len(row.values))
					for j, v := range row.values {
						expected[j] = *v
					}
					require.EqualValues(t, expected, got)
				}
			})
		}
	}
}

func TestImportFixedSizeList_NullableInt32Array(t *testing.T) {
	tests := []struct {
		name                string
		rows                []fixedSizeInt32Row
		supportsDirectWrite bool
	}{
		{
			name: "first row null",
			rows: []fixedSizeInt32Row{
				{valid: false},
				{valid: true, values: int32Ptrs(1, 2, 3)},
				{valid: true, values: int32Ptrs(4, 5, 6)},
			},
			supportsDirectWrite: true,
		},
		{
			name: "middle row null",
			rows: []fixedSizeInt32Row{
				{valid: true, values: int32Ptrs(1, 2, 3)},
				{valid: false},
				{valid: true, values: int32Ptrs(4, 5, 6)},
			},
		},
		{
			name: "all null",
			rows: []fixedSizeInt32Row{
				{valid: false},
				{valid: false},
				{valid: false},
			},
			supportsDirectWrite: true,
		},
		{
			name: "mixed nulls",
			rows: []fixedSizeInt32Row{
				{valid: false},
				{valid: true, values: int32Ptrs(1, 2, 3)},
				{valid: false},
				{valid: true, values: int32Ptrs(4, 5, 6)},
				{valid: false},
			},
		},
	}

	schema := fixedSizeListArraySchema(schemapb.DataType_Int32, 3, true)
	for _, enc := range fixedSizeListTestEncodings {
		for _, tt := range tests {
			if !enc.canonical && !tt.supportsDirectWrite {
				continue
			}
			t.Run(enc.name+"/"+tt.name, func(t *testing.T) {
				arr := fixedSizeInt32ListArray(t, 3, tt.rows)
				insertData := readFixedSizeListParquetWithEncoding(t, schema, arr, enc.canonical)

				require.Equal(t, len(tt.rows), insertData.Data[fixedSizeListDataFieldID].RowNum())
				for i, row := range tt.rows {
					got := insertData.Data[fixedSizeListDataFieldID].GetRow(i)
					if !row.valid {
						require.Nil(t, got)
						continue
					}
					expected := make([]int32, len(row.values))
					for j, v := range row.values {
						expected[j] = *v
					}
					require.EqualValues(t, expected, got.(*schemapb.ScalarField).GetIntData().GetData())
				}
			})
		}
	}
}

func TestImportFixedSizeList_NullableStringArray(t *testing.T) {
	tests := []struct {
		name                string
		rows                []fixedSizeStringRow
		supportsDirectWrite bool
	}{
		{
			name: "first row null",
			rows: []fixedSizeStringRow{
				{valid: false},
				{valid: true, values: stringPtrs("red", "green", "blue")},
				{valid: true, values: stringPtrs("cyan", "magenta", "yellow")},
			},
			supportsDirectWrite: true,
		},
		{
			name: "middle row null",
			rows: []fixedSizeStringRow{
				{valid: true, values: stringPtrs("red", "green", "blue")},
				{valid: false},
				{valid: true, values: stringPtrs("cyan", "magenta", "yellow")},
			},
		},
		{
			name: "all null",
			rows: []fixedSizeStringRow{
				{valid: false},
				{valid: false},
			},
			supportsDirectWrite: true,
		},
		{
			name: "mixed nulls",
			rows: []fixedSizeStringRow{
				{valid: false},
				{valid: true, values: stringPtrs("alpha", "beta", "gamma")},
				{valid: false},
				{valid: true, values: stringPtrs("delta", "epsilon", "zeta")},
				{valid: false},
			},
		},
	}

	schema := fixedSizeListArraySchema(schemapb.DataType_VarChar, 3, true)
	for _, enc := range fixedSizeListTestEncodings {
		for _, tt := range tests {
			if !enc.canonical && !tt.supportsDirectWrite {
				continue
			}
			t.Run(enc.name+"/"+tt.name, func(t *testing.T) {
				arr := fixedSizeStringListArray(t, 3, tt.rows)
				insertData := readFixedSizeListParquetWithEncoding(t, schema, arr, enc.canonical)

				require.Equal(t, len(tt.rows), insertData.Data[fixedSizeListDataFieldID].RowNum())
				for i, row := range tt.rows {
					got := insertData.Data[fixedSizeListDataFieldID].GetRow(i)
					if !row.valid {
						require.Nil(t, got)
						continue
					}
					expected := make([]string, len(row.values))
					for j, v := range row.values {
						expected[j] = *v
					}
					require.EqualValues(t, expected, got.(*schemapb.ScalarField).GetStringData().GetData())
				}
			})
		}
	}
}

func TestImportFixedSizeList_ArrayCapacityExceeded(t *testing.T) {
	schema := fixedSizeListArraySchema(schemapb.DataType_Int32, 2, false)
	rows := []fixedSizeInt32Row{{valid: true, values: int32Ptrs(1, 2, 3)}}

	_, err := tryReadFixedSizeListParquet(t, schema, fixedSizeInt32ListArray(t, 3, rows))
	require.Error(t, err)
	require.Contains(t, strings.ReplaceAll(err.Error(), "_", " "), "exceeds max capacity")
}

func TestImportFixedSizeList_VectorDimMismatch(t *testing.T) {
	schema := fixedSizeListFloatVectorSchema(4, false)
	rows := []fixedSizeFloat32Row{{valid: true, values: float32Ptrs(1, 2, 3)}}

	_, err := tryReadFixedSizeListParquet(t, schema, fixedSizeFloat32ListArray(t, 3, rows))
	require.Error(t, err)
	require.Contains(t, err.Error(), "length of vector is not aligned")
}

func TestImportFixedSizeList_NullElementRejected(t *testing.T) {
	schema := fixedSizeListArraySchema(schemapb.DataType_Int32, 3, false)
	rows := []fixedSizeInt32Row{{valid: true, values: []*int32{int32Ptr(1), nil, int32Ptr(3)}}}

	_, err := tryReadFixedSizeListParquet(t, schema, fixedSizeInt32ListArrayWithNullableElements(t, 3, rows))
	require.Error(t, err)
	require.Contains(t, err.Error(), "array element is not allowed to be null")
}

func TestImportFixedSizeList_NullableArrayNullElementRejected(t *testing.T) {
	schema := fixedSizeListArraySchema(schemapb.DataType_Int32, 3, true)
	rows := []fixedSizeInt32Row{{valid: true, values: []*int32{int32Ptr(1), nil, int32Ptr(3)}}}

	_, err := tryReadFixedSizeListParquet(t, schema, fixedSizeInt32ListArrayWithNullableElements(t, 3, rows))
	require.Error(t, err)
	require.Contains(t, err.Error(), "array element is not allowed to be null")
}

func TestImportFixedSizeList_VectorNullElementRejected(t *testing.T) {
	schema := fixedSizeListFloatVectorSchema(4, true)
	rows := []fixedSizeFloat32Row{{valid: true, values: []*float32{float32Ptr(1), nil, float32Ptr(3), float32Ptr(4)}}}

	_, err := tryReadFixedSizeListParquet(t, schema, fixedSizeFloat32ListArrayWithNullableElements(t, 4, rows))
	require.Error(t, err)
	require.Contains(t, err.Error(), "array element is not allowed to be null")
}

func TestImportFixedSizeList_WrongElementTypeRejected(t *testing.T) {
	schema := fixedSizeListArraySchema(schemapb.DataType_Int32, 3, false)
	rows := []fixedSizeStringRow{{valid: true, values: stringPtrs("1", "2", "3")}}

	_, err := tryReadFixedSizeListParquet(t, schema, fixedSizeStringListArray(t, 3, rows))
	require.Error(t, err)
	require.Contains(t, err.Error(), "field 'fsl_array' type mis-match")
	require.Contains(t, err.Error(), "expect arrow type 'list<item: int32")
	require.Contains(t, err.Error(), "get arrow data type 'fixed_size_list<item: utf8")
}

func TestImportFixedSizeList_NonNullableNullRowRejected(t *testing.T) {
	tests := []struct {
		name      string
		rows      []fixedSizeFloat32Row
		canonical bool
	}{
		{
			name: "trailing null",
			rows: []fixedSizeFloat32Row{
				{valid: true, values: float32Ptrs(1, 2, 3, 4)},
				{valid: false},
			},
			canonical: false,
		},
		{
			name: "first row null",
			rows: []fixedSizeFloat32Row{
				{valid: false},
				{valid: true, values: float32Ptrs(1, 2, 3, 4)},
			},
			canonical: false,
		},
		{
			name: "middle row null",
			rows: []fixedSizeFloat32Row{
				{valid: true, values: float32Ptrs(1, 2, 3, 4)},
				{valid: false},
				{valid: true, values: float32Ptrs(5, 6, 7, 8)},
			},
			canonical: true,
		},
	}

	schema := fixedSizeListFloatVectorSchema(4, false)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := tryReadFixedSizeListParquetWithEncoding(t, schema, fixedSizeFloat32ListArray(t, 4, tt.rows), tt.canonical)
			require.Error(t, err)
			require.Contains(t, err.Error(), "the field 'fsl_vector' is not nullable but the file contains null value")
			require.NotContains(t, err.Error(), "array element is not allowed to be null")
		})
	}
}

func TestCanBulkCopyUint8ListValues(t *testing.T) {
	field := fixedSizeListFloat16VectorSchema(4, false).Fields[1]

	list := uint8ListArray(t, [][]byte{
		{1, 2, 3, 4},
		{5, 6, 7, 8},
	}, false)
	defer list.Release()
	listReader, err := newListLikeArray(list, field)
	require.NoError(t, err)
	uint8Reader := listReader.ListValues().(*array.Uint8)
	require.True(t, canBulkCopyUint8ListValues(listReader, uint8Reader))

	listWithNullElement := uint8ListArray(t, [][]byte{
		{1, 2, 3, 4},
		{5, 6, 7, 8},
	}, true)
	defer listWithNullElement.Release()
	listReader, err = newListLikeArray(listWithNullElement, field)
	require.NoError(t, err)
	uint8Reader = listReader.ListValues().(*array.Uint8)
	require.False(t, canBulkCopyUint8ListValues(listReader, uint8Reader))

	fixedSizeList := fixedSizeUint8ListArray(t, 4, [][]byte{
		{1, 2, 3, 4},
		{5, 6, 7, 8},
	})
	defer fixedSizeList.Release()
	listReader, err = newListLikeArray(fixedSizeList, field)
	require.NoError(t, err)
	uint8Reader = listReader.ListValues().(*array.Uint8)
	require.False(t, canBulkCopyUint8ListValues(listReader, uint8Reader))
}

func readFixedSizeListParquet(t *testing.T, schema *schemapb.CollectionSchema, fixedSizeList arrow.Array) *storage.InsertData {
	return readFixedSizeListParquetWithEncoding(t, schema, fixedSizeList, false)
}

func readFixedSizeListParquetWithEncoding(t *testing.T, schema *schemapb.CollectionSchema, fixedSizeList arrow.Array, canonicalZeroElementNull bool) *storage.InsertData {
	t.Helper()

	fsl, ok := fixedSizeList.(*array.FixedSizeList)
	require.True(t, ok)
	rowCount := fsl.Len()
	nullCount := fsl.NullN()
	listSize := int(fsl.DataType().(*arrow.FixedSizeListType).Len())

	var filePath string
	if canonicalZeroElementNull {
		filePath = writeCanonicalFixedSizeListParquet(t, schema, fixedSizeList)
	} else {
		filePath = writeFixedSizeListParquet(t, schema, fixedSizeList)
	}
	assertDecodedFixedSizeListChildLength(t, filePath, rowCount, nullCount, listSize)

	insertData, err := readParquetFile(t, schema, filePath)
	require.NoError(t, err)
	return insertData
}

func tryReadFixedSizeListParquet(t *testing.T, schema *schemapb.CollectionSchema, fixedSizeList arrow.Array) (*storage.InsertData, error) {
	return tryReadFixedSizeListParquetWithEncoding(t, schema, fixedSizeList, false)
}

func tryReadFixedSizeListParquetWithEncoding(t *testing.T, schema *schemapb.CollectionSchema, fixedSizeList arrow.Array, canonicalZeroElementNull bool) (*storage.InsertData, error) {
	t.Helper()

	var filePath string
	if canonicalZeroElementNull {
		filePath = writeCanonicalFixedSizeListParquet(t, schema, fixedSizeList)
	} else {
		filePath = writeFixedSizeListParquet(t, schema, fixedSizeList)
	}
	return readParquetFile(t, schema, filePath)
}

func readParquetFile(t *testing.T, schema *schemapb.CollectionSchema, filePath string) (*storage.InsertData, error) {
	t.Helper()

	ctx := context.Background()
	factory := storage.NewChunkManagerFactory("local", objectstorage.RootPath(testOutputPath))
	cm, err := factory.NewPersistentStorageChunkManager(ctx)
	require.NoError(t, err)

	reader, err := NewReader(ctx, cm, schema, filePath, 64*1024*1024)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	return reader.Read()
}

func writeCanonicalFixedSizeListParquet(t *testing.T, schema *schemapb.CollectionSchema, fixedSizeList arrow.Array) string {
	t.Helper()

	fsl, ok := fixedSizeList.(*array.FixedSizeList)
	require.True(t, ok)
	defer fsl.Release()

	f, err := os.CreateTemp(t.TempDir(), "canonical_fixed_size_list_*.parquet")
	require.NoError(t, err)
	defer f.Close()

	rowCount := fsl.Len()
	nullCount := fsl.NullN()
	listSize := int(fsl.DataType().(*arrow.FixedSizeListType).Len())

	pk := int64Array(t, rowCount)
	defer pk.Release()

	fslArrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "pk", Type: arrow.PrimitiveTypes.Int64},
		{
			Name:     schema.Fields[1].GetName(),
			Type:     fsl.DataType(),
			Nullable: true,
		},
	}, nil)

	// Encode the column as a canonical 3-level variable-length List where null
	// FixedSizeList rows emit 0 child values (matching Arrow >=18 / PyArrow /
	// parquet-rs) while carrying the original FixedSizeList schema in
	// ARROW:schema metadata.
	varList := fixedSizeListToCanonicalVarList(t, fsl)
	defer varList.Release()

	serialized := flight.SerializeSchema(fslArrowSchema, memory.DefaultAllocator)
	md := arrow.NewMetadata([]string{"ARROW:schema"}, []string{base64.StdEncoding.EncodeToString(serialized)})
	varListArrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "pk", Type: arrow.PrimitiveTypes.Int64},
		{
			Name:     schema.Fields[1].GetName(),
			Type:     varList.DataType(),
			Nullable: true,
		},
	}, &md)

	// Omit WithStoreSchema() so FileWriter preserves the custom ARROW:schema
	// metadata carrying the FixedSizeList type.
	writer, err := pqarrow.NewFileWriter(
		varListArrowSchema,
		f,
		parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(int64(rowCount))),
		pqarrow.NewArrowWriterProperties(),
	)
	require.NoError(t, err)

	record := array.NewRecord(varListArrowSchema, []arrow.Array{pk, varList}, int64(rowCount))
	defer record.Release()
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	assertParquetColumnType(t, f.Name(), schema.Fields[1].GetName(), arrow.FIXED_SIZE_LIST)
	assertCanonicalZeroElementNullEncoding(t, f.Name(), rowCount, nullCount, listSize)

	return f.Name()
}

func fixedSizeListToCanonicalVarList(t *testing.T, fsl *array.FixedSizeList) arrow.Array {
	t.Helper()

	mem := memory.DefaultAllocator
	listType := fsl.DataType().(*arrow.FixedSizeListType)
	listSize := int(listType.Len())
	values := fsl.ListValues()
	n := fsl.Len()
	// FixedSizeList child arrays must hold listSize slots per row (including null
	// rows); fail loudly if a compacted child array is ever passed in.
	require.GreaterOrEqual(t, values.Len(), (fsl.Data().Offset()+n)*listSize)
	if fsl.Data().Offset() == 0 {
		require.Equal(t, n*listSize, values.Len())
	}

	offsetsBuf := memory.NewResizableBuffer(mem)
	defer offsetsBuf.Release()
	offsetsBuf.Resize(arrow.Int32Traits.BytesRequired(n + 1))
	offsets := arrow.Int32Traits.CastFromBytes(offsetsBuf.Bytes())

	var validityBuf *memory.Buffer
	if fsl.NullN() > 0 {
		validityBuf = memory.NewResizableBuffer(mem)
		defer validityBuf.Release()
		validityBuf.Resize(int(bitutil.BytesForBits(int64(n))))
		clear(validityBuf.Bytes())
	}

	pieces := make([]arrow.Array, 0, n)
	defer func() {
		for _, p := range pieces {
			p.Release()
		}
	}()

	var cur int32
	offsets[0] = 0
	for i := 0; i < n; i++ {
		if fsl.IsValid(i) {
			if validityBuf != nil {
				bitutil.SetBit(validityBuf.Bytes(), i)
			}
			start := int64((fsl.Data().Offset() + i) * listSize)
			pieces = append(pieces, array.NewSlice(values, start, start+int64(listSize)))
			cur += int32(listSize)
		}
		offsets[i+1] = cur
	}

	var child arrow.Array
	if len(pieces) == 0 {
		child = array.MakeArrayOfNull(mem, values.DataType(), 0)
	} else {
		var err error
		child, err = array.Concatenate(pieces, mem)
		require.NoError(t, err)
	}
	defer child.Release()

	varListType := arrow.ListOfField(listType.ElemField())
	data := array.NewData(varListType, n, []*memory.Buffer{validityBuf, offsetsBuf}, []arrow.ArrayData{child.Data()}, fsl.NullN(), 0)
	defer data.Release()
	return array.MakeFromData(data)
}

func assertCanonicalZeroElementNullEncoding(t *testing.T, filePath string, rowCount, nullCount, listSize int) {
	t.Helper()

	rf, err := os.Open(filePath)
	require.NoError(t, err)
	defer rf.Close()

	parquetReader, err := file.NewParquetReader(rf)
	require.NoError(t, err)
	defer parquetReader.Close()

	// In canonical 3-level Parquet list encoding, each valid row writes listSize
	// leaf values and each null row writes 1 sentinel def-level (0 child values).
	colChunk, err := parquetReader.RowGroup(0).MetaData().ColumnChunk(1)
	require.NoError(t, err)
	expectedPhysicalValues := int64((rowCount-nullCount)*listSize + nullCount)
	require.Equal(t, expectedPhysicalValues, colChunk.NumValues())
}

func assertDecodedFixedSizeListChildLength(t *testing.T, filePath string, rowCount, nullCount, listSize int) {
	t.Helper()

	rf, err := os.Open(filePath)
	require.NoError(t, err)
	defer rf.Close()

	parquetReader, err := file.NewParquetReader(rf)
	require.NoError(t, err)
	defer parquetReader.Close()

	arrowReader, err := pqarrow.NewFileReader(parquetReader, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	require.NoError(t, err)

	tbl, err := arrowReader.ReadTable(context.Background())
	require.NoError(t, err)
	defer tbl.Release()

	col := tbl.Column(1).Data()
	require.Equal(t, 1, len(col.Chunks()))
	gotFSL, ok := col.Chunk(0).(*array.FixedSizeList)
	require.True(t, ok)
	require.Equal(t, rowCount, gotFSL.Len())
	require.Equal(t, nullCount, gotFSL.NullN())
	require.Equal(t, rowCount*listSize, gotFSL.ListValues().Len())
}

func writeFixedSizeListParquet(t *testing.T, schema *schemapb.CollectionSchema, fixedSizeList arrow.Array) string {
	t.Helper()

	file, err := os.CreateTemp(t.TempDir(), "fixed_size_list_*.parquet")
	require.NoError(t, err)
	defer file.Close()

	pk := int64Array(t, fixedSizeList.Len())
	defer pk.Release()
	defer fixedSizeList.Release()

	var fieldName string
	if len(schema.GetFields()) > 1 {
		fieldName = schema.Fields[1].GetName()
	} else {
		fieldName = schema.GetStructArrayFields()[0].GetName()
	}
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "pk", Type: arrow.PrimitiveTypes.Int64},
		{
			Name:     fieldName,
			Type:     fixedSizeList.DataType(),
			Nullable: true,
		},
	}, nil)
	writer, err := pqarrow.NewFileWriter(
		arrowSchema,
		file,
		parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(int64(fixedSizeList.Len()))),
		pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()),
	)
	require.NoError(t, err)

	record := array.NewRecord(arrowSchema, []arrow.Array{pk, fixedSizeList}, int64(fixedSizeList.Len()))
	defer record.Release()
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	assertParquetColumnType(t, file.Name(), fieldName, fixedSizeList.DataType().ID())

	return file.Name()
}

func assertParquetColumnType(t *testing.T, filePath string, columnName string, expectedType arrow.Type) {
	t.Helper()

	rf, err := os.Open(filePath)
	require.NoError(t, err)
	defer rf.Close()

	parquetReader, err := file.NewParquetReader(rf)
	require.NoError(t, err)
	defer parquetReader.Close()

	arrowReader, err := pqarrow.NewFileReader(parquetReader, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	require.NoError(t, err)

	readSchema, err := arrowReader.Schema()
	require.NoError(t, err)
	fields, ok := readSchema.FieldsByName(columnName)
	require.True(t, ok)
	require.Len(t, fields, 1)
	require.Equal(t, expectedType, fields[0].Type.ID())
}

func fixedSizeListArraySchema(elementType schemapb.DataType, maxCapacity int, nullable bool) *schemapb.CollectionSchema {
	typeParams := []*commonpb.KeyValuePair{
		{Key: common.MaxCapacityKey, Value: fmt.Sprintf("%d", maxCapacity)},
	}
	if elementType == schemapb.DataType_VarChar || elementType == schemapb.DataType_String {
		typeParams = append(typeParams, &commonpb.KeyValuePair{Key: common.MaxLengthKey, Value: "64"})
	}

	return fixedSizeListSchema(&schemapb.FieldSchema{
		FieldID:     fixedSizeListDataFieldID,
		Name:        "fsl_array",
		DataType:    schemapb.DataType_Array,
		ElementType: elementType,
		TypeParams:  typeParams,
		Nullable:    nullable,
	})
}

func fixedSizeListFloatVectorSchema(dim int, nullable bool) *schemapb.CollectionSchema {
	return fixedSizeListSchema(&schemapb.FieldSchema{
		FieldID:  fixedSizeListDataFieldID,
		Name:     "fsl_vector",
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: fmt.Sprintf("%d", dim)},
		},
		Nullable: nullable,
	})
}

func fixedSizeListFloat16VectorSchema(dim int, nullable bool) *schemapb.CollectionSchema {
	return fixedSizeListSchema(&schemapb.FieldSchema{
		FieldID:  fixedSizeListDataFieldID,
		Name:     "fsl_vector",
		DataType: schemapb.DataType_Float16Vector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: fmt.Sprintf("%d", dim)},
		},
		Nullable: nullable,
	})
}

func fixedSizeListSchema(field *schemapb.FieldSchema) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      fixedSizeListPKFieldID,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
			},
			field,
		},
	}
}

func int64Array(t *testing.T, rows int) arrow.Array {
	t.Helper()

	builder := array.NewInt64Builder(memory.DefaultAllocator)
	defer builder.Release()
	for i := 0; i < rows; i++ {
		builder.Append(int64(i + 1))
	}
	return builder.NewArray()
}

func uint8ListArray(t *testing.T, rows [][]byte, withNullElement bool) arrow.Array {
	t.Helper()

	builder := array.NewListBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Uint8)
	defer builder.Release()
	valueBuilder := builder.ValueBuilder().(*array.Uint8Builder)
	for _, row := range rows {
		builder.Append(true)
		for i, value := range row {
			if withNullElement && i == 1 {
				valueBuilder.AppendNull()
				continue
			}
			valueBuilder.Append(value)
		}
	}
	return builder.NewArray()
}

func fixedSizeUint8ListArray(t *testing.T, listSize int32, rows [][]byte) arrow.Array {
	t.Helper()

	builder := array.NewFixedSizeListBuilderWithField(memory.DefaultAllocator, listSize, arrow.Field{
		Name:     "item",
		Type:     arrow.PrimitiveTypes.Uint8,
		Nullable: false,
	})
	defer builder.Release()
	valueBuilder := builder.ValueBuilder().(*array.Uint8Builder)
	validRows := make([]bool, len(rows))
	for i := range validRows {
		validRows[i] = true
	}
	builder.AppendValues(validRows)
	for _, row := range rows {
		require.Len(t, row, int(listSize))
		for _, value := range row {
			valueBuilder.Append(value)
		}
	}
	return builder.NewArray()
}

func fixedSizeInt32ListArray(t *testing.T, listSize int32, rows []fixedSizeInt32Row) arrow.Array {
	t.Helper()

	return fixedSizeInt32ListArrayWithElementNullability(t, listSize, rows, false)
}

func fixedSizeInt32ListArrayWithNullableElements(t *testing.T, listSize int32, rows []fixedSizeInt32Row) arrow.Array {
	t.Helper()

	return fixedSizeInt32ListArrayWithElementNullability(t, listSize, rows, true)
}

func fixedSizeInt32ListArrayWithElementNullability(t *testing.T, listSize int32, rows []fixedSizeInt32Row, nullableElement bool) arrow.Array {
	t.Helper()

	builder := array.NewFixedSizeListBuilderWithField(memory.DefaultAllocator, listSize, arrow.Field{
		Name:     "item",
		Type:     arrow.PrimitiveTypes.Int32,
		Nullable: nullableElement,
	})
	defer builder.Release()
	valueBuilder := builder.ValueBuilder().(*array.Int32Builder)
	validRows := make([]bool, 0, len(rows))
	for _, row := range rows {
		validRows = append(validRows, row.valid)
	}
	builder.AppendValues(validRows)
	for _, row := range rows {
		if row.valid {
			require.Len(t, row.values, int(listSize))
		}
		for _, value := range row.values {
			if value == nil {
				require.True(t, nullableElement)
				valueBuilder.AppendNull()
				continue
			}
			valueBuilder.Append(*value)
		}
		for i := len(row.values); i < int(listSize); i++ {
			valueBuilder.Append(0)
		}
	}
	return builder.NewArray()
}

func fixedSizeStringListArray(t *testing.T, listSize int32, rows []fixedSizeStringRow) arrow.Array {
	t.Helper()

	builder := array.NewFixedSizeListBuilderWithField(memory.DefaultAllocator, listSize, arrow.Field{
		Name:     "item",
		Type:     arrow.BinaryTypes.String,
		Nullable: false,
	})
	defer builder.Release()
	valueBuilder := builder.ValueBuilder().(*array.StringBuilder)
	validRows := make([]bool, 0, len(rows))
	for _, row := range rows {
		validRows = append(validRows, row.valid)
	}
	builder.AppendValues(validRows)
	for _, row := range rows {
		if row.valid {
			require.Len(t, row.values, int(listSize))
		}
		for _, value := range row.values {
			if value == nil {
				require.Fail(t, "unexpected null string element")
				continue
			}
			valueBuilder.Append(*value)
		}
		for i := len(row.values); i < int(listSize); i++ {
			valueBuilder.Append("")
		}
	}
	return builder.NewArray()
}

func fixedSizeFloat32ListArray(t *testing.T, listSize int32, rows []fixedSizeFloat32Row) arrow.Array {
	t.Helper()

	return fixedSizeFloat32ListArrayWithElementNullability(t, listSize, rows, false)
}

func fixedSizeFloat32ListArrayWithNullableElements(t *testing.T, listSize int32, rows []fixedSizeFloat32Row) arrow.Array {
	t.Helper()

	return fixedSizeFloat32ListArrayWithElementNullability(t, listSize, rows, true)
}

func fixedSizeFloat32ListArrayWithElementNullability(t *testing.T, listSize int32, rows []fixedSizeFloat32Row, nullableElement bool) arrow.Array {
	t.Helper()

	builder := array.NewFixedSizeListBuilderWithField(memory.DefaultAllocator, listSize, arrow.Field{
		Name:     "item",
		Type:     arrow.PrimitiveTypes.Float32,
		Nullable: nullableElement,
	})
	defer builder.Release()
	valueBuilder := builder.ValueBuilder().(*array.Float32Builder)
	validRows := make([]bool, 0, len(rows))
	for _, row := range rows {
		validRows = append(validRows, row.valid)
	}
	builder.AppendValues(validRows)
	for _, row := range rows {
		if row.valid {
			require.Len(t, row.values, int(listSize))
		}
		for _, value := range row.values {
			if value == nil {
				require.True(t, nullableElement)
				valueBuilder.AppendNull()
				continue
			}
			valueBuilder.Append(*value)
		}
		for i := len(row.values); i < int(listSize); i++ {
			valueBuilder.Append(0)
		}
	}
	return builder.NewArray()
}

func int32Ptrs(values ...int32) []*int32 {
	ptrs := make([]*int32, 0, len(values))
	for _, value := range values {
		ptrs = append(ptrs, int32Ptr(value))
	}
	return ptrs
}

func int32Ptr(value int32) *int32 {
	return &value
}

func stringPtrs(values ...string) []*string {
	ptrs := make([]*string, 0, len(values))
	for _, value := range values {
		ptrs = append(ptrs, stringPtr(value))
	}
	return ptrs
}

func stringPtr(value string) *string {
	return &value
}

func float32Ptrs(values ...float32) []*float32 {
	ptrs := make([]*float32, 0, len(values))
	for _, value := range values {
		ptrs = append(ptrs, float32Ptr(value))
	}
	return ptrs
}

func float32Ptr(value float32) *float32 {
	return &value
}
