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

package common

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	pkgcommon "github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func vectorArrayField(elementType schemapb.DataType, dim int) *schemapb.FieldSchema {
	return &schemapb.FieldSchema{
		FieldID:     100,
		Name:        "items[vec]",
		DataType:    schemapb.DataType_ArrayOfVector,
		ElementType: elementType,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: pkgcommon.DimKey, Value: strconv.Itoa(dim)},
			{Key: pkgcommon.MaxCapacityKey, Value: "8"},
		},
	}
}

func numbers(values ...string) []any {
	out := make([]any, 0, len(values))
	for _, value := range values {
		out = append(out, json.Number(value))
	}
	return out
}

func TestArrayOfVectorToFieldData_FixedDimElementTypes(t *testing.T) {
	float16Expected := append(typeutil.Float32ToFloat16Bytes(0.25), typeutil.Float32ToFloat16Bytes(0.5)...)
	bfloat16Expected := append(typeutil.Float32ToBFloat16Bytes(0.25), typeutil.Float32ToBFloat16Bytes(0.5)...)

	tests := []struct {
		name        string
		elementType schemapb.DataType
		dim         int
		vectors     []any
		verify      func(*testing.T, *schemapb.VectorField)
	}{
		{
			name:        "float",
			elementType: schemapb.DataType_FloatVector,
			dim:         2,
			vectors: []any{
				numbers("0.25", "0.5"),
				numbers("0.75", "1.0"),
			},
			verify: func(t *testing.T, field *schemapb.VectorField) {
				require.Equal(t, []float32{0.25, 0.5, 0.75, 1.0}, field.GetFloatVector().GetData())
			},
		},
		{
			name:        "binary",
			elementType: schemapb.DataType_BinaryVector,
			dim:         16,
			vectors: []any{
				numbers("3", "11"),
				numbers("5", "7"),
			},
			verify: func(t *testing.T, field *schemapb.VectorField) {
				require.Equal(t, []byte{3, 11, 5, 7}, field.GetBinaryVector())
			},
		},
		{
			name:        "float16",
			elementType: schemapb.DataType_Float16Vector,
			dim:         2,
			vectors: []any{
				numbers("0.25", "0.5"),
			},
			verify: func(t *testing.T, field *schemapb.VectorField) {
				require.Equal(t, float16Expected, field.GetFloat16Vector())
			},
		},
		{
			name:        "bfloat16",
			elementType: schemapb.DataType_BFloat16Vector,
			dim:         2,
			vectors: []any{
				numbers("0.25", "0.5"),
			},
			verify: func(t *testing.T, field *schemapb.VectorField) {
				require.Equal(t, bfloat16Expected, field.GetBfloat16Vector())
			},
		},
		{
			name:        "int8",
			elementType: schemapb.DataType_Int8Vector,
			dim:         2,
			vectors: []any{
				numbers("1", "-2"),
				numbers("3", "-4"),
			},
			verify: func(t *testing.T, field *schemapb.VectorField) {
				require.Equal(t, typeutil.Int8ArrayToBytes([]int8{1, -2, 3, -4}), field.GetInt8Vector())
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			field, err := ArrayOfVectorToFieldData(tt.vectors, vectorArrayField(tt.elementType, tt.dim), tt.dim)
			require.NoError(t, err)
			require.Equal(t, int64(tt.dim), field.GetDim())
			tt.verify(t, field)
		})
	}
}

func TestArrayOfVectorToFieldData_RejectsUnsupportedOrInvalidInput(t *testing.T) {
	_, err := ArrayOfVectorToFieldData(
		[]any{numbers("1", "2")},
		vectorArrayField(schemapb.DataType_SparseFloatVector, 2),
		2,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "expected JSON object as sparse vector")

	_, err = ArrayOfVectorToFieldData(
		[]any{numbers("1", "2", "3")},
		vectorArrayField(schemapb.DataType_Int8Vector, 2),
		2,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "dimension")

	_, err = ArrayOfVectorToFieldData(
		[]any{numbers("1", "2", "3", "4")},
		vectorArrayField(schemapb.DataType_Float16Vector, 2),
		2,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "dimension")

	_, err = ArrayOfVectorToFieldData(
		[]any{[]any{float64(1), float64(2)}},
		vectorArrayField(schemapb.DataType_FloatVector, 2),
		2,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "expected numeric vector element")

	_, err = ArrayOfVectorToFieldData(
		[]any{numbers("1", "256")},
		vectorArrayField(schemapb.DataType_BinaryVector, 16),
		16,
	)
	require.Error(t, err)
}

func TestArrayOfVectorToFieldData_ElementNullable(t *testing.T) {
	float16Expected := append(typeutil.Float32ToFloat16Bytes(0.25), typeutil.Float32ToFloat16Bytes(0.5)...)
	bfloat16Expected := append(typeutil.Float32ToBFloat16Bytes(0.25), typeutil.Float32ToBFloat16Bytes(0.5)...)

	tests := []struct {
		name        string
		elementType schemapb.DataType
		dim         int
		vector      []any
		payload     func(*schemapb.VectorField) []byte
		expected    []byte
	}{
		{
			name:        "binary",
			elementType: schemapb.DataType_BinaryVector,
			dim:         16,
			vector:      numbers("3", "11"),
			payload:     (*schemapb.VectorField).GetBinaryVector,
			expected:    []byte{3, 11},
		},
		{
			name:        "float16",
			elementType: schemapb.DataType_Float16Vector,
			dim:         2,
			vector:      numbers("0.25", "0.5"),
			payload:     (*schemapb.VectorField).GetFloat16Vector,
			expected:    float16Expected,
		},
		{
			name:        "bfloat16",
			elementType: schemapb.DataType_BFloat16Vector,
			dim:         2,
			vector:      numbers("0.25", "0.5"),
			payload:     (*schemapb.VectorField).GetBfloat16Vector,
			expected:    bfloat16Expected,
		},
		{
			name:        "int8",
			elementType: schemapb.DataType_Int8Vector,
			dim:         2,
			vector:      numbers("1", "-2"),
			payload:     (*schemapb.VectorField).GetInt8Vector,
			expected:    typeutil.Int8ArrayToBytes([]int8{1, -2}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			field := vectorArrayField(tt.elementType, tt.dim)
			field.ElementNullable = true

			// The payload holds only the non-null vectors.
			row, err := ArrayOfVectorToFieldData([]any{nil, tt.vector, nil}, field, tt.dim)
			require.NoError(t, err)
			require.Equal(t, int64(tt.dim), row.GetDim())
			require.Equal(t, tt.expected, tt.payload(row))
			require.Equal(t, []bool{false, true, false}, typeutil.GetVectorArrayElementValidData(row))

			// All vectors null: a typed empty payload.
			row, err = ArrayOfVectorToFieldData([]any{nil, nil}, field, tt.dim)
			require.NoError(t, err)
			require.NotNil(t, row.GetData())
			require.Empty(t, tt.payload(row))
			require.Equal(t, []bool{false, false}, typeutil.GetVectorArrayElementValidData(row))
		})
	}

	field := vectorArrayField(schemapb.DataType_FloatVector, 2)
	field.ElementNullable = true
	row, err := ArrayOfVectorToFieldData([]any{numbers("0.25", "0.5"), nil}, field, 2)
	require.NoError(t, err)
	require.Equal(t, []float32{0.25, 0.5}, row.GetFloatVector().GetData())
	require.Equal(t, []bool{true, false}, typeutil.GetVectorArrayElementValidData(row))

	row, err = ArrayOfVectorToFieldData([]any{nil}, field, 2)
	require.NoError(t, err)
	require.NotNil(t, row.GetFloatVector())
	require.Empty(t, row.GetFloatVector().GetData())

	// Dimension errors keep the logical position.
	_, err = ArrayOfVectorToFieldData([]any{nil, numbers("0.25")}, field, 2)
	require.ErrorIs(t, err, merr.ErrImportFailed)
	require.Contains(t, err.Error(), "position=1")
}

func TestArrayOfVectorToFieldData_NotElementNullable(t *testing.T) {
	field := vectorArrayField(schemapb.DataType_FloatVector, 2)
	row, err := ArrayOfVectorToFieldData([]any{numbers("0.25", "0.5")}, field, 2)
	require.NoError(t, err)
	require.Nil(t, typeutil.GetVectorArrayElementValidData(row))

	_, err = ArrayOfVectorToFieldData([]any{numbers("0.25", "0.5"), nil}, field, 2)
	require.ErrorIs(t, err, merr.ErrImportFailed)
	require.Contains(t, err.Error(), "element 1 is null, but the sub-field is not element-nullable")

	// Unparsable vector elements are input errors, not raw strconv errors.
	_, err = ArrayOfVectorToFieldData([]any{numbers("1", "256")}, vectorArrayField(schemapb.DataType_BinaryVector, 16), 16)
	require.ErrorIs(t, err, merr.ErrImportFailed)
	_, err = ArrayOfVectorToFieldData([]any{numbers("1", "200")}, vectorArrayField(schemapb.DataType_Int8Vector, 2), 2)
	require.ErrorIs(t, err, merr.ErrImportFailed)
	_, err = ArrayOfVectorToFieldData([]any{numbers("1", "1e40")}, field, 2)
	require.ErrorIs(t, err, merr.ErrImportFailed)
}

func sparseVectorArrayField() *schemapb.FieldSchema {
	return &schemapb.FieldSchema{
		FieldID:     100,
		Name:        "items[sparse]",
		DataType:    schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_SparseFloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: pkgcommon.MaxCapacityKey, Value: "8"},
		},
	}
}

func TestArrayOfVectorToFieldData_SparseFloatVector(t *testing.T) {
	vectors := []any{
		// indices/values format, unsorted on input
		map[string]any{
			"indices": []any{json.Number("7"), json.Number("2")},
			"values":  []any{json.Number("0.5"), json.Number("0.25")},
		},
		// index:value format
		map[string]any{"10": json.Number("1.5")},
		// empty sparse vector
		map[string]any{},
	}

	field, err := ArrayOfVectorToFieldData(vectors, sparseVectorArrayField(), 0)
	require.NoError(t, err)
	// Dim is the largest index plus one across all sparse vectors in the row.
	require.Equal(t, int64(11), field.GetDim())
	sparse := field.GetSparseFloatVector()
	require.NotNil(t, sparse)
	require.Equal(t, int64(11), sparse.GetDim())
	require.Equal(t, [][]byte{
		typeutil.CreateSparseFloatRow([]uint32{2, 7}, []float32{0.25, 0.5}),
		typeutil.CreateSparseFloatRow([]uint32{10}, []float32{1.5}),
		typeutil.CreateSparseFloatRow(nil, nil),
	}, sparse.GetContents())
}

func TestArrayOfVectorToFieldData_SparseFloatVectorEmptyArray(t *testing.T) {
	field, err := ArrayOfVectorToFieldData([]any{}, sparseVectorArrayField(), 0)
	require.NoError(t, err)
	require.Equal(t, int64(0), field.GetDim())
	require.NotNil(t, field.GetSparseFloatVector())
	require.Empty(t, field.GetSparseFloatVector().GetContents())
}

func TestArrayOfVectorToFieldData_SparseFloatVectorInvalidInput(t *testing.T) {
	tests := []struct {
		name    string
		vectors []any
		errMsg  string
	}{
		{
			name:    "not a JSON object",
			vectors: []any{"{\"1\": 0.5}"},
			errMsg:  "expected JSON object as sparse vector",
		},
		{
			name: "indices and values length mismatch",
			vectors: []any{map[string]any{
				"indices": []any{json.Number("1"), json.Number("2")},
				"values":  []any{json.Number("0.5")},
			}},
			errMsg: "position=0",
		},
		{
			name: "duplicate index",
			vectors: []any{
				map[string]any{"1": json.Number("0.5")},
				map[string]any{
					"indices": []any{json.Number("3"), json.Number("3")},
					"values":  []any{json.Number("0.5"), json.Number("0.25")},
				},
			},
			errMsg: "position=1",
		},
		{
			name:    "invalid index key",
			vectors: []any{map[string]any{"abc": json.Number("0.5")}},
			errMsg:  "invalid sparse vector for field 'items[sparse]'",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ArrayOfVectorToFieldData(tt.vectors, sparseVectorArrayField(), 0)
			require.Error(t, err)
			require.Contains(t, err.Error(), tt.errMsg)
		})
	}
}

func TestArrayOfVectorToFieldData_SparseFloatVectorElementNullable(t *testing.T) {
	field := sparseVectorArrayField()
	field.ElementNullable = true
	vectors := []any{
		map[string]any{"1": json.Number("0.5")},
		nil,
		map[string]any{"4": json.Number("2")},
	}

	row, err := ArrayOfVectorToFieldData(vectors, field, 0)
	require.NoError(t, err)
	// The payload holds only the non-null vectors; valid_data covers every element.
	require.Equal(t, [][]byte{
		typeutil.CreateSparseFloatRow([]uint32{1}, []float32{0.5}),
		typeutil.CreateSparseFloatRow([]uint32{4}, []float32{2}),
	}, row.GetSparseFloatVector().GetContents())
	require.Equal(t, []bool{true, false, true}, typeutil.GetVectorArrayElementValidData(row))
	require.Equal(t, int64(5), row.GetDim())

	// A null vector is rejected when the field is not element-nullable.
	_, err = ArrayOfVectorToFieldData(vectors, sparseVectorArrayField(), 0)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not element-nullable")
}
