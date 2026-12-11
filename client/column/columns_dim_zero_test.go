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
	"strings"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

// zeroDimCases returns vector FieldData fixtures carrying Dim == 0, one per
// flat vector type.
func zeroDimCases() map[string]*schemapb.FieldData {
	return map[string]*schemapb.FieldData{
		"FloatVector": {
			FieldName: "vec",
			Type:      schemapb.DataType_FloatVector,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim: 0,
					Data: &schemapb.VectorField_FloatVector{
						FloatVector: &schemapb.FloatArray{Data: []float32{}},
					},
				},
			},
		},
		"BinaryVector": {
			FieldName: "vec",
			Type:      schemapb.DataType_BinaryVector,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim:  0,
					Data: &schemapb.VectorField_BinaryVector{BinaryVector: []byte{}},
				},
			},
		},
		"Float16Vector": {
			FieldName: "vec",
			Type:      schemapb.DataType_Float16Vector,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim:  0,
					Data: &schemapb.VectorField_Float16Vector{Float16Vector: []byte{}},
				},
			},
		},
		"BFloat16Vector": {
			FieldName: "vec",
			Type:      schemapb.DataType_BFloat16Vector,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim:  0,
					Data: &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: []byte{}},
				},
			},
		},
		"Int8Vector": {
			FieldName: "vec",
			Type:      schemapb.DataType_Int8Vector,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim:  0,
					Data: &schemapb.VectorField_Int8Vector{Int8Vector: []byte{}},
				},
			},
		},
	}
}

// TestFieldDataColumnZeroDimEmptyPayload verifies that FieldDataColumn returns
// an empty column without error when a vector FieldData carries Dim == 0 and an
// empty payload — an empty payload may legitimately produce an empty result.
func TestFieldDataColumnZeroDimEmptyPayload(t *testing.T) {
	for name, fd := range zeroDimCases() {
		t.Run(name, func(t *testing.T) {
			col, err := FieldDataColumn(fd, 0, -1)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if col.Len() != 0 {
				t.Fatalf("expected 0 rows, got %d", col.Len())
			}
		})
	}
}

// TestFieldDataColumnZeroDimNonEmptyPayload verifies that FieldDataColumn
// returns an error instead of silently discarding data when the payload is
// non-empty but the row size is invalid (Dim == 0): the caller must be able to
// distinguish malformed response data from a valid empty result.
func TestFieldDataColumnZeroDimNonEmptyPayload(t *testing.T) {
	fixtures := zeroDimCases()
	// Pad each payload with a few bytes/elements so it is non-empty.
	fixtures["FloatVector"].GetVectors().GetFloatVector().Data = []float32{1, 2, 3}
	fixtures["BinaryVector"].GetVectors().Data = &schemapb.VectorField_BinaryVector{BinaryVector: []byte{1, 2, 3}}
	fixtures["Float16Vector"].GetVectors().Data = &schemapb.VectorField_Float16Vector{Float16Vector: []byte{1, 2, 3}}
	fixtures["BFloat16Vector"].GetVectors().Data = &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: []byte{1, 2, 3}}
	fixtures["Int8Vector"].GetVectors().Data = &schemapb.VectorField_Int8Vector{Int8Vector: []byte{1, 2, 3}}

	for name, fd := range fixtures {
		t.Run(name+"/full_range", func(t *testing.T) {
			_, err := FieldDataColumn(fd, 0, -1)
			if err == nil {
				t.Fatal("expected error for non-empty payload with Dim == 0, got nil")
			}
			if !strings.Contains(err.Error(), "non-positive row size") {
				t.Fatalf("unexpected error: %v", err)
			}
		})
		// The row-size validation must apply to explicit ranges too: an
		// end >= 0 request must not silently drop a non-empty payload.
		t.Run(name+"/explicit_range", func(t *testing.T) {
			_, err := FieldDataColumn(fd, 0, 2)
			if err == nil {
				t.Fatal("expected error for non-empty payload with Dim == 0 and explicit range, got nil")
			}
			if !strings.Contains(err.Error(), "non-positive row size") {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// TestFieldDataColumnZeroDimBeginOutOfRange verifies that FieldDataColumn does
// not panic when Dim == 0 pushes the computed row count below the requested
// begin (e.g. begin == 1 with an empty payload): the range must be normalized
// against the computed row count and return an error instead of moving the
// panic from the division to the allocation.
func TestFieldDataColumnZeroDimBeginOutOfRange(t *testing.T) {
	fixtures := zeroDimCases()
	// A payload of 12 elements with Dim == 4 computes 3 rows; requesting
	// [4, -1) must error, not allocate a negative capacity.
	fixtures["FloatVector"].GetVectors().GetFloatVector().Data = []float32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	fixtures["FloatVector"].GetVectors().Dim = 4
	fixtures["Int8Vector"].GetVectors().Data = &schemapb.VectorField_Int8Vector{Int8Vector: []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}}
	fixtures["Int8Vector"].GetVectors().Dim = 4

	for name, fd := range fixtures {
		t.Run(name, func(t *testing.T) {
			_, err := FieldDataColumn(fd, 4, -1)
			if err == nil {
				t.Fatal("expected error for begin beyond computed row count, got nil")
			}
		})
	}
}

func TestVectorRows(t *testing.T) {
	rows, err := vectorRows("vec", 0, 0)
	if err != nil || rows != 0 {
		t.Fatalf("empty payload shall yield zero rows without error, got (%d, %v)", rows, err)
	}
	_, err = vectorRows("vec", 16, 0)
	if err == nil {
		t.Fatal("non-empty payload with non-positive row size shall yield an error")
	}
	rows, err = vectorRows("vec", 16, 4)
	if err != nil || rows != 4 {
		t.Fatalf("expected 4 rows, got (%d, %v)", rows, err)
	}
}
