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
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

// TestFieldDataColumnZeroDim verifies that FieldDataColumn does not panic with
// integer division by zero when a vector FieldData carries Dim == 0 and the
// caller requests the full range (end == -1). See issue #<TBD>.
func TestFieldDataColumnZeroDim(t *testing.T) {
	cases := []struct {
		name string
		fd   *schemapb.FieldData
	}{
		{
			name: "FloatVector",
			fd: &schemapb.FieldData{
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
		},
		{
			name: "BinaryVector",
			fd: &schemapb.FieldData{
				FieldName: "vec",
				Type:      schemapb.DataType_BinaryVector,
				Field: &schemapb.FieldData_Vectors{
					Vectors: &schemapb.VectorField{
						Dim:  0,
						Data: &schemapb.VectorField_BinaryVector{BinaryVector: []byte{}},
					},
				},
			},
		},
		{
			name: "Float16Vector",
			fd: &schemapb.FieldData{
				FieldName: "vec",
				Type:      schemapb.DataType_Float16Vector,
				Field: &schemapb.FieldData_Vectors{
					Vectors: &schemapb.VectorField{
						Dim:  0,
						Data: &schemapb.VectorField_Float16Vector{Float16Vector: []byte{}},
					},
				},
			},
		},
		{
			name: "BFloat16Vector",
			fd: &schemapb.FieldData{
				FieldName: "vec",
				Type:      schemapb.DataType_BFloat16Vector,
				Field: &schemapb.FieldData_Vectors{
					Vectors: &schemapb.VectorField{
						Dim:  0,
						Data: &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: []byte{}},
					},
				},
			},
		},
		{
			name: "Int8Vector",
			fd: &schemapb.FieldData{
				FieldName: "vec",
				Type:      schemapb.DataType_Int8Vector,
				Field: &schemapb.FieldData_Vectors{
					Vectors: &schemapb.VectorField{
						Dim:  0,
						Data: &schemapb.VectorField_Int8Vector{Int8Vector: []byte{}},
					},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			col, err := FieldDataColumn(tc.fd, 0, -1)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if col.Len() != 0 {
				t.Fatalf("expected 0 rows, got %d", col.Len())
			}
		})
	}
}

func TestVectorRows(t *testing.T) {
	if vectorRows(0, 0) != 0 {
		t.Fatal("zero row size shall yield zero rows")
	}
	if vectorRows(16, 0) != 0 {
		t.Fatal("non-positive row size shall yield zero rows")
	}
	if vectorRows(16, 4) != 4 {
		t.Fatalf("expected 4, got %d", vectorRows(16, 4))
	}
}
