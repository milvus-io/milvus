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

package nodes

import (
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (s *SearchNodeSuite) assemble(elements bool, results []*milvuspb.SearchResults, ranked *milvuspb.SearchResults) (*schemapb.SearchResultData, error) {
	var b dag.Builder
	candidates := dag.AddInput[*frame.SearchFrame](&b, "candidates")
	rank := dag.AddInput[*frame.SearchFrame](&b, "ranked")
	out := dag.Add(&b, HybridAssembleNode("assemble", candidates, rank, 12345, elements))
	exec, err := dag.NewExecutor(dag.ExecConfig{}).Run(s.T().Context(), graph(s.T(), &b, out.NodeID()), candidates.Bind(&frame.SearchFrame{Results: testSearchData(results)}), rank.Bind(&frame.SearchFrame{Results: []*schemapb.SearchResultData{ranked.Results}}))
	if err != nil {
		return nil, err
	}
	f, err := dag.MustRead(exec, out)
	s.Require().NoError(err)
	return f.Results[0], nil
}

// TestHybridAssembleOp_MixedFieldsDataLayoutErrors verifies that hybrid
// assemble fails loud when sub-results have inconsistent FieldsData layouts —
// specifically when a sub-result contributes reranked IDs but has an empty
// FieldsData while another sub-result has a populated one.
//
// In current proxy flow this state is unreachable: task_search.go sets
// identical plan.OutputFieldIds for every sub-request and the hybridSearchPipe
// is only chosen when needRequery=false, where plan.OutputFieldIds always
// contains at least the PK. Any deviation means an upstream invariant has
// been broken — silently corrupting the result (the previous code did
// `continue`, leaving fewer FieldsData rows than reranked IDs and causing PK
// ↔ field misalignment downstream) is strictly worse than returning an error.
//
// Scenario:
//   - sub[0]: PKs [10, 20], FieldsData = [{long_field: [100, 200]}]
//   - sub[1]: PKs [30, 40], FieldsData = []                     (empty)
//   - rerank: PKs [10, 30, 20, 40] (4 ids, picked across both sub-results)
//
// Expected: assemble must return an error mentioning the inconsistent
// sub-result, not silently produce 4 IDs paired with only 2 field rows.
func (s *SearchNodeSuite) TestHybridAssembleOp_MixedFieldsDataLayoutErrors() {
	// sub[0]: 2 IDs with a long field populated.
	sub0 := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       2,
			Topks:      []int64{2},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{10, 20}},
				},
			},
			Scores: []float32{0.9, 0.8},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "value",
					FieldId:   101,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{100, 200}},
							},
						},
					},
				},
			},
		},
	}

	// sub[1]: 2 IDs but FieldsData empty — invariant violation that proxy
	// upstream code is supposed to prevent. We assert assemble catches it
	// rather than silently dropping rows.
	sub1 := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       2,
			Topks:      []int64{2},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{30, 40}},
				},
			},
			Scores:     []float32{0.7, 0.6},
			FieldsData: nil,
		},
	}

	// rank result: rerank picked 4 IDs across both sub-results.
	rankResult := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       4,
			Topks:      []int64{4},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{10, 30, 20, 40}},
				},
			},
			Scores: []float32{0.95, 0.85, 0.75, 0.65},
		},
	}

	elementLevel := false
	_, err := s.assemble(elementLevel, []*milvuspb.SearchResults{sub0, sub1}, rankResult)

	s.Require().Error(err,
		"mixed FieldsData layout must be reported as an error, not silently dropped")
	// Diagnostic must point at the offending sub-result so an operator can
	// trace the upstream invariant violation.
	s.Contains(err.Error(), "FieldsData",
		"error message must mention FieldsData inconsistency")
}

func (s *SearchNodeSuite) TestHybridAssembleOpNullableVectorCompactData() {
	sub0 := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{10, 20, 30}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_FloatVector,
					FieldName: "nullable_vec",
					FieldId:   101,
					Field: &schemapb.FieldData_Vectors{
						Vectors: &schemapb.VectorField{
							ValidData: []bool{false, true, true},
							Dim:       2,
							Data: &schemapb.VectorField_FloatVector{
								FloatVector: &schemapb.FloatArray{Data: []float32{20, 20, 30, 30}},
							},
						},
					},
				},
			},
		},
	}
	sub1 := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       2,
			Topks:      []int64{2},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{40, 50}},
				},
			},
			Scores: []float32{0.6, 0.5},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_FloatVector,
					FieldName: "nullable_vec",
					FieldId:   101,
					Field: &schemapb.FieldData_Vectors{
						Vectors: &schemapb.VectorField{
							ValidData: []bool{true, false},
							Dim:       2,
							Data: &schemapb.VectorField_FloatVector{
								FloatVector: &schemapb.FloatArray{Data: []float32{40, 40}},
							},
						},
					},
				},
			},
		},
	}
	rankResult := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       5,
			Topks:      []int64{5},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{30, 10, 50, 40, 20}},
				},
			},
			Scores: []float32{0.95, 0.85, 0.75, 0.65, 0.55},
		},
	}

	elementLevel := false
	out, err := s.assemble(elementLevel, []*milvuspb.SearchResults{sub0, sub1}, rankResult)

	s.NoError(err)
	result := out
	s.Require().Len(result.GetFieldsData(), 1)
	field := result.GetFieldsData()[0]
	s.Equal([]bool{true, false, false, true, true}, typeutil.GetFieldDataValidData(field))
	s.Equal([]float32{30, 30, 40, 40, 20, 20}, field.GetVectors().GetFloatVector().GetData())
}

func (s *SearchNodeSuite) TestPickFieldDataSizesColumnsByPickedRows() {
	searchIDs := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{3, 1, 2}}}}
	pkOffset := map[any]int{int64(1): 0, int64(2): 1, int64(3): 2, int64(4): 3}
	queryFields := []*schemapb.FieldData{
		{
			Type: schemapb.DataType_Int64, FieldName: "pk", FieldId: 100,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}}},
			}},
		},
		{
			Type: schemapb.DataType_FloatVector, FieldName: "vec", FieldId: 101,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  2,
				Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 1, 2, 2, 3, 3, 4, 4}}},
			}},
		},
		{
			Type: schemapb.DataType_FloatVector, FieldName: "nullable_vec", FieldId: 102,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:       2,
				ValidData: []bool{false, true, false, true},
				Data:      &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{2, 2, 4, 4}}},
			}},
		},
		{
			// Every row null: the schema marks it nullable and the source
			// carries neither validity nor payload.
			Type: schemapb.DataType_FloatVector, FieldName: "null_vec", FieldId: 103,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  2,
				Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{}},
			}},
		},
	}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 103, Name: "null_vec", DataType: schemapb.DataType_FloatVector, Nullable: true},
	}}

	result, err := PickFieldData(searchIDs, pkOffset, queryFields, schema, 12345)
	s.Require().NoError(err)
	s.Require().Len(result, 4)

	pk := result[0].GetScalars().GetLongData().GetData()
	s.Equal([]int64{3, 1, 2}, pk)
	s.Equal(3, cap(pk))

	vec := result[1].GetVectors().GetFloatVector().GetData()
	s.Equal([]float32{3, 3, 1, 1, 2, 2}, vec)
	s.Equal(6, cap(vec))

	// The nullable payload is reserved for the valid share of its source,
	// half of the 3 picked rows rounded up, not for every picked row.
	nullableVec := result[2].GetVectors().GetFloatVector().GetData()
	s.Equal([]float32{2, 2}, nullableVec)
	s.Equal(4, cap(nullableVec))
	validData := typeutil.GetFieldDataValidData(result[2])
	s.Equal([]bool{false, false, true}, validData)
	s.Equal(3, cap(validData))

	nullVec := result[3].GetVectors().GetFloatVector()
	s.Require().NotNil(nullVec)
	s.Zero(cap(nullVec.GetData()))
	s.Equal([]bool{false, false, false}, typeutil.GetFieldDataValidData(result[3]))
}

// PickFieldData gathers by column; its output must equal the row-by-row
// AppendFieldData gather it replaced, for every column shape.
func (s *SearchNodeSuite) TestPickFieldDataMatchesRowAppend() {
	sparseRows := [][]byte{
		typeutil.CreateSparseFloatRow([]uint32{1, 9}, []float32{1, 9}),
		typeutil.CreateSparseFloatRow([]uint32{4}, []float32{4}),
		typeutil.CreateSparseFloatRow([]uint32{2, 30}, []float32{2, 30}),
		typeutil.CreateSparseFloatRow([]uint32{7}, []float32{7}),
	}
	vecArray := func(v float32) *schemapb.VectorField {
		return &schemapb.VectorField{Dim: 1, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{v}}}}
	}
	queryFields := []*schemapb.FieldData{
		{
			Type: schemapb.DataType_Int64, FieldName: "pk", FieldId: 100,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}}},
			}},
		},
		{
			Type: schemapb.DataType_VarChar, FieldName: "nullable_str", FieldId: 101,
			ValidData: []bool{true, false, true, false},
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"a", "", "c", ""}}},
			}},
		},
		{
			Type: schemapb.DataType_JSON, FieldName: "$meta", FieldId: 102, IsDynamic: true,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: [][]byte{[]byte(`{"a":1}`), []byte(`{}`), []byte(`{"c":3}`), []byte(`{}`)}}},
			}},
		},
		{
			Type: schemapb.DataType_FloatVector, FieldName: "vec", FieldId: 103,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  2,
				Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 1, 2, 2, 3, 3, 4, 4}}},
			}},
		},
		{
			Type: schemapb.DataType_FloatVector, FieldName: "nullable_vec", FieldId: 104,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:       2,
				ValidData: []bool{false, true, false, true},
				Data:      &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{2, 2, 4, 4}}},
			}},
		},
		{
			Type: schemapb.DataType_SparseFloatVector, FieldName: "sparse", FieldId: 105,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim: 31,
				Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{
					Dim: 31, Contents: sparseRows,
				}},
			}},
		},
		{
			Type: schemapb.DataType_SparseFloatVector, FieldName: "nullable_sparse", FieldId: 106,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:       31,
				ValidData: []bool{true, false, true, false},
				Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{
					Dim: 31, Contents: [][]byte{sparseRows[0], sparseRows[2]},
				}},
			}},
		},
		{
			// Nullable in the schema, with neither validity nor payload.
			Type: schemapb.DataType_FloatVector, FieldName: "null_vec", FieldId: 107,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  2,
				Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{}},
			}},
		},
		{
			Type: schemapb.DataType_ArrayOfVector, FieldName: "vec_array", FieldId: 108,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim: 1,
				Data: &schemapb.VectorField_VectorArray{VectorArray: &schemapb.VectorArray{
					Dim: 1, ElementType: schemapb.DataType_FloatVector,
					Data: []*schemapb.VectorField{vecArray(1), vecArray(2), vecArray(3), vecArray(4)},
				}},
			}},
		},
	}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 107, Name: "null_vec", DataType: schemapb.DataType_FloatVector, Nullable: true},
	}}
	pkOffset := map[any]int{int64(1): 0, int64(2): 1, int64(3): 2, int64(4): 3}

	for _, ids := range [][]int64{{3, 1, 2}, {4, 2}, {1, 3}, {2, 4, 2, 1, 3}} {
		s.Run(fmt.Sprint(ids), func() {
			searchIDs := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}}

			got, err := PickFieldData(searchIDs, pkOffset, queryFields, schema, 12345)
			s.Require().NoError(err)

			want := make([]*schemapb.FieldData, len(queryFields))
			for i := range queryFields {
				rows := int64(len(ids))
				if i == 7 {
					rows = 0
				}
				want[i] = typeutil.PrepareResultFieldData(queryFields[i:i+1], rows)[0]
			}
			rowIdxs := make([]int64, len(ids))
			for i, id := range ids {
				rowIdxs[i] = int64(pkOffset[id])
			}
			computer := typeutil.NewFieldDataIdxComputerWithSchema(queryFields, schema)
			fieldIdxs := computeFieldIdxsByOriginalOrder(rowIdxs, computer.Compute)
			for i, rowIdx := range rowIdxs {
				typeutil.AppendFieldData(want, queryFields, rowIdx, fieldIdxs[i]...)
			}

			s.Require().Len(got, len(want))
			for i := range want {
				s.True(proto.Equal(want[i], got[i]), "field %s\nwant %v\ngot  %v", want[i].GetFieldName(), want[i], got[i])
			}
		})
	}
}

func (s *SearchNodeSuite) TestHybridAssembleOpSizesColumnsByRerankedRows() {
	sub := func(ids []int64, valid []bool, vectors []float32) *milvuspb.SearchResults {
		return &milvuspb.SearchResults{Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       int64(len(ids)),
			Topks:      []int64{int64(len(ids))},
			Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
			Scores:     make([]float32, len(ids)),
			FieldsData: []*schemapb.FieldData{
				{
					Type: schemapb.DataType_Int64, FieldName: "pk", FieldId: 100,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}},
					}},
				},
				{
					Type: schemapb.DataType_FloatVector, FieldName: "nullable_vec", FieldId: 101,
					Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
						Dim:       2,
						ValidData: valid,
						Data:      &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vectors}},
					}},
				},
			},
		}}
	}
	sub0 := sub([]int64{10, 20, 30}, []bool{false, true, false}, []float32{20, 20})
	sub1 := sub([]int64{40, 50}, []bool{false, false}, nil)
	rankResult := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{50, 10, 30}}}},
		Scores:     []float32{0.9, 0.8, 0.7},
	}}

	elementLevel := false
	out, err := s.assemble(elementLevel, []*milvuspb.SearchResults{sub0, sub1}, rankResult)
	s.Require().NoError(err)
	result := out
	s.Require().Len(result.GetFieldsData(), 2)

	pk := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
	s.Equal([]int64{50, 10, 30}, pk)
	s.Equal(3, cap(pk))

	// Every picked row is null: the vector payload stays unset, as when the
	// columns were built from nil.
	field := result.GetFieldsData()[1]
	s.Equal([]bool{false, false, false}, typeutil.GetFieldDataValidData(field))
	s.Nil(field.GetVectors().GetData())
}

func (s *SearchNodeSuite) TestComputeFieldIdxsByOriginalOrderUsesAscendingRowsAndPreservesOutputOrder() {
	rowIdxs := []int64{5, 1, 4, 2}
	calls := make([]int64, 0, len(rowIdxs))

	fieldIdxs := computeFieldIdxsByOriginalOrder(rowIdxs, func(rowIdx int64) []int64 {
		calls = append(calls, rowIdx)
		return []int64{rowIdx + 100}
	})

	s.Equal([]int64{1, 2, 4, 5}, calls)
	s.Equal([][]int64{{105}, {101}, {104}, {102}}, fieldIdxs)
}

func (s *SearchNodeSuite) TestComputeFieldIdxsByOriginalOrderCopiesSharedComputeBuffer() {
	rowIdxs := []int64{5, 1, 4, 2}
	shared := []int64{0, 0}

	fieldIdxs := computeFieldIdxsByOriginalOrder(rowIdxs, func(rowIdx int64) []int64 {
		shared[0] = rowIdx + 100
		shared[1] = rowIdx + 200
		return shared
	})

	s.Equal([][]int64{{105, 205}, {101, 201}, {104, 204}, {102, 202}}, fieldIdxs)
}

func (s *SearchNodeSuite) TestHybridAssembleOp_ElementLevelHybridUsesNativeCandidateKey() {
	reduced := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{10, 10, 20}},
				},
			},
			Scores:         []float32{0.8, 0.9, 0.7},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 2, 1}},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "value",
					FieldId:   101,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{100, 200, 300}},
							},
						},
					},
				},
			},
		},
	}
	rankResult := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       2,
			Topks:      []int64{2},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{10, 20}},
				},
			},
			Scores:         []float32{0.99, 0.88},
			ElementIndices: &schemapb.LongArray{Data: []int64{2, 1}},
		},
	}

	elementLevel := true
	out, err := s.assemble(elementLevel, []*milvuspb.SearchResults{reduced}, rankResult)
	s.Require().NoError(err)

	result := out
	s.Equal([]int64{10, 20}, result.GetIds().GetIntId().GetData())
	s.Equal([]int64{2, 1}, result.GetElementIndices().GetData())
	s.Equal([]float32{0.99, 0.88}, result.GetScores())
	s.Equal([]int64{200, 300}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

func (s *SearchNodeSuite) TestHybridAssembleOp_ElementLevelHybridUsesStringCandidateKey() {
	reduced := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries:     1,
			TopK:           3,
			Topks:          []int64{3},
			Ids:            testSearchResultStringIDs("row-a", "row-a", "row-b"),
			Scores:         []float32{0.8, 0.9, 0.7},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 2, 1}},
			FieldsData: []*schemapb.FieldData{{
				Type:      schemapb.DataType_Int64,
				FieldName: "value",
				FieldId:   101,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{Data: []int64{100, 200, 300}},
					},
				}},
			}},
		},
	}
	rankResult := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries:     1,
			TopK:           2,
			Topks:          []int64{2},
			Ids:            testSearchResultStringIDs("row-a", "row-b"),
			Scores:         []float32{0.99, 0.88},
			ElementIndices: &schemapb.LongArray{Data: []int64{2, 1}},
		},
	}

	elementLevel := true
	out, err := s.assemble(elementLevel, []*milvuspb.SearchResults{reduced}, rankResult)
	s.Require().NoError(err)

	result := out
	s.Equal([]string{"row-a", "row-b"}, result.GetIds().GetStrId().GetData())
	s.Equal([]int64{2, 1}, result.GetElementIndices().GetData())
	s.Equal([]float32{0.99, 0.88}, result.GetScores())
	s.Equal([]int64{200, 300}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

func (s *SearchNodeSuite) TestHybridAssembleOp_ValidatesNativeElementIndices() {
	reduced := func(elementIndices *schemapb.LongArray) *milvuspb.SearchResults {
		return &milvuspb.SearchResults{Results: &schemapb.SearchResultData{
			NumQueries:     1,
			TopK:           1,
			Topks:          []int64{1},
			Ids:            testSearchResultIDs(10),
			Scores:         []float32{0.8},
			ElementIndices: elementIndices,
			FieldsData: []*schemapb.FieldData{{
				Type:      schemapb.DataType_Int64,
				FieldName: "value",
				FieldId:   101,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{100}}},
				}},
			}},
		}}
	}
	ranked := func(elementIndices *schemapb.LongArray) *milvuspb.SearchResults {
		return &milvuspb.SearchResults{Results: &schemapb.SearchResultData{
			NumQueries:     1,
			TopK:           1,
			Topks:          []int64{1},
			Ids:            testSearchResultIDs(10),
			Scores:         []float32{0.9},
			ElementIndices: elementIndices,
		}}
	}
	elementLevel := true

	tests := []struct {
		name             string
		reducedElements  *schemapb.LongArray
		rerankedElements *schemapb.LongArray
		errorContains    string
	}{
		{
			name:             "sub-result missing element indices",
			rerankedElements: &schemapb.LongArray{Data: []int64{0}},
			errorContains:    "sub-result[0] is missing element_indices",
		},
		{
			name:             "sub-result element indices too short",
			reducedElements:  &schemapb.LongArray{},
			rerankedElements: &schemapb.LongArray{Data: []int64{0}},
			errorContains:    "element_indices length 0 is less than ids length 1",
		},
		{
			name:            "reranked result missing element indices",
			reducedElements: &schemapb.LongArray{Data: []int64{0}},
			errorContains:   "reranked result is missing element_indices",
		},
		{
			name:             "reranked element indices too short",
			reducedElements:  &schemapb.LongArray{Data: []int64{0}},
			rerankedElements: &schemapb.LongArray{},
			errorContains:    "missing element index for reranked row 0",
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			_, err := s.assemble(elementLevel, []*milvuspb.SearchResults{reduced(test.reducedElements)},
				ranked(test.rerankedElements),
			)
			s.ErrorContains(err, test.errorContains)
			s.ErrorIs(err, merr.ErrServiceInternal)
		})
	}
}

func (s *SearchNodeSuite) TestOrganizeOp() {
	spec := frame.OrganizeFieldsSpec{
		PrimaryField: &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		CollectionID: 1,
	}
	fields := []*schemapb.FieldData{
		{
			Type:      schemapb.DataType_Int64,
			FieldName: "pk",
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
						},
					},
				},
			},
		}, {
			Type:      schemapb.DataType_Int64,
			FieldName: "int64",
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
						},
					},
				},
			},
		},
	}

	ids := []*schemapb.IDs{
		{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{1, 4, 5, 9, 10},
				},
			},
		},
		{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{5, 6, 7, 8, 9, 10},
				},
			},
		},
	}
	ret, err := organizeFields([]*schemapb.SearchResultData{{Ids: ids[0]}, {Ids: ids[1]}}, &frame.FieldBatch{Fields: fields}, spec, false)
	s.Require().NoError(err)
	for i, d := range ret {
		s.Equal(ids[i].GetIntId().GetData(), d.GetFieldsData()[1].GetScalars().GetLongData().GetData())
	}
}

func (s *SearchNodeSuite) TestMergeIDsFunc() {
	{
		ids1 := &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{1, 2, 3, 5},
				},
			},
		}

		ids2 := &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{1, 2, 4, 5, 6},
				},
			},
		}
		rets := []*milvuspb.SearchResults{
			{
				Results: &schemapb.SearchResultData{
					Ids: ids1,
				},
			},
			{
				Results: &schemapb.SearchResultData{
					Ids: ids2,
				},
			},
		}
		allIDs := mergeIDs(testSearchData(rets))
		sortedIds := allIDs.GetIntId().GetData()
		slices.Sort(sortedIds)
		s.Equal(sortedIds, []int64{1, 2, 3, 4, 5, 6})
	}
	{
		ids1 := &schemapb.IDs{
			IdField: &schemapb.IDs_StrId{
				StrId: &schemapb.StringArray{
					Data: []string{"a", "b", "e"},
				},
			},
		}

		ids2 := &schemapb.IDs{
			IdField: &schemapb.IDs_StrId{
				StrId: &schemapb.StringArray{
					Data: []string{"a", "b", "c", "d"},
				},
			},
		}
		rets := []*milvuspb.SearchResults{
			{
				Results: &schemapb.SearchResultData{
					Ids: ids1,
				},
			},
		}
		rets = append(rets, &milvuspb.SearchResults{
			Results: &schemapb.SearchResultData{
				Ids: ids2,
			},
		})
		allIDs := mergeIDs(testSearchData(rets))
		sortedIds := allIDs.GetStrId().GetData()
		slices.Sort(sortedIds)
		s.Equal(sortedIds, []string{"a", "b", "c", "d", "e"})
	}
}

// TestPickFieldDataWithNullableSparseVector tests PickFieldData with nullable sparse vector fields.
// This test ensures that when reordering query results (which may return in different order than requested),
// nullable sparse vectors are correctly handled using FieldDataIdxComputer to map row indices to data indices.
func (s *SearchNodeSuite) TestPickFieldDataWithNullableSparseVector() {
	// Scenario: Search returns IDs [3, 1, 2], but Query returns them in order [1, 2, 3]
	// with a nullable sparse vector where row 1 (middle) is null.
	// PickFieldData should correctly reorder the data to match search result order.

	// Search result IDs (the order we want)
	searchIDs := &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{
				Data: []int64{3, 1, 2}, // Want this order in final result
			},
		},
	}

	// Query returns data in different order: [1, 2, 3]
	// pkOffset maps each PK to its position in the query result
	pkOffset := map[any]int{
		int64(1): 0, // PK 1 is at index 0 in query result
		int64(2): 1, // PK 2 is at index 1 in query result
		int64(3): 2, // PK 3 is at index 2 in query result
	}

	// Create sparse vector data for 3 rows, but row index 1 (PK=2) is null
	// ValidData: [true, false, true] means row 0 and 2 have data, row 1 is null
	// Contents only has 2 entries (for the non-null rows)
	sparseContent0, _ := testutils.GenerateSparseFloatVectorsData(1)
	sparseContent2, _ := testutils.GenerateSparseFloatVectorsData(1)

	queryFields := []*schemapb.FieldData{
		{
			Type:      schemapb.DataType_Int64,
			FieldName: "pk",
			FieldId:   100,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: []int64{1, 2, 3}, // Query result order
						},
					},
				},
			},
		},
		{
			Type:      schemapb.DataType_SparseFloatVector,
			FieldName: "sparse_vec",
			FieldId:   101,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					ValidData: []bool{true, false, true}, // Row 1 is null
					Dim:       700,
					Data: &schemapb.VectorField_SparseFloatVector{
						SparseFloatVector: &schemapb.SparseFloatArray{
							Dim:      700,
							Contents: [][]byte{sparseContent0[0], sparseContent2[0]}, // Only 2 entries for non-null rows
						},
					},
				},
			},
		},
	}

	// Call PickFieldData - this should NOT panic
	result, err := PickFieldData(searchIDs, pkOffset, queryFields, nil, 12345)
	s.NoError(err)
	s.NotNil(result)
	s.Len(result, 2)

	// Verify PK field is reordered correctly: [3, 1, 2]
	pkData := result[0].GetScalars().GetLongData().GetData()
	s.Equal([]int64{3, 1, 2}, pkData)

	// Verify sparse vector ValidData is reordered correctly
	// Original ValidData: [true, false, true] for rows [1, 2, 3]
	// After reorder to [3, 1, 2]: ValidData should be [true, true, false]
	sparseValidData := typeutil.GetFieldDataValidData(result[1])
	s.Equal([]bool{true, true, false}, sparseValidData)

	// Verify sparse vector Contents has correct number of entries (2 non-null values)
	sparseContents := result[1].GetVectors().GetSparseFloatVector().GetContents()
	s.Len(sparseContents, 2)
}

// TestPickFieldDataWithAllNullSparseVector tests PickFieldData when all sparse vector values are null.
func (s *SearchNodeSuite) TestPickFieldDataWithAllNullSparseVector() {
	searchIDs := &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{
				Data: []int64{2, 1},
			},
		},
	}

	pkOffset := map[any]int{
		int64(1): 0,
		int64(2): 1,
	}

	queryFields := []*schemapb.FieldData{
		{
			Type:      schemapb.DataType_Int64,
			FieldName: "pk",
			FieldId:   100,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: []int64{1, 2},
						},
					},
				},
			},
		},
		{
			Type:      schemapb.DataType_SparseFloatVector,
			FieldName: "sparse_vec",
			FieldId:   101,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					ValidData: []bool{false, false}, // All null
					Dim:       700,
					Data: &schemapb.VectorField_SparseFloatVector{
						SparseFloatVector: &schemapb.SparseFloatArray{
							Dim:      700,
							Contents: [][]byte{}, // Empty - all null
						},
					},
				},
			},
		},
	}

	result, err := PickFieldData(searchIDs, pkOffset, queryFields, nil, 12345)
	s.NoError(err)
	s.NotNil(result)

	// All should still be null after reorder
	sparseValidData := typeutil.GetFieldDataValidData(result[1])
	s.Equal([]bool{false, false}, sparseValidData)
	s.Len(result[1].GetVectors().GetSparseFloatVector().GetContents(), 0)
}

func (s *SearchNodeSuite) TestPickFieldDataWithNullableSparseVectorMissingValidData() {
	searchIDs := &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{Data: []int64{2, 1}},
		},
	}
	pkOffset := map[any]int{
		int64(1): 0,
		int64(2): 1,
	}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
			},
			{
				FieldID:  101,
				Name:     "sparse_vec",
				DataType: schemapb.DataType_SparseFloatVector,
				Nullable: true,
			},
		},
	}
	queryFields := []*schemapb.FieldData{
		{
			Type:      schemapb.DataType_Int64,
			FieldName: "pk",
			FieldId:   100,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{Data: []int64{1, 2}},
					},
				},
			},
		},
		{
			Type:      schemapb.DataType_SparseFloatVector,
			FieldName: "sparse_vec",
			FieldId:   101,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Data: &schemapb.VectorField_SparseFloatVector{
						SparseFloatVector: &schemapb.SparseFloatArray{},
					},
				},
			},
		},
	}

	result, err := PickFieldData(searchIDs, pkOffset, queryFields, schema, 12345)
	s.NoError(err)
	s.Equal([]int64{2, 1}, result[0].GetScalars().GetLongData().GetData())
	s.Equal([]bool{false, false}, typeutil.GetFieldDataValidData(result[1]))
	s.Empty(result[1].GetVectors().GetSparseFloatVector().GetContents())
}
