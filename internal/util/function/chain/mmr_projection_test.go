// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package chain

import (
	"context"
	"math"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMMRProjectionWindow(t *testing.T) {
	paramtable.Init()
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	rows := PhysicalRows{
		Segments: []int64{1, 2, 3, 4, 5, 6, 7},
		Offsets:  []int64{10, 20, 30, 40, 50, 60, 70},
	}
	input := &schemapb.SearchResultData{
		NumQueries: 4, TopK: 4, Topks: []int64{4, 0, 1, 2},
		Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5, 6, 7}}}},
		Scores: []float32{0.1, 0.8, 0.9, 0.7, 0.4, 0.2, 0.6},
	}
	df, err := FromSearchResultDataWithRows(input, alloc, nil, &rows)
	require.NoError(t, err)
	defer df.Release()

	// The two non-trivial windows cost (3 + 1) * dim(2) = 8 operations.
	for _, tc := range []struct {
		name        string
		lambda      float64
		limit       int64
		budget      int64
		reads       int
		cancel      bool
		page        *LimitOp
		wantOffsets []int64
	}{
		{"materialize ranked windows", 0.5, 2, 8, 1, false, nil, []int64{30, 40, 50, 70, 60}},
		{"over budget before read", 0.5, 2, 7, 0, false, nil, nil},
		{"pure relevance", 1, 2, 8, 0, false, nil, []int64{30, 20, 50, 70, 60}},
		{"first only", 0.5, 1, 8, 0, false, nil, []int64{30, 50, 70}},
		{"cancel after read", 0.5, 2, 8, 1, true, nil, nil},
		{"adjacent limit", 0.5, 0, 8, 0, false, NewLimitOp(1, 0), []int64{30, 50, 70}},
		{"offset past explicit MMR limit", 0.5, 2, 8, 0, false, NewLimitOp(1, 2), []int64{}},
		{"offset past all windows", 0.5, 0, 8, 0, false, NewLimitOp(1, math.MaxInt64), []int64{}},
		{"empty page still charged", 0.5, 0, 7, 0, false, NewLimitOp(1, math.MaxInt64), nil},
		{"offset past last query only", 0.5, 0, 8, 1, false, NewLimitOp(math.MaxInt64, 2), []int64{20}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			op, err := NewMMROp(MMRConfig{
				Fields: []MMRField{{Name: mmrTestField, Similarity: "COSINE", Weight: 1}}, CandidateSize: 3, SelectCount: tc.limit, MaxSimilarityOps: tc.budget,
				Lambda: tc.lambda, ScoreDescending: true, RelevanceMetric: "COSINE",
			})
			require.NoError(t, err)
			fc := NewFuncChainWithAllocator(alloc).SetStage(types.StageL2Rerank)
			fc.Add(op)
			if tc.page != nil {
				fc.Add(tc.page)
			}
			reads := 0
			fc.BindMMRProjection(mmrCollSchema().Fields[2:3], func(_ context.Context, hits *schemapb.SearchResultData, positions PhysicalRows, ids []int64) ([]*schemapb.FieldData, error) {
				require.Equal(t, []int64{102}, ids)
				reads++
				n := 5
				if tc.page != nil && tc.page.offset == 2 {
					n = 3
				}
				require.Equal(t, []int64{3, 0, 0, int64(n - 3)}, hits.GetTopks())
				require.Equal(t, []float32{0.9, 0.8, 0.7, 0.6, 0.2}[:n], hits.GetScores())
				require.Equal(t, []int64{3, 2, 4, 7, 6}[:n], positions.Segments)
				require.Equal(t, []int64{30, 20, 40, 70, 60}[:n], positions.Offsets)
				if tc.cancel {
					cancel()
				}
				return []*schemapb.FieldData{{
					Type: schemapb.DataType_FloatVector, FieldName: mmrTestField, FieldId: 102,
					Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
						Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{
							Data: []float32{1, 0, 1, 0, 0, 1, 1, 1, 0, 1}[:n*2],
						}},
					}},
				}}, nil
			})
			out, err := fc.ExecuteWithOptions(ctx, ExecuteOptions{EnableColumnPruning: true}, df)
			assert.Equal(t, tc.reads, reads)
			if tc.cancel {
				require.ErrorIs(t, err, context.Canceled)
				return
			}
			if tc.budget < 8 {
				require.ErrorContains(t, err, "maxSimilarityOps")
				return
			}
			require.NoError(t, err)
			defer out.Release()
			projected, err := ExportPhysicalRows(out)
			require.NoError(t, err)
			assert.Equal(t, tc.wantOffsets, projected.Offsets)
		})
	}
}

func TestMMRProjectionOnlyPushesAdjacentLimit(t *testing.T) {
	paramtable.Init()
	for _, withSort := range []bool{false, true} {
		op, err := NewMMROp(MMRConfig{
			Fields: []MMRField{{Name: mmrTestField, Similarity: "COSINE", Weight: 1}}, Lambda: 0.5, CandidateSize: 100, SelectCount: 20,
		})
		require.NoError(t, err)
		fc := NewFuncChainWithAllocator(memory.DefaultAllocator).SetStage(types.StageL2Rerank).Add(op)
		if withSort {
			fc.Sort(types.ScoreFieldName, false, types.IDFieldName)
		}
		fc.LimitWithOffset(5, 3)
		fc.BindMMRProjection(mmrCollSchema().Fields[2:3], nil)
		if withSort {
			assert.Equal(t, 20, op.prefixSize(100))
		} else {
			assert.Equal(t, 8, op.prefixSize(100))
			assert.Equal(t, 6, op.prefixSize(6))
			assert.Zero(t, op.prefixSize(3))
		}
	}
}

func TestMMRProjectionSparseBudgetAppliesToEmptyPage(t *testing.T) {
	paramtable.Init()
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	input := &schemapb.SearchResultData{
		NumQueries: 1, TopK: 2, Topks: []int64{2}, Scores: []float32{0.9, 0.8},
		Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
	}
	rows := &PhysicalRows{Segments: []int64{10, 10}, Offsets: []int64{2, 3}}
	df, err := FromSearchResultDataWithRows(input, alloc, nil, rows)
	require.NoError(t, err)
	defer df.Release()
	op, err := NewMMROp(MMRConfig{
		Fields: []MMRField{{Name: mmrTestField, Similarity: "IP", Weight: 1}}, Lambda: 0.5, CandidateSize: 2, MaxSimilarityOps: 2,
	})
	require.NoError(t, err)
	fc := NewFuncChainWithAllocator(alloc).SetStage(types.StageL2Rerank).Add(op).LimitWithOffset(1, 2)
	field := &schemapb.FieldSchema{Name: mmrTestField, DataType: schemapb.DataType_SparseFloatVector}
	fc.BindMMRProjection([]*schemapb.FieldSchema{field}, func(context.Context, *schemapb.SearchResultData, PhysicalRows, []int64) ([]*schemapb.FieldData, error) {
		// Two nonzeros plus one pair cost three operations on every page.
		row := typeutil.CreateSparseFloatRow([]uint32{3}, []float32{1})
		return []*schemapb.FieldData{{
			Type: field.DataType, FieldName: mmrTestField,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{
					Contents: [][]byte{row, row},
				}},
			}},
		}}, nil
	})
	_, err = fc.Execute(df)
	require.ErrorContains(t, err, "maxSimilarityOps")
}

func TestMMRProjectionMultipleFields(t *testing.T) {
	paramtable.Init()
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	data := &schemapb.SearchResultData{
		NumQueries: 4, TopK: 3, Topks: []int64{3, 0, 1, 2},
		Scores: []float32{0.7, 0.9, 0.8, 0.5, 0.2, 0.6},
		Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5, 6}}}},
	}
	rows := PhysicalRows{Segments: []int64{7, 7, 7, 8, 9, 9}, Offsets: []int64{1, 2, 3, 4, 5, 6}}
	df, err := FromSearchResultDataWithRows(data, alloc, nil, &rows)
	require.NoError(t, err)
	defer df.Release()

	// The schema includes an unweighted column that must never be read.
	schema := append(mmrCollSchema().Fields[2:], &schemapb.FieldSchema{
		FieldID: 104, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector,
	})
	dense := &schemapb.FieldData{
		Type: schemapb.DataType_FloatVector, FieldId: 102, FieldName: mmrTestField,
		Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
			Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{
				Data: []float32{1, 0, 0, 1, 1, 0, 1, 0, 0, 1},
			}},
		}},
	}
	a := typeutil.CreateSparseFloatRow([]uint32{1}, []float32{1})
	b := typeutil.CreateSparseFloatRow([]uint32{2}, []float32{1})
	sparse := &schemapb.FieldData{
		Type: schemapb.DataType_SparseFloatVector, FieldId: 104, FieldName: "sparse",
		Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
			Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{
				Contents: [][]byte{a, a, b, a, b},
			}},
		}},
	}
	// Dense costs 2*(3+1)=8 and sparse costs (6+3)+(2+1)=12.
	both := []*schemapb.FieldData{dense, sparse}
	sparseOnly := []*schemapb.FieldData{sparse}
	for _, tc := range []struct {
		name     string
		lambda   float64
		budget   int64
		limit    int64
		wantIDs  []int64
		returned []*schemapb.FieldData
		wantRows []int64
		wantErr  string
	}{
		{"fields returned in reverse order", 0, 20, 3, []int64{104, 102}, both, []int64{2, 1, 3, 4, 6, 5}, ""},
		{"fixed cost rejected before read", 0, 7, 3, nil, nil, nil, "maxSimilarityOps"},
		{"combined cost exceeds budget", 0, 19, 3, []int64{104, 102}, both, nil, "maxSimilarityOps"},
		{"first row reads only sparse", 0, 20, 1, []int64{104}, sparseOnly, []int64{2, 4, 6}, ""},
		{"pure relevance reads only sparse", 1, 20, 3, []int64{104}, sparseOnly, []int64{2, 3, 1, 4, 6, 5}, ""},
		{"pure relevance over budget", 1, 19, 3, []int64{104}, sparseOnly, nil, "maxSimilarityOps"},
		{"missing second field releases first", 0, 20, 3, []int64{104, 102}, sparseOnly, nil, "missing or invalid projected field"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op, err := NewMMROp(MMRConfig{
				Fields: []MMRField{
					{Name: "sparse", Similarity: "IP", Weight: 0.8},
					{Name: mmrTestField, Similarity: "COSINE", Weight: 0.2},
				},
				CandidateSize: 3, Lambda: tc.lambda, ScoreDescending: true, MaxSimilarityOps: tc.budget,
			})
			require.NoError(t, err)
			fc := NewFuncChainWithAllocator(alloc).SetStage(types.StageL2Rerank).Add(op).LimitWithOffset(tc.limit, 0)
			calls := 0
			fc.BindMMRProjection(schema, func(_ context.Context, page *schemapb.SearchResultData, hits PhysicalRows, ids []int64) ([]*schemapb.FieldData, error) {
				calls++
				require.Equal(t, tc.wantIDs, ids)
				require.Equal(t, []int64{3, 0, 0, 2}, page.GetTopks())
				require.Equal(t, []int64{2, 3, 1, 6, 5}, hits.Offsets)
				return tc.returned, nil
			})
			out, err := fc.ExecuteWithOptions(context.Background(), ExecuteOptions{EnableColumnPruning: true}, df)
			require.Equal(t, min(1, len(tc.wantIDs)), calls)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			defer out.Release()
			got, err := ExportPhysicalRows(out)
			require.NoError(t, err)
			require.Equal(t, tc.wantRows, got.Offsets)
		})
	}
}

func TestMMRProjectionMixedVisibility(t *testing.T) {
	paramtable.Init()
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	data := &schemapb.SearchResultData{
		NumQueries: 4, TopK: 3, Topks: []int64{2, 3, 2, 3},
		Scores: []float32{2, 1, 3, 2, 1, 2, 1, 3, 2, 1},
		Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}}}},
	}
	rows := PhysicalRows{Segments: make([]int64, 10), Offsets: data.Ids.GetIntId().Data}
	df, err := FromSearchResultDataWithRows(data, alloc, nil, &rows)
	require.NoError(t, err)
	defer df.Release()
	schema := mmrCollSchema().Fields[2:]
	schema[1] = &schemapb.FieldSchema{FieldID: 103, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector}
	a := typeutil.CreateSparseFloatRow([]uint32{1}, []float32{1})
	b := typeutil.CreateSparseFloatRow([]uint32{2}, []float32{1})
	// Eight pairs cost 16 dense operations plus 24 sparse, including the
	// two queries that have no results left at offset 2.
	for _, tc := range []struct {
		name       string
		budget     int64
		sparseOnly bool
	}{
		{"dense reads only visible queries", 40, false},
		{"invisible sparse rows are still charged", 39, false},
		{"all variable fields share one read", 24, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := []MMRField{{Name: "sparse", Similarity: "IP", Weight: 1}}
			if !tc.sparseOnly {
				fields[0].Weight = 0.5
				fields = append(fields, MMRField{Name: mmrTestField, Similarity: "COSINE", Weight: 0.5})
			}
			op, err := NewMMROp(MMRConfig{Fields: fields, CandidateSize: 3, ScoreDescending: true, MaxSimilarityOps: tc.budget})
			require.NoError(t, err)
			fc := NewFuncChainWithAllocator(alloc).SetStage(types.StageL2Rerank).Add(op).LimitWithOffset(1, 2)
			var reads [][]int64
			fc.BindMMRProjection(schema, func(_ context.Context, page *schemapb.SearchResultData, hits PhysicalRows, ids []int64) ([]*schemapb.FieldData, error) {
				reads = append(reads, ids)
				var result []*schemapb.FieldData
				switch {
				case tc.sparseOnly:
					require.Equal(t, data.Topks, page.Topks)
					require.Equal(t, rows.Offsets, hits.Offsets)
				case len(ids) > 1:
					require.Equal(t, []int64{0, 3, 0, 3}, page.Topks)
					require.Equal(t, []int64{3, 4, 5, 8, 9, 10}, hits.Offsets)
					result = append(result, &schemapb.FieldData{
						FieldId: 102, FieldName: mmrTestField, Type: schemapb.DataType_FloatVector,
						Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
							Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, 12)}},
						}},
					})
				default:
					require.Equal(t, []int64{2, 0, 2, 0}, page.Topks)
					require.Equal(t, []int64{1, 2, 6, 7}, hits.Offsets)
				}
				values := make([][]byte, len(hits.Offsets))
				for i, pos := range hits.Offsets {
					values[i] = a
					if pos == 5 || pos == 9 {
						values[i] = b
					}
				}
				return append(result, &schemapb.FieldData{
					FieldId: 103, FieldName: "sparse", Type: schemapb.DataType_SparseFloatVector,
					Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
						Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{Contents: values}},
					}},
				}), nil
			})
			out, err := fc.ExecuteWithOptions(context.Background(), ExecuteOptions{EnableColumnPruning: true}, df)
			if tc.sparseOnly {
				require.Equal(t, [][]int64{{103}}, reads)
			} else {
				require.ElementsMatch(t, [][]int64{{103, 102}, {103}}, reads)
			}
			if tc.budget == 39 {
				require.ErrorContains(t, err, "maxSimilarityOps")
				return
			}
			require.NoError(t, err)
			defer out.Release()
			got, err := ExportPhysicalRows(out)
			require.NoError(t, err)
			require.Equal(t, []int64{4, 10}, got.Offsets)
		})
	}
}
