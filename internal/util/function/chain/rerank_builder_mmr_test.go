/*
 * # Licensed to the LF AI & Data foundation under one
 * # or more contributor license agreements. See the NOTICE file
 * # distributed with this work for additional information
 * # regarding copyright ownership. The ASF licenses this file
 * # to you under the Apache License, Version 2.0 (the
 * # "License"); you may not use this file except in compliance
 * # with the License. You may obtain a copy of the License at
 * #
 * #     http://www.apache.org/licenses/LICENSE-2.0
 * #
 * # Unless required by applicable law or agreed to in writing, software
 * # distributed under the License is distributed on an "AS IS" BASIS,
 * # WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * # See the License for the specific language governing permissions and
 * # limitations under the License.
 */

package chain

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestMMRPreservesUpstreamTiesAtWindowBoundary(t *testing.T) {
	// The local vLLM fixture does not use a server-configured credential.
	t.Setenv("MILVUSAI_", "")
	paramtable.Init()
	schema := mmrCollSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 104, Name: "text", DataType: schemapb.DataType_VarChar})
	// Both rerankers turn the three merged scores [.8, .7, .4] into
	// [.4, .7, .4]. The smaller PK must win the tie for the last window slot.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":0.4},{"index":1,"relevance_score":0.7},{"index":2,"relevance_score":0.4}]}`))
	}))
	defer server.Close()
	for _, upstream := range []*schemapb.FunctionSchema{
		{Type: schemapb.FunctionType_Rerank, InputFieldNames: []string{"ts"}, Params: []*commonpb.KeyValuePair{
			{Key: "reranker", Value: "decay"},
			{Key: "function", Value: "gauss"},
			{Key: "origin", Value: "0"},
			{Key: "scale", Value: "1"},
		}},
		{Type: schemapb.FunctionType_Rerank, InputFieldNames: []string{"text"}, Params: []*commonpb.KeyValuePair{
			{Key: "reranker", Value: "model"},
			{Key: "provider", Value: "vllm"},
			{Key: "endpoint", Value: server.URL},
			{Key: "queries", Value: `["first","second"]`},
		}},
	} {
		t.Run(upstream.Params[0].Value, func(t *testing.T) {
			pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer pool.AssertSize(t, 0)
			frame := func(topks, ids, timestamps []int64, scores []float32) *DataFrame {
				data := &schemapb.SearchResultData{
					NumQueries: 2, Topks: topks, Scores: scores,
					Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
					FieldsData: []*schemapb.FieldData{
						jsonProjectorTestInt64Field(101, "ts", timestamps),
						{
							FieldId: 104, FieldName: "text", Type: schemapb.DataType_VarChar,
							Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
								Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: make([]string, len(ids))}},
							}},
						},
					},
				}
				plan := testDataFrameInputPlan(data, upstream.InputFieldNames...)
				df, err := FromSearchResultDataWithRows(data, pool, plan, &PhysicalRows{Segments: make([]int64, len(ids)), Offsets: ids})
				require.NoError(t, err)
				return df
			}
			// The first query has an empty route. The second merges a shared hit.
			left := frame([]int64{0, 2}, []int64{6, 5}, []int64{1, 0}, []float32{.8, .7})
			defer left.Release()
			right := frame([]int64{3, 2}, []int64{3, 2, 1, 6, 4}, []int64{1, 0, 0, 1, 0}, []float32{.8, .7, .4, .6, .4})
			defer right.Release()
			params := NewSearchParams(2, 2, 0, -1)
			params.AnnsFields = []string{mmrTestField, "vec2"}
			score := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{
				upstream, mmrFunction(map[string]string{"lambda": "1", "candidate_size": "2"}),
			}}
			fc, err := BuildRerankChain(schema, score, []string{"IP", "IP"}, params, pool)
			require.NoError(t, err)
			fc.BindMMRProjection(schema.Fields[2:3], nil)
			out, err := fc.ExecuteWithOptions(context.Background(), ExecuteOptions{EnableColumnPruning: true}, left, right)
			require.NoError(t, err)
			defer out.Release()
			result, err := ToSearchResultData(out)
			require.NoError(t, err)
			require.Equal(t, []int64{2, 2}, result.GetTopks())
			require.Equal(t, []int64{2, 1, 5, 4}, result.GetIds().GetIntId().GetData())
			require.Equal(t, []float32{.7, .4, .7, .4}, result.GetScores())
			hits, err := ExportPhysicalRows(out)
			require.NoError(t, err)
			require.Equal(t, result.GetIds().GetIntId().GetData(), hits.Offsets)
		})
	}
}

func TestMMRImplicitFusionRetainsBestHit(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name       string
		metrics    []string
		rewritten  []bool
		left       []float32 // IDs 1, 2
		right      []float32 // IDs 2, 1
		wantIDs    []int64
		wantScores []float32
		wantRoutes []int
	}{
		{
			name: "L2", metrics: []string{"L2", "L2"},
			left: []float32{0.1, 0.2}, right: []float32{0.3, 0.9},
			wantIDs: []int64{1, 2}, wantScores: []float32{0.1, 0.2}, wantRoutes: []int{0, 0},
		},
		{
			name: "later route has closer hits", metrics: []string{"L2", "L2"},
			left: []float32{0.4, 0.9}, right: []float32{0.1, 0.2},
			wantIDs: []int64{2, 1}, wantScores: []float32{0.1, 0.2}, wantRoutes: []int{1, 1},
		},
		{
			name: "IP keeps first on ties", metrics: []string{"IP", "IP"},
			left: []float32{0.8, 0.2}, right: []float32{0.9, 0.8},
			wantIDs: []int64{2, 1}, wantScores: []float32{0.9, 0.8}, wantRoutes: []int{1, 0},
		},
		{
			name: "mixed distances and similarities", metrics: []string{"L2", "IP"},
			left: []float32{0, 1}, right: []float32{0.7, 0.3},
			wantIDs: []int64{1, 2}, wantScores: []float32{1, 0.7}, wantRoutes: []int{0, 1},
		},
		{
			name: "rewritten distances", metrics: []string{"L2", "L2"}, rewritten: []bool{true, false},
			left: []float32{0.8, 0.2}, right: []float32{0, 1},
			wantIDs: []int64{2, 1}, wantScores: []float32{1, 0.8}, wantRoutes: []int{1, 0},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer pool.AssertSize(t, 0)
			left := mmrFloatDF(t, pool, []int64{1, 2}, tc.left, [][]float32{{1, 0}, {1, 0}}, []int64{2})
			defer left.Release()
			right := mmrFloatDF(t, pool, []int64{2, 1}, tc.right, [][]float32{{0, 1}, {0, 1}}, []int64{2})
			defer right.Release()
			params := NewSearchParams(1, 2, 0, -1)
			params.AnnsFields = []string{mmrTestField, "vec2"}
			params.ScoresRewritten = tc.rewritten
			score := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{
				mmrFunction(map[string]string{"lambda": "1"}),
			}}
			fc, err := BuildRerankChain(mmrCollSchema(), score, tc.metrics, params, pool)
			require.NoError(t, err)
			out, err := fc.ExecuteWithContext(context.Background(), left, right)
			require.NoError(t, err)
			defer out.Release()
			require.Equal(t, tc.wantIDs, mmrIDs(t, out)[0])
			require.Equal(t, tc.wantScores, out.Column(types.ScoreFieldName).Chunk(0).(*array.Float32).Float32Values())
			inputs := []*DataFrame{left, right}
			vectors := out.Column(mmrTestField).Chunk(0).(*array.Binary)
			for i, route := range tc.wantRoutes {
				require.Equal(t, inputs[route].Column(mmrTestField).Chunk(0).(*array.Binary).Value(0), vectors.Value(i))
			}
		})
	}
}

func TestMMRImplicitFusionUsesPhysicalRowsPerQuery(t *testing.T) {
	paramtable.Init()
	pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer pool.AssertSize(t, 0)
	schema := mmrCollSchema()
	plan := &DataFrameInputPlan{Inputs: []ResolvedChainInput{{
		LogicalName: mmrTestField, SourceFieldID: 102, FieldName: mmrTestField,
		DataType: schemapb.DataType_FloatVector, VectorField: schema.Fields[2],
	}}}
	frame := func(topks []int64, scores []float32, offsets []int64) *DataFrame {
		ids := make([]int64, len(scores))
		segments := make([]int64, len(scores))
		vectors := make([]float32, 0, len(scores)*2)
		for i, offset := range offsets {
			ids[i], segments[i] = 7, 99
			vectors = append(vectors, float32(offset), 1)
		}
		data := &schemapb.SearchResultData{
			NumQueries: 2, Topks: topks, Scores: scores,
			Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
			FieldsData: []*schemapb.FieldData{{
				Type: schemapb.DataType_FloatVector, FieldName: mmrTestField, FieldId: 102,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vectors}},
				}},
			}},
		}
		df, err := FromSearchResultDataWithRows(data, pool, plan, &PhysicalRows{Segments: segments, Offsets: offsets})
		require.NoError(t, err)
		return df
	}
	// Query 0 has an empty first route. Query 1 contains two distinct rows
	// with the same PK and one shared hit whose better score is on route 2.
	left := frame([]int64{0, 2}, []float32{0.4, 0.8}, []int64{3, 5})
	defer left.Release()
	right := frame([]int64{1, 1}, []float32{0.6, 0.1}, []int64{5, 5})
	defer right.Release()
	params := NewSearchParams(2, 2, 0, -1)
	params.AnnsFields = []string{mmrTestField, "vec2"}
	score := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{
		mmrFunction(map[string]string{"lambda": "1"}),
	}}
	fc, err := BuildRerankChain(schema, score, []string{"L2", "L2"}, params, pool)
	require.NoError(t, err)
	out, err := fc.ExecuteWithOptions(context.Background(), ExecuteOptions{EnableColumnPruning: true}, left, right)
	require.NoError(t, err)
	defer out.Release()
	hits, err := ExportPhysicalRows(out)
	require.NoError(t, err)
	require.Equal(t, []int64{5, 5, 3}, hits.Offsets)
	data, err := ToSearchResultData(out)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, data.GetTopks())
	require.Equal(t, []float32{0.6, 0.1, 0.4}, data.GetScores())
	require.Empty(t, data.GetFieldsData())
}
