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

package plan

import (
	"context"
	"slices"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	chaintypes "github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func searchData(keys ...int64) *schemapb.SearchResultData {
	scores := make([]float32, len(keys))
	for i := range scores {
		scores[i] = .9 - float32(i)*.1
	}
	return &schemapb.SearchResultData{NumQueries: 1, TopK: 2, Topks: []int64{int64(len(keys))}, Ids: ids(keys...), Scores: scores, AllSearchCount: 7}
}

func searchRows(keys ...int64) *internalpb.SearchResults {
	return &internalpb.SearchResults{Status: merr.Success(), MetricType: "IP", NumQueries: 1, TopK: 2, ScannedTotalBytes: 7, ScannedRemoteBytes: 2, ResultData: searchData(keys...)}
}

func searchShard(shape searchShape) *internalpb.SearchResults {
	r := searchRows(1, 2)
	if shape.agg {
		r.ResultData.GroupByFieldValues = []*schemapb.FieldData{longs(105, 7, 9)}
	} else if !shape.requery {
		r.ResultData.FieldsData = []*schemapb.FieldData{longs(101, 10, 20)}
	}
	if shape.hybrid {
		other := searchData(2, 3)
		if !shape.requery {
			other.FieldsData = []*schemapb.FieldData{longs(101, 20, 30)}
		}
		r.IsAdvanced = true
		r.SubResults = []*internalpb.SubSearchResults{
			{ReqIndex: 0, MetricType: "IP", NumQueries: 1, TopK: 2, ResultData: r.ResultData},
			{ReqIndex: 1, MetricType: "IP", NumQueries: 1, TopK: 2, ResultData: other},
		}
		r.ResultData = nil
	}
	return r
}

// The field-dependent hybrid case must actually use the shared retained
// column to change which hits survive the rank window.
func fieldRanker(t *testing.T, spec *frame.RerankSpec) {
	t.Helper()
	col := func(name string) *schemapb.FunctionChainExprArg {
		return &schemapb.FunctionChainExprArg{Arg: &schemapb.FunctionChainExprArg_Column{Column: &schemapb.FunctionChainColumnArg{Name: name}}}
	}
	repr, err := chain.ProtoChainToRepr(&schemapb.FunctionChain{
		Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
		Ops: []*schemapb.FunctionChainOp{
			{Op: chaintypes.OpTypeMerge, Params: map[string]*schemapb.FunctionParamValue{
				chain.MergeParamStrategy: {Value: &schemapb.FunctionParamValue_StringValue{StringValue: string(chain.MergeStrategyMax)}},
			}},
			{Op: chaintypes.OpTypeMap, Outputs: []string{chaintypes.ScoreFieldName}, Expr: &schemapb.FunctionChainExpr{
				Name: "num_combine", Args: []*schemapb.FunctionChainExprArg{col(chaintypes.ScoreFieldName), col("rank")},
			}},
			{Op: chaintypes.OpTypeSort, Inputs: []string{chaintypes.ScoreFieldName, chaintypes.IDFieldName}, Params: map[string]*schemapb.FunctionParamValue{
				"desc": {Value: &schemapb.FunctionParamValue_BoolValue{BoolValue: true}},
			}},
		},
	})
	require.NoError(t, err)
	spec.Chain = repr
	spec.InputPlan = &chain.DataFrameInputPlan{Inputs: []chain.ResolvedChainInput{
		{LogicalName: "rank", SourceFieldID: 104, FieldName: "rank", DataType: schemapb.DataType_Int64},
	}}
}

func TestLowerSearchShapes(t *testing.T) {
	for _, tc := range searchShapes {
		t.Run(tc.name, func(t *testing.T) {
			g := searchGraph(t, tc)
			e := testEnv()
			if tc.byField {
				fieldRanker(t, &g.paths()[g.Outputs[0]].rank.Spec)
			}
			row := searchShard(tc)
			before := proto.CloneOf(row)
			var traced []dag.NodeID
			e.TraceEnabled = true
			e.OnTrace = func(_ context.Context, name string, ids []dag.NodeID, values []any) {
				assert.Equal(t, "search", name)
				assert.Len(t, values, len(ids))
				traced = slices.Clone(ids)
			}
			defer mockey.Mock((*scanRuntime).SearchBatch).To(func(_ *scanRuntime, _ context.Context, p frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
				assert.Same(t, e.Binding, p.Binding)
				assert.Equal(t, tc.order, p.OrderBy)
				assert.Equal(t, tc.agg, p.Reduce.Aggregation)
				assert.Equal(t, tc.hybrid, p.Request.IsAdvanced)
				if !tc.requery && !tc.agg {
					assert.Equal(t, []int64{101}, p.Request.OutputFieldsId)
				} else {
					assert.Empty(t, p.Request.OutputFieldsId)
				}
				return []*internalpb.SearchResults{row}, []frame.ShardPlan{}, nil
			}).Build().UnPatch()
			reads := 0
			e.RequeryFunc = func(_ context.Context, meta frame.ExecutionMeta, keys *schemapb.IDs, names []string) (*frame.FieldBatch, segcore.StorageCost, error) {
				reads++
				assert.Same(t, e.Binding, meta.Binding)
				assert.NotNil(t, meta.Plans)
				if tc.byField {
					assert.ElementsMatch(t, []int64{1, 2, 3}, keys.GetIntId().Data)
				} else {
					assert.ElementsMatch(t, []int64{1, 2}, keys.GetIntId().Data)
				}
				fields := []*schemapb.FieldData{longs(100, 3, 2, 1), longs(101, 30, 20, 10)}
				if tc.byField || tc.order {
					assert.Equal(t, []string{"value", "rank"}, names)
					if tc.byField {
						fields = append(fields, longs(104, 9, 2, 1))
					} else {
						fields = append(fields, longs(104, 1, 2, 3))
					}
				} else {
					assert.Equal(t, []string{"value"}, names)
				}
				return &frame.FieldBatch{Source: frame.FieldsFromRetainedRead, Fields: fields}, segcore.StorageCost{ScannedTotalBytes: 4, ScannedRemoteBytes: 1}, nil
			}
			run := runGraph(t, g, e)
			resp := run.Outputs[0].(*frame.SearchResponse)
			require.Same(t, e.Binding, resp.Binding)
			require.Equal(t, "items", resp.Result.CollectionName)
			require.Equal(t, dag.Done, event(t, run.Trace, "search_wire").Status)
			require.Equal(t, run.Cost, resp.ScanCost)
			require.True(t, proto.Equal(before, row))
			if tc.requery {
				require.Equal(t, 1, reads)
				require.EqualValues(t, 11, resp.ScanCost.ScannedTotalBytes)
				require.EqualValues(t, 3, resp.ScanCost.ScannedRemoteBytes)
				require.NotNil(t, event(t, run.Trace, "requery").Profile)
			} else {
				require.Zero(t, reads)
			}
			data := resp.Result.Results
			if tc.agg {
				require.Equal(t, []int64{2}, data.GetAggTopks())
				require.Len(t, data.AggBuckets, 2)
				require.Contains(t, traced, dag.NodeID("agg"))
				return
			}
			require.Len(t, data.FieldsData, 1)
			require.Equal(t, "value", data.FieldsData[0].FieldName)
			wantIDs, wantValues := []int64{1, 2}, []int64{10, 20}
			if tc.hybrid || tc.order {
				wantIDs, wantValues = []int64{2, 1}, []int64{20, 10}
			}
			if tc.byField {
				wantIDs, wantValues = []int64{3, 2}, []int64{30, 20}
				require.InDelta(t, 7.2, data.Scores[0], 1e-5)
			}
			require.Equal(t, wantIDs, data.Ids.GetIntId().Data)
			require.Equal(t, wantValues, data.FieldsData[0].GetScalars().GetLongData().Data)
			require.Equal(t, []int64{2}, data.Topks)
			require.False(t, resp.ResultSizeInsufficient)
			if tc.byField {
				require.Equal(t, []dag.NodeID{"hybrid_search_reduce", "element_best_collapse", "requery", "organize_rank_data", "rerank", "organize_result", "end"}, traced)
			}
		})
	}
}

func TestLowerSearchStreamAndCachedEmbedding(t *testing.T) {
	e := testEnv()
	e.EnableReduceStream = true
	e.CachedEmbedding = &frame.PackedPlaceholder{Source: frame.PlaceholderFromEmbedding, CollectionID: 42, SchemaVersion: 3, Nq: 1, PlaceholderGroup: []byte("cached")}
	shape := searchShape{rerank: true}
	g := searchGraph(t, shape)
	p := g.paths()[g.Outputs[0]]
	p.rank.Spec.Chain = &chain.ChainRepr{Stage: chaintypes.StageL2Rerank}
	p.vector.Scores = []frame.ScoreInfo{{MetricType: "IP"}}
	p.vector.PartitionIDs = []int64{55}
	defer mockey.Mock((*scanRuntime).SearchStream).To(func(_ *scanRuntime, ctx context.Context, plan frame.CompiledSearchPlan, consume func(context.Context, *frame.SearchStreamBundle) (*frame.SearchFrame, error)) (*frame.SearchFrame, error) {
		assert.Equal(t, []int64{55}, plan.Request.PartitionIDs)
		assert.Equal(t, []byte("cached"), plan.Request.PlaceholderGroup)
		assert.EqualValues(t, 1<<14, plan.ReduceStreamChunkBytes)
		return consume(ctx, &frame.SearchStreamBundle{Stream: &testStream[*internalpb.SearchResults]{chunks: []*internalpb.SearchResults{searchShard(shape)}}})
	}).Build().UnPatch()
	run := runGraph(t, g, e)
	resp := run.Outputs[0].(*frame.SearchResponse)
	require.Equal(t, []int64{1, 2}, resp.Result.Results.Ids.GetIntId().Data)
	require.EqualValues(t, 7, resp.ScanCost.ScannedTotalBytes)
	require.Equal(t, dag.Done, event(t, run.Trace, "cached_embedding").Status)
	require.Equal(t, dag.Done, event(t, run.Trace, "rerank").Status)
	for _, v := range run.Trace.Events {
		require.NotEqual(t, dag.NodeID("search_reduce"), v.NodeID)
	}
}

func TestLowerSearchRequestIsolation(t *testing.T) {
	e := testEnv()
	g := searchGraph(t, searchShape{hybrid: true, rerank: true})
	s := g.paths()[g.Outputs[0]].vector
	s.PartitionIDs = []int64{4, 8}
	s.SubPartitionIDs = [][]int64{{4}, {8}}
	base, err := e.BuildSearchPlan(false, false, s)
	require.NoError(t, err)
	before := proto.CloneOf(base.Request)
	e.BuildSearchPlan = func(bool, bool, *LogicalVectorScan) (frame.CompiledSearchPlan, error) { return base, nil }
	defer mockey.Mock((*scanRuntime).SearchBatch).To(func(_ *scanRuntime, _ context.Context, p frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
		assert.Equal(t, []int64{4, 8}, p.Request.PartitionIDs)
		assert.Equal(t, []int64{4}, p.Request.SubReqs[0].PartitionIDs)
		assert.Equal(t, []int64{8}, p.Request.SubReqs[1].PartitionIDs)
		return []*internalpb.SearchResults{searchShard(searchShape{hybrid: true})}, nil, nil
	}).Build().UnPatch()
	runGraph(t, g, e)
	require.True(t, proto.Equal(before, base.Request))
	s.SubPartitionIDs = [][]int64{{4}}
	_, err = Lower(g, e)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestSearchProjectExplicitPKAndDynamicKeys(t *testing.T) {
	e := testEnv()
	g := searchGraph(t, searchShape{requery: true})
	p := g.paths()[g.Outputs[0]]
	s := p.vector.Schema
	s.EnableDynamicField = true
	s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 106, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true})
	e.Binding.ReadSchema = s
	p.project.RequiredFieldIDs = nil
	p.project.UserOutputFields = []string{"pk", "color", "size"}
	row := searchRows(1, 2)
	defer mockey.Mock((*scanRuntime).SearchBatch).Return([]*internalpb.SearchResults{row}, []frame.ShardPlan{}, nil).Build().UnPatch()
	e.RequeryFunc = func(_ context.Context, _ frame.ExecutionMeta, _ *schemapb.IDs, names []string) (*frame.FieldBatch, segcore.StorageCost, error) {
		assert.Equal(t, []string{"color", "size"}, names)
		meta := &schemapb.FieldData{
			FieldName: "$meta", FieldId: 106, Type: schemapb.DataType_JSON, IsDynamic: true,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
				JsonData: &schemapb.JSONArray{Data: [][]byte{[]byte(`{"color":"blue"}`), []byte(`{"size":7}`)}},
			}}},
		}
		return &frame.FieldBatch{Fields: []*schemapb.FieldData{longs(100, 1, 2), meta}}, segcore.StorageCost{}, nil
	}
	result := runGraph(t, g, e).Outputs[0].(*frame.SearchResponse).Result.Results
	require.Equal(t, []string{"pk", "color", "size"}, p.project.UserOutputFields)
	require.Equal(t, []string{"color", "size", "pk"}, result.OutputFields)
	require.Len(t, result.FieldsData, 2)
	require.True(t, result.FieldsData[0].IsDynamic)
	require.Equal(t, "$meta", result.FieldsData[0].FieldName)
	require.Equal(t, "pk", result.FieldsData[1].FieldName)
	require.Equal(t, []int64{1, 2}, result.FieldsData[1].GetScalars().GetLongData().Data)
}
