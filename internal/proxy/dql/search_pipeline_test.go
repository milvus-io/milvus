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

package dql

import (
	"context"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/function/highlight"
	"github.com/milvus-io/milvus/internal/util/searchutil/agg"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

func TestProxyScorePipeline(t *testing.T) {
	paramtable.Init()
	makeChain := func(stage schemapb.FunctionChainStage) *schemapb.FunctionChain {
		return &schemapb.FunctionChain{Stage: stage, Ops: []*schemapb.FunctionChainOp{{
			Op: "map", Outputs: []string{"$score"},
			Expr: &schemapb.FunctionChainExpr{
				Name: "num_combine",
				Args: []*schemapb.FunctionChainExprArg{
					{Arg: &schemapb.FunctionChainExprArg_Column{Column: &schemapb.FunctionChainColumnArg{Name: "$score"}}},
					{Arg: &schemapb.FunctionChainExprArg_Column{Column: &schemapb.FunctionChainColumnArg{Name: "$score"}}},
				},
				Params: map[string]*schemapb.FunctionParamValue{"mode": {Value: &schemapb.FunctionParamValue_StringValue{StringValue: "sum"}}},
			},
		}}}
	}
	l0 := makeChain(schemapb.FunctionChainStage_FunctionChainStageL0Rerank)
	l2 := makeChain(schemapb.FunctionChainStage_FunctionChainStageL2Rerank)
	l2.Ops = append(l2.Ops, &schemapb.FunctionChainOp{
		Op: "sort", Inputs: []string{"$score", "$id"},
		Params: map[string]*schemapb.FunctionParamValue{"desc": {Value: &schemapb.FunctionParamValue_BoolValue{BoolValue: true}}},
	})
	task := &SearchTask{
		ctx: t.Context(), SearchRequest: &internalpb.SearchRequest{Nq: 1, Topk: 3},
		request: &milvuspb.SearchRequest{FunctionChains: []*schemapb.FunctionChain{l2, l0}},
		schema: mustNewSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		}}), queryInfos: []*planpb.QueryInfo{{}},
	}
	require.True(t, searchLayout(task).Scores[0].ScoreRewritten)
	inputs := []*internalpb.SearchResults{
		{MetricType: "L2", ResultData: &schemapb.SearchResultData{NumQueries: 1, TopK: 3, Topks: []int64{2}, Ids: testSearchResultIDs(3, 1), Scores: []float32{90, 30}}},
		{MetricType: "L2", ResultData: &schemapb.SearchResultData{NumQueries: 1, TopK: 3, Topks: []int64{1}, Ids: testSearchResultIDs(2), Scores: []float32{60}}},
	}
	reduced, err := testReduce(t.Context(), task, inputs)
	require.NoError(t, err)
	repr, err := chain.ProtoChainToRepr(l2)
	require.NoError(t, err)
	rerank := testRankSpec(t, frame.RerankSpec{NQ: 1, Limit: 3, RoundDecimal: -1}, &functionChainRerankMeta{repr: repr})
	outputs, err := testRank(t.Context(), rerank, testSearchResults(reduced), reduced.Scores)
	require.NoError(t, err)
	result := outputs[0].GetResults()
	require.Equal(t, []int64{3, 2, 1}, result.GetIds().GetIntId().GetData())
	require.Equal(t, []float32{180, 120, 60}, result.GetScores())

	task.request.SubReqs = []*milvuspb.SubSearchRequest{{FunctionChains: []*schemapb.FunctionChain{l0}}, {}}
	require.Equal(t, []bool{true, false}, task.subSearchScoresRewritten())
	task.SubReqs = []*internalpb.SubSearchRequest{{Nq: 1, Topk: 2}, {Nq: 1, Topk: 2}}
	task.queryInfos = []*planpb.QueryInfo{{}, {}}
	subResults := make([]*internalpb.SubSearchResults, 2)
	for index := range subResults {
		subResults[index] = &internalpb.SubSearchResults{
			ReqIndex: int64(index), MetricType: "L2", NumQueries: 1, TopK: 2,
			ResultData: &schemapb.SearchResultData{NumQueries: 1, TopK: 2, Topks: []int64{2}, Ids: testSearchResultIDs(1, 2), Scores: []float32{-1, -2}},
		}
	}
	hybridOutput, err := testReduce(t.Context(), task, []*internalpb.SearchResults{{IsAdvanced: true, SubResults: subResults}})
	require.NoError(t, err)
	hybridResults := testSearchResults(hybridOutput)
	require.Equal(t, []float32{-1, -2}, hybridResults[0].GetResults().GetScores())
	require.Equal(t, []float32{1, 2}, hybridResults[1].GetResults().GetScores())
	require.Equal(t, []searchScoreInfo{newSearchScoreInfo("L2", true), newSearchScoreInfo("L2", false)}, hybridOutput.Scores)

	mergeRepr, err := chain.ProtoChainToRepr(&schemapb.FunctionChain{
		Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
		Ops: []*schemapb.FunctionChainOp{{Op: "merge", Params: map[string]*schemapb.FunctionParamValue{
			"strategy":   {Value: &schemapb.FunctionParamValue_StringValue{StringValue: "sum"}},
			"norm_score": {Value: &schemapb.FunctionParamValue_BoolValue{BoolValue: true}},
		}}},
	})
	require.NoError(t, err)
	task.IsAdvanced = true
	task.rankParams = &rankParams{limit: 2, roundDecimal: -1}
	for _, meta := range []rerankMeta{
		&functionChainRerankMeta{repr: mergeRepr},
		&legacyRerankMeta{legacyParams: []*commonpb.KeyValuePair{
			{Key: "strategy", Value: "weighted"}, {Key: "params", Value: `{"weights":[1,1],"norm_score":true}`},
		}},
	} {
		task.rerankMeta = meta
		hybridRerank, err := searchRerankSpec(task)
		require.NoError(t, err)
		fused, err := testRank(t.Context(), hybridRerank, testSearchResults(hybridOutput), hybridOutput.Scores)
		require.NoError(t, err)
		fusedData := fused[0].GetResults()
		require.Equal(t, []int64{1, 2}, fusedData.GetIds().GetIntId().GetData())
		require.InDeltaSlice(t, []float32{0.75, 1.5 - 3*float32(math.Atan(2))/math.Pi}, fusedData.GetScores(), 1e-6)
	}
}

func TestSearchPipeline(t *testing.T) {
	suite.Run(t, new(SearchPipelineSuite))
}

type SearchPipelineSuite struct {
	suite.Suite
	span trace.Span
}

func testSearchScoreInfos(metrics ...string) []searchScoreInfo {
	infos := make([]searchScoreInfo, len(metrics))
	for i, metricType := range metrics {
		infos[i] = newSearchScoreInfo(metricType, false)
	}
	return infos
}

func testSearchResultIDs(ids ...int64) *schemapb.IDs {
	return &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{Data: ids},
		},
	}
}

func testSearchResultStringIDs(ids ...string) *schemapb.IDs {
	return &schemapb.IDs{
		IdField: &schemapb.IDs_StrId{
			StrId: &schemapb.StringArray{Data: ids},
		},
	}
}

func (s *SearchPipelineSuite) SetupTest() {
	_, sp := otel.Tracer("test").Start(context.Background(), "Proxy-Search-PostExecute")
	s.span = sp
}

func (s *SearchPipelineSuite) TearDownTest() {
	s.span.End()
}

func (s *SearchPipelineSuite) TestRunFromReducedSkipsReduceNode() {
	patch := mockey.Mock(nodes.SearchReduceNode).To(func(dag.NodeID, dag.Ref[*frame.SearchBatch], frame.SearchReduceSpec) dag.Node[*frame.SearchFrame] {
		panic("streaming search must not build a reduction node")
	}).Build()
	defer patch.UnPatch()
	reduced := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       1,
			Topks:      []int64{1},
			Ids:        testSearchResultIDs(10),
			Scores:     []float32{0.5},
		},
	}
	pipeline := &pipeline{name: searchPipe, traceEnabled: true, roundDecimal: -1}
	storageCost := segcore.StorageCost{ScannedRemoteBytes: 10, ScannedTotalBytes: 20}
	result, actualStorageCost, err := pipeline.RunFromReduced(context.Background(), s.span, []*milvuspb.SearchResults{reduced}, []searchScoreInfo{newSearchScoreInfo("L2", false)}, storageCost)
	s.Require().NoError(err)
	s.Equal(0, patch.Times())
	s.Same(reduced.Results, result.Results)
	s.Equal(storageCost, actualStorageCost)
}

func (s *SearchPipelineSuite) TestBuildChainFromFunctionChainRerankMeta() {
	repr, err := chain.ProtoChainToRepr(l2LimitFunctionChain(10))
	s.Require().NoError(err)

	op := testRankSpec(s.T(), frame.RerankSpec{NQ: 1, Limit: 10, RoundDecimal: -1}, &functionChainRerankMeta{repr: repr})
	empty := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{Topks: []int64{0}}}
	out, err := testRank(s.T().Context(), op, []*milvuspb.SearchResults{empty}, testSearchScoreInfos("IP"))
	s.Require().NoError(err)
	s.Len(out, 1)
}

func (s *SearchPipelineSuite) TestBuildMergeChainFromFunctionChainRerankMeta() {
	repr, err := chain.ProtoChainToRepr(l2FunctionChain(&schemapb.FunctionChainOp{
		Op: types.OpTypeMerge,
		Params: map[string]*schemapb.FunctionParamValue{
			chain.MergeParamStrategy: chainStringParam(string(chain.MergeStrategyRRF)),
		},
	}))
	s.Require().NoError(err)

	op := testRankSpec(s.T(), frame.RerankSpec{NQ: 1, Limit: 10, RoundDecimal: -1}, &functionChainRerankMeta{repr: repr})
	empty := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{Topks: []int64{0}}}
	out, err := testRank(s.T().Context(), op, []*milvuspb.SearchResults{empty, empty}, testSearchScoreInfos("IP", "L2"))
	s.Require().NoError(err)
	s.Len(out, 1)
}

func (s *SearchPipelineSuite) TestSearchReduceOp() {
	nq := int64(2)
	topk := int64(10)
	pk := &schemapb.FieldSchema{
		FieldID:      101,
		Name:         "pk",
		DataType:     schemapb.DataType_Int64,
		IsPrimaryKey: true,
		AutoID:       true,
	}
	data := genTestSearchResultData(nq, topk, schemapb.DataType_Int64, "intField", 102, false)
	reductionTask := testReductionTask(pk, nq, topk, 0, nil)
	_, err := testReduce(context.Background(), reductionTask, []*internalpb.SearchResults{data})
	s.NoError(err)
}

func (s *SearchPipelineSuite) TestHybridSearchReduceOp() {
	nq := int64(2)
	topk := int64(10)
	pk := &schemapb.FieldSchema{
		FieldID:      101,
		Name:         "pk",
		DataType:     schemapb.DataType_Int64,
		IsPrimaryKey: true,
		AutoID:       true,
	}
	data1 := genTestSearchResultData(nq, topk, schemapb.DataType_Int64, "intField", 102, true)
	data1.SubResults[0].ReqIndex = 0
	data2 := genTestSearchResultData(nq, topk, schemapb.DataType_Int64, "intField", 102, true)
	data2.SubResults[0].ReqIndex = 1

	subReqs := []*internalpb.SubSearchRequest{
		{
			Nq:     2,
			Topk:   10,
			Offset: 0,
		},
		{
			Nq:     2,
			Topk:   10,
			Offset: 0,
		},
	}

	reductionTask := testReductionTask(pk, nq, topk, 0, subReqs)
	_, err := testReduce(context.Background(), reductionTask, []*internalpb.SearchResults{data1, data2})
	s.NoError(err)
}

func (s *SearchPipelineSuite) TestRerankOp() {
	schema := &schemapb.CollectionSchema{
		Name: "test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
			{
				FieldID: 102, Name: "vector", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "dim", Value: "4"},
				},
			},
			{FieldID: 103, Name: "ts", DataType: schemapb.DataType_Int64},
		},
	}
	functionSchema := &schemapb.FunctionSchema{
		Name:             "test",
		Type:             schemapb.FunctionType_Rerank,
		InputFieldNames:  []string{"ts"},
		OutputFieldNames: []string{},
		Params: []*commonpb.KeyValuePair{
			{Key: "reranker", Value: "decay"},
			{Key: "origin", Value: "4"},
			{Key: "scale", Value: "4"},
			{Key: "offset", Value: "4"},
			{Key: "decay", Value: "0.5"},
			{Key: "function", Value: "gauss"},
		},
	}
	nq := int64(2)
	topk := int64(10)
	offset := int64(0)

	reductionTask := testReductionTask(schema.Fields[0], nq, topk, offset, nil)

	data := genTestSearchResultData(nq, topk, schemapb.DataType_Int64, "ts", 103, false)
	reduced, err := testReduce(context.Background(), reductionTask, []*internalpb.SearchResults{data})
	s.NoError(err)

	funcScoreSchema := &schemapb.FunctionScore{
		Functions: []*schemapb.FunctionSchema{functionSchema},
	}
	op := testRankSpec(s.T(), frame.RerankSpec{
		NQ:           nq,
		Limit:        topk,
		Offset:       offset,
		RoundDecimal: -1,
		Schema:       schema,
	}, mustNewRerankMeta(s.T(), schema, funcScoreSchema))

	_, err = testRank(context.Background(), op, testSearchResults(reduced), testSearchScoreInfos("IP"))
	s.NoError(err)
}

func (s *SearchPipelineSuite) TestRerankOpValidatesAllEmptyResults() {
	const (
		nq   = int64(1)
		topK = int64(10)
	)

	emptyResults := []*milvuspb.SearchResults{
		{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries: nq,
				TopK:       topK,
				Topks:      []int64{0},
				Ids:        &schemapb.IDs{},
			},
		},
		{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries: nq,
				TopK:       topK,
				Topks:      []int64{0},
				Ids:        &schemapb.IDs{},
			},
		},
	}
	metrics := testSearchScoreInfos("IP", "COSINE")

	functionRRF := func(weights string) rerankMeta {
		return &funcScoreRerankMeta{
			funcScore: &schemapb.FunctionScore{
				Functions: []*schemapb.FunctionSchema{
					{
						Type: schemapb.FunctionType_Rerank,
						Params: []*commonpb.KeyValuePair{
							{Key: "reranker", Value: "rrf"},
							{Key: "weights", Value: weights},
						},
					},
				},
			},
		}
	}
	legacyRRF := func(params string) rerankMeta {
		return &legacyRerankMeta{
			legacyParams: []*commonpb.KeyValuePair{
				{Key: "strategy", Value: "rrf"},
				{Key: "params", Value: params},
			},
		}
	}

	tests := []struct {
		name    string
		meta    rerankMeta
		wantErr string
	}{
		{name: "function malformed weights", meta: functionRRF("not-json"), wantErr: "failed to parse weights"},
		{name: "function null weights", meta: functionRRF("null"), wantErr: "non-empty array"},
		{name: "function empty weights", meta: functionRRF("[]"), wantErr: "non-empty array"},
		{name: "function out-of-range weights", meta: functionRRF("[-0.1, 0.2]"), wantErr: "range [0, 1]"},
		{name: "function mismatched weights", meta: functionRRF("[0.8]"), wantErr: "length of weights param mismatch"},
		{name: "legacy mismatched weights", meta: legacyRRF(`{"weights":[0.8]}`), wantErr: "length of weights param mismatch"},
		{name: "function valid weights", meta: functionRRF("[0.8, 0.2]")},
		{name: "legacy omitted weights", meta: legacyRRF(`{"k":60}`)},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			op := testRankSpec(s.T(), frame.RerankSpec{
				NQ:           nq,
				Limit:        topK,
				RoundDecimal: -1,
			}, test.meta)

			outputs, err := testRank(context.Background(), op, emptyResults, metrics)
			if test.wantErr != "" {
				s.ErrorIs(err, merr.ErrParameterInvalid)
				s.ErrorContains(err, test.wantErr)
				s.Nil(outputs)
				return
			}

			s.Require().NoError(err)
			s.Require().Len(outputs, 1)
			result := outputs[0].GetResults()
			s.Equal(int64(0), result.GetTopK())
			s.Equal([]int64{0}, result.GetTopks())
			s.Empty(result.GetScores())
		})
	}
}

func (s *SearchPipelineSuite) TestRerankOpWithFunctionChainMeta() {
	schema := &schemapb.CollectionSchema{
		Name: "test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ts", DataType: schemapb.DataType_Int64},
		},
	}
	nq := int64(2)
	topk := int64(10)
	limit := int64(3)

	reductionTask := testReductionTask(schema.Fields[0], nq, topk, 0, nil)

	data := genTestSearchResultData(nq, topk, schemapb.DataType_Int64, "ts", 101, false)
	reduced, err := testReduce(context.Background(), reductionTask, []*internalpb.SearchResults{data})
	s.Require().NoError(err)

	chainPB := l2FunctionChain(
		mapOp(types.ScoreFieldName, "num_combine", columnArg(types.ScoreFieldName), columnArg("ts")),
		&schemapb.FunctionChainOp{
			Op: types.OpTypeLimit,
			Params: map[string]*schemapb.FunctionParamValue{
				"limit": chainIntParam(limit),
			},
		},
	)
	meta, err := newFunctionChainRerankMeta([]*schemapb.FunctionChain{chainPB}, mustNewSchemaInfo(schema))
	s.Require().NoError(err)

	op := testRankSpec(s.T(), frame.RerankSpec{
		NQ:           nq,
		Limit:        topk,
		RoundDecimal: -1,
		Schema:       schema,
	}, meta)

	outputs, err := testRank(context.Background(), op, testSearchResults(reduced), testSearchScoreInfos("IP"))
	s.Require().NoError(err)
	s.Require().Len(outputs, 1)

	result := outputs[0].GetResults()
	s.Equal([]int64{limit, limit}, result.GetTopks())
	s.Equal(limit, result.GetTopK())
	s.Len(result.GetScores(), int(nq*limit))
	s.Len(result.GetIds().GetIntId().GetData(), int(nq*limit))
	s.Empty(result.GetFieldsData())
}

func (s *SearchPipelineSuite) TestRerankOpWithJSONPathInput() {
	schema := &schemapb.CollectionSchema{
		Name:               "test",
		EnableDynamicField: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "metadata", DataType: schemapb.DataType_JSON},
			{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
		},
	}
	mapJSONPath := mapOp(
		types.ScoreFieldName,
		"num_combine",
		columnArg(types.ScoreFieldName),
		columnArg(`metadata["value"]`),
		columnArg(`metadata["bonus"]`),
		columnArg(`$meta["ctr"]`),
	)
	mapJSONPath.Params = map[string]*schemapb.FunctionParamValue{
		types.InputDataTypesParam: chainDataTypesParam(
			schemapb.DataType_None,
			schemapb.DataType_Int64,
			schemapb.DataType_Double,
			schemapb.DataType_Int64,
		),
	}
	chainPB := l2FunctionChain(
		mapJSONPath,
		&schemapb.FunctionChainOp{
			Op: types.OpTypeLimit,
			Params: map[string]*schemapb.FunctionParamValue{
				"limit": chainIntParam(2),
			},
		},
	)
	meta, err := newFunctionChainRerankMeta([]*schemapb.FunctionChain{chainPB}, mustNewSchemaInfo(schema))
	s.Require().NoError(err)

	reducedResults := []*milvuspb.SearchResults{{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids:        testSearchResultIDs(1, 2, 3),
			Scores:     []float32{0.1, 0.2, 0.3},
			FieldsData: []*schemapb.FieldData{{
				Type:      schemapb.DataType_JSON,
				FieldName: "metadata",
				FieldId:   101,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: [][]byte{
						[]byte(`{"value":1,"bonus":0.5}`),
						[]byte(`{"value":2,"bonus":1.5}`),
						[]byte(`{"value":3,"bonus":2.5}`),
					}}},
				}},
			}, {
				Type:      schemapb.DataType_JSON,
				FieldName: "$meta",
				FieldId:   102,
				IsDynamic: true,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: [][]byte{
						[]byte(`{"ctr":10}`),
						[]byte(`{"ctr":20}`),
						[]byte(`{"ctr":30}`),
					}}},
				}},
			}},
		},
	}}
	op := testRankSpec(s.T(), frame.RerankSpec{
		NQ:           1,
		Limit:        3,
		RoundDecimal: -1,
		Schema:       schema,
	}, meta)

	outputs, err := testRank(context.Background(), op, reducedResults, testSearchScoreInfos("IP"))
	s.Require().NoError(err)
	s.Require().Len(outputs, 1)
	result := outputs[0].GetResults()
	s.Equal([]int64{2}, result.GetTopks())
	// num_combine defaults to multiply. The limit preserves the first two
	// rows, with scores 0.1*1*0.5*10 and 0.2*2*1.5*20 respectively.
	s.Equal([]int64{1, 2}, result.GetIds().GetIntId().GetData())
	s.InDeltaSlice([]float32{0.5, 12.0}, result.GetScores(), 1e-6)
	s.Empty(result.GetFieldsData())
}

func (s *SearchPipelineSuite) TestRerankOpSortsByJSONArrayPath() {
	schema := &schemapb.CollectionSchema{
		Name: "test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "metadata", DataType: schemapb.DataType_JSON},
		},
	}
	sortJSONPath := &schemapb.FunctionChainOp{
		Op:     types.OpTypeSort,
		Inputs: []string{`metadata["rankings"][0]`},
		Params: map[string]*schemapb.FunctionParamValue{
			"desc":                    {Value: &schemapb.FunctionParamValue_BoolValue{BoolValue: true}},
			types.InputDataTypesParam: chainDataTypesParam(schemapb.DataType_Int64),
		},
	}
	chainPB := l2FunctionChain(
		sortJSONPath,
		&schemapb.FunctionChainOp{
			Op: types.OpTypeLimit,
			Params: map[string]*schemapb.FunctionParamValue{
				"limit": chainIntParam(2),
			},
		},
	)
	meta, err := newFunctionChainRerankMeta([]*schemapb.FunctionChain{chainPB}, mustNewSchemaInfo(schema))
	s.Require().NoError(err)

	reducedResults := []*milvuspb.SearchResults{{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids:        testSearchResultIDs(1, 2, 3),
			Scores:     []float32{0.1, 0.2, 0.3},
			FieldsData: []*schemapb.FieldData{{
				Type:      schemapb.DataType_JSON,
				FieldName: "metadata",
				FieldId:   101,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: [][]byte{
						[]byte(`{"rankings":[2]}`),
						[]byte(`{"rankings":[1]}`),
						[]byte(`{"rankings":[3]}`),
					}}},
				}},
			}},
		},
	}}
	op := testRankSpec(s.T(), frame.RerankSpec{
		NQ:           1,
		Limit:        3,
		RoundDecimal: -1,
		Schema:       schema,
	}, meta)

	outputs, err := testRank(context.Background(), op, reducedResults, testSearchScoreInfos("IP"))
	s.Require().NoError(err)
	result := outputs[0].GetResults()
	s.Equal([]int64{2}, result.GetTopks())
	s.Equal([]int64{3, 1}, result.GetIds().GetIntId().GetData())
	s.InDeltaSlice([]float32{0.3, 0.1}, result.GetScores(), 1e-6)
	s.Empty(result.GetFieldsData())
}

func (s *SearchPipelineSuite) TestRerankOpPreservesJSONGroupByBesidePathInput() {
	schema := &schemapb.CollectionSchema{
		Name: "test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "metadata", DataType: schemapb.DataType_JSON},
		},
	}
	mapJSONPath := mapOp(
		types.ScoreFieldName,
		"num_combine",
		columnArg(types.ScoreFieldName),
		columnArg(`metadata["price"]`),
	)
	mapJSONPath.Params = map[string]*schemapb.FunctionParamValue{
		types.InputDataTypesParam: chainDataTypesParam(schemapb.DataType_None, schemapb.DataType_Int64),
	}
	meta, err := newFunctionChainRerankMeta(
		[]*schemapb.FunctionChain{l2FunctionChain(mapJSONPath)},
		mustNewSchemaInfo(schema),
	)
	s.Require().NoError(err)

	reducedResults := []*milvuspb.SearchResults{{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       2,
			Topks:      []int64{2},
			Ids:        testSearchResultIDs(1, 2),
			Scores:     []float32{0.1, 0.2},
			FieldsData: []*schemapb.FieldData{{
				Type:      schemapb.DataType_JSON,
				FieldName: "metadata",
				FieldId:   101,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: [][]byte{
						[]byte(`{"price":10}`),
						[]byte(`{"price":20}`),
					}}},
				}},
			}},
			GroupByFieldValues: []*schemapb.FieldData{{
				Type:      schemapb.DataType_VarChar,
				FieldName: "metadata",
				FieldId:   101,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{
						Data: []string{"a", "b"},
					}},
				}},
			}},
		},
	}}
	op := testRankSpec(s.T(), frame.RerankSpec{
		NQ:           1,
		Limit:        2,
		RoundDecimal: -1,
		GroupByField: "metadata",
		GroupSize:    1,
		Schema:       schema,
	}, meta)

	outputs, err := testRank(context.Background(), op, reducedResults, testSearchScoreInfos("IP"))
	s.Require().NoError(err)
	result := outputs[0].GetResults()
	s.Require().Len(result.GetGroupByFieldValues(), 1)
	groupBy := result.GetGroupByFieldValues()[0]
	s.Equal(int64(101), groupBy.GetFieldId())
	s.Equal([]string{"a", "b"}, groupBy.GetScalars().GetStringData().GetData())
	s.Empty(result.GetFieldsData())
}

func (s *SearchPipelineSuite) TestRerankOpPreservesGroupByFieldWithColumnPruning() {
	schema := &schemapb.CollectionSchema{
		Name: "test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "category", DataType: schemapb.DataType_VarChar},
		},
	}
	funcScore := &schemapb.FunctionScore{
		Functions: []*schemapb.FunctionSchema{{
			Name: "rrf",
			Type: schemapb.FunctionType_Rerank,
			Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "rrf"},
			},
		}},
	}
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       4,
			Topks:      []int64{4},
			Ids:        testSearchResultIDs(1, 2, 3, 4),
			Scores:     []float32{0.9, 0.8, 0.7, 0.6},
			GroupByFieldValues: []*schemapb.FieldData{{
				FieldId:   101,
				FieldName: "category",
				Type:      schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{Data: []string{"A", "A", "B", "B"}},
					},
				}},
			}},
		},
	}
	op := testRankSpec(s.T(), frame.RerankSpec{
		NQ:           1,
		Limit:        2,
		RoundDecimal: -1,
		GroupByField: "category",
		GroupSize:    1,
		Schema:       schema,
	}, mustNewRerankMeta(s.T(), schema, funcScore))

	outputs, err := testRank(context.Background(), op, []*milvuspb.SearchResults{input}, testSearchScoreInfos("IP"))
	s.Require().NoError(err)
	s.Require().Len(outputs, 1)

	result := outputs[0].GetResults()
	s.Require().Len(result.GetGroupByFieldValues(), 1)
	groupBy := result.GetGroupByFieldValues()[0]
	s.Equal(int64(101), groupBy.GetFieldId())
	s.Equal("category", groupBy.GetFieldName())
	s.Equal([]string{"A", "B"}, groupBy.GetScalars().GetStringData().GetData())
	s.Empty(result.GetFieldsData())
}

func (s *SearchPipelineSuite) TestRerankOpWithFunctionChainMerge() {
	repr, err := chain.ProtoChainToRepr(l2FunctionChain(
		&schemapb.FunctionChainOp{
			Op: types.OpTypeMerge,
			Params: map[string]*schemapb.FunctionParamValue{
				chain.MergeParamStrategy: chainStringParam(string(chain.MergeStrategyRRF)),
			},
		},
		&schemapb.FunctionChainOp{
			Op: types.OpTypeLimit,
			Params: map[string]*schemapb.FunctionParamValue{
				"limit": chainIntParam(3),
			},
		},
	))
	s.Require().NoError(err)

	result := func(ids []int64, scores []float32) *milvuspb.SearchResults {
		return &milvuspb.SearchResults{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       int64(len(ids)),
				Topks:      []int64{int64(len(ids))},
				Ids:        testSearchResultIDs(ids...),
				Scores:     scores,
			},
		}
	}

	op := testRankSpec(s.T(), frame.RerankSpec{
		NQ:           1,
		Limit:        3,
		RoundDecimal: -1,
	}, &functionChainRerankMeta{repr: repr})
	outputs, err := testRank(context.Background(), op, []*milvuspb.SearchResults{
		result([]int64{1, 2}, []float32{0.9, 0.8}),
		result([]int64{2, 3}, []float32{0.95, 0.7}),
	},
		testSearchScoreInfos("IP", "COSINE"),
	)
	s.Require().NoError(err)
	s.Require().Len(outputs, 1)

	merged := outputs[0].GetResults()
	s.Equal([]int64{3}, merged.GetTopks())
	s.Equal([]int64{2, 1, 3}, merged.GetIds().GetIntId().GetData())
	s.Require().Len(merged.GetScores(), 3)
	s.Greater(merged.GetScores()[0], merged.GetScores()[1])
	s.Greater(merged.GetScores()[1], merged.GetScores()[2])
}

func (s *SearchPipelineSuite) TestRerankOpOrdinaryFunctionChainOwnsFinalWindow() {
	repr, err := chain.ProtoChainToRepr(l2FunctionChain(&schemapb.FunctionChainOp{
		Op:     types.OpTypeSort,
		Inputs: []string{types.ScoreFieldName, types.IDFieldName},
		Params: map[string]*schemapb.FunctionParamValue{
			"desc": {Value: &schemapb.FunctionParamValue_BoolValue{BoolValue: true}},
		},
	}))
	s.Require().NoError(err)

	result := func(scores []float32) *milvuspb.SearchResults {
		return &milvuspb.SearchResults{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       3,
				Topks:      []int64{3},
				Ids:        testSearchResultIDs(1, 2, 3),
				Scores:     scores,
				ElementIndices: &schemapb.LongArray{
					Data: []int64{10, 20, 30},
				},
			},
		}
	}

	task := getHybridSearchTask("test_collection", nil, nil)
	task.IsAdvanced = false
	task.SubReqs = nil
	task.Nq = 1
	task.Topk = 2
	task.queryInfos[0].RoundDecimal = 1
	task.rerankMeta = &functionChainRerankMeta{repr: repr}
	op, err := searchRerankSpec(task)
	s.Require().NoError(err)
	outputs, err := testRank(context.Background(), op, []*milvuspb.SearchResults{
		result([]float32{0.94, 0.84, 0.74}),
	},
		testSearchScoreInfos("IP"),
	)
	s.Require().NoError(err)
	s.Require().Len(outputs, 1)

	chainResult := outputs[0].GetResults()
	s.Equal([]int64{3}, chainResult.GetTopks())
	s.Equal([]int64{1, 2, 3}, chainResult.GetIds().GetIntId().GetData())
	s.Equal([]int64{10, 20, 30}, chainResult.GetElementIndices().GetData())
	s.Equal([]float32{0.94, 0.84, 0.74}, chainResult.GetScores())
}

func (s *SearchPipelineSuite) TestRerankOpWithFunctionChainMergeElementLevel() {
	repr, err := chain.ProtoChainToRepr(l2FunctionChain(
		&schemapb.FunctionChainOp{
			Op: types.OpTypeMerge,
			Params: map[string]*schemapb.FunctionParamValue{
				chain.MergeParamStrategy: chainStringParam(string(chain.MergeStrategyRRF)),
			},
		},
		&schemapb.FunctionChainOp{
			Op: types.OpTypeLimit,
			Params: map[string]*schemapb.FunctionParamValue{
				"limit": chainIntParam(3),
			},
		},
	))
	s.Require().NoError(err)

	result := func(ids []int64, elementIndices []int64, scores []float32) *milvuspb.SearchResults {
		return &milvuspb.SearchResults{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries:     1,
				TopK:           int64(len(ids)),
				Topks:          []int64{int64(len(ids))},
				Ids:            testSearchResultIDs(ids...),
				Scores:         scores,
				ElementIndices: &schemapb.LongArray{Data: elementIndices},
			},
		}
	}

	op := testRankSpec(s.T(), frame.RerankSpec{
		NQ:           1,
		Limit:        3,
		RoundDecimal: -1,
	}, &functionChainRerankMeta{repr: repr})
	outputs, err := testRank(context.Background(), op, []*milvuspb.SearchResults{
		result([]int64{1, 1}, []int64{0, 1}, []float32{0.9, 0.8}),
		result([]int64{1, 2}, []int64{1, 0}, []float32{0.95, 0.7}),
	},
		testSearchScoreInfos("IP", "COSINE"),
	)
	s.Require().NoError(err)
	s.Require().Len(outputs, 1)

	merged := outputs[0].GetResults()
	s.Equal([]int64{3}, merged.GetTopks())
	s.Equal([]int64{1, 1, 2}, merged.GetIds().GetIntId().GetData())
	s.Equal([]int64{1, 0, 0}, merged.GetElementIndices().GetData())
	s.Require().Len(merged.GetScores(), 3)
	s.Greater(merged.GetScores()[0], merged.GetScores()[1])

	emptyOutputs, err := testRank(context.Background(), op, []*milvuspb.SearchResults{
		{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries:     1,
				Topks:          []int64{0},
				Ids:            &schemapb.IDs{},
				Scores:         []float32{},
				ElementIndices: &schemapb.LongArray{},
			},
		},
		{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries:     1,
				Topks:          []int64{0},
				Ids:            &schemapb.IDs{},
				Scores:         []float32{},
				ElementIndices: &schemapb.LongArray{},
			},
		},
	},
		testSearchScoreInfos("IP", "COSINE"),
	)
	s.Require().NoError(err)
	empty := emptyOutputs[0].GetResults()
	s.NotNil(empty.GetElementIndices())
	s.Empty(empty.GetElementIndices().GetData())
}

func (s *SearchPipelineSuite) TestHybridSearchPipe_RerankReceivesCollapsedRowLevelResults() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 1, 2}},
				},
			},
			Scores:         []float32{0.40, 0.60, 0.90},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 1, 0}},
		},
	}

	task := getHybridSearchTask("test", [][]string{{"1"}}, nil)
	task.SubReqs = task.SubReqs[:1]
	task.queryInfos = task.queryInfos[:1]
	task.Nq = 1
	repr, err := chain.ProtoChainToRepr(l2LimitFunctionChain(10))
	s.Require().NoError(err)
	task.rerankMeta = &functionChainRerankMeta{repr: repr}
	pipeline, err := newSearchPipeline(task)
	s.Require().NoError(err)
	result, _, err := pipeline.RunFromReduced(s.T().Context(), s.span, []*milvuspb.SearchResults{input}, testSearchScoreInfos("IP"), segcore.StorageCost{})
	s.Require().NoError(err)
	s.Nil(result.Results.ElementIndices)
	s.Equal([]int64{2, 1}, result.GetResults().GetIds().GetIntId().GetData())
	s.Equal([]float32{0.90, 0.60}, result.GetResults().GetScores())
}

func (s *SearchPipelineSuite) TestRequeryOp() {
	f1 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, "int64", 20)
	f1.FieldId = 101

	mocker := mockTest(s.T(), (*requeryOperator).requery, &milvuspb.QueryResults{
		FieldsData: []*schemapb.FieldData{f1},
	}, segcore.StorageCost{}, nil)
	defer mocker.UnPatch()

	op := requeryOperator{
		outputFieldNames: []string{"int64"},
	}
	ids := &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{
				Data: []int64{1, 2},
			},
		},
	}
	_, _, err := op.read(s.T().Context(), ids, op.outputFieldNames)
	s.NoError(err)
}

func (s *SearchPipelineSuite) TestHighlightOp() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sched, err := scheduler.NewTaskScheduler(ctx, &mockTsoAllocator{})
	s.Require().NoError(err)

	err = sched.Start()
	s.Require().NoError(err)
	defer sched.Close()

	collName := "test_coll_highlight"
	fieldName2Types := map[string]schemapb.DataType{
		testVarCharField: schemapb.DataType_VarChar,
	}
	schema := constructCollectionSchemaByDataType(collName, fieldName2Types, testVarCharField, false)

	req := &milvuspb.SearchRequest{
		CollectionName: collName,
		DbName:         "default",
	}

	highlightTasks := map[int64]*highlightTask{
		100: {
			HighlightTask: &querypb.HighlightTask{
				Texts:         []string{"target text"},
				SearchTextNum: 1,
				FieldName:     testVarCharField,
				FieldId:       100,
			},
			preTags:  [][]byte{[]byte(DefaultPreTag)},
			postTags: [][]byte{[]byte(DefaultPostTag)},
		},
	}

	SearchTask := &SearchTask{
		baseTask: baseTask{MetaCache: newTestCache()},
		sched:    sched,
		highlighter: &LexicalHighlighter{
			tasks: highlightTasks,
		},
		schema:         mustNewSchemaInfo(schema),
		request:        req,
		collectionName: collName,
		SearchRequest: &internalpb.SearchRequest{
			CollectionID: 0,
		},
	}

	op, err := SearchTask.highlighter.PipelineSpec(SearchTask)
	s.Require().NoError(err)

	mockPipelineAnalyzer(s.T(), []string{"target text", "match text"})

	_, err = testHighlight(ctx, op, &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			TopK:  3,
			Topks: []int64{1},
			Ids:   testSearchResultIDs(1),
			FieldsData: []*schemapb.FieldData{{
				FieldName: testVarCharField,
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{
								Data: []string{"match text"},
							},
						},
					},
				},
			}},
		},
	})
	s.NoError(err)
}

func (s *SearchPipelineSuite) TestLexicalHighlightOpNullableStringKeepsEmptyHighlightData() {
	cases := []struct {
		name          string
		rowNum        int
		stringData    []string
		validData     []bool
		expectedTexts []string
	}{
		{
			name:          "compact nullable string",
			rowNum:        2,
			stringData:    []string{"match text"},
			validData:     []bool{true, false},
			expectedTexts: []string{"target text", "match text", ""},
		},
		{
			name:          "all null string",
			rowNum:        1,
			stringData:    []string{},
			validData:     []bool{false},
			expectedTexts: []string{"target text", ""},
		},
		{
			name:          "empty string",
			rowNum:        1,
			stringData:    []string{""},
			validData:     []bool{true},
			expectedTexts: []string{"target text", ""},
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			sched, err := scheduler.NewTaskScheduler(ctx, &mockTsoAllocator{})
			s.Require().NoError(err)

			err = sched.Start()
			s.Require().NoError(err)
			defer sched.Close()

			collName := "test_coll_highlight_nullable"
			fieldName2Types := map[string]schemapb.DataType{
				testVarCharField: schemapb.DataType_VarChar,
			}
			schema := constructCollectionSchemaByDataType(collName, fieldName2Types, testVarCharField, false)

			highlightTasks := map[int64]*highlightTask{
				100: {
					HighlightTask: &querypb.HighlightTask{
						Texts:         []string{"target text"},
						FieldName:     testVarCharField,
						FieldId:       100,
						SearchTextNum: 1,
					},
					preTags:  [][]byte{[]byte(DefaultPreTag)},
					postTags: [][]byte{[]byte(DefaultPostTag)},
				},
			}

			SearchTask := &SearchTask{
				baseTask: baseTask{MetaCache: newTestCache()},
				sched:    sched,
				highlighter: &LexicalHighlighter{
					tasks: highlightTasks,
				},
				schema:         mustNewSchemaInfo(schema),
				request:        &milvuspb.SearchRequest{CollectionName: collName, DbName: "default"},
				collectionName: collName,
				SearchRequest:  &internalpb.SearchRequest{CollectionID: 0},
			}

			op, err := SearchTask.highlighter.PipelineSpec(SearchTask)
			s.Require().NoError(err)

			mockPipelineAnalyzer(s.T(), tc.expectedTexts)

			ids := make([]int64, tc.rowNum)
			scores := make([]float32, tc.rowNum)
			for i := range tc.rowNum {
				ids[i] = int64(i + 1)
				scores[i] = 1.0 - float32(i)*0.1
			}

			results, err := testHighlight(ctx, op, &milvuspb.SearchResults{
				Results: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       int64(tc.rowNum),
					Topks:      []int64{int64(tc.rowNum)},
					Ids:        testSearchResultIDs(ids...),
					Scores:     scores,
					FieldsData: []*schemapb.FieldData{
						{
							FieldId:   100,
							FieldName: testVarCharField,
							Type:      schemapb.DataType_VarChar,
							Field: &schemapb.FieldData_Scalars{
								Scalars: &schemapb.ScalarField{
									ValidData: tc.validData,
									Data: &schemapb.ScalarField_StringData{
										StringData: &schemapb.StringArray{Data: tc.stringData},
									},
								},
							},
						},
					},
				},
			})
			s.NoError(err)
			s.Require().Len(results, 1)

			result := results[0]
			highlightResults := result.GetResults().GetHighlightResults()
			s.Require().Len(highlightResults, 1)
			s.Equal(testVarCharField, highlightResults[0].GetFieldName())
			s.Require().Len(highlightResults[0].GetDatas(), tc.rowNum)
			for _, data := range highlightResults[0].GetDatas() {
				s.NotNil(data)
				s.Empty(data.GetFragments())
			}
		})
	}
}

func (s *SearchPipelineSuite) TestSearchPipeline() {
	collectionName := "test"
	task := &SearchTask{
		ctx:            context.Background(),
		collectionName: collectionName,
		SearchRequest: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_Search,
				Timestamp: uint64(time.Now().UnixNano()),
			},
			MetricType:   "L2",
			Topk:         10,
			Nq:           2,
			PartitionIDs: []int64{1},
			CollectionID: 1,
			DbID:         1,
		},
		schema: &schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "intField", DataType: schemapb.DataType_Int64},
				},
			},
			PkField: &schemapb.FieldSchema{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
		queryInfos:             []*planpb.QueryInfo{{}},
		translatedOutputFields: []string{"intField"},
	}

	pipeline, err := newPipeline(searchPipe, task)
	s.NoError(err)
	pipeline.project = true

	sr := genTestSearchResultData(2, 10, schemapb.DataType_Int64, "intField", 101, false)
	results, storageCost, err := pipeline.Run(context.Background(), s.span, []*internalpb.SearchResults{sr}, segcore.StorageCost{ScannedRemoteBytes: 100, ScannedTotalBytes: 250})
	s.NoError(err)
	s.NotNil(results)
	s.NotNil(results.Results)
	s.Equal(int64(2), results.Results.NumQueries)
	s.Equal(int64(10), results.Results.Topks[0])
	s.Equal(int64(10), results.Results.Topks[1])
	s.NotNil(results.Results.Ids)
	s.NotNil(results.Results.Ids.GetIntId())
	s.Len(results.Results.Ids.GetIntId().Data, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.Scores)
	s.Len(results.Results.Scores, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.FieldsData)
	s.Len(results.Results.FieldsData, 1) // One output field
	s.Equal("intField", results.Results.FieldsData[0].FieldName)
	s.Equal(int64(101), results.Results.FieldsData[0].FieldId)
	s.Equal(int64(100), storageCost.ScannedRemoteBytes)
	s.Equal(int64(250), storageCost.ScannedTotalBytes)
	s.Equal(int64(2*10), results.GetResults().AllSearchCount)
	s.NotNil(results)
}

func (s *SearchPipelineSuite) TestSearchPipelineWithRequery() {
	collectionName := "test_collection"
	task := &SearchTask{
		ctx:            context.Background(),
		collectionName: collectionName,
		SearchRequest: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_Search,
				Timestamp: uint64(time.Now().UnixNano()),
			},
			MetricType:   "L2",
			Topk:         10,
			Nq:           2,
			PartitionIDs: []int64{1},
			CollectionID: 1,
			DbID:         1,
		},
		schema: &schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "intField", DataType: schemapb.DataType_Int64},
				},
			},
			PkField: &schemapb.FieldSchema{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
		queryInfos:             []*planpb.QueryInfo{{}},
		translatedOutputFields: []string{"intField"},
		node:                   nil,
		request:                &milvuspb.SearchRequest{Namespace: nil},
	}

	// Mock requery operation
	f1 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, "intField", 20)
	f1.FieldId = 101
	f2 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, "int64", 20)
	f2.FieldId = 100
	mocker := mockTest(s.T(), (*requeryOperator).requery, &milvuspb.QueryResults{
		FieldsData: []*schemapb.FieldData{f1, f2},
	}, segcore.StorageCost{ScannedRemoteBytes: 100, ScannedTotalBytes: 200}, nil)
	defer mocker.UnPatch()

	pipeline, err := newPipeline(searchWithRequeryPipe, task)
	s.NoError(err)
	pipeline.project = true

	results, storageCost, err := pipeline.Run(context.Background(), s.span, []*internalpb.SearchResults{
		genTestSearchResultData(2, 10, schemapb.DataType_Int64, "intField", 101, false),
	}, segcore.StorageCost{ScannedRemoteBytes: 100, ScannedTotalBytes: 200})
	s.NoError(err)
	s.NotNil(results)
	s.NotNil(results.Results)
	s.Equal(int64(2), results.Results.NumQueries)
	s.Equal(int64(10), results.Results.Topks[0])
	s.Equal(int64(10), results.Results.Topks[1])
	s.NotNil(results.Results.Ids)
	s.NotNil(results.Results.Ids.GetIntId())
	s.Len(results.Results.Ids.GetIntId().Data, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.Scores)
	s.Len(results.Results.Scores, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.FieldsData)
	s.Len(results.Results.FieldsData, 1) // One output field
	s.Equal("intField", results.Results.FieldsData[0].FieldName)
	s.Equal(int64(101), results.Results.FieldsData[0].FieldId)
	s.Equal(int64(200), storageCost.ScannedRemoteBytes)
	s.Equal(int64(400), storageCost.ScannedTotalBytes)
	s.Equal(int64(2*10), results.GetResults().AllSearchCount)
}

func (s *SearchPipelineSuite) TestSearchWithRerankPipe() {
	functionSchema := &schemapb.FunctionSchema{
		Name:             "test",
		Type:             schemapb.FunctionType_Rerank,
		InputFieldNames:  []string{"intField"},
		OutputFieldNames: []string{},
		Params: []*commonpb.KeyValuePair{
			{Key: "reranker", Value: "decay"},
			{Key: "origin", Value: "4"},
			{Key: "scale", Value: "4"},
			{Key: "offset", Value: "4"},
			{Key: "decay", Value: "0.5"},
			{Key: "function", Value: "gauss"},
		},
	}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "intField", DataType: schemapb.DataType_Int64},
		},
	}
	funcScoreSchema := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{functionSchema}}

	task := &SearchTask{
		ctx:            context.Background(),
		collectionName: "test_collection",
		SearchRequest: &internalpb.SearchRequest{
			MetricType:   "L2",
			Topk:         10,
			Nq:           2,
			PartitionIDs: []int64{1},
			CollectionID: 1,
			DbID:         1,
		},
		schema: &schemaInfo{
			CollectionSchema: schema,
			PkField:          &schemapb.FieldSchema{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
		queryInfos:             []*planpb.QueryInfo{{}},
		translatedOutputFields: []string{"intField"},
		node:                   nil,
		rerankMeta:             mustNewRerankMeta(s.T(), schema, funcScoreSchema),
	}

	pipeline, err := newPipeline(searchWithRerankPipe, task)
	s.NoError(err)
	pipeline.project = true

	searchResults := genTestSearchResultData(2, 10, schemapb.DataType_Int64, "intField", 101, false)
	results, _, err := pipeline.Run(context.Background(), s.span, []*internalpb.SearchResults{searchResults}, segcore.StorageCost{})

	s.NoError(err)
	s.NotNil(results)
	s.NotNil(results.Results)
	s.Equal(int64(2), results.Results.NumQueries)
	s.Equal(int64(10), results.Results.Topks[0])
	s.Equal(int64(10), results.Results.Topks[1])
	s.NotNil(results.Results.Ids)
	s.NotNil(results.Results.Ids.GetIntId())
	s.Len(results.Results.Ids.GetIntId().Data, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.Scores)
	s.Len(results.Results.Scores, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.FieldsData)
	s.Len(results.Results.FieldsData, 1) // One output field
	s.Equal("intField", results.Results.FieldsData[0].FieldName)
	s.Equal(int64(101), results.Results.FieldsData[0].FieldId)
	s.Equal(int64(2*10), results.GetResults().AllSearchCount)
}

func (s *SearchPipelineSuite) TestSearchWithRerankRequeryPipe() {
	functionSchema := &schemapb.FunctionSchema{
		Name:             "test",
		Type:             schemapb.FunctionType_Rerank,
		InputFieldNames:  []string{"intField"},
		OutputFieldNames: []string{},
		Params: []*commonpb.KeyValuePair{
			{Key: "reranker", Value: "decay"},
			{Key: "origin", Value: "4"},
			{Key: "scale", Value: "4"},
			{Key: "offset", Value: "4"},
			{Key: "decay", Value: "0.5"},
			{Key: "function", Value: "gauss"},
		},
	}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "intField", DataType: schemapb.DataType_Int64},
		},
	}
	funcScoreSchema := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{functionSchema}}

	task := &SearchTask{
		ctx:            context.Background(),
		collectionName: "test_collection",
		SearchRequest: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_Search,
				Timestamp: uint64(time.Now().UnixNano()),
			},
			MetricType:   "L2",
			Topk:         10,
			Nq:           2,
			PartitionIDs: []int64{1},
			CollectionID: 1,
			DbID:         1,
		},
		schema: &schemaInfo{
			CollectionSchema: schema,
			PkField:          &schemapb.FieldSchema{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
		queryInfos:             []*planpb.QueryInfo{{}},
		translatedOutputFields: []string{"intField"},
		node:                   nil,
		rerankMeta:             mustNewRerankMeta(s.T(), schema, funcScoreSchema),
		request:                &milvuspb.SearchRequest{Namespace: nil},
	}
	f1 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, "intField", 20)
	f1.FieldId = 101
	f2 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, "int64", 20)
	f2.FieldId = 100
	mocker := mockTest(s.T(), (*requeryOperator).requery, &milvuspb.QueryResults{
		FieldsData: []*schemapb.FieldData{f1, f2},
	}, segcore.StorageCost{}, nil)
	defer mocker.UnPatch()

	pipeline, err := newPipeline(searchWithRerankRequeryPipe, task)
	s.NoError(err)
	pipeline.project = true

	searchResults := genTestSearchResultData(2, 10, schemapb.DataType_Int64, "intField", 101, false)
	results, storageCost, err := pipeline.Run(context.Background(), s.span, []*internalpb.SearchResults{searchResults}, segcore.StorageCost{})

	s.NoError(err)
	s.NotNil(results)
	s.NotNil(results.Results)
	s.Equal(int64(2), results.Results.NumQueries)
	s.Equal(int64(10), results.Results.Topks[0])
	s.Equal(int64(10), results.Results.Topks[1])
	s.NotNil(results.Results.Ids)
	s.NotNil(results.Results.Ids.GetIntId())
	s.Len(results.Results.Ids.GetIntId().Data, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.Scores)
	s.Len(results.Results.Scores, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.FieldsData)
	s.Len(results.Results.FieldsData, 1) // One output field
	s.Equal("intField", results.Results.FieldsData[0].FieldName)
	s.Equal(int64(101), results.Results.FieldsData[0].FieldId)
	s.Equal(int64(0), storageCost.ScannedRemoteBytes)
	s.Equal(int64(0), storageCost.ScannedTotalBytes)
	s.Equal(int64(2*10), results.GetResults().AllSearchCount)
}

func (s *SearchPipelineSuite) TestHybridSearchPipe() {
	task := getHybridSearchTask("test_collection", [][]string{
		{"1", "2"},
		{"3", "4"},
	},
		[]string{},
	)

	pipeline, err := newPipeline(hybridSearchPipe, task)
	s.NoError(err)
	pipeline.project = true

	f1 := genTestSearchResultData(2, 10, schemapb.DataType_Int64, "intField", 101, true)
	f2 := genTestSearchResultData(2, 10, schemapb.DataType_Int64, "intField", 101, true)
	results, storageCost, err := pipeline.Run(context.Background(), s.span, []*internalpb.SearchResults{f1, f2}, segcore.StorageCost{ScannedRemoteBytes: 900, ScannedTotalBytes: 2000})

	s.NoError(err)
	s.NotNil(results)
	s.NotNil(results.Results)
	s.Equal(int64(2), results.Results.NumQueries)
	s.Equal(int64(10), results.Results.Topks[0])
	s.Equal(int64(10), results.Results.Topks[1])
	s.NotNil(results.Results.Ids)
	s.NotNil(results.Results.Ids.GetIntId())
	s.Len(results.Results.Ids.GetIntId().Data, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.Scores)
	s.Len(results.Results.Scores, 20) // 2 queries * 10 topk
	s.Equal(int64(900), storageCost.ScannedRemoteBytes)
	s.Equal(int64(2000), storageCost.ScannedTotalBytes)
	s.Equal(int64(2*2*10), results.GetResults().AllSearchCount)
}

func (s *SearchPipelineSuite) TestFilterFieldOperatorWithStructArrayFields() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "intField", DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "floatField", DataType: schemapb.DataType_Float},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				Name: "structArray",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 104, Name: "structArrayField", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32},
					{FieldID: 105, Name: "structVectorField", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector},
				},
			},
		},
	}

	task := &SearchTask{
		schema: &schemaInfo{
			CollectionSchema: schema,
		},
		translatedOutputFields: []string{"intField", "floatField", "structArrayField", "structVectorField"},
	}

	task.schema.PkField = &schemapb.FieldSchema{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
	op, err := newSearchPipeline(task)
	s.Require().NoError(err)

	// Create mock search results with fields including struct array fields
	searchResults := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			FieldsData: []*schemapb.FieldData{
				{FieldId: 101}, // intField
				{FieldId: 102}, // floatField
				{FieldId: 104}, // structArrayField
				{FieldId: 105}, // structVectorField
			},
		},
	}

	resultData, _, err := op.RunFromReduced(s.T().Context(), s.span, []*milvuspb.SearchResults{searchResults}, testSearchScoreInfos("IP"), segcore.StorageCost{})
	s.NoError(err)
	s.NotNil(resultData)
	s.NotNil(resultData.Results.FieldsData)
	s.Len(resultData.Results.FieldsData, 4)

	// Verify all fields including struct array fields got their names and types set
	for _, field := range resultData.Results.FieldsData {
		switch field.FieldId {
		case 101:
			s.Equal("intField", field.FieldName)
			s.Equal(schemapb.DataType_Int64, field.Type)
			s.False(field.IsDynamic)
		case 102:
			s.Equal("floatField", field.FieldName)
			s.Equal(schemapb.DataType_Float, field.Type)
			s.False(field.IsDynamic)
		case 104:
			// Struct array field should be handled by GetAllFieldSchemas
			s.Equal("structArrayField", field.FieldName)
			s.Equal(schemapb.DataType_Array, field.Type)
			s.False(field.IsDynamic)
		case 105:
			// Struct array vector field should be handled by GetAllFieldSchemas
			s.Equal("structVectorField", field.FieldName)
			s.Equal(schemapb.DataType_ArrayOfVector, field.Type)
			s.False(field.IsDynamic)
		}
	}
}

func (s *SearchPipelineSuite) TestEndOperatorRoundsScores() {
	task := &SearchTask{
		queryInfos: []*planpb.QueryInfo{{RoundDecimal: 0}},
		schema: &schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{},
		},
	}

	task.schema.PkField = &schemapb.FieldSchema{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
	op, err := newSearchPipeline(task)
	s.Require().NoError(err)

	searchResults := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Scores: []float32{0.49, 0.36},
		},
	}

	resultData, _, err := op.RunFromReduced(s.T().Context(), s.span, []*milvuspb.SearchResults{searchResults}, testSearchScoreInfos("IP"), segcore.StorageCost{})
	s.NoError(err)

	s.Equal([]float32{0, 0}, resultData.GetResults().GetScores())
}

func (s *SearchPipelineSuite) TestEndOperatorKeepsScoresWhenRoundDecimalDisabled() {
	task := &SearchTask{
		queryInfos: []*planpb.QueryInfo{{RoundDecimal: -1}},
		schema: &schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{},
		},
	}

	task.schema.PkField = &schemapb.FieldSchema{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
	op, err := newSearchPipeline(task)
	s.Require().NoError(err)

	searchResults := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Scores: []float32{0.49, 0.36},
		},
	}

	resultData, _, err := op.RunFromReduced(s.T().Context(), s.span, []*milvuspb.SearchResults{searchResults}, testSearchScoreInfos("IP"), segcore.StorageCost{})
	s.NoError(err)

	s.Equal([]float32{float32(0.49), float32(0.36)}, resultData.GetResults().GetScores())
}

func (s *SearchPipelineSuite) TestEndOperatorKeepsAdvancedRerankScores() {
	task := getHybridSearchTask("test", [][]string{{"query"}}, nil)
	task.Nq = 1
	task.SubReqs = task.SubReqs[:1]
	task.queryInfos = []*planpb.QueryInfo{{RoundDecimal: 0}}
	task.rankParams.roundDecimal = 0
	repr, err := chain.ProtoChainToRepr(l2LimitFunctionChain(2))
	s.Require().NoError(err)
	task.rerankMeta = &functionChainRerankMeta{repr: repr}
	p, err := newSearchPipeline(task)
	s.Require().NoError(err)
	s.True(p.layout.IsAdvanced)
	input := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{
		NumQueries: 1, Topks: []int64{2}, Ids: testSearchResultIDs(8, 9), Scores: []float32{.99, .88},
	}}
	result, _, err := p.RunFromReduced(s.T().Context(), s.span, []*milvuspb.SearchResults{input}, testSearchScoreInfos("IP"), segcore.StorageCost{})
	s.Require().NoError(err)
	s.Equal([]float32{.99, .88}, result.GetResults().GetScores())
}

func (s *SearchPipelineSuite) TestHybridSearchWithRequeryAndRerankByDataPipe() {
	task := getHybridSearchTask("test_collection", [][]string{
		{"1", "2"},
		{"3", "4"},
	},
		[]string{"intField"},
	)

	f1 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, "intField", 20)
	f1.FieldId = 101
	f2 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, "int64", 20)
	f2.FieldId = 100
	mocker := mockTest(s.T(), (*requeryOperator).requery, &milvuspb.QueryResults{
		FieldsData: []*schemapb.FieldData{f1, f2},
	}, segcore.StorageCost{}, nil)
	defer mocker.UnPatch()

	pipeline, err := newPipeline(hybridSearchWithRequeryAndRerankByFieldDataPipe, task)
	s.NoError(err)
	pipeline.project = true
	d1 := genTestSearchResultData(2, 10, schemapb.DataType_Int64, "intField", 101, true)
	d2 := genTestSearchResultData(2, 10, schemapb.DataType_Int64, "intField", 101, true)
	results, _, err := pipeline.Run(context.Background(), s.span, []*internalpb.SearchResults{d1, d2}, segcore.StorageCost{})

	s.NoError(err)
	s.NotNil(results)
	s.NotNil(results.Results)
	s.Equal(int64(2), results.Results.NumQueries)
	s.Equal(int64(10), results.Results.Topks[0])
	s.Equal(int64(10), results.Results.Topks[1])
	s.NotNil(results.Results.Ids)
	s.NotNil(results.Results.Ids.GetIntId())
	s.Len(results.Results.Ids.GetIntId().Data, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.Scores)
	s.Len(results.Results.Scores, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.FieldsData)
	s.Len(results.Results.FieldsData, 1) // One output field
	s.Equal("intField", results.Results.FieldsData[0].FieldName)
	s.Equal(int64(101), results.Results.FieldsData[0].FieldId)
	s.Equal(int64(2*2*10), results.GetResults().AllSearchCount)
}

func (s *SearchPipelineSuite) TestHybridSearchWithRequeryAndRerankByDataPipe_ElementLevelRequeryUsesPKs() {
	task := getHybridSearchTask("test_collection", [][]string{
		{"1"},
		{"2"},
	}, []string{"intField"})
	task.hybridElementLevel = true

	input := &milvuspb.SearchResults{
		Status: merr.Success(),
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
			AllSearchCount: 3,
		},
	}
	pkField := &schemapb.FieldData{
		Type:      schemapb.DataType_Int64,
		FieldName: "int64",
		FieldId:   100,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: []int64{10, 20}},
				},
			},
		},
	}
	intField := &schemapb.FieldData{
		Type:      schemapb.DataType_Int64,
		FieldName: "intField",
		FieldId:   101,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: []int64{100, 200}},
				},
			},
		},
	}

	task.SubReqs = task.SubReqs[:1]
	task.queryInfos = task.queryInfos[:1]
	task.hybridSubSearchInfos = []hybridSubSearchInfo{{Kind: hybridSubSearchStructElement, ParentStructFieldName: "items"}}
	var requested []int64
	queryPatch := mockey.Mock((*requeryOperator).requery).To(func(_ *requeryOperator, _ context.Context, _ trace.Span, ids *schemapb.IDs, _ []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
		requested = slices.Clone(ids.GetIntId().GetData())
		return &milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{intField, pkField}}, segcore.StorageCost{ScannedRemoteBytes: 3, ScannedTotalBytes: 5}, nil
	}).Build()
	defer queryPatch.UnPatch()
	var observed *schemapb.SearchResultData
	rankPatch := mockey.Mock(nodes.ScoreRerankNode).To(func(id dag.NodeID, ref dag.Ref[*frame.SearchFrame], _ frame.RerankSpec) dag.Node[*frame.SearchFrame] {
		return dag.NewFuncNode(dag.NodeSpec{ID: id, Kind: frame.KindCompute}.WithDeps(ref), func(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
			f, err := dag.MustRead(in, ref)
			if err != nil {
				return dag.Result[*frame.SearchFrame]{}, err
			}
			observed = proto.CloneOf(f.Results[0])
			out := *f
			out.Mode = frame.SearchFused
			out.Results = []*schemapb.SearchResultData{{NumQueries: 1, TopK: 2, Topks: []int64{2}, Ids: testSearchResultIDs(10, 20), Scores: []float32{0.99, 0.88}, ElementIndices: &schemapb.LongArray{Data: []int64{2, 1}}}}
			return dag.Continue(&out), nil
		})
	}).Build()
	defer rankPatch.UnPatch()
	pipeline, err := newPipeline(hybridSearchWithRequeryAndRerankByFieldDataPipe, task)
	s.Require().NoError(err)
	pipeline.project = true
	results, cost, err := pipeline.RunFromReduced(s.T().Context(), s.span, []*milvuspb.SearchResults{input}, testSearchScoreInfos("IP"), segcore.StorageCost{ScannedRemoteBytes: 10, ScannedTotalBytes: 20})
	s.Require().NoError(err)
	s.Equal(1, queryPatch.Times())
	s.Equal([]int64{10, 20}, requested)
	s.Equal(segcore.StorageCost{ScannedRemoteBytes: 13, ScannedTotalBytes: 25}, cost)
	s.Require().NotNil(observed)
	s.Equal([]int64{10, 10, 20}, observed.GetIds().GetIntId().GetData())
	s.Equal([]int64{0, 2, 1}, observed.GetElementIndices().GetData())
	s.Nil(observed.GetIds().GetStrId())
	s.Equal([]int64{100, 100, 200}, observed.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	result := results.GetResults()
	s.Equal([]int64{10, 20}, result.GetIds().GetIntId().GetData())
	s.Equal([]int64{2, 1}, result.GetElementIndices().GetData())
	s.Equal([]float32{0.99, 0.88}, result.GetScores())
	s.Equal([]int64{100, 200}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

func (s *SearchPipelineSuite) TestHybridSearchWithRequeryPipe() {
	task := getHybridSearchTask("test_collection", [][]string{
		{"1", "2"},
		{"3", "4"},
	},
		[]string{"intField"},
	)

	f1 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, "intField", 20)
	f1.FieldId = 101
	f2 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, "int64", 20)
	f2.FieldId = 100
	mocker := mockTest(s.T(), (*requeryOperator).requery, &milvuspb.QueryResults{
		FieldsData: []*schemapb.FieldData{f1, f2},
	}, segcore.StorageCost{}, nil)
	defer mocker.UnPatch()

	pipeline, err := newPipeline(hybridSearchWithRequeryPipe, task)
	s.NoError(err)
	pipeline.project = true

	d1 := genTestSearchResultData(2, 10, schemapb.DataType_Int64, "intField", 101, true)
	d2 := genTestSearchResultData(2, 10, schemapb.DataType_Int64, "intField", 101, true)
	results, _, err := pipeline.Run(context.Background(), s.span, []*internalpb.SearchResults{d1, d2}, segcore.StorageCost{})

	s.NoError(err)
	s.NotNil(results)
	s.NotNil(results.Results)
	s.Equal(int64(2), results.Results.NumQueries)
	s.Equal(int64(10), results.Results.Topks[0])
	s.Equal(int64(10), results.Results.Topks[1])
	s.NotNil(results.Results.Ids)
	s.NotNil(results.Results.Ids.GetIntId())
	s.Len(results.Results.Ids.GetIntId().Data, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.Scores)
	s.Len(results.Results.Scores, 20) // 2 queries * 10 topk
	s.NotNil(results.Results.FieldsData)
	s.Len(results.Results.FieldsData, 1) // One output field
	s.Equal("intField", results.Results.FieldsData[0].FieldName)
	s.Equal(int64(101), results.Results.FieldsData[0].FieldId)
	s.Equal(int64(2*2*10), results.GetResults().AllSearchCount)
}

func getHybridSearchTask(collName string, data [][]string, outputFields []string) *SearchTask {
	subReqs := []*milvuspb.SubSearchRequest{}
	for _, item := range data {
		subReq := &milvuspb.SubSearchRequest{
			SearchParams: []*commonpb.KeyValuePair{
				{Key: TopKKey, Value: "10"},
			},
			Nq: int64(len(item)),
		}
		subReqs = append(subReqs, subReq)
	}
	functionSchema := &schemapb.FunctionSchema{
		Name:             "test",
		Type:             schemapb.FunctionType_Rerank,
		InputFieldNames:  []string{},
		OutputFieldNames: []string{},
		Params: []*commonpb.KeyValuePair{
			{Key: "reranker", Value: "rrf"},
		},
	}

	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "intField", DataType: schemapb.DataType_Int64},
		},
	}
	funcScoreSchema := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{functionSchema}}
	rerankMeta, err := newRerankMeta(schema, funcScoreSchema)
	if err != nil {
		panic(err)
	}
	task := &SearchTask{
		ctx:            context.Background(),
		collectionName: collName,
		SearchRequest: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_Search,
				Timestamp: uint64(time.Now().UnixNano()),
			},
			Topk:       10,
			Nq:         2,
			IsAdvanced: true,
			SubReqs: []*internalpb.SubSearchRequest{
				{
					Topk: 10,
					Nq:   2,
				},
				{
					Topk: 10,
					Nq:   2,
				},
			},
		},
		request: &milvuspb.SearchRequest{
			CollectionName: collName,
			SubReqs:        subReqs,
			SearchParams: []*commonpb.KeyValuePair{
				{Key: LimitKey, Value: "10"},
			},
			FunctionScore: funcScoreSchema,
			OutputFields:  outputFields,
		},
		schema: &schemaInfo{
			CollectionSchema: schema,
			PkField:          &schemapb.FieldSchema{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},

		tr: timerecord.NewTimeRecorder("test-search"),
		rankParams: &rankParams{
			limit:        10,
			offset:       0,
			roundDecimal: 0,
		},
		queryInfos:             []*planpb.QueryInfo{{}, {}},
		rerankMeta:             rerankMeta,
		translatedOutputFields: outputFields,
	}
	return task
}

// Test parseOrderByFields function
func (s *SearchPipelineSuite) TestParseOrderByFields() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id", DataType: schemapb.DataType_Int64},
			{Name: "score", DataType: schemapb.DataType_Float},
			{Name: "name", DataType: schemapb.DataType_VarChar},
			{Name: "active", DataType: schemapb.DataType_Bool},
			{Name: "vector", DataType: schemapb.DataType_FloatVector},
		},
	}

	// Test empty order_by_fields
	params := []*commonpb.KeyValuePair{}
	result, err := parseOrderByFields(params, schema)
	s.NoError(err)
	s.Nil(result)

	// Test single field ascending (default)
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)
	s.True(result[0].Ascending)
	s.False(result[0].NullsFirst)

	// Test single field with explicit asc
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:asc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)
	s.True(result[0].Ascending)
	s.False(result[0].NullsFirst)

	// Test single field descending
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:desc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)
	s.False(result[0].Ascending)
	s.True(result[0].NullsFirst)

	// Test explicit null ordering
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:asc:nulls_first"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.True(result[0].Ascending)
	s.True(result[0].NullsFirst)

	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:desc:nulls_last"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.False(result[0].Ascending)
	s.False(result[0].NullsFirst)

	// Test multiple fields
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:desc,name:asc,id"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 3)
	s.Equal("score", result[0].FieldName)
	s.False(result[0].Ascending)
	s.True(result[0].NullsFirst)
	s.Equal("name", result[1].FieldName)
	s.True(result[1].Ascending)
	s.False(result[1].NullsFirst)
	s.Equal("id", result[2].FieldName)
	s.True(result[2].Ascending)
	s.False(result[2].NullsFirst)

	// Test invalid direction
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:invalid"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "invalid order direction")

	// Test invalid null ordering
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:asc:nulls_middle"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "invalid null ordering 'nulls_middle', expected 'nulls_first' or 'nulls_last'")

	// Test non-existent field
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "nonexistent"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "does not exist")

	// Test unsortable type (vector)
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "vector"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "unsortable type")

	// Test empty field name
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: ":asc"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "empty field name")
}

// Test parseOrderByFields with various input formats and edge cases
func (s *SearchPipelineSuite) TestParseOrderByFieldsEdgeCases() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id", DataType: schemapb.DataType_Int64},
			{Name: "score", DataType: schemapb.DataType_Float},
			{Name: "name", DataType: schemapb.DataType_VarChar},
		},
	}

	// Test whitespace handling - spaces around field name
	params := []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "  score  "}}
	result, err := parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)

	// Test whitespace handling - spaces around colon
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score : desc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)
	s.False(result[0].Ascending)

	// Test whitespace handling - spaces around comma
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:desc , name:asc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 2)
	s.Equal("score", result[0].FieldName)
	s.Equal("name", result[1].FieldName)

	// Test case insensitivity - uppercase ASC
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:ASC"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.True(result[0].Ascending)

	// Test case insensitivity - uppercase DESC
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:DESC"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.False(result[0].Ascending)

	// Test case insensitivity - mixed case
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:Desc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.False(result[0].Ascending)

	// Test "ascending" keyword
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:ascending"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.True(result[0].Ascending)

	// Test "descending" keyword
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:descending"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.False(result[0].Ascending)

	// Test empty string value
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: ""}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Nil(result)

	// Test trailing comma - should skip empty part
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:asc,"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)

	// Test leading comma - should skip empty part
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: ",score:asc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)

	// Test multiple commas - should skip empty parts
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:asc,,name:desc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 2)

	// Test only commas - should return nil
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: ",,,"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Nil(result)

	// Test key not present - should return nil
	params = []*commonpb.KeyValuePair{{Key: "other_key", Value: "score:asc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Nil(result)

	// Test all supported sortable types
	schemaAllTypes := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "f_bool", DataType: schemapb.DataType_Bool},
			{Name: "f_int8", DataType: schemapb.DataType_Int8},
			{Name: "f_int16", DataType: schemapb.DataType_Int16},
			{Name: "f_int32", DataType: schemapb.DataType_Int32},
			{Name: "f_int64", DataType: schemapb.DataType_Int64},
			{Name: "f_float", DataType: schemapb.DataType_Float},
			{Name: "f_double", DataType: schemapb.DataType_Double},
			{Name: "f_string", DataType: schemapb.DataType_String},
			{Name: "f_varchar", DataType: schemapb.DataType_VarChar},
		},
	}

	// All these should be valid
	for _, fieldName := range []string{"f_bool", "f_int8", "f_int16", "f_int32", "f_int64", "f_float", "f_double", "f_string", "f_varchar"} {
		params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: fieldName}}
		result, err = parseOrderByFields(params, schemaAllTypes)
		s.NoError(err, "field %s should be sortable", fieldName)
		s.Len(result, 1)
		s.Equal(fieldName, result[0].FieldName)
	}

	// Test unsortable types
	// Note: JSON without path syntax is not directly sortable; use path syntax like field["key"] instead
	schemaUnsortable := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "f_float_vector", DataType: schemapb.DataType_FloatVector},
			{Name: "f_binary_vector", DataType: schemapb.DataType_BinaryVector},
			{Name: "f_array", DataType: schemapb.DataType_Array},
			{Name: "f_json", DataType: schemapb.DataType_JSON},
		},
	}

	for _, fieldName := range []string{"f_float_vector", "f_binary_vector", "f_array", "f_json"} {
		params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: fieldName}}
		_, err = parseOrderByFields(params, schemaUnsortable)
		s.Error(err, "field %s should not be sortable", fieldName)
		s.Contains(err.Error(), "unsortable type")
	}
}

// Test isSortableFieldType function
func (s *SearchPipelineSuite) TestIsSortableFieldType() {
	// Sortable types
	s.True(isSortableFieldType(schemapb.DataType_Bool))
	s.True(isSortableFieldType(schemapb.DataType_Int8))
	s.True(isSortableFieldType(schemapb.DataType_Int16))
	s.True(isSortableFieldType(schemapb.DataType_Int32))
	s.True(isSortableFieldType(schemapb.DataType_Int64))
	s.True(isSortableFieldType(schemapb.DataType_Float))
	s.True(isSortableFieldType(schemapb.DataType_Double))
	s.True(isSortableFieldType(schemapb.DataType_String))
	s.True(isSortableFieldType(schemapb.DataType_VarChar))

	// Non-sortable types
	// Note: JSON type requires path syntax (e.g., field["key"]) for sorting
	s.False(isSortableFieldType(schemapb.DataType_JSON))
	s.False(isSortableFieldType(schemapb.DataType_FloatVector))
	s.False(isSortableFieldType(schemapb.DataType_BinaryVector))
	s.False(isSortableFieldType(schemapb.DataType_Array))
}

func (s *SearchPipelineSuite) TestNewSearchReduceOperatorUsesPipelineOffsetParam() {
	task := &SearchTask{
		ctx: context.Background(),
		SearchRequest: &internalpb.SearchRequest{
			Nq:           1,
			Topk:         3,
			Offset:       2,
			CollectionID: 100,
			PartitionIDs: []int64{10},
		},
		schema: mustNewSchemaInfo(&schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		}),
		queryInfos: []*planpb.QueryInfo{{}},
	}

	op, err := newPipeline(searchWithOrderByPipe, task)

	s.NoError(err)
	s.Equal(int64(0), op.reduce.ReduceOffset)
}

func (s *SearchPipelineSuite) TestNewOrderByOperatorUsesPluralGroupByFieldIDs() {
	task := &SearchTask{
		orderByFields: []OrderByField{{FieldName: "price", Ascending: true}},
		queryInfos: []*planpb.QueryInfo{{
			GroupByFieldId:  -1,
			GroupByFieldIds: []int64{101, 102},
			GroupSize:       2,
		}},
	}

	task.schema = &schemaInfo{PkField: &schemapb.FieldSchema{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}}
	op, err := newBuiltInPipeline(task)
	s.NoError(err)
	orderByOp := op.order
	s.Equal(int64(101), orderByOp.GroupByFieldID)
	s.Equal(int64(2), orderByOp.GroupSize)
}

func (s *SearchPipelineSuite) TestParseOrderByFieldsWithJSONPath() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "metadata", DataType: schemapb.DataType_JSON},
			{FieldID: 102, Name: "score", DataType: schemapb.DataType_Float},
		},
	}

	// Test JSON path with ascending
	params := []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `metadata["price"]:asc`}}
	result, err := parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("metadata", result[0].FieldName)
	s.Equal(int64(101), result[0].FieldID)
	s.Equal("/price", result[0].JSONPath)
	s.True(result[0].Ascending)
	s.False(result[0].NullsFirst)
	s.Equal("metadata", result[0].OutputFieldName) // Regular JSON: request whole field
	s.False(result[0].IsDynamicField)              // Not a dynamic field

	// Test JSON path with descending
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `metadata["rating"]:desc:nulls_last`}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("metadata", result[0].FieldName)
	s.Equal("/rating", result[0].JSONPath)
	s.False(result[0].Ascending)
	s.False(result[0].NullsFirst)
	s.Equal("metadata", result[0].OutputFieldName) // Regular JSON: request whole field
	s.False(result[0].IsDynamicField)

	// Test mixed: regular field + JSON path
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `score:desc,metadata["price"]:asc`}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 2)
	// First field: regular
	s.Equal("score", result[0].FieldName)
	s.Equal("", result[0].JSONPath)
	s.False(result[0].Ascending)
	s.True(result[0].NullsFirst)
	// Second field: JSON path
	s.Equal("metadata", result[1].FieldName)
	s.Equal("/price", result[1].JSONPath)
	s.True(result[1].Ascending)
	s.False(result[1].NullsFirst)

	// Test nested JSON path
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `metadata["user"]["age"]:asc`}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("metadata", result[0].FieldName)
	s.Equal("/user/age", result[0].JSONPath)
}

// Test parseOrderByFields with dynamic fields
func (s *SearchPipelineSuite) TestParseOrderByFieldsWithDynamicField() {
	schema := &schemapb.CollectionSchema{
		EnableDynamicField: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector},
			{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
		},
	}

	// Test dynamic field key without brackets (age -> $meta["age"])
	params := []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "age:asc"}}
	result, err := parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("$meta", result[0].FieldName)
	s.Equal(int64(102), result[0].FieldID)
	s.Equal("/age", result[0].JSONPath)
	s.True(result[0].Ascending)
	s.False(result[0].NullsFirst)
	s.Equal("age", result[0].OutputFieldName) // Dynamic field: use original key for requery
	s.True(result[0].IsDynamicField)          // Is a dynamic field - QueryNode extracts subfield

	// Test dynamic field with explicit path
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `$meta["category"]:desc:nulls_last`}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("$meta", result[0].FieldName)
	s.Equal("/category", result[0].JSONPath)
	s.False(result[0].Ascending)
	s.False(result[0].NullsFirst)
	s.Equal(`$meta["category"]`, result[0].OutputFieldName) // Explicit path for requery
	s.True(result[0].IsDynamicField)

	// Test unknown field with brackets treated as dynamic (e.g., dyn_meta["price"])
	// outputFieldName should be baseName ("dyn_meta"), NOT fieldSpec ("dyn_meta[\"price\"]"),
	// because the output field parser would reject multi-level dynamic paths like $meta["dyn_meta"]["price"].
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `dyn_meta["price"]:asc`}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("$meta", result[0].FieldName)
	s.Equal("/dyn_meta/price", result[0].JSONPath)
	s.True(result[0].Ascending)
	s.False(result[0].NullsFirst)
	s.Equal("dyn_meta", result[0].OutputFieldName) // Base name only; full path would cause multi-level rejection
	s.True(result[0].IsDynamicField)
}

// Test splitOrderByFieldOptions helper
func (s *SearchPipelineSuite) TestSplitOrderByFieldOptions() {
	// Simple field
	field, dir, nullOrdering, err := splitOrderByFieldOptions("name:asc")
	s.NoError(err)
	s.Equal("name", field)
	s.Equal("asc", dir)
	s.Equal("", nullOrdering)

	// Field without direction
	field, dir, nullOrdering, err = splitOrderByFieldOptions("name")
	s.NoError(err)
	s.Equal("name", field)
	s.Equal("", dir)
	s.Equal("", nullOrdering)

	// JSON path with direction
	field, dir, nullOrdering, err = splitOrderByFieldOptions(`metadata["price"]:desc`)
	s.NoError(err)
	s.Equal(`metadata["price"]`, field)
	s.Equal("desc", dir)
	s.Equal("", nullOrdering)

	// JSON path without direction
	field, dir, nullOrdering, err = splitOrderByFieldOptions(`metadata["price"]`)
	s.NoError(err)
	s.Equal(`metadata["price"]`, field)
	s.Equal("", dir)
	s.Equal("", nullOrdering)

	// Nested JSON path with direction
	field, dir, nullOrdering, err = splitOrderByFieldOptions(`data["user"]["age"]:asc`)
	s.NoError(err)
	s.Equal(`data["user"]["age"]`, field)
	s.Equal("asc", dir)
	s.Equal("", nullOrdering)

	// JSON path with colon in value and explicit null ordering
	field, dir, nullOrdering, err = splitOrderByFieldOptions(`metadata["key:with:colons"]:asc:nulls_last`)
	s.NoError(err)
	s.Equal(`metadata["key:with:colons"]`, field)
	s.Equal("asc", dir)
	s.Equal("nulls_last", nullOrdering)

	_, _, _, err = splitOrderByFieldOptions(`metadata["price"]:asc:nulls_last:extra`)
	s.Error(err)
	s.Contains(err.Error(), "too many order_by field options")
}

// Test parseOrderByFields error cases for better coverage
func (s *SearchPipelineSuite) TestParseOrderByFieldsErrors() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector},
			{FieldID: 102, Name: "score", DataType: schemapb.DataType_Float},
			{FieldID: 103, Name: "metadata", DataType: schemapb.DataType_JSON},
		},
	}

	// Test invalid direction
	params := []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:invalid"}}
	_, err := parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "invalid order direction")

	// Test non-JSON field with brackets
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `score["key"]:asc`}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "not a JSON type")

	// Test unknown field with brackets and no dynamic field
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `unknown["key"]:asc`}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "not found")

	// Test unknown field without brackets and no dynamic field
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "unknown_field:asc"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "does not exist")

	// Test unsortable field type (vector)
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "vector:asc"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "unsortable type")

	// Test JSON field without path - not allowed, must use path syntax like metadata["key"]
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "metadata:asc"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "unsortable type")
	s.Contains(err.Error(), "JSON")
}

// TestNewSearchPipelineWithOrderBy tests that newSearchPipeline correctly routes
// to searchWithOrderByPipe when orderByFields is set
func (s *SearchPipelineSuite) TestNewSearchPipelineWithOrderBy() {
	collectionName := "test_collection"

	// Mock requery operation
	f1 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, "intField", 20)
	f1.FieldId = 101
	f2 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, "int64", 20)
	f2.FieldId = 100
	mocker := mockTest(s.T(), (*requeryOperator).requery, &milvuspb.QueryResults{
		FieldsData: []*schemapb.FieldData{f1, f2},
	}, segcore.StorageCost{ScannedRemoteBytes: 100, ScannedTotalBytes: 200}, nil)
	defer mocker.UnPatch()

	task := &SearchTask{
		ctx:            context.Background(),
		collectionName: collectionName,
		SearchRequest: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_Search,
				Timestamp: uint64(time.Now().UnixNano()),
			},
			MetricType:   "L2",
			Topk:         10,
			Nq:           2,
			PartitionIDs: []int64{1},
			CollectionID: 1,
			DbID:         1,
			IsAdvanced:   false, // Regular search, not hybrid
		},
		schema: &schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "intField", DataType: schemapb.DataType_Int64},
				},
			},
			PkField: &schemapb.FieldSchema{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
		queryInfos:             []*planpb.QueryInfo{{}},
		translatedOutputFields: []string{"intField"},
		request:                &milvuspb.SearchRequest{Namespace: nil},
		// Set orderByFields to trigger searchWithOrderByPipe
		orderByFields: []OrderByField{
			{FieldName: "intField", OutputFieldName: "intField", Ascending: true},
		},
	}

	// Use newSearchPipeline (the actual entry point)
	pipeline, err := newSearchPipeline(task)
	s.NoError(err)
	s.NotNil(pipeline)

	// Run the pipeline with test data
	sr := genTestSearchResultData(2, 10, schemapb.DataType_Int64, "intField", 101, false)
	results, _, err := pipeline.Run(context.Background(), s.span, []*internalpb.SearchResults{sr}, segcore.StorageCost{ScannedRemoteBytes: 100, ScannedTotalBytes: 200})
	s.NoError(err)
	s.NotNil(results)
	s.NotNil(results.Results)
	s.Equal(int64(2), results.Results.NumQueries)
}

func (s *SearchPipelineSuite) TestNewRequeryOperator_WithHighlightDynamicFields() {
	// Test that highlight dynamic fields are added to requery output
	schema := &schemaInfo{
		CollectionSchema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "title", DataType: schemapb.DataType_VarChar},
			},
		},
		PkField: &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}

	// Mock highlighter with dynamic field names
	mockHighlighter := &SemanticHighlighter{highlight: &highlight.SemanticHighlight{}}
	mockDynFields := mockTestTo(s.T(), (*SemanticHighlighter).DynamicFieldNames, func(h *SemanticHighlighter) []string {
		return []string{"dyn_field1", "dyn_field2"}
	})
	defer mockDynFields.UnPatch()

	task := &SearchTask{
		ctx:            context.Background(),
		collectionName: "test_collection",
		SearchRequest: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_Search,
				Timestamp: uint64(time.Now().UnixNano()),
			},
		},
		request: &milvuspb.SearchRequest{
			CollectionName: "test_collection",
		},
		schema:                 schema,
		translatedOutputFields: []string{"title"},
		highlighter:            mockHighlighter,
		tr:                     timerecord.NewTimeRecorder("test"),
	}

	op, err := newRequeryOperator(task, task.searchReadBinding())
	s.NoError(err)
	s.NotNil(op)

	// Verify that dynamic fields from highlighter are included in output fields
	s.Contains(op.outputFieldNames, "title")
	s.Contains(op.outputFieldNames, "dyn_field1")
	s.Contains(op.outputFieldNames, "dyn_field2")
}

func (s *SearchPipelineSuite) TestNewRequeryOperatorIncludesOrderByOutputFieldNames() {
	schema := &schemaInfo{
		CollectionSchema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "title", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "metadata", DataType: schemapb.DataType_JSON},
				{FieldID: 103, Name: "price", DataType: schemapb.DataType_Int64},
			},
		},
		PkField: &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}
	task := &SearchTask{
		ctx:            context.Background(),
		collectionName: "test_collection",
		SearchRequest:  &internalpb.SearchRequest{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_Search}},
		request:        &milvuspb.SearchRequest{CollectionName: "test_collection"},
		schema:         schema,
		translatedOutputFields: []string{
			"title",
		},
		orderByFields: []OrderByField{
			{FieldName: "price", OutputFieldName: "price"},
			{FieldName: "metadata", JSONPath: "/score", OutputFieldName: "metadata"},
			{FieldName: "$meta", JSONPath: "/dynamic_price", OutputFieldName: "dynamic_price", IsDynamicField: true},
		},
		tr: timerecord.NewTimeRecorder("test"),
	}

	op, err := newRequeryOperator(task, task.searchReadBinding())
	s.NoError(err)

	s.ElementsMatch([]string{"title", "price", "metadata", "dynamic_price"}, op.outputFieldNames)
}

func (s *SearchPipelineSuite) TestNewRequeryOperator_WithoutHighlighter() {
	// Test that without highlighter, only translated output fields are included
	schema := &schemaInfo{
		CollectionSchema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "title", DataType: schemapb.DataType_VarChar},
			},
		},
		PkField: &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}

	task := &SearchTask{
		ctx:            context.Background(),
		collectionName: "test_collection",
		SearchRequest: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_Search,
				Timestamp: uint64(time.Now().UnixNano()),
			},
		},
		request: &milvuspb.SearchRequest{
			CollectionName: "test_collection",
		},
		schema:                 schema,
		translatedOutputFields: []string{"title"},
		highlighter:            nil, // No highlighter
		tr:                     timerecord.NewTimeRecorder("test"),
	}

	op, err := newRequeryOperator(task, task.searchReadBinding())
	s.NoError(err)
	s.NotNil(op)

	// Verify only translated output fields are included
	s.Equal([]string{"title"}, op.outputFieldNames)
}

func (s *SearchPipelineSuite) TestNewBuiltInPipelineWithAggCtx() {
	// searchWithAggPipe now chains searchReduceOp → aggregateOp, so the task
	// needs a schema with a PK so searchReduceOp's factory can initialize.
	pkField := &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
	aggCtx, err := agg.NewContext(1, nil, nil, nil)
	s.Require().NoError(err)
	task := &SearchTask{
		SearchRequest: &internalpb.SearchRequest{IsAdvanced: false},
		aggCtx:        aggCtx,
		schema: &schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pkField}},
			PkField:          pkField,
		},
		queryInfos: []*planpb.QueryInfo{{}},
	}

	pipeline, err := newBuiltInPipeline(task)
	s.NoError(err)
	s.NotNil(pipeline)
	s.Equal(searchWithAggPipe, pipeline.name)
}

func (s *SearchPipelineSuite) TestNewSearchPipelineWithAggCtxSkipsEndNode() {
	pkField := &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
	aggCtx, err := agg.NewContext(1, nil, nil, nil)
	s.Require().NoError(err)
	task := &SearchTask{
		SearchRequest: &internalpb.SearchRequest{IsAdvanced: false},
		aggCtx:        aggCtx,
		schema: &schemaInfo{
			CollectionSchema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pkField}},
			PkField:          pkField,
		},
		queryInfos:  []*planpb.QueryInfo{{}},
		highlighter: nil,
	}

	pipeline, err := newSearchPipeline(task)
	s.NoError(err)
	s.NotNil(pipeline)
	s.Equal(searchWithAggPipe, pipeline.name)
	s.False(pipeline.project)
	s.Nil(pipeline.highlight)
}

func (s *SearchPipelineSuite) TestNewRequeryOperator_WithHighlighterNoDynamicFields() {
	// Test that highlighter with empty dynamic fields doesn't affect output
	schema := &schemaInfo{
		CollectionSchema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "title", DataType: schemapb.DataType_VarChar},
			},
		},
		PkField: &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}

	// Mock highlighter with empty dynamic field names
	mockHighlighter := &SemanticHighlighter{highlight: &highlight.SemanticHighlight{}}
	mockDynFields := mockTestTo(s.T(), (*SemanticHighlighter).DynamicFieldNames, func(h *SemanticHighlighter) []string {
		return []string{} // Empty dynamic fields
	})
	defer mockDynFields.UnPatch()

	task := &SearchTask{
		ctx:            context.Background(),
		collectionName: "test_collection",
		SearchRequest: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_Search,
				Timestamp: uint64(time.Now().UnixNano()),
			},
		},
		request: &milvuspb.SearchRequest{
			CollectionName: "test_collection",
		},
		schema:                 schema,
		translatedOutputFields: []string{"title"},
		highlighter:            mockHighlighter,
		tr:                     timerecord.NewTimeRecorder("test"),
	}

	op, err := newRequeryOperator(task, task.searchReadBinding())
	s.NoError(err)
	s.NotNil(op)

	// Verify only translated output fields are included (no dynamic fields added)
	s.Equal([]string{"title"}, op.outputFieldNames)
}

func (s *SearchPipelineSuite) TestFunctionScoreDuplicateInputs() {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "price", DataType: schemapb.DataType_Int64},
	}}
	for _, ranker := range []string{"rrf", "weighted", "decay"} {
		for _, rows := range []int64{0, 2} {
			s.Run(fmt.Sprintf("%s/rows%d", ranker, rows), func() {
				params := []*commonpb.KeyValuePair{{Key: "reranker", Value: ranker}}
				if ranker == "weighted" {
					params = append(params, &commonpb.KeyValuePair{Key: "weights", Value: "[1]"})
				}
				if ranker == "decay" {
					params = append(params, &commonpb.KeyValuePair{Key: "function", Value: "gauss"}, &commonpb.KeyValuePair{Key: "origin", Value: "0"}, &commonpb.KeyValuePair{Key: "scale", Value: "10"})
				}
				score := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_Rerank, InputFieldNames: []string{"price", "price"}, Params: params}}}
				meta := mustNewRerankMeta(s.T(), schema, score)
				s.Require().Len(meta.GetInputPlan().Inputs, 1)
				s.Equal([]string{"price", "price"}, score.Functions[0].InputFieldNames)
				result := &schemapb.SearchResultData{NumQueries: 1, Topks: []int64{rows}, Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{}}}}
				if rows > 0 {
					result.Ids.GetIntId().Data = []int64{1, 2}
					result.Scores = []float32{0.8, 0.2}
					result.FieldsData = []*schemapb.FieldData{{FieldId: 101, FieldName: "price", Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 20}}}}}}}
				}
				op := testRankSpec(s.T(), frame.RerankSpec{NQ: 1, Limit: 2, RoundDecimal: -1, Schema: schema}, meta)
				outputs, err := testRank(context.Background(), op, []*milvuspb.SearchResults{{Results: result}}, testSearchScoreInfos("IP"))
				if ranker == "decay" {
					s.ErrorIs(err, merr.ErrParameterInvalid)
					s.ErrorContains(err, "requires exactly 1 input field")
					s.Nil(outputs)
				} else {
					s.Require().NoError(err)
					s.Require().Len(outputs, 1)
					s.Equal([]int64{rows}, outputs[0].GetResults().GetTopks())
				}
			})
		}
	}
}

// Exercise the real reduce -> collapse -> rerank path with one rewritten L2
// element sub-search and one untouched L2 row sub-search.
func TestHybridRewrittenScoreCollapse(t *testing.T) {
	paramtable.Init()
	for _, stage := range []schemapb.FunctionChainStage{
		schemapb.FunctionChainStage_FunctionChainStageL0Rerank,
		schemapb.FunctionChainStage_FunctionChainStageL1Rerank,
	} {
		t.Run(stage.String(), func(t *testing.T) {
			task := &SearchTask{
				ctx:           t.Context(),
				SearchRequest: &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{Nq: 1, Topk: 3}, {Nq: 1, Topk: 2}}},
				request: &milvuspb.SearchRequest{SubReqs: []*milvuspb.SubSearchRequest{
					{FunctionChains: []*schemapb.FunctionChain{{Stage: stage, Ops: []*schemapb.FunctionChainOp{{Op: "map", Outputs: []string{"$score"}}}}}}, {},
				}},
				schema: mustNewSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				}}),
				queryInfos: []*planpb.QueryInfo{{}, {}},
			}
			inputs := []*internalpb.SearchResults{{IsAdvanced: true, SubResults: []*internalpb.SubSearchResults{
				{ReqIndex: 0, MetricType: "L2", NumQueries: 1, TopK: 3, ResultData: &schemapb.SearchResultData{
					NumQueries: 1, TopK: 3, Topks: []int64{2}, Ids: testSearchResultIDs(2, 1), Scores: []float32{60, 10}, ElementIndices: &schemapb.LongArray{Data: []int64{0, 0}},
				}},
				{ReqIndex: 1, MetricType: "L2", NumQueries: 1, TopK: 2, ResultData: &schemapb.SearchResultData{
					NumQueries: 1, TopK: 2, Topks: []int64{2}, Ids: testSearchResultIDs(1, 2), Scores: []float32{-1, -2},
				}},
			}}, {IsAdvanced: true, SubResults: []*internalpb.SubSearchResults{
				{ReqIndex: 0, MetricType: "L2", NumQueries: 1, TopK: 3, ResultData: &schemapb.SearchResultData{
					NumQueries: 1, TopK: 3, Topks: []int64{1}, Ids: testSearchResultIDs(1), Scores: []float32{90}, ElementIndices: &schemapb.LongArray{Data: []int64{1}},
				}},
			}}}
			reduced, err := testReduce(t.Context(), task, inputs)
			require.NoError(t, err)
			infos := reduced.Scores
			require.Equal(t, []searchScoreInfo{newSearchScoreInfo("L2", true), newSearchScoreInfo("L2", false)}, infos)
			collapsed, err := runSearchStage(t.Context(), reduced, func(input dag.Ref[*frame.SearchFrame]) dag.Node[*frame.SearchFrame] {
				return nodes.ElementCollapseNode("collapse", input, task.hybridSubSearchInfos)
			})
			require.NoError(t, err)
			results := testSearchResults(collapsed)
			require.Equal(t, []int64{1, 2}, results[0].Results.GetIds().GetIntId().GetData())
			require.Equal(t, []float32{90, 60}, results[0].Results.Scores)
			require.Nil(t, results[0].Results.ElementIndices)
			require.Equal(t, []float32{1, 2}, results[1].Results.Scores)

			rerank := testRankSpec(t, frame.RerankSpec{NQ: 1, Limit: 1, RoundDecimal: -1}, &legacyRerankMeta{legacyParams: []*commonpb.KeyValuePair{
				{Key: "strategy", Value: "weighted"}, {Key: "params", Value: `{"weights":[1,1],"norm_score":false}`},
			}})
			fused, err := testRank(t.Context(), rerank, results, infos)
			require.NoError(t, err)
			result := fused[0].Results
			require.Equal(t, []int64{1}, result.GetIds().GetIntId().GetData())
			// Mixed directions convert the untouched L2 distance via 1 - 2*atan(d)/pi.
			require.Equal(t, []float32{90.5}, result.Scores)
		})
	}
}

func TestElementCollapseSumEligibilityUsesOriginalMetric(t *testing.T) {
	for _, strategy := range []string{elementCollapseSum, elementCollapseTopKSum} {
		for _, rewritten := range []bool{false, true} {
			for _, metricType := range []string{"L2", "IP"} {
				for _, empty := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%s/rewritten=%v/empty=%v", strategy, metricType, rewritten, empty), func(t *testing.T) {
						config := elementCollapseConfig{Strategy: strategy, TopK: 2}
						if strategy == elementCollapseSum {
							config.TopK = 0
						}
						// When the request and field omit the metric, PreExecute
						// defers this check until QueryNode returns the metric.
						require.NoError(t, frame.ValidateElementCollapseMetricType(config, ""))
						preExecuteErr := frame.ValidateElementCollapseMetricType(config, metricType)
						data := &schemapb.SearchResultData{
							NumQueries: 1, TopK: 2, Topks: []int64{2},
							Ids: testSearchResultIDs(1, 1), Scores: []float32{90, 10},
							ElementIndices: &schemapb.LongArray{Data: []int64{0, 1}},
						}
						if empty {
							data = &schemapb.SearchResultData{NumQueries: 1, Topks: []int64{0}}
						}
						f := testReducedFrame([]*milvuspb.SearchResults{{Results: data}}, []searchScoreInfo{newSearchScoreInfo(metricType, rewritten)})
						out, err := runSearchStage(t.Context(), f, func(input dag.Ref[*frame.SearchFrame]) dag.Node[*frame.SearchFrame] {
							return nodes.ElementCollapseNode("collapse", input, []frame.HybridSubSearchInfo{{Collapse: config}})
						})
						if metricType == "L2" {
							require.ErrorIs(t, preExecuteErr, merr.ErrParameterInvalid)
							require.ErrorIs(t, err, merr.ErrParameterInvalid)
							require.EqualError(t, err, preExecuteErr.Error())
						} else {
							require.NoError(t, preExecuteErr)
							require.NoError(t, err)
							if !empty {
								require.Equal(t, []float32{100}, out.Results[0].Scores)
							}
						}
					})
				}
			}
		}
	}
}
