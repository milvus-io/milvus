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

package frontend

import (
	"context"
	"fmt"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/searchagg"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SearchRankSuite struct{ suite.Suite }

func TestSearchRank(t *testing.T) { suite.Run(t, new(SearchRankSuite)) }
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

func (s *SearchRankSuite) TestBuildChainFromFunctionChainRerankMeta() {
	repr, err := chain.ProtoChainToRepr(l2LimitFunctionChain(10))
	s.Require().NoError(err)

	fc, err := buildChainFromMeta(&functionChainRerankMeta{repr: repr}, nil, nil, nil, memory.NewGoAllocator())
	s.Require().NoError(err)
	s.NotNil(fc)
}

func (s *SearchRankSuite) TestBuildMergeChainFromFunctionChainRerankMeta() {
	repr, err := chain.ProtoChainToRepr(l2FunctionChain(&schemapb.FunctionChainOp{
		Op: types.OpTypeMerge,
		Params: map[string]*schemapb.FunctionParamValue{
			chain.MergeParamStrategy: chainStringParam(string(chain.MergeStrategyRRF)),
		},
	}))
	s.Require().NoError(err)

	fc, err := buildChainFromMeta(
		&functionChainRerankMeta{repr: repr},
		nil,
		[]string{"IP", "L2"},
		nil,
		memory.NewGoAllocator(),
	)
	s.Require().NoError(err)
	s.NotNil(fc)
}

func (s *SearchRankSuite) TestSerializeBucketKeyPreservesRequestedOrder() {
	bucket := &searchagg.AggBucketResult{
		Key: map[int64]interface{}{
			200: "brand-a",
			100: "category-x",
		},
	}
	fieldIDToName := map[int64]string{
		200: "brand",
		100: "category",
	}

	serialized := serializeAggBucket(bucket, fieldIDToName, []searchagg.LevelContext{{OwnFieldIDs: []int64{200, 100}}}, 0)

	s.Require().Len(serialized.GetKey(), 2)
	s.Equal(int64(200), serialized.GetKey()[0].GetFieldId())
	s.Equal("brand", serialized.GetKey()[0].GetFieldName())
	s.Equal("brand-a", serialized.GetKey()[0].GetStringVal())
	s.Equal(int64(100), serialized.GetKey()[1].GetFieldId())
	s.Equal("category", serialized.GetKey()[1].GetFieldName())
	s.Equal("category-x", serialized.GetKey()[1].GetStringVal())
}

func (s *SearchRankSuite) TestSerializeBucketKeyLeavesNullValueUnset() {
	bucket := &searchagg.AggBucketResult{
		Key: map[int64]interface{}{
			100: nil,
		},
	}
	fieldIDToName := map[int64]string{100: "category"}

	serialized := serializeAggBucket(bucket, fieldIDToName, []searchagg.LevelContext{{OwnFieldIDs: []int64{100}}}, 0)

	s.Require().Len(serialized.GetKey(), 1)
	s.Equal(int64(100), serialized.GetKey()[0].GetFieldId())
	s.Equal("category", serialized.GetKey()[0].GetFieldName())
	s.Nil(serialized.GetKey()[0].GetValue())
}

func (s *SearchRankSuite) TestSerializeAggHitFieldsLeavesNullValueUnset() {
	fields := serializeAggHitFields(map[int64]interface{}{100: nil}, map[int64]string{100: "nullable_field"})

	s.Require().Len(fields, 1)
	s.Equal(int64(100), fields[0].GetFieldId())
	s.Equal("nullable_field", fields[0].GetFieldName())
	s.Nil(fields[0].GetValue())
}

func (s *SearchRankSuite) TestRerankOpValidatesAllEmptyResults() {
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
			op := rerankOperator{
				nq:           nq,
				topK:         topK,
				roundDecimal: -1,
				rerankMeta:   test.meta,
			}

			outputs, err := op.run(context.Background(), emptyResults, metrics)
			if test.wantErr != "" {
				s.ErrorIs(err, merr.ErrParameterInvalid)
				s.ErrorContains(err, test.wantErr)
				s.Nil(outputs)
				return
			}

			s.Require().NoError(err)
			s.Require().NotNil(outputs)
			result := outputs.GetResults()
			s.Equal(int64(0), result.GetTopK())
			s.Equal([]int64{0}, result.GetTopks())
			s.Empty(result.GetScores())
		})
	}
}

func (s *SearchRankSuite) TestRerankOpWithJSONPathInput() {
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
	op := rerankOperator{
		nq:           1,
		topK:         3,
		roundDecimal: -1,
		collSchema:   schema,
		rerankMeta:   meta,
	}

	outputs, err := op.run(context.Background(), reducedResults, testSearchScoreInfos("IP"))
	s.Require().NoError(err)
	s.Require().NotNil(outputs)
	result := outputs.GetResults()
	s.Equal([]int64{2}, result.GetTopks())
	// num_combine defaults to multiply. The limit preserves the first two
	// rows, with scores 0.1*1*0.5*10 and 0.2*2*1.5*20 respectively.
	s.Equal([]int64{1, 2}, result.GetIds().GetIntId().GetData())
	s.InDeltaSlice([]float32{0.5, 12.0}, result.GetScores(), 1e-6)
	s.Empty(result.GetFieldsData())
}

func (s *SearchRankSuite) TestRerankOpSortsByJSONArrayPath() {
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
	op := rerankOperator{
		nq:           1,
		topK:         3,
		roundDecimal: -1,
		collSchema:   schema,
		rerankMeta:   meta,
	}

	outputs, err := op.run(context.Background(), reducedResults, testSearchScoreInfos("IP"))
	s.Require().NoError(err)
	result := outputs.GetResults()
	s.Equal([]int64{2}, result.GetTopks())
	s.Equal([]int64{3, 1}, result.GetIds().GetIntId().GetData())
	s.InDeltaSlice([]float32{0.3, 0.1}, result.GetScores(), 1e-6)
	s.Empty(result.GetFieldsData())
}

func (s *SearchRankSuite) TestRerankOpPreservesJSONGroupByBesidePathInput() {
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
	op := rerankOperator{
		nq:               1,
		topK:             2,
		roundDecimal:     -1,
		groupByFieldName: "metadata",
		groupSize:        1,
		collSchema:       schema,
		rerankMeta:       meta,
	}

	outputs, err := op.run(context.Background(), reducedResults, testSearchScoreInfos("IP"))
	s.Require().NoError(err)
	result := outputs.GetResults()
	s.Require().Len(result.GetGroupByFieldValues(), 1)
	groupBy := result.GetGroupByFieldValues()[0]
	s.Equal(int64(101), groupBy.GetFieldId())
	s.Equal([]string{"a", "b"}, groupBy.GetScalars().GetStringData().GetData())
	s.Empty(result.GetFieldsData())
}

func (s *SearchRankSuite) TestRerankOpPreservesGroupByFieldWithColumnPruning() {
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
	op := rerankOperator{
		nq:               1,
		topK:             2,
		roundDecimal:     -1,
		groupByFieldName: "category",
		groupSize:        1,
		collSchema:       schema,
		rerankMeta:       mustNewRerankMeta(s.T(), schema, funcScore),
	}

	outputs, err := op.run(context.Background(), []*milvuspb.SearchResults{input}, testSearchScoreInfos("IP"))
	s.Require().NoError(err)
	s.Require().NotNil(outputs)

	result := outputs.GetResults()
	s.Require().Len(result.GetGroupByFieldValues(), 1)
	groupBy := result.GetGroupByFieldValues()[0]
	s.Equal(int64(101), groupBy.GetFieldId())
	s.Equal("category", groupBy.GetFieldName())
	s.Equal([]string{"A", "B"}, groupBy.GetScalars().GetStringData().GetData())
	s.Empty(result.GetFieldsData())
}

func (s *SearchRankSuite) TestRerankOpWithFunctionChainMerge() {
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

	op := rerankOperator{
		nq:           1,
		topK:         3,
		roundDecimal: -1,
		rerankMeta:   &functionChainRerankMeta{repr: repr},
	}
	outputs, err := op.run(
		context.Background(),

		[]*milvuspb.SearchResults{
			result([]int64{1, 2}, []float32{0.9, 0.8}),
			result([]int64{2, 3}, []float32{0.95, 0.7}),
		},
		testSearchScoreInfos("IP", "COSINE"),
	)
	s.Require().NoError(err)
	s.Require().NotNil(outputs)

	merged := outputs.GetResults()
	s.Equal([]int64{3}, merged.GetTopks())
	s.Equal([]int64{2, 1, 3}, merged.GetIds().GetIntId().GetData())
	s.Require().Len(merged.GetScores(), 3)
	s.Greater(merged.GetScores()[0], merged.GetScores()[1])
	s.Greater(merged.GetScores()[1], merged.GetScores()[2])
}

func (s *SearchRankSuite) TestRerankOpWithFunctionChainMergeElementLevel() {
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

	op := rerankOperator{
		nq:           1,
		topK:         3,
		roundDecimal: -1,
		rerankMeta:   &functionChainRerankMeta{repr: repr},
	}
	outputs, err := op.run(
		context.Background(),

		[]*milvuspb.SearchResults{
			result([]int64{1, 1}, []int64{0, 1}, []float32{0.9, 0.8}),
			result([]int64{1, 2}, []int64{1, 0}, []float32{0.95, 0.7}),
		},
		testSearchScoreInfos("IP", "COSINE"),
	)
	s.Require().NoError(err)
	s.Require().NotNil(outputs)

	merged := outputs.GetResults()
	s.Equal([]int64{3}, merged.GetTopks())
	s.Equal([]int64{1, 1, 2}, merged.GetIds().GetIntId().GetData())
	s.Equal([]int64{1, 0, 0}, merged.GetElementIndices().GetData())
	s.Require().Len(merged.GetScores(), 3)
	s.Greater(merged.GetScores()[0], merged.GetScores()[1])

	emptyOutputs, err := op.run(
		context.Background(),

		[]*milvuspb.SearchResults{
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
	empty := emptyOutputs.GetResults()
	s.NotNil(empty.GetElementIndices())
	s.Empty(empty.GetElementIndices().GetData())
}

func (s *SearchRankSuite) TestElementBestCollapseOp_CollapsesElementLevelResultsByRowID() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       4,
			Topks:      []int64{4},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 1, 2, 3}},
				},
			},
			Scores:         []float32{0.72, 0.85, 0.60, 0.95},
			Distances:      []float32{7.2, 8.5, 6.0, 9.5},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 3, 1, 0}},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "value",
					FieldId:   101,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{10, 30, 20, 90}},
							},
						},
					},
				},
			},
			AllSearchCount: 4,
		},
	}

	op := &elementBestCollapseOperator{}
	out, err := op.run(context.Background(), []*milvuspb.SearchResults{input}, testSearchScoreInfos("IP"))
	s.Require().NoError(err)

	results := out
	s.Require().Len(results, 1)
	result := results[0].GetResults()

	s.Nil(result.GetElementIndices())
	s.Equal(int64(1), result.GetNumQueries())
	s.Equal(int64(3), result.GetTopK())
	s.Equal([]int64{3}, result.GetTopks())
	s.Equal([]int64{3, 1, 2}, result.GetIds().GetIntId().GetData())
	s.Equal([]float32{0.95, 0.85, 0.60}, result.GetScores())
	s.Equal([]float32{9.5, 8.5, 6.0}, result.GetDistances())
	s.Equal([]int64{90, 30, 20}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	s.Equal(int64(4), result.GetAllSearchCount())
}

func (s *SearchRankSuite) TestElementBestCollapseOp_CollapsesEachQueryChunkIndependently() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 2,
			TopK:       3,
			Topks:      []int64{3, 3},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 1, 2, 1, 2, 2}},
				},
			},
			Scores:         []float32{0.30, 0.90, 0.70, 0.80, 0.20, 0.60},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 2, 0, 1, 0, 3}},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "value",
					FieldId:   101,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{10, 11, 20, 30, 40, 41}},
							},
						},
					},
				},
			},
		},
	}

	op := &elementBestCollapseOperator{}
	out, err := op.run(context.Background(), []*milvuspb.SearchResults{input}, testSearchScoreInfos("IP"))
	s.Require().NoError(err)

	results := out
	result := results[0].GetResults()

	s.Nil(result.GetElementIndices())
	s.Equal(int64(2), result.GetNumQueries())
	s.Equal(int64(2), result.GetTopK())
	s.Equal([]int64{2, 2}, result.GetTopks())
	s.Equal([]int64{1, 2, 1, 2}, result.GetIds().GetIntId().GetData())
	s.Equal([]float32{0.90, 0.70, 0.80, 0.60}, result.GetScores())
	s.Equal([]int64{11, 20, 30, 41}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

func (s *SearchRankSuite) TestElementBestCollapseOp_CollapsesStringPrimaryKeys() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_StrId{
					StrId: &schemapb.StringArray{Data: []string{"row-a", "row-a", "row-b"}},
				},
			},
			Scores:         []float32{0.10, 0.60, 0.40},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 2, 1}},
		},
	}

	op := &elementBestCollapseOperator{}
	out, err := op.run(context.Background(), []*milvuspb.SearchResults{input}, testSearchScoreInfos("IP"))
	s.Require().NoError(err)

	results := out
	result := results[0].GetResults()

	s.Nil(result.GetElementIndices())
	s.Equal([]string{"row-a", "row-b"}, result.GetIds().GetStrId().GetData())
	s.Equal([]float32{0.60, 0.40}, result.GetScores())
}

func (s *SearchRankSuite) TestElementBestCollapseOp_PassesRowLevelResultsThrough() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       2,
			Topks:      []int64{2},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{10, 20}},
				},
			},
			Scores: []float32{0.90, 0.80},
		},
	}

	op := &elementBestCollapseOperator{}
	out, err := op.run(context.Background(), []*milvuspb.SearchResults{input}, testSearchScoreInfos(""))
	s.Require().NoError(err)

	results := out
	s.Require().Len(results, 1)
	s.Same(input, results[0])
}

func (s *SearchRankSuite) TestElementBestCollapseOp_AllowsEmptyElementLevelResultWithoutMetric() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries:     1,
			TopK:           0,
			Topks:          []int64{0},
			ElementIndices: &schemapb.LongArray{},
			AllSearchCount: 10,
		},
	}

	tests := []struct {
		name   string
		config elementCollapseConfig
	}{
		{name: "default max"},
		{name: "topk sum", config: elementCollapseConfig{Strategy: elementCollapseTopKSum, TopK: 2}},
	}
	for _, test := range tests {
		s.Run(test.name, func() {
			op := &elementBestCollapseOperator{}
			if test.config.Strategy != "" {
				op.configs = []elementCollapseConfig{test.config}
			}
			out, err := op.run(context.Background(), []*milvuspb.SearchResults{input}, testSearchScoreInfos(""))
			s.Require().NoError(err)

			results := out
			result := results[0].GetResults()

			s.Nil(result.GetElementIndices())
			s.Equal(int64(1), result.GetNumQueries())
			s.Equal(int64(0), result.GetTopK())
			s.Equal([]int64{0}, result.GetTopks())
			s.Empty(result.GetScores())
			s.Equal(int64(10), result.GetAllSearchCount())
		})
	}
}

func (s *SearchRankSuite) TestElementBestCollapseOp_DeduplicatesEqualScoreElementsByRowID() {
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
			Scores:         []float32{0.50, 0.50, 0.40},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 1, 0}},
		},
	}

	op := &elementBestCollapseOperator{}
	out, err := op.run(context.Background(), []*milvuspb.SearchResults{input}, testSearchScoreInfos("IP"))
	s.Require().NoError(err)

	results := out
	result := results[0].GetResults()

	s.Nil(result.GetElementIndices())
	s.Equal([]int64{1, 2}, result.GetIds().GetIntId().GetData())
	s.Equal([]float32{0.50, 0.40}, result.GetScores())
}

func (s *SearchRankSuite) TestElementBestCollapseOp_UsesMetricDirection() {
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
			Scores:         []float32{0.8, 0.2, 0.5},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 3, 1}},
		},
	}

	op := &elementBestCollapseOperator{}
	out, err := op.run(context.Background(), []*milvuspb.SearchResults{input}, testSearchScoreInfos("L2"))
	s.Require().NoError(err)

	results := out
	result := results[0].GetResults()

	s.Nil(result.GetElementIndices())
	s.Equal([]int64{1, 2}, result.GetIds().GetIntId().GetData())
	s.Equal([]float32{0.2, 0.5}, result.GetScores())
}

func (s *SearchRankSuite) TestElementBestCollapseOp_UsesConfiguredCollapseStrategies() {
	makeInput := func() *milvuspb.SearchResults {
		return &milvuspb.SearchResults{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       6,
				Topks:      []int64{6},
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{Data: []int64{1, 1, 1, 2, 2, 3}},
					},
				},
				Scores:         []float32{0.9, 0.6, 0.3, 0.5, 0.1, 0.55},
				Distances:      []float32{0.9, 0.6, 0.3, 0.5, 0.1, 0.55},
				ElementIndices: &schemapb.LongArray{Data: []int64{0, 1, 2, 0, 1, 0}},
			},
		}
	}

	tests := []struct {
		name           string
		config         elementCollapseConfig
		expectedIDs    []int64
		expectedScores []float32
		expectedDists  []float32
	}{
		{
			name:           "sum",
			config:         elementCollapseConfig{Strategy: elementCollapseSum},
			expectedIDs:    []int64{1, 2, 3},
			expectedScores: []float32{1.8, 0.6, 0.55},
			expectedDists:  []float32{0.9, 0.5, 0.55},
		},
		{
			name:           "avg",
			config:         elementCollapseConfig{Strategy: elementCollapseAvg},
			expectedIDs:    []int64{1, 3, 2},
			expectedScores: []float32{0.6, 0.55, 0.3},
			expectedDists:  []float32{0.9, 0.55, 0.5},
		},
		{
			name:           "topk_sum",
			config:         elementCollapseConfig{Strategy: elementCollapseTopKSum, TopK: 2},
			expectedIDs:    []int64{1, 2, 3},
			expectedScores: []float32{1.5, 0.6, 0.55},
			expectedDists:  []float32{0.9, 0.5, 0.55},
		},
		{
			name:           "topk_avg",
			config:         elementCollapseConfig{Strategy: elementCollapseTopKAvg, TopK: 2},
			expectedIDs:    []int64{1, 3, 2},
			expectedScores: []float32{0.75, 0.55, 0.3},
			expectedDists:  []float32{0.9, 0.55, 0.5},
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			op := &elementBestCollapseOperator{configs: []elementCollapseConfig{test.config}}
			out, err := op.run(context.Background(), []*milvuspb.SearchResults{makeInput()}, testSearchScoreInfos("IP"))
			s.Require().NoError(err)

			result := out[0].GetResults()
			s.Nil(result.GetElementIndices())
			s.Equal(test.expectedIDs, result.GetIds().GetIntId().GetData())
			s.InDeltaSlice(test.expectedScores, result.GetScores(), 0.00001)
			s.InDeltaSlice(test.expectedDists, result.GetDistances(), 0.00001)
		})
	}
}

func (s *SearchRankSuite) TestElementBestCollapseOp_RejectsSumCollapseForNegativeMetrics() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       2,
			Topks:      []int64{2},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 1}},
				},
			},
			Scores:         []float32{0.8, 0.2},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 1}},
		},
	}
	op := &elementBestCollapseOperator{configs: []elementCollapseConfig{{Strategy: elementCollapseTopKSum, TopK: 2}}}

	_, err := op.run(context.Background(), []*milvuspb.SearchResults{input}, testSearchScoreInfos("L2"))

	s.Require().Error(err)
	s.ErrorIs(err, merr.ErrParameterInvalid)
	s.Contains(err.Error(), "only supported for positively related metrics")
}

func (s *SearchRankSuite) TestElementBestCollapseOp_RejectsSumCollapseForNegativeMetricsWithEmptyResult() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries:     1,
			TopK:           0,
			Topks:          []int64{0},
			ElementIndices: &schemapb.LongArray{},
		},
	}
	op := &elementBestCollapseOperator{configs: []elementCollapseConfig{{Strategy: elementCollapseTopKSum, TopK: 2}}}

	_, err := op.run(context.Background(), []*milvuspb.SearchResults{input}, testSearchScoreInfos("L2"))

	s.Require().Error(err)
	s.ErrorIs(err, merr.ErrParameterInvalid)
	s.Contains(err.Error(), "only supported for positively related metrics")
}

func (s *SearchRankSuite) TestElementLevelHybridPreservesNativeKeys() {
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
			GroupByFieldValues: []*schemapb.FieldData{{
				FieldId:   100,
				FieldName: "pk",
				Type:      schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 10, 20}}},
				}},
			}},
		},
	}

	prepared, err := normalizeElementLevelHybridResult(input)
	s.Require().NoError(err)
	s.Same(input, prepared)
	s.Equal([]int64{10, 10, 20}, prepared.GetResults().GetIds().GetIntId().GetData())
	s.Equal([]int64{0, 2, 1}, prepared.GetResults().GetElementIndices().GetData())
	s.Require().Len(prepared.GetResults().GetGroupByFieldValues(), 1)
	s.Equal([]int64{10, 10, 20}, prepared.GetResults().GetGroupByFieldValues()[0].GetScalars().GetLongData().GetData())

	empty := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       0,
			Topks:      []int64{0},
		},
	}
	normalizedEmpty, err := normalizeElementLevelHybridResult(empty)
	s.Require().NoError(err)
	s.NotSame(empty, normalizedEmpty)
	s.NotNil(normalizedEmpty.GetResults().GetElementIndices())
	s.Empty(normalizedEmpty.GetResults().GetElementIndices().GetData())

	emptyWithIdentity := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries:     1,
			Topks:          []int64{0},
			ElementIndices: &schemapb.LongArray{},
		},
	}
	normalizedEmpty, err = normalizeElementLevelHybridResult(emptyWithIdentity)
	s.Require().NoError(err)
	s.Same(emptyWithIdentity, normalizedEmpty)

	_, err = normalizeElementLevelHybridResult(&milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       1,
			Topks:      []int64{1},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{10}},
				},
			},
			Scores: []float32{0.8},
		},
	})
	s.Require().Error(err)
	s.Contains(err.Error(), "missing element_indices")
}

func (s *SearchRankSuite) TestElementBestCollapseOp_RejectsEmptyMetricForElementLevelResult() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       1,
			Topks:      []int64{1},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1}},
				},
			},
			Scores:         []float32{0.8},
			ElementIndices: &schemapb.LongArray{Data: []int64{0}},
		},
	}

	op := &elementBestCollapseOperator{}
	_, err := op.run(context.Background(), []*milvuspb.SearchResults{input}, testSearchScoreInfos(""))
	s.Error(err)
	s.Contains(err.Error(), "missing metric type")
}

func (s *SearchRankSuite) TestHybridAssembleOp_MixedFieldsDataLayoutErrors() {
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

	op := &hybridAssembleOperator{collectionID: 12345}
	_, err := op.run(context.Background(),
		[]*milvuspb.SearchResults{sub0, sub1}, rankResult)

	s.Require().Error(err,
		"mixed FieldsData layout must be reported as an error, not silently dropped")
	// Diagnostic must point at the offending sub-result so an operator can
	// trace the upstream invariant violation.
	s.Contains(err.Error(), "FieldsData",
		"error message must mention FieldsData inconsistency")
}

func (s *SearchRankSuite) TestHybridAssembleOpNullableVectorCompactData() {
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

	op := &hybridAssembleOperator{collectionID: 12345}
	out, err := op.run(context.Background(), []*milvuspb.SearchResults{sub0, sub1}, rankResult)

	s.NoError(err)
	result := out.GetResults()
	s.Require().Len(result.GetFieldsData(), 1)
	field := result.GetFieldsData()[0]
	s.Equal([]bool{true, false, false, true, true}, typeutil.GetFieldDataValidData(field))
	s.Equal([]float32{30, 30, 40, 40, 20, 20}, field.GetVectors().GetFloatVector().GetData())
}

func (s *SearchRankSuite) TestPickFieldDataSizesColumnsByPickedRows() {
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

func (s *SearchRankSuite) TestPickFieldDataMatchesRowAppend() {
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

func (s *SearchRankSuite) TestHybridAssembleOpSizesColumnsByRerankedRows() {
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

	op := &hybridAssembleOperator{collectionID: 12345}
	out, err := op.run(context.Background(), []*milvuspb.SearchResults{sub0, sub1}, rankResult)
	s.Require().NoError(err)
	result := out.GetResults()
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

func (s *SearchRankSuite) TestComputeFieldIdxsByOriginalOrderUsesAscendingRowsAndPreservesOutputOrder() {
	rowIdxs := []int64{5, 1, 4, 2}
	calls := make([]int64, 0, len(rowIdxs))

	fieldIdxs := computeFieldIdxsByOriginalOrder(rowIdxs, func(rowIdx int64) []int64 {
		calls = append(calls, rowIdx)
		return []int64{rowIdx + 100}
	})

	s.Equal([]int64{1, 2, 4, 5}, calls)
	s.Equal([][]int64{{105}, {101}, {104}, {102}}, fieldIdxs)
}

func (s *SearchRankSuite) TestComputeFieldIdxsByOriginalOrderCopiesSharedComputeBuffer() {
	rowIdxs := []int64{5, 1, 4, 2}
	shared := []int64{0, 0}

	fieldIdxs := computeFieldIdxsByOriginalOrder(rowIdxs, func(rowIdx int64) []int64 {
		shared[0] = rowIdx + 100
		shared[1] = rowIdx + 200
		return shared
	})

	s.Equal([][]int64{{105, 205}, {101, 201}, {104, 204}, {102, 202}}, fieldIdxs)
}

func (s *SearchRankSuite) TestHybridAssembleOp_ElementLevelHybridUsesNativeCandidateKey() {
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

	op := &hybridAssembleOperator{collectionID: 12345, elementLevelHybrid: true}
	out, err := op.run(context.Background(), []*milvuspb.SearchResults{reduced}, rankResult)
	s.Require().NoError(err)

	result := out.GetResults()
	s.Equal([]int64{10, 20}, result.GetIds().GetIntId().GetData())
	s.Equal([]int64{2, 1}, result.GetElementIndices().GetData())
	s.Equal([]float32{0.99, 0.88}, result.GetScores())
	s.Equal([]int64{200, 300}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

func (s *SearchRankSuite) TestHybridAssembleOp_ElementLevelHybridUsesStringCandidateKey() {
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

	op := &hybridAssembleOperator{collectionID: 12345, elementLevelHybrid: true}
	out, err := op.run(context.Background(), []*milvuspb.SearchResults{reduced}, rankResult)
	s.Require().NoError(err)

	result := out.GetResults()
	s.Equal([]string{"row-a", "row-b"}, result.GetIds().GetStrId().GetData())
	s.Equal([]int64{2, 1}, result.GetElementIndices().GetData())
	s.Equal([]float32{0.99, 0.88}, result.GetScores())
	s.Equal([]int64{200, 300}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

func (s *SearchRankSuite) TestHybridAssembleOp_ValidatesNativeElementIndices() {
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
	op := &hybridAssembleOperator{collectionID: 12345, elementLevelHybrid: true}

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
			_, err := op.run(
				context.Background(),

				[]*milvuspb.SearchResults{reduced(test.reducedElements)},
				ranked(test.rerankedElements),
			)
			s.ErrorContains(err, test.errorContains)
			s.ErrorIs(err, merr.ErrServiceInternal)
		})
	}
}
