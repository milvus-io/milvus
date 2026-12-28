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
package dql

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/shardclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestStreamingReductionSchemaCoverage(t *testing.T) {
	for _, tc := range []struct {
		message   proto.Message
		reduction string
		other     string
	}{
		{
			message: &internalpb.RetrieveRequest{},
			reduction: `serialized_expr_plan output_fields_id limit is_count reduce_type is_iterator
				group_by_field_ids aggregates order_by_fields`,
			other: `base reqID dbID collectionID partitionIDs mvcc_timestamp guarantee_timestamp timeout_timestamp
				ignoreGrowing iteration_extension_reduce_rate username reduce_stop_for_best consistency_level
				collection_ttl_timestamps entity_ttl_physical_time query_label pk_filter`,
		},
		{
			message: &internalpb.SearchRequest{},
			reduction: `serialized_expr_plan output_fields_id nq topk metricType sub_reqs is_advanced offset
				group_by_field_id group_size is_topk_reduce is_recall_evaluation is_iterator search_type group_by_field_ids`,
			other: `base reqID dbID collectionID partitionIDs dsl placeholder_group dsl_type mvcc_timestamp
				guarantee_timestamp timeout_timestamp ignoreGrowing username consistency_level field_id analyzer_name
				collection_ttl_timestamps entity_ttl_physical_time pk_filter`,
		},
		{
			message:   &internalpb.SubSearchRequest{},
			reduction: `serialized_expr_plan nq topk offset metricType group_by_field_id group_size search_type`,
			other:     `dsl placeholder_group dsl_type partitionIDs field_id ignore_growing analyzer_name`,
		},
		{
			message:   &planpb.PlanNode{},
			reduction: `vector_anns query output_field_ids dynamic_fields scorers score_option querynode_function_chains`,
			other:     `predicates plan_options namespace`,
		},
		{
			message:   &planpb.QueryPlanNode{},
			reduction: `is_count limit group_by_field_ids aggregates order_by_fields query_iterator_cursor`,
			other:     `predicates calc_distance`,
		},
		{
			message: &planpb.QueryInfo{},
			reduction: `topk metric_type search_params round_decimal group_by_field_id group_size strict_group_size
				hints search_iterator_v2_info json_path json_type strict_cast group_by_field_ids`,
			other: `materialized_view_involved bm25_avgdl query_field_id search_topk_ratio refine_topk_ratio`,
		},
		{
			message:   &milvuspb.QueryRequest{},
			reduction: `output_fields query_params`,
			other: `base db_name collection_name expr partition_names travel_timestamp guarantee_timestamp
				not_return_all_meta consistency_level use_default_consistency expr_template_values namespace rls_principal skip_rls`,
		},
		{
			message:   &milvuspb.SearchRequest{},
			reduction: `output_fields search_params nq sub_reqs function_score search_aggregation function_chains`,
			other: `base db_name collection_name partition_names dsl placeholder_group ids dsl_type travel_timestamp
				guarantee_timestamp not_return_all_meta consistency_level use_default_consistency search_by_primary_keys
				expr_template_values namespace highlighter rls_principal skip_rls`,
		},
		{
			message:   &milvuspb.SubSearchRequest{},
			reduction: `search_params nq function_chains`,
			other:     `dsl placeholder_group dsl_type expr_template_values namespace`,
		},
	} {
		descriptor := tc.message.ProtoReflect().Descriptor()
		t.Run(string(descriptor.FullName()), func(t *testing.T) {
			fields := descriptor.Fields()
			names := make([]string, fields.Len())
			for i := range names {
				names[i] = string(fields.Get(i).Name())
			}
			require.ElementsMatch(t, strings.Fields(tc.reduction+" "+tc.other), names,
				"Review new fields for streaming compatibility and classify them as reduction-related or independent; update parity tests where needed")
		})
	}
	require.Equal(t, map[int32]string{0: "sum", 1: "count", 2: "avg", 3: "min", 4: "max"}, planpb.AggregateOp_name)
	require.Equal(t, map[int32]string{0: "DEFAULT", 1: "PURE_ANN_SEARCH_NO_FILTER", 2: "PURE_ANN_SEARCH_WITH_FILTER"}, internalpb.SearchType_name)
	require.Equal(t, map[int32]string{
		0: "FunctionChainStageUnspecified", 1: "FunctionChainStageIngestion", 2: "FunctionChainStagePreProcess",
		3: "FunctionChainStageL0Rerank", 4: "FunctionChainStageL1Rerank", 5: "FunctionChainStageL2Rerank",
		6: "FunctionChainStagePostProcess",
	}, schemapb.FunctionChainStage_name)
}

func TestSearchTaskStreamingConfigRefresh(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	cfg := &params.ProxyCfg
	t.Cleanup(func() {
		params.Reset(cfg.EnableReduceStream.Key)
		params.Reset(cfg.ReduceStreamChunkBytes.Key)
	})
	schema := mustNewSchemaInfo(constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, "test"))
	cases := []struct {
		enabled    bool
		chunkBytes string
		wantBytes  int32
	}{
		{false, "32", 32},
		{true, "64", 64},
		{true, "0", 262144},
		{true, "128", 128},
		{true, "-1", 262144},
		{true, "1", 1},
		{true, "262144", 262144},
		{false, "0", 262144},
	}

	for _, hybrid := range []bool{false, true} {
		t.Run("hybrid="+strconv.FormatBool(hybrid), func(t *testing.T) {
			for _, tc := range cases {
				params.Save(cfg.EnableReduceStream.Key, strconv.FormatBool(tc.enabled))
				params.Save(cfg.ReduceStreamChunkBytes.Key, tc.chunkBytes)
				qn := mocks.NewMockQueryNodeClient(t)
				lb := shardclient.NewMockLBPolicy(t)
				req := &internalpb.SearchRequest{
					Base: &commonpb.MsgBase{}, Nq: 1, Topk: 1,
					SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER,
				}
				if hybrid {
					req.IsAdvanced = true
					req.SubReqs = []*internalpb.SubSearchRequest{{Nq: 1, Topk: 1, SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER}}
				}
				task := &SearchTask{
					ctx: t.Context(), SearchRequest: req, schema: schema, lb: lb,
					resultBuf: typeutil.NewConcurrentSet[*internalpb.SearchResults](),
					request: &milvuspb.SearchRequest{SearchParams: []*commonpb.KeyValuePair{
						{Key: "enableReduceStream", Value: strconv.FormatBool(!tc.enabled)},
						{Key: "reduceStreamChunkBytes", Value: "1"},
					}},
				}
				chunk := &internalpb.SearchResults{
					Status: merr.Success(), MetricType: "L2", NumQueries: 1, TopK: 1,
					ResultData: genSearchResultData(1, 1, []int64{1}, []float32{0.9}),
				}
				chunk.ResultData.Topks = []int64{1}
				if hybrid {
					chunk = &internalpb.SearchResults{
						Status: merr.Success(), IsAdvanced: true, NumQueries: 1,
						SubResults: []*internalpb.SubSearchResults{{ReqIndex: 0, NumQueries: 1, TopK: 1, MetricType: "L2", ResultData: chunk.ResultData}},
					}
				}
				if tc.enabled {
					chunks := []*internalpb.SearchResults{chunk}
					if hybrid {
						chunks = append(chunks, &internalpb.SearchResults{IsAdvanced: true, CostAggregation: &internalpb.CostAggregation{}})
					}
					qn.EXPECT().SearchStream(mock.Anything).RunAndReturn(func(rpcCtx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_SearchStreamClient, error) {
						return &testLeaderSearchStream{ctx: rpcCtx, chunks: chunks, send: func(open *querypb.SearchStreamRequest) {
							require.Equal(t, tc.wantBytes, open.GetChunkBytes())
						}}, nil
					}).Once()
				} else {
					qn.EXPECT().Search(mock.Anything, mock.Anything).Return(chunk, nil).Once()
				}
				lb.EXPECT().UpdateCostMetrics(mock.Anything, mock.Anything).Once()
				lb.EXPECT().Execute(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, w shardclient.CollectionWorkLoad) error {
					return w.Exec(ctx, 1, qn, "ch")
				}).Once()

				require.NoError(t, task.Execute(t.Context()))
				require.Equal(t, tc.wantBytes, int32(cfg.ReduceStreamChunkBytes.GetAsInt64()))
			}
		})
	}
}

func TestQueryTaskStreamingConfigRefresh(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	cfg := &params.ProxyCfg
	t.Cleanup(func() {
		params.Reset(cfg.EnableReduceStream.Key)
		params.Reset(cfg.ReduceStreamChunkBytes.Key)
	})
	schema := mustNewSchemaInfo(constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, "test"))
	cases := []struct {
		enabled    bool
		chunkBytes string
		wantBytes  int32
	}{
		{false, "32", 32},
		{true, "64", 64},
		{true, "0", 262144},
		{true, "128", 128},
		{true, "-1", 262144},
		{true, "1", 1},
		{true, "262144", 262144},
		{false, "0", 262144},
	}

	for _, shape := range []string{"plain", "iterator", "grouped", "grouped_order_by", "global_count", "global_sum"} {
		t.Run(shape, func(t *testing.T) {
			for _, tc := range cases {
				params.Save(cfg.EnableReduceStream.Key, strconv.FormatBool(tc.enabled))
				params.Save(cfg.ReduceStreamChunkBytes.Key, tc.chunkBytes)
				qn := mocks.NewMockQueryNodeClient(t)
				lb := shardclient.NewMockLBPolicy(t)
				req := &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}, Limit: 10, IsIterator: shape == "iterator"}
				chunk := &internalpb.RetrieveResults{
					Status: merr.Success(),
					Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
					FieldsData: []*schemapb.FieldData{
						getFieldData("int64", 100, schemapb.DataType_Int64, []int64{10}, 1),
					},
				}
				if shape == "grouped" || shape == "grouped_order_by" {
					req.GroupByFieldIds = []int64{100}
					req.Aggregates = []*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 100}}
					chunk = &internalpb.RetrieveResults{
						Status: merr.Success(),
						FieldsData: []*schemapb.FieldData{
							getFieldData("int64", 100, schemapb.DataType_Int64, []int64{1}, 1),
							getFieldData("count", 100, schemapb.DataType_Int64, []int64{1}, 1),
						},
					}
				}
				if shape == "grouped_order_by" {
					req.OrderByFields = []*planpb.OrderByField{{FieldId: 100, Ascending: true}}
				}
				if shape == "global_count" || shape == "global_sum" {
					op := planpb.AggregateOp_sum
					if shape == "global_count" {
						op = planpb.AggregateOp_count
					}
					req.Aggregates = []*planpb.Aggregate{{Op: op, FieldId: 100}}
					chunk = &internalpb.RetrieveResults{
						Status: merr.Success(),
						FieldsData: []*schemapb.FieldData{
							getFieldData("agg", 100, schemapb.DataType_Int64, []int64{1}, 1),
						},
					}
				}
				task := &QueryTask{
					ctx: t.Context(), RetrieveRequest: req, schema: schema, lb: lb,
					resultBuf: typeutil.NewConcurrentSet[*internalpb.RetrieveResults](),
					request: &milvuspb.QueryRequest{QueryParams: []*commonpb.KeyValuePair{
						{Key: "enableReduceStream", Value: strconv.FormatBool(!tc.enabled)},
						{Key: "reduceStreamChunkBytes", Value: "1"},
					}},
				}
				if tc.enabled {
					qn.EXPECT().QueryReduceStream(mock.Anything).RunAndReturn(func(rpcCtx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_QueryReduceStreamClient, error) {
						return &testLeaderQueryStream{ctx: rpcCtx, chunks: []*internalpb.RetrieveResults{chunk}, send: func(open *querypb.QueryReduceStreamRequest) {
							require.Equal(t, tc.wantBytes, open.GetChunkBytes())
						}}, nil
					}).Once()
				} else {
					qn.EXPECT().Query(mock.Anything, mock.Anything).Return(chunk, nil).Once()
				}
				lb.EXPECT().UpdateCostMetrics(mock.Anything, mock.Anything).Once()
				lb.EXPECT().Execute(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, w shardclient.CollectionWorkLoad) error {
					return w.Exec(ctx, 1, qn, "ch")
				}).Once()

				require.NoError(t, task.Execute(t.Context()))
				require.Equal(t, tc.wantBytes, int32(cfg.ReduceStreamChunkBytes.GetAsInt64()))
			}
		})
	}
}
