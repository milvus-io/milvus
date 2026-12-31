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

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/util/explain"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSearchTaskStreamingConfigRefresh(t *testing.T) {
	for _, hybrid := range []bool{false, true} {
		t.Run("hybrid="+strconv.FormatBool(hybrid), func(t *testing.T) {
			params := paramtable.Get()
			cfg := &params.ProxyCfg
			oldBytes := cfg.ReduceStreamChunkBytes.GetValue()
			t.Cleanup(func() { require.NoError(t, params.Save(cfg.ReduceStreamChunkBytes.Key, oldBytes)) })
			legacy := &fakeLegacyQueryClient{}
			for _, tc := range []struct {
				enabled    bool
				chunkBytes string
				wantBytes  int
			}{
				{false, "32", 32},
				{true, "64", 64},
				{true, "0", 256 * 1024},
				{true, "128", 128},
				{true, "-1", 256 * 1024},
				{true, "256KB", 256 * 1024},
				{true, "1", 1},
				{true, "262144", 262144},
				{false, "0", 256 * 1024},
			} {
				wantStream := tc.enabled
				task := newQueryViewSearchTask(t, legacy, 1)
				require.NoError(t, params.Save(cfg.EnableReduceStream.Key, strconv.FormatBool(tc.enabled)))
				require.NoError(t, params.Save(cfg.ReduceStreamChunkBytes.Key, tc.chunkBytes))
				// Obsolete SDK parameters cannot override server configuration.
				task.request.SearchParams = []*commonpb.KeyValuePair{
					{Key: "enableReduceStream", Value: strconv.FormatBool(!tc.enabled)},
					{Key: "reduceStreamChunkBytes", Value: "1"},
				}
				if hybrid {
					task.IsIterator, task.IsAdvanced = false, true
					task.rerankMeta = &legacyRerankMeta{}
					task.SubReqs = []*internalpb.SubSearchRequest{{Nq: 1, Topk: 1, SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER}}
				}
				legacy.searchResult = &queryclient.LegacySearchResult{}
				if wantStream {
					stream := &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: newFinalSearchChunk([]int64{1}, []float32{.9}, "channel")}}}
					if hybrid {
						legacy.searchResult.SubStreams = []searchreducestream.ReduceStream{stream}
					} else {
						legacy.searchResult.Stream = stream
					}
				}
				require.NoError(t, task.Execute(context.Background()))
				require.Equal(t, wantStream, legacy.lastSearchRequest.AllowStreaming, tc)
				require.Equal(t, tc.wantBytes, legacy.lastSearchRequest.ReduceStreamChunkBytes)
				require.Equal(t, wantStream, task.reducedResult != nil || task.reducedSubResults != nil)
				require.Equal(t, strconv.Itoa(tc.wantBytes), cfg.ReduceStreamChunkBytes.GetValue())
			}
		})
	}
}

func TestQueryTaskStreamingConfigRefresh(t *testing.T) {
	for _, shape := range []string{"plain", "iterator", "grouped", "grouped_order_by", "global_count", "global_sum", "percentile"} {
		t.Run(shape, func(t *testing.T) {
			params := paramtable.Get()
			cfg := &params.ProxyCfg
			oldBytes := cfg.ReduceStreamChunkBytes.GetValue()
			t.Cleanup(func() { require.NoError(t, params.Save(cfg.ReduceStreamChunkBytes.Key, oldBytes)) })
			legacy := &fakeLegacyQueryClient{}
			for _, tc := range []struct {
				enabled    bool
				chunkBytes string
				wantBytes  int
			}{
				{false, "32", 32},
				{true, "64", 64},
				{true, "0", 256 * 1024},
				{true, "128", 128},
				{true, "-1", 256 * 1024},
				{true, "256KB", 256 * 1024},
				{true, "1", 1},
				{true, "262144", 262144},
				{false, "0", 256 * 1024},
			} {
				wantStream := tc.enabled && shape != "percentile"
				task := newQueryViewQueryTask(t, legacy, 1)
				if shape == "percentile" {
					task.Aggregates = []*planpb.Aggregate{{Op: planpb.AggregateOp_percentile, FieldId: 101}}
				}
				task.IsIterator = shape == "iterator"
				if shape == "grouped" || shape == "grouped_order_by" {
					task.GroupByFieldIds = []int64{101}
				}
				if shape == "grouped_order_by" {
					task.OrderByFields = []*planpb.OrderByField{{FieldId: 101}}
				}
				if shape == "global_count" || shape == "global_sum" {
					op := planpb.AggregateOp_sum
					if shape == "global_count" {
						op = planpb.AggregateOp_count
					}
					task.Aggregates = []*planpb.Aggregate{{Op: op, FieldId: 101}}
				}
				require.NoError(t, params.Save(cfg.EnableReduceStream.Key, strconv.FormatBool(tc.enabled)))
				require.NoError(t, params.Save(cfg.ReduceStreamChunkBytes.Key, tc.chunkBytes))
				task.request.QueryParams = []*commonpb.KeyValuePair{
					{Key: "enableReduceStream", Value: strconv.FormatBool(!tc.enabled)},
					{Key: "reduceStreamChunkBytes", Value: "1"},
				}
				legacy.queryResult = &queryclient.LegacyQueryResult{}
				if wantStream {
					legacy.queryResult.Stream = &fakeLegacyQueryStream{recv: []fakeLegacyQueryRecv{{chunk: newFinalQueryChunk([]int64{1}, 10)}}}
				}
				require.NoError(t, task.Execute(context.Background()))
				require.Equal(t, wantStream, legacy.lastQueryRequest.AllowStreaming, tc)
				require.Equal(t, tc.wantBytes, legacy.lastQueryRequest.ReduceStreamChunkBytes)
				require.Equal(t, wantStream, len(task.resultBuf.Collect()) > 0)
				require.Equal(t, strconv.Itoa(tc.wantBytes), cfg.ReduceStreamChunkBytes.GetValue())
			}
		})
	}
}

func TestStreamingConfigStableAcrossRetries(t *testing.T) {
	mixCoord := mockey.Mock((*namespaceRequeryMockNode).MixCoord).Return(&mocks.MockMixCoordClient{}).Build()
	defer mixCoord.UnPatch()
	lookup := mockey.Mock((*mocks.MockMixCoordClient).GetQueryViewLoadInfo).Return(
		&querypb.GetQueryViewLoadInfoResponse{Status: merr.Success()}, nil).Build()
	defer lookup.UnPatch()
	for _, operation := range []string{"Search", "Hybrid", "Query"} {
		for _, tc := range []struct {
			enabled            bool
			chunkBytes         string
			wantBytes          int
			refreshedBytes     string
			wantRefreshedBytes int
		}{
			{false, "64", 64, "128", 128},
			{true, "64", 64, "128", 128},
			{true, "64", 64, "0", 256 * 1024},
			{true, "64", 64, "256KB", 256 * 1024},
			{true, "0", 256 * 1024, "64", 64},
			{true, "-1", 256 * 1024, "64", 64},
			{true, "256KB", 256 * 1024, "64", 64},
		} {
			t.Run(operation+"/"+strconv.FormatBool(tc.enabled)+"/"+tc.chunkBytes+"->"+tc.refreshedBytes, func(t *testing.T) {
				wantStream := tc.enabled
				legacy := &fakeLegacyQueryClient{maxRetries: 2}
				search := newQueryViewSearchTask(t, legacy, 1)
				query := newQueryViewQueryTask(t, legacy, 1)
				search.node, query.node = &namespaceRequeryMockNode{}, &namespaceRequeryMockNode{}
				if operation == "Hybrid" {
					search.IsIterator, search.IsAdvanced = false, true
					search.rerankMeta = &legacyRerankMeta{}
					search.SubReqs = []*internalpb.SubSearchRequest{{Nq: 1, Topk: 1, SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER}}
				}
				params := paramtable.Get()
				cfg := &params.ProxyCfg
				oldBytes := cfg.ReduceStreamChunkBytes.GetValue()
				t.Cleanup(func() { require.NoError(t, params.Save(cfg.ReduceStreamChunkBytes.Key, oldBytes)) })
				require.NoError(t, params.Save(cfg.EnableReduceStream.Key, strconv.FormatBool(tc.enabled)))
				require.NoError(t, params.Save(cfg.ReduceStreamChunkBytes.Key, tc.chunkBytes))
				legacy.search = func(attempt int) (*queryclient.LegacySearchResult, error) {
					require.Equal(t, wantStream, legacy.lastSearchRequest.AllowStreaming)
					require.Equal(t, tc.wantBytes, legacy.lastSearchRequest.ReduceStreamChunkBytes)
					require.NoError(t, params.Save(cfg.EnableReduceStream.Key, strconv.FormatBool(!tc.enabled)))
					require.NoError(t, params.Save(cfg.ReduceStreamChunkBytes.Key, tc.refreshedBytes))
					if attempt == 1 {
						return nil, streamViewError(viewpb.ViewCode_VIEW_CODE_VIEW_NOT_FOUND, "retry")
					}
					stream := &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: newFinalSearchChunk([]int64{1}, []float32{.9}, "channel")}}}
					if operation == "Hybrid" {
						return &queryclient.LegacySearchResult{SubStreams: []searchreducestream.ReduceStream{stream}}, nil
					}
					return &queryclient.LegacySearchResult{Stream: stream}, nil
				}
				legacy.query = func(attempt int) (*queryclient.LegacyQueryResult, error) {
					require.Equal(t, wantStream, legacy.lastQueryRequest.AllowStreaming)
					require.Equal(t, tc.wantBytes, legacy.lastQueryRequest.ReduceStreamChunkBytes)
					require.NoError(t, params.Save(cfg.EnableReduceStream.Key, strconv.FormatBool(!tc.enabled)))
					require.NoError(t, params.Save(cfg.ReduceStreamChunkBytes.Key, tc.refreshedBytes))
					if attempt == 1 {
						return nil, streamViewError(viewpb.ViewCode_VIEW_CODE_VIEW_NOT_FOUND, "retry")
					}
					return &queryclient.LegacyQueryResult{Stream: &fakeLegacyQueryStream{recv: []fakeLegacyQueryRecv{{chunk: newFinalQueryChunk([]int64{1}, 10)}}}}, nil
				}
				var err error
				if operation == "Query" {
					err = query.Execute(t.Context())
				} else {
					err = search.Execute(t.Context())
				}
				if wantStream {
					require.NoError(t, err)
					require.Equal(t, 2, legacy.searchCalled+legacy.queryCalled)
				} else {
					require.Error(t, err)
					require.Equal(t, 1, legacy.searchCalled+legacy.queryCalled)
				}
				require.Equal(t, tc.wantRefreshedBytes, cfg.ReduceStreamChunkBytes.GetAsInt())
			})
		}
	}
}

func TestStreamingConfigAllowsQueryScan(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		legacy := &fakeLegacyQueryClient{queryResult: &queryclient.LegacyQueryResult{}}
		query := newQueryViewQueryTask(t, legacy, 1)
		cfg := &paramtable.Get().ProxyCfg.EnableReduceStream
		old := cfg.GetValue()
		t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(cfg.Key, old)) })
		require.NoError(t, paramtable.Get().Save(cfg.Key, strconv.FormatBool(enabled)))
		prepared := queryStageTestTask()
		require.NoError(t, prepared.createPlan(t.Context()))
		query.request.FunctionChains, query.plan = prepared.request.FunctionChains, prepared.plan
		require.NotEmpty(t, query.plan.GetQuerynodeFunctionChains())
		require.NoError(t, query.Execute(t.Context()))
		require.Equal(t, enabled, legacy.lastQueryRequest.AllowStreaming)
	}
}

// Metering fields describe unary read accounting independently of the reduction schema.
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
				collection_ttl_timestamps entity_ttl_physical_time query_label pk_filter schema_version
				collect_query_read_usage query_read_field_ids`,
		},
		{
			message: &internalpb.SearchRequest{},
			reduction: `serialized_expr_plan output_fields_id nq topk metricType sub_reqs is_advanced offset
				group_by_field_id group_size is_topk_reduce is_recall_evaluation is_iterator search_type group_by_field_ids`,
			other: `base reqID dbID collectionID partitionIDs dsl placeholder_group dsl_type mvcc_timestamp
				guarantee_timestamp timeout_timestamp ignoreGrowing username consistency_level field_id analyzer_name
				collection_ttl_timestamps entity_ttl_physical_time pk_filter schema_version
				collect_search_read_usage search_read_field_ids`,
		},
		{
			message:   &internalpb.SubSearchRequest{},
			reduction: `serialized_expr_plan nq topk offset metricType group_by_field_id group_size search_type skip`,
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
				hints search_iterator_v2_info json_path json_type strict_cast group_by_field_ids max_group_size`,
			other: `materialized_view_involved bm25_avgdl query_field_id search_topk_ratio refine_topk_ratio`,
		},
		{
			message:   &milvuspb.QueryRequest{},
			reduction: `output_fields query_params function_chains`,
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
	require.Equal(t, map[int32]string{0: "sum", 1: "count", 2: "avg", 3: "min", 4: "max", 5: "m2", 6: "mean", 7: "percentile"}, planpb.AggregateOp_name)
	require.Equal(t, map[int32]string{0: "DEFAULT", 1: "PURE_ANN_SEARCH_NO_FILTER", 2: "PURE_ANN_SEARCH_WITH_FILTER"}, internalpb.SearchType_name)
	require.Equal(t, map[int32]string{
		0: "FunctionChainStageUnspecified", 1: "FunctionChainStageIngestion", 2: "FunctionChainStagePreProcess",
		3: "FunctionChainStageL0Rerank", 4: "FunctionChainStageL1Rerank", 5: "FunctionChainStageL2Rerank",
		6: "FunctionChainStagePostProcess", 7: "FunctionChainStageQueryScan",
	}, schemapb.FunctionChainStage_name)
}

func TestStreamingConfigLeavesRetainedPlansOnBatch(t *testing.T) {
	mixCoord := mockey.Mock((*namespaceRequeryMockNode).MixCoord).Return(&mocks.MockMixCoordClient{}).Build()
	defer mixCoord.UnPatch()
	lookup := mockey.Mock((*mocks.MockMixCoordClient).GetQueryViewLoadInfo).Return(
		&querypb.GetQueryViewLoadInfoResponse{Status: merr.Success()}, nil).Build()
	defer lookup.UnPatch()
	for _, plans := range [][]queryclient.ShardPlan{{}, {{Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 10}}}} {
		legacy := &fakeLegacyQueryClient{maxRetries: 2, err: streamViewError(viewpb.ViewCode_VIEW_CODE_VIEW_NOT_FOUND, "do not retry requery")}
		task := newQueryViewQueryTask(t, legacy, 1)
		task.node = &namespaceRequeryMockNode{}
		task.queryViewPlans = plans
		require.Error(t, task.Execute(context.Background()))
		require.Equal(t, 1, legacy.queryCalled)
		require.Equal(t, plans, legacy.lastQueryRequest.Plans)
		require.False(t, legacy.lastQueryRequest.AllowStreaming)
	}
}

func TestStreamingResultsPreservePlanExecutionSummary(t *testing.T) {
	plan := queryclient.ShardPlan{ExecutionSummary: &viewpb.ExecutionSummary{GlobalOptimizer: &viewpb.GlobalOptimizerExecutionSummary{
		Flags: 1 << viewpb.GlobalOptimizerExecutionSummary_PrunedByScalarFiltering,
	}}}
	bit, _ := featureusage.ExecBit(featureusage.FeatureSegmentPrune)
	legacy := &fakeLegacyQueryClient{
		searchResult: &queryclient.LegacySearchResult{Plans: []queryclient.ShardPlan{plan}, Stream: &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: newFinalSearchChunk([]int64{1}, []float32{.9}, "channel")}}}},
		queryResult:  &queryclient.LegacyQueryResult{Plans: []queryclient.ShardPlan{plan}, Stream: &fakeLegacyQueryStream{recv: []fakeLegacyQueryRecv{{chunk: newFinalQueryChunk([]int64{1}, 10)}}}},
	}
	search := newQueryViewSearchTask(t, legacy, 1)
	require.NoError(t, search.Execute(t.Context()))
	require.Equal(t, bit, search.reducedFeatureBits&bit)
	query := newQueryViewQueryTask(t, legacy, 1)
	require.NoError(t, query.Execute(t.Context()))
	var featureBits uint64
	query.resultBuf.Range(func(result *internalpb.RetrieveResults) bool {
		featureBits |= result.GetFeatureBits()
		return true
	})
	require.Equal(t, bit, featureBits&bit)
}

func TestStreamingResultsPreserveExecutionExplain(t *testing.T) {
	cfg := &paramtable.Get().ProxyCfg.EnableReduceStream
	old := cfg.GetValue()
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(cfg.Key, old)) })
	require.NoError(t, paramtable.Get().Save(cfg.Key, "true"))

	makeGroup := func(rows int64) *explainpb.ExecutionExplain {
		return &explainpb.ExecutionExplain{
			Group: &explainpb.ExplainSegmentGroup{
				Segments:       1,
				SealedSegments: 1,
				RowsTotal:      rows,
				Operators: []*explainpb.ExplainOpStats{{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
					Segments: 1,
					RowsIn:   rows,
					RowsOut:  1,
				}},
			},
		}
	}

	// Plain Search over ReduceStream
	sChunk := newFinalSearchChunk([]int64{1}, []float32{.9}, "channel")
	sChunk.Explain = makeGroup(100)
	legacy := &fakeLegacyQueryClient{
		searchResult: &queryclient.LegacySearchResult{
			Stream: &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: sChunk}}},
		},
		queryResult: &queryclient.LegacyQueryResult{},
	}
	search := newQueryViewSearchTask(t, legacy, 1)
	search.request.SearchParams = []*commonpb.KeyValuePair{{Key: "explain", Value: "summary"}}
	require.NoError(t, search.Execute(t.Context()))
	require.True(t, legacy.lastSearchRequest.AllowStreaming)
	require.Len(t, search.reducedExplains, 1)
	renderedSearch, err := renderExplainForTest(search.request.GetSearchParams(), search.reducedExplains, nil, nil, nil, nil)
	require.NoError(t, err)
	require.Contains(t, renderedSearch, "segments=1 [sealed=1, growing=0], rows_total=100")

	// Hybrid Search over SubStreams (deduplicates overlapping SegmentStats and strips them)
	sub0Chunk := newFinalSearchChunk([]int64{1}, []float32{.9}, "channel")
	sub0Chunk.Explain = makeGroup(100)
	sub0Chunk.Explain.Group.SegmentStats = []*explainpb.ExplainSegmentStats{{SegmentId: 1001, RowsTotal: 100}}
	sub1Chunk := newFinalSearchChunk([]int64{2}, []float32{.8}, "channel")
	sub1Chunk.Explain = makeGroup(100)
	sub1Chunk.Explain.Group.SegmentStats = []*explainpb.ExplainSegmentStats{{SegmentId: 1001, RowsTotal: 100}}
	legacyHybrid := &fakeLegacyQueryClient{
		searchResult: &queryclient.LegacySearchResult{
			SubStreams: []searchreducestream.ReduceStream{
				&fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: sub0Chunk}}},
				&fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: sub1Chunk}}},
			},
		},
	}
	hybrid := newQueryViewSearchTask(t, legacyHybrid, 1)
	hybrid.IsIterator, hybrid.IsAdvanced = false, true
	hybrid.rerankMeta = &legacyRerankMeta{}
	hybrid.SubReqs = []*internalpb.SubSearchRequest{
		{Nq: 1, Topk: 1, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
		{Nq: 1, Topk: 1, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
	}
	hybrid.request.SearchParams = []*commonpb.KeyValuePair{{Key: "explain", Value: "summary"}}
	hybrid.explain.subSearches = []explain.SubSearchMeta{
		{SubReqIndex: 0, AnnsField: "vec_a"},
		{SubReqIndex: 1, AnnsField: "vec_b"},
	}
	require.NoError(t, hybrid.Execute(t.Context()))
	require.True(t, legacyHybrid.lastSearchRequest.AllowStreaming)
	require.Len(t, hybrid.reducedExplains, 1)
	require.Empty(t, hybrid.reducedExplains[0].GetGroup().GetSegmentStats())
	renderedHybrid, err := renderExplainForTest(hybrid.request.GetSearchParams(), hybrid.reducedExplains, nil, nil, hybrid.explain.subSearches, nil)
	require.NoError(t, err)
	require.Contains(t, renderedHybrid, "query (segments=1 [sealed=1, growing=0], rows_total=100)")
	require.Contains(t, renderedHybrid, "[sub 0] sub_search vec_a (segments=1 [sealed=1, growing=0], rows_total=100)")
	require.Contains(t, renderedHybrid, "[sub 1] sub_search vec_b (segments=1 [sealed=1, growing=0], rows_total=100)")

	// Query over ReduceStream
	qChunk := newFinalQueryChunk([]int64{1}, 10)
	qChunk.Explain = makeGroup(80)
	legacyQuery := &fakeLegacyQueryClient{
		queryResult: &queryclient.LegacyQueryResult{
			Stream: &fakeLegacyQueryStream{recv: []fakeLegacyQueryRecv{{chunk: qChunk}}},
		},
	}
	query := newQueryViewQueryTask(t, legacyQuery, 1)
	query.request.QueryParams = []*commonpb.KeyValuePair{{Key: "explain", Value: "summary"}}
	require.NoError(t, query.Execute(t.Context()))
	require.True(t, legacyQuery.lastQueryRequest.AllowStreaming)
	var queryExplains []*explainpb.ExecutionExplain
	query.resultBuf.Range(func(res *internalpb.RetrieveResults) bool {
		if res.GetExplain() != nil {
			queryExplains = append(queryExplains, res.GetExplain())
		}
		return true
	})
	renderedQuery, err := renderExplainForTest(query.request.GetQueryParams(), queryExplains, nil, nil, nil, nil)
	require.NoError(t, err)
	require.Contains(t, renderedQuery, "segments=1 [sealed=1, growing=0], rows_total=80")
}
