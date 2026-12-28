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
	"io"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func splitSearchChunksDQLTest(result *internalpb.SearchResults, chunkBytes int) ([]*internalpb.SearchResults, error) {
	var chunks []*internalpb.SearchResults
	err := searchreducestream.SplitSearchResult(result, chunkBytes, func(chunk *internalpb.SearchResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	return chunks, err
}

func splitRetrieveChunksDQLTest(result *internalpb.RetrieveResults, chunkBytes int) ([]*internalpb.RetrieveResults, error) {
	var chunks []*internalpb.RetrieveResults
	err := queryreducestream.SplitRetrieveResult(result, chunkBytes, func(chunk *internalpb.RetrieveResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	return chunks, err
}

func readUsageTestSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "read_usage_stream",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "grp", DataType: schemapb.DataType_Int64},
		},
	}
}

func makeStreamQueryRowChunk(ids, vals, grps, ts []int64, respTime, related int64, usage *internalpb.QueryReadUsage) *internalpb.RetrieveResults {
	res := &internalpb.RetrieveResults{
		Status: merr.Success(),
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
		},
		CostAggregation: &internalpb.CostAggregation{
			ResponseTime:         respTime,
			ServiceTime:          respTime / 2,
			TotalRelatedDataSize: related,
			QueryReadUsage:       usage,
		},
	}
	if len(ids) > 0 {
		res.FieldsData = []*schemapb.FieldData{
			makeTestInt64Field(100, "pk", ids),
			makeTestInt64Field(101, "val", vals),
			makeTestInt64Field(102, "grp", grps),
			makeTestInt64Field(common.TimeStampField, "", ts),
		}
	}
	return res
}

func TestQueryTaskReadUsageStreamingMatchesBatch(t *testing.T) {
	schema := readUsageTestSchema()

	type queryCase struct {
		name      string
		limit     int64
		offset    int64
		iterator  bool
		orderBy   []*planpb.OrderByField
		groupBy   []int64
		aggExprs  []string
		emptyRows bool
	}

	cases := []queryCase{
		{name: "plain_limit_offset", limit: 2, offset: 1},
		{name: "offset_exceeds_total_rows", limit: 2, offset: 10},
		{name: "unlimited", limit: typeutil.Unlimited, offset: 0},
		{name: "order_by", limit: 3, offset: 0, orderBy: []*planpb.OrderByField{{FieldId: 101, Ascending: false}}},
		{name: "order_by_empty", limit: 3, offset: 0, orderBy: []*planpb.OrderByField{{FieldId: 101, Ascending: true}}, emptyRows: true},
		{name: "iterator", limit: 2, offset: 0, iterator: true},
		{name: "global_count_star", limit: typeutil.Unlimited, offset: 0, aggExprs: []string{"count(*)"}},
		{name: "group_by_order_by", limit: 2, offset: 0, groupBy: []int64{102}, orderBy: []*planpb.OrderByField{{FieldId: 102, Ascending: true}}, aggExprs: []string{"count(*)"}},
		{name: "group_by_empty", limit: 2, offset: 0, groupBy: []int64{102}, aggExprs: []string{"count(*)"}, emptyRows: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runMode := func(streaming bool) (querymeter.ReadBytes, *internalpb.QueryReadUsage, int64) {
				params := paramtable.Get()
				oldEnable := params.ProxyCfg.EnableReduceStream.GetValue()
				oldChunk := params.ProxyCfg.ReduceStreamChunkBytes.GetValue()
				require.NoError(t, params.Save(params.ProxyCfg.EnableReduceStream.Key, fmt.Sprintf("%t", streaming)))
				require.NoError(t, params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, "1"))
				t.Cleanup(func() {
					require.NoError(t, params.Save(params.ProxyCfg.EnableReduceStream.Key, oldEnable))
					require.NoError(t, params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, oldChunk))
				})

				internalLimit := tc.limit
				if tc.limit > 0 {
					internalLimit = tc.limit + tc.offset
				}
				var compiledAggs []*planpb.Aggregate
				var aggFieldMap *agg.AggregationFieldMap
				if len(tc.aggExprs) > 0 {
					countAgg, err := agg.NewAggregate("count", 0, "count(*)", schemapb.DataType_Int64)
					require.NoError(t, err)
					logical := []agg.LogicalAggregate{countAgg}
					plan, err := agg.CompileAggregationPlan(logical)
					require.NoError(t, err)
					compiledAggs = plan.Physical
					var groupNames []string
					if len(tc.groupBy) > 0 {
						groupNames = []string{"grp"}
					}
					aggFieldMap, err = plan.FieldMap(tc.aggExprs, groupNames)
					require.NoError(t, err)
				}

				// Build two shard results with distinct ResponseTime and ValidityBits.
				var shardResults []*internalpb.RetrieveResults
				if len(compiledAggs) > 0 {
					encodeAgg := func(groupVal *int64, cnt int64, respTime, related int64, usage *internalpb.QueryReadUsage) *internalpb.RetrieveResults {
						res := &internalpb.RetrieveResults{
							Status: merr.Success(),
							CostAggregation: &internalpb.CostAggregation{
								ResponseTime:         respTime,
								TotalRelatedDataSize: related,
								QueryReadUsage:       usage,
							},
						}
						if !tc.emptyRows {
							if groupVal != nil {
								res.FieldsData = append(res.FieldsData, makeTestInt64Field(102, "grp", []int64{*groupVal}))
							}
							res.FieldsData = append(res.FieldsData, makeTestInt64Field(0, "count(*)", []int64{cnt}))
						}
						return res
					}
					var g1, g2 *int64
					if len(tc.groupBy) > 0 {
						v1, v2 := int64(10), int64(20)
						g1, g2 = &v1, &v2
					}
					shardResults = []*internalpb.RetrieveResults{
						encodeAgg(g1, 3, 15, 200, &internalpb.QueryReadUsage{DataBytes: 64, ValidityBits: map[int64]uint64{101: 3}}),
						encodeAgg(g2, 5, 45, 300, &internalpb.QueryReadUsage{DataBytes: 96, ValidityBits: map[int64]uint64{101: 5, 102: 2}}),
					}
				} else if tc.emptyRows {
					shardResults = []*internalpb.RetrieveResults{
						makeStreamQueryRowChunk(nil, nil, nil, nil, 10, 100, &internalpb.QueryReadUsage{DataBytes: 40, ValidityBits: map[int64]uint64{101: 2}}),
						makeStreamQueryRowChunk(nil, nil, nil, nil, 30, 150, &internalpb.QueryReadUsage{DataBytes: 60, ValidityBits: map[int64]uint64{101: 4}}),
					}
				} else {
					shardResults = []*internalpb.RetrieveResults{
						makeStreamQueryRowChunk([]int64{1, 3}, []int64{30, 10}, []int64{1, 2}, []int64{100, 100}, 10, 200, &internalpb.QueryReadUsage{DataBytes: 64, ValidityBits: map[int64]uint64{101: 3}}),
						makeStreamQueryRowChunk([]int64{2, 4}, []int64{40, 20}, []int64{1, 2}, []int64{100, 100}, 45, 300, &internalpb.QueryReadUsage{DataBytes: 96, ValidityBits: map[int64]uint64{101: 5, 102: 2}}),
					}
				}

				legacy := &fakeLegacyQueryClient{}
				task := newQueryViewQueryTask(t, legacy, internalLimit)
				// Restore the chosen streaming flag because newQueryViewQueryTask sets it to true.
				require.NoError(t, params.Save(params.ProxyCfg.EnableReduceStream.Key, fmt.Sprintf("%t", streaming)))
				task.ctx = t.Context()
				task.schema = mustNewSchemaInfo(schema)
				task.CollectQueryReadUsage = true
				task.IsIterator = tc.iterator
				task.OrderByFields = tc.orderBy
				task.GroupByFieldIds = tc.groupBy
				task.Aggregates = compiledAggs
				task.aggregationFieldMap = aggFieldMap
				task.OutputFieldsId = []int64{100, 101, 102, common.TimeStampField}
				task.userOutputFields = []string{"pk", "val", "grp"}
				reduceType := reduce.IReduceNoOrder
				if tc.iterator {
					reduceType = reduce.IReduceInOrderForBest
				}
				task.ReduceType = int32(reduceType)
				task.queryParams = &queryParams{limit: tc.limit, offset: tc.offset, reduceType: reduceType, isIterator: tc.iterator}

				legacy.query = func(int) (*queryclient.LegacyQueryResult, error) {
					require.Equal(t, streaming, legacy.lastQueryRequest.AllowStreaming)
					if !streaming {
						return &queryclient.LegacyQueryResult{Results: shardResults}, nil
					}
					var children []queryreducestream.ReduceStream
					for _, sr := range shardResults {
						chunks, err := splitRetrieveChunksDQLTest(proto.CloneOf(sr), 1)
						require.NoError(t, err)
						w := &fakeLegacyQueryStream{}
						for _, c := range chunks {
							w.recv = append(w.recv, fakeLegacyQueryRecv{chunk: c})
						}
						shardStream, err := queryreducestream.NewShardReduceStream(t.Context(), task.RetrieveRequest, schema, []queryreducestream.ReduceStream{w}, 1)
						require.NoError(t, err)
						children = append(children, shardStream)
					}
					finalStream, err := queryreducestream.NewReduceStream(t.Context(), task.RetrieveRequest, schema, children, 1)
					require.NoError(t, err)
					return &queryclient.LegacyQueryResult{Stream: finalStream}, nil
				}

				require.NoError(t, task.Execute(t.Context()))
				require.NoError(t, task.PostExecute(t.Context()))
				return task.UsageBytes(), task.ReadUsage(), task.TotalRelatedDataSize()
			}

			batchBytes, batchUsage, batchRelated := runMode(false)
			streamBytes, streamUsage, streamRelated := runMode(true)
			require.True(t, proto.Equal(batchUsage, streamUsage), "QueryReadUsage mismatch: batch=%v stream=%v", batchUsage, streamUsage)
			require.Equal(t, batchBytes, streamBytes, "ReadBytes mismatch")
			require.Equal(t, batchRelated, streamRelated, "TotalRelatedDataSize mismatch")
		})
	}
}

func TestQueryTaskPreservesBatchConstraintsWhenMetered(t *testing.T) {
	t.Run("retained_plans_requery_stays_on_batch", func(t *testing.T) {
		legacy := &fakeLegacyQueryClient{
			queryResult: &queryclient.LegacyQueryResult{
				Results: []*internalpb.RetrieveResults{{
					Status:          merr.Success(),
					CostAggregation: &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 12}},
				}},
			},
		}
		task := newQueryViewQueryTask(t, legacy, 1)
		task.CollectQueryReadUsage = true
		task.queryViewPlans = []queryclient.ShardPlan{{}}
		require.NoError(t, task.Execute(t.Context()))
		require.False(t, legacy.lastQueryRequest.AllowStreaming)
	})

	t.Run("percentile_stays_on_batch", func(t *testing.T) {
		legacy := &fakeLegacyQueryClient{
			queryResult: &queryclient.LegacyQueryResult{
				Results: []*internalpb.RetrieveResults{{
					Status:          merr.Success(),
					CostAggregation: &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 12}},
				}},
			},
		}
		task := newQueryViewQueryTask(t, legacy, 1)
		task.CollectQueryReadUsage = true
		task.Aggregates = []*planpb.Aggregate{{Op: planpb.AggregateOp_percentile, FieldId: 101}}
		require.NoError(t, task.Execute(t.Context()))
		require.False(t, legacy.lastQueryRequest.AllowStreaming)
	})
}

func TestSearchTaskReadUsageStreamingMatchesBatch(t *testing.T) {
	schema := readUsageTestSchema()

	for _, tc := range []struct {
		name     string
		hybrid   bool
		offset   int64
		topK     int64
		iterator bool
		groupBy  bool
	}{
		{name: "plain_search", topK: 3, offset: 0},
		{name: "offset_exceeds_hits", topK: 5, offset: 4},
		{name: "search_iterator", topK: 2, offset: 0, iterator: true},
		{name: "search_group_by", topK: 2, offset: 0, groupBy: true},
		{name: "hybrid_search_concurrent", hybrid: true, topK: 2, offset: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runMode := func(streaming bool) (querymeter.ReadBytes, int64) {
				params := paramtable.Get()
				oldEnable := params.ProxyCfg.EnableReduceStream.GetValue()
				oldChunk := params.ProxyCfg.ReduceStreamChunkBytes.GetValue()
				require.NoError(t, params.Save(params.ProxyCfg.EnableReduceStream.Key, fmt.Sprintf("%t", streaming)))
				require.NoError(t, params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, "1"))
				t.Cleanup(func() {
					require.NoError(t, params.Save(params.ProxyCfg.EnableReduceStream.Key, oldEnable))
					require.NoError(t, params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, oldChunk))
				})

				ctx, meter := querymeter.WithSearchUsage(t.Context())
				legacy := &fakeLegacyQueryClient{}
				task := newQueryViewSearchTask(t, legacy, tc.topK)
				require.NoError(t, params.Save(params.ProxyCfg.EnableReduceStream.Key, fmt.Sprintf("%t", streaming)))
				task.ctx = ctx
				task.schema = mustNewSchemaInfo(schema)
				task.Offset = tc.offset
				task.IsIterator = tc.iterator
				task.isIterator = tc.iterator
				task.CollectSearchReadUsage = true
				qi := &planpb.QueryInfo{Topk: tc.topK, MetricType: "IP"}
				if tc.groupBy {
					task.GroupByFieldId = 102
					task.GroupByFieldIds = []int64{102}
					task.GroupSize = 1
					qi.GroupByFieldId = 102
					qi.GroupByFieldIds = []int64{102}
					qi.GroupSize = 1
				}
				task.queryInfos = []*planpb.QueryInfo{qi}
				if tc.hybrid {
					task.IsAdvanced = true
					task.rerankMeta = &legacyRerankMeta{}
					task.rankParams = &rankParams{limit: tc.topK, offset: tc.offset}
					task.SubReqs = []*internalpb.SubSearchRequest{
						{Nq: 1, Topk: tc.topK, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
						{Nq: 1, Topk: tc.topK, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
					}
					task.queryInfos = []*planpb.QueryInfo{qi, qi}
				}

				makeShardSearch := func(ids []int64, scores []float32, channel string, related int64, usage *internalpb.QueryReadUsage) *internalpb.SearchResults {
					res := newFinalSearchChunk(ids, scores, channel)
					res.ResultData.TopK = tc.topK
					res.TopK = tc.topK
					res.NumQueries = 1
					res.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: related}
					res.SearchReadUsage = usage
					if tc.groupBy {
						res.ResultData.GroupByFieldValues = []*schemapb.FieldData{makeTestInt64Field(102, "grp", ids)}
					}
					return res
				}

				s0 := makeShardSearch([]int64{1, 3}, []float32{0.9, 0.7}, "ch0", 100, &internalpb.QueryReadUsage{DataBytes: 80, ValidityBits: map[int64]uint64{101: 3}})
				s1 := makeShardSearch([]int64{2}, []float32{0.8}, "ch1", 250, &internalpb.QueryReadUsage{DataBytes: 120, ValidityBits: map[int64]uint64{101: 6, 102: 2}})

				legacy.search = func(int) (*queryclient.LegacySearchResult, error) {
					require.Equal(t, streaming, legacy.lastSearchRequest.AllowStreaming)
					if tc.hybrid {
						if !streaming {
							return &queryclient.LegacySearchResult{
								Results: []*internalpb.SearchResults{
									{
										Status: merr.Success(), IsAdvanced: true, NumQueries: 1,
										CostAggregation: &internalpb.CostAggregation{TotalRelatedDataSize: 350},
										SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 200, ValidityBits: map[int64]uint64{101: 9, 102: 2}},
										SubResults: []*internalpb.SubSearchResults{
											{ReqIndex: 0, MetricType: "IP", NumQueries: 1, TopK: tc.topK, ResultData: proto.CloneOf(s0.ResultData)},
											{ReqIndex: 1, MetricType: "IP", NumQueries: 1, TopK: tc.topK, ResultData: proto.CloneOf(s1.ResultData)},
										},
									},
								},
							}, nil
						}
						subStreams := make([]searchreducestream.ReduceStream, 2)
						for i, sr := range []*internalpb.SearchResults{s0, s1} {
							chunks, err := splitSearchChunksDQLTest(proto.CloneOf(sr), 1)
							require.NoError(t, err)
							w := &fakeLegacySearchStream{}
							for _, c := range chunks {
								w.recv = append(w.recv, fakeLegacySearchRecv{chunk: c})
							}
							subReq := &internalpb.SearchRequest{Nq: 1, Topk: tc.topK, MetricType: "IP", CollectSearchReadUsage: true}
							subStreams[i], err = searchreducestream.NewReduceStream(subReq, []searchreducestream.ReduceStream{w}, 1)
							require.NoError(t, err)
						}
						return &queryclient.LegacySearchResult{SubStreams: subStreams}, nil
					}

					if !streaming {
						return &queryclient.LegacySearchResult{Results: []*internalpb.SearchResults{proto.CloneOf(s0), proto.CloneOf(s1)}}, nil
					}
					var children []searchreducestream.ReduceStream
					for _, sr := range []*internalpb.SearchResults{s0, s1} {
						chunks, err := splitSearchChunksDQLTest(proto.CloneOf(sr), 1)
						require.NoError(t, err)
						w := &fakeLegacySearchStream{}
						for _, c := range chunks {
							w.recv = append(w.recv, fakeLegacySearchRecv{chunk: c})
						}
						children = append(children, w)
					}
					finalStream, err := searchreducestream.NewReduceStream(legacy.lastSearchRequest.Req, children, 1)
					require.NoError(t, err)
					return &queryclient.LegacySearchResult{Stream: finalStream}, nil
				}

				require.NoError(t, task.Execute(ctx))
				require.NoError(t, task.PostExecute(ctx))
				bytes, err := meter.Bytes(0)
				require.NoError(t, err)
				return bytes, task.RelatedDataSize()
			}

			batchBytes, batchRelated := runMode(false)
			streamBytes, streamRelated := runMode(true)
			require.Equal(t, batchBytes, streamBytes)
			require.Equal(t, batchRelated, streamRelated)
			// 80 + 120 data bytes + ceil(9/8)=2 + ceil(2/8)=1 = 203 queried bytes.
			require.EqualValues(t, 203, streamBytes.Queried)
		})
	}
}

func TestStreamingMaxAttemptsRetryDoesNotDoubleCountReadUsage(t *testing.T) {
	mixCoord := mockey.Mock((*namespaceRequeryMockNode).MixCoord).Return(&mocks.MockMixCoordClient{}).Build()
	defer mixCoord.UnPatch()
	lookup := mockey.Mock((*mocks.MockMixCoordClient).GetQueryViewLoadInfo).Return(
		&querypb.GetQueryViewLoadInfoResponse{Status: merr.Success()}, nil).Build()
	defer lookup.UnPatch()

	t.Run("search_retry_discards_attempt1_usage", func(t *testing.T) {
		ctx, meter := querymeter.WithSearchUsage(t.Context())
		legacy := &fakeLegacyQueryClient{maxRetries: 2}
		task := newQueryViewSearchTask(t, legacy, 2)
		task.ctx = ctx
		task.node = &namespaceRequeryMockNode{}
		task.schema = mustNewSchemaInfo(readUsageTestSchema())
		task.CollectSearchReadUsage = true

		legacy.search = func(attempt int) (*queryclient.LegacySearchResult, error) {
			if attempt == 1 {
				c0 := newFinalSearchChunk([]int64{1}, []float32{0.9}, "ch0")
				c0.ResultData.TopK = 2
				c0.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 999}
				return &queryclient.LegacySearchResult{
					Stream: &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{
						{chunk: c0},
						{err: streamViewError(viewpb.ViewCode_VIEW_CODE_VIEW_INVALIDATED, "stale after chunk 0")},
					}},
				}, nil
			}
			c0 := newFinalSearchChunk([]int64{1, 2}, []float32{0.9, 0.8}, "ch0")
			c0.ResultData.TopK = 2
			c0.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 55}
			return &queryclient.LegacySearchResult{
				Stream: &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: c0}}},
			}, nil
		}

		require.NoError(t, task.Execute(ctx))
		require.Equal(t, 2, legacy.searchCalled)
		require.NoError(t, task.PostExecute(ctx))
		bytes, err := meter.Bytes(0)
		require.NoError(t, err)
		require.EqualValues(t, 55, bytes.Queried)
	})

	t.Run("query_retry_discards_attempt1_usage", func(t *testing.T) {
		legacy := &fakeLegacyQueryClient{maxRetries: 2}
		task := newQueryViewQueryTask(t, legacy, 2)
		task.ctx = t.Context()
		task.node = &namespaceRequeryMockNode{}
		task.schema = mustNewSchemaInfo(readUsageTestSchema())
		task.CollectQueryReadUsage = true
		task.OutputFieldsId = []int64{100, 101, 102, common.TimeStampField}
		task.userOutputFields = []string{"pk", "val", "grp"}
		task.queryParams = &queryParams{limit: 2}

		legacy.query = func(attempt int) (*queryclient.LegacyQueryResult, error) {
			if attempt == 1 {
				c0 := makeStreamQueryRowChunk([]int64{1}, []int64{10}, []int64{1}, []int64{100}, 10, 50, &internalpb.QueryReadUsage{DataBytes: 888})
				return &queryclient.LegacyQueryResult{
					Stream: &fakeLegacyQueryStream{recv: []fakeLegacyQueryRecv{
						{chunk: c0},
						{err: streamViewError(viewpb.ViewCode_VIEW_CODE_VIEW_INVALIDATED, "stale after chunk 0")},
					}},
				}, nil
			}
			c0 := makeStreamQueryRowChunk([]int64{1, 2}, []int64{10, 20}, []int64{1, 2}, []int64{100, 100}, 10, 50, &internalpb.QueryReadUsage{DataBytes: 44})
			return &queryclient.LegacyQueryResult{
				Stream: &fakeLegacyQueryStream{recv: []fakeLegacyQueryRecv{{chunk: c0}}},
			}, nil
		}

		require.NoError(t, task.Execute(t.Context()))
		require.Equal(t, 2, legacy.queryCalled)
		require.NoError(t, task.PostExecute(t.Context()))
		require.EqualValues(t, 44, task.ReadUsage().GetDataBytes())
	})
}

func TestStreamingFailureCancelAndStatusPriorityZeroLeak(t *testing.T) {
	t.Run("search_failed_chunk_status_not_masked_and_zero_meter", func(t *testing.T) {
		ctx, meter := querymeter.WithSearchUsage(t.Context())
		legacy := &fakeLegacyQueryClient{
			searchResult: &queryclient.LegacySearchResult{
				Stream: &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{
					chunk: &internalpb.SearchResults{Status: merr.Status(merr.WrapErrSegmentNotLoaded(12))},
				}}},
			},
		}
		task := newQueryViewSearchTask(t, legacy, 1)
		task.ctx = ctx
		task.node = &namespaceRequeryMockNode{}
		task.CollectSearchReadUsage = true

		err := task.Execute(ctx)
		require.ErrorIs(t, err, merr.ErrSegmentNotLoaded)
		require.Nil(t, task.reducedReadUsage)
		bytes, bErr := meter.Bytes(0)
		require.NoError(t, bErr)
		require.Zero(t, bytes.Queried)
	})

	t.Run("query_failed_chunk_status_not_masked_and_empty_buf", func(t *testing.T) {
		legacy := &fakeLegacyQueryClient{
			queryResult: &queryclient.LegacyQueryResult{
				Stream: &fakeLegacyQueryStream{recv: []fakeLegacyQueryRecv{{
					chunk: &internalpb.RetrieveResults{Status: merr.Status(merr.WrapErrSegmentNotLoaded(13))},
				}}},
			},
		}
		task := newQueryViewQueryTask(t, legacy, 1)
		task.node = &namespaceRequeryMockNode{}
		task.CollectQueryReadUsage = true

		err := task.Execute(t.Context())
		require.ErrorIs(t, err, merr.ErrSegmentNotLoaded)
		require.Empty(t, task.resultBuf.Collect())
	})

	t.Run("hybrid_substream_error_after_other_substream_chunk0_leaks_zero", func(t *testing.T) {
		ctx, meter := querymeter.WithSearchUsage(t.Context())
		c0 := newFinalSearchChunk([]int64{1}, []float32{0.9}, "ch0")
		c0.ResultData.TopK = 2
		c0.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 500}
		c1 := newFinalSearchChunk([]int64{2}, []float32{0.8}, "ch0")
		c1.ResultData.TopK = 2
		c1.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 600}

		// Barrier guarantees sub-stream 0 has finished consuming Chunk 0 (DataBytes: 500)
		// before sub-stream 1 injects its error on Chunk 1.
		sub0Consumed := make(chan struct{})
		sub0 := &barrierLegacySearchStream{
			recv: []fakeLegacySearchRecv{{chunk: c0}},
			afterRecv: func(idx int) {
				if idx == 1 { // EOF after Chunk 0 was fully processed by consumeSearchResultStream.
					close(sub0Consumed)
				}
			},
		}
		sub1 := &barrierLegacySearchStream{
			recv: []fakeLegacySearchRecv{
				{chunk: c1},
				{err: merr.WrapErrParameterInvalidMsg("simulated downstream failure")},
			},
			beforeRecv: func(idx int) {
				if idx == 1 {
					<-sub0Consumed
				}
			},
		}

		legacy := &fakeLegacyQueryClient{
			searchResult: &queryclient.LegacySearchResult{
				SubStreams: []searchreducestream.ReduceStream{sub0, sub1},
			},
		}
		task := newQueryViewSearchTask(t, legacy, 2)
		task.ctx = ctx
		task.node = &namespaceRequeryMockNode{}
		task.IsAdvanced = true
		task.CollectSearchReadUsage = true
		task.SubReqs = []*internalpb.SubSearchRequest{
			{Nq: 1, Topk: 2, MetricType: "IP"},
			{Nq: 1, Topk: 2, MetricType: "IP"},
		}

		err := task.Execute(ctx)
		require.Error(t, err)
		require.Nil(t, task.reducedReadUsage)
		bytes, bErr := meter.Bytes(0)
		require.NoError(t, bErr)
		require.Zero(t, bytes.Queried)
	})

	t.Run("close_error_and_ctx_cancel_do_not_commit_usage", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		ctx, meter := querymeter.WithSearchUsage(ctx)
		c0 := newFinalSearchChunk([]int64{1}, []float32{0.9}, "ch0")
		c0.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 300}
		legacy := &fakeLegacyQueryClient{
			searchResult: &queryclient.LegacySearchResult{
				Stream: &fakeLegacySearchStream{
					recv:     []fakeLegacySearchRecv{{chunk: c0}},
					closeErr: merr.WrapErrServiceInternalMsg("close failed"),
				},
			},
		}
		task := newQueryViewSearchTask(t, legacy, 1)
		task.ctx = ctx
		task.node = &namespaceRequeryMockNode{}
		task.CollectSearchReadUsage = true

		err := task.Execute(ctx)
		require.Error(t, err)
		require.Nil(t, task.reducedReadUsage)

		cancel()
		legacy.searchResult = &queryclient.LegacySearchResult{
			Stream: &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: c0}, {err: context.Canceled}}},
		}
		task.Topk = 2
		c0.ResultData.TopK = 2
		err = task.Execute(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, task.reducedReadUsage)

		bytes, bErr := meter.Bytes(0)
		require.NoError(t, bErr)
		require.Zero(t, bytes.Queried)
	})

	t.Run("max_output_size_error_after_chunk0_does_not_commit_query_usage", func(t *testing.T) {
		params := paramtable.Get()
		oldMax := params.QuotaConfig.MaxOutputSize.GetValue()
		// Allow Chunk 0 (1 row ~32 bytes) to succeed and be metered, then fail on Chunk 1.
		require.NoError(t, params.Save(params.QuotaConfig.MaxOutputSize.Key, "40"))
		t.Cleanup(func() { require.NoError(t, params.Save(params.QuotaConfig.MaxOutputSize.Key, oldMax)) })

		c0 := makeStreamQueryRowChunk([]int64{1}, []int64{10}, []int64{1}, []int64{100}, 10, 50, &internalpb.QueryReadUsage{DataBytes: 300})
		c1 := makeStreamQueryRowChunk([]int64{2}, []int64{20}, []int64{2}, []int64{100}, 0, 0, nil)
		c1.CostAggregation = nil
		legacy := &fakeLegacyQueryClient{
			queryResult: &queryclient.LegacyQueryResult{
				Stream: &fakeLegacyQueryStream{recv: []fakeLegacyQueryRecv{{chunk: c0}, {chunk: c1}}},
			},
		}
		task := newQueryViewQueryTask(t, legacy, 2)
		task.node = &namespaceRequeryMockNode{}
		task.CollectQueryReadUsage = true

		err := task.Execute(t.Context())
		require.Error(t, err)
		require.Contains(t, err.Error(), "maxOutputSize")
		require.Empty(t, task.resultBuf.Collect())
	})

	t.Run("query_close_error_after_chunk0_does_not_commit_usage", func(t *testing.T) {
		c0 := makeStreamQueryRowChunk([]int64{1}, []int64{10}, []int64{1}, []int64{100}, 10, 50, &internalpb.QueryReadUsage{DataBytes: 300})
		legacy := &fakeLegacyQueryClient{
			queryResult: &queryclient.LegacyQueryResult{
				Stream: &fakeLegacyQueryStream{
					recv:     []fakeLegacyQueryRecv{{chunk: c0}},
					closeErr: merr.WrapErrServiceInternalMsg("query stream close failed"),
				},
			},
		}
		task := newQueryViewQueryTask(t, legacy, 1)
		task.node = &namespaceRequeryMockNode{}
		task.CollectQueryReadUsage = true

		err := task.Execute(t.Context())
		require.Error(t, err)
		require.Empty(t, task.resultBuf.Collect())
	})

	t.Run("search_max_output_size_after_chunk0_leaks_zero", func(t *testing.T) {
		params := paramtable.Get()
		oldMax := params.QuotaConfig.MaxOutputSize.GetValue()
		require.NoError(t, params.Save(params.QuotaConfig.MaxOutputSize.Key, "10"))
		t.Cleanup(func() { require.NoError(t, params.Save(params.QuotaConfig.MaxOutputSize.Key, oldMax)) })

		ctx, meter := querymeter.WithSearchUsage(t.Context())
		c0 := newFinalSearchChunk([]int64{1}, []float32{0.9}, "ch0")
		c0.ResultData.TopK = 2
		c0.ResultData.FieldsData = []*schemapb.FieldData{makeTestInt64Field(101, "val", []int64{10})}
		c0.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 400}
		c1 := newFinalSearchChunk([]int64{2}, []float32{0.8}, "ch0")
		c1.ResultData.TopK = 2
		c1.ResultData.FieldsData = []*schemapb.FieldData{makeTestInt64Field(101, "val", []int64{20})}
		legacy := &fakeLegacyQueryClient{
			searchResult: &queryclient.LegacySearchResult{
				Stream: &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: c0}, {chunk: c1}}},
			},
		}
		task := newQueryViewSearchTask(t, legacy, 2)
		task.ctx = ctx
		task.node = &namespaceRequeryMockNode{}
		task.CollectSearchReadUsage = true

		err := task.Execute(ctx)
		require.Error(t, err)
		require.Contains(t, err.Error(), "maxOutputSize")
		require.Nil(t, task.reducedReadUsage)
		bytes, bErr := meter.Bytes(0)
		require.NoError(t, bErr)
		require.Zero(t, bytes.Queried)
	})
}

type barrierLegacySearchStream struct {
	recv       []fakeLegacySearchRecv
	next       int
	beforeRecv func(idx int)
	afterRecv  func(idx int)
}

func (s *barrierLegacySearchStream) Recv() (*internalpb.SearchResults, error) {
	idx := s.next
	if s.beforeRecv != nil {
		s.beforeRecv(idx)
	}
	if idx >= len(s.recv) {
		s.next++
		if s.afterRecv != nil {
			s.afterRecv(idx)
		}
		return nil, io.EOF
	}
	s.next++
	res := s.recv[idx]
	if s.afterRecv != nil {
		s.afterRecv(idx)
	}
	return res.chunk, res.err
}

func (s *barrierLegacySearchStream) Close() error                                  { return nil }
func (s *barrierLegacySearchStream) Interrupt() (*internalpb.SearchResults, error) { return nil, nil }

// legacyOldWorkerSplitSearch simulates an older QueryNode/StreamingNode running
// pre-fix SplitSearchResult: single-chunk results keep SearchReadUsage, while
// multi-chunk splits drop SearchReadUsage on chunk 0.
func legacyOldWorkerSplitSearch(t *testing.T, result *internalpb.SearchResults, chunkBytes int) []*internalpb.SearchResults {
	t.Helper()
	chunks, err := splitSearchChunksDQLTest(proto.CloneOf(result), chunkBytes)
	require.NoError(t, err)
	if len(chunks) > 1 {
		chunks[0].SearchReadUsage = nil
	}
	return chunks
}

func TestSearchRollingUpgradeMissingReadUsageFallback(t *testing.T) {
	schema := readUsageTestSchema()

	t.Run("plain_search_mixed_old_multi_chunk_falls_back_once_to_unary", func(t *testing.T) {
		params := paramtable.Get()
		oldChunk := params.ProxyCfg.ReduceStreamChunkBytes.GetValue()
		require.NoError(t, params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, "1"))
		t.Cleanup(func() { require.NoError(t, params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, oldChunk)) })

		ctx, meter := querymeter.WithSearchUsage(t.Context())
		// Worker 0 (new) has 1 hit (single-chunk, keeps usage); Worker 1 (old) has 2 hits (multi-chunk, drops usage).
		newWorker := newFinalSearchChunk([]int64{1}, []float32{0.95}, "ch0")
		newWorker.ResultData.TopK, newWorker.TopK, newWorker.NumQueries = 3, 3, 1
		newWorker.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 70, ValidityBits: map[int64]uint64{101: 3}}

		oldWorker := newFinalSearchChunk([]int64{2, 3}, []float32{0.85, 0.75}, "ch1")
		oldWorker.ResultData.TopK, oldWorker.TopK, oldWorker.NumQueries = 3, 3, 1
		oldWorker.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 130, ValidityBits: map[int64]uint64{101: 6}}

		var streamCalls, unaryCalls int
		legacy := &fakeLegacyQueryClient{maxRetries: 3}
		legacy.search = func(_ int) (*queryclient.LegacySearchResult, error) {
			if legacy.lastSearchRequest.AllowStreaming {
				streamCalls++
				chunksNew, err := splitSearchChunksDQLTest(proto.CloneOf(newWorker), 1)
				require.NoError(t, err)
				chunksOld := legacyOldWorkerSplitSearch(t, oldWorker, 1)
				require.Greater(t, len(chunksOld), 1)
				require.Nil(t, chunksOld[0].GetSearchReadUsage())

				wNew, wOld := &fakeLegacySearchStream{}, &fakeLegacySearchStream{}
				for _, c := range chunksNew {
					wNew.recv = append(wNew.recv, fakeLegacySearchRecv{chunk: c})
				}
				for _, c := range chunksOld {
					wOld.recv = append(wOld.recv, fakeLegacySearchRecv{chunk: c})
				}
				finalStream, err := searchreducestream.NewReduceStream(legacy.lastSearchRequest.Req, []searchreducestream.ReduceStream{wNew, wOld}, 1)
				require.NoError(t, err)
				return &queryclient.LegacySearchResult{Stream: finalStream}, nil
			}
			unaryCalls++
			return &queryclient.LegacySearchResult{
				Results: []*internalpb.SearchResults{proto.CloneOf(newWorker), proto.CloneOf(oldWorker)},
			}, nil
		}

		task := newQueryViewSearchTask(t, legacy, 3)
		task.ctx = ctx
		task.node = &namespaceRequeryMockNode{}
		task.schema = mustNewSchemaInfo(schema)
		task.queryInfos = []*planpb.QueryInfo{{Topk: 3, MetricType: "IP"}}
		task.CollectSearchReadUsage = true

		require.NoError(t, task.Execute(ctx))
		require.Equal(t, 1, streamCalls)
		require.Equal(t, 1, unaryCalls)
		require.Nil(t, task.reducedResult)
		require.Nil(t, task.reducedReadUsage)

		require.NoError(t, task.PostExecute(ctx))
		// 70 + 130 + ceil(9/8)=2 = 202 bytes, counted strictly once.
		bytes, err := meter.Bytes(0)
		require.NoError(t, err)
		require.EqualValues(t, 202, bytes.Queried)
		require.Equal(t, []int64{1, 2, 3}, task.result.GetResults().GetIds().GetIntId().GetData())
	})

	t.Run("hybrid_search_and_group_by_order_by_fallback_preserves_original_offset", func(t *testing.T) {
		params := paramtable.Get()
		oldChunk := params.ProxyCfg.ReduceStreamChunkBytes.GetValue()
		require.NoError(t, params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, "1"))
		t.Cleanup(func() { require.NoError(t, params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, oldChunk)) })

		ctx, meter := querymeter.WithSearchUsage(t.Context())
		s0 := newFinalSearchChunk([]int64{1, 2}, []float32{0.9, 0.8}, "ch0")
		s0.ResultData.TopK, s0.TopK, s0.NumQueries = 2, 2, 1
		s0.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 90}
		s1 := newFinalSearchChunk([]int64{3, 4}, []float32{0.85, 0.75}, "ch0")
		s1.ResultData.TopK, s1.TopK, s1.NumQueries = 2, 2, 1
		s1.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 110}

		var streamCalls, unaryCalls int
		legacy := &fakeLegacyQueryClient{maxRetries: 3}
		legacy.search = func(_ int) (*queryclient.LegacySearchResult, error) {
			if legacy.lastSearchRequest.AllowStreaming {
				streamCalls++
				// Sub 0 uses new worker; Sub 1 uses old worker (multi-chunk drops usage).
				cNew, err := splitSearchChunksDQLTest(proto.CloneOf(s0), 1)
				require.NoError(t, err)
				cOld := legacyOldWorkerSplitSearch(t, s1, 1)
				w0, w1 := &fakeLegacySearchStream{}, &fakeLegacySearchStream{}
				for _, c := range cNew {
					w0.recv = append(w0.recv, fakeLegacySearchRecv{chunk: c})
				}
				for _, c := range cOld {
					w1.recv = append(w1.recv, fakeLegacySearchRecv{chunk: c})
				}
				subReq := &internalpb.SearchRequest{Nq: 1, Topk: 2, MetricType: "IP", CollectSearchReadUsage: true}
				st0, err := searchreducestream.NewReduceStream(subReq, []searchreducestream.ReduceStream{w0}, 1)
				require.NoError(t, err)
				st1, err := searchreducestream.NewReduceStream(subReq, []searchreducestream.ReduceStream{w1}, 1)
				require.NoError(t, err)
				return &queryclient.LegacySearchResult{SubStreams: []searchreducestream.ReduceStream{st0, st1}}, nil
			}
			unaryCalls++
			// Unary fallback must receive the original Offset (not the streaming Offset=0 clone).
			require.EqualValues(t, 1, legacy.lastSearchRequest.Req.GetOffset())
			return &queryclient.LegacySearchResult{
				Results: []*internalpb.SearchResults{{
					Status:          merr.Success(),
					IsAdvanced:      true,
					NumQueries:      1,
					SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 200},
					SubResults: []*internalpb.SubSearchResults{
						{ReqIndex: 0, MetricType: "IP", NumQueries: 1, TopK: 2, ResultData: proto.CloneOf(s0.ResultData)},
						{ReqIndex: 1, MetricType: "IP", NumQueries: 1, TopK: 2, ResultData: proto.CloneOf(s1.ResultData)},
					},
				}},
			}, nil
		}

		task := newQueryViewSearchTask(t, legacy, 2)
		task.ctx = ctx
		task.node = &namespaceRequeryMockNode{}
		task.schema = mustNewSchemaInfo(schema)
		task.Offset = 1
		task.GroupByFieldId = 102
		task.GroupByFieldIds = []int64{102}
		task.orderByFields = []OrderByField{{FieldID: 101}}
		task.IsAdvanced = true
		task.rerankMeta = &legacyRerankMeta{}
		task.rankParams = &rankParams{limit: 2, offset: 0}
		qi := &planpb.QueryInfo{Topk: 2, MetricType: "IP"}
		task.queryInfos = []*planpb.QueryInfo{qi, qi}
		task.SubReqs = []*internalpb.SubSearchRequest{
			{Nq: 1, Topk: 2, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
			{Nq: 1, Topk: 2, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
		}
		task.CollectSearchReadUsage = true

		require.NoError(t, task.Execute(ctx))
		require.Equal(t, 1, streamCalls)
		require.Equal(t, 1, unaryCalls)
		require.Nil(t, task.reducedSubResults)
		require.Nil(t, task.reducedReadUsage)

		require.NoError(t, task.PostExecute(ctx))
		bytes, err := meter.Bytes(0)
		require.NoError(t, err)
		require.EqualValues(t, 200, bytes.Queried)
	})

	t.Run("two_stage_search_old_multi_chunk_falls_back_once_with_filter_and_ann_usage", func(t *testing.T) {
		params := paramtable.Get()
		oldChunk := params.ProxyCfg.ReduceStreamChunkBytes.GetValue()
		require.NoError(t, params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, "1"))
		t.Cleanup(func() { require.NoError(t, params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, oldChunk)) })

		ctx, meter := querymeter.WithSearchUsage(t.Context())
		// Filter-only round contributes 25 bytes; ANN round on old worker contributes 100 bytes.
		annRes := newFinalSearchChunk([]int64{1, 2}, []float32{0.9, 0.8}, "ch0")
		annRes.ResultData.TopK, annRes.TopK, annRes.NumQueries = 2, 2, 1
		annRes.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 100}
		filterUsage := &internalpb.QueryReadUsage{DataBytes: 25}

		var streamCalls, unaryCalls int
		legacy := &fakeLegacyQueryClient{maxRetries: 3}
		legacy.search = func(_ int) (*queryclient.LegacySearchResult, error) {
			if legacy.lastSearchRequest.AllowStreaming {
				streamCalls++
				// Old worker drops SearchReadUsage on multi-chunk ANN split; two-stage mergeReadUsage fails with ErrMissingReadUsage.
				oldChunks := legacyOldWorkerSplitSearch(t, annRes, 1)
				require.Nil(t, oldChunks[0].GetSearchReadUsage())
				_, mergeErr := querymeter.CollectSearchUsage([]*internalpb.SearchResults{oldChunks[0], {SearchReadUsage: filterUsage}})
				require.True(t, querymeter.IsMissingReadUsage(mergeErr))
				return &queryclient.LegacySearchResult{
					Stream: &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{err: mergeErr}}},
				}, nil
			}
			unaryCalls++
			combined := proto.CloneOf(annRes)
			usage, err := querymeter.CollectSearchUsage([]*internalpb.SearchResults{annRes, {SearchReadUsage: filterUsage}})
			require.NoError(t, err)
			combined.SearchReadUsage = usage
			return &queryclient.LegacySearchResult{Results: []*internalpb.SearchResults{combined}}, nil
		}

		task := newQueryViewSearchTask(t, legacy, 2)
		task.ctx = ctx
		task.node = &namespaceRequeryMockNode{}
		task.schema = mustNewSchemaInfo(schema)
		task.queryInfos = []*planpb.QueryInfo{{Topk: 2, MetricType: "IP"}}
		task.CollectSearchReadUsage = true

		require.NoError(t, task.Execute(ctx))
		require.Equal(t, 1, streamCalls)
		require.Equal(t, 1, unaryCalls)
		require.NoError(t, task.PostExecute(ctx))
		bytes, err := meter.Bytes(0)
		require.NoError(t, err)
		require.EqualValues(t, 125, bytes.Queried)
		require.Equal(t, []int64{1, 2}, task.result.GetResults().GetIds().GetIntId().GetData())
	})

	t.Run("unrelated_service_internal_does_not_trigger_unary_fallback", func(t *testing.T) {
		ctx, meter := querymeter.WithSearchUsage(t.Context())
		var streamCalls, unaryCalls int
		legacy := &fakeLegacyQueryClient{maxRetries: 2}
		legacy.search = func(_ int) (*queryclient.LegacySearchResult, error) {
			if legacy.lastSearchRequest.AllowStreaming {
				streamCalls++
				return &queryclient.LegacySearchResult{
					Stream: &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{err: merr.WrapErrServiceInternalMsg("unrelated stream bug")}}},
				}, nil
			}
			unaryCalls++
			return nil, merr.WrapErrServiceInternalMsg("should not fall back")
		}
		task := newQueryViewSearchTask(t, legacy, 2)
		task.ctx = ctx
		task.node = &namespaceRequeryMockNode{}
		task.CollectSearchReadUsage = true

		err := task.Execute(ctx)
		require.Error(t, err)
		require.False(t, querymeter.IsMissingReadUsage(err))
		require.Equal(t, 1, streamCalls)
		require.Equal(t, 0, unaryCalls)
		bytes, bErr := meter.Bytes(0)
		require.NoError(t, bErr)
		require.Zero(t, bytes.Queried)
	})

	t.Run("pre_metering_worker_unary_also_missing_fails_closed", func(t *testing.T) {
		ctx, meter := querymeter.WithSearchUsage(t.Context())
		var streamCalls, unaryCalls int
		legacy := &fakeLegacyQueryClient{maxRetries: 3}
		legacy.search = func(_ int) (*queryclient.LegacySearchResult, error) {
			if legacy.lastSearchRequest.AllowStreaming {
				streamCalls++
				return &queryclient.LegacySearchResult{
					Stream: &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{err: querymeter.WrapErrMissingReadUsage()}}},
				}, nil
			}
			unaryCalls++
			// Simulate pre-#55986 worker: unary also fails with ErrMissingReadUsage.
			return nil, querymeter.WrapErrMissingReadUsage()
		}

		task := newQueryViewSearchTask(t, legacy, 2)
		task.ctx = ctx
		task.node = &namespaceRequeryMockNode{}
		task.CollectSearchReadUsage = true

		err := task.Execute(ctx)
		require.Error(t, err)
		require.True(t, querymeter.IsMissingReadUsage(err))
		require.Equal(t, 1, streamCalls)
		require.Equal(t, 1, unaryCalls)
		bytes, bErr := meter.Bytes(0)
		require.NoError(t, bErr)
		require.Zero(t, bytes.Queried)
	})

	t.Run("fallback_ctx_cancel_reports_zero", func(t *testing.T) {
		baseCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctx, meter := querymeter.WithSearchUsage(baseCtx)
		streamCalls, unaryCalls := 0, 0
		legacy := &fakeLegacyQueryClient{maxRetries: 3}
		legacy.search = func(_ int) (*queryclient.LegacySearchResult, error) {
			if legacy.lastSearchRequest.AllowStreaming {
				streamCalls++
				return &queryclient.LegacySearchResult{
					Stream: &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{err: querymeter.WrapErrMissingReadUsage()}}},
				}, nil
			}
			unaryCalls++
			cancel()
			return nil, merr.WrapErrServiceUnavailable("transport error during cancel")
		}

		task := newQueryViewSearchTask(t, legacy, 2)
		task.ctx = ctx
		task.node = &namespaceRequeryMockNode{}
		task.CollectSearchReadUsage = true

		err := task.Execute(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, streamCalls)
		require.Equal(t, 1, unaryCalls)
		bytes, bErr := meter.Bytes(0)
		require.NoError(t, bErr)
		require.Zero(t, bytes.Queried)
	})
}

type requeryReadUsageMockNode struct {
	namespaceRequeryMockNode
	executeQuery func(ctx context.Context, qt taskmodel.Task, sp trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error)
}

func (n *requeryReadUsageMockNode) ExecuteQuery(ctx context.Context, qt taskmodel.Task, sp trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
	return n.executeQuery(ctx, qt, sp)
}

func TestSearchStreamingWithRequeryAccumulatesUsage(t *testing.T) {
	schema := readUsageTestSchema()
	ctx, meter := querymeter.WithSearchUsage(t.Context())

	c0 := newFinalSearchChunk([]int64{1, 2}, []float32{0.9, 0.8}, "ch0")
	c0.ResultData.TopK = 2
	c0.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 120, ValidityBits: map[int64]uint64{101: 3}}

	legacy := &fakeLegacyQueryClient{
		searchResult: &queryclient.LegacySearchResult{
			Plans:  []queryclient.ShardPlan{{}},
			Stream: &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: c0}}},
		},
	}

	requeryCalled := false
	mockNode := &requeryReadUsageMockNode{
		executeQuery: func(qCtx context.Context, qt taskmodel.Task, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
			requeryCalled = true
			qTask := qt.(*QueryTask)
			require.NotNil(t, qTask.queryViewPlans, "requery must retain search plans and stay on batch")
			// Simulate Proxy.query adding requery read usage to the shared SearchUsage meter.
			m := querymeter.SearchUsageFromContext(qCtx)
			require.NotNil(t, m)
			require.NoError(t, m.AddRead(&internalpb.QueryReadUsage{DataBytes: 80, ValidityBits: map[int64]uint64{101: 6}}))
			return &milvuspb.QueryResults{
				Status: merr.Success(),
				FieldsData: []*schemapb.FieldData{
					makeTestInt64Field(100, "pk", []int64{1, 2}),
					makeTestInt64Field(101, "val", []int64{10, 20}),
				},
			}, segcore.StorageCost{}, nil
		},
	}

	task := newQueryViewSearchTask(t, legacy, 2)
	task.ctx = ctx
	task.node = mockNode
	task.schema = mustNewSchemaInfo(schema)
	task.CollectSearchReadUsage = true
	task.needRequery = true
	task.translatedOutputFields = []string{"val"}
	task.userOutputFields = []string{"val"}
	task.IsIterator = false
	task.isIterator = false

	require.NoError(t, task.Execute(ctx))
	require.True(t, legacy.lastSearchRequest.AllowStreaming)
	require.NoError(t, task.PostExecute(ctx))
	require.True(t, requeryCalled)

	// Combined: 120 + 80 data bytes + ceil((3+6)/8)=2 validity bytes = 202 queried bytes.
	bytes, err := meter.Bytes(0)
	require.NoError(t, err)
	require.EqualValues(t, 202, bytes.Queried)
}

func TestMeteredStreamConsumersReuseAndAccumulateReadUsage(t *testing.T) {
	c0 := newFinalSearchChunk([]int64{1}, []float32{0.9}, "ch0")
	c0.ResultData.TopK = 1
	c0.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 32, ValidityBits: map[int64]uint64{101: 5}}

	t.Run("plain_search_reuses_chunk0_usage", func(t *testing.T) {
		task := &SearchTask{
			SearchRequest: &internalpb.SearchRequest{
				Nq: 1, Topk: 1, MetricType: "IP", CollectSearchReadUsage: true,
			},
		}
		_, _, usage, err := task.consumeSearchResultStream(
			&fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: c0}}},
			task.SearchRequest,
			newSearchScoreInfo("IP", false),
			func(*internalpb.SearchResults) {},
		)
		require.NoError(t, err)
		require.Same(t, c0.SearchReadUsage, usage)

		// Missing usage on Chunk 0 and immediate EOF fail closed.
		missing := newFinalSearchChunk([]int64{1}, []float32{0.9}, "ch0")
		missing.ResultData.TopK = 1
		_, _, usage, err = task.consumeSearchResultStream(
			&fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: missing}}},
			task.SearchRequest,
			newSearchScoreInfo("IP", false),
			func(*internalpb.SearchResults) {},
		)
		require.True(t, querymeter.IsMissingReadUsage(err))
		require.Nil(t, usage)

		_, _, usage, err = task.consumeSearchResultStream(
			&fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{err: io.EOF}}},
			task.SearchRequest,
			newSearchScoreInfo("IP", false),
			func(*internalpb.SearchResults) {},
		)
		require.True(t, querymeter.IsMissingReadUsage(err))
		require.Nil(t, usage)
	})

	t.Run("hybrid_search_accumulates_and_closes_on_error", func(t *testing.T) {
		c1 := newFinalSearchChunk([]int64{2}, []float32{0.8}, "ch0")
		c1.ResultData.TopK = 1
		c1.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 18, ValidityBits: map[int64]uint64{101: 4, 102: 3}}

		task := &SearchTask{
			SearchRequest: &internalpb.SearchRequest{
				IsAdvanced: true, Nq: 1, Topk: 1, CollectSearchReadUsage: true,
				SubReqs: []*internalpb.SubSearchRequest{
					{Nq: 1, Topk: 1, MetricType: "IP"},
					{Nq: 1, Topk: 1, MetricType: "IP"},
				},
			},
		}
		s0 := &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: c0}}}
		s1 := &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: c1}}}
		_, _, usage, err := task.consumeHybridResultStreams(
			[]searchreducestream.ReduceStream{s0, s1},
			func(*internalpb.SearchResults) {},
		)
		require.NoError(t, err)
		require.EqualValues(t, 50, usage.GetDataBytes())
		require.Equal(t, map[int64]uint64{101: 9, 102: 3}, usage.GetValidityBits())
		require.Equal(t, 1, s0.closeCalls)
		require.Equal(t, 1, s1.closeCalls)

		// Validation error on mismatched stream count closes every opened stream once and returns nil usage.
		sOnly := &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: c0}}}
		_, _, usage, err = task.consumeHybridResultStreams(
			[]searchreducestream.ReduceStream{sOnly},
			func(*internalpb.SearchResults) {},
		)
		require.Error(t, err)
		require.Nil(t, usage)
		require.Equal(t, 1, sOnly.closeCalls, "opened hybrid sub-stream must be closed once")

		// Close error after successful receive returns nil usage.
		sClose0 := &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: c0}}, closeErr: merr.WrapErrServiceInternalMsg("close failed")}
		sClose1 := &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{chunk: c1}}}
		_, _, usage, err = task.consumeHybridResultStreams(
			[]searchreducestream.ReduceStream{sClose0, sClose1},
			func(*internalpb.SearchResults) {},
		)
		require.ErrorContains(t, err, "close failed")
		require.Nil(t, usage)
		require.Equal(t, 1, sClose0.closeCalls)
		require.Equal(t, 1, sClose1.closeCalls)
	})

	t.Run("query_stream_reuses_chunk0_usage", func(t *testing.T) {
		for _, aggOrder := range []bool{false, true} {
			usage := &internalpb.QueryReadUsage{DataBytes: 64, ValidityBits: map[int64]uint64{101: 7}}
			q0 := newFinalQueryChunk([]int64{1}, 10)
			q0.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 10, QueryReadUsage: usage}
			q1 := newFinalQueryChunk([]int64{2}, 20)
			q1.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 5}
			task := newQueryViewQueryTask(t, nil, typeutil.Unlimited)
			task.CollectQueryReadUsage = true
			if aggOrder {
				task.aggregateOrder = &groupedAggregateOrder{}
			}
			out, err := task.receiveQueryResults(&fakeLegacyQueryStream{recv: []fakeLegacyQueryRecv{{chunk: q0}, {chunk: q1}}})
			require.NoError(t, err)
			require.Len(t, out, 1)
			require.Same(t, usage, out[0].GetCostAggregation().GetQueryReadUsage())
		}
	})
}

type benchSingleQueryStream struct {
	chunk *internalpb.RetrieveResults
	sent  bool
}

func (s *benchSingleQueryStream) Recv() (*internalpb.RetrieveResults, error) {
	if s.sent {
		return nil, io.EOF
	}
	s.sent = true
	return s.chunk, nil
}

func (s *benchSingleQueryStream) Close() error { return nil }

func (s *benchSingleQueryStream) Interrupt() (*internalpb.RetrieveResults, error) {
	return nil, io.EOF
}

type benchSingleSearchStream struct {
	chunk *internalpb.SearchResults
	sent  bool
}

func (s *benchSingleSearchStream) Recv() (*internalpb.SearchResults, error) {
	if s.sent {
		return nil, io.EOF
	}
	s.sent = true
	return s.chunk, nil
}

func (s *benchSingleSearchStream) Close() error { return nil }

func (s *benchSingleSearchStream) Interrupt() (*internalpb.SearchResults, error) {
	return nil, io.EOF
}

func makeBenchReadUsage(numFields int) *internalpb.QueryReadUsage {
	bits := make(map[int64]uint64, numFields)
	for i := range numFields {
		bits[int64(101+i)] = uint64(64 + i*8)
	}
	return &internalpb.QueryReadUsage{
		DataBytes:    4096,
		ValidityBits: bits,
	}
}

func BenchmarkMeteredStreamConsumeReadUsage(b *testing.B) {
	paramtable.Init()
	const nullableFields = 16

	b.Run("query_consume", func(b *testing.B) {
		usage := makeBenchReadUsage(nullableFields)
		chunk := newFinalQueryChunk([]int64{1}, 10)
		chunk.CostAggregation = &internalpb.CostAggregation{
			TotalRelatedDataSize: 128,
			QueryReadUsage:       usage,
		}
		task := &QueryTask{
			RetrieveRequest: &internalpb.RetrieveRequest{
				Limit:                 1,
				CollectQueryReadUsage: true,
			},
			preAllocFactor: 1,
		}
		stream := benchSingleQueryStream{chunk: chunk}

		b.ReportAllocs()
		b.ResetTimer()
		var last *internalpb.RetrieveResults
		for range b.N {
			stream.sent = false
			res, err := task.consumeQueryResultStream(&stream)
			if err != nil {
				b.Fatal(err)
			}
			last = res
		}
		b.StopTimer()
		require.EqualValues(b, 4096, last.GetCostAggregation().GetQueryReadUsage().GetDataBytes())
		require.Len(b, last.GetCostAggregation().GetQueryReadUsage().GetValidityBits(), nullableFields)
	})

	b.Run("query_aggregate_order", func(b *testing.B) {
		usage := makeBenchReadUsage(nullableFields)
		origCost := &internalpb.CostAggregation{
			TotalRelatedDataSize: 128,
			QueryReadUsage:       usage,
		}
		chunk := newFinalQueryChunk([]int64{1}, 10)
		chunk.CostAggregation = origCost
		task := &QueryTask{
			RetrieveRequest: &internalpb.RetrieveRequest{
				Limit:                 typeutil.Unlimited,
				CollectQueryReadUsage: true,
			},
			aggregateOrder: &groupedAggregateOrder{},
			preAllocFactor: 1,
		}
		stream := benchSingleQueryStream{chunk: chunk}

		b.ReportAllocs()
		b.ResetTimer()
		var last []*internalpb.RetrieveResults
		for range b.N {
			stream.sent = false
			chunk.CostAggregation = origCost
			res, err := task.receiveQueryResults(&stream)
			if err != nil {
				b.Fatal(err)
			}
			last = res
		}
		b.StopTimer()
		require.Len(b, last, 1)
		require.EqualValues(b, 4096, last[0].GetCostAggregation().GetQueryReadUsage().GetDataBytes())
		require.Len(b, last[0].GetCostAggregation().GetQueryReadUsage().GetValidityBits(), nullableFields)
	})

	b.Run("plain_search", func(b *testing.B) {
		usage := makeBenchReadUsage(nullableFields)
		chunk := newFinalSearchChunk([]int64{1}, []float32{0.9}, "ch0")
		chunk.ResultData.TopK = 1
		chunk.SearchReadUsage = usage
		req := &internalpb.SearchRequest{
			Nq:                     1,
			Topk:                   1,
			MetricType:             "IP",
			CollectSearchReadUsage: true,
		}
		task := &SearchTask{SearchRequest: req, preAllocFactor: 1}
		scoreInfo := newSearchScoreInfo("IP", false)
		noop := func(*internalpb.SearchResults) {}
		stream := benchSingleSearchStream{chunk: chunk}

		b.ReportAllocs()
		b.ResetTimer()
		var lastUsage *internalpb.QueryReadUsage
		for range b.N {
			stream.sent = false
			_, _, gotUsage, err := task.consumeSearchResultStream(&stream, req, scoreInfo, noop)
			if err != nil {
				b.Fatal(err)
			}
			lastUsage = gotUsage
		}
		b.StopTimer()
		require.EqualValues(b, 4096, lastUsage.GetDataBytes())
		require.Len(b, lastUsage.GetValidityBits(), nullableFields)
	})

	b.Run("hybrid_search_8sub", func(b *testing.B) {
		const numSub = 8
		subReqs := make([]*internalpb.SubSearchRequest, numSub)
		rawStreams := make([]benchSingleSearchStream, numSub)
		streams := make([]searchreducestream.ReduceStream, numSub)
		for i := range numSub {
			subReqs[i] = &internalpb.SubSearchRequest{Nq: 1, Topk: 1, MetricType: "IP"}
			chunk := newFinalSearchChunk([]int64{int64(i + 1)}, []float32{0.9}, "ch0")
			chunk.ResultData.TopK = 1
			chunk.SearchReadUsage = makeBenchReadUsage(nullableFields)
			rawStreams[i] = benchSingleSearchStream{chunk: chunk}
			streams[i] = &rawStreams[i]
		}
		task := &SearchTask{
			SearchRequest: &internalpb.SearchRequest{
				IsAdvanced:             true,
				Nq:                     1,
				Topk:                   1,
				CollectSearchReadUsage: true,
				SubReqs:                subReqs,
			},
			preAllocFactor: 1,
		}
		noop := func(*internalpb.SearchResults) {}

		b.ReportAllocs()
		b.ResetTimer()
		var lastUsage *internalpb.QueryReadUsage
		for range b.N {
			for i := range rawStreams {
				rawStreams[i].sent = false
			}
			_, _, gotUsage, err := task.consumeHybridResultStreams(streams, noop)
			if err != nil {
				b.Fatal(err)
			}
			lastUsage = gotUsage
		}
		b.StopTimer()
		require.EqualValues(b, 4096*numSub, lastUsage.GetDataBytes())
		require.Len(b, lastUsage.GetValidityBits(), nullableFields)
	})
}
