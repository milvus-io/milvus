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

package queryclient

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func searchCollection(t *testing.T, version int32) *CollectionMetadata {
	t.Helper()
	meta := testCollection(t, version)
	schema := meta.Schema.CollectionSchema
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		Name: "vec", FieldID: 102, DataType: schemapb.DataType_FloatVector, Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}},
	})
	var err error
	meta.Schema, err = schemautil.NewSchemaInfo(schema)
	require.NoError(t, err)
	return meta
}

func booksSearch(t *testing.T) *SearchRequest {
	t.Helper()
	ph, err := proto.Marshal(funcutil.Float32VectorsToPlaceholderGroup([][]float32{{.1, .2}}))
	require.NoError(t, err)
	return &SearchRequest{
		ReadRequest: ReadRequest{DBName: "db", CollectionName: "books"},
		SubSearchRequest: SubSearchRequest{
			Filter: Filter{Expr: "id > 0"}, AnnsField: "vec", PlaceholderGroup: ph, MetricType: "IP",
			TopK: 2, Params: []byte("{}"), RoundDecimal: -1,
		},
	}
}

func searchRows(rows ...*internalpb.SearchResults) *searchScanResult {
	return &searchScanResult{Results: rows, Plans: []frame.ShardPlan{}}
}

func scanSearch(t *testing.T, scan func(*searchScanRequest) (*searchScanResult, error)) {
	t.Helper()
	patch := mockey.Mock((*shardScanner).scanSearch).To(func(_ context.Context, r *searchScanRequest) (*searchScanResult, error) { return scan(r) }).Build()
	t.Cleanup(func() { patch.UnPatch() })
}

func TestStandaloneSearchOnView(t *testing.T) {
	enableQueryStream(t, false)
	setupTestReplicaRouting(t)
	meta := searchCollection(t, 12)
	host := &testReadHost{}
	lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(meta, nil).Build()
	defer lookup.UnPatch()
	shard := qviews.ShardID{VChannel: meta.VChannels[0], ReplicaID: 1}
	planner := &fakeQueryPlanClient{plan: newTestSearchQueryPlan(shard, &viewpb.QueryPlanMVCC{GrowingTimetick: 110, TransformingTimetick: 105})}
	row := newTestSearchChunk(3, []int64{4, 5, 6}, []float32{.987, .876, .765})
	row.ResultData.FieldsData = []*schemapb.FieldData{shardTestField(101, 9, 8, 7)}
	row.ScannedTotalBytes = 55
	row.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 81}
	service := &fakeViewQueryServiceClient{searchResponse: &viewpb.SearchOnViewResponse{LegacyResults: row}}
	client := NewViewQueryClient(ViewQueryClientConfig{MetadataProvider: host}, planner, service, &scanResolver{vchannels: meta.VChannels})
	defer client.Close()
	req := booksSearch(t)
	req.Offset, req.RoundDecimal = 1, 2
	req.OutputFields = []string{"tenant", "id"}
	req.TraceEnabled = true
	req.CollectFeatureBits = true
	req.TemplateValues = map[string]*schemapb.TemplateValue{common.ExprUseJSONStatsKey: {Val: &schemapb.TemplateValue_BoolVal{BoolVal: true}}}
	req.IgnoreGrowing = true
	req.MessageID = func() int64 { return 42 }
	var traced []dag.NodeID
	req.Observer.OnTrace = func(_ context.Context, name string, ids []dag.NodeID, values []any) {
		assert.Equal(t, "search", name)
		assert.Len(t, values, len(ids))
		traced = ids
	}
	req.Observer.OnCompiled = func(b *frame.ReadBinding, r *internalpb.SearchRequest, info []*planpb.QueryInfo) {
		assert.True(t, r.IgnoreGrowing)
		assert.EqualValues(t, 42, r.Base.MsgID)
		assert.EqualValues(t, 3, info[0].Topk)
		assert.Same(t, meta.Schema.CollectionSchema, b.ReadSchema)
		var plan planpb.PlanNode
		assert.NoError(t, proto.Unmarshal(r.SerializedExprPlan, &plan))
		assert.True(t, plan.GetPlanOptions().GetCollectFeatureBits())
		assert.True(t, plan.GetPlanOptions().GetExprUseJsonStats())
	}
	explanation, err := client.ExplainSearch(t.Context(), req)
	require.NoError(t, err)
	require.NotNil(t, explanation)
	require.Zero(t, service.searchCalls)
	response, err := client.Search(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 1, service.searchCalls)
	require.EqualValues(t, 55, response.ScanCost.ScannedTotalBytes)
	require.EqualValues(t, 81, response.RelatedDataSize)
	require.Len(t, response.Plans, 1)
	require.Equal(t, []int64{5, 6}, response.Result.Results.Ids.GetIntId().Data)
	require.Equal(t, []float32{.88, .76}, response.Result.Results.Scores)
	require.Equal(t, []int64{8, 7}, queryField(response.Result.Results.FieldsData, "tenant").GetScalars().GetLongData().GetData())
	require.Equal(t, []dag.NodeID{"search_reduce", "end"}, traced)
	require.EqualValues(t, 0, req.NQ)
}

func TestStandaloneSearchStreamIterator(t *testing.T) {
	enableQueryStream(t, true)
	c := booksClient(t, searchCollection(t, 8), nil)
	req := booksSearch(t)
	req.Iterator = &IteratorSpec{SearchV2: &planpb.SearchIteratorV2Info{BatchSize: 2}}
	req.Time.BeginTs = 123456789
	req.RoundDecimal = 1
	first := true
	scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
		assert.True(t, r.AllowStreaming)
		assert.EqualValues(t, 123456789, r.BarrierMVCC)
		assert.Equal(t, r.BarrierMVCC, r.Req.MvccTimestamp)
		assert.True(t, r.Req.IsIterator)
		if !first {
			var plan planpb.PlanNode
			assert.NoError(t, proto.Unmarshal(r.Req.SerializedExprPlan, &plan))
			cursor := plan.GetVectorAnns().GetQueryInfo().GetSearchIteratorV2Info()
			assert.Equal(t, float32(.813), cursor.GetLastBound())
			assert.Equal(t, int32(schemapb.DataType_Int64), cursor.GetPrimaryKeyType())
			assert.Equal(t, []byte{0, 0, 0, 0, 0, 0, 0, 1}, cursor.GetLastPrimaryKey())
			return searchRows(), nil
		}
		first = false
		return &searchScanResult{Stream: &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: newTestSearchChunk(2, []int64{1}, []float32{.813})}}}}, nil
	})
	out, err := c.Search(t.Context(), req)
	require.NoError(t, err)
	require.EqualValues(t, 123456789, out.Result.SessionTs)
	iter := out.Result.GetResults().GetSearchIteratorV2Results()
	require.NotNil(t, iter)
	require.Equal(t, float32(.813), iter.LastBound)
	require.Equal(t, "c1:xSBQPwEFAAAAAAAAAAE", iter.Cursor)
	require.Equal(t, []float32{.8}, out.Result.Results.Scores)
	req.Time.GuaranteeTimestamp = out.Result.SessionTs
	req.Time.BeginTs = 0
	// Echo the SDK token and cursor. The cursor wins over a rounded bound.
	req.Iterator.SearchV2, err = unpackIterator([]*commonpb.KeyValuePair{
		{Key: SearchIterV2Key, Value: "true"},
		{Key: SearchIterBatchSizeKey, Value: "2"},
		{Key: SearchIterIdKey, Value: iter.Token},
		{Key: SearchIterLastBoundKey, Value: "0.8"},
		{Key: SearchIterCursorKey, Value: iter.Cursor},
	}, true, 0)
	require.NoError(t, err)
	out, err = c.Search(t.Context(), req)
	require.NoError(t, err)
	require.Zero(t, out.Result.SessionTs)
	require.Equal(t, []int64{0}, out.Result.Results.Topks)
	require.Equal(t, iter.LastBound, out.Result.Results.SearchIteratorV2Results.LastBound)
}

func TestStandaloneSearchHybrid(t *testing.T) {
	for _, count := range []int{1, 2} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			enableQueryStream(t, false)
			c := booksClient(t, searchCollection(t, 1), nil)
			req := booksSearch(t)
			for range count {
				req.SubRequests = append(req.SubRequests, req.SubSearchRequest)
			}
			req.Rerank = &RerankRequest{Strategy: "rrf", Params: []byte(`{"k":60}`)}
			scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
				assert.True(t, r.Req.IsAdvanced)
				assert.Len(t, r.Req.SubReqs, count)
				result := &internalpb.SearchResults{IsAdvanced: true, NumQueries: 1}
				for i, sub := range r.Req.SubReqs {
					data := newTestSearchChunk(2, []int64{2, 3 + int64(i)}, []float32{.9, .8})
					result.SubResults = append(result.SubResults, &internalpb.SubSearchResults{ReqIndex: int64(i), ResultData: data.ResultData, NumQueries: 1, TopK: sub.Topk, MetricType: "IP"})
				}
				return searchRows(result), nil
			})
			out, err := c.Search(t.Context(), req)
			require.NoError(t, err)
			require.EqualValues(t, 2, out.Result.Results.Ids.GetIntId().Data[0])
			require.Len(t, out.Result.Results.Scores, 2)
			require.Zero(t, req.SubRequests[0].NQ)
		})
	}
}

func TestStandaloneSearchRetainedUsage(t *testing.T) {
	enableQueryStream(t, true)
	params := paramtable.Get()
	key := params.CommonCfg.SearchRequeryPolicy.Key
	old := params.CommonCfg.SearchRequeryPolicy.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(key, old)) })
	require.NoError(t, params.Save(key, "always"))
	meta := searchCollection(t, 0)
	attempts := 0
	plans := []frame.ShardPlan{{ShardID: qviews.ShardID{VChannel: "books_55v0", ReplicaID: 1}}}
	c := booksClient(t, meta, func(r *queryScanRequest) (*queryScanResult, error) {
		assert.Equal(t, plans, r.Plans)
		assert.Same(t, meta.Schema.CollectionSchema, r.Schema)
		assert.False(t, r.AllowStreaming)
		assert.True(t, r.Req.CollectQueryReadUsage)
		if attempts == 1 {
			return nil, merr.WrapErrInconsistentRequery("retry after ANN")
		}
		rows := booksRows(1)
		rows.ScannedTotalBytes = 9
		rows.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 10}}
		return scanResult(rows), nil
	})
	scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
		attempts++
		assert.False(t, r.AllowStreaming)
		assert.True(t, r.Req.CollectSearchReadUsage)
		row := newTestSearchChunk(1, []int64{1}, []float32{.55})
		row.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 40}
		row.ScannedTotalBytes = 41
		return &searchScanResult{Results: []*internalpb.SearchResults{row}, Plans: plans}, nil
	})
	req := booksSearch(t)
	req.TopK = 1
	req.CollectReadUsage = true
	req.Wire.MeasureReturnedBytes = true
	ctx, usage := querymeter.WithSearchUsage(t.Context())
	out, err := c.Search(ctx, req)
	require.NoError(t, err)
	require.Equal(t, 2, attempts)
	require.EqualValues(t, 50, out.ScanCost.ScannedTotalBytes)
	require.EqualValues(t, 12, out.ReturnedBytes)
	bill, err := usage.Bytes(out.ReturnedBytes)
	require.NoError(t, err)
	require.EqualValues(t, 90, bill.Queried)
	require.EqualValues(t, 102, bill.Total())
	require.Same(t, meta.Schema.CollectionSchema, usage.ResultSchema())
}

func lookupVectors(valid []bool, values ...float32) *internalpb.RetrieveResults {
	rows := booksRows(1, 2, 3)
	rows.FieldsData[0] = &schemapb.FieldData{
		FieldName: "vec", FieldId: 102, Type: schemapb.DataType_FloatVector, ValidData: valid,
		Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: values}}}},
	}
	rows.FieldsData[1].FieldName = "id"
	rows.ScannedTotalBytes = 21
	return rows
}

func TestStandaloneSearchByPK(t *testing.T) {
	for _, tc := range []struct {
		name         string
		rows         *internalpb.RetrieveResults
		agg, allNull bool
		counts       []int64
	}{
		{"partial", lookupVectors([]bool{false, true, true}, 2, 20, 3, 30), false, false, []int64{1, 0, 1}},
		{"all null", lookupVectors([]bool{false, false, false}), false, true, []int64{0, 0, 0}},
		{"agg", lookupVectors([]bool{false, true, true}, 2, 20, 3, 30), true, false, []int64{1, 0, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			enableQueryStream(t, false)
			meta := searchCollection(t, 10)
			lookups, scans := 0, 0
			c := booksClient(t, meta, func(r *queryScanRequest) (*queryScanResult, error) {
				lookups++
				assert.ElementsMatch(t, []int64{common.TimeStampField, 100, 102}, r.Req.OutputFieldsId)
				return scanResult(tc.rows), nil
			})
			req := booksSearch(t)
			req.IDs = booksRows(3, 1, 2).Ids
			req.PlaceholderGroup = nil
			req.AllowOptimizedSearch = true
			attempts := 0
			req.Observer.OnReport = func(_ context.Context, report frame.ExecutionReport) {
				page := report.Response
				if tc.allNull {
					assert.Nil(t, page)
					return
				}
				attempts++
				assert.EqualValues(t, 2, page.Result.Results.NumQueries)
				if tc.agg {
					assert.Equal(t, []int64{0, 0}, page.Result.Results.Topks)
					assert.Equal(t, []int64{1, 1}, page.Result.Results.AggTopks)
				} else {
					assert.Equal(t, []int64{1, 1}, page.Result.Results.Topks)
				}
			}
			if tc.agg {
				req.SearchAgg = &commonpb.SearchAggregationSpec{Fields: []string{"tenant"}, Size: 2, SearchSize: 2, TopHits: &commonpb.TopHitsSpec{Size: 1}}
			}
			scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
				scans++
				assert.EqualValues(t, 2, r.Req.Nq)
				assert.Equal(t, scans == 1, r.Req.GetIsTopkReduce())
				ph := &commonpb.PlaceholderGroup{}
				assert.NoError(t, proto.Unmarshal(r.Req.PlaceholderGroup, ph))
				assert.True(t, proto.Equal(funcutil.Float32VectorsToPlaceholderGroup([][]float32{{3, 30}, {2, 20}}), ph))
				row := newTestSearchChunk(r.Req.Topk, []int64{11, 12}, []float32{.9, .8})
				row.NumQueries = 2
				row.ResultData.NumQueries = 2
				row.ResultData.Topks = []int64{1, 1}
				row.IsTopkReduce = true
				if tc.agg {
					row.ResultData.GroupByFieldValues = []*schemapb.FieldData{shardTestField(101, 91, 92)}
				}
				return searchRows(row), nil
			})
			out, err := c.Search(t.Context(), req)
			require.NoError(t, err)
			require.Equal(t, 1, lookups)
			require.Equal(t, min(scans, 1), attempts, "one compact winning ANN page per read")
			require.Equal(t, "search_by_pk", out.Report.PlanName)
			require.Equal(t, out.ScanCost, out.Report.ScanCost)
			require.EqualValues(t, 3, out.Result.Results.NumQueries)
			if tc.agg {
				require.Equal(t, 1, scans)
				require.Equal(t, tc.counts, out.Result.Results.AggTopks)
			} else {
				require.Equal(t, tc.counts, out.Result.Results.Topks)
				if tc.allNull {
					require.Zero(t, scans)
				} else {
					require.Equal(t, 2, scans)
				}
			}
			require.Nil(t, req.PlaceholderGroup)
			require.Equal(t, []int64{3, 1, 2}, req.IDs.GetIntId().Data)
		})
	}
}

func TestStandaloneSearchFallbackRecall(t *testing.T) {
	enableQueryStream(t, false)
	meta := searchCollection(t, 7)
	c := booksClient(t, meta, nil)
	c.cfg.AutoLoader = &testReadHost{}
	watch := mockey.Mock((*viewQueryClient).HasAvailableReplicas).Return(true, nil).Build()
	defer watch.UnPatch()
	req := booksSearch(t)
	req.AllowOptimizedSearch = true
	req.CollectReadUsage = true
	req.CollectFeatureBits, req.TraceEnabled = true, true
	var bindings []*frame.ReadBinding
	var optimized, ground []bool
	embed, attempts := 0, 0
	req.Admission = AdmissionFunc(func(ctx context.Context, run func(context.Context) error) error {
		attempts++
		return run(ctx)
	})
	var reports []frame.ExecutionReport
	req.Observer.OnReport = func(_ context.Context, r frame.ExecutionReport) { reports = append(reports, r) }
	req.Observer.OnCompiled = func(b *frame.ReadBinding, r *internalpb.SearchRequest, _ []*planpb.QueryInfo) {
		bindings = append(bindings, b)
		optimized = append(optimized, r.IsTopkReduce)
		ground = append(ground, r.IsRecallEvaluation)
	}
	patch := mockey.Mock(nodes.EmbeddingNode.Embed).To(func(n nodes.EmbeddingNode, _ context.Context, r *internalpb.SearchRequest) (dag.Result[*frame.PackedPlaceholder], error) {
		embed++
		return dag.Continue(&frame.PackedPlaceholder{Source: frame.PlaceholderFromEmbedding, CollectionID: r.CollectionID, SchemaVersion: r.SchemaVersion, Nq: 1, ValidNQ: 1, OrigNQ: 1, PlaceholderGroup: []byte("cached")}), nil
	}).Build()
	defer patch.UnPatch()
	scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
		assert.Equal(t, []byte("cached"), r.Req.PlaceholderGroup)
		var expr planpb.PlanNode
		assert.NoError(t, proto.Unmarshal(r.Req.SerializedExprPlan, &expr))
		assert.Equal(t, len(bindings) == 1, expr.GetPlanOptions().GetCollectFeatureBits())
		row := newTestSearchChunk(2, []int64{3, 4}, []float32{.9, .8})
		if r.Req.IsTopkReduce {
			row = newTestSearchChunk(2, []int64{4}, []float32{.9})
		}
		if r.Req.IsRecallEvaluation {
			row.ResultData.Ids = booksRows(3, 1).Ids
		}
		row.IsTopkReduce = true
		row.IsRecallEvaluation = true
		row.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 11}
		row.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 10 * int64(len(bindings))}
		row.ScannedTotalBytes = int64(len(bindings))
		row.FeatureBits = 1 << len(bindings)
		return searchRows(row), nil
	})
	ctx, usage := querymeter.WithSearchUsage(t.Context())
	out, err := c.Search(ctx, req)
	require.NoError(t, err)
	require.Equal(t, []bool{true, false, false}, optimized)
	require.Equal(t, []bool{false, false, true}, ground)
	require.Same(t, bindings[0], bindings[1])
	require.Same(t, bindings[0], bindings[2])
	require.Equal(t, 1, embed)
	require.Equal(t, 1, watch.Times())
	require.Equal(t, 1, attempts)
	require.Len(t, reports, 1)
	require.Same(t, out, reports[0].Response)
	require.NotNil(t, reports[0].Discarded.Optimized)
	require.NotNil(t, reports[0].Discarded.GroundTruth)
	require.EqualValues(t, 10, reports[0].Discarded.Optimized.RelatedDataSize)
	require.EqualValues(t, 20, out.RelatedDataSize)
	require.EqualValues(t, 30, reports[0].Discarded.GroundTruth.RelatedDataSize)
	require.Empty(t, out.Report.Discarded)
	require.Nil(t, out.Report.Response)
	require.True(t, out.Report.FallbackTriggered)
	require.False(t, out.Report.FallbackInsufficient)
	require.True(t, out.Report.RecallEvaluated)
	require.Equal(t, out.ScanCost, out.Report.ScanCost)
	require.EqualValues(t, 4, out.Report.FeatureBits)
	require.Contains(t, out.Report.LogicalExplain, "VectorScan")
	require.Contains(t, out.Report.PhysicalExplain, "check_limit")
	require.NotNil(t, out.Report.Trace)
	counts := make(map[dag.NodeID]int)
	for _, event := range out.Report.Trace.Events {
		if event.Status == dag.Done {
			counts[event.NodeID]++
		}
	}
	for _, id := range []dag.NodeID{"embedding", "opt_search", "fallback", "recall_gt", "recall_compute", "end", "search_wire"} {
		require.Equal(t, 1, counts[id], id)
	}
	require.Equal(t, []float32{.5}, out.Result.Results.Recalls)
	require.Equal(t, []int64{3, 4}, out.Result.Results.Ids.GetIntId().Data)
	require.EqualValues(t, 2, out.ScanCost.ScannedTotalBytes)
	bill, err := usage.Bytes(0)
	require.NoError(t, err)
	require.EqualValues(t, 33, bill.Queried)
	require.Same(t, meta.Schema.CollectionSchema, usage.ResultSchema())
}

func TestStandaloneSearchFallbackError(t *testing.T) {
	enableQueryStream(t, false)
	c := booksClient(t, searchCollection(t, 7), nil)
	req := booksSearch(t)
	req.AllowOptimizedSearch, req.RecallEvaluation = true, true
	var events []string
	req.Admission = AdmissionFunc(func(ctx context.Context, run func(context.Context) error) error {
		events = append(events, "enter")
		err := run(ctx)
		events = append(events, "leave")
		return err
	})
	req.Observer.OnReport = func(_ context.Context, report frame.ExecutionReport) {
		events = append(events, "report")
		assert.True(t, report.FallbackTriggered)
		assert.False(t, report.FallbackInsufficient)
		assert.False(t, report.RecallEvaluated)
		assert.Nil(t, report.Response)
		assert.NotNil(t, report.Discarded.Optimized)
		assert.Nil(t, report.Discarded.GroundTruth)
	}
	scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
		if !r.Req.IsTopkReduce {
			events = append(events, "fallback")
			return nil, merr.ErrServiceInternal
		}
		events = append(events, "opt")
		row := newTestSearchChunk(2, []int64{5}, []float32{.8})
		row.IsTopkReduce = true
		return searchRows(row), nil
	})
	out, err := c.Search(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Nil(t, out)
	require.Equal(t, []string{"enter", "opt", "fallback", "report", "leave"}, events)
}

func TestStandaloneSearchRefreshDuringRecall(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		failure              error
		workerOnly           bool
		invalidations, loads int
	}{
		{name: "refresh", failure: merr.ErrQueryViewNotReady, invalidations: 1},
		{name: "reload", failure: merr.ErrCollectionNotLoaded, loads: 1},
		{name: "only first worker requests recall", failure: merr.ErrQueryViewNotReady, workerOnly: true, invalidations: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			enableQueryStream(t, false)
			early, late := searchCollection(t, 1), searchCollection(t, 2)
			lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(mockey.Sequence(early, nil).Then(late, nil)).Build()
			defer lookup.UnPatch()
			invalidate := mockey.Mock((*testReadHost).InvalidateCollection).Return().Build()
			defer invalidate.UnPatch()
			defer mockey.Mock((*viewQueryClient).HasAvailableReplicas).Return(true, nil).Build().UnPatch()
			load := mockey.Mock((*testReadHost).EnsureCollectionReady).Return(nil).Build()
			defer load.UnPatch()
			host := &testReadHost{}
			c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host, AutoLoader: host})
			req := booksSearch(t)
			req.AllowOptimizedSearch, req.RecallEvaluation, req.CollectReadUsage = true, !tc.workerOnly, true
			var reports []frame.ExecutionReport
			req.Observer.OnReport = func(_ context.Context, r frame.ExecutionReport) { reports = append(reports, r) }
			var bindings []*frame.ReadBinding
			req.Observer.OnCompiled = func(b *frame.ReadBinding, _ *internalpb.SearchRequest, _ []*planpb.QueryInfo) {
				bindings = append(bindings, b)
			}
			var embedded, scanned []int32
			patch := mockey.Mock(nodes.EmbeddingNode.Embed).To(func(_ context.Context, r *internalpb.SearchRequest) (dag.Result[*frame.PackedPlaceholder], error) {
				embedded = append(embedded, r.SchemaVersion)
				return dag.Continue(&frame.PackedPlaceholder{Source: frame.PlaceholderFromEmbedding, CollectionID: r.CollectionID, SchemaVersion: r.SchemaVersion, Nq: 1, ValidNQ: 1, OrigNQ: 1, PlaceholderGroup: []byte{byte(r.SchemaVersion)}}), nil
			}).Build()
			defer patch.UnPatch()
			scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
				scanned = append(scanned, r.Req.SchemaVersion)
				assert.Equal(t, []byte{byte(r.Req.SchemaVersion)}, r.Req.PlaceholderGroup)
				assert.Equal(t, len(scanned)%2 == 1, r.Req.IsTopkReduce)
				assert.Equal(t, len(scanned)%2 == 0, r.Req.IsRecallEvaluation)
				keys := []int64{3, 4}
				switch len(scanned) {
				case 2:
					return nil, tc.failure
				case 3:
					keys = []int64{7, 8}
				case 4:
					keys = []int64{7, 1}
				}
				row := newTestSearchChunk(2, keys, []float32{.9, .8})
				row.IsRecallEvaluation = tc.workerOnly && len(scanned) == 1
				row.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 7}
				row.ScannedTotalBytes = int64(len(scanned))
				row.FeatureBits = 1 << len(scanned)
				return searchRows(row), nil
			})
			ctx, usage := querymeter.WithSearchUsage(t.Context())
			out, err := c.Search(ctx, req)
			require.NoError(t, err)
			require.Equal(t, tc.invalidations, invalidate.Times())
			require.Equal(t, tc.loads, load.Times())
			require.Equal(t, []int32{1, 2}, embedded)
			require.Len(t, bindings, len(scanned))
			require.Len(t, reports, 2)
			if tc.workerOnly {
				require.Equal(t, []int32{1, 1, 2}, scanned)
				require.Nil(t, reports[1].Discarded.GroundTruth)
				require.Empty(t, out.Result.Results.Recalls)
			} else {
				require.Equal(t, []int32{1, 1, 2, 2}, scanned)
				require.Same(t, bindings[2], bindings[3])
				require.NotNil(t, reports[1].Discarded.GroundTruth)
				require.Equal(t, []float32{.5}, out.Result.Results.Recalls)
			}
			require.Same(t, bindings[0], bindings[1])
			require.NotSame(t, bindings[0], bindings[2])
			require.Same(t, bindings[2], out.Binding)
			require.Nil(t, reports[0].Response)
			require.NotNil(t, reports[0].Discarded.Primary)
			require.Nil(t, reports[0].Discarded.GroundTruth)
			require.True(t, reports[0].RecallEvaluated)
			require.Same(t, out, reports[1].Response)
			require.Nil(t, reports[1].Discarded.Optimized)
			require.Nil(t, reports[1].Discarded.Primary)
			require.Same(t, late.Schema.CollectionSchema, out.Binding.ReadSchema)
			require.Same(t, late.Schema.CollectionSchema, usage.ResultSchema())
			require.Equal(t, []int64{7, 8}, out.Result.Results.Ids.GetIntId().Data)
			require.True(t, out.Report.RecallEvaluated)
			require.EqualValues(t, 3, out.Report.ScanCost.ScannedTotalBytes)
			require.EqualValues(t, 8, out.Report.FeatureBits)
			bill, err := usage.Bytes(0)
			require.NoError(t, err)
			require.EqualValues(t, 7*(len(scanned)-1), bill.Queried) // Only the first ground truth failed.
		})
	}
}

func TestStandaloneSearchByPKRecallRefresh(t *testing.T) {
	for _, tc := range []struct {
		name      string
		valid     []bool
		topks     []int64
		recalls   []float32
		lookupErr error
	}{
		{"same", []bool{true, false, true}, []int64{1, 0, 1}, []float32{1, 0, 1}, nil},
		{"moved", []bool{false, true, true}, []int64{0, 1, 1}, []float32{0, 1, 1}, nil},
		{"shorter", []bool{false, false, true}, []int64{0, 0, 1}, []float32{0, 0, 1}, nil},
		{"longer", []bool{true, true, true}, []int64{1, 1, 1}, []float32{1, 1, 1}, nil},
		{"empty", []bool{false, false, false}, []int64{0, 0, 0}, nil, nil},
		{name: "lookup failed", lookupErr: merr.ErrServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			enableQueryStream(t, false)
			early, late := searchCollection(t, 1), searchCollection(t, 2)
			defer mockey.Mock((*testReadHost).ResolveCollection).Return(mockey.Sequence(early, nil).Then(late, nil)).Build().UnPatch()
			defer mockey.Mock((*testReadHost).InvalidateCollection).Return().Build().UnPatch()
			c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: &testReadHost{}})
			req := booksSearch(t)
			req.IDs, req.PlaceholderGroup, req.RecallEvaluation = booksRows(1, 2, 3).Ids, nil, true
			req.CollectReadUsage, req.TraceEnabled = true, true
			traces := 0
			req.Observer.OnTrace = func(context.Context, string, []dag.NodeID, []any) { traces++ }
			var reports []frame.ExecutionReport
			req.Observer.OnReport = func(_ context.Context, report frame.ExecutionReport) { reports = append(reports, report) }
			var keys []int64
			var vectors []float32
			var compact [][]float32
			for i, valid := range tc.valid {
				if valid {
					vectors = append(vectors, float32(i+1), 20)
					compact = append(compact, []float32{float32(i + 1), 20})
					keys = append(keys, 100+int64(i+1))
				}
			}
			first := lookupVectors([]bool{true, false, true}, 1, 10, 3, 10)
			second := lookupVectors(tc.valid, vectors...)
			first.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 5}}
			second.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 7}}
			second.ScannedTotalBytes = 88
			var lookups, scans []int32
			defer mockey.Mock((*shardScanner).scanQuery).To(func(_ context.Context, r *queryScanRequest) (*queryScanResult, error) {
				lookups = append(lookups, r.Req.SchemaVersion)
				if len(lookups) == 1 {
					return scanResult(first), nil
				}
				if tc.lookupErr != nil {
					return nil, tc.lookupErr
				}
				return scanResult(second), nil
			}).Build().UnPatch()
			scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
				scans = append(scans, r.Req.SchemaVersion)
				assert.Equal(t, len(scans)%2 == 0, r.Req.IsRecallEvaluation)
				hits, inputs := keys, compact
				if r.Req.SchemaVersion == 1 {
					hits, inputs = []int64{11, 33}, [][]float32{{1, 10}, {3, 10}}
				}
				assert.EqualValues(t, len(inputs), r.Req.Nq)
				ph := &commonpb.PlaceholderGroup{}
				assert.NoError(t, proto.Unmarshal(r.Req.PlaceholderGroup, ph))
				assert.True(t, proto.Equal(funcutil.Float32VectorsToPlaceholderGroup(inputs), ph))
				if len(scans) == 2 {
					return nil, merr.ErrQueryViewNotReady
				}
				row := newTestSearchChunk(2, hits, make([]float32, len(hits)))
				row.NumQueries, row.ResultData.NumQueries = r.Req.Nq, r.Req.Nq
				row.ResultData.Topks = make([]int64, len(hits))
				for i := range hits {
					row.ResultData.Topks[i] = 1
				}
				row.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 11}
				row.ScannedTotalBytes = int64(len(scans))
				return searchRows(row), nil
			})
			ctx, usage := querymeter.WithSearchUsage(t.Context())
			out, err := c.Search(ctx, req)
			require.ErrorIs(t, err, tc.lookupErr)
			require.Equal(t, []int32{1, 2}, lookups)
			require.Len(t, reports, 2)
			require.Nil(t, reports[0].Response)
			require.NotNil(t, reports[0].Discarded.Primary)
			require.Nil(t, reports[0].Discarded.GroundTruth)
			require.Nil(t, reports[1].Discarded.Primary)
			if tc.lookupErr != nil {
				require.Nil(t, out)
				require.Equal(t, []int32{1, 1}, scans)
				require.Nil(t, reports[1].Response)
				require.Empty(t, reports[1].Discarded)
				require.Zero(t, reports[1].ScanCost)
				require.Nil(t, usage.ResultSchema())
				return
			}
			require.Same(t, late.Schema.CollectionSchema, out.Binding.ReadSchema)
			require.Same(t, late.Schema.CollectionSchema, usage.ResultSchema())
			require.Equal(t, tc.topks, out.Result.Results.Topks)
			require.Equal(t, tc.recalls, out.Result.Results.Recalls)
			require.Equal(t, out.ScanCost, out.Report.ScanCost)
			require.True(t, out.Report.RecallEvaluated)
			page := reports[1].Response
			if len(keys) == 0 {
				require.Equal(t, []int32{1, 1}, scans)
				require.Empty(t, out.Result.Results.Ids.GetIntId().Data)
				require.EqualValues(t, 88, out.ScanCost.ScannedTotalBytes)
				require.Zero(t, traces)
				require.Nil(t, page)
				require.Empty(t, reports[1].Discarded)
			} else {
				require.Equal(t, []int32{1, 1, 2, 2}, scans)
				require.Equal(t, keys, out.Result.Results.Ids.GetIntId().Data)
				require.EqualValues(t, 88+3, out.ScanCost.ScannedTotalBytes)
				require.Equal(t, 1, traces)
				require.NotNil(t, page)
				require.EqualValues(t, len(keys), page.Result.Results.NumQueries)
				require.Equal(t, out.ScanCost, page.ScanCost)
				require.Len(t, page.Result.Results.Recalls, len(keys))
				for _, recall := range page.Result.Results.Recalls {
					require.EqualValues(t, 1, recall)
				}
				require.NotNil(t, reports[1].Discarded.GroundTruth)
			}
			bill, err := usage.Bytes(0)
			require.NoError(t, err)
			require.EqualValues(t, 5+7+11*(len(scans)-1), bill.Queried)
		})
	}
}

func TestStandaloneSearchByPKRefresh(t *testing.T) {
	enableQueryStream(t, false)
	early, late := searchCollection(t, 1), searchCollection(t, 2)
	lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(mockey.Sequence(early, nil).Then(late, nil)).Build()
	defer lookup.UnPatch()
	invalidate := mockey.Mock((*testReadHost).InvalidateCollection).Return().Build()
	defer invalidate.UnPatch()
	c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: &testReadHost{}})
	req := booksSearch(t)
	req.IDs = booksRows(1, 2, 3).Ids
	req.PlaceholderGroup = nil
	req.AllowOptimizedSearch = true
	fetch := mockey.Mock((*shardScanner).scanQuery).To(func(_ context.Context, r *queryScanRequest) (*queryScanResult, error) {
		return scanResult(lookupVectors([]bool{true, false, false}, float32(r.Req.SchemaVersion), 10)), nil
	}).Build()
	defer fetch.UnPatch()
	var optimized []bool
	scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
		optimized = append(optimized, r.Req.IsTopkReduce)
		ph := &commonpb.PlaceholderGroup{}
		assert.NoError(t, proto.Unmarshal(r.Req.PlaceholderGroup, ph))
		assert.True(t, proto.Equal(funcutil.Float32VectorsToPlaceholderGroup([][]float32{{float32(r.Req.SchemaVersion), 10}}), ph))
		if len(optimized) == 2 {
			return nil, merr.ErrQueryViewNotReady
		}
		row := newTestSearchChunk(2, []int64{5}, []float32{.8})
		row.IsTopkReduce = true
		return searchRows(row), nil
	})
	out, err := c.Search(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 1, invalidate.Times())
	require.Equal(t, 2, fetch.Times(), "cache belongs to one read binding")
	require.True(t, out.Report.FallbackTriggered)
	require.True(t, out.Report.FallbackInsufficient)
	require.Equal(t, []bool{true, false, false}, optimized, "schema refresh must not re-enable the optimization")
	require.Same(t, late.Schema.CollectionSchema, out.Binding.ReadSchema)
	require.Equal(t, []int64{1, 0, 0}, out.Result.Results.Topks)
}

func TestStandaloneSearchAutoLoadAndIterator(t *testing.T) {
	enableQueryStream(t, false)
	c := booksClient(t, searchCollection(t, 2), nil)
	c.cfg.AutoLoader = &testReadHost{}
	admitted := false
	watch := mockey.Mock((*viewQueryClient).HasAvailableReplicas).Return(false, nil).Build()
	defer watch.UnPatch()
	load := mockey.Mock((*testReadHost).EnsureCollectionReady).To(func(context.Context, string, string) error {
		assert.False(t, admitted)
		return nil
	}).Build()
	defer load.UnPatch()
	req := booksSearch(t)
	attempts := 0
	req.Admission = AdmissionFunc(func(ctx context.Context, run func(context.Context) error) error {
		attempts++
		admitted = true
		defer func() { admitted = false }()
		return run(ctx)
	})
	scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
		assert.True(t, admitted)
		switch attempts {
		case 1:
			return nil, merr.ErrCollectionNotLoaded
		case 2:
			return searchRows(), nil
		default:
			assert.EqualValues(t, 123456789, r.BarrierMVCC)
			return nil, merr.ErrQueryViewNotReady
		}
	})
	out, err := c.Search(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, []int64{0}, out.Result.Results.Topks)
	require.Equal(t, 1, watch.Times())
	require.Equal(t, 2, load.Times())
	req.Iterator = &IteratorSpec{}
	req.Time.GuaranteeTimestamp = 123456789
	_, err = c.Search(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
	require.Equal(t, 3, attempts)
	require.False(t, admitted)
}

func TestExplainSearch(t *testing.T) {
	meta := searchCollection(t, 13)
	meta.CollectionTTL = time.Hour
	c := booksClient(t, meta, nil)
	c.cfg.AutoLoader = &testReadHost{}
	req := booksSearch(t)
	req.IDs = &schemapb.IDs{}
	req.Admission = AdmissionFunc(func(context.Context, func(context.Context) error) error {
		t.Fatal("unexpected admission")
		return nil
	})
	req.Observer.OnCompiled = func(*frame.ReadBinding, *internalpb.SearchRequest, []*planpb.QueryInfo) {
		t.Fatal("unexpected execution observer")
	}
	embed := mockey.Mock(nodes.EmbeddingNode.Embed).Return(dag.Result[*frame.PackedPlaceholder]{}, merr.ErrServiceInternal).Build()
	defer embed.UnPatch()
	scan := mockey.Mock((*shardScanner).scanSearch).Return(nil, merr.ErrServiceInternal).Build()
	defer scan.UnPatch()
	plan, err := c.ExplainSearch(t.Context(), req)
	require.NoError(t, err)
	require.NotNil(t, plan)
	require.Zero(t, req.Time.BeginTs)
	for _, tc := range []struct {
		part   string
		change func(*SearchRequest)
	}{
		{"hybrid", func(r *SearchRequest) { r.SubRequests = []SubSearchRequest{r.SubSearchRequest} }},
		{"primary key", func(r *SearchRequest) { r.IDs = booksRows(2).Ids }},
		{"semantic", func(r *SearchRequest) { r.Highlight = &HighlightRequest{Type: commonpb.HighlightType_Semantic} }},
		{"not of vector data type", func(r *SearchRequest) { r.AnnsField = "tenant" }},
	} {
		r := *req
		tc.change(&r)
		plan, err := c.ExplainSearch(t.Context(), &r)
		require.Nil(t, plan)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, tc.part)
	}
	require.Zero(t, embed.Times())
	require.Zero(t, scan.Times())
}

func TestCollectExecFeatureBits(t *testing.T) {
	plan := &planpb.PlanNode{}
	collectExecFeatureBits(plan, false)
	assert.False(t, plan.GetPlanOptions().GetCollectFeatureBits())
	collectExecFeatureBits(plan, true)
	assert.True(t, plan.GetPlanOptions().GetCollectFeatureBits())

	withOptions := &planpb.PlanNode{PlanOptions: &planpb.PlanOption{ExprUseJsonStats: true}}
	collectExecFeatureBits(withOptions, true)
	assert.True(t, withOptions.GetPlanOptions().GetExprUseJsonStats(), "existing options are kept")
	assert.True(t, withOptions.GetPlanOptions().GetCollectFeatureBits())
	collectExecFeatureBits(nil, true)
}

func TestSearchPlanSizeError(t *testing.T) {
	c := booksClient(t, searchCollection(t, 13), nil)
	defer mockey.Mock(MarshalPlanWithMembershipFilterSizeLimit).Return(nil, int64(0), merr.ErrParameterTooLarge).Build().UnPatch()
	req := booksSearch(t)
	explanation, err := c.ExplainSearch(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrParameterTooLarge)
	require.Nil(t, explanation)
	response, err := c.Search(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrParameterTooLarge)
	require.Nil(t, response)
}

func TestSearchTraceName(t *testing.T) {
	for _, tc := range []struct {
		stages []dag.NodeID
		label  string
	}{
		{[]dag.NodeID{"search_reduce"}, "search"},
		{[]dag.NodeID{"requery"}, "searchWithRequery"},
		{[]dag.NodeID{"order_by"}, "searchWithOrderBy"},
		{[]dag.NodeID{"agg"}, "searchWithAgg"},
		{[]dag.NodeID{"rerank"}, "searchWithRerank"},
		{[]dag.NodeID{"rerank", "requery"}, "searchWithRerankRequery"},
		{[]dag.NodeID{"element_best_collapse", "rerank"}, "hybridSearchPipe"},
		{[]dag.NodeID{"element_best_collapse", "rerank", "requery"}, "hybridSearchWithRequeryPipe"},
		{[]dag.NodeID{"element_best_collapse", "requery", "organize_rank_data", "rerank"}, "hybridSearchWithRequeryAndRerankByDataPipe"},
	} {
		require.Equal(t, tc.label, searchTraceName(tc.stages))
	}
}
