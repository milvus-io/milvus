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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type analyzer struct{}

func (*analyzer) RunAnalyzer(context.Context, *querypb.GetHighlightRequest) (*querypb.GetHighlightResponse, error) {
	panic("unexpected highlight")
}

func policySearch(t *testing.T, fallback, requested bool) *LogicalGraph {
	t.Helper()
	var b LogicalBuilder
	embed := b.Add(LogicalEmbed{CollectionID: 42, QueryFieldIDs: []int64{102}, Signature: "body"})
	scan := b.Add(LogicalVectorScan{
		Input: embed, Schema: schema(), CollectionID: 42, TopK: 2, MetricType: "IP", QueryInfos: []*planpb.QueryInfo{{QueryFieldId: 102, Topk: 2, RoundDecimal: -1}},
		AllowScanOutputFields: true, CollectReadUsage: true, Fallback: &FallbackPolicy{Enabled: fallback}, Recall: &RecallPolicy{Allowed: true, Requested: requested},
	})
	h := b.Add(LogicalHighlight{Input: scan, Spec: frame.HighlightSpec{Tasks: []frame.HighlightTaskSpec{{HighlightTask: &querypb.HighlightTask{FieldId: 103, FieldName: "text"}}}}})
	project := b.Add(LogicalProject{Input: h, IsSearch: true, HasWire: true, TranslatedOutputFields: []string{"value"}, UserOutputFields: []string{"value"}})
	return build(t, &b, project)
}

func textColumn(values []string) *schemapb.FieldData {
	return &schemapb.FieldData{FieldId: 103, FieldName: "text", Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{
		Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: values}}},
	}}
}

func TestLowerSearchPolicies(t *testing.T) {
	for _, tc := range []struct {
		name                                                                     string
		enableFallback, short, unoptimized, stillShort, fail, requested, dynamic bool
		scans                                                                    []string
		notifications                                                            []bool
	}{
		{name: "sufficient", enableFallback: true, scans: []string{"opt"}},
		{name: "server did not optimize", enableFallback: true, short: true, unoptimized: true, scans: []string{"opt"}},
		{name: "fallback", enableFallback: true, short: true, scans: []string{"opt", "fallback"}, notifications: []bool{false}},
		{name: "still short", enableFallback: true, short: true, stillShort: true, scans: []string{"opt", "fallback"}, notifications: []bool{true}},
		{name: "fallback failed", enableFallback: true, short: true, fail: true, scans: []string{"opt", "fallback"}, notifications: []bool{false}},
		{name: "forced recall", requested: true, scans: []string{"primary", "gt"}},
		{name: "server recall", dynamic: true, scans: []string{"primary", "gt"}},
		{name: "both", enableFallback: true, short: true, dynamic: true, scans: []string{"opt", "fallback", "gt"}, notifications: []bool{false}},
		{name: "recall without retry", enableFallback: true, requested: true, scans: []string{"opt", "gt"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := policySearch(t, tc.enableFallback, tc.requested)
			e := testEnv()
			e.EnableReduceStream = true // metering always selects batch
			e.Analyzer = &analyzer{}
			var notifications []bool
			var scans, compiled []string
			var order []string
			var highlights []string
			var embeds, recalls, wires int
			placeholder := []byte("once")
			e.OnFallback = func(short bool) { notifications = append(notifications, short) }
			e.OnRecall = func() { recalls++ }
			e.OnReduced = func() { wires++; order = append(order, "wire") }
			name := func(r *internalpb.SearchRequest) string {
				switch {
				case r.IsTopkReduce:
					return "opt"
				case r.IsRecallEvaluation:
					return "gt"
				case tc.enableFallback:
					return "fallback"
				default:
					return "primary"
				}
			}
			e.OnCompiled = func(b *frame.ReadBinding, r *internalpb.SearchRequest, _ []*planpb.QueryInfo) {
				assert.Same(t, e.Binding, b)
				compiled = append(compiled, name(r))
			}
			defer mockey.Mock(nodes.EmbeddingNode.Embed).To(func(_ nodes.EmbeddingNode, _ context.Context, r *internalpb.SearchRequest) (dag.Result[*frame.PackedPlaceholder], error) {
				embeds++
				order = append(order, "embedding")
				return dag.Continue(&frame.PackedPlaceholder{Source: frame.PlaceholderFromEmbedding, CollectionID: r.CollectionID, SchemaVersion: r.SchemaVersion, Nq: 1, PlaceholderGroup: placeholder}), nil
			}).Build().UnPatch()
			defer mockey.Mock((*analyzer).RunAnalyzer).To(func(_ *analyzer, _ context.Context, r *querypb.GetHighlightRequest) (*querypb.GetHighlightResponse, error) {
				order = append(order, "highlight")
				highlights = append(highlights, r.Tasks[0].Texts...)
				return &querypb.GetHighlightResponse{Results: make([]*querypb.HighlightResult, len(r.Tasks[0].Texts))}, nil
			}).Build().UnPatch()
			defer mockey.Mock((*scanRuntime).SearchBatch).To(func(_ *scanRuntime, _ context.Context, p frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
				r := p.Request
				assert.Same(t, e.Binding, p.Binding)
				assert.True(t, r.CollectSearchReadUsage)
				assert.Equal(t, placeholder, r.PlaceholderGroup)
				assert.Same(t, &placeholder[0], &r.PlaceholderGroup[0])
				assert.False(t, r.IsRecallEvaluation && r.IsTopkReduce)
				branch := name(r)
				scans = append(scans, branch)
				order = append(order, branch)
				if branch == "fallback" && tc.fail {
					return nil, nil, merr.ErrServiceRateLimit
				}
				keys := []int64{3, 4}
				if branch == "opt" && tc.short || branch == "fallback" && tc.stillShort {
					keys = keys[:1]
				}
				if branch == "gt" {
					keys = []int64{3, 1}
				}
				row := searchRows(keys...)
				row.IsTopkReduce = r.IsTopkReduce && !tc.unoptimized
				row.IsRecallEvaluation = tc.dynamic && (branch != "opt" || !tc.short)
				row.ScannedTotalBytes = int64(len(scans))
				row.ScannedRemoteBytes = 1
				row.FeatureBits = uint64(len(scans))
				row.ChannelsMvcc = map[string]uint64{"active": uint64(len(scans))}
				row.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 11}
				texts := []string{branch, branch}
				row.ResultData.FieldsData = []*schemapb.FieldData{longs(101, keys...), textColumn(texts[:len(keys)])}
				return []*internalpb.SearchResults{row}, []frame.ShardPlan{}, nil
			}).Build().UnPatch()
			ctx, usage := querymeter.WithSearchUsage(t.Context())
			physical := lower(t, g, e)
			run, err := e.Executor.Run(ctx, physical.Graph)
			require.Equal(t, tc.scans, scans)
			require.Equal(t, scans, compiled)
			require.Equal(t, tc.notifications, notifications)
			require.Equal(t, 1, embeds)
			if tc.fail {
				require.ErrorIs(t, err, merr.ErrServiceRateLimit)
				require.Empty(t, highlights)
				require.Zero(t, wires)
				return
			}
			require.NoError(t, err)
			resp, err := dag.MustRead(run, physical.Outputs[0].Search)
			require.NoError(t, err)
			winner := 1
			if len(notifications) > 0 {
				winner = 2
			}
			require.Same(t, e.Binding, resp.Binding)
			require.NotNil(t, resp.Plans)
			require.EqualValues(t, winner, resp.FeatureBits)
			require.EqualValues(t, winner, resp.ChannelSnapshots["active"])
			require.EqualValues(t, winner, resp.ScanCost.ScannedTotalBytes)
			require.EqualValues(t, 1, resp.ScanCost.ScannedRemoteBytes)
			require.EqualValues(t, len(scans)*(len(scans)+1)/2, run.Cost.(segcore.StorageCost).ScannedTotalBytes)
			bill, err := usage.Bytes(0)
			require.NoError(t, err)
			require.EqualValues(t, 11*len(scans), bill.Queried)
			require.Equal(t, tc.stillShort || tc.unoptimized, resp.ResultSizeInsufficient)
			require.Equal(t, 1, wires)
			require.Len(t, resp.Result.Results.FieldsData, 1)
			require.Equal(t, "value", resp.Result.Results.FieldsData[0].FieldName)
			require.Len(t, highlights, len(resp.Result.Results.Ids.GetIntId().Data))
			for _, branch := range highlights {
				require.Equal(t, scans[winner-1], branch)
			}
			expectedOrder := append([]string{"embedding"}, scans...)
			require.Equal(t, append(expectedOrder, "highlight", "wire"), order)
			for _, id := range []dag.NodeID{"highlight", "end", "search_wire"} {
				require.Equal(t, dag.Done, event(t, run.Trace, id).Status)
			}
			if tc.enableFallback {
				require.NotNil(t, event(t, run.Trace, "opt_search").SubTrace)
				fallback := event(t, run.Trace, "fallback")
				if winner == 1 {
					require.Equal(t, dag.CascadeSkipped, fallback.Status)
				} else {
					require.Equal(t, dag.Done, fallback.Status)
					require.NotNil(t, fallback.SubTrace)
					for _, child := range fallback.SubTrace.Events {
						require.NotContains(t, []dag.NodeID{"highlight", "end", "search_wire"}, child.NodeID)
					}
				}
			}
			gt := event(t, run.Trace, "recall_gt")
			if slices.Contains(scans, "gt") {
				require.Equal(t, 1, recalls)
				require.Equal(t, dag.Done, gt.Status)
				require.NotNil(t, gt.SubTrace)
				require.Equal(t, dag.Done, event(t, run.Trace, "recall_compute").Status)
				require.Equal(t, []float32{.5}, resp.Result.Results.Recalls)
				require.Equal(t, []int64{3, 4}, resp.Result.Results.Ids.GetIntId().Data)
			} else {
				require.Zero(t, recalls)
				require.Equal(t, dag.CascadeSkipped, gt.Status)
				require.Equal(t, dag.CascadeSkipped, event(t, run.Trace, "recall_compute").Status)
				require.Empty(t, resp.Result.Results.Recalls)
			}
		})
	}
}

// An ordered search retains the full top-k window through reduction. The
// selected rows, not the number of candidates, determine whether to retry.
func TestOrderedFallbackWithRetainedRead(t *testing.T) {
	e := testEnv()
	g := searchGraph(t, searchShape{requery: true, order: true})
	p := g.paths()[g.Outputs[0]]
	p.vector.TopK, p.vector.Offset = 3, 1
	p.vector.QueryInfos[0].Topk = 3
	p.vector.Fallback = &FallbackPolicy{Enabled: true}
	p.vector.Recall = &RecallPolicy{Allowed: true, Requested: true}
	p.order.SearchOrder.Offset = 1
	p.order.SearchOrder.Limit = 2
	var calls, refills int
	defer mockey.Mock((*scanRuntime).SearchBatch).To(func(_ *scanRuntime, _ context.Context, plan frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
		calls++
		assert.Zero(t, plan.Reduce.ReduceOffset)
		assert.EqualValues(t, 1, plan.Request.Offset)
		keys := []int64{1, 2, 3}
		if plan.Request.IsTopkReduce {
			keys = keys[:2]
		}
		if plan.Request.IsRecallEvaluation {
			keys = []int64{1, 2, 5}
		}
		row := searchRows(keys...)
		row.TopK, row.ResultData.TopK = 3, 3
		row.IsTopkReduce = plan.Request.IsTopkReduce
		row.ScannedTotalBytes = int64(calls)
		row.ScannedRemoteBytes = 0
		return []*internalpb.SearchResults{row}, []frame.ShardPlan{}, nil
	}).Build().UnPatch()
	e.RequeryFunc = func(_ context.Context, meta frame.ExecutionMeta, pk *schemapb.IDs, _ []string) (*frame.FieldBatch, segcore.StorageCost, error) {
		refills++
		assert.EqualValues(t, refills, meta.ScanCost.ScannedTotalBytes)
		keys := pk.GetIntId().GetData()
		ranks := make([]int64, len(keys))
		for i, id := range keys {
			ranks[i] = -id
		}
		return &frame.FieldBatch{IDs: pk, Fields: []*schemapb.FieldData{longs(101, keys...), longs(104, ranks...)}}, segcore.StorageCost{ScannedTotalBytes: int64(10 + refills)}, nil
	}
	run := runGraph(t, g, e)
	resp := run.Outputs[0].(*frame.SearchResponse)
	require.Equal(t, 3, calls)
	require.Equal(t, 3, refills)
	require.Equal(t, []int64{2, 1}, resp.Result.Results.Ids.GetIntId().Data)
	require.Equal(t, []float32{1}, resp.Result.Results.Recalls)
	require.False(t, resp.ResultSizeInsufficient)
	require.EqualValues(t, 14, resp.ScanCost.ScannedTotalBytes)
	require.EqualValues(t, 42, run.Cost.(segcore.StorageCost).ScannedTotalBytes)
	for _, id := range []dag.NodeID{"opt_search", "fallback", "recall_gt"} {
		child := event(t, run.Trace, id).SubTrace
		require.Equal(t, dag.Done, event(t, child, "order_by").Status)
		require.Equal(t, dag.Done, event(t, child, "organize").Status)
	}
}

func TestDiscardedPageStats(t *testing.T) {
	output := frame.SearchOutputSpec{CollectionName: "items", PrimaryField: schema().Fields[0]}
	hits := &frame.SearchFrame{AllSearchCount: 9}
	require.Nil(t, pageStats(output, hits))

	// A completed scan with zero hits still has a page to report.
	data := &schemapb.SearchResultData{NumQueries: 1, Topks: []int64{0}}
	hits.Results = []*schemapb.SearchResultData{data}
	stats := pageStats(output, hits)
	require.NotNil(t, stats)
	require.Positive(t, stats.ResultDataSize)
	require.EqualValues(t, 9, stats.AllSearchCount)
	require.Zero(t, data.AllSearchCount)
	require.Empty(t, data.PrimaryFieldName)
}

func TestRestartAfterFallbackCompilesUnoptimizedPrimary(t *testing.T) {
	env := testEnv()
	env.Analyzer = &analyzer{}
	env.Recovery = &SearchRecovery{disableOptimization: true}
	compiled := 0
	env.OnCompiled = func(_ *frame.ReadBinding, req *internalpb.SearchRequest, _ []*planpb.QueryInfo) {
		compiled++
		assert.False(t, req.IsTopkReduce)
		assert.False(t, req.IsRecallEvaluation)
	}
	physical := lower(t, policySearch(t, true, true), env)
	require.Equal(t, 1, compiled)
	explain := physical.Graph.Explain()
	require.NotContains(t, explain, "opt_search")
	require.NotContains(t, explain, "fallback")
	require.Contains(t, explain, "recall_gt")
}
