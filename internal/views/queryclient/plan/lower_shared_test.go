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
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Plain and ordered outputs can share a logical prefix. Only the ordered
// branch needs the full candidate window and raw aggregate layout.
func TestSharedPrefixWithDifferentWindows(t *testing.T) {
	e := testEnv()
	var b LogicalBuilder
	v := b.Add(LogicalVectorScan{
		Schema: e.Binding.ReadSchema, CollectionID: 42, TopK: 3, Offset: 1,
		QueryInfos: []*planpb.QueryInfo{{Topk: 3, RoundDecimal: -1}},
	})
	plain := b.Add(LogicalProject{Input: v, IsSearch: true, SearchProject: frame.SearchProjectSpec{
		Output: &frame.SearchOutputSpec{IncludePrimaryKey: true, CollectionName: "alias"},
	}})
	sorted := b.Add(LogicalSort{Input: v, IsSearch: true, SearchOrder: frame.OrderBySpec{
		Fields: []frame.OrderByField{{FieldID: 100, FieldName: "pk", Ascending: true}}, Offset: 1, Limit: 2,
	}})
	ordered := b.Add(LogicalProject{Input: sorted, IsSearch: true, UserOutputFields: []string{"pk"}})
	defer mockey.Mock((*scanRuntime).SearchBatch).To(func(_ *scanRuntime, _ context.Context, plan frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
		row := searchRows(3, 1, 2)
		row.TopK, row.ResultData.TopK = 3, 3
		return []*internalpb.SearchResults{row}, []frame.ShardPlan{}, nil
	}).Build().UnPatch()
	var reads atomic.Int32
	e.RequeryFunc = func(_ context.Context, _ frame.ExecutionMeta, pk *schemapb.IDs, names []string) (*frame.FieldBatch, segcore.StorageCost, error) {
		reads.Add(1)
		assert.Equal(t, []string{"pk"}, names)
		return &frame.FieldBatch{Fields: []*schemapb.FieldData{longs(100, pk.GetIntId().GetData()...)}}, segcore.StorageCost{}, nil
	}
	search := runGraph(t, build(t, &b, plain, ordered), e)
	require.EqualValues(t, 1, reads.Load())
	first, second := search.Outputs[0].(*frame.SearchResponse).Result, search.Outputs[1].(*frame.SearchResponse).Result
	require.Equal(t, "alias", first.CollectionName)
	require.Equal(t, []int64{1, 2}, first.Results.Ids.GetIntId().Data)
	require.Equal(t, []int64{2, 3}, second.Results.Ids.GetIntId().Data)
	require.Len(t, first.Results.FieldsData, 1)
	require.Len(t, second.Results.FieldsData, 1)

	spec := queryGroup(t, false)
	s := scalarScan()
	s.GroupByFieldIDs, s.Aggregates = spec.GroupByFieldIDs, spec.Aggregates
	q := b.Add(s)
	group := b.Add(LogicalGroupAgg{Input: q, Spec: spec})
	plain = b.Add(LogicalProject{Input: group, OutputMap: spec.OutputMap})
	order := nodes.OrderSpec{Fields: []*orderby.OrderByField{orderby.NewOrderByField(100, "pk", schemapb.DataType_Int64)}}
	sorted = b.Add(LogicalSort{Input: group, QueryOrder: order, TopK: 2})
	page := b.Add(LogicalSlice{Input: sorted, Limit: 1, Offset: 1})
	ordered = b.Add(LogicalProject{Input: page, QueryRemap: true, OutputMap: spec.OutputMap})
	raw := &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{longs(100, 2, 1), longs(0, 40, 12), longs(0, 2, 3)}}
	defer mockey.Mock((*scanRuntime).QueryBatch).Return([]*internalpb.RetrieveResults{raw}, nil, nil).Build().UnPatch()
	query := runGraph(t, build(t, &b, ordered, plain), e)
	require.Equal(t, []float64{20}, query.Outputs[0].(*frame.QueryResponse).Result.FieldsData[0].GetScalars().GetDoubleData().GetData())
	require.ElementsMatch(t, []float64{4, 20}, query.Outputs[1].(*frame.QueryResponse).Result.FieldsData[0].GetScalars().GetDoubleData().GetData())
}

// Two outputs of each kind share a lookup or embedding, but issue their own
// scans. Running the same graph twice must not reuse a previous run's values.
func TestLowerCommonSubplans(t *testing.T) {
	env := testEnv()
	env.Binding.ReadSchema.Fields[2].Nullable = true
	var b LogicalBuilder
	var outputs []LogicalID
	for range 2 {
		embed := b.Add(LogicalEmbed{Signature: "request", QueryFieldIDs: []int64{102}, SchemaVersion: 3, CollectionID: 42})
		search := b.Add(LogicalVectorScan{Input: embed, Schema: env.Binding.ReadSchema, CollectionID: 42, TopK: 2, QueryInfos: []*planpb.QueryInfo{{RoundDecimal: -1}}})
		outputs = append(outputs, b.Add(LogicalProject{Input: search, IsSearch: true, HasWire: true}))
		ref := b.Add(LogicalLookup{Purpose: LookupCalcDistanceRef, TargetField: "vec", Expr: "pk == 7"})
		scan := scalarScan()
		scan.Input = ref
		q := b.Add(scan)
		outputs = append(outputs, b.Add(queryProject(q)))
		lookup := b.Add(LogicalLookup{Purpose: LookupSearchByPK, IDs: ids(3, 1, 2), PrimaryField: env.Binding.ReadSchema.Fields[0], TargetField: "vec"})
		v := b.Add(LogicalVectorScan{Input: lookup, Schema: env.Binding.ReadSchema})
		outputs = append(outputs, b.Add(LogicalProject{Input: v, IsSearch: true, HasWire: true}))
	}
	var pkReads, refReads, embeds, searches, queries atomic.Int32
	env.LookupQuery = func(context.Context, *LogicalLookup) (*frame.QueryResponse, error) {
		pkReads.Add(1)
		return pkRows(env.Binding, true), nil
	}
	env.BuildPackedSearch = func(context.Context, *frame.PackedPlaceholder) (*LogicalGraph, LowerEnv, error) {
		panic("all-null lookup ran inner search")
	}
	env.BuildLookupQueryPlan = func(*LogicalLookup) (frame.CompiledQueryPlan, error) {
		return frame.CompiledQueryPlan{Request: &internalpb.RetrieveRequest{OutputFieldsId: []int64{102}}}, nil
	}
	env.ExtractCalcDistanceRef = func(context.Context, *LogicalLookup, *frame.QueryBatch) ([]byte, error) {
		refReads.Add(1)
		return []byte{42}, nil
	}
	builder := env.BuildQueryPlan
	env.BuildQueryPlan = func(scan *LogicalScalarScan, v []byte) (frame.CompiledQueryPlan, error) {
		assert.Equal(t, []byte{42}, v)
		queries.Add(1)
		return builder(scan, v)
	}
	defer mockey.Mock(nodes.EmbeddingNode.Embed).To(func(nodes.EmbeddingNode, context.Context, *internalpb.SearchRequest) (dag.Result[*frame.PackedPlaceholder], error) {
		embeds.Add(1)
		return dag.Continue(&frame.PackedPlaceholder{CollectionID: 42, SchemaVersion: 3, Nq: 1, PlaceholderGroup: []byte{1}}), nil
	}).Build().UnPatch()
	defer mockey.Mock((*scanRuntime).SearchBatch).To(func(_ *scanRuntime, _ context.Context, p frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
		assert.Equal(t, []byte{1}, p.Request.PlaceholderGroup)
		searches.Add(1)
		return []*internalpb.SearchResults{searchRows(1, 2)}, nil, nil
	}).Build().UnPatch()
	defer mockey.Mock((*scanRuntime).QueryBatch).To(func(*scanRuntime, context.Context, frame.CompiledQueryPlan) ([]*internalpb.RetrieveResults, []frame.ShardPlan, error) {
		return []*internalpb.RetrieveResults{queryRows()}, nil, nil
	}).Build().UnPatch()
	g := lower(t, build(t, &b, outputs...), env)
	for i := 1; i <= 2; i++ {
		run, err := env.Executor.Run(t.Context(), g.Graph)
		require.NoError(t, err)
		require.Len(t, run.Outputs, 6)
		for j := 0; j < 6; j += 3 {
			require.Equal(t, []int64{1, 2}, run.Outputs[j].(*frame.SearchResponse).Result.Results.Ids.GetIntId().Data)
			require.Equal(t, []int64{10}, run.Outputs[j+1].(*frame.QueryResponse).Result.FieldsData[1].GetScalars().GetLongData().Data)
			require.Equal(t, []int64{0, 0, 0}, run.Outputs[j+2].(*frame.SearchResponse).Result.Results.Topks)
		}
		require.EqualValues(t, i, pkReads.Load())
		require.EqualValues(t, i, refReads.Load())
		require.EqualValues(t, i, embeds.Load())
		require.EqualValues(t, 2*i, queries.Load())
		require.EqualValues(t, 2*i, searches.Load())
	}
}

func TestConcurrentSearchPolicyRuns(t *testing.T) {
	e := testEnv()
	g := searchGraph(t, searchShape{})
	s := g.paths()[g.Outputs[0]].vector
	s.Fallback = &FallbackPolicy{Enabled: true}
	s.Recall = &RecallPolicy{Allowed: true}
	var fallbacks, recalls atomic.Int32
	e.OnFallback = func(short bool) { assert.False(t, short); fallbacks.Add(1) }
	e.OnRecall = func() { recalls.Add(1) }
	type runID struct{}
	defer mockey.Mock((*scanRuntime).SearchBatch).To(func(_ *scanRuntime, ctx context.Context, p frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
		id := ctx.Value(runID{}).(int64)
		keys := []int64{id, id + 20}
		if p.Request.IsTopkReduce && id%2 == 0 {
			keys = keys[:1]
		}
		if p.Request.IsRecallEvaluation {
			keys[1] = 99
		}
		row := searchRows(keys...)
		row.ResultData.FieldsData = []*schemapb.FieldData{longs(101, keys...)}
		row.IsTopkReduce = p.Request.IsTopkReduce
		row.IsRecallEvaluation = id%3 == 0
		row.ScannedTotalBytes = id
		return []*internalpb.SearchResults{row}, nil, nil
	}).Build().UnPatch()
	physical := lower(t, g, e)
	before := physical.Graph.Explain()
	var wg sync.WaitGroup
	for i := int64(1); i <= 12; i++ {
		wg.Go(func() {
			ctx := context.WithValue(t.Context(), runID{}, i)
			r, err := e.Executor.Run(ctx, physical.Graph)
			if !assert.NoError(t, err) {
				return
			}
			resp := r.Outputs[0].(*frame.SearchResponse)
			assert.Equal(t, i, resp.ScanCost.ScannedTotalBytes)
			assert.Equal(t, []int64{i, i + 20}, resp.Result.Results.Ids.GetIntId().Data)
			if i%3 == 0 {
				assert.Equal(t, []float32{.5}, resp.Result.Results.Recalls)
			} else {
				assert.Empty(t, resp.Result.Results.Recalls)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 6, fallbacks.Load())
	require.EqualValues(t, 4, recalls.Load())
	require.Equal(t, before, physical.Graph.Explain())
}

func TestHybridLimitAndPolicyEligibility(t *testing.T) {
	e := testEnv()
	shape := searchShape{hybrid: true, rerank: true}
	g := searchGraph(t, shape)
	p := g.paths()[g.Outputs[0]]
	p.vector.Fallback = &FallbackPolicy{Enabled: true}
	p.vector.Recall = &RecallPolicy{Allowed: true, Requested: true}
	p.vector.TopK = 7
	require.EqualValues(t, 2, p.expectedLimit())
	require.False(t, p.vector.ExecutionPolicy().Recall.Allowed)
	defer mockey.Mock((*scanRuntime).SearchBatch).To(func(_ *scanRuntime, _ context.Context, plan frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
		r := searchShard(shape)
		r.IsTopkReduce = true
		for _, sub := range r.SubResults {
			sub.TopK = 7
			sub.ResultData.TopK = 7
		}
		return []*internalpb.SearchResults{r}, nil, nil
	}).Build().UnPatch()
	r := runGraph(t, g, e)
	require.Equal(t, dag.CascadeSkipped, event(t, r.Trace, "fallback").Status)
	require.False(t, r.Outputs[0].(*frame.SearchResponse).ResultSizeInsufficient)
	p.vector.Fallback.ExpectedLimit = 1
	require.EqualValues(t, 1, p.expectedLimit())
	p.vector.Fallback = nil
	p.rank = nil
	require.EqualValues(t, 7, p.expectedLimit())
	p.vector.IsAggregation = true
	require.Equal(t, ExecutionPolicy{}, p.vector.ExecutionPolicy())
}
