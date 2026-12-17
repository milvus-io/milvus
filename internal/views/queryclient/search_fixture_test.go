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
	"strings"

	"github.com/bytedance/mockey"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// These table tests predate the standalone client. They start from SDK
// examples, then exercise the same typed binders as direct client calls.
type (
	schemaInfo      = schemautil.SchemaInfo
	searchScoreInfo = frame.ScoreInfo
)

func newSearchScoreInfo(metricType string, rewritten bool) searchScoreInfo {
	return frame.ScoreInfo{MetricType: metricType, ScoreRewritten: rewritten}
}

func fixtureHighlight(h *commonpb.Highlighter) *HighlightRequest {
	if h == nil {
		return nil
	}
	return &HighlightRequest{Type: h.GetType(), Params: funcutil.KeyValuePair2Map(h.GetParams())}
}

func fixtureRequest(req *milvuspb.SearchRequest) *SearchRequest {
	r := &SearchRequest{
		ReadRequest: ReadRequest{DBName: req.GetDbName(), CollectionName: req.GetCollectionName(), OutputFields: req.GetOutputFields(), PartitionNames: req.GetPartitionNames()},
		SubSearchRequest: SubSearchRequest{
			Filter: Filter{Expr: req.GetDsl(), TemplateValues: req.GetExprTemplateValues()}, NQ: req.GetNq(),
			PlaceholderGroup: req.GetPlaceholderGroup(), FunctionScore: req.GetFunctionScore(), FunctionChains: req.GetFunctionChains(),
		},
		SearchAgg: req.GetSearchAggregation(), Highlight: fixtureHighlight(req.GetHighlighter()),
	}
	r.Time.GuaranteeTimestamp = req.GetGuaranteeTimestamp()
	for _, path := range req.GetSubReqs() {
		r.SubRequests = append(r.SubRequests, SubSearchRequest{
			Filter:           Filter{Expr: path.GetDsl(), TemplateValues: path.GetExprTemplateValues()},
			PlaceholderGroup: path.GetPlaceholderGroup(), NQ: path.GetNq(), FunctionChains: path.GetFunctionChains(), DSLType: path.GetDslType(),
		})
	}
	for _, kv := range req.GetSearchParams() {
		if strings.EqualFold(kv.GetKey(), RankTypeKey) || strings.EqualFold(kv.GetKey(), ParamsKey) {
			if r.Rerank == nil {
				r.Rerank = &RerankRequest{}
			}
			if strings.EqualFold(kv.GetKey(), RankTypeKey) {
				r.Rerank.Strategy = kv.GetValue()
			} else {
				r.Rerank.Params = []byte(kv.GetValue())
			}
		}
	}
	return r
}

func hybridExample(req *milvuspb.HybridSearchRequest) *milvuspb.SearchRequest {
	ret := &milvuspb.SearchRequest{
		DbName: req.GetDbName(), CollectionName: req.GetCollectionName(), OutputFields: req.GetOutputFields(),
		SearchParams: req.GetRankParams(), FunctionScore: req.GetFunctionScore(), FunctionChains: req.GetFunctionChains(),
	}
	for _, sub := range req.GetRequests() {
		ret.SubReqs = append(ret.SubReqs, &milvuspb.SubSearchRequest{
			Dsl: sub.GetDsl(), DslType: sub.GetDslType(), SearchParams: sub.GetSearchParams(),
			PlaceholderGroup: sub.GetPlaceholderGroup(), Nq: sub.GetNq(), FunctionChains: sub.GetFunctionChains(), ExprTemplateValues: sub.GetExprTemplateValues(),
		})
	}
	return ret
}

func selectFixtureRerankMeta(req *milvuspb.SearchRequest, schema *schemaInfo) (rerankMeta, error) {
	return selectHybridRerankMeta(fixtureRequest(req), schema)
}

func validateFixtureChains(req *milvuspb.SearchRequest, advanced bool) error {
	return validateFunctionChainSearchRequest(fixtureRequest(req), advanced)
}

func parseOrderByFields(kv []*commonpb.KeyValuePair, schema *schemapb.CollectionSchema) ([]frame.OrderByField, error) {
	order, err := unpackOrder(kv)
	if err != nil {
		return nil, err
	}
	return bindOrderByFields(order, schema)
}

func parseGroupByInfo(kv []*commonpb.KeyValuePair, schema *schemapb.CollectionSchema) (*rankParams, error) {
	group, err := unpackGroup(kv)
	if err != nil {
		return nil, err
	}
	return bindGroup(group, schema)
}

func parseRankParams(kv []*commonpb.KeyValuePair, schema *schemapb.CollectionSchema, large bool) (*rankParams, error) {
	r := &SearchRequest{}
	if err := UnpackSearchOptions(r, kv, true); err != nil {
		return nil, err
	}
	return bindRankParams(r, schema, large)
}

func parseSearchInfo(kv []*commonpb.KeyValuePair, schema *schemapb.CollectionSchema, rank *rankParams, large bool) (*SearchInfo, error) {
	r := &SearchRequest{}
	if rank == nil {
		if err := UnpackSearchOptions(r, kv, false); err != nil {
			return nil, err
		}
	} else {
		if err := unpackPath(&r.SubSearchRequest, kv, rank.limit+rank.offset, 0); err != nil {
			return nil, err
		}
		r.Iterator, r.OrderBy = r.PathIterator, r.PathOrderBy
	}
	return bindSearchInfo(&r.SubSearchRequest, schema, rank, large, r.Offset, r.Iterator, r.OrderBy, r.GroupBy)
}

func parseSearchIteratorV2Info(kv []*commonpb.KeyValuePair, _ int64, iterator bool, offset int64, topk *int64, _ bool) (*planpb.SearchIteratorV2Info, error) {
	info, err := unpackIterator(kv, iterator, offset)
	if info != nil {
		*topk = int64(info.BatchSize)
	}
	return info, err
}

type searchFixture struct {
	loadInfo LoadInfoClient
	searchCompiler
	request                          *milvuspb.SearchRequest
	subScores                        []*schemapb.FunctionScore
	traceEnabled                     bool
	scanner                          *fakeShardScanner
	resultBuf                        *typeutil.ConcurrentSet[*internalpb.SearchResults]
	result, reducedResult            *milvuspb.SearchResults
	reducedSubResults                []*milvuspb.SearchResults
	reducedScoreInfo                 frame.ScoreInfo
	reducedSubScoreInfos             []frame.ScoreInfo
	queryChannelsTs                  map[string]uint64
	queryViewPlans                   []frame.ShardPlan
	reducedFeatureBits               uint64
	storageCost                      segcore.StorageCost
	relatedDataSize                  int64
	isTopkReduce, isRecallEvaluation bool
}

func (t *searchFixture) compile() *searchCompiler {
	c := &t.searchCompiler
	if c.SearchRequest == nil {
		c.SearchRequest = &internalpb.SearchRequest{}
	}
	c.request = fixtureRequest(t.request)
	c.request.TraceEnabled = t.traceEnabled
	if c.binding == nil && t.schema != nil {
		c.binding = &frame.ReadBinding{CollectionID: t.CollectionID, ReadSchema: t.schema.CollectionSchema, VChannels: []string{"p_1v0"}, DBName: t.request.GetDbName(), RetainedPlans: t.queryViewPlans}
	}
	c.analyzer = &testSearchAnalyzer{}
	if c.client == nil {
		c.client = &viewQueryClient{}
	}
	return c
}

func (t *searchFixture) checkNq(ctx context.Context) (int64, error) {
	c := t.compile()
	n, err := c.checkNq(ctx)
	t.request.Nq = c.request.NQ
	for i, sub := range c.request.SubRequests {
		t.request.SubReqs[i].Nq = sub.NQ
	}
	return n, err
}

func (t *searchFixture) initSearchRequest(ctx context.Context) error {
	c := t.compile()
	if err := UnpackSearchOptions(c.request, t.request.GetSearchParams(), false); err != nil {
		return err
	}
	if err := c.initSearchRequest(ctx); err != nil {
		return err
	}
	return t.encodeFixturePlans()
}

func (t *searchFixture) initAdvancedSearchRequest(ctx context.Context) error {
	c := t.compile()
	c.IsAdvanced = true
	if err := UnpackSearchOptions(c.request, t.request.GetSearchParams(), true); err != nil {
		return err
	}
	for i := range c.request.SubRequests {
		path := &c.request.SubRequests[i]
		if i < len(t.subScores) && len(t.subScores[i].GetFunctions()) > 0 {
			path.FunctionScore = t.subScores[i]
		}
		if err := UnpackSubSearchOptions(path, t.request.SubReqs[i].GetSearchParams(), c.request.TopK+c.request.Offset); err != nil {
			return err
		}
	}
	if err := c.initAdvancedSearchRequest(ctx); err != nil {
		return err
	}
	return t.encodeFixturePlans()
}

// Parser tests stop before optimization and supply the desired output IDs.
func (t *searchFixture) encodeFixturePlans() error {
	cols := make([]plan.ColRef, len(t.OutputFieldsId))
	for i, id := range t.OutputFieldsId {
		cols[i].FieldID = id
	}
	return t.encodePlans(cols)
}

func (t *searchFixture) initSearchAggregation() error {
	c := t.compile()
	kv := t.request.GetSearchParams()
	group, err := unpackGroup(kv)
	if err != nil {
		return err
	}
	c.request.GroupBy = group
	_, c.request.Wire.LegacyGroupByWire = funcutil.TryGetAttrByKeyFromRepeatedKV(GroupByFieldKey, kv)
	return c.initSearchAggregation()
}

func (t *searchFixture) addHighlightTask(h *commonpb.Highlighter, metric string, field int64, ph []byte, name string) error {
	c := t.compile()
	c.request.Highlight = fixtureHighlight(h)
	return c.addHighlightTask(c.request.Highlight, metric, field, ph, name)
}

func (t *searchFixture) subSearchScoresRewritten() []bool {
	return t.compile().subSearchScoresRewritten()
}
func (t *searchFixture) TraceCtx() context.Context { return t.ctx }

// Substitute only the scan's output. Both batch shards and pre-reduced
// streams use the client's optimizer and lowerer through wire finalization.
type pipelineFixture struct {
	logical   *plan.LogicalGraph
	env       plan.LowerEnv
	meta      frame.ExecutionMeta
	layout    frame.SearchLayout
	scan      *plan.LogicalVectorScan
	fetch     *plan.LogicalFetchFields
	order     *frame.OrderBySpec
	project   *plan.LogicalProject
	highlight *plan.LogicalHighlight
}

func fixtureSearchPipeline(t *searchFixture) (*pipelineFixture, error) {
	c := t.compile()
	b := &boundRead{ReadBinding: c.binding}
	b.IsIterator, b.SessionTs = c.isIterator, c.MvccTimestamp
	base := c.client.lowerEnv(b, c.request.Wire)
	base.Scanner = &shardScanner{}
	base.Executor = dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger})
	base.BuildSearchPlan, base.RequeryFunc = c.compileSearch, c.fetchFields
	base.CachedEmbedding = &frame.PackedPlaceholder{}
	logical, err := c.logicalSearch(b, &base)
	if err != nil {
		return nil, err
	}
	optimized, err := plan.Optimize(logical, plan.OptimizeContext{})
	if err != nil {
		return nil, err
	}
	p := &pipelineFixture{
		logical: optimized, env: base, layout: searchLayout(c),
		meta: frame.ExecutionMeta{Binding: c.binding, Plans: t.queryViewPlans},
	}
	for _, node := range optimized.Nodes {
		switch n := node.(type) {
		case *plan.LogicalVectorScan:
			p.scan = n
		case *plan.LogicalFetchFields:
			p.fetch = n
		case *plan.LogicalSort:
			p.order = &n.SearchOrder
		case *plan.LogicalProject:
			p.project = n
		case *plan.LogicalHighlight:
			p.highlight = n
		}
	}
	return p, nil
}

func (p *pipelineFixture) Run(ctx context.Context, span trace.Span, parts []*internalpb.SearchResults, cost segcore.StorageCost) (*milvuspb.SearchResults, segcore.StorageCost, error) {
	batch := &frame.SearchBatch{ExecutionMeta: p.meta, SearchLayout: p.layout, Results: parts}
	batch.ScanCost = cost
	for _, part := range parts {
		batch.FeatureBits |= part.GetFeatureBits()
	}
	defer mockey.Mock(nodes.BatchSearchScanNode.Run).Return(dag.Continue(batch, cost), nil).Build().UnPatch()
	return p.run(ctx, span, false, cost)
}

func (p *pipelineFixture) RunFromReduced(ctx context.Context, span trace.Span, reduced []*milvuspb.SearchResults, infos []searchScoreInfo, cost segcore.StorageCost) (*milvuspb.SearchResults, segcore.StorageCost, error) {
	if len(reduced) != len(infos) || len(reduced) != max(1, len(p.layout.SubReqs)) {
		return nil, cost, merr.WrapErrServiceInternal("reduced Search results do not match pipeline inputs")
	}
	f := &frame.SearchFrame{ExecutionMeta: p.meta, SearchLayout: p.layout, Results: make([]*schemapb.SearchResultData, len(reduced))}
	f.Scores, f.ScanCost = infos, cost
	for i, r := range reduced {
		if r.GetResults() == nil {
			return nil, cost, merr.WrapErrServiceInternalMsg("missing reduced Search result %d", i)
		}
		f.Results[i] = nodes.WithFieldNames(p.scan.Schema, r.GetResults())
		f.AllSearchCount += r.GetResults().GetAllSearchCount()
	}
	defer mockey.Mock(nodes.StreamSearchNode.Run).Return(dag.Continue(f, cost), nil).Build().UnPatch()
	return p.run(ctx, span, true, cost)
}

func (p *pipelineFixture) run(ctx context.Context, span trace.Span, stream bool, cost segcore.StorageCost) (*milvuspb.SearchResults, segcore.StorageCost, error) {
	if span != nil {
		ctx = trace.ContextWithSpan(ctx, span)
	}
	env := p.env
	env.EnableReduceStream = stream
	physical, err := plan.Lower(p.logical, env)
	if err != nil {
		return nil, cost, err
	}
	run, err := env.Executor.Run(ctx, physical.Graph)
	if err != nil {
		return nil, cost, err
	}
	result, err := dag.MustRead(run, physical.Outputs[0].Search)
	if err != nil {
		return nil, cost, err
	}
	return result.Result, run.Cost.(segcore.StorageCost), nil
}
