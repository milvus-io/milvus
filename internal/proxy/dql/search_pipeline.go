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
	"slices"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/searchutil/agg"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type searchScoreInfo = frame.ScoreInfo

func newSearchScoreInfo(metricType string, rewritten bool) searchScoreInfo {
	return frame.ScoreInfo{MetricType: metricType, ScoreRewritten: rewritten}
}

func (t *SearchTask) subSearchScoresRewritten() []bool {
	rewritten := make([]bool, len(t.request.GetSubReqs()))
	for index, subReq := range t.request.GetSubReqs() {
		rewritten[index] = chain.QueryNodeChainsWriteScore(subReq.GetFunctionChains())
	}
	return rewritten
}

func scoreRewrittenAt(rewritten []bool, index int) bool {
	return index < len(rewritten) && rewritten[index]
}

func resolveFieldName(schema *schemapb.CollectionSchema, fieldID int64) string {
	for _, field := range schema.GetFields() {
		if field.GetFieldID() == fieldID {
			return field.GetName()
		}
	}
	return ""
}

const (
	searchPipe                                      = "search"
	searchWithAggPipe                               = "searchWithAgg"
	searchWithOrderByPipe                           = "searchWithOrderBy"
	searchWithRequeryPipe                           = "searchWithRequery"
	searchWithRerankPipe                            = "searchWithRerank"
	searchWithRerankRequeryPipe                     = "searchWithRerankRequery"
	hybridSearchPipe                                = "hybridSearchPipe"
	hybridSearchWithRequeryPipe                     = "hybridSearchWithRequeryPipe"
	hybridSearchWithRequeryAndRerankByFieldDataPipe = "hybridSearchWithRequeryAndRerankByDataPipe"
)

const (
	searchReduceOp       = "search_reduce"
	hybridSearchReduceOp = "hybrid_search_reduce"
	rerankOp             = "rerank"
	requeryOp            = "requery"
	organizeOp           = "organize"
	endOp                = "end"
)

// pipeline contains request configuration only. Both entry points compile
// the same suffix; a stream starts directly at the reduced value.
type pipeline struct {
	name         string
	layout       frame.SearchLayout
	meta         frame.ExecutionMeta
	reduce       frame.SearchReduceSpec
	subSearches  []frame.HybridSubSearchInfo
	agg          *agg.SearchAggregationContext
	rerank       *frame.RerankSpec
	requery      *requeryOperator
	organize     frame.OrganizeFieldsSpec
	order        *frame.OrderBySpec
	highlight    *frame.HighlightSpec
	project      bool
	projection   frame.SearchProjectSpec
	roundDecimal int64
	traceEnabled bool
}

func newBuiltInPipeline(t *SearchTask) (*pipeline, error) {
	advanced := len(t.GetSubReqs()) > 0
	switch {
	case t.aggCtx != nil:
		return newPipeline(searchWithAggPipe, t)
	case advanced && len(t.orderByFields) > 0:
		return nil, merr.WrapErrParameterInvalidMsg("order_by is not supported for hybrid search")
	case advanced && !t.needRequery:
		return newPipeline(hybridSearchPipe, t)
	case advanced && t.rerankMeta != nil && len(t.rerankMeta.GetInputFieldIDs()) > 0:
		return newPipeline(hybridSearchWithRequeryAndRerankByFieldDataPipe, t)
	case advanced:
		return newPipeline(hybridSearchWithRequeryPipe, t)
	case len(t.orderByFields) > 0:
		return newPipeline(searchWithOrderByPipe, t)
	case t.rerankMeta != nil && t.needRequery:
		return newPipeline(searchWithRerankRequeryPipe, t)
	case t.rerankMeta != nil:
		return newPipeline(searchWithRerankPipe, t)
	case t.needRequery:
		return newPipeline(searchWithRequeryPipe, t)
	default:
		return newPipeline(searchPipe, t)
	}
}

func newSearchPipeline(t *SearchTask) (*pipeline, error) {
	p, err := newBuiltInPipeline(t)
	if err != nil {
		return nil, err
	}
	if p.agg != nil {
		return p, nil
	}
	if t.highlighter != nil {
		spec, err := t.highlighter.PipelineSpec(t)
		if err != nil {
			return nil, err
		}
		p.highlight = &spec
	}
	p.project = true
	return p, nil
}

// searchReadBinding captures the view selected by this attempt. In particular,
// an empty retained plan is a completed selection and must stay non-nil.
func (t *SearchTask) searchReadBinding() *frame.ReadBinding {
	binding := &frame.ReadBinding{
		DBName:                  t.resolvedDBName,
		ResolvedCollectionName:  t.resolvedCollectionName,
		CollectionID:            t.GetCollectionID(),
		ReadSchema:              t.ResultSchema(),
		PartitionIDs:            t.GetPartitionIDs(),
		ConsistencyLevel:        t.GetConsistencyLevel(),
		GuaranteeTimestamp:      t.GetGuaranteeTimestamp(),
		RetainedPlans:           t.queryViewPlans,
		IsIterator:              t.isIterator,
		CollectionTTLTimestamps: t.GetCollectionTtlTimestamps(),
		EntityTTLPhysicalTime:   t.GetEntityTtlPhysicalTime(),
	}
	if binding.DBName == "" {
		binding.DBName = t.request.GetDbName()
	}
	if binding.ResolvedCollectionName == "" {
		binding.ResolvedCollectionName = t.request.GetCollectionName()
	}
	if binding.RetainedPlans == nil {
		binding.BarrierMVCC = t.GetMvccTimestamp()
	}
	if t.isIterator && t.request.GetGuaranteeTimestamp() == 0 {
		binding.SessionTs = t.GetMvccTimestamp()
	}
	return binding
}

func searchLayout(t *SearchTask) frame.SearchLayout {
	layout := frame.CompiledSearchPlan{Request: t.SearchRequest}.Layout()
	if layout.IsAdvanced {
		rewritten := t.subSearchScoresRewritten()
		layout.Scores = make([]frame.ScoreInfo, len(layout.SubReqs))
		for i := range layout.Scores {
			layout.Scores[i].ScoreRewritten = scoreRewrittenAt(rewritten, i)
		}
	} else {
		layout.Scores = []frame.ScoreInfo{{ScoreRewritten: chain.QueryNodeChainsWriteScore(t.request.GetFunctionChains())}}
	}
	return layout
}

func newPipeline(name string, t *SearchTask) (*pipeline, error) {
	pk, err := t.schema.GetPkField()
	if err != nil {
		return nil, err
	}
	schema := t.schema.CollectionSchema
	p := &pipeline{
		name:        name,
		layout:      searchLayout(t),
		subSearches: t.hybridSubSearchInfos,
		meta: frame.ExecutionMeta{
			Binding:          t.searchReadBinding(),
			Plans:            t.queryViewPlans,
			ChannelSnapshots: t.queryChannelsTs,
			FeatureBits:      t.reducedFeatureBits,
			ScanCost:         t.storageCost, RelatedDataSize: t.relatedDataSize,
			IsTopkReduce:       t.isTopkReduce,
			IsRecallEvaluation: t.isRecallEvaluation,
		},
		reduce: frame.SearchReduceSpec{
			Schema:       schema,
			PKType:       pk.GetDataType(),
			QueryInfos:   t.queryInfos,
			CollectionID: t.GetCollectionID(),
			PartitionIDs: t.GetPartitionIDs(),
			ReduceOffset: t.GetOffset(),
			Aggregation:  t.aggCtx != nil,
		},
		organize:     frame.OrganizeFieldsSpec{Schema: schema, PrimaryField: pk, CollectionID: t.GetCollectionID()},
		agg:          t.aggCtx,
		projection:   frame.SearchProjectSpec{Schema: schema, TranslatedOutputFields: t.translatedOutputFields},
		roundDecimal: -1,
		traceEnabled: t.traceEnabled,
	}
	var info *planpb.QueryInfo
	if len(t.queryInfos) > 0 {
		info = t.queryInfos[0]
	}
	// Iterators round after encoding the cursor from the unrounded distance.
	if !p.layout.IsAdvanced && !t.isIterator && info != nil {
		p.roundDecimal = info.GetRoundDecimal()
	}
	if name == searchWithOrderByPipe {
		p.reduce.ReduceOffset = 0
		groupID := info.GetGroupByFieldId()
		if ids := info.GetGroupByFieldIds(); len(ids) > 0 {
			groupID = ids[0]
		}
		p.order = &frame.OrderBySpec{
			Fields:         t.orderByFields,
			GroupByFieldID: groupID,
			GroupSize:      info.GetGroupSize(),
			Limit:          t.GetTopk() - t.GetOffset(),
			Offset:         t.GetOffset(),
		}
	}
	switch name {
	case searchWithRequeryPipe, searchWithOrderByPipe, searchWithRerankRequeryPipe, hybridSearchWithRequeryPipe, hybridSearchWithRequeryAndRerankByFieldDataPipe:
		p.requery, err = newRequeryOperator(t, p.meta.Binding)
		if err != nil {
			return nil, err
		}
	}
	if p.layout.IsAdvanced || name == searchWithRerankPipe || name == searchWithRerankRequeryPipe {
		p.rerank, err = searchRerankSpec(t)
		if err != nil {
			return nil, err
		}
	}
	return p, nil
}

func searchRerankSpec(t *SearchTask) (*frame.RerankSpec, error) {
	spec := &frame.RerankSpec{
		Schema:      t.schema.CollectionSchema,
		NQ:          t.GetNq(),
		DBName:      t.request.GetDbName(),
		GroupScorer: getGroupScorerStr(t.request.GetSearchParams()),
	}
	if len(t.GetSubReqs()) > 0 {
		rank := t.rankParams
		spec.Limit, spec.Offset, spec.RoundDecimal = rank.limit, rank.offset, rank.roundDecimal
		spec.GroupByField, spec.GroupSize = rank.GetGroupByFieldName(), rank.groupSize
	} else {
		info := t.queryInfos[0]
		// Ordinary search already applied offset during reduction.
		spec.Limit, spec.RoundDecimal = t.GetTopk(), info.GetRoundDecimal()
		spec.GroupByField, spec.GroupSize = resolveFieldName(spec.Schema, info.GetGroupByFieldId()), info.GetGroupSize()
	}
	return bindRerankMeta(spec, t.rerankMeta)
}

func bindRerankMeta(spec *frame.RerankSpec, meta rerankMeta) (*frame.RerankSpec, error) {
	switch m := meta.(type) {
	case *funcScoreRerankMeta:
		spec.FunctionScore = m.funcScore
	case *functionChainRerankMeta:
		spec.Chain = m.repr
	case *legacyRerankMeta:
		spec.LegacyParams = m.legacyParams
	default:
		return nil, merr.WrapErrFunctionFailedMsg("rerank operator: unsupported rerankMeta type %T", meta)
	}
	spec.InputPlan = meta.GetInputPlan()
	return spec, nil
}

func (p *pipeline) runBatch(ctx context.Context, span trace.Span, parts []*internalpb.SearchResults, cost segcore.StorageCost) (*frame.SearchFrame, segcore.StorageCost, error) {
	batch := &frame.SearchBatch{ExecutionMeta: p.meta, SearchLayout: p.layout, Results: parts}
	for _, part := range parts {
		batch.FeatureBits |= part.GetFeatureBits()
	}
	graph, input := searchInput(batch, cost, p.traceEnabled)
	id := dag.NodeID(searchReduceOp)
	if p.layout.IsAdvanced {
		id = hybridSearchReduceOp
	}
	reduced := addSearchNode(graph, nodes.SearchReduceNode(id, input, p.reduce))
	return p.run(ctx, span, graph, reduced, cost)
}

// runFromReduced continues a streaming reduction without decoding shards,
// restoring distances, or applying the reduction window a second time.
func (p *pipeline) runFromReduced(ctx context.Context, span trace.Span, reduced []*milvuspb.SearchResults, infos []searchScoreInfo, cost segcore.StorageCost) (*frame.SearchFrame, segcore.StorageCost, error) {
	if len(reduced) != len(infos) || len(reduced) != max(1, len(p.layout.SubReqs)) {
		return nil, cost, merr.WrapErrServiceInternal("reduced Search results do not match pipeline inputs")
	}
	f := &frame.SearchFrame{ExecutionMeta: p.meta, SearchLayout: p.layout, Results: make([]*schemapb.SearchResultData, len(reduced))}
	f.Scores = infos
	for i, r := range reduced {
		if r.GetResults() == nil {
			return nil, cost, merr.WrapErrServiceInternalMsg("missing reduced Search result %d", i)
		}
		f.Results[i] = nodes.WithFieldNames(p.reduce.Schema, r.GetResults())
		f.AllSearchCount += r.GetResults().GetAllSearchCount()
	}
	graph, input := searchInput(f, cost, p.traceEnabled)
	return p.run(ctx, span, graph, input, cost)
}

type searchGraph struct {
	dag.Builder
	inputs       []dag.InputValue
	traceEnabled bool
	traceIDs     []dag.NodeID
}

// The scan itself ran outside this graph. Publish its cost once, upstream
// of both the rank and retained-read branches.
func searchInput[T *frame.SearchBatch | *frame.SearchFrame](value T, cost segcore.StorageCost, tracing bool) (*searchGraph, dag.Ref[T]) {
	g := &searchGraph{traceEnabled: tracing}
	input := dag.AddInput[T](&g.Builder, "input")
	initial := dag.AddInput[segcore.StorageCost](&g.Builder, "initial_cost")
	g.inputs = []dag.InputValue{input.Bind(value), initial.Bind(cost)}
	source := dag.NewFuncNode(dag.NodeSpec{ID: "scan", Kind: frame.KindScan}.WithDeps(input, initial), func(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[T], error) {
		v, err := dag.MustRead(in, input)
		if err != nil {
			return dag.Result[T]{}, err
		}
		delta, err := dag.MustRead(in, initial)
		if err != nil {
			return dag.Result[T]{}, err
		}
		return dag.Continue(v, delta), nil
	})
	return g, dag.Add(&g.Builder, source)
}

func addSearchNode[T *frame.SearchFrame | *frame.FieldBatch](g *searchGraph, node dag.Node[T]) dag.Ref[T] {
	ref := dag.Add(&g.Builder, node)
	if g.traceEnabled {
		g.traceIDs = append(g.traceIDs, ref.NodeID())
	}
	return ref
}

func (p *pipeline) suffix(g *searchGraph, reduced dag.Ref[*frame.SearchFrame]) dag.Ref[*frame.SearchFrame] {
	if p.agg != nil {
		return addSearchNode(g, nodes.SearchAggNode("agg", reduced, p.agg, p.reduce.Schema, p.roundDecimal))
	}
	if p.layout.IsAdvanced {
		reduced = addSearchNode(g, nodes.ElementCollapseNode("element_best_collapse", reduced, p.subSearches))
	}
	result := reduced
	var fields dag.Ref[*frame.FieldBatch]
	beforeRank := p.name == hybridSearchWithRequeryAndRerankByFieldDataPipe
	if beforeRank {
		fields = addSearchNode(g, nodes.RetainedRequeryNode(requeryOp, reduced, p.requery.outputFieldNames, p.requery.read))
		result = addSearchNode(g, nodes.OrganizeFieldsNode("organize_rank_data", reduced, fields, p.organize))
	}
	if p.rerank != nil {
		if p.rerank.Chain != nil {
			result = addSearchNode(g, nodes.FunctionChainNode(rerankOp, result, *p.rerank))
		} else {
			result = addSearchNode(g, nodes.ScoreRerankNode(rerankOp, result, *p.rerank))
		}
	}
	switch {
	case beforeRank:
		result = addSearchNode(g, nodes.OrganizeFieldsNode("organize_result", result, fields, p.organize))
	case p.requery != nil:
		fields = addSearchNode(g, nodes.RetainedRequeryNode(requeryOp, result, p.requery.outputFieldNames, p.requery.read))
		result = addSearchNode(g, nodes.OrganizeFieldsNode(organizeOp, result, fields, p.organize))
	case p.layout.IsAdvanced:
		result = addSearchNode(g, nodes.HybridAssembleNode("hybrid_assemble", reduced, result, p.reduce.CollectionID, frame.InferElementLevelHybrid(p.subSearches)))
	case p.rerank != nil:
		fields = addSearchNode(g, nodes.ReducedFieldExtractFunc("reduced_fields", reduced))
		result = addSearchNode(g, nodes.OrganizeFieldsNode(organizeOp, result, fields, p.organize))
	}
	if p.order != nil {
		result = addSearchNode(g, nodes.SearchOrderByNode("order_by", result, *p.order))
	}
	if p.highlight != nil {
		result = addSearchNode(g, nodes.HighlightNode("highlight", result, *p.highlight))
	}
	if p.project {
		result = addSearchNode(g, nodes.SearchProjectNode(endOp, result, p.projection))
	}
	return result
}

func (p *pipeline) run(ctx context.Context, span trace.Span, g *searchGraph, reduced dag.Ref[*frame.SearchFrame], cost segcore.StorageCost) (*frame.SearchFrame, segcore.StorageCost, error) {
	mlog.Debug(ctx, "SearchPipeline run", mlog.String("pipeline", p.name))
	if span != nil {
		ctx = trace.ContextWithSpan(ctx, span)
	}
	out := p.suffix(g, reduced)
	outputs := g.traceIDs
	if !slices.Contains(outputs, out.NodeID()) {
		outputs = append(outputs, out.NodeID())
	}
	graph, err := g.Build(outputs...)
	if err != nil {
		return nil, cost, err
	}
	executor := dag.NewExecutor(dag.ExecConfig{Tracer: otel.Tracer(typeutil.ProxyRole), TraceEnabled: p.traceEnabled, CostMerger: frame.StorageCostMerger})
	run, err := executor.Run(ctx, graph, g.inputs...)
	if err != nil {
		mlog.Error(ctx, "SearchPipeline run failed", mlog.String("pipeline", p.name), mlog.Err(err))
		return nil, cost, err
	}
	f, err := dag.MustRead(run, out)
	if err != nil {
		return nil, cost, err
	}
	if p.traceEnabled {
		tr := newPipelineTrace(true)
		for i, id := range g.traceIDs {
			tr.traceOutput(id, run.Outputs[i])
		}
		tr.LogIfEnabled(ctx, p.name)
	}
	if p.project && p.roundDecimal >= 0 {
		rounded := *f
		rounded.Results = []*schemapb.SearchResultData{frame.CopySearchData(f.Results[0])}
		nodes.RoundSearchScores(rounded.Results[0], p.roundDecimal)
		f = &rounded
	}
	return f, run.Cost.(segcore.StorageCost), nil
}
