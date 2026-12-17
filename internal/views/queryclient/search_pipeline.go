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
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/searchutil/agg"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (t *searchCompiler) subSearchScoresRewritten() []bool {
	rewritten := make([]bool, len(t.request.SubRequests))
	for index, subReq := range t.request.SubRequests {
		rewritten[index] = chain.QueryNodeChainsWriteScore(subReq.FunctionChains)
	}
	return rewritten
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

// Batch and streaming scans share this suffix after reduction.
type pipeline struct {
	name         string
	layout       frame.SearchLayout
	reduce       frame.SearchReduceSpec
	subSearches  []frame.HybridSubSearchInfo
	agg          *agg.SearchAggregationContext
	rerank       *frame.RerankSpec
	requery      *FieldFetchPlan
	organize     frame.OrganizeFieldsSpec
	order        *frame.OrderBySpec
	highlight    *frame.HighlightSpec
	project      bool
	projection   frame.SearchProjectSpec
	roundDecimal int64
}

func newBuiltInPipeline(t *searchCompiler) (*pipeline, error) {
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

func newSearchPipeline(t *searchCompiler) (*pipeline, error) {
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

func searchLayout(t *searchCompiler) frame.SearchLayout {
	layout := frame.CompiledSearchPlan{Request: t.SearchRequest}.Layout()
	if layout.IsAdvanced {
		rewritten := t.subSearchScoresRewritten()
		layout.Scores = make([]frame.ScoreInfo, len(layout.SubReqs))
		for i := range layout.Scores {
			layout.Scores[i].ScoreRewritten = scoreRewrittenAt(rewritten, i)
		}
	} else {
		layout.Scores = []frame.ScoreInfo{{ScoreRewritten: chain.QueryNodeChainsWriteScore(t.request.FunctionChains)}}
	}
	return layout
}

func newPipeline(name string, t *searchCompiler) (*pipeline, error) {
	pk, err := t.schema.GetPkField()
	if err != nil {
		return nil, err
	}
	schema := t.schema.CollectionSchema
	p := &pipeline{
		name:        name,
		layout:      searchLayout(t),
		subSearches: t.hybridSubSearchInfos,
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
		p.requery, err = t.fieldFetchPlan()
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

func searchRerankSpec(t *searchCompiler) (*frame.RerankSpec, error) {
	spec := &frame.RerankSpec{
		Schema:      t.schema.CollectionSchema,
		NQ:          t.GetNq(),
		DBName:      t.request.DBName,
		GroupScorer: MaxScorer,
	}
	if group := t.request.GroupBy; group != nil && group.Scorer != "" {
		spec.GroupScorer = group.Scorer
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

type searchGraph struct {
	traceRefs   []dag.Dependency
	traceValues []func(dag.Inputs) any
	dag.Builder
	traceEnabled bool
	traceIDs     []dag.NodeID
}

func addSearchNode[T *frame.SearchFrame | *frame.FieldBatch](g *searchGraph, node dag.Node[T]) dag.Ref[T] {
	ref := dag.Add(&g.Builder, node)
	if g.traceEnabled {
		g.traceIDs = append(g.traceIDs, ref.NodeID())
		g.traceRefs = append(g.traceRefs, ref)
		g.traceValues = append(g.traceValues, func(in dag.Inputs) any { v, _ := dag.MustRead(in, ref); return v })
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
		fields = addSearchNode(g, nodes.RetainedRequeryNode(requeryOp, reduced, p.requery.OutputFields, p.requery.read))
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
		fields = addSearchNode(g, nodes.RetainedRequeryNode(requeryOp, result, p.requery.OutputFields, p.requery.read))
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

func scoreRewrittenAt(rewritten []bool, index int) bool {
	return index < len(rewritten) && rewritten[index]
}
