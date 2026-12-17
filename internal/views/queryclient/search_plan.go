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
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Each binding gets one compiler. Parsing, routing, explanation and every
// physical branch share the parsed expressions and field selections.
func (c *viewQueryClient) prepareSearch(ctx context.Context, b *boundRead, req *SearchRequest) (*searchCompiler, error) {
	input := *req
	input.SubRequests = slices.Clone(req.SubRequests)
	t := &searchCompiler{client: c, request: &input, binding: b.ReadBinding, analyzer: c.cfg.AnalyzerClient}
	if err := t.prepare(ctx, b.collection); err != nil {
		return nil, err
	}
	return t, nil
}

func (t *searchCompiler) compileSearch(_ bool, _ bool, scan *plan.LogicalVectorScan) (frame.CompiledSearchPlan, error) {
	if err := t.encodePlans(scan.ScanOutputCols); err != nil {
		return frame.CompiledSearchPlan{}, err
	}
	return frame.CompiledSearchPlan{Request: t.SearchRequest, OnScanned: t.request.Observer.OnScanned}, nil
}

func (t *searchCompiler) logicalSearch(b *boundRead, env *plan.LowerEnv) (*plan.LogicalGraph, error) {
	req := t.request
	pk, err := t.schema.GetPkField()
	if err != nil {
		return nil, err
	}
	ids := make([]int64, len(t.queryInfos))
	for i, info := range t.queryInfos {
		ids[i] = info.GetQueryFieldId()
	}
	var builder plan.LogicalBuilder
	embed := builder.Add(plan.LogicalEmbed{
		CollectionID: t.CollectionID, SchemaVersion: t.SchemaVersion, QueryFieldIDs: ids,
	})
	advanced := len(t.SubReqs) > 0
	limit := t.Topk - t.Offset
	if advanced {
		limit = t.rankParams.limit
	}
	current := builder.Add(plan.LogicalVectorScan{
		Input: embed, Schema: t.schema.CollectionSchema, CollectionID: t.CollectionID,
		Predicates: t.predicates, PartitionIDs: b.PartitionIDs, QueryInfos: t.queryInfos,
		TopK: t.Topk, Offset: t.Offset, GroupByFieldIDs: t.GroupByFieldIds, GroupSize: t.GroupSize,
		Scores: searchLayout(t).Scores, MetricType: t.MetricType, SubSearches: t.hybridSubSearchInfos,
		IsAdvanced: advanced, IsAggregation: t.aggCtx != nil, CollectReadUsage: req.CollectReadUsage,
		AllowScanOutputFields: !t.needRequery && len(t.orderByFields) == 0, RequireRetainedRead: t.needRequery,
		AllowOptimizedSearch: req.AllowOptimizedSearch,
		Fallback: &plan.FallbackPolicy{
			Enabled:       req.AllowOptimizedSearch && paramtable.Get().AutoIndexConfig.EnableResultLimitCheck.GetAsBool(),
			ExpectedLimit: limit,
		},
		Recall: &plan.RecallPolicy{Allowed: !advanced, Requested: req.RecallEvaluation},
	})
	if advanced {
		current = builder.Add(plan.LogicalCollapse{Input: current, SubSearches: t.hybridSubSearchInfos})
	}
	if t.aggCtx != nil {
		round := int64(-1)
		if !t.isIterator && len(t.queryInfos) > 0 {
			round = t.queryInfos[0].GetRoundDecimal()
		}
		current = builder.Add(plan.LogicalSearchAgg{
			Input: current, AggCtx: t.aggCtx, Schema: t.schema.CollectionSchema, RoundDecimal: round,
		})
	} else if advanced || t.rerankMeta != nil {
		rank, err := searchRerankSpec(t)
		if err != nil {
			return nil, err
		}
		rerank := plan.LogicalRerank{
			Input: current, Spec: *rank, InputFieldIDs: t.rerankMeta.GetInputFieldIDs(),
			IsHybrid: advanced, ElementLevel: t.hybridElementLevel,
		}
		if !advanced {
			// A single ANN path already returns the ranker's inputs. Its
			// retained read only needs the final page, after reranking.
			rerank.ScanInput = current
		}
		current = builder.Add(rerank)
	}
	if len(t.orderByFields) > 0 {
		var info *planpb.QueryInfo
		if len(t.queryInfos) > 0 {
			info = t.queryInfos[0]
		}
		groupID := info.GetGroupByFieldId()
		if ids := info.GetGroupByFieldIds(); len(ids) > 0 {
			groupID = ids[0]
		}
		current = builder.Add(plan.LogicalSort{Input: current, IsSearch: true, SearchOrder: frame.OrderBySpec{
			Fields: t.orderByFields, GroupByFieldID: groupID, GroupSize: info.GetGroupSize(), Limit: limit, Offset: t.Offset,
		}})
	}
	if h := t.highlighter; h != nil && t.aggCtx == nil {
		spec, err := h.PipelineSpec(t)
		if err != nil {
			return nil, err
		}
		env.Analyzer, env.Semantic = spec.Analyzer, spec.Semantic
		spec.Analyzer, spec.Semantic = nil, nil
		current = builder.Add(plan.LogicalHighlight{
			Input: current, Spec: spec, RequiredFieldIDs: h.FieldIDs(), RequiredFields: h.DynamicFieldNames(),
		})
	}
	current = builder.Add(plan.LogicalProject{
		Input: current, IsSearch: true, HasWire: true, TranslatedOutputFields: t.translatedOutputFields,
		SearchWire: frame.SearchWireSpec{
			WireSpec: req.wireSpec(b, t.resolvedTimezoneStr), QueryInfos: t.queryInfos, MetricType: t.MetricType,
			Output: frame.SearchOutputSpec{
				PrimaryField: pk, CollectionName: req.CollectionName, UserOutputFields: t.userOutputFields,
				IncludePrimaryKey: t.userRequestedPkFieldExplicitly,
			},
			LegacyGroupByWire: req.Wire.LegacyGroupByWire, Raw: req.Wire.Raw,
		},
	})
	return builder.Build(current)
}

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

func scoreRewrittenAt(rewritten []bool, index int) bool {
	return index < len(rewritten) && rewritten[index]
}
