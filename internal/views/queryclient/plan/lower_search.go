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
	"cmp"
	"context"
	"slices"

	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (l lowerer) search(p path) (dag.Ref[*frame.SearchResponse], error) {
	var zero dag.Ref[*frame.SearchResponse]
	policy := p.vector.ExecutionPolicy()
	optimized := p.vector.AllowOptimizedSearch || policy.Fallback.Enabled
	recovery := l.env.Recovery
	if recovery != nil && recovery.disableOptimization {
		policy.Fallback.Enabled, optimized = false, false
	}
	limit := p.expectedLimit()
	if policy.Fallback.Enabled && limit <= 0 {
		return zero, merr.WrapErrServiceInternalMsg("fallback requires a positive final search limit")
	}
	if (policy.Fallback.Enabled || policy.Recall.Allowed) && l.env.Executor == nil {
		return zero, merr.WrapErrServiceInternalMsg("search policy requires a nested executor")
	}
	if p.fetch != nil && (p.fetch.Mode == FetchRetainedBeforeRerank || p.fetch.Mode == FetchRetainedAfterRerank) && l.env.RequeryFunc == nil {
		return zero, merr.WrapErrServiceInternalMsg("missing retained search reader")
	}
	if p.highlight != nil && l.env.Analyzer == nil && l.env.Semantic == nil {
		return zero, merr.WrapErrServiceInternalMsg("highlight requires an analyzer or semantic highlighter")
	}
	if recovery != nil && recovery.recall != nil {
		return l.resumeRecall(p, recovery.recall)
	}
	plan, err := l.env.compileSearch(p, optimized, false)
	if err != nil {
		return zero, err
	}
	var packed dag.Ref[*frame.PackedPlaceholder]
	if p.embed != nil || l.env.CachedEmbedding != nil || policy.Fallback.Enabled || policy.Recall.Allowed {
		packed = l.embedding(p, plan)
	}
	final := l.searchOutput(p, plan, limit)
	var hits dag.Ref[*frame.SearchFrame]
	if policy.Fallback.Enabled {
		hits = l.withFallback(p, plan, packed, final)
	} else {
		hits = l.searchCore(p, plan, packed)
	}
	if policy.Recall.Allowed {
		hits = l.withRecall(p, hits, packed, policy.Recall.Requested, final)
	}
	return l.finishSearch(final, hits), nil
}

func (p path) expectedLimit() int64 {
	if !p.vector.IsAdvanced {
		return p.vector.TopK - p.vector.Offset
	}
	if fallback := p.vector.Fallback; fallback != nil && fallback.ExpectedLimit > 0 {
		return fallback.ExpectedLimit
	}
	if p.rank != nil {
		return p.rank.Spec.Limit
	}
	return p.vector.TopK - p.vector.Offset
}

func (e LowerEnv) compileSearch(p path, opt, recall bool) (frame.CompiledSearchPlan, error) {
	s := p.vector
	if e.BuildSearchPlan == nil {
		return frame.CompiledSearchPlan{}, merr.WrapErrServiceInternalMsg("missing search plan builder")
	}
	plan, err := e.BuildSearchPlan(opt, recall, s)
	if err != nil {
		return plan, err
	}
	if plan.Request == nil {
		return plan, merr.WrapErrServiceInternalMsg("missing search request")
	}
	req := frame.CopySearchRequest(plan.Request)
	if s.IsAdvanced != (len(req.SubReqs) > 0) || len(s.SubPartitionIDs) > 0 && len(s.SubPartitionIDs) != len(req.SubReqs) {
		return plan, merr.WrapErrServiceInternalMsg("search sub-request and partition layouts do not match")
	}
	req.IsTopkReduce, req.IsRecallEvaluation = opt, recall
	req.IsAdvanced, req.CollectSearchReadUsage = s.IsAdvanced, s.CollectReadUsage
	req.PartitionIDs = e.partitions(s.PartitionIDs, req.PartitionIDs)
	req.Topk, req.Offset = s.TopK, s.Offset
	req.GroupByFieldIds, req.GroupSize = s.GroupByFieldIDs, s.GroupSize
	for i, sub := range req.SubReqs {
		if len(s.SubPartitionIDs) > 0 {
			sub.PartitionIDs = s.SubPartitionIDs[i]
		} else if s.PartitionIDs != nil || sub.PartitionIDs == nil {
			sub.PartitionIDs = req.PartitionIDs
		}
	}
	plan.Request, plan.Binding, plan.OrderBy = req, e.Binding, p.order != nil
	plan.ReduceStreamChunkBytes = cmp.Or(e.ReduceStreamChunkBytes, plan.ReduceStreamChunkBytes)
	plan.MaxOutputSize = cmp.Or(e.MaxOutputSize, plan.MaxOutputSize)
	if s.Scores != nil {
		plan.Scores = s.Scores
	}
	if s.QueryInfos != nil {
		plan.Reduce.QueryInfos = s.QueryInfos
	}
	plan.Reduce.Schema = cmp.Or(s.Schema, e.Binding.ReadSchema)
	plan.Reduce.PKType = newCatalog(plan.Reduce.Schema).primary.GetDataType()
	plan.Reduce.CollectionID = s.CollectionID
	plan.Reduce.PartitionIDs = req.PartitionIDs
	plan.Reduce.ReduceOffset = s.ReduceOffset
	plan.Reduce.Aggregation = s.IsAggregation
	if e.OnCompiled != nil {
		e.OnCompiled(e.Binding, req, plan.Reduce.QueryInfos)
	}
	return plan, nil
}

func (l lowerer) embedding(p path, plan frame.CompiledSearchPlan) dag.Ref[*frame.PackedPlaceholder] {
	if l.env.CachedEmbedding != nil || p.embed == nil {
		return constant(l.b, l.id("cached_embedding"), l.env.CachedEmbedding)
	}
	id := p.embed.ID()
	if ref, ok := l.embeddings[id]; ok {
		return ref
	}
	source := constant(l.b, l.id("request"), plan.Request)
	ref := dag.Add(l.b, nodes.EmbeddingNode{ID: l.id("embedding"), Input: source, Binding: plan.Binding, QueryFieldIDs: p.embed.QueryFieldIDs})
	l.embeddings[id] = ref
	return ref
}

// Only candidates are produced here. Both policy branches stop before any
// highlight RPC, user projection or wire conversion.
func (l lowerer) searchCore(p path, plan frame.CompiledSearchPlan, packed dag.Ref[*frame.PackedPlaceholder]) dag.Ref[*frame.SearchFrame] {
	c := searchCore{lowerer: l}
	scan := nodes.BatchSearchScanNode{ID: l.id("scan"), Plan: plan, Placeholder: packed, Scanner: l.env.Scanner}
	var reduced dag.Ref[*frame.SearchFrame]
	if l.env.EnableReduceStream && !p.vector.CollectReadUsage {
		reduced = c.add(nodes.StreamSearchNode(scan))
	} else {
		batch := dag.Add(l.b, scan)
		name := "search_reduce"
		if p.vector.IsAdvanced {
			name = "hybrid_search_reduce"
		}
		reduced = c.add(nodes.SearchReduceNode(l.id(name), batch, plan.Reduce))
	}
	if agg := p.agg; agg != nil {
		return c.finish(c.add(nodes.SearchAggNode(l.id("agg"), reduced, agg.AggCtx, agg.Schema, agg.RoundDecimal)), true)
	}
	if p.collapse != nil {
		reduced = c.add(nodes.ElementCollapseNode(l.id("element_best_collapse"), reduced, p.collapse.SubSearches))
	}
	result := reduced
	var shared dag.Ref[*frame.FieldBatch]
	if f := p.fetch; f != nil && f.Mode == FetchRetainedBeforeRerank {
		result, shared = c.requery("organize_rank_data", result, f)
	}
	if rank := p.rank; rank != nil {
		rerank := nodes.ScoreRerankNode
		if rank.Spec.Chain != nil {
			rerank = nodes.FunctionChainNode
		}
		result = c.add(rerank(l.id("rerank"), result, rank.Spec))
	}
	if f := p.fetch; f != nil {
		switch f.Mode {
		case FetchRetainedBeforeRerank:
			result = c.add(nodes.OrganizeFieldsNode(l.id("organize_result"), result, shared, f.Organize))
		case FetchRetainedAfterRerank:
			result, _ = c.requery("organize", result, f)
		case FetchHybridAssemble:
			elementLevel := frame.InferElementLevelHybrid(p.vector.SubSearches)
			if p.rank != nil {
				elementLevel = elementLevel || p.rank.ElementLevel
			}
			result = c.add(nodes.HybridAssembleNode(l.id("hybrid_assemble"), reduced, result, p.vector.CollectionID, elementLevel))
		case FetchReducedExtract:
			fields := dag.Add(l.b, nodes.ReducedFieldExtractFunc(l.id("reduced_fields"), reduced))
			traceStage(&c, fields.NodeID(), fields)
			result = c.add(nodes.OrganizeFieldsNode(l.id("organize"), result, fields, f.Organize))
		}
	}
	if p.order != nil {
		result = c.add(nodes.SearchOrderByNode(l.id("order_by"), result, p.order.SearchOrder))
	}
	return c.finish(result, false)
}

type searchCore struct {
	lowerer
	ids    []dag.NodeID
	refs   []dag.Dependency
	values []func(dag.Inputs) any
}

func (c *searchCore) add(n dag.Node[*frame.SearchFrame]) dag.Ref[*frame.SearchFrame] {
	ref := dag.Add(c.b, n)
	traceStage(c, ref.NodeID(), ref)
	return ref
}

func traceStage[T any](c *searchCore, id dag.NodeID, ref dag.Ref[T]) {
	if c.env.TraceEnabled && c.env.OnTrace != nil {
		c.ids = append(c.ids, id)
		c.refs = append(c.refs, ref)
		c.values = append(c.values, func(in dag.Inputs) any { v, _ := dag.MustRead(in, ref); return v })
	}
}

func (c *searchCore) finish(result dag.Ref[*frame.SearchFrame], publish bool) dag.Ref[*frame.SearchFrame] {
	if len(c.refs) == 0 {
		return result
	}
	id := c.id("trace")
	if publish {
		id = c.id("trace_result")
	}
	spec := dag.NodeSpec{ID: id, Kind: frame.KindControl}.WithDeps(c.refs...)
	return dag.Add(c.b, dag.NewFuncNode(spec, func(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
		hits, err := dag.MustRead(in, result)
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
		trace := &frame.SearchTrace{}
		if hits.Trace != nil {
			trace.IDs = slices.Clone(hits.Trace.IDs)
			trace.Values = slices.Clone(hits.Trace.Values)
		}
		trace.IDs = append(trace.IDs, c.ids...)
		for _, read := range c.values {
			trace.Values = append(trace.Values, read(in))
		}
		out := *hits
		out.Trace = trace
		if publish {
			c.env.OnTrace(ctx, "search", trace.IDs, trace.Values)
			out.Trace = nil
		}
		return dag.Continue(&out), nil
	}))
}

// A field batch may feed two organizers. Carry its cost on the same edge so
// flat searches can attach it once to the winning frame without consulting
// the whole run (which may also contain a ground-truth scan).
type retainedRead struct {
	fields *frame.FieldBatch
	cost   segcore.StorageCost
}

func (c *searchCore) requery(name string, hits dag.Ref[*frame.SearchFrame], f *LogicalFetchFields) (dag.Ref[*frame.SearchFrame], dag.Ref[*frame.FieldBatch]) {
	read := nodes.RetainedRequeryNode(c.id("requery"), hits, f.Fields, c.env.RequeryFunc)
	paid := dag.Add(c.b, dag.NewFuncNode(read.Spec(), func(ctx context.Context, ec *dag.ExecContext, in dag.Inputs) (dag.Result[retainedRead], error) {
		r, err := read.Run(ctx, ec, in)
		cost, _ := r.Cost.(segcore.StorageCost)
		return dag.Result[retainedRead]{Output: retainedRead{r.Output, cost}, Action: r.Action, Cost: r.Cost, Profile: r.Profile}, err
	}))
	fields := dag.Add(c.b, mapNode(c.id("fetched_fields"), paid, func(v retainedRead) *frame.FieldBatch { return v.fields }))
	traceStage(c, paid.NodeID(), fields)
	organize := nodes.OrganizeFieldsNode(c.id(name), hits, fields, f.Organize)
	aligned := c.add(dag.NewFuncNode(organize.Spec().WithDeps(paid), func(ctx context.Context, ec *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
		r, err := organize.Run(ctx, ec, in)
		if err != nil {
			return r, err
		}
		v, err := dag.MustRead(in, paid)
		if err != nil {
			return r, err
		}
		out := *r.Output
		out.ScanCost.ScannedTotalBytes += v.cost.ScannedTotalBytes
		out.ScanCost.ScannedRemoteBytes += v.cost.ScannedRemoteBytes
		return dag.Continue(&out), nil
	}))
	return aligned, fields
}

func (l lowerer) projection(p path, plan frame.CompiledSearchPlan) (frame.SearchProjectSpec, frame.SearchWireSpec) {
	project := p.project
	wire := project.SearchWire
	wire.OnReduced = l.env.OnReduced
	if wire.QueryInfos == nil {
		wire.QueryInfos = plan.Reduce.QueryInfos
	}
	if wire.MetricType == "" {
		wire.MetricType = p.vector.MetricType
	}
	spec := project.SearchProject
	spec.Schema = cmp.Or(spec.Schema, p.vector.Schema, l.env.Binding.ReadSchema)
	fields := newCatalog(spec.Schema)
	if spec.Output != nil {
		wire.Output = *spec.Output
	}
	if wire.Output.PrimaryField == nil {
		wire.Output.PrimaryField = fields.primary
	}
	if wire.Output.CollectionName == "" {
		wire.Output.CollectionName = l.env.Binding.ResolvedCollectionName
	}
	if wire.Output.UserOutputFields == nil {
		wire.Output.UserOutputFields = project.UserOutputFields
	}
	// SearchProjectNode restores the PK from hit identities. Never read or
	// emit it twice, even when the caller provided unnormalized user names.
	pk := wire.Output.PrimaryField.GetName()
	withoutPK := func(names []string) []string {
		if !slices.Contains(names, pk) {
			return names
		}
		wire.Output.IncludePrimaryKey = true
		return slices.DeleteFunc(slices.Clone(names), func(name string) bool { return name == pk })
	}
	wire.Output.UserOutputFields = withoutPK(wire.Output.UserOutputFields)
	if spec.TranslatedOutputFields == nil {
		spec.TranslatedOutputFields = project.TranslatedOutputFields
	}
	if spec.TranslatedOutputFields == nil {
		// A retained read requests individual dynamic keys. Projection sees
		// their single physical JSON column, while the wire keeps user names.
		for _, col := range project.KeepCols {
			name := fields.physicalName(col)
			if !slices.Contains(spec.TranslatedOutputFields, name) {
				spec.TranslatedOutputFields = append(spec.TranslatedOutputFields, name)
			}
		}
	}
	spec.TranslatedOutputFields = withoutPK(spec.TranslatedOutputFields)
	spec.Output = &wire.Output
	return spec, wire
}

// Output descriptors belong to the selected candidate page, even if a
// ground-truth read subsequently needs a refreshed schema.
type searchOutput struct {
	project               frame.SearchProjectSpec
	wire                  frame.SearchWireSpec
	highlight             *frame.HighlightSpec
	aggregation, advanced bool
	limit                 int64
}

func (l lowerer) searchOutput(p path, plan frame.CompiledSearchPlan, limit int64) searchOutput {
	project, wire := l.projection(p, plan)
	out := searchOutput{project: project, wire: wire, aggregation: p.project.IsSearchAgg, advanced: p.vector.IsAdvanced, limit: limit}
	if h := p.highlight; h != nil {
		spec := h.Spec
		spec.Analyzer, spec.Semantic = l.env.Analyzer, l.env.Semantic
		out.highlight = &spec
	}
	return out
}

func (l lowerer) finishSearch(output searchOutput, hits dag.Ref[*frame.SearchFrame]) dag.Ref[*frame.SearchResponse] {
	if !output.aggregation {
		c := searchCore{lowerer: l}
		if output.highlight != nil {
			hits = c.add(nodes.HighlightNode(l.id("highlight"), hits, *output.highlight))
		}
		hits = c.finish(c.add(nodes.SearchProjectNode(l.id("end"), hits, output.project)), true)
	}
	finalize := nodes.SearchWireFinalizeNode{ID: l.id("search_wire"), Input: hits, Wire: output.wire}
	if !output.advanced {
		return dag.Add(l.b, finalize)
	}
	// Hybrid top-k belongs to each sub-request. Projection only sees the
	// scan layout, so use the final rank window for the response annotation.
	return dag.Add(l.b, dag.NewFuncNode(finalize.Spec(), func(ctx context.Context, ec *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchResponse], error) {
		r, err := finalize.Run(ctx, ec, in)
		if err != nil {
			return r, err
		}
		out := *r.Output
		out.ResultSizeInsufficient = frame.InsufficientSearchHits(out.Result.GetResults().GetTopks(), output.limit)
		return dag.Continue(&out), nil
	}))
}
