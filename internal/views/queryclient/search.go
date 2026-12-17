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
	"cmp"
	"context"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// A successful result may require one more physical search. Keep only values
// that belong to the current binding. A schema refresh starts from the user's
// original inputs, while disabling optimized search is irreversible.
type searchExecution struct {
	client           *viewQueryClient
	req              *SearchRequest
	bound            *boundRead
	routed           *searchCompiler
	optimized        bool
	fallback         bool
	primary          *frame.SearchResponse
	result           *frame.SearchResponse
	packed, embedded *frame.PackedPlaceholder
}

func (c *viewQueryClient) Search(ctx context.Context, req *SearchRequest) (*frame.SearchResponse, error) {
	s, err := c.newSearchExecution(req, false)
	if err != nil {
		return nil, err
	}
	policy := readPolicy{
		readSpec:   readSpec{ReadRequest: &req.ReadRequest, kind: searchRead, predicates: s.route},
		RetryHooks: req.RetryHooks, build: s.build, onSuccess: s.onSuccess,
	}
	if typeutil.GetSizeOfIDs(req.IDs) > 0 {
		// The lookup selects the source vectors before the ANN predicate is
		// applied. Route the ANN scan after packing, using the same snapshot.
		policy.kind, policy.predicates = QueryRead, nil
	}
	_, err = c.runWithPolicy(ctx, policy)
	// Even a failed or budget-limited fallback counts as a retry. The normal
	// success callback has already reported it before scheduling recall.
	s.finishFallback(err == nil && s.result.ResultSizeInsufficient)
	if err != nil {
		return nil, err
	}
	if s.primary != nil {
		if err := computeRecall(s.primary.Result.GetResults(), s.result.Result.GetResults()); err != nil {
			return nil, err
		}
		s.result = s.primary
	}
	if meter := querymeter.SearchUsageFromContext(ctx); meter != nil {
		meter.SetResultSchema(s.result.Binding.ReadSchema)
	}
	return s.result, nil
}

func (s *searchExecution) compiler() *searchCompiler {
	req := *s.req
	req.SubRequests = slices.Clone(req.SubRequests)
	return &searchCompiler{client: s.client, request: &req, analyzer: s.client.cfg.AnalyzerClient}
}

func (s *searchExecution) route(ctx context.Context, meta *CollectionMetadata) ([]*planpb.Expr, error) {
	t := s.compiler()
	if err := t.prepare(ctx, meta); err != nil {
		return nil, err
	}
	s.routed = t
	return t.predicates, nil
}

// Partition routing already compiled the predicates and chose their fields.
// Reuse that exact compiler once, and only against the matching schema.
func (s *searchExecution) prepare(ctx context.Context, meta *CollectionMetadata) (*searchCompiler, error) {
	t := s.routed
	s.routed = nil
	if t != nil && t.schema == meta.Schema {
		return t, nil
	}
	t = s.compiler()
	if err := t.prepare(ctx, meta); err != nil {
		return nil, err
	}
	return t, nil
}

func (s *searchExecution) build(ctx context.Context, _ int, b *boundRead) (dag.Attempt, error) {
	if b != s.bound {
		// A refresh invalidates all schema-dependent inputs. A successful
		// primary page remains the reference while the ground truth retries.
		s.bound, s.packed, s.embedded = b, nil, nil
	}
	if typeutil.GetSizeOfIDs(s.req.IDs) > 0 {
		return s.buildPK(ctx, b)
	}
	t, err := s.prepare(ctx, b.collection)
	if err != nil {
		return dag.Attempt{}, err
	}
	t.bind(ctx, b, s.optimized && s.primary == nil, s.primary != nil)
	graph, out, err := t.graph(b, s.embedded)
	return s.attempt(ctx, graph, out, dag.Ref[*frame.PackedPlaceholder]{}), err
}

func (s *searchExecution) attempt(ctx context.Context, graph *dag.Graph, out dag.Ref[searchOutcome], pack dag.Ref[*frame.PackedPlaceholder]) dag.Attempt {
	return dag.Attempt{Graph: graph, Decode: func(run *dag.RunResult) error {
		value, err := dag.MustRead(run, out)
		if err != nil {
			return err
		}
		result := *value.response
		if cost, ok := run.Cost.(segcore.StorageCost); ok {
			result.ScanCost = cost
		}
		if pack.NodeID() != "" {
			s.packed, err = dag.MustRead(run, pack)
			if err != nil {
				return err
			}
		}
		s.result, s.embedded = &result, value.embedded
		if o := s.req.Observer.OnAttempt; o != nil && (s.packed == nil || !s.packed.AllNull()) {
			o(ctx, &result)
		}
		if value.expanded != nil {
			// Physical metrics use the compact ANN page. The logical caller
			// and recall computation see a slot for every input primary key.
			logical := result
			logical.Result = value.expanded
			s.result = &logical
		}
		return nil
	}}
}

func (s *searchExecution) finishFallback(insufficient bool) {
	if !s.fallback {
		return
	}
	s.fallback = false
	if o := s.req.Observer.OnFallback; o != nil {
		o(insufficient)
	}
}

func (s *searchExecution) onSuccess(_ context.Context, _ *dag.RunResult) (bool, error) {
	if s.primary != nil {
		return false, nil
	}
	s.finishFallback(s.result.ResultSizeInsufficient)
	if s.optimized && s.result.ResultSizeInsufficient && s.result.IsTopkReduce && paramtable.Get().AutoIndexConfig.EnableResultLimitCheck.GetAsBool() {
		s.optimized, s.fallback = false, true
		return true, nil
	}
	if len(s.req.SubRequests) == 0 && (s.req.RecallEvaluation || s.result.IsRecallEvaluation) && (s.packed == nil || !s.packed.AllNull()) {
		s.primary = s.result
		if o := s.req.Observer.OnRecall; o != nil {
			o()
		}
		return true, nil
	}
	return false, nil
}

type searchOutcome struct {
	response *frame.SearchResponse
	embedded *frame.PackedPlaceholder
	expanded *milvuspb.SearchResults
}

func searchValue[T any](b *dag.Builder, id dag.NodeID, value T) dag.Ref[T] {
	return dag.Add(b, dag.NewFuncNode(dag.NodeSpec{ID: id, Kind: frame.KindControl}, func(context.Context, *dag.ExecContext, dag.Inputs) (dag.Result[T], error) {
		return dag.Continue(value), nil
	}))
}

func (t *searchCompiler) graph(b *boundRead, cache *frame.PackedPlaceholder) (*dag.Graph, dag.Ref[searchOutcome], error) {
	p, err := newSearchPipeline(t)
	if err != nil {
		return nil, dag.Ref[searchOutcome]{}, err
	}
	req := t.request
	output := frame.SearchOutputSpec{
		PrimaryField: t.schema.PkField, CollectionName: req.CollectionName,
		UserOutputFields: t.userOutputFields, IncludePrimaryKey: t.userRequestedPkFieldExplicitly,
	}
	p.projection.Output = &output
	g := &searchGraph{traceEnabled: req.TraceEnabled && req.Observer.OnTrace != nil}
	var packed dag.Ref[*frame.PackedPlaceholder]
	if cache != nil {
		packed = searchValue(&g.Builder, "cached_embedding", cache)
	} else {
		source := searchValue(&g.Builder, "request", t.SearchRequest)
		ids := make([]int64, len(t.queryInfos))
		for i, info := range t.queryInfos {
			ids[i] = info.GetQueryFieldId()
		}
		packed = dag.Add(&g.Builder, nodes.EmbeddingNode{ID: "embedding", Input: source, Binding: b.ReadBinding, QueryFieldIDs: ids})
	}
	cfg := paramtable.Get()
	plan := frame.CompiledSearchPlan{
		Request: t.SearchRequest, Binding: b.ReadBinding, Scores: p.layout.Scores, OrderBy: p.order != nil,
		Reduce: p.reduce, OnScanned: req.Observer.OnScanned, ReduceStreamChunkBytes: cfg.ProxyCfg.ReduceStreamChunkBytes.GetAsInt(),
		MaxOutputSize: cmp.Or(req.Wire.MaxOutputSize, cfg.QuotaConfig.MaxOutputSize.GetAsInt64()),
	}
	scan := nodes.BatchSearchScanNode{ID: "scan", Plan: plan, Placeholder: packed, Scanner: LegacyScanner{LegacyClient: t.client.legacy}, Classify: b.classify}
	var reduced dag.Ref[*frame.SearchFrame]
	if !req.CollectReadUsage && cfg.ProxyCfg.EnableReduceStream.GetAsBool() {
		reduced = addSearchNode(g, nodes.StreamSearchNode(scan))
	} else {
		batch := dag.Add(&g.Builder, scan)
		id := dag.NodeID(searchReduceOp)
		if p.layout.IsAdvanced {
			id = hybridSearchReduceOp
		}
		reduced = addSearchNode(g, nodes.SearchReduceNode(id, batch, p.reduce))
	}
	final := p.suffix(g, reduced)
	wire := frame.SearchWireSpec{
		WireSpec: frame.WireSpec{
			IsIterator: b.IsIterator, GuaranteeTimestamp: req.Time.GuaranteeTimestamp,
			SessionTs: b.SessionTs, Timezone: t.resolvedTimezoneStr, TimeFields: req.Wire.TimeFields, OnReduced: req.Wire.OnReduced,
			MeasureReturnedBytes: req.Wire.MeasureReturnedBytes,
		}, Output: output, QueryInfos: t.queryInfos, MetricType: t.MetricType,
		LegacyGroupByWire: req.Wire.LegacyGroupByWire, Raw: req.Wire.Raw,
	}
	response := dag.Add(&g.Builder, nodes.SearchWireFinalizeNode{ID: "search_wire", Input: final, Wire: wire})
	limit := t.Topk - t.Offset
	if t.IsAdvanced {
		limit = t.rankParams.limit
	}
	spec := dag.NodeSpec{ID: "result", Kind: frame.KindControl}.WithDeps(response, packed).WithDeps(g.traceRefs...)
	result := dag.Add(&g.Builder, dag.NewFuncNode(spec, func(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[searchOutcome], error) {
		r, err := dag.MustRead(in, response)
		if err != nil {
			return dag.Result[searchOutcome]{}, err
		}
		ph, err := dag.MustRead(in, packed)
		if err != nil {
			return dag.Result[searchOutcome]{}, err
		}
		if g.traceEnabled {
			values := make([]any, len(g.traceValues))
			for i, read := range g.traceValues {
				values[i] = read(in)
			}
			req.Observer.OnTrace(ctx, p.name, g.traceIDs, values)
		}
		out := *r
		out.ResultSizeInsufficient = t.aggCtx == nil && frame.InsufficientSearchHits(r.Result.GetResults().GetTopks(), limit)
		return dag.Continue(searchOutcome{response: &out, embedded: ph}), nil
	}))
	graph, err := g.Build(result.NodeID())
	return graph, result, err
}
