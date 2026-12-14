package frontend

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SearchScan binds shard results to the precise plans that selected them.
// Streaming reduction fills Candidates only after all streams have joined.
type SearchScan[S any] struct {
	Snapshot   S
	Rows       []*internalpb.SearchResults
	Candidates *Candidates
}

// SearchOutput carries the final response alongside the flags of its own scan.
type SearchOutput[S any] struct {
	Snapshot     S
	Result       *milvuspb.SearchResults
	Insufficient bool
	Delta        dag.Delta
}

func mapSearch[I, O any](out dag.Ref[O], in dag.Ref[I], apply func(context.Context, I) (O, error)) dag.Node {
	return dag.Map(out, in, func(ctx context.Context, v I) (dag.Artifact[O], error) {
		r, e := apply(ctx, v)
		return dag.Artifact[O]{Value: r}, e
	})
}

func RunSearch[S any](ctx context.Context, p *SearchPlan, scan func(context.Context, *internalpb.SearchRequest) (dag.Artifact[*SearchScan[S]], error), refill func(context.Context, S, *schemapb.IDs, []string) (dag.Artifact[[]*schemapb.FieldData], error)) (*SearchOutput[S], error) {
	embedded := dag.Port[*internalpb.SearchRequest]("Embedding")
	scanned := dag.Port[*SearchScan[S]]("SearchScan")
	reduced := dag.Port[*Candidates]("SearchReduce")
	nodes := []dag.Node{
		dag.Source(embedded, func(ctx context.Context) (dag.Artifact[*internalpb.SearchRequest], error) {
			req, err := p.Embed(ctx)
			return dag.Artifact[*internalpb.SearchRequest]{Value: req}, err
		}),
		dag.Map(scanned, embedded, scan),
		mapSearch(reduced, scanned, func(ctx context.Context, s *SearchScan[S]) (*Candidates, error) {
			if s.Candidates != nil {
				return s.Candidates, nil
			}
			if p.IsAdvanced {
				op, err := newHybridSearchReduceOperator(p)
				if err != nil {
					return nil, err
				}
				return op.run(ctx, s.Rows)
			}
			op, err := newSearchReduceOperator(p)
			if err != nil {
				return nil, err
			}
			return op.run(ctx, s.Rows)
		}),
	}
	candidates := reduced
	if p.IsAdvanced {
		candidates = dag.Port[*Candidates]("CollapseElementHits")
		nodes = append(nodes, mapSearch(candidates, reduced, func(ctx context.Context, c *Candidates) (*Candidates, error) {
			op, err := newElementBestCollapseOperator(p)
			if err != nil {
				return nil, err
			}
			hits, err := op.run(ctx, c.Results, c.Scores)
			return &Candidates{hits, c.Scores}, err
		}))
	}
	result := dag.Port[*milvuspb.SearchResults]("Rank")
	ranked := result
	var fields dag.Ref[[]*schemapb.FieldData]
	var names []string
	// Aggregation produces buckets without flat hits to rerank, refill or sort.
	rerank := p.aggCtx == nil && p.rerankMeta != nil
	orderBy := p.aggCtx == nil && len(p.orderByFields) > 0
	needFields := p.needRequery || orderBy
	if needFields {
		var err error
		names, err = p.requeryOutputFields()
		if err != nil {
			return nil, err
		}
	}
	retained := func(out dag.Ref[[]*schemapb.FieldData], ids dag.Ref[*schemapb.IDs]) dag.Node {
		return dag.Join(out, scanned, ids, func(ctx context.Context, s *SearchScan[S], ids *schemapb.IDs) (dag.Artifact[[]*schemapb.FieldData], error) {
			if typeutil.GetSizeOfIDs(ids) == 0 {
				return dag.Artifact[[]*schemapb.FieldData]{}, nil
			}
			return refill(ctx, s.Snapshot, ids, names)
		})
	}
	rerankFields := p.IsAdvanced && rerank && len(p.rerankMeta.GetInputFieldIDs()) > 0
	if rerankFields {
		ids := dag.Port[*schemapb.IDs]("CandidateIDs")
		fields = dag.Port[[]*schemapb.FieldData]("RetainedCandidateFields")
		rankedInput := dag.Port[*Candidates]("BindRerankFields")
		nodes = append(nodes, mapSearch(ids, candidates, func(_ context.Context, c *Candidates) (*schemapb.IDs, error) { return mergeIDs(c.Results) }), retained(fields, ids),
			dag.Join(rankedInput, candidates, fields, func(ctx context.Context, c *Candidates, f []*schemapb.FieldData) (dag.Artifact[*Candidates], error) {
				ids := make([]*schemapb.IDs, len(c.Results))
				for i, r := range c.Results {
					ids[i] = r.GetResults().GetIds()
				}
				op, err := newOrganizeOperator(p)
				if err != nil {
					return dag.Artifact[*Candidates]{}, err
				}
				op.copyFields = true
				data, err := op.run(ctx, f, ids)
				if err != nil {
					return dag.Artifact[*Candidates]{}, err
				}
				hits := make([]*milvuspb.SearchResults, len(c.Results))
				for i, r := range c.Results {
					hits[i] = proto.CloneOf(r)
					hits[i].Results.FieldsData = data[i]
				}
				return dag.Artifact[*Candidates]{Value: &Candidates{hits, c.Scores}}, nil
			}))
		candidates = rankedInput
	}
	nodes = append(nodes, mapSearch(result, candidates, func(ctx context.Context, c *Candidates) (*milvuspb.SearchResults, error) {
		if p.aggCtx != nil {
			op, err := newAggregateOperator(p)
			if err != nil {
				return nil, err
			}
			return op.run(ctx, c.Results, c.Scores)
		}
		if rerank {
			op, err := newRerankOperator(p)
			if err != nil {
				return nil, err
			}
			return op.run(ctx, c.Results, c.Scores)
		}
		// Identity rank borrows the result. Mutating stages clone their input.
		return c.Results[0], nil
	}))
	// ORDER BY applies pagination after gathering. Only check the winning page.
	checkAtGather := needFields && !orderBy
	if needFields || rerank {
		filled := dag.Port[*milvuspb.SearchResults]("Organize")
		if p.IsAdvanced && !needFields {
			nodes = append(nodes, dag.Join(filled, result, candidates, func(ctx context.Context, r *milvuspb.SearchResults, c *Candidates) (dag.Artifact[*milvuspb.SearchResults], error) {
				op, err := newHybridAssembleOperator(p)
				if err != nil {
					return dag.Artifact[*milvuspb.SearchResults]{}, err
				}
				v, err := op.run(ctx, c.Results, proto.CloneOf(r))
				return dag.Artifact[*milvuspb.SearchResults]{Value: v}, err
			}))
		} else {
			if !rerankFields {
				fields = dag.Port[[]*schemapb.FieldData]("ResultFields")
				if needFields {
					ids := dag.Port[*schemapb.IDs]("WinningIDs")
					nodes = append(nodes, mapSearch(ids, result, func(_ context.Context, r *milvuspb.SearchResults) (*schemapb.IDs, error) {
						return mergeIDs([]*milvuspb.SearchResults{r})
					}), retained(fields, ids))
				} else {
					nodes = append(nodes, mapSearch(fields, reduced, func(_ context.Context, c *Candidates) ([]*schemapb.FieldData, error) {
						return c.Results[0].GetResults().GetFieldsData(), nil
					}))
				}
			}
			nodes = append(nodes, dag.Join(filled, result, fields, func(ctx context.Context, r *milvuspb.SearchResults, f []*schemapb.FieldData) (dag.Artifact[*milvuspb.SearchResults], error) {
				op, err := newOrganizeOperator(p)
				if err != nil {
					return dag.Artifact[*milvuspb.SearchResults]{}, err
				}
				op.copyFields = true
				if checkAtGather {
					op.projection = p
				}
				data, err := op.run(ctx, f, []*schemapb.IDs{r.GetResults().GetIds()})
				if err != nil {
					return dag.Artifact[*milvuspb.SearchResults]{}, err
				}
				v := proto.CloneOf(r)
				v.Results.FieldsData = data[0]
				return dag.Artifact[*milvuspb.SearchResults]{Value: v}, nil
			}))
		}
		result = filled
	}
	if orderBy {
		sorted := dag.Port[*milvuspb.SearchResults]("OrderBy")
		nodes = append(nodes, mapSearch(sorted, result, func(ctx context.Context, r *milvuspb.SearchResults) (*milvuspb.SearchResults, error) {
			op, err := newOrderByOperator(p)
			if err != nil {
				return nil, err
			}
			return op.run(ctx, proto.CloneOf(r))
		}))
		result = sorted
	}
	if p.highlighter != nil {
		highlighted := dag.Port[*milvuspb.SearchResults]("Highlight")
		nodes = append(nodes, mapSearch(highlighted, result, func(ctx context.Context, r *milvuspb.SearchResults) (*milvuspb.SearchResults, error) {
			return p.highlighter.Apply(ctx, p, proto.CloneOf(r))
		}))
		result = highlighted
	}
	final := dag.Port[*milvuspb.SearchResults]("Finalize")
	nodes = append(nodes, dag.Join(final, result, reduced, func(ctx context.Context, r *milvuspb.SearchResults, c *Candidates) (dag.Artifact[*milvuspb.SearchResults], error) {
		if !checkAtGather && p.aggCtx == nil {
			if err := p.checkOutputSize(r.GetResults().GetIds(), r.GetResults().GetFieldsData(), nil); err != nil {
				return dag.Artifact[*milvuspb.SearchResults]{}, err
			}
		}
		r = proto.CloneOf(r)
		if p.aggCtx == nil {
			op, err := newEndOperator(p)
			if err != nil {
				return dag.Artifact[*milvuspb.SearchResults]{}, err
			}
			if _, err = op.run(ctx, r, aggregatedAllSearchCount(c.Results)); err != nil {
				return dag.Artifact[*milvuspb.SearchResults]{}, err
			}
		}
		metricType := p.GetMetricType()
		if len(c.Scores) > 0 && c.Scores[0].MetricType != "" {
			metricType = c.Scores[0].MetricType
		}
		err := p.finalize(ctx, r, metricType)
		return dag.Artifact[*milvuspb.SearchResults]{Value: r}, err
	}))
	exits := []dag.Output{final, scanned}
	traceValue, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(PipelineTraceKey, p.request.GetSearchParams())
	traced := strings.EqualFold(traceValue, "true")
	if traced {
		exits = append(exits, reduced, ranked)
		if needFields {
			exits = append(exits, fields)
		}
	}
	graph, err := dag.Compile(nodes, exits...)
	if err != nil {
		return nil, err
	}
	outcome, err := graph.Run(ctx)
	if err != nil {
		return nil, err
	}
	value, err := dag.Get(outcome, final)
	if err != nil {
		return nil, err
	}
	successful, err := dag.Get(outcome, scanned)
	if err != nil {
		return nil, err
	}
	if traced {
		trace := searchTrace{}
		c, _ := dag.Get(outcome, reduced)
		name := "search_reduce"
		if p.IsAdvanced {
			name = "hybrid_search_reduce"
		}
		for i, r := range c.Results {
			trace.result(fmt.Sprintf("%s[%d]", name, i), r, false)
		}
		if rerank {
			r, _ := dag.Get(outcome, ranked)
			trace.result("rerank", r, true)
		}
		if needFields {
			retained, _ := dag.Get(outcome, fields)
			trace.fields("requery", retained)
		}
		trace.result("end", value, true)
		trace.log(ctx, name)
	}
	insufficient := false
	if p.aggCtx == nil {
		for _, k := range value.Results.Topks {
			if k < p.Topk-p.Offset {
				insufficient = true
				break
			}
		}
	}
	return &SearchOutput[S]{Snapshot: successful.Snapshot, Result: value, Insufficient: insufficient, Delta: outcome.Delta}, nil
}
