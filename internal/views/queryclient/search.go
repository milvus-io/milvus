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

	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (c *viewQueryClient) Search(ctx context.Context, req *SearchRequest) (*frame.SearchResponse, error) {
	if err := req.validateSearch(false); err != nil {
		return nil, err
	}
	c = c.withTrace(req.TraceEnabled)
	kind := searchRead
	report := frame.ExecutionReport{PlanName: "search"}
	if typeutil.GetSizeOfIDs(req.IDs) > 0 {
		// Resolve the source vectors before applying the ANN predicate.
		kind, report.PlanName = QueryRead, "search_by_pk"
	}
	var response *frame.SearchResponse
	var recovery plan.SearchRecovery
	_, err := c.runWithPolicy(ctx, readPolicy{
		readSpec: readSpec{ReadRequest: &req.ReadRequest, kind: kind},
		build: func(ctx context.Context, _ int, b *boundRead) (dag.Attempt, error) {
			// Policy events span the read, even when a view refresh interrupts
			// fallback or ground truth. The page belongs to this attempt only.
			var compact *frame.SearchResponse
			var lookupCost segcore.StorageCost
			env := c.lowerEnv(b, req.Wire)
			var discarded frame.DiscardedSearchPages
			if req.Observer.OnReport != nil {
				env.Discarded = &discarded
			}
			env.Recovery, env.TraceEnabled = &recovery, req.TraceEnabled
			env.OnFallback = func(short bool) {
				report.FallbackTriggered, report.FallbackInsufficient = true, short
			}
			env.OnRecall = func() { report.RecallEvaluated = true }
			if trace := req.Observer.OnTrace; env.TraceEnabled && trace != nil {
				env.OnTrace = func(ctx context.Context, _ string, ids []dag.NodeID, values []any) {
					trace(ctx, searchTraceName(ids), ids, values)
				}
			}
			var logical *plan.LogicalGraph
			var err error
			if kind == QueryRead {
				env.OnPackedSearch = func(r *frame.SearchResponse) { compact = r }
				logical, err = c.searchByPK(b, req, &env, &lookupCost)
			} else {
				logical, env, err = c.searchPlan(ctx, b, req, env)
			}
			if err != nil {
				return dag.Attempt{}, err
			}
			physical, err := lowerPlan(logical, env, &report)
			if err != nil {
				return dag.Attempt{}, err
			}
			return dag.Attempt{Graph: physical.Graph, Decode: func(run *dag.RunResult) error {
				r, err := dag.MustRead(run, physical.Outputs[0].Search)
				if err != nil {
					return err
				}
				response = searchResult(r, report, run.Trace, lookupCost)
				if kind == searchRead {
					compact = response
				} else if compact != nil {
					// Expose the compact ANN page with the same cost and report.
					page := *response
					page.Result = compact.Result
					compact = &page
				}
				return nil
			}, OnFinish: func() {
				if observe := req.Observer.OnReport; observe != nil {
					snapshot := report
					if response != nil {
						snapshot = response.Report
						snapshot.Response = compact
					}
					snapshot.Discarded = discarded
					observe(ctx, snapshot)
				}
			}}, nil
		},
	})
	if err != nil {
		return nil, err
	}
	if meter := querymeter.SearchUsageFromContext(ctx); meter != nil {
		meter.SetResultSchema(response.Binding.ReadSchema)
	}
	return response, nil
}

// A PK lookup can produce a compact ANN page and an expanded logical
// result. Only the selected page and lookup contribute to response cost.
// The run cost also includes discarded candidates and ground truth.
func searchResult(r *frame.SearchResponse, report frame.ExecutionReport, trace *dag.ExecutionTrace, lookupCost segcore.StorageCost) *frame.SearchResponse {
	out := *r
	out.ScanCost.ScannedTotalBytes += lookupCost.ScannedTotalBytes
	out.ScanCost.ScannedRemoteBytes += lookupCost.ScannedRemoteBytes
	report.FeatureBits, report.ScanCost, report.Trace = out.FeatureBits, out.ScanCost, trace
	report.FallbackInsufficient = report.FallbackTriggered && out.ResultSizeInsufficient
	out.Report = report
	return &out
}

func (c *viewQueryClient) searchPlan(ctx context.Context, b *boundRead, req *SearchRequest, env plan.LowerEnv) (*plan.LogicalGraph, plan.LowerEnv, error) {
	b, opt := b.forPlan(ctx)
	t, err := c.prepareSearch(ctx, b, req)
	if err != nil {
		return nil, env, err
	}
	t.bind(ctx, b)
	env.Binding, env.OptimizeContext = b.ReadBinding, opt
	env.BuildSearchPlan, env.RequeryFunc = t.compileSearch, t.fetchFields
	env.OnCompiled = req.Observer.OnCompiled
	logical, err := t.logicalSearch(b, &env)
	return logical, env, err
}

// Keep the existing Proxy diagnostic labels. These are derived from the
// executed operators and never select or assemble a plan.
func searchTraceName(ids []dag.NodeID) string {
	requery := slices.Contains(ids, "requery")
	if slices.Contains(ids, "element_best_collapse") {
		name := "hybridSearch"
		if requery {
			name += "WithRequery"
			if slices.Contains(ids, "organize_rank_data") {
				name += "AndRerankByData"
			}
		}
		return name + "Pipe"
	}
	switch {
	case slices.Contains(ids, "agg"):
		return "searchWithAgg"
	case slices.Contains(ids, "order_by"):
		return "searchWithOrderBy"
	case slices.Contains(ids, "rerank"):
		if requery {
			return "searchWithRerankRequery"
		}
		return "searchWithRerank"
	case requery:
		return "searchWithRequery"
	default:
		return "search"
	}
}
