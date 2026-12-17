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

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (l lowerer) pkLookup(lookup *LogicalLookup) dag.Ref[*frame.QueryResponse] {
	if ref, ok := l.lookups[lookup.ID()]; ok {
		return ref
	}
	spec := dag.NodeSpec{ID: l.id("lookup"), Kind: frame.KindRequery}
	ref := dag.Add(l.b, dag.NewFuncNode(spec, func(ctx context.Context, _ *dag.ExecContext, _ dag.Inputs) (dag.Result[*frame.QueryResponse], error) {
		result, err := l.env.LookupQuery(ctx, lookup)
		if err != nil {
			return dag.Result[*frame.QueryResponse]{}, err
		}
		if meter := querymeter.SearchUsageFromContext(ctx); meter != nil && result.ReadUsage != nil {
			if err := meter.AddRead(result.ReadUsage); err != nil {
				return dag.Result[*frame.QueryResponse]{}, err
			}
		}
		if recovery := l.env.Recovery; recovery != nil && recovery.recall == nil {
			recovery.LookupCost = result.ScanCost
		}
		return dag.Continue(result, result.ScanCost), nil
	}))
	l.lookups[lookup.ID()] = ref
	return ref
}

func (l lowerer) searchByPK(lookup *LogicalLookup) (dag.Ref[*frame.SearchResponse], error) {
	if l.env.Executor == nil || l.env.LookupQuery == nil || l.env.BuildPackedSearch == nil {
		return dag.Ref[*frame.SearchResponse]{}, merr.WrapErrServiceInternalMsg("search by PK requires lookup, packed search builder and executor")
	}
	var saved *recallCheckpoint
	if r := l.env.Recovery; r != nil {
		saved = r.recall
	}
	targets := []dag.NodeID{l.id("main")}
	if saved == nil {
		targets = append(targets, l.id("expand"))
	}
	pack := dag.Add(l.b, nodes.PackPlaceholderNode{
		ID: l.id("pack"), Input: l.pkLookup(lookup), IDs: lookup.IDs, PrimaryField: lookup.PrimaryField,
		FieldToFetch: lookup.TargetField, BM25: lookup.BM25, EmptyTarget: l.id("empty"), NormalTargets: targets,
	})
	empty := dag.Add(l.b, nodes.NewEmptySearchResponseFunc(l.id("empty"), pack))
	main := dag.Add(l.b, dag.NestedQueryNode(dag.NodeSpec{ID: l.id("main"), Kind: frame.KindControl}.WithDeps(pack), l.env.Executor,
		func(ctx context.Context, in dag.Inputs) (*dag.Graph, dag.Ref[*frame.SearchResponse], error) {
			packed, err := dag.MustRead(in, pack)
			if err != nil {
				return nil, dag.Ref[*frame.SearchResponse]{}, err
			}
			return l.env.packedSearch(ctx, packed)
		}))
	layout := pack
	if saved != nil {
		// A fresh lookup affects only ground truth. Even if it finds no
		// vectors, finish and expand the original winner in its own layout.
		page := l.emptyRecall(saved, empty)
		main = dag.Add(l.b, dag.MergeExactlyOne(dag.NodeSpec{ID: l.id("recall_page"), Kind: frame.KindControl}, page, main))
		layout = constant(l.b, l.id("primary_layout"), &frame.PackedPlaceholder{OrigNQ: int64(len(saved.valid)), ValidData: saved.valid})
	}
	hits := dag.Add(l.b, mapNode(l.id("hits"), main, func(r *frame.SearchResponse) *milvuspb.SearchResults { return r.Result }))
	expanded := dag.Add(l.b, nodes.ExpandNullVectorsNode{ID: l.id("expand"), Input: hits, Packed: layout})
	spec := dag.NodeSpec{ID: l.id("with_hits"), Kind: frame.KindShape}.WithDeps(main, expanded)
	withHits := dag.Add(l.b, dag.NewFuncNode(spec, func(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchResponse], error) {
		resp, err := dag.MustRead(in, main)
		if err != nil {
			return dag.Result[*frame.SearchResponse]{}, err
		}
		out := *resp
		out.Result, err = dag.MustRead(in, expanded)
		if err == nil && l.env.OnPackedSearch != nil {
			l.env.OnPackedSearch(resp)
		}
		return dag.Continue(&out), err
	}))
	if saved != nil {
		return withHits, nil
	}
	noHits := dag.Add(l.b, mapNode(l.id("no_hits"), empty, func(r *milvuspb.SearchResults) *frame.SearchResponse {
		return &frame.SearchResponse{ExecutionMeta: frame.ExecutionMeta{Binding: l.env.Binding}, Result: r}
	}))
	return dag.Add(l.b, dag.MergeExactlyOne(dag.NodeSpec{ID: l.id("merge"), Kind: frame.KindControl}, noHits, withHits)), nil
}

func (l lowerer) emptyRecall(saved *recallCheckpoint, empty dag.Ref[*milvuspb.SearchResults]) dag.Ref[*frame.SearchResponse] {
	truth := dag.Add(l.b, mapNode(l.id("empty_truth"), empty, func(r *milvuspb.SearchResults) *frame.SearchFrame {
		return &frame.SearchFrame{Results: []*schemapb.SearchResultData{r.Results}}
	}))
	primary := constant(l.b, l.id("recall_primary"), saved.winner)
	annotated := dag.Add(l.b, nodes.RecallComputeNode{
		ID: l.id("recall_compute"), Primary: primary, GroundTruth: truth, PrimaryValid: saved.valid,
	})
	return l.finishSearch(saved.output, annotated)
}

// Only the packed placeholder knows the actual NQ. The inner plan therefore
// goes through the same optimizer and lowerer after the NULL shortcut.
func (e LowerEnv) packedSearch(ctx context.Context, packed *frame.PackedPlaceholder) (*dag.Graph, dag.Ref[*frame.SearchResponse], error) {
	var zero dag.Ref[*frame.SearchResponse]
	logical, inner, err := e.BuildPackedSearch(ctx, packed)
	if err != nil {
		return nil, zero, err
	}
	if inner.Executor == nil {
		inner.Executor = e.Executor
	}
	if inner.Binding == nil {
		inner.Binding = e.Binding
	}
	inner.pkValid = packed.ValidData
	inner.OptimizeContext.Context = ctx
	optimized, err := Optimize(logical, inner.OptimizeContext)
	if err != nil {
		return nil, zero, err
	}
	lowered, err := Lower(optimized, inner)
	if err != nil {
		return nil, zero, err
	}
	if len(lowered.Outputs) != 1 || lowered.Outputs[0].Search.NodeID() == "" {
		return nil, zero, merr.WrapErrServiceInternalMsg("packed search requires a single search output")
	}
	return lowered.Graph, lowered.Outputs[0].Search, nil
}
