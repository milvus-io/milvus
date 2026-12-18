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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SearchRecovery remembers only whether fallback has already ruled out
// optimization for this read. Each attempt builds its own primary and truth.
type SearchRecovery struct {
	disableOptimization bool
}

// Snapshot the compact page before dropping it. Only the winner goes through
// highlighting, projection and wire conversion.
func pageStats(output frame.SearchOutputSpec, hits *frame.SearchFrame) *frame.SearchPageStats {
	if len(hits.Results) == 0 || hits.Results[0] == nil {
		// RecallComputeNode owns validation of missing ground truth.
		return nil
	}
	data := frame.CopySearchData(hits.Results[0])
	data.AllSearchCount = hits.AllSearchCount
	data.PrimaryFieldName = output.PrimaryField.GetName()
	page := &milvuspb.SearchResults{Status: merr.Success(), Results: data, CollectionName: output.CollectionName}
	return &frame.SearchPageStats{
		ResultDataSize: proto.Size(page), RelatedDataSize: hits.RelatedDataSize, AllSearchCount: hits.AllSearchCount,
	}
}

func (l lowerer) withFallback(p path, plan frame.CompiledSearchPlan, packed dag.Ref[*frame.PackedPlaceholder], output searchOutput) dag.Ref[*frame.SearchFrame] {
	limit := output.limit
	opt := dag.NodeSpec{ID: l.id("opt_search"), Kind: frame.KindControl}.WithDeps(packed)
	primary := dag.Add(l.b, l.branch(opt, p, packed, &plan, false))
	checked := dag.Add(l.b, nodes.SearchFallbackCheckNode{
		ID: l.id("check_limit"), Input: primary, ExpectedLimit: limit, MergeTarget: l.id("merge"), FallbackTarget: l.id("fallback"),
	})
	spec := dag.NodeSpec{ID: l.id("fallback"), Kind: frame.KindControl}.WithDeps(checked, packed)
	fallback := l.branch(spec, p, packed, nil, false)
	retried := dag.Add(l.b, dag.NewFuncNode(spec, func(ctx context.Context, ec *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
		if pages := l.env.Discarded; pages != nil {
			hits, err := dag.MustRead(in, checked)
			if err != nil {
				return dag.Result[*frame.SearchFrame]{}, err
			}
			pages.Optimized = pageStats(output.wire.Output, hits)
		}
		if r := l.env.Recovery; r != nil {
			r.disableOptimization = true
		}
		var short bool
		if notify := l.env.OnFallback; notify != nil {
			defer func() { notify(short) }()
		}
		r, err := fallback.Run(ctx, ec, in)
		if err == nil {
			out := *r.Output
			short = len(out.Results) > 0 && frame.InsufficientSearchHits(out.Results[0].GetTopks(), limit)
			out.ResultSizeInsufficient = short
			r.Output = &out
		}
		return r, err
	}))
	return dag.Add(l.b, dag.MergeExactlyOne(dag.NodeSpec{ID: l.id("merge"), Kind: frame.KindControl}, checked, retried))
}

func (l lowerer) withRecall(p path, primary dag.Ref[*frame.SearchFrame], packed dag.Ref[*frame.PackedPlaceholder], requested bool, output frame.SearchOutputSpec) dag.Ref[*frame.SearchFrame] {
	gtID, computeID, mergeID := l.id("recall_gt"), l.id("recall_compute"), l.id("recall_merge")
	spec := dag.NodeSpec{ID: l.id("recall_check"), Kind: frame.KindControl, JumpTargets: []dag.NodeID{gtID, computeID, mergeID}}.WithDeps(primary)
	checked := dag.Add(l.b, dag.NewFuncNode(spec, func(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
		hits, err := dag.MustRead(in, primary)
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
		if requested || hits.IsRecallEvaluation {
			return dag.Jump(hits, gtID, computeID), nil
		}
		return dag.Jump(hits, mergeID), nil
	}))

	gtSpec := dag.NodeSpec{ID: gtID, Kind: frame.KindControl}.WithDeps(checked, packed)
	gt := l.branch(gtSpec, p, packed, nil, true)
	truth := dag.Add(l.b, dag.NewFuncNode(gtSpec, func(ctx context.Context, ec *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
		if l.env.OnRecall != nil {
			l.env.OnRecall()
		}
		result, err := gt.Run(ctx, ec, in)
		if pages := l.env.Discarded; pages != nil {
			if err == nil {
				pages.GroundTruth = pageStats(output, result.Output)
			} else if hits, readErr := dag.MustRead(in, checked); readErr == nil {
				pages.Primary = pageStats(output, hits)
			}
		}
		return result, err
	}))
	computed := dag.Add(l.b, nodes.RecallComputeNode{ID: computeID, Primary: checked, GroundTruth: truth})
	return dag.Add(l.b, dag.MergeExactlyOne(dag.NodeSpec{ID: mergeID, Kind: frame.KindControl}, checked, computed))
}

// The optimized request is already available to embedding. Other requests
// are compiled lazily, only when their control edge fires. The executor folds
// every child's cost into the parent, but the selected frame owns only its
// own child's total (including any retained field read).
func (l lowerer) branch(spec dag.NodeSpec, p path, packed dag.Ref[*frame.PackedPlaceholder], initial *frame.CompiledSearchPlan, recall bool) dag.Node[*frame.SearchFrame] {
	nested := dag.NestedQueryNode(spec, l.env.Executor, func(_ context.Context, in dag.Inputs) (*dag.Graph, dag.Ref[*frame.SearchFrame], error) {
		var zero dag.Ref[*frame.SearchFrame]
		value, err := dag.MustRead(in, packed)
		if err != nil {
			return nil, zero, err
		}
		var plan frame.CompiledSearchPlan
		if initial != nil {
			plan = *initial
		} else {
			plan, err = l.env.compileSearch(p, false, recall)
			if err != nil {
				return nil, zero, err
			}
		}
		child := lowerer{b: &dag.Builder{}, env: l.env}
		hits := child.searchCore(p, plan, constant(child.b, "cached_embedding", value))
		graph, err := child.b.Build(hits.NodeID())
		return graph, hits, err
	})
	return dag.NewFuncNode(spec, func(ctx context.Context, ec *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
		r, err := nested.Run(ctx, ec, in)
		if err != nil {
			return r, err
		}
		cost, ok := r.Cost.(segcore.StorageCost)
		if !ok {
			return r, merr.WrapErrServiceInternalMsg("nested search returned unexpected storage cost %T", r.Cost)
		}
		out := *r.Output
		out.ScanCost = cost
		r.Output = &out
		return r, nil
	})
}
