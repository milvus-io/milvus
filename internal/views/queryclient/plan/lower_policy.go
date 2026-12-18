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

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SearchRecovery is scoped to one serial ReadRunner. Only a real read error
// can carry state into another graph. Never retain schema-bound placeholders
// or re-run a successful branch to make a policy decision.
type SearchRecovery struct {
	// LookupCost belongs to the selected page, even when ground truth
	// requires a new PK lookup on a refreshed binding.
	LookupCost segcore.StorageCost

	disableOptimization bool
	recall              *recallCheckpoint
}

type recallCheckpoint struct {
	winner *frame.SearchFrame
	output searchOutput
	valid  []bool
}

// Snapshot the compact page before dropping it. Only the winner goes through
// highlighting, projection and wire conversion.
func (output searchOutput) pageStats(hits *frame.SearchFrame) *frame.SearchPageStats {
	if len(hits.Results) == 0 || hits.Results[0] == nil {
		// RecallComputeNode owns validation of missing ground truth.
		return nil
	}
	data := frame.CopySearchData(hits.Results[0])
	data.AllSearchCount = hits.AllSearchCount
	data.PrimaryFieldName = output.wire.Output.PrimaryField.GetName()
	page := &milvuspb.SearchResults{Status: merr.Success(), Results: data, CollectionName: output.wire.Output.CollectionName}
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
			pages.Optimized = output.pageStats(hits)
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

func (l lowerer) withRecall(p path, primary dag.Ref[*frame.SearchFrame], packed dag.Ref[*frame.PackedPlaceholder], requested bool, output searchOutput) dag.Ref[*frame.SearchFrame] {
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
	computed := l.evaluateRecall(p, checked, packed, output, nil)
	return dag.Add(l.b, dag.MergeExactlyOne(dag.NodeSpec{ID: mergeID, Kind: frame.KindControl}, checked, computed))
}

func (l lowerer) resumeRecall(p path, saved *recallCheckpoint) (dag.Ref[*frame.SearchResponse], error) {
	plan, err := l.env.compileSearch(p, false, true)
	if err != nil {
		return dag.Ref[*frame.SearchResponse]{}, err
	}
	packed := l.embedding(p, plan)
	winner := constant(l.b, l.id("recall_primary"), saved.winner)
	hits := l.evaluateRecall(p, winner, packed, saved.output, &plan)
	return l.finishSearch(saved.output, hits), nil
}

func (l lowerer) evaluateRecall(p path, primary dag.Ref[*frame.SearchFrame], packed dag.Ref[*frame.PackedPlaceholder], output searchOutput, initial *frame.CompiledSearchPlan) dag.Ref[*frame.SearchFrame] {
	spec := dag.NodeSpec{ID: l.id("recall_gt"), Kind: frame.KindControl}.WithDeps(primary, packed)
	gt := l.branch(spec, p, packed, initial, true)
	valid := l.env.pkValid
	if initial != nil {
		valid = l.env.Recovery.recall.valid
	}
	truth := dag.Add(l.b, dag.NewFuncNode(spec, func(ctx context.Context, ec *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
		if initial == nil && l.env.OnRecall != nil {
			l.env.OnRecall()
		}
		result, err := gt.Run(ctx, ec, in)
		if err == nil && l.env.Discarded != nil {
			l.env.Discarded.GroundTruth = output.pageStats(result.Output)
		}
		if recovery := l.env.Recovery; recovery != nil {
			recovery.recall = nil
			// Inconsistent requery must restart the entire read. A refresh of
			// ground truth alone must preserve the already selected page.
			if errors.IsAny(err, merr.ErrQueryViewNotReady, merr.ErrCollectionNotLoaded) {
				winner, _ := dag.MustRead(in, primary)
				recovery.recall = &recallCheckpoint{winner: winner, output: output, valid: valid}
			}
		}
		return result, err
	}))
	return dag.Add(l.b, nodes.RecallComputeNode{
		ID: l.id("recall_compute"), Primary: primary, GroundTruth: truth,
		PrimaryValid: valid, TruthValid: l.env.pkValid,
	})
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
