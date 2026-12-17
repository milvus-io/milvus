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

package nodes

import (
	"context"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// QueryPostProcessNode executes a compiled PostProcess function chain on a
// plain query frame after pagination and field completion, returning a new
// frame envelope while keeping the input frame immutable.
func QueryPostProcessNode(id dag.NodeID, input dag.Ref[*frame.QueryFrame], plan *chain.QueryPostProcessPlan) dag.Node[*frame.QueryFrame] {
	spec := dag.NodeSpec{ID: id, Kind: frame.KindCompute}.WithDeps(input)
	return dag.NewFuncNode(spec, func(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.QueryFrame], error) {
		f, err := dag.MustRead(in, input)
		if err != nil {
			return dag.Result[*frame.QueryFrame]{}, err
		}
		if plan == nil {
			return dag.Skip(f), nil
		}
		ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "PostProcessOperator")
		defer sp.End()

		result := f.Result
		rows := typeutil.GetSizeOfIDs(result.GetIds())
		if rows == 0 {
			return dag.Skip(f), nil
		}
		if err := ctx.Err(); err != nil {
			return dag.Result[*frame.QueryFrame]{}, merr.Wrapf(merr.Wrap(err, "run Query PostProcess"), "node [%s] operator failed", id)
		}
		if plan.Chain == nil {
			return dag.Result[*frame.QueryFrame]{}, merr.Wrapf(merr.WrapErrServiceInternalMsg("PostProcess plan is missing compiled chain"), "node [%s] operator failed", id)
		}
		mlog.Debug(ctx, "executing Query PostProcess", mlog.Int("rows", rows), mlog.Int("outputs", len(plan.OutputColumns)))

		merged, err := executeQueryPostProcess(ctx, result, rows, plan, memory.DefaultAllocator)
		if err != nil {
			return dag.Result[*frame.QueryFrame]{}, merr.Wrapf(err, "node [%s] operator failed", id)
		}
		out := *f
		out.Result = merged
		return dag.Continue(&out), nil
	})
}

func executeQueryPostProcess(
	ctx context.Context,
	result *internalpb.RetrieveResults,
	rows int,
	plan *chain.QueryPostProcessPlan,
	alloc memory.Allocator,
) (*internalpb.RetrieveResults, error) {
	inputDF, err := chain.FromRetrieveResults(result, alloc, plan.Repr, plan.Projection)
	if err != nil {
		return nil, err
	}
	defer inputDF.Release()

	outputDF, err := plan.Chain.ExecuteWithOptions(ctx, chain.ExecuteOptions{
		EnableColumnPruning: true,
		Downstream:          chain.DownstreamSpec{RequiredColumns: plan.OutputColumns},
	}, inputDF)
	if outputDF != nil && outputDF != inputDF {
		defer outputDF.Release()
	}
	if err != nil {
		return nil, err
	}
	indices, isIdentity, err := chain.ExtractSourceRowIndices(outputDF, rows)
	if err != nil {
		return nil, err
	}
	computed, err := chain.ExportComputedColumns(outputDF, plan.OutputColumns)
	if err != nil {
		return nil, err
	}
	return queryutil.MergeRetrievePostProcessResults(result, indices, isIdentity, computed)
}
