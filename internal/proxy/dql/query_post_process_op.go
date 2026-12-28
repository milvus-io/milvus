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

package dql

import (
	"context"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func newPostProcessOperator(plan *chain.QueryPostProcessPlan) queryutil.Operator {
	return queryutil.NewLambdaOperator("post_process", func(ctx context.Context, _ trace.Span, inputs ...any) ([]any, error) {
		ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "PostProcessOperator")
		defer sp.End()

		result := inputs[0].(*internalpb.RetrieveResults)
		rows := typeutil.GetSizeOfIDs(result.GetIds())
		if rows == 0 {
			return []any{result}, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, merr.Wrap(err, "run Query PostProcess")
		}
		fc := plan.Chain
		if fc == nil {
			return nil, merr.WrapErrServiceInternalMsg("PostProcess plan is missing compiled chain")
		}
		mlog.Debug(ctx, "executing Query PostProcess", mlog.Int("rows", rows), mlog.Int("outputs", len(plan.OutputColumns)))

		inputDF, err := chain.FromRetrieveResults(result, memory.DefaultAllocator, plan.Repr, plan.Projection)
		if err != nil {
			return nil, err
		}
		defer inputDF.Release()

		outputDF, err := fc.ExecuteWithOptions(ctx, chain.ExecuteOptions{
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
		merged, err := queryutil.MergeRetrievePostProcessResults(result, indices, isIdentity, computed)
		if err != nil {
			return nil, err
		}
		return []any{merged}, nil
	})
}
