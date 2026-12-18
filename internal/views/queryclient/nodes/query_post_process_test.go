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
	"testing"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func postProcessTestInput(pks []int64, matches []int64) *internalpb.RetrieveResults {
	pkField := longs(100, pks...)
	pkField.FieldName = "pk"
	computed := longs(0, matches...)
	computed.FieldName = "matches"
	return &internalpb.RetrieveResults{
		Ids:             &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
		FieldsData:      []*schemapb.FieldData{pkField},
		ComputedResults: []*schemapb.FieldData{computed},
	}
}

func postProcessTestPlan(t *testing.T, ops []*schemapb.FunctionChainOp, outputs []string) *chain.QueryPostProcessPlan {
	t.Helper()
	pb := &schemapb.FunctionChain{
		Name:          "post",
		Stage:         schemapb.FunctionChainStage_FunctionChainStagePostProcess,
		Ops:           ops,
		OutputColumns: outputs,
	}
	plan, err := chain.PrepareQueryPostProcessChain(pb, schema(), chain.RetrieveProjection{})
	require.NoError(t, err)
	return plan
}

func postProcessCombineOp(output, left, right string) *schemapb.FunctionChainOp {
	return &schemapb.FunctionChainOp{
		Op:      "map",
		Outputs: []string{output},
		Expr: &schemapb.FunctionChainExpr{
			Name: "num_combine",
			Args: []*schemapb.FunctionChainExprArg{
				{Arg: &schemapb.FunctionChainExprArg_Column{Column: &schemapb.FunctionChainColumnArg{Name: left}}},
				{Arg: &schemapb.FunctionChainExprArg_Column{Column: &schemapb.FunctionChainColumnArg{Name: right}}},
			},
			Params: map[string]*schemapb.FunctionParamValue{},
		},
	}
}

func TestQueryPostProcessNodeMapSortAndImmutability(t *testing.T) {
	combine := postProcessCombineOp("combined", "pk", "matches")
	plan := postProcessTestPlan(t, []*schemapb.FunctionChainOp{
		combine,
		{Op: "sort", Inputs: []string{"combined"}},
	}, []string{"combined"})

	src := postProcessTestInput([]int64{2, 1, 3}, []int64{20, 10, 5})
	before := proto.Clone(src)
	f := &frame.QueryFrame{
		QueryMeta: frame.QueryMeta{ExecutionMeta: wireMeta()},
		Result:    src,
		Mode:      frame.QueryPlain,
	}

	var b dag.Builder
	in := dag.AddInput[*frame.QueryFrame](&b, "complemented")
	outRef := dag.Add(&b, QueryPostProcessNode("post_process", in, plan))
	got, err := run(t, &b, in.Bind(f), outRef)
	require.NoError(t, err)
	require.NotSame(t, f, got)
	require.Equal(t, []int64{1, 3, 2}, got.Result.GetIds().GetIntId().GetData())
	require.Len(t, got.Result.GetComputedResults(), 2)
	require.Equal(t, "matches", got.Result.GetComputedResults()[0].GetFieldName())
	require.Equal(t, "combined", got.Result.GetComputedResults()[1].GetFieldName())
	require.Equal(t, []float32{10, 15, 40}, got.Result.GetComputedResults()[1].GetScalars().GetFloatData().GetData())
	require.True(t, proto.Equal(before, src))

	// Verify zero Arrow buffer leaks via CheckedAllocator.
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	merged, err := executeQueryPostProcess(t.Context(), src, 3, plan, alloc)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 3, 2}, merged.GetIds().GetIntId().GetData())
	alloc.AssertSize(t, 0)
}

func TestQueryPostProcessNodeSkipAndErrors(t *testing.T) {
	combine := postProcessCombineOp("combined", "pk", "matches")
	plan := postProcessTestPlan(t, []*schemapb.FunctionChainOp{combine}, []string{"combined"})

	t.Run("nil plan skips", func(t *testing.T) {
		f := &frame.QueryFrame{Result: postProcessTestInput([]int64{1}, []int64{2})}
		var b dag.Builder
		in := dag.AddInput[*frame.QueryFrame](&b, "in")
		outRef := dag.Add(&b, QueryPostProcessNode("post_process", in, nil))
		res, err := dag.NewExecutor(dag.ExecConfig{}).Run(t.Context(), graph(t, &b, outRef.NodeID()), in.Bind(f))
		require.NoError(t, err)
		got, err := dag.MustRead(res, outRef)
		require.NoError(t, err)
		require.Same(t, f, got)
	})

	t.Run("empty rows skips", func(t *testing.T) {
		f := &frame.QueryFrame{Result: &internalpb.RetrieveResults{}}
		var b dag.Builder
		in := dag.AddInput[*frame.QueryFrame](&b, "in")
		outRef := dag.Add(&b, QueryPostProcessNode("post_process", in, plan))
		got, err := run(t, &b, in.Bind(f), outRef)
		require.NoError(t, err)
		require.Same(t, f, got)
	})

	t.Run("canceled context", func(t *testing.T) {
		f := &frame.QueryFrame{Result: postProcessTestInput([]int64{1}, []int64{2})}
		var b dag.Builder
		in := dag.AddInput[*frame.QueryFrame](&b, "in")
		outRef := dag.Add(&b, QueryPostProcessNode("post_process", in, plan))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := dag.NewExecutor(dag.ExecConfig{}).Run(ctx, graph(t, &b, outRef.NodeID()), in.Bind(f))
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("missing compiled chain", func(t *testing.T) {
		f := &frame.QueryFrame{Result: postProcessTestInput([]int64{1}, []int64{2})}
		var b dag.Builder
		in := dag.AddInput[*frame.QueryFrame](&b, "in")
		outRef := dag.Add(&b, QueryPostProcessNode("post_process", in, &chain.QueryPostProcessPlan{}))
		_, err := run(t, &b, in.Bind(f), outRef)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.ErrorContains(t, err, "missing compiled chain")
	})

	t.Run("missing input column", func(t *testing.T) {
		src := postProcessTestInput([]int64{1}, []int64{2})
		src.ComputedResults = nil
		f := &frame.QueryFrame{Result: src}
		var b dag.Builder
		in := dag.AddInput[*frame.QueryFrame](&b, "in")
		outRef := dag.Add(&b, QueryPostProcessNode("post_process", in, plan))
		_, err := run(t, &b, in.Bind(f), outRef)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("export and row-count errors", func(t *testing.T) {
		src := postProcessTestInput([]int64{1, 2}, []int64{10, 20})
		alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)

		badExport := *plan
		badExport.OutputColumns = []string{"missing_export"}
		_, err := executeQueryPostProcess(t.Context(), src, 2, &badExport, alloc)
		require.Error(t, err)

		// Mismatched row count triggers ExtractSourceRowIndices error.
		_, err = executeQueryPostProcess(t.Context(), src, 1, plan, alloc)
		require.Error(t, err)
		alloc.AssertSize(t, 0)
	})

	t.Run("unbound input rejected", func(t *testing.T) {
		var b, other dag.Builder
		in := dag.AddInput[*frame.QueryFrame](&b, "in")
		otherIn := dag.AddInput[*frame.QueryFrame](&other, "in")
		args, err := dag.NewExecutor(dag.ExecConfig{}).Run(t.Context(), graph(t, &b, in.NodeID()), in.Bind(&frame.QueryFrame{}))
		require.NoError(t, err)
		_, err = QueryPostProcessNode("post_process", otherIn, plan).Run(t.Context(), nil, args)
		require.ErrorContains(t, err, "another graph")
	})
}
