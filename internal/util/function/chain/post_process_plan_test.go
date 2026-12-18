// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package chain

import (
	"testing"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func postProcessTestChain() *schemapb.FunctionChain {
	return &schemapb.FunctionChain{
		Name: "post", Stage: schemapb.FunctionChainStage_FunctionChainStagePostProcess,
		Ops: []*schemapb.FunctionChainOp{{
			Op: "map", Outputs: []string{"rounded"},
			Expr: &schemapb.FunctionChainExpr{
				Name: "round_decimal", Args: []*schemapb.FunctionChainExprArg{columnArg("price")},
				Params: map[string]*schemapb.FunctionParamValue{"decimal": intParam(2)},
			},
		}}, OutputColumns: []string{"rounded"},
	}
}

func TestPrepareQueryPostProcessChain(t *testing.T) {
	schema := functionChainInputPlanTestSchema(true)
	pb := postProcessTestChain()
	// A later map may overwrite an intermediate; its input must not be fetched.
	next := proto.Clone(pb.Ops[0]).(*schemapb.FunctionChainOp)
	next.Expr.Args = []*schemapb.FunctionChainExprArg{columnArg("rounded")}
	pb.Ops = append(pb.Ops, next)
	before := proto.Clone(pb)
	plan, err := PrepareQueryPostProcessChain(pb, schema, RetrieveProjection{})
	require.NoError(t, err)
	require.True(t, proto.Equal(before, pb))
	require.Equal(t, []string{"price"}, plan.Repr.Info.RequiredInputs)
	require.Equal(t, []string{"rounded"}, plan.OutputColumns)
	require.Equal(t, types.StagePostProcess, plan.Repr.Stage)
	pb.Ops[0].Expr.Params["decimal"] = intParam(5)
	pb.Ops[0].Outputs[0] = "changed"
	pb.OutputColumns[0] = "changed"
	require.Equal(t, intParam(2), plan.Repr.Operators[0].Function.Params["decimal"])
	require.Equal(t, []string{"rounded"}, plan.Repr.Operators[0].Outputs)
	require.Equal(t, []string{"rounded"}, plan.OutputColumns)
	require.Equal(t, []string{"rounded"}, plan.Repr.OutputColumns)
}

func TestPrepareQueryPostProcessInputs(t *testing.T) {
	for _, tc := range []struct {
		name     string
		inputs   []string
		hints    []schemapb.DataType
		required []string
	}{
		{"id", []string{"$id", "$id"}, nil, []string{"$id"}},
		{"physical dedup", []string{"price", "price"}, nil, []string{"price"}},
		{"JSON paths", []string{`metadata["a"]`, `metadata["b"]`, `$meta["views"]`}, []schemapb.DataType{schemapb.DataType_Double, schemapb.DataType_Int64, schemapb.DataType_Int64}, []string{`metadata["a"]`, `metadata["b"]`, `$meta["views"]`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pb := postProcessTestChain()
			pb.Ops[0].Expr.Name = "num_combine"
			pb.Ops[0].Expr.Params = nil
			pb.Ops[0].Expr.Args = nil
			for _, name := range tc.inputs {
				pb.Ops[0].Expr.Args = append(pb.Ops[0].Expr.Args, columnArg(name))
			}
			if tc.hints != nil {
				values := make([]*schemapb.FunctionParamValue, len(tc.hints))
				for i, hint := range tc.hints {
					values[i] = intParam(int64(hint))
				}
				pb.Ops[0].Params = map[string]*schemapb.FunctionParamValue{types.InputDataTypesParam: arrayParam(values...)}
			}
			plan, err := PrepareQueryPostProcessChain(pb, functionChainInputPlanTestSchema(true), RetrieveProjection{HasDynamic: true})
			require.NoError(t, err)
			require.Equal(t, tc.required, plan.Repr.Info.RequiredInputs)
			if tc.name == "JSON paths" {
				require.Equal(t, map[string][]string{
					`metadata["a"]`: {"a"}, `metadata["b"]`: {"b"}, `$meta["views"]`: {"views"},
				}, plan.Repr.Info.ParsedJSONPaths)
			}
		})
	}
}

func TestPrepareQueryPostProcessResourceExpressions(t *testing.T) {
	for _, tc := range []struct{ name, resourceParam string }{
		{"py_udf", "resource_name"},
		{"xgboost", "model_resource"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pb := postProcessTestChain()
			expr := pb.Ops[0].Expr
			expr.Name = tc.name
			expr.Params = map[string]*schemapb.FunctionParamValue{tc.resourceParam: stringParam("resource")}
			_, err := PrepareQueryPostProcessChain(pb, functionChainInputPlanTestSchema(true), RetrieveProjection{})
			require.NoError(t, err)
		})
	}
}

func TestPrepareQueryPostProcessRejectsInvalidRequests(t *testing.T) {
	cases := []struct {
		name   string
		change func(*schemapb.FunctionChain)
	}{
		{"stage", func(p *schemapb.FunctionChain) { p.Stage = schemapb.FunctionChainStage_FunctionChainStageL2Rerank }},
		{"no ops", func(p *schemapb.FunctionChain) { p.Ops = nil }},
		{"nil op", func(p *schemapb.FunctionChain) { p.Ops[0] = nil }},
		{"no expr", func(p *schemapb.FunctionChain) { p.Ops[0].Expr = nil }},
		{"op inputs", func(p *schemapb.FunctionChain) { p.Ops[0].Inputs = []string{"price"} }},
		{"untrimmed op", func(p *schemapb.FunctionChain) { p.Ops[0].Op = " map " }},
		{"name", func(p *schemapb.FunctionChain) { p.Name = " " }},
		{"untrimmed output", func(p *schemapb.FunctionChain) { p.Ops[0].Outputs = []string{" rounded "} }},
		{"untrimmed export", func(p *schemapb.FunctionChain) { p.OutputColumns = []string{" rounded "} }},
		{"empty output", func(p *schemapb.FunctionChain) { p.Ops[0].Outputs = []string{""} }},
		{"empty export", func(p *schemapb.FunctionChain) { p.OutputColumns = []string{""} }},
		{"duplicate outputs", func(p *schemapb.FunctionChain) { p.Ops[0].Outputs = []string{"rounded", "rounded"} }},
		{"duplicate exports", func(p *schemapb.FunctionChain) { p.OutputColumns = []string{"rounded", "rounded"} }},
		{"unknown export", func(p *schemapb.FunctionChain) { p.OutputColumns = []string{"missing"} }},
		{"no outputs", func(p *schemapb.FunctionChain) { p.Ops[0].Outputs = nil; p.OutputColumns = nil }},
		{"zero args", func(p *schemapb.FunctionChain) { p.Ops[0].Expr.Args = nil }},
		{"invalid parameter", func(p *schemapb.FunctionChain) { p.Ops[0].Expr.Params["decimal"] = intParam(7) }},
		{"score input", func(p *schemapb.FunctionChain) {
			p.Ops[0].Expr.Args = []*schemapb.FunctionChainExprArg{columnArg("$score")}
		}},
		{"unknown system input", func(p *schemapb.FunctionChain) {
			p.Ops[0].Expr.Args = []*schemapb.FunctionChainExprArg{columnArg("$other")}
		}},
		{"JSON missing hint", func(p *schemapb.FunctionChain) {
			p.Ops[0].Expr.Args = []*schemapb.FunctionChainExprArg{columnArg(`metadata["a"]`)}
		}},
		{"unknown expr", func(p *schemapb.FunctionChain) { p.Ops[0].Expr.Name = "unknown" }},
	}
	for _, name := range []string{"price", "metadata", "$meta", "$id", "$score", "$other", "RowID", "Timestamp"} {
		cases = append(cases, struct {
			name   string
			change func(*schemapb.FunctionChain)
		}{"reserved " + name, func(p *schemapb.FunctionChain) { p.Ops[0].Outputs = []string{name}; p.OutputColumns = []string{name} }})
	}
	for _, op := range []string{"sort", "limit", "filter", "group_by", "merge", "grep"} {
		cases = append(cases, struct {
			name   string
			change func(*schemapb.FunctionChain)
		}{"op " + op, func(p *schemapb.FunctionChain) { p.Ops[0].Op = op }})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pb := postProcessTestChain()
			tc.change(pb)
			_, err := PrepareQueryPostProcessChain(pb, functionChainInputPlanTestSchema(true), RetrieveProjection{})
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.False(t, merr.Status(err).GetRetriable())
		})
	}
	_, err := PrepareQueryPostProcessChain(nil, functionChainInputPlanTestSchema(true), RetrieveProjection{})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	_, err = PrepareQueryPostProcessChain(postProcessTestChain(), nil, RetrieveProjection{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestPostProcessEmptyExportsValidateAllOps(t *testing.T) {
	pb := postProcessTestChain()
	pb.Name = ""
	pb.OutputColumns = nil
	_, err := PrepareQueryPostProcessChain(pb, functionChainInputPlanTestSchema(true), RetrieveProjection{})
	require.NoError(t, err)
	bad := proto.Clone(pb.Ops[0]).(*schemapb.FunctionChainOp)
	bad.Outputs = []string{"unused"}
	bad.Expr.Params["decimal"] = intParam(7) // rejected by the existing constructor
	pb.Ops = append(pb.Ops, bad)
	for _, exports := range [][]string{nil, {"rounded"}} {
		pb.OutputColumns = exports
		pb.Name = "post"
		_, err = PrepareQueryPostProcessChain(pb, functionChainInputPlanTestSchema(true), RetrieveProjection{})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "decimal must be in range")
	}
}

func TestPostProcessStageGuards(t *testing.T) {
	for _, stage := range []schemapb.FunctionChainStage{
		schemapb.FunctionChainStage_FunctionChainStageL0Rerank,
		schemapb.FunctionChainStage_FunctionChainStageL1Rerank,
		schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
	} {
		pb := postProcessTestChain()
		pb.Stage = stage
		_, err := ProtoChainToRepr(pb)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
	for _, op := range []string{"limit", "filter", "group_by", "merge", "grep"} {
		pb := postProcessTestChain()
		pb.Ops[0].Op = op
		_, err := ProtoChainToRepr(pb)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		_, err = FuncChainFromRepr(&ChainRepr{Stage: types.StagePostProcess, Operators: []OperatorRepr{{Type: op}}}, memory.DefaultAllocator)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
	require.ErrorIs(t, NewFuncChainWithAllocator(memory.DefaultAllocator).SetStage(types.StagePostProcess).Limit(1).Validate(), merr.ErrParameterInvalid)
	// Legacy and rerank callers still accept both runtime columns.
	for _, stage := range []string{"", types.StageL0Rerank, types.StageL1Rerank, types.StageL2Rerank} {
		repr := &ChainRepr{Stage: stage, Operators: []OperatorRepr{{Type: "map", Inputs: []string{"$id", "$score"}}}}
		_, err := CompileDataFrameInputPlan(repr, functionChainInputPlanTestSchema(true))
		require.NoError(t, err)
	}
	for _, dynamic := range []bool{false, true} {
		pb := postProcessTestChain()
		pb.Ops[0].Outputs = []string{"result[key]"}
		pb.OutputColumns = pb.Ops[0].Outputs
		_, err := PrepareQueryPostProcessChain(pb, functionChainInputPlanTestSchema(dynamic), RetrieveProjection{})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "cannot contain '['")
	}
}

func TestPostProcessStructNameConflicts(t *testing.T) {
	schema := functionChainInputPlanTestSchema(false)
	schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{Name: "items", FieldID: 110, Fields: []*schemapb.FieldSchema{{Name: "amount", FieldID: 111, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float}}}}
	for _, name := range []string{"items", "amount"} {
		pb := postProcessTestChain()
		pb.Ops[0].Outputs = []string{name}
		pb.OutputColumns = []string{name}
		_, err := PrepareQueryPostProcessChain(pb, schema, RetrieveProjection{})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "conflicts")
	}
}

func TestPreparePostProcessSort(t *testing.T) {
	schema := functionChainInputPlanTestSchema(true)
	pb := &schemapb.FunctionChain{
		Stage: schemapb.FunctionChainStage_FunctionChainStagePostProcess,
		Ops:   []*schemapb.FunctionChainOp{{Op: "sort", Inputs: []string{"price"}}},
	}
	for _, inputs := range [][]string{{"price"}, {"price", "$id"}} {
		pb.Ops[0].Inputs = inputs
		plan, err := PrepareQueryPostProcessChain(pb, schema, RetrieveProjection{})
		require.NoError(t, err)
		require.Equal(t, inputs, plan.Repr.Info.RequiredInputs)
		require.Empty(t, plan.OutputColumns)
	}

	for _, op := range []*schemapb.FunctionChainOp{
		{Op: "sort"},
		{Op: "sort", Inputs: []string{"price", "$id", "other"}},
		{Op: "sort", Inputs: []string{"price"}, Outputs: []string{"out"}},
		{Op: "sort", Inputs: []string{"price"}, Expr: postProcessTestChain().Ops[0].Expr},
		{Op: "sort", Inputs: []string{types.SourceRowFieldName}},
	} {
		pb.Ops[0] = op
		_, err := PrepareQueryPostProcessChain(pb, schema, RetrieveProjection{})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
}

func TestPreparePostProcessValidatesProjection(t *testing.T) {
	schema := functionChainInputPlanTestSchema(true)
	pb := postProcessTestChain()
	_, err := PrepareQueryPostProcessChain(pb, schema, RetrieveProjection{HasDynamic: true, DynamicFields: []string{"rounded"}})
	require.ErrorContains(t, err, "conflicts")

	op := pb.Ops[0]
	op.Expr.Args = []*schemapb.FunctionChainExprArg{columnArg("$meta")}
	_, err = PrepareQueryPostProcessChain(pb, schema, RetrieveProjection{HasDynamic: true})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	op.Params = map[string]*schemapb.FunctionParamValue{
		types.InputDataTypesParam: arrayParam(intParam(int64(schemapb.DataType_Int64))),
	}
	op.Expr.Args[0] = columnArg("$id")
	_, err = PrepareQueryPostProcessChain(pb, schema, RetrieveProjection{})
	require.ErrorContains(t, err, "system input \"$id\" does not accept data type hint")

	op.Expr.Args[0] = columnArg(`$meta["views"]["total"]`)
	for _, tc := range []struct {
		proj RetrieveProjection
		want bool
	}{
		{RetrieveProjection{}, false},
		{RetrieveProjection{HasDynamic: true, DynamicFields: []string{"other"}}, false},
		{RetrieveProjection{HasDynamic: true, DynamicFields: []string{"views"}}, true},
		{RetrieveProjection{HasDynamic: true}, true},
	} {
		_, err := PrepareQueryPostProcessChain(pb, schema, tc.proj)
		if tc.want {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "outside the dynamic field projection")
		}
	}
}
