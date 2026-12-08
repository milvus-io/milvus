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

package dql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func queryStageTestChain() *schemapb.FunctionChain {
	return &schemapb.FunctionChain{
		Name: "errors", Stage: schemapb.FunctionChainStage_FunctionChainStageQueryScan,
		OutputColumns: []string{"matches"},
		Ops: []*schemapb.FunctionChainOp{{
			Op: "grep", Inputs: []string{"message"}, Outputs: []string{"matches"},
			Params: map[string]*schemapb.FunctionParamValue{
				"arguments": {Value: &schemapb.FunctionParamValue_StringValue{StringValue: `-C 2 -e "timeout"`}},
			},
		}},
	}
}

func queryStageTestTask() *QueryTask {
	return &QueryTask{
		request: &milvuspb.QueryRequest{
			Expr: "id >= 0", OutputFields: []string{"id"},
			FunctionChains: []*schemapb.FunctionChain{queryStageTestChain()},
		},
		RetrieveRequest: &internalpb.RetrieveRequest{},
		queryParams:     &queryParams{},
		schema: mustNewSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "message", DataType: schemapb.DataType_VarChar},
		}}),
	}
}

func TestQueryChainCreatePlanPreservesArgumentsAndProjection(t *testing.T) {
	paramtable.Init()
	task := queryStageTestTask()
	before := proto.Clone(task.request)
	require.NoError(t, task.createPlan(context.Background()))
	require.True(t, proto.Equal(before, task.request))
	require.Len(t, task.plan.GetQuerynodeFunctionChains(), 1)
	require.True(t, proto.Equal(task.request.FunctionChains[0], task.plan.QuerynodeFunctionChains[0]))
	require.NotContains(t, task.plan.GetOutputFieldIds(), int64(101))
	data, err := proto.Marshal(task.plan)
	require.NoError(t, err)
	got := &planpb.PlanNode{}
	require.NoError(t, proto.Unmarshal(data, got))
	require.True(t, proto.Equal(task.plan, got))
	task.request.FunctionChains[0].OutputColumns[0] = "changed"
	require.Equal(t, []string{"matches"}, got.QuerynodeFunctionChains[0].OutputColumns)
	require.Equal(t, []string{"matches"}, task.plan.QuerynodeFunctionChains[0].OutputColumns)
}

func TestQueryChainPlanRejectsUnsupportedQueryModes(t *testing.T) {
	for name, mutate := range map[string]func(*QueryTask){
		"count":         func(t *QueryTask) { t.plan.GetQuery().IsCount = true },
		"group_by":      func(t *QueryTask) { t.plan.GetQuery().GroupByFieldIds = []int64{100} },
		"aggregate":     func(t *QueryTask) { t.plan.GetQuery().Aggregates = []*planpb.Aggregate{{}} },
		"order_by":      func(t *QueryTask) { t.plan.GetQuery().OrderByFields = []*planpb.OrderByField{{FieldId: 100}} },
		"iterator":      func(t *QueryTask) { t.queryParams.isIterator = true },
		"calc_distance": func(t *QueryTask) { t.queryParams.calcDistance = &calcDistanceSpec{} },
	} {
		for _, pb := range []*schemapb.FunctionChain{queryStageTestChain(), queryPostProcessTestChain()} {
			t.Run(name+"/"+pb.GetStage().String(), func(t *testing.T) {
				task := queryStageTestTask()
				task.request.FunctionChains = []*schemapb.FunctionChain{pb}
				task.plan = &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}}
				mutate(task)
				err := task.prepareQueryFunctionChains()
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.Empty(t, task.plan.GetQuerynodeFunctionChains())
				require.Nil(t, task.postProcessPlan)
			})
		}
	}
	task := queryStageTestTask()
	require.ErrorIs(t, task.prepareQueryFunctionChains(), merr.ErrServiceInternal)
	task.request.FunctionChains = nil
	require.NoError(t, task.prepareQueryFunctionChains())
}

func TestSearchRejectsQueryOutputDeclarations(t *testing.T) {
	pb := l0FunctionChain(mapOp("temp", "round_decimal", columnArg("$score")))
	pb.OutputColumns = []string{"temp"}
	_, _, err := splitFunctionChainsByStage([]*schemapb.FunctionChain{pb})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestQueryChainProxyOnlyChecksEnvelope(t *testing.T) {
	paramtable.Init()
	for name, mutate := range map[string]func(*schemapb.FunctionChain){
		"unknown operator": func(p *schemapb.FunctionChain) { p.Ops[0].Op = "future_operator" },
		"unknown field":    func(p *schemapb.FunctionChain) { p.Ops[0].Inputs = []string{"missing"} },
		"nil operator":     func(p *schemapb.FunctionChain) { p.Ops[0] = nil },
		"legacy limit": func(p *schemapb.FunctionChain) {
			p.Ops[0].Params["limit"] = &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 10}}
		},
		"multiple operators": func(p *schemapb.FunctionChain) {
			p.Ops = append(p.Ops, &schemapb.FunctionChainOp{Op: "future_operator"})
		},
		"unknown output":       func(p *schemapb.FunctionChain) { p.OutputColumns = []string{"not_produced"} },
		"unchanged parameters": func(p *schemapb.FunctionChain) {},
	} {
		t.Run(name, func(t *testing.T) {
			task := queryStageTestTask()
			task.plan = &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}}
			mutate(task.request.FunctionChains[0])
			before := proto.Clone(task.request.FunctionChains[0])
			require.NoError(t, task.prepareQueryFunctionChains())
			require.True(t, proto.Equal(before, task.plan.QuerynodeFunctionChains[0]))
			require.NotSame(t, task.request.FunctionChains[0], task.plan.QuerynodeFunctionChains[0])
		})
	}
}

func TestQueryChainProxyRejectsInvalidEnvelope(t *testing.T) {
	for name, mutate := range map[string]func(*QueryTask){
		"nil chain": func(t *QueryTask) { t.request.FunctionChains[0] = nil },
		"wrong stage": func(t *QueryTask) {
			t.request.FunctionChains[0].Stage = schemapb.FunctionChainStage_FunctionChainStageL0Rerank
		},
		"duplicate stage": func(t *QueryTask) {
			t.request.FunctionChains = append(t.request.FunctionChains, proto.Clone(t.request.FunctionChains[0]).(*schemapb.FunctionChain))
		},
		"empty operators": func(t *QueryTask) { t.request.FunctionChains[0].Ops = nil },
	} {
		t.Run(name, func(t *testing.T) {
			task := queryStageTestTask()
			task.plan = &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}}
			mutate(task)
			require.ErrorIs(t, task.prepareQueryFunctionChains(), merr.ErrParameterInvalid)
			require.Empty(t, task.plan.QuerynodeFunctionChains)
		})
	}
}

func queryPostProcessTestChain() *schemapb.FunctionChain {
	return &schemapb.FunctionChain{
		Name: "post", Stage: schemapb.FunctionChainStage_FunctionChainStagePostProcess,
		Ops:           []*schemapb.FunctionChainOp{mapOp("combined", "num_combine", columnArg("id"), columnArg("id"))},
		OutputColumns: []string{"combined"},
	}
}

func TestQueryChainStageRouting(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name                              string
		scan, post, reverse, emptyExports bool
	}{
		{name: "no chains"},
		{name: "QueryScan", scan: true},
		{name: "PostProcess", post: true},
		{name: "both", scan: true, post: true},
		{name: "both reversed", scan: true, post: true, reverse: true},
		{name: "PostProcess without exports", post: true, emptyExports: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := queryStageTestTask()
			task.request.FunctionChains = nil
			var qs, pp *schemapb.FunctionChain
			if tc.scan {
				qs = queryStageTestChain()
				task.request.FunctionChains = append(task.request.FunctionChains, qs)
			}
			if tc.post {
				pp = queryPostProcessTestChain()
				if tc.emptyExports {
					pp.Name = ""
					pp.OutputColumns = nil
				}
				task.request.FunctionChains = append(task.request.FunctionChains, pp)
			}
			if tc.reverse {
				task.request.FunctionChains[0], task.request.FunctionChains[1] = task.request.FunctionChains[1], task.request.FunctionChains[0]
			}
			before := proto.Clone(task.request)
			require.NoError(t, task.createPlan(context.Background()))
			require.True(t, proto.Equal(before, task.request))
			// The distributed plan carries QueryScan only, in either input order.
			wire, err := proto.Marshal(task.plan)
			require.NoError(t, err)
			decoded := &planpb.PlanNode{}
			require.NoError(t, proto.Unmarshal(wire, decoded))
			if tc.scan {
				require.Len(t, decoded.QuerynodeFunctionChains, 1)
				require.True(t, proto.Equal(qs, decoded.QuerynodeFunctionChains[0]))
				require.NotSame(t, qs, task.plan.QuerynodeFunctionChains[0])
			} else {
				require.Empty(t, decoded.QuerynodeFunctionChains)
			}
			if tc.post {
				require.NotNil(t, task.postProcessPlan)
				require.Equal(t, "post_process", task.postProcessPlan.Repr.Stage)
				require.Equal(t, pp.Name, task.postProcessPlan.Repr.Name)
				require.Equal(t, pp.OutputColumns, task.postProcessPlan.OutputColumns)
				require.Equal(t, []string{"id"}, task.postProcessPlan.Repr.Info.RequiredInputs)
				// Mutating the request does not mutate either prepared representation.
				pp.Ops[0].Expr.Args[0].GetColumn().Name = "message"
				pp.Ops[0].Expr.Params["mode"] = chainStringParam("max")
				require.Equal(t, "id", task.postProcessPlan.Repr.Operators[0].Function.Args[0].GetColumn().Name)
				require.Empty(t, task.postProcessPlan.Repr.Operators[0].Function.Params)
			} else {
				require.Nil(t, task.postProcessPlan)
			}
			require.NotContains(t, task.plan.OutputFieldIds, int64(101))
			require.Equal(t, []string{"id"}, task.userOutputFields)
		})
	}
}

func TestQueryPostProcessRoutingRejectsInvalidChains(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*schemapb.FunctionChain)
		want   error
	}{
		{"nil op", func(p *schemapb.FunctionChain) { p.Ops[0] = nil }, merr.ErrParameterInvalid},
		{"empty ops", func(p *schemapb.FunctionChain) { p.Ops = nil }, merr.ErrParameterInvalid},
		{"unsupported op", func(p *schemapb.FunctionChain) { p.Ops[0].Op = "sort" }, merr.ErrParameterInvalid},
		{"invalid parameter", func(p *schemapb.FunctionChain) { p.Ops[0].Expr.Params["mode"] = chainStringParam("bad") }, merr.ErrParameterInvalid},
		{"system input", func(p *schemapb.FunctionChain) { p.Ops[0].Expr.Args[0] = columnArg("$score") }, merr.ErrParameterInvalid},
		{"schema collision", func(p *schemapb.FunctionChain) { p.Ops[0].Outputs = []string{"id"} }, merr.ErrParameterInvalid},
		{"constructor error code", func(p *schemapb.FunctionChain) { p.Ops[0].Outputs = []string{"combined", "extra"} }, merr.ErrServiceInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := queryStageTestTask()
			pp := queryPostProcessTestChain()
			tc.change(pp)
			task.request.FunctionChains = append(task.request.FunctionChains, pp)
			task.plan = &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}}
			err := task.prepareQueryFunctionChains()
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, merr.Status(tc.want).GetCode(), merr.Status(err).GetCode())
			require.Nil(t, task.postProcessPlan)
			require.Empty(t, task.plan.QuerynodeFunctionChains)
		})
	}
	for _, stage := range []schemapb.FunctionChainStage{
		schemapb.FunctionChainStage_FunctionChainStageUnspecified,
		schemapb.FunctionChainStage_FunctionChainStageIngestion,
		schemapb.FunctionChainStage_FunctionChainStagePreProcess,
		schemapb.FunctionChainStage_FunctionChainStageL0Rerank,
		schemapb.FunctionChainStage_FunctionChainStageL1Rerank,
		schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
		schemapb.FunctionChainStage(99),
	} {
		t.Run(stage.String(), func(t *testing.T) {
			task := queryStageTestTask()
			other := queryPostProcessTestChain()
			other.Stage = stage
			task.request.FunctionChains = []*schemapb.FunctionChain{queryPostProcessTestChain(), other}
			task.plan = &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}}
			require.ErrorIs(t, task.prepareQueryFunctionChains(), merr.ErrParameterInvalid)
			require.Nil(t, task.postProcessPlan)
			require.Empty(t, task.plan.QuerynodeFunctionChains)
		})
	}
	for _, pb := range []*schemapb.FunctionChain{queryStageTestChain(), queryPostProcessTestChain()} {
		t.Run("duplicate/"+pb.Stage.String(), func(t *testing.T) {
			task := queryStageTestTask()
			task.request.FunctionChains = []*schemapb.FunctionChain{pb, proto.Clone(pb).(*schemapb.FunctionChain)}
			task.plan = &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}}
			err := task.prepareQueryFunctionChains()
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "appears more than once")
			require.Nil(t, task.postProcessPlan)
			require.Empty(t, task.plan.QuerynodeFunctionChains)
		})
	}
}

func TestQueryRejectsDuplicateOutputColumnsAcrossStages(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		task := queryStageTestTask()
		scan := task.request.FunctionChains[0]
		post := queryPostProcessTestChain()
		post.Ops = append(post.Ops, mapOp("matches", "num_combine", columnArg("id"), columnArg("id")))
		post.OutputColumns = append(post.OutputColumns, "matches")
		task.request.FunctionChains = []*schemapb.FunctionChain{scan, post}
		if reverse {
			task.request.FunctionChains = []*schemapb.FunctionChain{post, scan}
		}
		task.plan = &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}}
		err := task.prepareQueryFunctionChains()
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, `duplicate output column "matches"`)
		require.Empty(t, task.plan.GetQuerynodeFunctionChains())
		require.Nil(t, task.postProcessPlan)

		// A private intermediate may share a name with a QueryScan export.
		post.OutputColumns = []string{"combined"}
		require.NoError(t, task.prepareQueryFunctionChains())
	}
}

func TestQueryRejectsDuplicateExportingChainNames(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		task := queryStageTestTask()
		post := queryPostProcessTestChain()
		post.Name = " errors "
		task.request.FunctionChains = append(task.request.FunctionChains, post)
		if reverse {
			task.request.FunctionChains[0], task.request.FunctionChains[1] = task.request.FunctionChains[1], task.request.FunctionChains[0]
		}
		task.plan = &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}}
		err := task.prepareQueryFunctionChains()
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, `duplicate exporting query function chain name "errors"`)
		post.OutputColumns = nil
		require.NoError(t, task.prepareQueryFunctionChains())
	}
}

func TestNoRawDataQueryChainPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, mode, input string
		projection        []string
		operator          string
		wantError         string
	}{
		{name: "locator input", mode: "true", input: common.SourceLocationFieldName, operator: "grep", wantError: "output-only"},
		{name: "ordinary input", mode: "true", input: "name", operator: "grep"},
		{name: "computed projection", mode: "true", input: "name", operator: "grep", projection: []string{"matches"}, wantError: "function chain output columns"},
		{name: "locator alias", mode: "true", input: "name", operator: "grep", projection: []string{common.SourceLocationFieldName}, wantError: "function chain output columns"},
		{name: "group by", mode: "true", input: "name", operator: "group_by", wantError: "group by is not supported in no-raw-data mode"},
		{name: "ordinary same name with projection", mode: "false", input: common.SourceLocationFieldName, operator: "grep", projection: []string{"matches"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := queryStageTestTask()
			task.schema = noRawDataQueryTestSchema(tc.mode)
			task.request.Expr = common.VirtualPKFieldName + " >= 0"
			task.request.OutputFields = nil
			chain := task.request.GetFunctionChains()[0]
			chain.OutputColumns = tc.projection
			chain.Ops[0].Op = tc.operator
			chain.Ops[0].Inputs = []string{tc.input}
			err := task.createPlan(context.Background())
			if tc.wantError != "" {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.input, task.plan.GetQuerynodeFunctionChains()[0].GetOps()[0].GetInputs()[0])
			require.ElementsMatch(t, []int64{100, common.TimeStampField}, task.plan.GetOutputFieldIds())
		})
	}
}
