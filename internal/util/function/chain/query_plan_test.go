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

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	pkgtypeutil "github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func queryChainFixture() *schemapb.FunctionChain {
	paramtable.Init()
	return &schemapb.FunctionChain{
		Name: "errors", Stage: schemapb.FunctionChainStage_FunctionChainStageQueryScan,
		OutputColumns: []string{"matches"},
		Ops: []*schemapb.FunctionChainOp{{
			Op: "grep", Inputs: []string{"message"}, Outputs: []string{"matches"},
			Params: map[string]*schemapb.FunctionParamValue{
				"arguments": {Value: &schemapb.FunctionParamValue_StringValue{StringValue: `-i -e "timeout"`}},
			},
		}},
	}
}

func querySchemaFixture() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "message", DataType: schemapb.DataType_Text, Nullable: true},
	}}
}

func TestPrepareQueryChainPreservesRawArgumentsAndOwnership(t *testing.T) {
	for _, args := range []string{`-i -e "timeout"`, `-C 2`, `-e '['`, ""} {
		pb := queryChainFixture()
		pb.Ops[0].Params["arguments"].Value = &schemapb.FunctionParamValue_StringValue{StringValue: args}
		before := proto.Clone(pb)
		prepared, err := PrepareQueryChain([]*schemapb.FunctionChain{pb}, querySchemaFixture())
		require.NoError(t, err)
		require.True(t, proto.Equal(before, pb))
		require.True(t, proto.Equal(pb, prepared.Chain))
		require.Equal(t, []int64{101}, prepared.InputPlan.PhysicalFieldIDs())
		require.True(t, prepared.InputPlan.Inputs[0].Nullable)
		pb.Ops[0].Params["arguments"].Value = &schemapb.FunctionParamValue_StringValue{StringValue: "changed"}
		require.Equal(t, args, prepared.Chain.Ops[0].Params["arguments"].GetStringValue())
		pb.OutputColumns[0] = "changed"
		require.Equal(t, []string{"matches"}, prepared.Chain.OutputColumns)
	}
}

func TestPrepareQueryChainRejectsInvalidStructure(t *testing.T) {
	for name, mutate := range map[string]func(*schemapb.FunctionChain, *schemapb.CollectionSchema){
		"wrong stage": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) {
			p.Stage = schemapb.FunctionChainStage_FunctionChainStageL0Rerank
		},
		"empty":  func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) { p.Ops = nil },
		"nil op": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) { p.Ops[0] = nil },
		"expression": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) {
			p.Ops[0].Expr = &schemapb.FunctionChainExpr{Name: "grep"}
		},
		"map grep": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) { p.Ops[0].Op = "map" },
		"filter": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) {
			p.Ops = append(p.Ops, &schemapb.FunctionChainOp{Op: "filter"})
		},
		"multiple grep": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) {
			p.Ops = append(p.Ops, proto.Clone(p.Ops[0]).(*schemapb.FunctionChainOp))
		},
		"missing input": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) { p.Ops[0].Inputs = nil },
		"unknown input": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) { p.Ops[0].Inputs[0] = "missing" },
		// Keep the input Text so the type check alone cannot hide this regression.
		"system field ID": func(_ *schemapb.FunctionChain, s *schemapb.CollectionSchema) {
			s.Fields[1].FieldID = common.TimeStampField
		},
		"unknown type": func(_ *schemapb.FunctionChain, s *schemapb.CollectionSchema) {
			s.Fields[1].DataType = schemapb.DataType_Int64
		},
		"dynamic field": func(_ *schemapb.FunctionChain, s *schemapb.CollectionSchema) { s.Fields[1].IsDynamic = true },
		"multiple inputs": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) {
			p.Ops[0].Inputs = append(p.Ops[0].Inputs, "id")
		},
		"missing output":   func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) { p.Ops[0].Outputs = nil },
		"system output":    func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) { p.Ops[0].Outputs[0] = "$id" },
		"schema overwrite": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) { p.Ops[0].Outputs[0] = "id" },
		"row id overwrite": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) {
			p.Ops[0].Outputs[0] = "RowID"
			p.OutputColumns[0] = "RowID"
		},
		"timestamp overwrite": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) {
			p.Ops[0].Outputs[0] = "Timestamp"
			p.OutputColumns[0] = "Timestamp"
		},
		"space output":   func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) { p.Ops[0].Outputs[0] = " x " },
		"missing name":   func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) { p.Name = "" },
		"unknown export": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) { p.OutputColumns[0] = "missing" },
		"duplicate export": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) {
			p.OutputColumns = append(p.OutputColumns, "matches")
		},
		"missing arguments": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) { delete(p.Ops[0].Params, "arguments") },
		"legacy limit": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) {
			p.Ops[0].Params["limit"] = &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 10}}
		},
		"offset": func(p *schemapb.FunctionChain, _ *schemapb.CollectionSchema) {
			p.Ops[0].Params["offset"] = &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 1}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			pb, schema := queryChainFixture(), querySchemaFixture()
			mutate(pb, schema)
			result, err := PrepareQueryChain([]*schemapb.FunctionChain{pb}, schema)
			require.Nil(t, result)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Equal(t, merr.InputError, merr.GetErrorType(err))
		})
	}
	_, err := PrepareQueryChain([]*schemapb.FunctionChain{nil}, querySchemaFixture())
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	_, err = PrepareQueryChain([]*schemapb.FunctionChain{queryChainFixture()}, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestQueryChainReprAndExecutionBoundary(t *testing.T) {
	pb := queryChainFixture()
	repr, err := ProtoChainToRepr(pb)
	require.NoError(t, err)
	require.Equal(t, types.StageQueryScan, repr.Stage)
	require.Equal(t, []string{types.SegOffsetFieldName}, repr.Info.RequiredInputs)
	require.Equal(t, []string{"message"}, repr.Operators[0].Inputs)
	pb.OutputColumns[0] = "changed"
	require.Equal(t, []string{"matches"}, repr.OutputColumns)
	pb.OutputColumns = nil
	pb.Name = ""
	_, err = PrepareQueryChain([]*schemapb.FunctionChain{pb}, querySchemaFixture())
	require.NoError(t, err)
	pb.Stage = schemapb.FunctionChainStage_FunctionChainStageL0Rerank
	_, err = ProtoChainToRepr(pb)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestQueryPlanChainExecutionChecks(t *testing.T) {
	plan := &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}, QuerynodeFunctionChains: []*schemapb.FunctionChain{queryChainFixture()}}
	for name, mutate := range map[string]func(*planpb.QueryPlanNode){
		"count":       func(q *planpb.QueryPlanNode) { q.IsCount = true },
		"group":       func(q *planpb.QueryPlanNode) { q.GroupByFieldIds = []int64{100} },
		"aggregation": func(q *planpb.QueryPlanNode) { q.Aggregates = []*planpb.Aggregate{{}} },
		"sort":        func(q *planpb.QueryPlanNode) { q.OrderByFields = []*planpb.OrderByField{{FieldId: 100}} },
		"cursor":      func(q *planpb.QueryPlanNode) { q.QueryIteratorCursor = &planpb.QueryIteratorCursor{} },
	} {
		t.Run(name, func(t *testing.T) {
			p := proto.Clone(plan).(*planpb.PlanNode)
			mutate(p.GetQuery())
			prepared, err := PrepareQueryPlanChainExecution(p, querySchemaFixture(), false)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Nil(t, prepared)
		})
	}
	prepared, err := PrepareQueryPlanChainExecution(plan, querySchemaFixture(), true)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Nil(t, prepared)
	prepared, err = PrepareQueryPlanChainExecution(plan, querySchemaFixture(), false)
	require.NoError(t, err)
	require.NotNil(t, prepared)
	require.True(t, proto.Equal(plan.QuerynodeFunctionChains[0], prepared.Chain))
	require.NotSame(t, plan.QuerynodeFunctionChains[0], prepared.Chain)
	require.Len(t, prepared.InputPlan.Inputs, 1)
	plan.GetQuery().Predicates = &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{StructName: "items"}}}
	prepared, err = PrepareQueryPlanChainExecution(plan, querySchemaFixture(), false)
	require.NoError(t, err)
	require.NotNil(t, prepared)
	plan.QuerynodeFunctionChains[0].Ops[0].Inputs = []string{"missing"}
	prepared, err = PrepareQueryPlanChainExecution(plan, querySchemaFixture(), false)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Nil(t, prepared)
	plan.QuerynodeFunctionChains = nil
	prepared, err = PrepareQueryPlanChainExecution(plan, nil, false)
	require.NoError(t, err)
	require.Nil(t, prepared)
	prepared, err = PrepareQueryPlanChainExecution(nil, nil, false)
	require.NoError(t, err)
	require.Nil(t, prepared)
}

func TestPrepareQueryChainRejectsStructParentOutput(t *testing.T) {
	schema := querySchemaFixture()
	schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{Name: "matches", FieldID: 110, Fields: []*schemapb.FieldSchema{
		{Name: "label", FieldID: 111, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar},
	}}}
	result, err := PrepareQueryChain([]*schemapb.FunctionChain{queryChainFixture()}, schema)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Equal(t, merr.InputError, merr.GetErrorType(err))
}

func queryJSONSchema(dynamic bool) *schemapb.CollectionSchema {
	s := querySchemaFixture()
	s.Fields = append(s.Fields,
		&schemapb.FieldSchema{FieldID: 102, Name: "payload", DataType: schemapb.DataType_JSON, Nullable: true},
		&schemapb.FieldSchema{FieldID: 103, Name: "arr", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar},
		&schemapb.FieldSchema{FieldID: 104, Name: "title", DataType: schemapb.DataType_VarChar},
	)
	if dynamic {
		s.EnableDynamicField = true
		s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 105, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true})
	}
	return s
}

func TestPrepareQueryChainGrepInputs(t *testing.T) {
	schema := queryJSONSchema(true)
	for _, tc := range []struct {
		input   string
		root    string
		path    []string
		pointer string
	}{
		{"message", "message", nil, ""},
		{"title", "title", nil, ""},
		{"payload", "payload", nil, ""},
		{`payload["message"]`, "payload", []string{"message"}, "/message"},
		{`payload['message']`, "payload", []string{"message"}, "/message"},
		{`payload["events"][0]["msg"]`, "payload", []string{"events", "0", "msg"}, "/events/0/msg"},
		{`payload["a/b"]["~events"][0]["msg"]`, "payload", []string{"a/b", "~events", "0", "msg"}, "/a~1b/~0events/0/msg"},
		{`payload['a":']`, "payload", []string{`a":`}, `/a":`},
		{`payload["a\u0022:"]`, "payload", []string{`a":`}, `/a":`},
		{`payload['a"b']`, "payload", []string{`a"b`}, `/a"b`},
		{`payload["a\u005c"]`, "payload", []string{`a\`}, `/a\`},
	} {
		t.Run(tc.input, func(t *testing.T) {
			pb := queryChainFixture()
			pb.Ops[0].Inputs[0] = tc.input
			before := proto.Clone(pb)
			plan, err := PrepareQueryChain([]*schemapb.FunctionChain{pb}, schema)
			require.NoError(t, err)
			require.True(t, proto.Equal(before, pb))
			pb.Ops[0].Inputs[0] = "changed"
			require.True(t, proto.Equal(before, plan.Chain))
			require.Len(t, plan.InputPlan.Inputs, 1)
			resolved := plan.InputPlan.Inputs[0]
			require.Equal(t, tc.input, resolved.LogicalName)
			require.Equal(t, tc.root, resolved.FieldName)
			field := pkgtypeutil.GetFieldByName(schema, tc.root)
			require.NotNil(t, field)
			require.Equal(t, field.FieldID, resolved.SourceFieldID)
			require.Equal(t, field.DataType, resolved.DataType)
			require.Equal(t, field.Nullable, resolved.Nullable)
			require.Equal(t, schemapb.DataType_None, resolved.DataTypeHint)
			require.Equal(t, tc.path, resolved.NestedPath)
			require.Equal(t, tc.pointer, typeutil.EncodeJSONPointer(resolved.NestedPath))
		})
	}
}

func TestPrepareQueryChainRejectsInvalidGrepNames(t *testing.T) {
	check := func(schema *schemapb.CollectionSchema, input, output string) {
		t.Helper()
		pb := queryChainFixture()
		pb.Ops[0].Inputs[0], pb.Ops[0].Outputs[0], pb.OutputColumns[0] = input, output, output
		result, err := PrepareQueryChain([]*schemapb.FunctionChain{pb}, schema)
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
	}
	schema := queryJSONSchema(true)
	for _, input := range []string{
		"other_key", `events[0]["msg"]`, `other["message"]`,
		`(payload["message"])`, `($meta["message"])`, "(payload)", "($meta)",
		`payload["a"] + payload["b"]`, `payload["a"] == "x"`, `exists payload["a"]`,
		`payload["a"] extra`, `+payload["a"]`, "payload[",
		`payload[""]`, `$meta[""]`, "payload[]", "payload[-1]",
		`payload["a\u0000b"]`, `$meta["a\u0000b"]`,
		"payload[\"a\x00b\"]", "$meta[\"a\x00b\"]", "payload[r\"a\x00b\"]",
		`message["a"]`, "id[0]", "arr[0]", "$seg_offset", "$id", "$score", "$meta_extra", "$",
	} {
		t.Run("input/"+input, func(t *testing.T) { check(schema, input, "matches") })
	}
	for _, input := range []string{"$meta", `$meta["message"]`, `$meta["log"]["message"]`, `$meta['log']['message']`, "$meta[0]"} {
		t.Run("enabled/"+input, func(t *testing.T) { check(schema, input, "matches") })
		t.Run("disabled/"+input, func(t *testing.T) { check(queryJSONSchema(false), input, "matches") })
		t.Run("non-dynamic/"+input, func(t *testing.T) {
			s := queryJSONSchema(false)
			s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 105, Name: "$meta", DataType: schemapb.DataType_JSON})
			check(s, input, "matches")
		})
	}
	for _, output := range []string{"$meta", `$meta["x"]`, "payload", `payload["other"]`, `(payload["other"])`, `foo["bar"]`} {
		t.Run("output/"+output, func(t *testing.T) { check(schema, "message", output) })
	}
	for _, input := range []string{"payload", `payload["message"]`} {
		t.Run("overwrite/"+input, func(t *testing.T) { check(schema, input, input) })
	}
}

func TestDataFrameInputPlanRejectsUnhintedGrepJSONInputs(t *testing.T) {
	paramtable.Init()
	for _, input := range []string{"payload", "$meta", `payload["message"]`, `$meta["log"]["message"]`} {
		t.Run(input, func(t *testing.T) {
			repr := &ChainRepr{Operators: []OperatorRepr{{Type: types.OpTypeMap, Inputs: []string{input}}}}
			result, err := CompileDataFrameInputPlan(repr, queryJSONSchema(true))
			require.Nil(t, result)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Equal(t, merr.InputError, merr.GetErrorType(err))
		})
	}
}

func TestPrepareQueryChainInvalidSchemaIsInternal(t *testing.T) {
	schema := querySchemaFixture()
	schema.Fields[1].FieldID = schema.Fields[0].FieldID
	result, err := PrepareQueryChain([]*schemapb.FunctionChain{queryChainFixture()}, schema)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Equal(t, merr.SystemError, merr.GetErrorType(err))
}

func TestPrepareQueryGrepUseInvertedIndex(t *testing.T) {
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Text, schemapb.DataType_VarChar, schemapb.DataType_JSON} {
		for _, enabled := range []bool{false, true} {
			for _, input := range []string{"message", `message["body"]`} {
				pb, schema := queryChainFixture(), querySchemaFixture()
				pb.Ops[0].Inputs[0] = input
				pb.Ops[0].Params["use_inverted_index"] = &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_BoolValue{BoolValue: true}}
				schema.Fields[1].DataType = dataType
				if enabled {
					schema.Fields[1].TypeParams = []*commonpb.KeyValuePair{{Key: "enable_match", Value: "true"}, {Key: "enable_analyzer", Value: "true"}}
				}
				_, err := PrepareQueryChain([]*schemapb.FunctionChain{pb}, schema)
				if enabled && dataType != schemapb.DataType_JSON && input == "message" {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, merr.ErrParameterInvalid)
					require.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
				}
			}
		}
	}
}
