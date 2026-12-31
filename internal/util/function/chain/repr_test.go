/*
 * # Licensed to the LF AI & Data foundation under one
 * # or more contributor license agreements. See the NOTICE file
 * # distributed with this work for additional information
 * # regarding copyright ownership. The ASF licenses this file
 * # to you under the Apache License, Version 2.0 (the
 * # "License"); you may not use this file except in compliance
 * # with the License. You may obtain a copy of the License at
 * #
 * #     http://www.apache.org/licenses/LICENSE-2.0
 * #
 * # Unless required by applicable law or agreed to in writing, software
 * # distributed under the License is distributed on an "AS IS" BASIS,
 * # WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * # See the License for the specific language governing permissions and
 * # limitations under the License.
 */

package chain

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	chainexpr "github.com/milvus-io/milvus/internal/util/function/chain/expr"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/internal/util/function/pyudf"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestQueryNodeChainsWriteScore(t *testing.T) {
	for _, stage := range []schemapb.FunctionChainStage{
		schemapb.FunctionChainStage_FunctionChainStageL0Rerank,
		schemapb.FunctionChainStage_FunctionChainStageL1Rerank,
		schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
	} {
		for _, output := range []string{"temporary", "$score", " $score "} {
			t.Run(fmt.Sprintf("%s/%s", stage, output), func(t *testing.T) {
				chains := []*schemapb.FunctionChain{nil, {Stage: stage, Ops: []*schemapb.FunctionChainOp{nil, {Op: "map", Outputs: []string{output}}}}}
				expected := stage != schemapb.FunctionChainStage_FunctionChainStageL2Rerank && strings.TrimSpace(output) == "$score"
				require.Equal(t, expected, QueryNodeChainsWriteScore(chains))
			})
		}
	}
	require.False(t, QueryNodeChainsWriteScore(nil))
}

func TestDisabledPyUDFErrorThroughFunctionChain(t *testing.T) {
	item := &paramtable.Get().FunctionCfg.PyUDFEnabled
	old := item.SwapTempValue("false")
	t.Cleanup(func() { item.SwapTempValue(old) })
	// Match Proxy startup: capture the disabled configuration without starting
	// Python, so execution tests the disabled error rather than an uninitialized runtime.
	require.NoError(t, pyudf.StartSupervisor(context.Background()))
	pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer pool.AssertSize(t, 0)
	repr := &ChainRepr{
		Stage: types.StageL2Rerank,
		Operators: []OperatorRepr{{
			Type: types.OpTypeMap,
			Function: &FunctionRepr{
				Name: chainexpr.PyUDFFuncName,
				Params: map[string]*schemapb.FunctionParamValue{
					"resource_name": {Value: &schemapb.FunctionParamValue_StringValue{StringValue: "rank_udf"}},
				},
				Args: []*schemapb.FunctionChainExprArg{{Arg: &schemapb.FunctionChainExprArg_Column{Column: &schemapb.FunctionChainColumnArg{Name: types.ScoreFieldName}}}},
			},
			Inputs: []string{types.ScoreFieldName}, Outputs: []string{types.ScoreFieldName},
		}},
	}
	fc, err := FuncChainFromRepr(repr, pool)
	require.NoError(t, err, "construction and stage validation do not initialize runtime resources")
	builder := array.NewFloat32Builder(pool)
	builder.Append(1)
	values := builder.NewArray()
	builder.Release()
	dfBuilder := NewDataFrameBuilder().SetChunkSizes([]int64{1})
	require.NoError(t, dfBuilder.AddColumnFromChunks(types.ScoreFieldName, []arrow.Array{values}))
	df := dfBuilder.Build()
	defer df.Release()
	_, err = fc.ExecuteWithContext(context.Background(), df)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "function.pyUDF.enabled is false")
	status := merr.Status(err)
	require.EqualValues(t, 1100, status.Code)
	require.Equal(t, "true", status.ExtraInfo[merr.InputErrorFlagKey])
	require.False(t, status.Retriable)
}

// MockFunctionExpr is a mock implementation of FunctionExpr for testing.
type MockFunctionExpr struct {
	name string
}

func (m *MockFunctionExpr) Name() string {
	return m.name
}

func (m *MockFunctionExpr) OutputDataTypes() []arrow.DataType {
	return []arrow.DataType{arrow.PrimitiveTypes.Float32}
}

func (m *MockFunctionExpr) IsRunnable(stage string) bool {
	return true
}

func (m *MockFunctionExpr) Execute(ctx *types.FuncContext, inputs []types.ExprInput) ([]*arrow.Chunked, error) {
	return types.RequireColumns(m.name, inputs)
}

// MockBooleanFunctionExpr is a mock implementation that returns boolean type.
type MockBooleanFunctionExpr struct {
	name string
}

func (m *MockBooleanFunctionExpr) Name() string {
	return m.name
}

func (m *MockBooleanFunctionExpr) OutputDataTypes() []arrow.DataType {
	return []arrow.DataType{arrow.FixedWidthTypes.Boolean}
}

func (m *MockBooleanFunctionExpr) IsRunnable(stage string) bool {
	return true
}

func (m *MockBooleanFunctionExpr) Execute(ctx *types.FuncContext, inputs []types.ExprInput) ([]*arrow.Chunked, error) {
	return types.RequireColumns(m.name, inputs)
}

func init() {
	// Register mock_filter function for testing
	types.RegisterFunction("mock_filter", types.FunctionDefinition{Factory: func(_ types.FunctionBuildContext, _ types.FunctionConfig) (types.FunctionExpr, error) {
		return &MockBooleanFunctionExpr{name: "mock_filter"}, nil
	}})
}

func TestParseFuncChainProto_BasicOperators(t *testing.T) {
	pb := &schemapb.FunctionChain{
		Name:  "test-chain",
		Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
		Ops: []*schemapb.FunctionChainOp{
			{
				Op:     "sort",
				Inputs: []string{"score"},
				Params: map[string]*schemapb.FunctionParamValue{
					"desc": boolParam(true),
				},
			},
			{
				Op: "limit",
				Params: map[string]*schemapb.FunctionParamValue{
					"limit":  intParam(10),
					"offset": intParam(5),
				},
			},
		},
	}

	chain, err := ParseFuncChainProto(pb, memory.NewGoAllocator())
	assert.NoError(t, err)
	assert.NotNil(t, chain)
	assert.Equal(t, "test-chain", chain.name)
	assert.Equal(t, types.StageL2Rerank, chain.Stage())
	assert.Len(t, chain.operators, 2)

	assert.IsType(t, &SortOp{}, chain.operators[0])
	assert.IsType(t, &LimitOp{}, chain.operators[1])
}

func TestFilterOperatorRejected(t *testing.T) {
	for _, functionName := range []string{"mock_filter", chainexpr.PyUDFFuncName} {
		t.Run(functionName, func(t *testing.T) {
			pb := &schemapb.FunctionChain{
				Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
				Ops: []*schemapb.FunctionChainOp{{
					Op: types.OpTypeFilter,
					Expr: &schemapb.FunctionChainExpr{
						Name: functionName,
						Args: []*schemapb.FunctionChainExprArg{columnArg("score")},
					},
				}},
			}
			_, err := ProtoChainToRepr(pb)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Contains(t, err.Error(), "unknown operator type: filter")
			_, err = ParseFuncChainProto(pb, memory.NewGoAllocator())
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Contains(t, err.Error(), "unknown operator type: filter")
		})
	}
	_, err := operatorFromRepr(&OperatorRepr{Type: types.OpTypeFilter})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Contains(t, err.Error(), "unknown operator type: filter")
}

func TestParseFuncChainProto_UnknownOperator(t *testing.T) {
	_, err := ParseFuncChainProto(&schemapb.FunctionChain{
		Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
		Ops: []*schemapb.FunctionChainOp{
			{Op: "unknown_op"},
		},
	}, memory.NewGoAllocator())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "unknown operator type")
}

func TestParseFuncChainProto_MissingStage(t *testing.T) {
	_, err := ParseFuncChainProto(&schemapb.FunctionChain{
		Ops: []*schemapb.FunctionChainOp{
			{
				Op: "limit",
				Params: map[string]*schemapb.FunctionParamValue{
					"limit": intParam(10),
				},
			},
		},
	}, memory.NewGoAllocator())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported function chain stage")
}

func TestParseFuncChainProto_MissingParams(t *testing.T) {
	testCases := []struct {
		name   string
		chain  *schemapb.FunctionChain
		errMsg string
	}{
		{
			name: "filter missing function",
			chain: &schemapb.FunctionChain{
				Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
				Ops:   []*schemapb.FunctionChainOp{{Op: "filter"}},
			},
			errMsg: "unknown operator type: filter",
		},
		{
			name: "filter missing inputs",
			chain: &schemapb.FunctionChain{
				Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
				Ops: []*schemapb.FunctionChainOp{{
					Op:   "filter",
					Expr: &schemapb.FunctionChainExpr{Name: "mock_filter"},
				}},
			},
			errMsg: "unknown operator type: filter",
		},
		{
			name: "sort missing column",
			chain: &schemapb.FunctionChain{
				Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
				Ops:   []*schemapb.FunctionChainOp{{Op: "sort"}},
			},
			errMsg: "sort_op: column is required",
		},
		{
			name: "limit invalid limit",
			chain: &schemapb.FunctionChain{
				Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
				Ops: []*schemapb.FunctionChainOp{{
					Op: "limit",
					Params: map[string]*schemapb.FunctionParamValue{
						"limit": intParam(0),
					},
				}},
			},
			errMsg: "limit_op: limit must be positive",
		},
		{
			name: "map missing function",
			chain: &schemapb.FunctionChain{
				Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
				Ops:   []*schemapb.FunctionChainOp{{Op: "map"}},
			},
			errMsg: "map operator requires function",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseFuncChainProto(tc.chain, memory.NewGoAllocator())
			assert.Error(t, err)
			assert.Contains(t, err.Error(), tc.errMsg)
		})
	}
}

func TestParseFuncChainProto_UnknownFunction(t *testing.T) {
	_, err := ParseFuncChainProto(&schemapb.FunctionChain{
		Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
		Ops: []*schemapb.FunctionChainOp{
			{
				Op: "map",
				Expr: &schemapb.FunctionChainExpr{
					Name:   "UNKNOWN_FUNC",
					Params: map[string]*schemapb.FunctionParamValue{},
				},
			},
		},
	}, memory.NewGoAllocator())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "unknown function")
}

func TestParseFuncChainProto_RoundDecimalFunction(t *testing.T) {
	chain, err := ParseFuncChainProto(&schemapb.FunctionChain{
		Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
		Ops: []*schemapb.FunctionChainOp{
			{
				Op:      types.OpTypeMap,
				Outputs: []string{types.ScoreFieldName},
				Expr: &schemapb.FunctionChainExpr{
					Name: "round_decimal",
					Args: []*schemapb.FunctionChainExprArg{columnArg(types.ScoreFieldName)},
					Params: map[string]*schemapb.FunctionParamValue{
						"decimal": intParam(2),
					},
				},
			},
		},
	}, memory.NewGoAllocator())
	require.NoError(t, err)
	require.NotNil(t, chain)
	assert.Len(t, chain.operators, 1)
	assert.IsType(t, &MapOp{}, chain.operators[0])
}

func TestParseFuncChainProtoPyUDFRejectsMixedLiteralArgs(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	for _, tc := range []struct {
		name    string
		args    []*schemapb.FunctionChainExprArg
		message string
	}{
		{"column and integer", []*schemapb.FunctionChainExprArg{columnArg("$score"), literalArg(intParam(1))}, "py_udf: literal expr arg[1] is not supported"},
		{"double and column", []*schemapb.FunctionChainExprArg{literalArg(doubleParam(0.5)), columnArg("$score")}, "py_udf: literal expr arg[0] is not supported"},
		{"column and string", []*schemapb.FunctionChainExprArg{columnArg("$score"), literalArg(stringParam("const"))}, "py_udf: literal expr arg[1] is not supported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseFuncChainProto(&schemapb.FunctionChain{
				Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
				Ops: []*schemapb.FunctionChainOp{{
					Op:      types.OpTypeMap,
					Outputs: []string{"$score"},
					Expr: &schemapb.FunctionChainExpr{
						Name:   chainexpr.PyUDFFuncName,
						Args:   tc.args,
						Params: map[string]*schemapb.FunctionParamValue{"resource_name": stringParam("rank_udf")},
					},
				}},
			}, pool)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Equal(t, merr.InputError, merr.GetErrorType(err))
			require.ErrorContains(t, err, tc.message)
		})
	}
}

func TestRoundDecimalRejectsInvalidArgsAtConstruction(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []*schemapb.FunctionChainExprArg
		message string
	}{
		{"no input", nil, "expected 1 input column, got 0"},
		{"two inputs", []*schemapb.FunctionChainExprArg{columnArg(types.ScoreFieldName), columnArg("price")}, "expected 1 input column, got 2"},
		{"literal", []*schemapb.FunctionChainExprArg{literalArg(intParam(1))}, "literal expr arg[0] is not supported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := FunctionFromRepr(&FunctionRepr{
				Name: chainexpr.RoundDecimalFuncName, Args: tc.args,
				Params: map[string]*schemapb.FunctionParamValue{"decimal": intParam(2)},
			})
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "round_decimal: "+tc.message)
			require.Equal(t, merr.InputError, merr.GetErrorType(err))
		})
	}
}

func TestProtoOpToReprDerivesInputsFromExprArgs(t *testing.T) {
	repr, err := ProtoOpToRepr(&schemapb.FunctionChainOp{
		Op: types.OpTypeMap,
		Params: map[string]*schemapb.FunctionParamValue{
			types.InputDataTypesParam: arrayParam(
				intParam(int64(schemapb.DataType_Float)),
				intParam(int64(schemapb.DataType_VarChar)),
				intParam(int64(schemapb.DataType_Float)),
			),
		},
		Expr: &schemapb.FunctionChainExpr{
			Name: "expr",
			Args: []*schemapb.FunctionChainExprArg{
				columnArg("$score"),
				literalArg(intParam(100)),
				columnArg("tag"),
				columnArg("$score"),
			},
			Params: map[string]*schemapb.FunctionParamValue{
				"expr": stringParam("($0 > $1) && ($2 != \"dog\")"),
			},
		},
		Outputs: []string{"new_score"},
	})
	require.NoError(t, err)
	require.NotNil(t, repr)
	assert.Equal(t, []string{"$score", "tag", "$score"}, repr.Inputs)
	assert.Equal(t, []schemapb.DataType{
		schemapb.DataType_Float,
		schemapb.DataType_VarChar,
		schemapb.DataType_Float,
	}, repr.InputDataTypes)
	assert.NotContains(t, repr.Params, types.InputDataTypesParam)
	assert.Equal(t, []string{"new_score"}, repr.Outputs)
	require.NotNil(t, repr.Function)
	assert.Equal(t, "expr", repr.Function.Name)
	require.Len(t, repr.Function.Args, 4)
	assert.Equal(t, "($0 > $1) && ($2 != \"dog\")", repr.Function.Params["expr"].GetStringValue())
}

func TestProtoOpToReprInputDataTypes(t *testing.T) {
	pb := &schemapb.FunctionChainOp{
		Op:     types.OpTypeSort,
		Inputs: []string{`metadata["price"]`, "$id"},
		Params: map[string]*schemapb.FunctionParamValue{
			"desc": boolParam(true),
			types.InputDataTypesParam: arrayParam(
				intParam(int64(schemapb.DataType_Double)),
				intParam(int64(schemapb.DataType_None)),
			),
		},
	}

	repr, err := ProtoOpToRepr(pb)
	require.NoError(t, err)
	assert.Equal(t, []schemapb.DataType{schemapb.DataType_Double, schemapb.DataType_None}, repr.InputDataTypes)
	assert.NotContains(t, repr.Params, types.InputDataTypesParam)
	assert.Contains(t, repr.Params, "desc")
	assert.Contains(t, pb.GetParams(), types.InputDataTypesParam, "conversion must not mutate the request proto")

	_, err = ProtoOpToRepr(&schemapb.FunctionChainOp{
		Op:     types.OpTypeSort,
		Inputs: []string{"score"},
		Params: map[string]*schemapb.FunctionParamValue{
			types.InputDataTypesParam: arrayParam(),
		},
	})
	assert.ErrorContains(t, err, "does not match input count")

	_, err = ProtoOpToRepr(&schemapb.FunctionChainOp{
		Op:     types.OpTypeSort,
		Inputs: []string{"score"},
		Params: map[string]*schemapb.FunctionParamValue{
			types.InputDataTypesParam: stringParam("Double"),
		},
	})
	assert.ErrorContains(t, err, "must be an array")

	_, err = ProtoOpToRepr(&schemapb.FunctionChainOp{
		Op:     types.OpTypeSort,
		Inputs: []string{"score"},
		Params: map[string]*schemapb.FunctionParamValue{
			types.InputDataTypesParam: arrayParam(stringParam("Double")),
		},
	})
	assert.ErrorContains(t, err, "must be an int64")

	_, err = ProtoOpToRepr(&schemapb.FunctionChainOp{
		Op:     types.OpTypeSort,
		Inputs: []string{"score"},
		Params: map[string]*schemapb.FunctionParamValue{
			types.InputDataTypesParam: arrayParam(intParam(9999)),
		},
	})
	assert.ErrorContains(t, err, "unknown data type value")
}

func TestProtoChainToReprBuildsInfo(t *testing.T) {
	repr, err := ProtoChainToRepr(&schemapb.FunctionChain{
		Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
		Ops: []*schemapb.FunctionChainOp{
			{
				Op: types.OpTypeMap,
				Expr: &schemapb.FunctionChainExpr{
					Name: "decay",
					Args: []*schemapb.FunctionChainExprArg{columnArg("ts")},
				},
				Outputs: []string{"score1"},
			},
			{
				Op: types.OpTypeMap,
				Expr: &schemapb.FunctionChainExpr{
					Name: "sum",
					Args: []*schemapb.FunctionChainExprArg{
						columnArg("score1"),
						columnArg("$score"),
					},
				},
				Outputs: []string{"$score"},
			},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, repr)
	assert.Equal(t, []string{"ts", "$score"}, repr.Info.RequiredInputs)
	assert.Equal(t, []string{"score1", "$score"}, repr.Info.WrittenNames)
	require.Len(t, repr.Info.Ops, 2)
	assert.Equal(t, []string{"ts"}, repr.Info.Ops[0].ReadNames)
	assert.Equal(t, []string{"score1"}, repr.Info.Ops[0].WriteNames)
	assert.Equal(t, []string{"score1", "$score"}, repr.Info.Ops[1].ReadNames)
	assert.Equal(t, []string{"$score"}, repr.Info.Ops[1].WriteNames)
}

func TestRefreshInfoUsesExplicitDependencies(t *testing.T) {
	tests := []struct {
		name           string
		op             OperatorRepr
		wantReads      []string
		wantWrites     []string
		wantRequired   []string
		wantAllWritten []string
	}{
		{
			name:           "sort uses explicit inputs only",
			op:             OperatorRepr{Type: types.OpTypeSort, Inputs: []string{types.ScoreFieldName}},
			wantReads:      []string{types.ScoreFieldName},
			wantWrites:     nil,
			wantRequired:   []string{types.ScoreFieldName},
			wantAllWritten: []string{},
		},
		{
			name: "group by has no declared field dependencies",
			op: OperatorRepr{Type: types.OpTypeGroupBy, Params: map[string]*schemapb.FunctionParamValue{
				"field":      stringParam("$group_by_101"),
				"group_size": intParam(2),
				"limit":      intParam(10),
			}},
			wantReads:      nil,
			wantWrites:     nil,
			wantRequired:   []string{},
			wantAllWritten: []string{},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			repr := &ChainRepr{Operators: []OperatorRepr{test.op}}
			require.NoError(t, repr.RefreshInfo())
			require.Len(t, repr.Info.Ops, 1)
			assert.Len(t, repr.Operators[0].InputDataTypes, len(test.op.Inputs))
			assert.Equal(t, test.wantReads, repr.Info.Ops[0].ReadNames)
			assert.Equal(t, test.wantWrites, repr.Info.Ops[0].WriteNames)
			assert.Equal(t, test.wantRequired, repr.Info.RequiredInputs)
			assert.Equal(t, test.wantAllWritten, repr.Info.WrittenNames)
		})
	}
}

func TestProtoChainToReprPreservesDuplicateOpInputsAndDeduplicatesRequiredInputs(t *testing.T) {
	repr, err := ProtoChainToRepr(&schemapb.FunctionChain{
		Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
		Ops: []*schemapb.FunctionChainOp{
			{
				Op: types.OpTypeMap,
				Expr: &schemapb.FunctionChainExpr{
					Name: "expr",
					Args: []*schemapb.FunctionChainExprArg{
						columnArg("a"),
						columnArg("a"),
						columnArg("b"),
					},
				},
				Outputs: []string{"result"},
			},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, repr)
	require.Len(t, repr.Operators, 1)
	assert.Equal(t, []string{"a", "a", "b"}, repr.Operators[0].Inputs)
	assert.Equal(t, []string{"a", "a", "b"}, repr.Info.Ops[0].ReadNames)
	assert.Equal(t, []string{"a", "b"}, repr.Info.RequiredInputs)
}

func TestProtoStageToReprStage(t *testing.T) {
	tests := []struct {
		stage    schemapb.FunctionChainStage
		expected string
	}{
		{schemapb.FunctionChainStage_FunctionChainStageQueryScan, types.StageQueryScan},
		{schemapb.FunctionChainStage_FunctionChainStageIngestion, types.StageIngestion},
		{schemapb.FunctionChainStage_FunctionChainStagePreProcess, types.StagePreProcess},
		{schemapb.FunctionChainStage_FunctionChainStageL0Rerank, types.StageL0Rerank},
		{schemapb.FunctionChainStage_FunctionChainStageL1Rerank, types.StageL1Rerank},
		{schemapb.FunctionChainStage_FunctionChainStageL2Rerank, types.StageL2Rerank},
		{schemapb.FunctionChainStage_FunctionChainStagePostProcess, types.StagePostProcess},
	}
	for _, tc := range tests {
		t.Run(tc.stage.String(), func(t *testing.T) {
			stage, err := ProtoStageToReprStage(tc.stage)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, stage)
		})
	}

	_, err := ProtoStageToReprStage(schemapb.FunctionChainStage_FunctionChainStageUnspecified)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported function chain stage")
}

func TestIsFunctionChainSystemName(t *testing.T) {
	assert.True(t, IsFunctionChainSystemName("$score"))
	assert.True(t, IsFunctionChainSystemName("$id"))
	assert.True(t, IsFunctionChainSystemName("$unknown"))
	assert.False(t, IsFunctionChainSystemName("$meta"))
	assert.False(t, IsFunctionChainSystemName(`$meta["value"]`))
	assert.False(t, IsFunctionChainSystemName("score"))
	assert.False(t, IsFunctionChainSystemName(""))
}

func TestFunctionChainExprArgInput(t *testing.T) {
	input, err := FunctionChainExprArgInput(columnArg(" ts "))
	require.NoError(t, err)
	assert.Equal(t, "ts", input)

	input, err = FunctionChainExprArgInput(literalArg(stringParam("value")))
	require.NoError(t, err)
	assert.Empty(t, input)

	_, err = FunctionChainExprArgInput(nil)
	assert.ErrorContains(t, err, "function chain expr arg is nil")

	_, err = FunctionChainExprArgInput(columnArg(" "))
	assert.ErrorContains(t, err, "column name is empty")

	_, err = FunctionChainExprArgInput(&schemapb.FunctionChainExprArg{})
	assert.ErrorContains(t, err, "function chain expr arg is unset")
}

func TestProtoConversionErrors(t *testing.T) {
	_, err := ProtoChainToRepr(nil)
	assert.ErrorContains(t, err, "function chain proto is nil")

	_, err = ProtoOpToRepr(nil)
	assert.ErrorContains(t, err, "op proto is nil")

	_, err = ProtoOpToRepr(&schemapb.FunctionChainOp{Op: " "})
	assert.ErrorContains(t, err, "op name is empty")

	_, err = ProtoOpToRepr(&schemapb.FunctionChainOp{Op: "map", Inputs: []string{" "}})
	assert.ErrorContains(t, err, "input name is empty")

	_, _, err = ProtoExprToRepr(&schemapb.FunctionChainExpr{Name: " "})
	assert.ErrorContains(t, err, "expr name is empty")
}

func TestFunctionFromReprWithContextPassesTypedConfigAndContext(t *testing.T) {
	funcName := "mock_context_function"
	extraInfo := &models.ModelExtraInfo{ClusterID: "cluster-1", DBName: "db-1", BatchFactor: 7}
	params := map[string]*schemapb.FunctionParamValue{"name": stringParam("custom")}
	args := []*schemapb.FunctionChainExprArg{columnArg("text"), literalArg(intParam(10))}

	called := false
	err := types.RegisterFunction(funcName, types.FunctionDefinition{Factory: func(ctx types.FunctionBuildContext, cfg types.FunctionConfig) (types.FunctionExpr, error) {
		called = true
		assert.Same(t, extraInfo, ctx.ModelExtraInfo)
		assert.Equal(t, funcName, cfg.Name)
		assert.Same(t, params["name"], cfg.Params["name"])
		require.Len(t, cfg.Args, 2)
		assert.Same(t, args[0], cfg.Args[0])
		assert.Same(t, args[1], cfg.Args[1])
		return &MockFunctionExpr{name: cfg.Name}, nil
	}})
	require.NoError(t, err)

	fn, err := FunctionFromReprWithContext(&FunctionRepr{
		Name:   funcName,
		Params: params,
		Args:   args,
	}, types.FunctionBuildContext{ModelExtraInfo: extraInfo})
	require.NoError(t, err)
	require.NotNil(t, fn)
	assert.True(t, called)
	assert.Equal(t, funcName, fn.Name())
}

func TestFunctionFromReprWithContextRejectsLiteralArgsByDefault(t *testing.T) {
	_, err := FunctionFromReprWithContext(&FunctionRepr{
		Name:   chainexpr.RoundDecimalFuncName,
		Params: map[string]*schemapb.FunctionParamValue{"decimal": intParam(2)},
		Args:   []*schemapb.FunctionChainExprArg{literalArg(intParam(10))},
	}, types.FunctionBuildContext{})
	require.ErrorContains(t, err, "round_decimal: literal expr arg[0] is not supported")
}

func TestNumCombineLiteralArgs(t *testing.T) {
	repr := &FunctionRepr{
		Name: chainexpr.NumCombineFuncName,
		Args: []*schemapb.FunctionChainExprArg{columnArg("score"), literalArg(intParam(10)), literalArg(doubleParam(0.5))},
	}
	_, err := FunctionFromReprWithContext(repr, types.FunctionBuildContext{})
	require.NoError(t, err)
	for _, arg := range []*schemapb.FunctionChainExprArg{
		{},
		literalArg(nil),
		literalArg(&schemapb.FunctionParamValue{}),
		literalArg(stringParam("1")),
		literalArg(boolParam(true)),
		literalArg(doubleParam(math.NaN())),
		literalArg(doubleParam(math.Inf(-1))),
	} {
		repr.Args[1] = arg
		_, err := FunctionFromReprWithContext(repr, types.FunctionBuildContext{})
		require.ErrorContains(t, err, "finite numeric literal")
	}
}

func TestParseFuncChainProtoNumCombineMixedArgsAndClamp(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	pb := &schemapb.FunctionChain{
		Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
		Ops: []*schemapb.FunctionChainOp{
			{
				Op:      types.OpTypeMap,
				Outputs: []string{"mixed"},
				Expr: &schemapb.FunctionChainExpr{
					Name: chainexpr.NumCombineFuncName,
					Args: []*schemapb.FunctionChainExprArg{
						literalArg(intParam(2)),
						columnArg(types.ScoreFieldName),
						literalArg(doubleParam(10)),
					},
					Params: map[string]*schemapb.FunctionParamValue{
						types.NumCombineParamMode:       stringParam(types.NumCombineModeWeightedAvg),
						types.NumCombineParamWeights:    arrayParam(doubleParam(1), doubleParam(2), doubleParam(1)),
						types.NumCombineParamNullPolicy: stringParam("skip"),
						types.NumCombineParamMaxValue:   doubleParam(5),
					},
				},
			},
			{
				Op:      types.OpTypeMap,
				Outputs: []string{"first_skip"},
				Expr: &schemapb.FunctionChainExpr{
					Name: chainexpr.NumCombineFuncName,
					Args: []*schemapb.FunctionChainExprArg{
						columnArg(types.ScoreFieldName),
						literalArg(doubleParam(7)),
						columnArg(types.ScoreFieldName),
					},
					Params: map[string]*schemapb.FunctionParamValue{
						types.NumCombineParamMode:       stringParam(types.NumCombineModeFirst),
						types.NumCombineParamNullPolicy: stringParam("skip"),
					},
				},
			},
			{
				Op:      types.OpTypeMap,
				Outputs: []string{"first_zero"},
				Expr: &schemapb.FunctionChainExpr{
					Name: chainexpr.NumCombineFuncName,
					Args: []*schemapb.FunctionChainExprArg{
						columnArg(types.ScoreFieldName),
						literalArg(doubleParam(7)),
					},
					Params: map[string]*schemapb.FunctionParamValue{
						types.NumCombineParamMode:       stringParam(types.NumCombineModeFirst),
						types.NumCombineParamNullPolicy: stringParam("as_zero"),
					},
				},
			},
			{
				Op:      types.OpTypeMap,
				Outputs: []string{"first_prop"},
				Expr: &schemapb.FunctionChainExpr{
					Name: chainexpr.NumCombineFuncName,
					Args: []*schemapb.FunctionChainExprArg{
						columnArg(types.ScoreFieldName),
						literalArg(doubleParam(7)),
					},
					Params: map[string]*schemapb.FunctionParamValue{
						types.NumCombineParamMode:       stringParam(types.NumCombineModeFirst),
						types.NumCombineParamNullPolicy: stringParam("propagate"),
					},
				},
			},
			{
				Op:      types.OpTypeMap,
				Outputs: []string{"clamped"},
				Expr: &schemapb.FunctionChainExpr{
					Name: chainexpr.NumCombineFuncName,
					Args: []*schemapb.FunctionChainExprArg{columnArg(types.ScoreFieldName)},
					Params: map[string]*schemapb.FunctionParamValue{
						types.NumCombineParamMinValue: doubleParam(0.5),
						types.NumCombineParamMaxValue: doubleParam(3),
					},
				},
			},
		},
	}

	fc, err := ParseFuncChainProto(pb, pool)
	require.NoError(t, err)

	b0 := array.NewFloat32Builder(pool)
	b0.AppendValues([]float32{-1, 4, 0}, []bool{true, true, false})
	chunk0 := b0.NewArray()
	b0.Release()
	b1 := array.NewFloat32Builder(pool)
	chunk1 := b1.NewArray()
	b1.Release()
	dfBuilder := NewDataFrameBuilder().SetChunkSizes([]int64{3, 0})
	require.NoError(t, dfBuilder.AddColumnFromChunks(types.ScoreFieldName, []arrow.Array{chunk0, chunk1}))
	df := dfBuilder.Build()
	defer df.Release()

	result, err := fc.ExecuteWithContext(context.Background(), df)
	require.NoError(t, err)
	defer result.Release()

	// Multi-chunk shape including an empty chunk is preserved.
	mixedCol := result.Column("mixed")
	require.Len(t, mixedCol.Chunks(), 2)
	require.Zero(t, mixedCol.Chunk(1).Len())
	mixed := mixedCol.Chunk(0).(*array.Float32)
	require.Equal(t, []float32{2.5, 5, 5}, mixed.Float32Values())

	firstSkip := result.Column("first_skip").Chunk(0).(*array.Float32)
	require.Equal(t, []float32{-1, 4, 7}, firstSkip.Float32Values())

	firstZero := result.Column("first_zero").Chunk(0).(*array.Float32)
	require.Equal(t, []float32{-1, 4, 0}, firstZero.Float32Values())

	firstProp := result.Column("first_prop").Chunk(0).(*array.Float32)
	require.Equal(t, []float32{-1, 4}, firstProp.Float32Values()[:2])
	require.True(t, firstProp.IsNull(2))

	clamped := result.Column("clamped").Chunk(0).(*array.Float32)
	require.Equal(t, []float32{0.5, 3}, clamped.Float32Values()[:2])
	require.True(t, clamped.IsNull(2))

	// num_combine rejects all-literal arguments during expression construction.
	_, err = ParseFuncChainProto(&schemapb.FunctionChain{
		Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
		Ops: []*schemapb.FunctionChainOp{{
			Op:      types.OpTypeMap,
			Outputs: []string{"only_lit"},
			Expr: &schemapb.FunctionChainExpr{
				Name: chainexpr.NumCombineFuncName,
				Args: []*schemapb.FunctionChainExprArg{literalArg(intParam(1)), literalArg(doubleParam(2))},
			},
		}},
	}, pool)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "num_combine: at least one input column is required")
}

func TestFunctionFromReprWithContextErrors(t *testing.T) {
	_, err := FunctionFromReprWithContext(nil, types.FunctionBuildContext{})
	assert.ErrorContains(t, err, "function repr is nil")

	_, err = FunctionFromReprWithContext(&FunctionRepr{}, types.FunctionBuildContext{})
	assert.ErrorContains(t, err, "function name is required")
}

func TestFuncChainFromReprWithContextPassesBuildContext(t *testing.T) {
	funcName := "mock_chain_context_function"
	extraInfo := &models.ModelExtraInfo{ClusterID: "cluster-2", DBName: "db-2", BatchFactor: 11}
	params := map[string]*schemapb.FunctionParamValue{"flag": boolParam(true)}
	args := []*schemapb.FunctionChainExprArg{columnArg("score")}

	called := false
	err := types.RegisterFunction(funcName, types.FunctionDefinition{Factory: func(ctx types.FunctionBuildContext, cfg types.FunctionConfig) (types.FunctionExpr, error) {
		called = true
		assert.Same(t, extraInfo, ctx.ModelExtraInfo)
		assert.Equal(t, funcName, cfg.Name)
		assert.Same(t, params["flag"], cfg.Params["flag"])
		require.Len(t, cfg.Args, 1)
		assert.Same(t, args[0], cfg.Args[0])
		return &MockFunctionExpr{name: cfg.Name}, nil
	}})
	require.NoError(t, err)

	repr := &ChainRepr{
		Name:  "context-chain",
		Stage: types.StageL2Rerank,
		Operators: []OperatorRepr{
			{
				Type: types.OpTypeMap,
				Function: &FunctionRepr{
					Name:   funcName,
					Params: params,
					Args:   args,
				},
				Inputs:  []string{"score"},
				Outputs: []string{"new_score"},
			},
		},
	}

	chain, err := FuncChainFromReprWithContext(repr, memory.NewGoAllocator(), types.FunctionBuildContext{
		ModelExtraInfo: extraInfo,
	})
	require.NoError(t, err)
	require.NotNil(t, chain)
	assert.True(t, called)
	assert.Len(t, chain.operators, 1)
}

func TestFuncChainFromRepr(t *testing.T) {
	repr := &ChainRepr{
		Name:  "repr-chain",
		Stage: types.StageL2Rerank,
		Operators: []OperatorRepr{
			{
				Type:   types.OpTypeSort,
				Inputs: []string{"a"},
				Params: map[string]*schemapb.FunctionParamValue{
					"desc": boolParam(true),
				},
			},
			{
				Type: types.OpTypeLimit,
				Params: map[string]*schemapb.FunctionParamValue{
					"limit":  intParam(100),
					"offset": intParam(10),
				},
			},
		},
	}

	chain, err := FuncChainFromRepr(repr, memory.NewGoAllocator())
	assert.NoError(t, err)
	assert.NotNil(t, chain)
	assert.Equal(t, "repr-chain", chain.name)
	assert.Len(t, chain.operators, 2)
}

func columnArg(name string) *schemapb.FunctionChainExprArg {
	return &schemapb.FunctionChainExprArg{Arg: &schemapb.FunctionChainExprArg_Column{Column: &schemapb.FunctionChainColumnArg{Name: name}}}
}

func literalArg(value *schemapb.FunctionParamValue) *schemapb.FunctionChainExprArg {
	return &schemapb.FunctionChainExprArg{Arg: &schemapb.FunctionChainExprArg_Literal{Literal: value}}
}

func boolParam(value bool) *schemapb.FunctionParamValue {
	return &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_BoolValue{BoolValue: value}}
}

func intParam(value int64) *schemapb.FunctionParamValue {
	return &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: value}}
}

func doubleParam(value float64) *schemapb.FunctionParamValue {
	return &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_DoubleValue{DoubleValue: value}}
}

func stringParam(value string) *schemapb.FunctionParamValue {
	return &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_StringValue{StringValue: value}}
}

func bytesParam(value []byte) *schemapb.FunctionParamValue {
	return &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_BytesValue{BytesValue: value}}
}

func arrayParam(values ...*schemapb.FunctionParamValue) *schemapb.FunctionParamValue {
	return &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_ArrayValue{ArrayValue: &schemapb.FunctionParamArray{Values: values}}}
}

func objectParam(fields map[string]*schemapb.FunctionParamValue) *schemapb.FunctionParamValue {
	return &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_ObjectValue{ObjectValue: &schemapb.FunctionParamObject{Fields: fields}}}
}

func TestOptionalPreparationKeepsArgumentValidationInConstruction(t *testing.T) {
	repr := &FunctionRepr{
		Name: chainexpr.NumCombineFuncName,
		Args: []*schemapb.FunctionChainExprArg{nil},
	}
	require.NoError(t, PrepareFunctionFromRepr(repr, types.FunctionBuildContext{}))
	require.Nil(t, repr.Prepared)
	_, err := FunctionFromReprWithContext(repr, types.FunctionBuildContext{})
	require.ErrorContains(t, err, "expr arg[0] is nil")
}

func TestFunctionPreparationDataLifecycle(t *testing.T) {
	name := "test_prepare_data_lifecycle"
	data := &struct{ value int }{42}
	prepareCalls, factoryCalls := 0, 0
	types.MustRegisterFunction(name, types.FunctionDefinition{
		Prepare: func(types.FunctionBuildContext, types.FunctionConfig) (any, error) {
			prepareCalls++
			return data, nil
		},
		Factory: func(_ types.FunctionBuildContext, cfg types.FunctionConfig) (types.FunctionExpr, error) {
			factoryCalls++
			require.Same(t, data, cfg.Prepared)
			return chainexpr.NewNumCombineExpr(chainexpr.ModeSum, nil)
		},
	})
	repr := &FunctionRepr{Name: name, Args: []*schemapb.FunctionChainExprArg{nil}}
	ctx := types.FunctionBuildContext{}
	require.NoError(t, PrepareFunctionFromRepr(repr, ctx))
	require.Equal(t, 1, prepareCalls)
	require.Zero(t, factoryCalls)
	for i := 0; i < 2; i++ {
		_, err := FunctionFromReprWithContext(repr, ctx)
		require.ErrorContains(t, err, "expr arg[0] is nil")
	}
	require.Equal(t, 2, factoryCalls)
	require.Equal(t, 1, prepareCalls)
}

func TestFunctionPreparationErrors(t *testing.T) {
	require.Error(t, PrepareFunctionFromRepr(nil, types.FunctionBuildContext{}))
	require.ErrorIs(t, PrepareFunctionFromRepr(&FunctionRepr{Name: "missing_prepare_fn"}, types.FunctionBuildContext{}), merr.ErrParameterInvalid)
	failure := merr.WrapErrServiceUnavailableMsg("prepare dependency unavailable")
	name := "test_prepare_error_propagation"
	types.MustRegisterFunction(name, types.FunctionDefinition{
		Prepare: func(types.FunctionBuildContext, types.FunctionConfig) (any, error) {
			return nil, failure
		},
		Factory: func(types.FunctionBuildContext, types.FunctionConfig) (types.FunctionExpr, error) {
			t.Fatal("preparation must not construct an expression")
			return nil, nil
		},
	})
	repr := &FunctionRepr{Name: name}
	require.ErrorIs(t, PrepareFunctionFromRepr(repr, types.FunctionBuildContext{}), failure)
	require.Nil(t, repr.Prepared)
}

// builtinInputExpr exercises Map and Filter binding without preparation or registry metadata.
type builtinInputExpr struct{ types.FunctionExpr }

func (*builtinInputExpr) InternalInputs() []string { return []string{types.ScoreFieldName} }

func TestMapBindsBuiltinInputsWithoutChangingRepr(t *testing.T) {
	name := "test_map_builtin_binding"
	types.MustRegisterFunction(name, types.FunctionDefinition{Factory: func(types.FunctionBuildContext, types.FunctionConfig) (types.FunctionExpr, error) {
		fn, err := chainexpr.NewNumCombineExpr(chainexpr.ModeSum, nil)
		return &builtinInputExpr{FunctionExpr: fn}, err
	}})
	for _, public := range [][]string{nil, {"value"}} {
		inputs := make([]string, len(public), 4)
		copy(inputs, public)
		opRepr := OperatorRepr{Type: types.OpTypeMap, Inputs: inputs, Outputs: []string{"result"}, Function: &FunctionRepr{Name: name}}
		repr := &ChainRepr{Operators: []OperatorRepr{opRepr}}
		require.NoError(t, repr.RefreshInfo())
		require.Equal(t, len(public), len(repr.Info.RequiredInputs))
		for i := 0; i < 2; i++ {
			op, err := NewMapOpFromRepr(&opRepr)
			require.NoError(t, err)
			require.Equal(t, append(append([]string(nil), public...), types.ScoreFieldName), op.Inputs())
			require.Equal(t, len(public), len(opRepr.Inputs))
			require.Nil(t, opRepr.Function.Prepared)
		}
		require.Empty(t, inputs[:cap(inputs)][len(public)])
	}
}

func TestMapFactoryErrorCodeContract(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want error
	}{
		"missing":                     {merr.Wrap(merr.WrapErrParameterMissingMsg("queries must not be empty"), "rerank_model"), merr.ErrParameterMissing},
		"invalid":                     {merr.WrapErrParameterInvalidMsg("bad parameter"), merr.ErrParameterInvalid},
		"too_large":                   {merr.WrapErrParameterTooLarge("filter"), merr.ErrParameterTooLarge},
		"internal":                    {merr.WrapErrServiceInternalMsg("missing runtime binding"), merr.ErrServiceInternal},
		"unavailable":                 {merr.WrapErrServiceUnavailableMsg("dependency unavailable"), merr.ErrServiceUnavailable},
		"system_with_parameter_cause": {merr.WrapErrServiceUnavailableErr(merr.ErrParameterMissing, "dependency configuration unavailable"), merr.ErrServiceUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			fnName := "test_map_error_contract_" + name
			types.MustRegisterFunction(fnName, types.FunctionDefinition{Factory: func(types.FunctionBuildContext, types.FunctionConfig) (types.FunctionExpr, error) {
				return nil, tc.err
			}})
			repr := &ChainRepr{Stage: types.StageL2Rerank, Operators: []OperatorRepr{{
				Type:     types.OpTypeMap,
				Function: &FunctionRepr{Name: fnName},
				Inputs:   []string{"document"}, Outputs: []string{types.ScoreFieldName},
			}}}
			_, err := FuncChainFromReprWithContext(repr, memory.DefaultAllocator, types.FunctionBuildContext{})
			require.ErrorIs(t, err, tc.err, "keep the original cause")
			require.ErrorContains(t, err, "map function")
			actual, expected := merr.Status(err), merr.Status(tc.want)
			require.Equal(t, expected.Code, actual.Code)
			require.Equal(t, expected.Retriable, actual.Retriable)
			require.Equal(t, expected.ExtraInfo[merr.InputErrorFlagKey], actual.ExtraInfo[merr.InputErrorFlagKey])
		})
	}
}

func TestRerankModelEmptyQueriesPreservesMissingParameterCode(t *testing.T) {
	// This matches the Python E2E request. Provider construction is local;
	// no model execution or outbound request should be needed to reject it.
	fn := &FunctionRepr{
		Name: chainexpr.RerankModelFuncName,
		Args: []*schemapb.FunctionChainExprArg{{Arg: &schemapb.FunctionChainExprArg_Column{Column: &schemapb.FunctionChainColumnArg{Name: "document"}}}},
		Params: map[string]*schemapb.FunctionParamValue{
			"queries":  {Value: &schemapb.FunctionParamValue_ArrayValue{ArrayValue: &schemapb.FunctionParamArray{}}},
			"provider": {Value: &schemapb.FunctionParamValue_StringValue{StringValue: "tei"}},
			"endpoint": {Value: &schemapb.FunctionParamValue_StringValue{StringValue: "http://127.0.0.1:1"}},
		},
	}
	_, err := FunctionFromRepr(fn)
	require.EqualValues(t, 1101, merr.Status(err).Code)
	repr := &ChainRepr{Stage: types.StageL2Rerank, Operators: []OperatorRepr{{
		Type: types.OpTypeMap, Function: fn, Inputs: []string{"document"}, Outputs: []string{types.ScoreFieldName},
	}}}
	_, err = FuncChainFromRepr(repr, memory.DefaultAllocator)
	status := merr.Status(err)
	require.EqualValues(t, 1101, status.Code)
	require.Contains(t, status.Reason, "queries must not be empty")
	require.Equal(t, "true", status.ExtraInfo[merr.InputErrorFlagKey])
	require.False(t, status.Retriable)
}

func TestMapMixedArgsWithInternalInputsAndPruning(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)
	df := buildPruningTestDataFrame(t, pool)
	defer df.Release()
	name := "test_map_mixed_builtin_binding"
	types.MustRegisterFunction(name, types.FunctionDefinition{Factory: func(types.FunctionBuildContext, types.FunctionConfig) (types.FunctionExpr, error) {
		fn, err := chainexpr.NewNumCombineExpr(chainexpr.ModeWeighted, []float64{1, 2, 3, 10})
		return &builtinInputExpr{FunctionExpr: fn}, err
	}})
	mixed, err := NewMapOpFromRepr(&OperatorRepr{
		Type: types.OpTypeMap, Inputs: []string{"keep", "keep"}, Outputs: []string{"tmp"},
		Function: &FunctionRepr{Name: name, Args: []*schemapb.FunctionChainExprArg{columnArg("keep"), literalArg(intParam(5)), columnArg("keep")}},
	})
	require.NoError(t, err)
	require.Equal(t, []string{"keep", "keep", types.ScoreFieldName}, mixed.Inputs())
	final, err := NewMapOpFromRepr(&OperatorRepr{
		Type: types.OpTypeMap, Inputs: []string{"tmp"}, Outputs: []string{"result"},
		Function: &FunctionRepr{Name: chainexpr.NumCombineFuncName, Args: []*schemapb.FunctionChainExprArg{literalArg(doubleParam(0.5)), columnArg("tmp")}},
	})
	require.NoError(t, err)
	fc := NewFuncChainWithAllocator(pool).SetStage(types.StageL2Rerank).Add(mixed).Add(final)
	result, err := fc.ExecuteWithOptions(context.Background(), ExecuteOptions{
		EnableColumnPruning: true, Downstream: DownstreamSpec{RequiredColumns: []string{"result"}},
	}, df)
	require.NoError(t, err)
	defer result.Release()
	// (keep + 2*5 + 3*keep + 10*score) * 0.5
	require.Equal(t, []float32{7.5, 10, 12.5}, result.Column("result").Chunk(0).(*array.Float32).Float32Values())
	for _, name := range []string{"keep", "drop", "tmp"} {
		require.False(t, result.HasColumn(name))
	}
}
