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

package execution

import (
	"context"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	boostnative "github.com/milvus-io/milvus/internal/util/function/boost/native"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	chainexpr "github.com/milvus-io/milvus/internal/util/function/chain/expr"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/function/pyudf"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/execution/executiontest"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPrepareQueryNodePyUDFRejectsStageBeforeRuntimeInitialization(t *testing.T) {
	item := &paramtable.Get().FunctionCfg.PyUDFEnabled
	old := item.SwapTempValue("false")
	t.Cleanup(func() { item.SwapTempValue(old) })
	configCalls, clientCalls := 0, 0
	defer mockey.Mock(pyudf.NewConfig).To(func(context.Context) (pyudf.Config, error) {
		configCalls++
		return pyudf.Config{}, merr.ErrServiceInternal
	}).Build().UnPatch()
	defer mockey.Mock(pyudf.NewClient).To(func(pyudf.Config) (*pyudf.Client, error) {
		clientCalls++
		return nil, merr.ErrServiceUnavailable
	}).Build().UnPatch()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	for _, enabled := range []string{"false", "true"} {
		for _, stage := range []schemapb.FunctionChainStage{
			schemapb.FunctionChainStage_FunctionChainStageL0Rerank,
			schemapb.FunctionChainStage_FunctionChainStageL1Rerank,
		} {
			t.Run(enabled+"/"+stage.String(), func(t *testing.T) {
				item.SwapTempValue(enabled)
				op := mapOpForTest(types.ScoreFieldName, chainexpr.PyUDFFuncName, executiontest.ColumnArg(types.ScoreFieldName))
				op.Expr.Params = map[string]*schemapb.FunctionParamValue{
					"resource_name": {Value: &schemapb.FunctionParamValue_StringValue{StringValue: "rank_udf"}},
				}
				plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{{Stage: stage, Ops: []*schemapb.FunctionChainOp{op}}}}
				_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, `function "py_udf" does not support stage`)
				require.NotContains(t, err.Error(), "enabled")
				status := merr.Status(err)
				require.EqualValues(t, 1100, status.Code)
				require.Equal(t, "true", status.ExtraInfo[merr.InputErrorFlagKey])
				require.False(t, status.Retriable)
				require.Zero(t, configCalls)
				require.Zero(t, clientCalls)
			})
		}
	}
}

func TestPrepareQueryNodeFunctionChainsFromPlan(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		EnableDynamicField: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ts", DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "tag", DataType: schemapb.DataType_VarChar},
			{FieldID: 103, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}}},
			{FieldID: 104, Name: "metadata", DataType: schemapb.DataType_JSON, Nullable: true},
			{FieldID: 105, Name: common.MetaFieldName, DataType: schemapb.DataType_JSON, IsDynamic: true},
		},
	}

	t.Run("empty plan", func(t *testing.T) {
		prepared, err := prepareQueryNodeFunctionChainsFromPlan(nil, schema)
		require.NoError(t, err)
		require.NotNil(t, prepared)
		assert.Nil(t, prepared.l0)
		assert.Nil(t, prepared.l1)
	})

	t.Run("invalid internal schema remains a system error", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L0FunctionChain(mapOpForTest(types.ScoreFieldName, "expr", executiontest.ColumnArg(types.ScoreFieldName))),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, nil)
		require.Error(t, err)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	})

	t.Run("l0 chain derives schema input field ids", func(t *testing.T) {
		plan := &planpb.PlanNode{
			QuerynodeFunctionChains: []*schemapb.FunctionChain{
				executiontest.L0FunctionChain(
					mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg("ts"), executiontest.ColumnArg("tag")),
				),
			},
		}

		prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.NoError(t, err)
		require.NotNil(t, prepared.l0)
		require.NotNil(t, prepared.l0.chain)
		assert.Equal(t, []int64{101, 102}, prepared.l0.inputPlan.PhysicalFieldIDs())
	})

	for _, test := range []struct {
		name  string
		stage schemapb.FunctionChainStage
	}{
		{name: "l0", stage: schemapb.FunctionChainStage_FunctionChainStageL0Rerank},
		{name: "l1", stage: schemapb.FunctionChainStage_FunctionChainStageL1Rerank},
	} {
		t.Run(test.name+" compiles scalar JSON and dynamic inputs", func(t *testing.T) {
			op := withInputDataTypesForTest(
				executiontest.MapOpWithParams(
					types.ScoreFieldName,
					chainexpr.NumCombineFuncName,
					map[string]*schemapb.FunctionParamValue{
						types.NumCombineParamMode: executiontest.StringParam(types.NumCombineModeSum),
					},
					executiontest.ColumnArg(`metadata["rank"]`),
					executiontest.ColumnArg(`$meta["profile"]["bonus"]`),
					executiontest.ColumnArg("ts"),
				),
				schemapb.DataType_Int64,
				schemapb.DataType_Double,
				schemapb.DataType_None,
			)
			chainPB := executiontest.L0FunctionChain(op)
			if test.stage == schemapb.FunctionChainStage_FunctionChainStageL1Rerank {
				chainPB = executiontest.L1FunctionChain(op)
			}

			prepared, err := prepareQueryNodeFunctionChainsFromPlan(
				&planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{chainPB}},
				schema,
			)
			require.NoError(t, err)

			var inputPlan *chain.DataFrameInputPlan
			if test.stage == schemapb.FunctionChainStage_FunctionChainStageL0Rerank {
				require.NotNil(t, prepared.l0)
				inputPlan = prepared.l0.inputPlan
			} else {
				require.NotNil(t, prepared.l1)
				inputPlan = prepared.l1.inputPlan
			}
			require.NotNil(t, inputPlan)
			assert.Equal(t, []int64{104, 105, 101}, inputPlan.PhysicalFieldIDs())
			require.Len(t, inputPlan.Inputs, 3)
			assert.Equal(t, []string{"rank"}, inputPlan.Inputs[0].NestedPath)
			assert.Equal(t, schemapb.DataType_Int64, inputPlan.Inputs[0].DataTypeHint)
			assert.Equal(t, []string{"profile", "bonus"}, inputPlan.Inputs[1].NestedPath)
			assert.Equal(t, schemapb.DataType_Double, inputPlan.Inputs[1].DataTypeHint)
			assert.Equal(t, "ts", inputPlan.Inputs[2].LogicalName)
			assert.Equal(t, schemapb.DataType_None, inputPlan.Inputs[2].DataTypeHint)
		})
	}

	t.Run("querynode rejects JSON path output", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L0FunctionChain(mapOpForTest(`metadata["score"]`, chainexpr.NumCombineFuncName, executiontest.ColumnArg(types.ScoreFieldName))),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "JSON root or path cannot be used as a function chain output")
	})

	t.Run("readable system inputs do not become extra fields", func(t *testing.T) {
		plan := &planpb.PlanNode{
			QuerynodeFunctionChains: []*schemapb.FunctionChain{
				executiontest.L0FunctionChain(mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg(types.ScoreFieldName), executiontest.ColumnArg(types.IDFieldName))),
			},
		}

		prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.NoError(t, err)
		require.NotNil(t, prepared.l0)
		assert.Empty(t, prepared.l0.inputPlan.PhysicalFieldIDs())
	})

	t.Run("internal system input is not readable", func(t *testing.T) {
		plan := &planpb.PlanNode{
			QuerynodeFunctionChains: []*schemapb.FunctionChain{
				executiontest.L0FunctionChain(mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg(types.SegOffsetFieldName))),
			},
		}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported function chain system input \"$seg_offset\"")
	})

	t.Run("unknown system input is not readable", func(t *testing.T) {
		plan := &planpb.PlanNode{
			QuerynodeFunctionChains: []*schemapb.FunctionChain{
				executiontest.L0FunctionChain(mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg("$unknown"))),
			},
		}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported function chain system input \"$unknown\"")
	})

	t.Run("duplicate inputs are planned once", func(t *testing.T) {
		plan := &planpb.PlanNode{
			QuerynodeFunctionChains: []*schemapb.FunctionChain{
				executiontest.L0FunctionChain(
					mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg("ts"), executiontest.ColumnArg("ts")),
				),
			},
		}

		prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.NoError(t, err)
		require.NotNil(t, prepared.l0)
		assert.Equal(t, []int64{101}, prepared.l0.inputPlan.PhysicalFieldIDs())
	})

	t.Run("boost score is prepared as L0 rerank", func(t *testing.T) {
		prepareCalls := 0
		prepare := mockey.Mock(chain.PrepareFunctionFromRepr).To(func(*chain.FunctionRepr, types.FunctionBuildContext) error {
			prepareCalls++
			return merr.WrapErrServiceInternalMsg("legacy scorer must not enter parameter preparation")
		}).Build()
		defer prepare.UnPatch()
		plan := &planpb.PlanNode{
			Scorers: []*planpb.ScoreFunction{{Weight: 2}},
			ScoreOption: &planpb.ScoreOption{
				FunctionMode: planpb.FunctionMode_FunctionModeSum,
				BoostMode:    planpb.BoostMode_BoostModeMultiply,
			},
		}

		prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.NoError(t, err)
		require.NotNil(t, prepared.l0)
		require.NotNil(t, prepared.l0.chain)
		assert.Nil(t, prepared.l0.inputPlan)
		require.Len(t, prepared.l0.chain.Operators, 2)
		assert.NotNil(t, prepared.l0.chain.Operators[0].Function.Prepared)
		fnRepr := prepared.l0.chain.Operators[0].Function
		originalPrepared := fnRepr.Prepared
		for i := 0; i < 2; i++ {
			// No public parameters or schema: creation must use the adapter's scorer.
			fn, err := chain.FunctionFromReprWithContext(fnRepr, types.FunctionBuildContext{Stage: types.StageL0Rerank})
			require.NoError(t, err)
			require.Equal(t, chainexpr.BoostScoreFuncName, fn.Name())
			require.Same(t, originalPrepared, fnRepr.Prepared)
		}
		require.Zero(t, prepareCalls)
		assert.Equal(t, chainexpr.ModeMultiply, prepared.l0.chain.Operators[1].Function.Params["mode"].GetStringValue())
		assert.Nil(t, prepared.l1)
	})

	t.Run("boost score and l0 are mutually exclusive", func(t *testing.T) {
		plan := &planpb.PlanNode{
			Scorers: []*planpb.ScoreFunction{{}},
			QuerynodeFunctionChains: []*schemapb.FunctionChain{
				executiontest.L0FunctionChain(mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg(types.ScoreFieldName))),
			},
		}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "boost score and querynode rerank function chains cannot be used together")
	})

	t.Run("boost score and l1 are mutually exclusive", func(t *testing.T) {
		plan := &planpb.PlanNode{
			Scorers: []*planpb.ScoreFunction{{}},
			QuerynodeFunctionChains: []*schemapb.FunctionChain{
				executiontest.L1FunctionChain(executiontest.MapOpWithParams(types.ScoreFieldName, chainexpr.NumCombineFuncName, map[string]*schemapb.FunctionParamValue{types.NumCombineParamMode: executiontest.StringParam(types.NumCombineModeSum)}, executiontest.ColumnArg(types.ScoreFieldName), executiontest.ColumnArg(types.IDFieldName))),
			},
		}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "boost score and querynode rerank function chains cannot be used together")
	})

	t.Run("l1 chain derives schema input field ids", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L1FunctionChain(executiontest.MapOpWithParams(types.ScoreFieldName, chainexpr.NumCombineFuncName, map[string]*schemapb.FunctionParamValue{types.NumCombineParamMode: executiontest.StringParam(types.NumCombineModeSum)}, executiontest.ColumnArg("ts"), executiontest.ColumnArg(types.ScoreFieldName))),
		}}

		prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.NoError(t, err)
		assert.Nil(t, prepared.l0)
		require.NotNil(t, prepared.l1)
		require.NotNil(t, prepared.l1.chain)
		assert.Equal(t, []int64{101}, prepared.l1.inputPlan.PhysicalFieldIDs())
	})

	t.Run("l0 and l1 inputs are planned separately", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L0FunctionChain(mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg("ts"), intLiteralArgForTest(1))),
			executiontest.L1FunctionChain(executiontest.MapOpWithParams(types.ScoreFieldName, chainexpr.NumCombineFuncName, map[string]*schemapb.FunctionParamValue{types.NumCombineParamMode: executiontest.StringParam(types.NumCombineModeSum)}, executiontest.ColumnArg("ts"), executiontest.ColumnArg("tag"))),
		}}

		prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.NoError(t, err)
		require.NotNil(t, prepared.l0)
		require.NotNil(t, prepared.l0.chain)
		require.NotNil(t, prepared.l1)
		require.NotNil(t, prepared.l1.chain)
		assert.Equal(t, []int64{101}, prepared.l0.inputPlan.PhysicalFieldIDs())
		assert.Equal(t, []int64{101, 102}, prepared.l1.inputPlan.PhysicalFieldIDs())
	})

	t.Run("duplicate stage is rejected before preparing singleton state", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L0FunctionChain(mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg(types.ScoreFieldName))),
			executiontest.L0FunctionChain(mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg(types.ScoreFieldName))),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "appears more than once")
	})

	t.Run("l1 allows map sort and limit", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L1FunctionChain(
				executiontest.MapOpWithParams(types.ScoreFieldName, chainexpr.NumCombineFuncName, map[string]*schemapb.FunctionParamValue{types.NumCombineParamMode: executiontest.StringParam(types.NumCombineModeSum)}, executiontest.ColumnArg(types.ScoreFieldName), executiontest.ColumnArg(types.IDFieldName)),
				&schemapb.FunctionChainOp{Op: types.OpTypeSort, Inputs: []string{types.ScoreFieldName}},
				&schemapb.FunctionChainOp{Op: types.OpTypeLimit, Params: map[string]*schemapb.FunctionParamValue{
					"limit": {Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 10}},
				}},
			),
		}}

		prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.NoError(t, err)
		require.NotNil(t, prepared.l1)
		require.NotNil(t, prepared.l1.chain)
	})

	t.Run("l1 rejects expression on sort", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L1FunctionChain(&schemapb.FunctionChainOp{
				Op: types.OpTypeSort,
				Expr: &schemapb.FunctionChainExpr{
					Name: "unknown_function",
					Args: []*schemapb.FunctionChainExprArg{executiontest.ColumnArg(types.ScoreFieldName)},
				},
			}),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "sort does not accept expression or outputs")
	})

	t.Run("l1 rejects inputs on limit", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L1FunctionChain(&schemapb.FunctionChainOp{
				Op:     types.OpTypeLimit,
				Inputs: []string{types.ScoreFieldName},
				Params: map[string]*schemapb.FunctionParamValue{
					"limit": {Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 10}},
				},
			}),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "limit does not accept expression, inputs, or outputs")
	})

	t.Run("l1 rejects unsupported op", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L1FunctionChain(&schemapb.FunctionChainOp{Op: types.OpTypeFilter}),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "unknown operator type: filter")
	})

	t.Run("l1 rejects invalid limit as input error", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L1FunctionChain(&schemapb.FunctionChainOp{Op: types.OpTypeLimit, Params: map[string]*schemapb.FunctionParamValue{
				"limit": {Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 0}},
			}}),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "limit must be positive")
	})

	t.Run("l1 only score is writable system output", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L1FunctionChain(executiontest.MapOpWithParams(
				types.IDFieldName,
				chainexpr.NumCombineFuncName,
				map[string]*schemapb.FunctionParamValue{types.NumCombineParamMode: executiontest.StringParam(types.NumCombineModeSum)},
				executiontest.ColumnArg(types.ScoreFieldName),
				executiontest.ColumnArg(types.IDFieldName),
			)),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "system output \"$id\" is not writable by L1")
	})

	t.Run("l1 provenance output name is reserved", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L1FunctionChain(executiontest.MapOpWithParams(
				l1SourceIndexColumn,
				chainexpr.NumCombineFuncName,
				map[string]*schemapb.FunctionParamValue{types.NumCombineParamMode: executiontest.StringParam(types.NumCombineModeSum)},
				executiontest.ColumnArg(types.ScoreFieldName),
				executiontest.ColumnArg(types.IDFieldName),
			)),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "system output \"$l1_source_index\" is not writable by L1")
	})

	t.Run("l1 collection fields are writable", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L1FunctionChain(
				executiontest.MapOpWithParams(
					"ts",
					chainexpr.NumCombineFuncName,
					map[string]*schemapb.FunctionParamValue{types.NumCombineParamMode: executiontest.StringParam(types.NumCombineModeSum)},
					executiontest.ColumnArg(types.ScoreFieldName),
					executiontest.ColumnArg(types.IDFieldName),
				),
				executiontest.MapOpWithParams(
					types.ScoreFieldName,
					chainexpr.NumCombineFuncName,
					map[string]*schemapb.FunctionParamValue{types.NumCombineParamMode: executiontest.StringParam(types.NumCombineModeSum)},
					executiontest.ColumnArg("ts"), intLiteralArgForTest(0),
				),
			),
		}}

		prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.NoError(t, err)
		require.NotNil(t, prepared.l1)
		assert.Empty(t, prepared.l1.inputPlan.PhysicalFieldIDs())
	})

	t.Run("l1 accepts xgboost", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L1FunctionChain(executiontest.MapOpWithParams(
				types.ScoreFieldName,
				chainexpr.XGBoostFuncName,
				map[string]*schemapb.FunctionParamValue{
					"model_resource": executiontest.StringParam("model.json"),
				},
				executiontest.ColumnArg("ts"),
			)),
		}}

		prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.NoError(t, err)
		require.NotNil(t, prepared.l1)
		assert.Equal(t, []int64{101}, prepared.l1.inputPlan.PhysicalFieldIDs())
	})

	t.Run("l1 internal system input is not readable", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L1FunctionChain(executiontest.MapOpWithParams(types.ScoreFieldName, chainexpr.NumCombineFuncName, map[string]*schemapb.FunctionParamValue{types.NumCombineParamMode: executiontest.StringParam(types.NumCombineModeSum)}, executiontest.ColumnArg(types.SegOffsetFieldName), executiontest.ColumnArg(types.ScoreFieldName))),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported function chain system input \"$seg_offset\"")
	})

	t.Run("unsupported querynode stage", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{{
			Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
			Ops:   []*schemapb.FunctionChainOp{executiontest.MapOpWithParams(types.ScoreFieldName, chainexpr.NumCombineFuncName, map[string]*schemapb.FunctionParamValue{types.NumCombineParamMode: executiontest.StringParam(types.NumCombineModeSum)}, executiontest.ColumnArg(types.ScoreFieldName))},
		}}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "is not supported")
	})

	t.Run("empty l0 chain", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{executiontest.L0FunctionChain()}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "must contain at least one op")
	})

	t.Run("only map op is supported", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L0FunctionChain(&schemapb.FunctionChainOp{Op: types.OpTypeLimit}),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "type \"limit\" is not supported by L0 rerank function chain")
	})

	t.Run("only score is writable system output", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L0FunctionChain(mapOpForTest(types.IDFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg(types.ScoreFieldName))),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "output \"$id\" is not writable")
	})

	t.Run("l0 collection fields are writable", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L0FunctionChain(mapOpForTest("ts", chainexpr.NumCombineFuncName, executiontest.ColumnArg(types.ScoreFieldName), intLiteralArgForTest(1))),
		}}

		prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.NoError(t, err)
		require.NotNil(t, prepared.l0)
		assert.Empty(t, prepared.l0.inputPlan.PhysicalFieldIDs())
	})

	t.Run("l0 temporary outputs are writable", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L0FunctionChain(
				mapOpForTest("temporary_score", chainexpr.NumCombineFuncName, executiontest.ColumnArg("ts"), intLiteralArgForTest(1)),
				mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg("temporary_score"), intLiteralArgForTest(1)),
			),
		}}

		prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.NoError(t, err)
		require.NotNil(t, prepared.l0)
		assert.Equal(t, []int64{101}, prepared.l0.inputPlan.PhysicalFieldIDs())
	})

	t.Run("unknown input field", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L0FunctionChain(mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg("unknown"))),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown")
		assert.Contains(t, err.Error(), "must use explicit $meta[...] syntax")
	})

	t.Run("unsupported input field type", func(t *testing.T) {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
			executiontest.L0FunctionChain(mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg("vec"))),
		}}

		_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported field type")
	})
}

func TestPrepareQueryNodeMapFunctionStageAndErrors(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	for _, stage := range []schemapb.FunctionChainStage{schemapb.FunctionChainStage_FunctionChainStageL0Rerank, schemapb.FunctionChainStage_FunctionChainStageL1Rerank} {
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{{
			Stage: stage,
			Ops:   []*schemapb.FunctionChainOp{mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg(types.ScoreFieldName))},
		}}}
		t.Run(stage.String()+"/unsupported function stage", func(t *testing.T) {
			fn, err := chainexpr.NewNumCombineExpr(chainexpr.ModeSum, nil)
			require.NoError(t, err)
			fn.BaseExpr = *chainexpr.NewBaseExpr(fn.Name(), []string{types.StageL2Rerank})
			factory := mockey.Mock(chain.FunctionFromReprWithContext).Return(fn, nil).Build()
			defer factory.UnPatch()
			_, err = prepareQueryNodeFunctionChainsFromPlan(plan, schema)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			assert.Contains(t, err.Error(), "does not support stage")
		})
		t.Run(stage.String()+"/preserve factory error", func(t *testing.T) {
			factoryErr := merr.WrapErrServiceUnavailableMsg("function dependency unavailable")
			factory := mockey.Mock(chain.FunctionFromReprWithContext).Return(nil, factoryErr).Build()
			defer factory.UnPatch()
			_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			assert.Equal(t, merr.Status(factoryErr).GetCode(), merr.Status(err).GetCode())
			assert.Equal(t, merr.Status(factoryErr).GetRetriable(), merr.Status(err).GetRetriable())
		})
	}
}

func intLiteralArgForTest(value int64) *schemapb.FunctionChainExprArg {
	return &schemapb.FunctionChainExprArg{Arg: &schemapb.FunctionChainExprArg_Literal{
		Literal: &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: value}},
	}}
}

func mapOpForTest(output string, exprName string, args ...*schemapb.FunctionChainExprArg) *schemapb.FunctionChainOp {
	return executiontest.MapOpWithParams(output, exprName, map[string]*schemapb.FunctionParamValue{}, args...)
}

func withInputDataTypesForTest(op *schemapb.FunctionChainOp, dataTypes ...schemapb.DataType) *schemapb.FunctionChainOp {
	if op.Params == nil {
		op.Params = make(map[string]*schemapb.FunctionParamValue)
	}
	values := make([]*schemapb.FunctionParamValue, 0, len(dataTypes))
	for _, dataType := range dataTypes {
		values = append(values, &schemapb.FunctionParamValue{
			Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: int64(dataType)},
		})
	}
	op.Params[types.InputDataTypesParam] = &schemapb.FunctionParamValue{
		Value: &schemapb.FunctionParamValue_ArrayValue{
			ArrayValue: &schemapb.FunctionParamArray{Values: values},
		},
	}
	return op
}

func inputPlanForScalarFieldForTest(fieldID int64, fieldName string, dataType schemapb.DataType) *chain.DataFrameInputPlan {
	return &chain.DataFrameInputPlan{Inputs: []chain.ResolvedChainInput{{
		LogicalName:   fieldName,
		SourceFieldID: fieldID,
		FieldName:     fieldName,
		DataType:      dataType,
	}}}
}

func TestPrepareQueryNodeFunctionChainsScalarKeywordNames(t *testing.T) {
	for _, stage := range []schemapb.FunctionChainStage{
		schemapb.FunctionChainStage_FunctionChainStageL0Rerank,
		schemapb.FunctionChainStage_FunctionChainStageL1Rerank,
	} {
		for _, name := range []string{"threshold", "interval", "iso"} {
			t.Run(stage.String()+"/"+name, func(t *testing.T) {
				schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: name, DataType: schemapb.DataType_Double},
				}}
				plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{{
					Stage: stage,
					Ops: []*schemapb.FunctionChainOp{
						executiontest.MapOpWithParams(types.ScoreFieldName, chainexpr.NumCombineFuncName,
							map[string]*schemapb.FunctionParamValue{types.NumCombineParamMode: executiontest.StringParam(types.NumCombineModeSum)},
							executiontest.ColumnArg(name), intLiteralArgForTest(0)),
					},
				}}}
				prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
				require.NoError(t, err)
				var inputPlan *chain.DataFrameInputPlan
				if stage == schemapb.FunctionChainStage_FunctionChainStageL0Rerank {
					require.NotNil(t, prepared.l0)
					inputPlan = prepared.l0.inputPlan
				} else {
					require.NotNil(t, prepared.l1)
					inputPlan = prepared.l1.inputPlan
				}
				require.Len(t, inputPlan.Inputs, 1)
				assert.Equal(t, name, inputPlan.Inputs[0].LogicalName)
				assert.Equal(t, []int64{101}, inputPlan.PhysicalFieldIDs())
			})
		}
	}
}

func TestMaterializedInputContracts(t *testing.T) {
	scalar := chain.ResolvedChainInput{LogicalName: "value", SourceFieldID: 101, DataType: schemapb.DataType_Int64}
	jsonPath := chain.ResolvedChainInput{
		LogicalName: `metadata["value"]`, SourceFieldID: 102,
		DataType: schemapb.DataType_JSON, DataTypeHint: schemapb.DataType_Int64,
	}
	metadata := func(dataType, fieldID string) arrow.Metadata {
		values := map[string]string{}
		if dataType != "" {
			values[arrowMetadataDataTypeKey] = dataType
		}
		if fieldID != "" {
			values[arrowMetadataFieldIDKey] = fieldID
		}
		return arrow.MetadataFrom(values)
	}
	tests := []struct {
		name    string
		input   chain.ResolvedChainInput
		field   arrow.Field
		message string
	}{
		{"scalar", scalar, arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int64, Metadata: metadata("5", "101")}, ""},
		{"JSON path", jsonPath, arrow.Field{Name: jsonPath.LogicalName, Type: arrow.PrimitiveTypes.Int64, Metadata: metadata("5", "")}, ""},
		{"missing column", scalar, arrow.Field{Name: "other", Type: arrow.PrimitiveTypes.Int64}, "is missing"},
		{"wrong Arrow type", scalar, arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Float64, Metadata: metadata("5", "101")}, "type mismatch"},
		{"Milvus type inferred from Arrow", scalar, arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int64, Metadata: metadata("", "101")}, ""},
		{"wrong Milvus type", scalar, arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int64, Metadata: metadata("11", "101")}, "invalid Milvus data type metadata"},
		{"missing scalar FieldID", scalar, arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int64, Metadata: metadata("5", "")}, "invalid field id metadata"},
		{"wrong scalar FieldID", scalar, arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int64, Metadata: metadata("5", "102")}, "invalid field id metadata"},
		{"JSON path with FieldID", jsonPath, arrow.Field{Name: jsonPath.LogicalName, Type: arrow.PrimitiveTypes.Int64, Metadata: metadata("5", "102")}, "unexpectedly has field id metadata"},
		{"Int8 uses Int8 storage", chain.ResolvedChainInput{LogicalName: "value", SourceFieldID: 101, DataType: schemapb.DataType_Int8}, arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int8, Metadata: metadata("2", "101")}, ""},
		{"Int8 rejects Int32 storage", chain.ResolvedChainInput{LogicalName: "value", SourceFieldID: 101, DataType: schemapb.DataType_Int8}, arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int32, Metadata: metadata("2", "101")}, "type mismatch"},
		{"Int16 uses Int16 storage", chain.ResolvedChainInput{LogicalName: "value", SourceFieldID: 101, DataType: schemapb.DataType_Int16}, arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int16, Metadata: metadata("3", "101")}, ""},
		{"Int16 rejects Int32 storage", chain.ResolvedChainInput{LogicalName: "value", SourceFieldID: 101, DataType: schemapb.DataType_Int16}, arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int32, Metadata: metadata("3", "101")}, "type mismatch"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer pool.AssertSize(t, 0)
			for _, rows := range []int64{0, 2} {
				column := array.MakeArrayOfNull(pool, test.field.Type, int(rows))
				record := array.NewRecord(arrow.NewSchema([]arrow.Field{test.field}, nil), []arrow.Array{column}, rows)
				column.Release()
				df, err := dataFrameFromArrowRecordBatch(record, []int64{rows})
				record.Release()
				require.NoError(t, err)
				plan := &chain.DataFrameInputPlan{Inputs: []chain.ResolvedChainInput{test.input}}
				err = validateL0InputDataFrames([]*chain.DataFrame{df}, plan)
				df.Release()
				if test.message == "" {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, merr.ErrServiceInternal)
					assert.Contains(t, err.Error(), test.message)
					assert.Contains(t, err.Error(), "l0_rerank: segment dataframe 0")
				}
			}
		})
	}
}

func TestPublicBoostChainPreparation(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	boost := executiontest.MapOpWithParams("boost", chainexpr.BoostScoreFuncName, map[string]*schemapb.FunctionParamValue{
		"weight": {Value: &schemapb.FunctionParamValue_DoubleValue{DoubleValue: 2}},
		"filter": executiontest.StringParam("pk > 0"),
	})
	combine := executiontest.MapOpWithParams(types.ScoreFieldName, chainexpr.NumCombineFuncName, map[string]*schemapb.FunctionParamValue{
		"mode": executiontest.StringParam("multiply"), "null_policy": executiontest.StringParam("skip"),
	}, executiontest.ColumnArg(types.ScoreFieldName), executiontest.ColumnArg("boost"))
	plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{executiontest.L0FunctionChain(boost, combine)}}
	prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
	require.NoError(t, err)
	require.Empty(t, prepared.l0.inputPlan.PhysicalFieldIDs())
	require.Equal(t, []int64{100}, prepared.l0.readFieldIDs())
	require.NotContains(t, prepared.l0.chain.Info.RequiredInputs, types.SegOffsetFieldName)
	require.Empty(t, prepared.l0.chain.Operators[0].Inputs)
	require.NotNil(t, prepared.l0.chain.Operators[0].Function.Prepared)

	withBoostScoreCheckedAllocator(t)
	old := newL0ScoringSegment
	newL0ScoringSegment = func(segments.Segment, *segcore.SearchRequest) boostnative.Segment { return publicBoostTestSegment{} }
	defer func() { newL0ScoringSegment = old }()
	dfs := []*chain.DataFrame{makeBoostScoreTestDF(t, []int64{1, 2}, []float32{0.5, 0.8}, []int64{10, 20}, []int64{2})}
	defer func() {
		for _, df := range dfs {
			df.Release()
		}
	}()
	task := &Search{ctx: context.Background()}
	require.NoError(t, task.applyL0Rerank(dfs, prepared.l0, []segments.Segment{nil}, nil))
	scores := dfs[0].Column(types.ScoreFieldName).Chunk(0).(*array.Float32)
	require.InDelta(t, 1.0, scores.Value(0), 1e-6)
	require.InDelta(t, 0.8, scores.Value(1), 1e-6)
	require.False(t, dfs[0].HasColumn("boost"))
}

type publicBoostTestSegment struct{}

func (publicBoostTestSegment) ComputeScores(_ context.Context, offsets *arrow.Chunked, req *planpb.ScoreFunction) (*arrow.Chunked, error) {
	b := array.NewFloat32Builder(defaultAllocator)
	defer b.Release()
	b.Append(req.Weight)
	b.AppendNull()
	a := b.NewArray()
	defer a.Release()
	return arrow.NewChunked(arrow.PrimitiveTypes.Float32, []arrow.Array{a}), nil
}

func TestQueryNodeMapPreparationPreservesArgumentValidation(t *testing.T) {
	for _, stage := range []string{types.StageL0Rerank, types.StageL1Rerank} {
		t.Run(stage, func(t *testing.T) {
			op := &chain.OperatorRepr{
				Type:    types.OpTypeMap,
				Inputs:  []string{types.ScoreFieldName},
				Outputs: []string{types.ScoreFieldName},
				Function: &chain.FunctionRepr{
					Name: chainexpr.NumCombineFuncName,
					Args: []*schemapb.FunctionChainExprArg{nil},
				},
			}
			require.NoError(t, validateQueryNodeMapOp(op))
			_, err := chain.NewMapOpFromReprWithContext(op, types.FunctionBuildContext{Stage: stage})
			require.ErrorContains(t, err, "expr arg[0] is nil")
			require.Nil(t, op.Function.Prepared)
		})
	}
}

func TestQueryNodeBoostPreparationRejectsL1BeforeSchema(t *testing.T) {
	op := executiontest.MapOpWithParams(types.ScoreFieldName, chainexpr.BoostScoreFuncName,
		map[string]*schemapb.FunctionParamValue{"weight": {Value: &schemapb.FunctionParamValue_DoubleValue{DoubleValue: 1}}, "filter": executiontest.StringParam("invalid filter")})
	fn, _, err := chain.ProtoExprToRepr(op.Expr)
	require.NoError(t, err)
	err = chain.PrepareFunctionFromRepr(fn, types.FunctionBuildContext{Stage: types.StageL1Rerank})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "only L0 rerank")
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	_, err = prepareQueryNodeFunctionChainsFromPlan(&planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{executiontest.L1FunctionChain(op)}}, schema)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "only L0 rerank")
}

func TestQueryNodePreparationFollowsAllStructuralChecks(t *testing.T) {
	name := "test_request_preparation_order"
	prepareCalls, factoryCalls := 0, 0
	data := &struct{}{}
	types.MustRegisterFunction(name, types.FunctionDefinition{
		Factory: func(ctx types.FunctionBuildContext, cfg types.FunctionConfig) (types.FunctionExpr, error) {
			factoryCalls++
			require.Equal(t, 2, prepareCalls, "all preparation must finish before validation construction")
			require.Nil(t, ctx.L0, "validation must not bind a segment")
			require.Same(t, data, cfg.Prepared)
			return chainexpr.NewNumCombineExpr(chainexpr.ModeSum, nil)
		},
		Prepare: func(ctx types.FunctionBuildContext, cfg types.FunctionConfig) (any, error) {
			prepareCalls++
			require.NotNil(t, ctx.Schema)
			require.Contains(t, []string{types.StageL0Rerank, types.StageL1Rerank}, ctx.Stage)
			return data, nil
		},
	})
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	first := mapOpForTest(types.ScoreFieldName, name, executiontest.ColumnArg(types.ScoreFieldName), intLiteralArgForTest(0))
	second := mapOpForTest(types.ScoreFieldName, name, executiontest.ColumnArg(types.ScoreFieldName), intLiteralArgForTest(0))
	second.Outputs = nil
	plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{executiontest.L0FunctionChain(first), executiontest.L1FunctionChain(second)}}
	_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
	require.ErrorContains(t, err, "requires outputs")
	require.Zero(t, prepareCalls)
	require.Zero(t, factoryCalls)
	second.Outputs = []string{types.ScoreFieldName}
	prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
	require.NoError(t, err)
	require.Equal(t, 2, prepareCalls)
	require.Equal(t, 2, factoryCalls)
	require.Same(t, data, prepared.l0.chain.Operators[0].Function.Prepared)
	require.Same(t, data, prepared.l1.chain.Operators[0].Function.Prepared)
}

func TestQueryNodeBoostFilterUsesPlanTimezone(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "ts", DataType: schemapb.DataType_Timestamptz},
	}}
	for _, tc := range []struct{ name, timezone, literal, wantZone string }{
		{"legacy_plan", "", "2025-01-01T00:00:00", "UTC"},
		{"utc", "UTC", "2025-01-01T00:00:00", "UTC"},
		{"shanghai", "Asia/Shanghai", "2025-01-01T00:00:00", "Asia/Shanghai"},
		{"new_york", "America/New_York", "2025-01-01T00:00:00", "America/New_York"},
		{"explicit_offset", "Asia/Shanghai", "2025-01-01T00:00:00Z", "UTC"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{executiontest.L0FunctionChain(
				executiontest.MapOpWithParams("boost", chainexpr.BoostScoreFuncName, map[string]*schemapb.FunctionParamValue{
					"weight": {Value: &schemapb.FunctionParamValue_DoubleValue{DoubleValue: 2}},
					"filter": executiontest.StringParam("ts > ISO '" + tc.literal + "'"),
				}),
			)}}
			if tc.timezone != "" {
				plan.PlanOptions = &planpb.PlanOption{ResolvedTimezone: tc.timezone}
			}
			blob, err := proto.Marshal(plan)
			require.NoError(t, err)
			decoded, err := extractPlanWithScorers(blob)
			require.NoError(t, err)
			prepared, err := prepareQueryNodeFunctionChainsFromPlan(decoded, schema)
			require.NoError(t, err)
			scorer := prepared.l0.chain.Operators[0].Function.Prepared.(*planpb.ScoreFunction)
			predicate := scorer.Filter.GetUnaryRangeExpr()
			require.NotNil(t, predicate)
			zone, err := time.LoadLocation(tc.wantZone)
			require.NoError(t, err)
			require.Equal(t, time.Date(2025, 1, 1, 0, 0, 0, 0, zone).UnixMicro(), predicate.GetValue().GetInt64Val())
		})
	}
}

func functionChainVisibilitySchemas() (*schemapb.CollectionSchema, *schemapb.CollectionSchema) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	dynamic := proto.Clone(schema).(*schemapb.CollectionSchema)
	dynamic.EnableDynamicField = true
	dynamic.Fields = append(dynamic.Fields, &schemapb.FieldSchema{
		FieldID: 101, Name: common.MetaFieldName, DataType: schemapb.DataType_JSON, IsDynamic: true,
	})
	return schema, dynamic
}

func TestFunctionChainInputFieldVisibility(t *testing.T) {
	schema, dynamic := functionChainVisibilitySchemas()
	for _, name := range []string{common.RowIDFieldName, common.TimeStampFieldName} {
		t.Run(name, func(t *testing.T) {
			op := mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName, executiontest.ColumnArg(name))
			for _, c := range []*schemapb.FunctionChain{
				executiontest.L0FunctionChain(op),
				executiontest.L1FunctionChain(op),
				executiontest.L1FunctionChain(&schemapb.FunctionChainOp{Op: types.OpTypeSort, Inputs: []string{name}}),
			} {
				plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{c}}
				_, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
				require.ErrorIs(t, err, merr.ErrQueryPlan)
				_, err = prepareQueryNodeFunctionChainsFromPlan(plan, dynamic)
				require.ErrorContains(t, err, "must use explicit $meta")
			}
			// Explicit paths still read the dynamic field, never the storage column.
			input := withInputDataTypesForTest(mapOpForTest(types.ScoreFieldName, chainexpr.NumCombineFuncName,
				executiontest.ColumnArg(`$meta["`+name+`"]`), intLiteralArgForTest(1)), schemapb.DataType_Int64)
			plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{
				executiontest.L0FunctionChain(input), executiontest.L1FunctionChain(input),
			}}
			prepared, err := prepareQueryNodeFunctionChainsFromPlan(plan, dynamic)
			require.NoError(t, err)
			for _, inputs := range []*chain.DataFrameInputPlan{prepared.l0.inputPlan, prepared.l1.inputPlan} {
				require.Equal(t, []int64{101}, inputs.PhysicalFieldIDs())
				require.Equal(t, []string{name}, inputs.Inputs[0].NestedPath)
			}
		})
	}
}

func TestBoostUserFieldVisibility(t *testing.T) {
	schema, dynamic := functionChainVisibilitySchemas()
	prepare := func(schema *schemapb.CollectionSchema, key string, value *schemapb.FunctionParamValue) (*preparedQueryNodeFunctionChains, error) {
		boost := executiontest.MapOpWithParams("bonus", chainexpr.BoostScoreFuncName, map[string]*schemapb.FunctionParamValue{
			"weight": {Value: &schemapb.FunctionParamValue_DoubleValue{DoubleValue: 2}},
			key:      value,
		})
		return prepareQueryNodeFunctionChainsFromPlan(&planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{executiontest.L0FunctionChain(boost)}}, schema)
	}
	random := func(name string) *schemapb.FunctionParamValue {
		return &schemapb.FunctionParamValue{Value: &schemapb.FunctionParamValue_ObjectValue{ObjectValue: &schemapb.FunctionParamObject{
			Fields: map[string]*schemapb.FunctionParamValue{"field": executiontest.StringParam(name)},
		}}}
	}
	for _, name := range []string{common.RowIDFieldName, common.TimeStampFieldName, "typo"} {
		t.Run(name, func(t *testing.T) {
			filter := executiontest.StringParam(name + " > 0")
			_, err := prepare(schema, "filter", filter)
			require.ErrorIs(t, err, merr.ErrQueryPlan)
			require.Equal(t, merr.InputError, merr.GetErrorType(err))

			prepared, err := prepare(dynamic, "filter", filter)
			require.NoError(t, err)
			scorer := prepared.l0.chain.Operators[0].Function.Prepared.(*planpb.ScoreFunction)
			column := scorer.GetFilter().GetUnaryRangeExpr().GetColumnInfo()
			require.EqualValues(t, 101, column.GetFieldId())
			require.Equal(t, []string{name}, column.GetNestedPath())

			for _, s := range []*schemapb.CollectionSchema{schema, dynamic} {
				_, err := prepare(s, "random_score", random(name))
				require.ErrorIs(t, err, merr.ErrFieldNotFound)
				require.Equal(t, merr.InputError, merr.GetErrorType(err))
				require.False(t, merr.Status(err).GetRetriable())
			}
		})
	}
	_, err := prepare(schema, "random_score", random("pk"))
	require.NoError(t, err)
	require.Len(t, schema.Fields, 3)
	require.Len(t, dynamic.Fields, 4)
}
