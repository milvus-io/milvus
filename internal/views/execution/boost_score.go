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
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/function/chain/expr"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	boostScoreColumnPrefix = "boost_score_"
	functionScoreColumn    = "function_score"
)

func boostScoreColumn(index int) string {
	return fmt.Sprintf("%s%d", boostScoreColumnPrefix, index)
}

func extractPlanScorers(serializedPlan []byte) ([]*planpb.ScoreFunction, error) {
	plan, err := extractPlanWithScorers(serializedPlan)
	if err != nil || plan == nil {
		return nil, err
	}
	return plan.GetScorers(), nil
}

const (
	planNodeFieldVectorAnns              = 1
	planNodeFieldPredicates              = 2
	planNodeFieldQuery                   = 4
	vectorAnnsFieldQueryInfo             = 4
	planNodeFieldScorers                 = 6
	planNodeFieldPlanOptions             = 7
	planNodeFieldScoreOption             = 8
	planNodeFieldQuerynodeFunctionChains = 10
)

// visitPlanFields skips length-delimited expression trees without decoding them.
func visitPlanFields(data []byte, visit func(protowire.Number, []byte) error) error {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		// ConsumeTag also accepts MessageSet field numbers, which exceed
		// the maximum for an ordinary PlanNode field.
		if num > protowire.MaxValidNumber {
			return protowire.ParseError(-2) // invalid field number
		}
		data = data[n:]
		if typ == protowire.BytesType {
			value, size := protowire.ConsumeBytes(data)
			if size < 0 {
				return protowire.ParseError(size)
			}
			if err := visit(num, value); err != nil {
				return err
			}
			data = data[size:]
		} else {
			size := protowire.ConsumeFieldValue(num, typ, data)
			if size < 0 {
				return protowire.ParseError(size)
			}
			data = data[size:]
		}
	}
	return nil
}

func extractPlanWithScorers(serializedPlan []byte) (*planpb.PlanNode, error) {
	plan, _, err := scanSearchPlan(serializedPlan, false)
	return plan, err
}

// scanSearchPlan decodes reranking inputs and, for view searches, scheduling
// metadata. In particular, VectorANNS.predicates is skipped as a single field.
func scanSearchPlan(serializedPlan []byte, withQueryInfo bool) (*planpb.PlanNode, *planpb.QueryInfo, error) {
	var plan *planpb.PlanNode
	var info *planpb.QueryInfo
	err := visitPlanFields(serializedPlan, func(num protowire.Number, value []byte) error {
		switch num {
		case planNodeFieldVectorAnns:
			if !withQueryInfo {
				return nil
			}
			return visitPlanFields(value, func(field protowire.Number, data []byte) error {
				if field != vectorAnnsFieldQueryInfo {
					return nil
				}
				if info == nil {
					info = &planpb.QueryInfo{}
				}
				return proto.UnmarshalOptions{Merge: true}.Unmarshal(data, info)
			})
		case planNodeFieldPredicates, planNodeFieldQuery:
			info = nil // A different oneof member replaces vector_anns.
			return nil
		case planNodeFieldScorers, planNodeFieldScoreOption, planNodeFieldQuerynodeFunctionChains:
		default:
			return nil
		}
		if plan == nil {
			plan = &planpb.PlanNode{}
		}
		switch num {
		case planNodeFieldScorers:
			scorer := &planpb.ScoreFunction{}
			plan.Scorers = append(plan.Scorers, scorer)
			return proto.Unmarshal(value, scorer)
		case planNodeFieldScoreOption:
			if plan.ScoreOption == nil {
				plan.ScoreOption = &planpb.ScoreOption{}
			}
			return proto.UnmarshalOptions{Merge: true}.Unmarshal(value, plan.ScoreOption)
		default:
			fc := &schemapb.FunctionChain{}
			plan.QuerynodeFunctionChains = append(plan.QuerynodeFunctionChains, fc)
			return proto.Unmarshal(value, fc)
		}
	})
	if err != nil {
		return nil, nil, err
	}
	// Only chain filters need the resolved timezone. Revisit top-level fields
	// for these requests so options can precede or follow the chain, without
	// allocating a PlanOption for ordinary searches.
	if len(plan.GetQuerynodeFunctionChains()) > 0 {
		err = visitPlanFields(serializedPlan, func(num protowire.Number, value []byte) error {
			if num != planNodeFieldPlanOptions {
				return nil
			}
			if plan.PlanOptions == nil {
				plan.PlanOptions = &planpb.PlanOption{}
			}
			return proto.UnmarshalOptions{Merge: true}.Unmarshal(value, plan.PlanOptions)
		})
		if err != nil {
			return nil, nil, err
		}
	}
	return plan, info, nil
}

func functionModeToScoreCombineMode(mode planpb.FunctionMode) (string, error) {
	switch mode {
	case planpb.FunctionMode_FunctionModeMultiply:
		return expr.ModeMultiply, nil
	case planpb.FunctionMode_FunctionModeSum:
		return expr.ModeSum, nil
	default:
		return "", merr.WrapErrServiceInternal(fmt.Sprintf("boost_score: unknown function mode %s", mode.String()))
	}
}

func boostModeToScoreCombineMode(mode planpb.BoostMode) (string, error) {
	switch mode {
	case planpb.BoostMode_BoostModeMultiply:
		return expr.ModeMultiply, nil
	case planpb.BoostMode_BoostModeSum:
		return expr.ModeSum, nil
	default:
		return "", merr.WrapErrServiceInternal(fmt.Sprintf("boost_score: unknown boost mode %s", mode.String()))
	}
}

// prepareBoostScore is the legacy request adapter. After this conversion the
// worker retains only a ChainRepr and uses the ordinary L0 execution path.
func prepareBoostScore(plan *planpb.PlanNode) (*chain.ChainRepr, error) {
	if plan == nil || len(plan.GetScorers()) == 0 {
		return nil, nil
	}
	functionMode, err := functionModeToScoreCombineMode(plan.GetScoreOption().GetFunctionMode())
	if err != nil {
		return nil, err
	}
	boostMode, err := boostModeToScoreCombineMode(plan.GetScoreOption().GetBoostMode())
	if err != nil {
		return nil, err
	}
	return legacyBoostChainRepr(plan.GetScorers(), functionMode, boostMode)
}

func legacyBoostChainRepr(scorers []*planpb.ScoreFunction, functionMode, boostMode string) (*chain.ChainRepr, error) {
	repr := &chain.ChainRepr{Name: "l0-rerank", Stage: types.StageL0Rerank}
	columns := make([]string, 0, len(scorers))
	for i, scorer := range scorers {
		if scorer == nil {
			return nil, merr.WrapErrServiceInternal("boost_score: compiled scorer is nil")
		}
		// The plan is request-local and segment builds share the scorer read-only.
		output := boostScoreColumn(i)
		repr.Operators = append(repr.Operators, chain.OperatorRepr{
			Type:     types.OpTypeMap,
			Function: &chain.FunctionRepr{Name: expr.BoostScoreFuncName, Prepared: scorer},
			Outputs:  []string{output},
		})
		columns = append(columns, output)
	}
	if len(columns) == 0 {
		return nil, merr.WrapErrServiceInternal("boost_score: no compiled scorers")
	}
	appendCombine := func(inputs []string, output, mode string) error {
		args := make([]*schemapb.FunctionChainExprArg, 0, len(inputs))
		for _, input := range inputs {
			args = append(args, &schemapb.FunctionChainExprArg{Arg: &schemapb.FunctionChainExprArg_Column{Column: &schemapb.FunctionChainColumnArg{Name: input}}})
		}
		fn := &chain.FunctionRepr{Name: expr.NumCombineFuncName, Args: args, Params: map[string]*schemapb.FunctionParamValue{
			types.NumCombineParamMode:       {Value: &schemapb.FunctionParamValue_StringValue{StringValue: mode}},
			types.NumCombineParamNullPolicy: {Value: &schemapb.FunctionParamValue_StringValue{StringValue: "skip"}},
		}}
		if _, err := chain.FunctionFromReprWithContext(fn, types.FunctionBuildContext{}); err != nil {
			return err
		}
		repr.Operators = append(repr.Operators, chain.OperatorRepr{Type: types.OpTypeMap, Function: fn, Inputs: inputs, Outputs: []string{output}})
		return nil
	}
	combined := columns[0]
	if len(columns) > 1 {
		if err := appendCombine(columns, functionScoreColumn, functionMode); err != nil {
			return nil, err
		}
		combined = functionScoreColumn
	}
	if err := appendCombine([]string{types.ScoreFieldName, combined}, types.ScoreFieldName, boostMode); err != nil {
		return nil, err
	}
	if err := repr.RefreshInfo(); err != nil {
		return nil, err
	}
	return repr, nil
}
