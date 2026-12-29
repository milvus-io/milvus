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
	"slices"
	"strings"

	"github.com/apache/arrow/go/v17/arrow/memory"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ChainRepr is the internal representation of a FuncChain.
type ChainRepr struct {
	Name          string
	OutputColumns []string // Final result projection; does not drop runtime columns.
	Stage         string
	Operators     []OperatorRepr
	Info          ChainReprInfo
}

// OperatorRepr is the internal representation of an Operator.
type OperatorRepr struct {
	Type           string
	Params         map[string]*schemapb.FunctionParamValue
	Function       *FunctionRepr // for map/filter operators that evaluate an expression
	Inputs         []string      // input column names, preserving occurrence order
	InputDataTypes []schemapb.DataType
	Outputs        []string   // output column names
	preparedMMR    *MMRConfig // validated before search, read-only at execution
}

// FunctionRepr is the internal representation of a FunctionExpr.
type FunctionRepr struct {
	// Prepared is populated before execution, then shared read-only by segment builds.
	Prepared any
	Name     string
	Params   map[string]*schemapb.FunctionParamValue
	Args     []*schemapb.FunctionChainExprArg
}

// ChainReprInfo contains context-independent structural information derived from a ChainRepr.
// RequiredInputs are names read before any previous op produces them. Callers decide
// whether those names are schema fields, request payload fields, or runtime/system values.
type ChainReprInfo struct {
	RequiredInputs []string
	// InputHints records explicit type hints on external PostProcess inputs.
	InputHints map[string]schemapb.DataType
	// ParsedJSONPaths holds nested paths resolved during Query PostProcess preparation.
	ParsedJSONPaths map[string][]string
	WrittenNames    []string
	Ops             []OperatorReprInfo
}

// OperatorReprInfo contains normalized input/output information for one operator.
type OperatorReprInfo struct {
	Type       string
	ReadNames  []string
	WriteNames []string
}

// ParseFuncChainProto creates a FuncChain from the public FunctionChain proto.
// It uses an empty FunctionBuildContext. Use FuncChainFromReprWithContext when
// constructing functions that require runtime-only context, such as model rerank.
func ParseFuncChainProto(pb *schemapb.FunctionChain, alloc memory.Allocator) (*FuncChain, error) {
	repr, err := ProtoChainToRepr(pb)
	if err != nil {
		return nil, err
	}
	return funcChainFromRepr(repr, alloc, types.FunctionBuildContext{})
}

// ProtoChainToRepr converts the public FunctionChain proto to the internal representation.
func ProtoChainToRepr(pb *schemapb.FunctionChain) (*ChainRepr, error) {
	if pb == nil {
		return nil, merr.WrapErrParameterInvalidMsg("function chain proto is nil")
	}

	if pb.GetStage() != schemapb.FunctionChainStage_FunctionChainStageQueryScan &&
		pb.GetStage() != schemapb.FunctionChainStage_FunctionChainStagePostProcess && len(pb.GetOutputColumns()) != 0 {
		return nil, merr.WrapErrParameterInvalidMsg("output_columns is supported only by QueryScan and PostProcess chains")
	}

	stage, err := ProtoStageToReprStage(pb.GetStage())
	if err != nil {
		return nil, err
	}

	repr := &ChainRepr{
		Name:          pb.GetName(),
		OutputColumns: append([]string(nil), pb.GetOutputColumns()...),
		Stage:         stage,
		Operators:     make([]OperatorRepr, 0, len(pb.GetOps())),
	}

	for i, opPB := range pb.GetOps() {
		opRepr, err := ProtoOpToRepr(opPB)
		if err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("op[%d]: %v", i, err)
		}
		if stage == types.StagePostProcess && opRepr.Type != types.OpTypeMap && opRepr.Type != types.OpTypeSort {
			return nil, merr.WrapErrParameterInvalidMsg("PostProcess supports only map and sort operators")
		}
		if opRepr.Type == types.OpTypeMMR {
			if stage != types.StageL2Rerank {
				return nil, merr.WrapErrParameterInvalidMsg("mmr supports only L2 rerank")
			}
			if opRepr.Function != nil || len(opRepr.Outputs) != 0 {
				return nil, merr.WrapErrParameterInvalidMsg("mmr selects rows and does not accept expressions or output columns")
			}
		}
		if opRepr.Type == types.OpTypeGrep && stage != types.StageQueryScan {
			return nil, merr.WrapErrParameterInvalidMsg("grep supports only QueryScan")
		}
		repr.Operators = append(repr.Operators, *opRepr)
	}

	if err := repr.RefreshInfo(); err != nil {
		return nil, err
	}

	return repr, nil
}

func QueryNodeChainsWriteScore(chains []*schemapb.FunctionChain) bool {
	for _, functionChain := range chains {
		switch functionChain.GetStage() {
		case schemapb.FunctionChainStage_FunctionChainStageL0Rerank, schemapb.FunctionChainStage_FunctionChainStageL1Rerank:
			for _, op := range functionChain.GetOps() {
				for _, output := range op.GetOutputs() {
					if strings.TrimSpace(output) == types.ScoreFieldName {
						return true
					}
				}
			}
		}
	}
	return false
}

// ProtoOpToRepr converts a public FunctionChainOp proto to the internal operator representation.
func ProtoOpToRepr(pb *schemapb.FunctionChainOp) (*OperatorRepr, error) {
	if pb == nil {
		return nil, merr.WrapErrParameterInvalidMsg("op proto is nil")
	}

	opType := strings.TrimSpace(pb.GetOp())
	if opType == "" {
		return nil, merr.WrapErrParameterInvalidMsg("op name is empty")
	}

	inputs, err := normalizeReprNames(pb.GetInputs(), "input")
	if err != nil {
		return nil, err
	}
	outputs, err := normalizeReprNames(pb.GetOutputs(), "output")
	if err != nil {
		return nil, err
	}

	repr := &OperatorRepr{
		Type:    opType,
		Params:  cloneFunctionParamMap(pb.GetParams()),
		Inputs:  inputs,
		Outputs: outputs,
	}

	if opType == types.OpTypeGrep && pb.GetExpr() != nil {
		return nil, merr.WrapErrParameterInvalidMsg("grep does not accept an expression")
	}
	if pb.GetExpr() != nil {
		expr, exprInputs, err := ProtoExprToRepr(pb.GetExpr())
		if err != nil {
			return nil, err
		}
		repr.Function = expr
		repr.Inputs = exprInputs
	}

	inputDataTypes, err := parseInputDataTypes(repr.Params, len(repr.Inputs))
	if err != nil {
		return nil, err
	}
	repr.InputDataTypes = inputDataTypes
	delete(repr.Params, types.InputDataTypesParam)

	return repr, nil
}

// ProtoExprToRepr converts a public FunctionChainExpr proto to the internal function representation.
// It also returns the column references in expr args, preserving their order and duplicates.
func ProtoExprToRepr(pb *schemapb.FunctionChainExpr) (*FunctionRepr, []string, error) {
	if pb == nil {
		return nil, nil, nil
	}

	name := strings.TrimSpace(pb.GetName())
	if name == "" {
		return nil, nil, merr.WrapErrParameterInvalidMsg("expr name is empty")
	}

	inputs, err := ProtoExprArgsToInputs(pb.GetArgs())
	if err != nil {
		return nil, nil, err
	}

	return &FunctionRepr{
		Name:   name,
		Params: pb.GetParams(),
		Args:   pb.GetArgs(),
	}, inputs, nil
}

// ProtoExprArgsToInputs extracts column references from public FunctionChainExpr args,
// preserving their positional order and duplicates. Dependency planning deduplicates
// required inputs separately in ChainRepr.RefreshInfo.
func ProtoExprArgsToInputs(args []*schemapb.FunctionChainExprArg) ([]string, error) {
	inputs := make([]string, 0, len(args))

	for i, arg := range args {
		input, err := FunctionChainExprArgInput(arg)
		if err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("expr arg[%d]: %v", i, err)
		}
		if input == "" {
			continue
		}
		inputs = append(inputs, input)
	}

	return inputs, nil
}

// FunctionChainExprArgInput extracts the input column name from an arg, if it is a column reference.
func FunctionChainExprArgInput(arg *schemapb.FunctionChainExprArg) (string, error) {
	if arg == nil {
		return "", merr.WrapErrParameterInvalidMsg("function chain expr arg is nil")
	}

	switch v := arg.GetArg().(type) {
	case *schemapb.FunctionChainExprArg_Column:
		name := strings.TrimSpace(v.Column.GetName())
		if name == "" {
			return "", merr.WrapErrParameterInvalidMsg("column name is empty")
		}
		return name, nil
	case *schemapb.FunctionChainExprArg_Literal:
		if v.Literal == nil {
			return "", merr.WrapErrParameterInvalidMsg("literal: function param value is nil")
		}
		return "", nil
	default:
		return "", merr.WrapErrParameterInvalidMsg("function chain expr arg is unset")
	}
}

// ProtoStageToReprStage converts public FunctionChainStage enum to chain runtime stage string.
func ProtoStageToReprStage(stage schemapb.FunctionChainStage) (string, error) {
	switch stage {
	case schemapb.FunctionChainStage_FunctionChainStageQueryScan:
		return types.StageQueryScan, nil
	case schemapb.FunctionChainStage_FunctionChainStageIngestion:
		return types.StageIngestion, nil
	case schemapb.FunctionChainStage_FunctionChainStagePreProcess:
		return types.StagePreProcess, nil
	case schemapb.FunctionChainStage_FunctionChainStageL0Rerank:
		return types.StageL0Rerank, nil
	case schemapb.FunctionChainStage_FunctionChainStageL1Rerank:
		return types.StageL1Rerank, nil
	case schemapb.FunctionChainStage_FunctionChainStageL2Rerank:
		return types.StageL2Rerank, nil
	case schemapb.FunctionChainStage_FunctionChainStagePostProcess:
		return types.StagePostProcess, nil
	default:
		return "", merr.WrapErrParameterInvalidMsg("unsupported function chain stage: %s", stage.String())
	}
}

// RefreshInfo rebuilds context-independent dependency information from a ChainRepr.
// It does not classify names as schema fields, payload fields, or system variables.
func (repr *ChainRepr) RefreshInfo() error {
	if repr == nil {
		return nil
	}

	info := ChainReprInfo{
		RequiredInputs: make([]string, 0),
		WrittenNames:   make([]string, 0),
		Ops:            make([]OperatorReprInfo, 0, len(repr.Operators)),
	}
	produced := make(map[string]struct{})
	seenRequiredInputs := make(map[string]struct{})
	seenWrittenNames := make(map[string]struct{})

	for i, op := range repr.Operators {
		opType := strings.TrimSpace(op.Type)
		if opType == "" {
			return merr.WrapErrParameterInvalidMsg("op[%d] name is empty", i)
		}

		inputs, err := normalizeReprNames(op.Inputs, "input")
		if err != nil {
			return merr.WrapErrParameterInvalidMsg("op[%d]: %v", i, err)
		}
		outputs, err := normalizeReprNames(op.Outputs, "output")
		if err != nil {
			return merr.WrapErrParameterInvalidMsg("op[%d]: %v", i, err)
		}

		repr.Operators[i].Type = opType
		repr.Operators[i].Inputs = inputs
		repr.Operators[i].Outputs = outputs
		if repr.Operators[i].InputDataTypes == nil {
			repr.Operators[i].InputDataTypes = make([]schemapb.DataType, len(inputs))
		} else if len(repr.Operators[i].InputDataTypes) != len(inputs) {
			return merr.WrapErrParameterInvalidMsg(
				"op[%d]: input data types count %d does not match input count %d",
				i, len(repr.Operators[i].InputDataTypes), len(inputs))
		}

		_, ok := GetOperatorFactory(opType)
		if !ok {
			return merr.WrapErrParameterInvalidMsg("op[%d]: unknown operator type: %s", i, opType)
		}
		if opType == types.OpTypeGrep {
			// Public inputs name native field dependencies; the runtime frame
			// only needs the candidate offsets, never a full text column.
			inputs = []string{types.SegOffsetFieldName}
		}
		info.Ops = append(info.Ops, OperatorReprInfo{
			Type:       opType,
			ReadNames:  append([]string(nil), inputs...),
			WriteNames: append([]string(nil), outputs...),
		})

		for j, input := range inputs {
			if _, ok := produced[input]; ok {
				continue
			}
			if repr.Stage == types.StagePostProcess {
				hint := repr.Operators[i].InputDataTypes[j]
				if hint != schemapb.DataType_None {
					if info.InputHints == nil {
						info.InputHints = make(map[string]schemapb.DataType)
					}
					merged, err := mergeInputHints(info.InputHints[input], hint)
					if err != nil {
						return merr.Wrapf(err, "input %q", input)
					}
					info.InputHints[input] = merged
				}
			}
			if _, ok := seenRequiredInputs[input]; !ok {
				seenRequiredInputs[input] = struct{}{}
				info.RequiredInputs = append(info.RequiredInputs, input)
			}
		}

		for _, output := range outputs {
			produced[output] = struct{}{}
			if _, ok := seenWrittenNames[output]; !ok {
				seenWrittenNames[output] = struct{}{}
				info.WrittenNames = append(info.WrittenNames, output)
			}
		}
	}

	repr.Info = info
	return nil
}

// FuncChainFromRepr creates a FuncChain from a ChainRepr.
// Stage is required and validates that all functions support the stage.
// alloc must not be nil.
// It uses an empty FunctionBuildContext. Use FuncChainFromReprWithContext when
// constructing functions that require runtime-only context, such as model rerank.
func FuncChainFromRepr(repr *ChainRepr, alloc memory.Allocator) (*FuncChain, error) {
	return funcChainFromRepr(repr, alloc, types.FunctionBuildContext{})
}

// FuncChainFromReprWithContext creates a FuncChain from a ChainRepr with runtime-only context.
func FuncChainFromReprWithContext(repr *ChainRepr, alloc memory.Allocator, buildCtx types.FunctionBuildContext) (*FuncChain, error) {
	return funcChainFromRepr(repr, alloc, buildCtx)
}

// funcChainFromRepr creates a FuncChain from a ChainRepr.
func funcChainFromRepr(repr *ChainRepr, alloc memory.Allocator, buildCtx types.FunctionBuildContext) (*FuncChain, error) {
	if alloc == nil {
		return nil, merr.WrapErrServiceInternal("alloc is nil")
	}

	if repr.Stage == "" {
		return nil, merr.WrapErrParameterMissingMsg("stage is required")
	}

	for _, op := range repr.Operators {
		if repr.Stage == types.StagePostProcess && op.Type != types.OpTypeMap && op.Type != types.OpTypeSort {
			return nil, merr.WrapErrParameterInvalidMsg("PostProcess supports only map and sort operators")
		}
		if op.Type == types.OpTypeGrep && repr.Stage != types.StageQueryScan {
			return nil, merr.WrapErrParameterInvalidMsg("grep supports only QueryScan")
		}
	}
	if repr.Stage == types.StageQueryScan && (len(repr.Operators) != 1 || repr.Operators[0].Type != types.OpTypeGrep) {
		return nil, merr.WrapErrParameterInvalidMsg("QueryScan requires exactly one grep operator")
	}
	buildCtx.Stage = repr.Stage
	chain := NewFuncChainWithAllocator(alloc)
	if repr.Name != "" {
		chain.SetName(repr.Name)
	}
	chain.SetStage(repr.Stage)

	for i, opRepr := range repr.Operators {
		op, err := operatorFromReprWithContext(&opRepr, buildCtx)
		if err != nil {
			return nil, merr.Wrapf(err, "operator[%d]", i)
		}
		chain.Add(op)
		if repr.Stage == types.StageL2Rerank {
			if merge, ok := op.(*MergeOp); ok {
				descending := merge.SortDescending()
				buildCtx.ScoreDescending = &descending
			} else if slices.Contains(op.Outputs(), types.ScoreFieldName) {
				// Score-producing expressions default to larger-is-better.
				descending := true
				buildCtx.ScoreDescending = &descending
			}
		}
	}

	// Validate the chain (including stage compatibility)
	if err := chain.Validate(); err != nil {
		return nil, err
	}

	return chain, nil
}

// operatorFromRepr creates an Operator from an OperatorRepr.
func operatorFromRepr(repr *OperatorRepr) (Operator, error) {
	return operatorFromReprWithContext(repr, types.FunctionBuildContext{})
}

func operatorFromReprWithContext(repr *OperatorRepr, buildCtx types.FunctionBuildContext) (Operator, error) {
	factory, ok := GetOperatorFactory(repr.Type)
	if !ok {
		return nil, merr.WrapErrParameterInvalidMsg("unknown operator type: %s", repr.Type)
	}
	return factory(repr, buildCtx)
}

// FunctionFromRepr creates a FunctionExpr from a FunctionRepr.
// It uses an empty FunctionBuildContext. Use FunctionFromReprWithContext when
// constructing functions that require runtime-only context, such as model rerank.
func FunctionFromRepr(repr *FunctionRepr) (types.FunctionExpr, error) {
	return FunctionFromReprWithContext(repr, types.FunctionBuildContext{})
}

// FunctionFromReprWithContext creates a FunctionExpr from a FunctionRepr and build context.
func FunctionFromReprWithContext(repr *FunctionRepr, buildCtx types.FunctionBuildContext) (types.FunctionExpr, error) {
	if repr == nil {
		return nil, merr.WrapErrParameterInvalidMsg("function repr is nil")
	}
	if repr.Name == "" {
		return nil, merr.WrapErrParameterMissingMsg("function name is required")
	}

	fn, err := types.CreateFunction(buildCtx, types.FunctionConfig{
		Prepared: repr.Prepared,
		Name:     repr.Name,
		Params:   repr.Params,
		Args:     repr.Args,
	})
	if err != nil {
		return nil, err
	}
	if validator, ok := fn.(types.FunctionArgValidator); ok {
		if err := validator.ValidateArgs(repr.Args); err != nil {
			return nil, err
		}
	}
	return fn, nil
}

func normalizeReprNames(names []string, label string) ([]string, error) {
	result := make([]string, 0, len(names))
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" {
			return nil, merr.WrapErrParameterInvalidMsg("%s name is empty", label)
		}
		result = append(result, name)
	}
	return result, nil
}

func cloneFunctionParamMap(params map[string]*schemapb.FunctionParamValue) map[string]*schemapb.FunctionParamValue {
	if params == nil {
		return nil
	}
	cloned := make(map[string]*schemapb.FunctionParamValue, len(params))
	for key, value := range params {
		cloned[key] = value
	}
	return cloned
}

func parseInputDataTypes(params map[string]*schemapb.FunctionParamValue, inputCount int) ([]schemapb.DataType, error) {
	result := make([]schemapb.DataType, inputCount)
	value, ok := params[types.InputDataTypesParam]
	if !ok {
		return result, nil
	}
	if value == nil || value.GetArrayValue() == nil {
		return nil, merr.WrapErrParameterInvalidMsg(
			"%s must be an array of data type enum values", types.InputDataTypesParam)
	}

	values := value.GetArrayValue().GetValues()
	if len(values) != inputCount {
		return nil, merr.WrapErrParameterInvalidMsg(
			"%s count %d does not match input count %d",
			types.InputDataTypesParam, len(values), inputCount)
	}
	for i, item := range values {
		if item == nil {
			return nil, merr.WrapErrParameterInvalidMsg(
				"%s[%d] is nil", types.InputDataTypesParam, i)
		}
		intValue, ok := item.GetValue().(*schemapb.FunctionParamValue_Int64Value)
		if !ok {
			return nil, merr.WrapErrParameterInvalidMsg(
				"%s[%d] must be an int64 data type enum value", types.InputDataTypesParam, i)
		}
		if int64(int32(intValue.Int64Value)) != intValue.Int64Value {
			return nil, merr.WrapErrParameterInvalidMsg(
				"%s[%d] has unknown data type value %d",
				types.InputDataTypesParam, i, intValue.Int64Value)
		}
		if _, ok := schemapb.DataType_name[int32(intValue.Int64Value)]; !ok {
			return nil, merr.WrapErrParameterInvalidMsg(
				"%s[%d] has unknown data type value %d",
				types.InputDataTypesParam, i, intValue.Int64Value)
		}
		result[i] = schemapb.DataType(intValue.Int64Value)
	}
	return result, nil
}

// IsFunctionChainSystemName reports whether name belongs to the function-chain
// system namespace. The physical dynamic JSON root and its paths are schema
// inputs, not system columns, despite using the '$' prefix.
func IsFunctionChainSystemName(name string) bool {
	return strings.HasPrefix(name, "$") && !isExplicitMetaInput(name)
}

// PrepareFunctionFromRepr prepares optional immutable data before concurrent
// segment execution. Callers invoke this for parameter-based requests, once before
// building segment exprs. Legacy adapters supply prepared data directly instead.
// It does not construct an expr or replace argument validation.
func PrepareFunctionFromRepr(repr *FunctionRepr, ctx types.FunctionBuildContext) error {
	if repr == nil {
		return merr.WrapErrParameterInvalidMsg("function repr is nil")
	}
	definition, ok := types.GetFunctionDefinition(repr.Name)
	if !ok {
		return merr.WrapErrParameterInvalidMsg("unknown function: %s", repr.Name)
	}
	if definition.Prepare == nil {
		return nil
	}
	prepared, err := definition.Prepare(ctx, types.FunctionConfig{Name: repr.Name, Params: repr.Params, Args: repr.Args})
	if err != nil {
		return err
	}
	repr.Prepared = prepared
	return nil
}
