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

package expr

import (
	"math"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// =============================================================================
// Constants (use types package constants)
// =============================================================================

const (
	// Parameter keys for NumCombineExpr
	ModeKey       = types.NumCombineParamMode
	WeightsKey    = types.NumCombineParamWeights
	NullPolicyKey = types.NumCombineParamNullPolicy
	MinValueKey   = types.NumCombineParamMinValue
	MaxValueKey   = types.NumCombineParamMaxValue

	// Mode values
	ModeMultiply    = types.NumCombineModeMultiply
	ModeSum         = types.NumCombineModeSum
	ModeMax         = types.NumCombineModeMax
	ModeMin         = types.NumCombineModeMin
	ModeAvg         = types.NumCombineModeAvg
	ModeWeighted    = types.NumCombineModeWeighted
	ModeFirst       = types.NumCombineModeFirst
	ModeWeightedAvg = types.NumCombineModeWeightedAvg
)

// =============================================================================
// Types
// =============================================================================

const NumCombineFuncName = "num_combine"

type NumCombineNullPolicy int

const (
	// NumCombineNullPropagate returns null if any input is null.
	NumCombineNullPropagate NumCombineNullPolicy = iota
	// NumCombineNullAsZero treats null inputs as zero.
	NumCombineNullAsZero
	// NumCombineNullSkip skips null inputs and returns null if all inputs are null.
	NumCombineNullSkip
)

// NumCombineExpr combines numeric columns and literals in argument order.
type NumCombineExpr struct {
	BaseExpr
	mode               string
	weights            []float64
	nullPolicy         NumCombineNullPolicy
	hasMin, hasMax     bool
	minValue, maxValue float64
}

type NumCombineOption func(*NumCombineExpr)

func WithMinValue(value float64) NumCombineOption {
	return func(s *NumCombineExpr) { s.minValue, s.hasMin = value, true }
}

func WithMaxValue(value float64) NumCombineOption {
	return func(s *NumCombineExpr) { s.maxValue, s.hasMax = value, true }
}

func WithNullPolicy(policy NumCombineNullPolicy) NumCombineOption {
	return func(s *NumCombineExpr) {
		s.nullPolicy = policy
	}
}

// =============================================================================
// Constructor Functions
// =============================================================================

// NewNumCombineExpr creates a new NumCombineExpr with the given parameters.
// Note: Column mapping (which columns to use as input/output) is handled by MapOp,
// not by the function itself.
func NewNumCombineExpr(mode string, weights []float64, opts ...NumCombineOption) (*NumCombineExpr, error) {
	// Default mode
	if mode == "" {
		mode = ModeMultiply
	}

	switch mode {
	case ModeMultiply, ModeSum, ModeMax, ModeMin, ModeAvg, ModeFirst:
		if len(weights) > 0 {
			return nil, merr.WrapErrParameterInvalidMsg("num_combine: weights are only allowed in weighted or weighted_avg mode")
		}
	case ModeWeighted, ModeWeightedAvg:
		if len(weights) == 0 {
			return nil, merr.WrapErrParameterInvalidMsg("num_combine: %s mode requires weights", mode)
		}
	default:
		return nil, merr.WrapErrParameterInvalidMsg("num_combine: invalid mode %q", mode)
	}

	for i, weight := range weights {
		if math.IsNaN(weight) || math.IsInf(weight, 0) {
			return nil, merr.WrapErrParameterInvalidMsg("num_combine: weight[%d] must be finite, got %v", i, weight)
		}
		if mode == ModeWeightedAvg && weight < 0 {
			return nil, merr.WrapErrParameterInvalidMsg("num_combine: weighted_avg weight[%d] must be non-negative", i)
		}
	}

	// nil supportStages means the function supports all stages
	expr := &NumCombineExpr{
		BaseExpr:   *NewBaseExpr(NumCombineFuncName, nil),
		mode:       mode,
		weights:    weights,
		nullPolicy: NumCombineNullPropagate,
	}
	if mode == ModeFirst {
		expr.nullPolicy = NumCombineNullSkip
	}
	for _, opt := range opts {
		opt(expr)
	}
	if expr.hasMin && (math.IsInf(expr.minValue, 0) || math.IsNaN(expr.minValue)) {
		return nil, merr.WrapErrParameterInvalidMsg("num_combine: min_value must be finite")
	}
	if expr.hasMax && (math.IsInf(expr.maxValue, 0) || math.IsNaN(expr.maxValue)) {
		return nil, merr.WrapErrParameterInvalidMsg("num_combine: max_value must be finite")
	}
	if expr.hasMin && expr.hasMax && expr.minValue > expr.maxValue {
		return nil, merr.WrapErrParameterInvalidMsg("num_combine: min_value must not exceed max_value")
	}
	return expr, nil
}

// NewNumCombineExprFromParams creates a NumCombineExpr from a parameter map.
// This is the factory function for the function registry.
// All parameter parsing is handled here, keeping it close to the expr definition.
func NewNumCombineExprFromParams(_ types.FunctionBuildContext, cfg types.FunctionConfig) (types.FunctionExpr, error) {
	reader := types.NewParamReader(NumCombineFuncName, cfg.Params)

	mode, err := reader.String(ModeKey, false)
	if err != nil {
		return nil, err
	}

	if _, hasWeights := cfg.Params[WeightsKey]; hasWeights && mode != ModeWeighted && mode != ModeWeightedAvg {
		return nil, merr.WrapErrParameterInvalidMsg("num_combine: weights are only allowed in weighted or weighted_avg mode")
	}
	weights, err := reader.Float64Slice(WeightsKey, false)
	if err != nil {
		return nil, err
	}

	var opts []NumCombineOption
	if _, exists := cfg.Params[NullPolicyKey]; exists {
		value, err := reader.String(NullPolicyKey, true)
		if err != nil {
			return nil, err
		}
		var nullPolicy NumCombineNullPolicy
		switch value {
		case "propagate":
			nullPolicy = NumCombineNullPropagate
		case "as_zero":
			nullPolicy = NumCombineNullAsZero
		case "skip":
			nullPolicy = NumCombineNullSkip
		default:
			return nil, merr.WrapErrParameterInvalidMsg("num_combine: invalid null_policy %q, must be one of [propagate, as_zero, skip]", value)
		}
		opts = append(opts, WithNullPolicy(nullPolicy))
	}
	if _, ok := cfg.Params[MinValueKey]; ok {
		v, err := reader.Float64(MinValueKey, true, 0)
		if err != nil {
			return nil, err
		}
		opts = append(opts, WithMinValue(v))
	}
	if _, ok := cfg.Params[MaxValueKey]; ok {
		v, err := reader.Float64(MaxValueKey, true, 0)
		if err != nil {
			return nil, err
		}
		opts = append(opts, WithMaxValue(v))
	}
	expr, err := NewNumCombineExpr(mode, weights, opts...)
	if err != nil {
		return nil, err
	}
	if len(cfg.Args) > 0 {
		if err := expr.ValidateArgs(cfg.Args); err != nil {
			return nil, err
		}
	}
	return expr, nil
}

func (s *NumCombineExpr) ValidateArgs(args []*schemapb.FunctionChainExprArg) error {
	hasColumn := false
	for i, arg := range args {
		if arg == nil {
			return merr.WrapErrParameterInvalidMsg("num_combine: expr arg[%d] is nil", i)
		}
		if arg.GetColumn() != nil {
			hasColumn = true
			continue
		}
		if _, err := parseNumericLiteral(arg.GetLiteral()); err != nil {
			return merr.Wrapf(err, "num_combine: arg[%d]", i)
		}
	}
	if len(args) == 0 {
		return nil
	}
	if !hasColumn {
		return merr.WrapErrParameterInvalidMsg("num_combine: at least one input column is required")
	}
	return s.validateInputCount(len(args))
}

func (s *NumCombineExpr) validateInputCount(n int) error {
	minArgs := 2
	if s.hasMin || s.hasMax {
		minArgs = 1
	}
	if n < minArgs {
		return merr.WrapErrParameterInvalidMsg("num_combine: expected at least %d input arguments, got %d", minArgs, n)
	}
	if (s.mode == ModeWeighted || s.mode == ModeWeightedAvg) && len(s.weights) != n {
		return merr.WrapErrParameterInvalidMsg("num_combine: %s mode requires %d weights, got %d", s.mode, n, len(s.weights))
	}

	return nil
}

// =============================================================================
// FunctionExpr Interface Implementation
// =============================================================================

// Name() and IsRunnable() are inherited from BaseExpr
// (nil supportStages in BaseExpr means the function supports all stages)

// OutputDataTypes returns the data types of output columns.
// NumCombineExpr outputs a single Float32 column (the combined numeric value).
func (s *NumCombineExpr) OutputDataTypes() []arrow.DataType {
	return []arrow.DataType{arrow.PrimitiveTypes.Float32}
}

// Execute executes the numeric combine function on input columns and scalar literals and returns output columns.
func (s *NumCombineExpr) Execute(ctx *types.FuncContext, inputs []types.ExprInput) ([]*arrow.Chunked, error) {
	if err := s.validateInputCount(len(inputs)); err != nil {
		return nil, err
	}

	readers := make([]numericReader, len(inputs))
	firstColIdx := -1
	numChunks := 0
	for idx, in := range inputs {
		if in.IsScalar() {
			val, err := parseNumericLiteral(in.Scalar())
			if err != nil {
				return nil, merr.Wrapf(err, "num_combine: arg[%d]", idx)
			}
			readers[idx] = constNumericReader(val)
			continue
		}
		col := in.Column()
		if col == nil {
			return nil, merr.WrapErrServiceInternalMsg("num_combine: input %d column is nil", idx)
		}
		switch col.DataType().ID() {
		case arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64, arrow.FLOAT32, arrow.FLOAT64:
		default:
			return nil, merr.WrapErrParameterInvalidMsg("num_combine: column %d: unsupported input column type %s, expected numeric type", idx, col.DataType())
		}
		if firstColIdx == -1 {
			firstColIdx = idx
			numChunks = len(col.Chunks())
			continue
		}
		if len(col.Chunks()) != numChunks {
			return nil, merr.WrapErrServiceInternalMsg("num_combine: input %d has %d chunks but input %d has %d chunks", firstColIdx, numChunks, idx, len(col.Chunks()))
		}
	}
	if firstColIdx == -1 {
		return nil, merr.WrapErrParameterInvalidMsg("num_combine: at least one input column is required")
	}

	resultChunks := make([]arrow.Array, 0, numChunks)
	defer func() {
		for _, chunk := range resultChunks {
			chunk.Release()
		}
	}()

	for chunkIdx := 0; chunkIdx < numChunks; chunkIdx++ {
		newChunk, err := s.processChunk(ctx, inputs, readers, firstColIdx, chunkIdx)
		if err != nil {
			return nil, err
		}
		resultChunks = append(resultChunks, newChunk)
	}

	result := arrow.NewChunked(arrow.PrimitiveTypes.Float32, resultChunks)
	return []*arrow.Chunked{result}, nil
}

// =============================================================================
// Internal Processing Methods
// =============================================================================

// processChunk processes a single chunk, combining scores.
func (s *NumCombineExpr) processChunk(ctx *types.FuncContext, inputs []types.ExprInput, readers []numericReader, firstColIdx int, chunkIdx int) (arrow.Array, error) {
	builder := array.NewFloat32Builder(ctx.Pool())
	defer builder.Release()

	chunkLen := inputs[firstColIdx].Column().Chunk(chunkIdx).Len()
	for colIdx, in := range inputs {
		if in.IsScalar() {
			continue
		}
		chunk := in.Column().Chunk(chunkIdx)
		if chunk.Len() != chunkLen {
			return nil, merr.WrapErrServiceInternalMsg("num_combine: input %d chunk %d has %d rows but input %d has %d rows", firstColIdx, chunkIdx, chunkLen, colIdx, chunk.Len())
		}
		reader, ok := newNumericReader(chunk)
		if !ok {
			return nil, merr.WrapErrParameterInvalidMsg("num_combine: column %d: unsupported input column type %T, expected numeric type", colIdx, chunk)
		}
		readers[colIdx] = reader
	}

	builder.Reserve(chunkLen)
	s.processRows(builder, readers, chunkLen)

	return builder.NewArray(), nil
}

func (s *NumCombineExpr) processRows(builder *array.Float32Builder, readers []numericReader, chunkLen int) {
	values := make([]float64, 0, len(readers))
	weights := make([]float64, 0, len(s.weights))
	for rowIdx := 0; rowIdx < chunkLen; rowIdx++ {
		rowValues, rowWeights, ok := s.collectRowValues(readers, rowIdx, values, weights)
		if !ok {
			builder.AppendNull()
			continue
		}
		val := s.combine(rowValues, rowWeights)
		if s.hasMin && val < s.minValue {
			val = s.minValue
		}
		if s.hasMax && val > s.maxValue {
			val = s.maxValue
		}
		builder.Append(float32(val))
	}
}

func (s *NumCombineExpr) collectRowValues(readers []numericReader, rowIdx int, values []float64, weights []float64) ([]float64, []float64, bool) {
	values, weights = values[:0], weights[:0]
	hasPositiveWeight := false
	for idx, reader := range readers {
		if reader.IsNull(rowIdx) {
			switch s.nullPolicy {
			case NumCombineNullSkip:
				continue
			case NumCombineNullAsZero:
				values = append(values, 0)
			default:
				return values, weights, false
			}
		} else {
			values = append(values, reader.Float64(rowIdx))
		}
		if s.mode == ModeWeighted || s.mode == ModeWeightedAvg {
			weights = append(weights, s.weights[idx])
			hasPositiveWeight = hasPositiveWeight || s.weights[idx] > 0
		}
	}
	// A weighted average is undefined if no positive weight survives NULL handling.
	if s.mode == ModeWeightedAvg && !hasPositiveWeight {
		return values, weights, false
	}
	return values, weights, len(values) > 0
}

type numericReader interface {
	IsNull(int) bool
	Float64(int) float64
}

type constNumericReader float64

func (constNumericReader) IsNull(int) bool       { return false }
func (r constNumericReader) Float64(int) float64 { return float64(r) }

func parseNumericLiteral(val *schemapb.FunctionParamValue) (float64, error) {
	switch v := val.GetValue().(type) {
	case *schemapb.FunctionParamValue_Int64Value:
		return float64(v.Int64Value), nil
	case *schemapb.FunctionParamValue_DoubleValue:
		if math.IsNaN(v.DoubleValue) || math.IsInf(v.DoubleValue, 0) {
			return 0, merr.WrapErrParameterInvalidMsg("expected finite numeric literal, got %v", v.DoubleValue)
		}
		return v.DoubleValue, nil
	default:
		return 0, merr.WrapErrParameterInvalidMsg("expected finite numeric literal, got %T", v)
	}
}

type numericValue interface {
	~int8 | ~int16 | ~int32 | ~int64 | ~float32 | ~float64
}

type arrowNumericArray[T numericValue] interface {
	IsNull(int) bool
	Value(int) T
}

type typedNumericReader[T numericValue, A arrowNumericArray[T]] struct {
	arr A
}

func (r typedNumericReader[T, A]) IsNull(idx int) bool {
	return r.arr.IsNull(idx)
}

func (r typedNumericReader[T, A]) Float64(idx int) float64 {
	return float64(r.arr.Value(idx))
}

func newNumericReader(arr arrow.Array) (numericReader, bool) {
	switch a := arr.(type) {
	case *array.Int8:
		return typedNumericReader[int8, *array.Int8]{arr: a}, true
	case *array.Int16:
		return typedNumericReader[int16, *array.Int16]{arr: a}, true
	case *array.Int32:
		return typedNumericReader[int32, *array.Int32]{arr: a}, true
	case *array.Int64:
		return typedNumericReader[int64, *array.Int64]{arr: a}, true
	case *array.Float32:
		return typedNumericReader[float32, *array.Float32]{arr: a}, true
	case *array.Float64:
		return typedNumericReader[float64, *array.Float64]{arr: a}, true
	default:
		return nil, false
	}
}

// combine combines multiple values based on the mode.
func (s *NumCombineExpr) combine(values []float64, weights []float64) float64 {
	switch s.mode {
	case ModeMultiply:
		result := 1.0
		for _, v := range values {
			result *= v
		}
		return result

	case ModeSum:
		result := 0.0
		for _, v := range values {
			result += v
		}
		return result

	case ModeMax:
		result := values[0]
		for _, v := range values[1:] {
			result = math.Max(result, v)
		}
		return result

	case ModeMin:
		result := values[0]
		for _, v := range values[1:] {
			result = math.Min(result, v)
		}
		return result

	case ModeAvg:
		sum := 0.0
		for _, v := range values {
			sum += v
		}
		return sum / float64(len(values))

	case ModeFirst:
		return values[0]

	case ModeWeighted:
		sum := 0.0
		for i, v := range values {
			sum += v * weights[i]
		}
		return sum
	case ModeWeightedAvg:
		// Scale by the largest weight remaining after null handling.
		maxWeight := 0.0
		for _, w := range weights {
			maxWeight = max(maxWeight, w)
		}
		sum, weightSum := 0.0, 0.0
		for i, v := range values {
			w := weights[i]
			if w == 0 {
				continue
			}
			nw := w / maxWeight
			sum += v * nw
			weightSum += nw
		}
		return sum / weightSum

	default:
		// This should never happen since the constructor validates modes,
		// but return 0 as a safe fallback.
		return 0
	}
}

// =============================================================================
// Registration
// =============================================================================

func init() {
	types.MustRegisterFunction(NumCombineFuncName, types.FunctionDefinition{Factory: NewNumCombineExprFromParams})
}
