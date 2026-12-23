package reconstruction

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	extraction "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/fact_extraction"
	finite "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/equatable_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
)

// Compare extracted truth/NULL sets exactly, as well as interpreting every Int8
// value. Inclusion/exclusion, gaps and extrema must survive the choice of form.
func TestCompactIntegerReconstruction(t *testing.T) {
	for _, tc := range []struct {
		name     string
		numbers  []int64
		literals int
	}{
		{"adjacent", []int64{1, 2, 3}, 2},
		{"pair", []int64{1, 2}, 2},
		{"sparse", []int64{1, 10, 100}, 3},
		{"two_blocks", []int64{1, 2, 3, 5, 6, 7}, 4},
		{"minimum", []int64{-128, -127, -126}, 1},
		{"maximum", []int64{125, 126, 127}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, nullable := range []bool{false, true} {
				typ := semantics.Int8Type.WithNullability(nullable)
				var values []*semantics.Value
				for _, number := range tc.numbers {
					values = append(values, semantics.NewInteger(semantics.Int8Type, number))
				}
				included, err := finite.NewEquatableValueSet(semantics.Int8Type, values)
				require.NoError(t, err)
				for _, exclusion := range []bool{false, true} {
					set := included
					if exclusion {
						set = included.Complement().(*finite.EquatableValueSet)
					}
					calls := 0
					ctx := contextFor(semantics.Int8Type, []fu.OperatorType{fu.Equal, fu.NotEqual, fu.LessThan, fu.LessThanOrEqual, fu.GreaterThan, fu.GreaterThanOrEqual}, &calls)
					s := summary(t, typ, semantics.BoolType.WithNullability(nullable), set, semantics.Null)
					r := NewScalarReconstructor(ctx)
					result, ok := r.Reconstruct(s, CanonicalBehavior).Get()
					require.True(t, ok)
					require.Zero(t, calls)
					size := MeasureExpression(result)
					expectedLiterals := tc.literals
					if exclusion && tc.name == "two_blocks" {
						expectedLiterals = 3
					} // Two tails and the isolated gap at 4.
					require.Equal(t, expectedLiterals, size.LiteralOccurrences)
					original, ok := r.reconstructDiscrete(s, values, !exclusion).Get()
					require.True(t, ok)
					require.False(t, MeasureExpression(original).LessThan(size))
					if tc.name == "adjacent" && !exclusion {
						require.Equal(t, 3, size.EstimatedOperations)
						require.Equal(t, 5, MeasureExpression(original).EstimatedOperations)
						require.Greater(t, size.NodeCount, MeasureExpression(original).NodeCount)
					}
					extracted, ok := extraction.NewScalarExtractor(ctx).Extract(result).Summary().Get()
					require.True(t, ok)
					require.True(t, s.TrueSet().EqualsTo(extracted.TrueSet()))
					require.True(t, s.NullSet().EqualsTo(extracted.NullSet()))
					again, ok := r.Reconstruct(extracted, CanonicalBehavior).Get()
					require.True(t, ok)
					require.True(t, result.Equal(again), "reconstruction must be stable")
					for n := int64(-128); n <= 127; n++ {
						value := semantics.NewInteger(typ, n)
						actual, err := interpreter.NewExpressionInterpreterWithFunctionContext(ctx).Evaluate(result, binding{value})
						require.NoError(t, err)
						require.Equal(t, set.Contains(value.WithNullability(false)), actual.Bool(), "at %d", n)
					}
					if nullable {
						actual, err := interpreter.NewExpressionInterpreterWithFunctionContext(ctx).Evaluate(result, binding{semantics.NewNull(typ)})
						require.NoError(t, err)
						require.True(t, actual.IsNull())
					}
				}
			}
		})
	}
}

func TestCompactIntegerExtrema(t *testing.T) {
	calls := 0
	ctx := contextFor(semantics.Int64Type, []fu.OperatorType{fu.Equal, fu.NotEqual, fu.LessThan, fu.LessThanOrEqual, fu.GreaterThan, fu.GreaterThanOrEqual}, &calls)
	for _, numbers := range [][]int64{{math.MinInt64, math.MinInt64 + 1, math.MinInt64 + 2}, {math.MaxInt64 - 2, math.MaxInt64 - 1, math.MaxInt64}, {math.MinInt64, 0, math.MaxInt64}} {
		var values []*semantics.Value
		for _, n := range numbers {
			values = append(values, semantics.NewInteger(semantics.Int64Type, n))
		}
		set, err := finite.NewEquatableValueSet(semantics.Int64Type, values)
		require.NoError(t, err)
		s := summary(t, semantics.Int64Type, semantics.BoolType, set, semantics.Null)
		result, ok := NewScalarReconstructor(ctx).Reconstruct(s, CanonicalBehavior).Get()
		require.True(t, ok)
		expectedLiterals := 1
		if numbers[1] == 0 {
			expectedLiterals = 3
		}
		require.Equal(t, expectedLiterals, MeasureExpression(result).LiteralOccurrences)
		extracted, ok := extraction.NewScalarExtractor(ctx).Extract(result).Summary().Get()
		require.True(t, ok)
		require.True(t, s.TrueSet().EqualsTo(extracted.TrueSet()))
	}
}

// Timestamps use consecutive microsecond ticks. Floats must not acquire the
// integer adjacency rule: 1.5 remains outside IN [1,2,3].
func TestCompactReconstructionDomainBoundary(t *testing.T) {
	for _, typ := range []*semantics.Type{semantics.TimestamptzType, semantics.Float32Type, semantics.Float64Type} {
		t.Run(typ.String(), func(t *testing.T) {
			calls := 0
			ctx := contextFor(typ, []fu.OperatorType{fu.Equal, fu.NotEqual, fu.LessThan, fu.LessThanOrEqual, fu.GreaterThan, fu.GreaterThanOrEqual}, &calls)
			var values []*semantics.Value
			for n := int64(1); n <= 3; n++ {
				if typ.Equal(semantics.TimestamptzType) {
					values = append(values, semantics.NewTimestamptz(typ, n))
				} else {
					values = append(values, semantics.NewFloat(typ, float64(n)))
				}
			}
			set, err := finite.NewEquatableValueSet(typ, values)
			require.NoError(t, err)
			s := summary(t, typ, semantics.BoolType, set, semantics.Null)
			result, ok := NewScalarReconstructor(ctx).Reconstruct(s, CanonicalBehavior).Get()
			require.True(t, ok)
			expected := 3
			if typ.Equal(semantics.TimestamptzType) {
				expected = 2
			}
			require.Equal(t, expected, MeasureExpression(result).LiteralOccurrences)
			extracted, ok := extraction.NewScalarExtractor(ctx).Extract(result).Summary().Get()
			require.True(t, ok)
			require.True(t, s.TrueSet().EqualsTo(extracted.TrueSet()))
			if _, floating := typ.FloatWidth(); floating {
				actual, err := interpreter.NewExpressionInterpreterWithFunctionContext(ctx).Evaluate(result, binding{semantics.NewFloat(typ, 1.5)})
				require.NoError(t, err)
				require.False(t, actual.Bool())
			}
		})
	}
}

func TestCompactReconstructionFullNullableDomain(t *testing.T) {
	calls := 0
	ctx := contextFor(semantics.Int8Type, []fu.OperatorType{fu.Equal, fu.NotEqual, fu.LessThan, fu.LessThanOrEqual, fu.GreaterThan, fu.GreaterThanOrEqual}, &calls)
	var values []*semantics.Value
	for n := int64(-128); n <= 127; n++ {
		values = append(values, semantics.NewInteger(semantics.Int8Type, n))
	}
	set, err := finite.NewEquatableValueSet(semantics.Int8Type, values)
	require.NoError(t, err)
	s := summary(t, semantics.Int8Type.WithNullability(true), semantics.BoolTypeNullable, set, semantics.Null)
	_, ok := NewScalarReconstructor(ctx).Reconstruct(s, CanonicalBehavior).Get()
	// TRUE would discard the NULL result, so the existing constant policy declines.
	require.False(t, ok)
}
