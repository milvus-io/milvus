package reconstruction

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	extraction "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/fact_extraction"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/facts"
	inputs "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/input_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set"
	finite "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/equatable_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/ranges"
	sorted "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/sorted_range_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

type binding struct{ value *semantics.Value }

func (b binding) Lookup(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	return utils.Some(b.value), nil
}

func literal(t *testing.T, v *semantics.Value) *expressions.LiteralExpression {
	t.Helper()
	e := expressions.NewLiteralExpression(v)
	return e
}

func reference(typ *semantics.Type) *expressions.ReferenceExpression {
	return expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: typ.Kind(), Nullable: typ.Nullable()}, typ, "x")
}

func summary(t *testing.T, typ, resultType *semantics.Type, set value_set.ValueSet, nullTruth semantics.TruthValue) *facts.PredicateSummary {
	t.Helper()
	empty := set.Difference(set)
	ts, err := inputs.NewInputValueSet(typ, set, typ.Nullable() && nullTruth == semantics.True)
	require.NoError(t, err)
	ns, err := inputs.NewInputValueSet(typ, empty, typ.Nullable() && nullTruth == semantics.Null)
	require.NoError(t, err)
	return facts.NewPredicateSummary(reference(typ), ts, ns, literal(t, semantics.NewBool(resultType, true)))
}

func contextFor(typ *semantics.Type, ops []fu.OperatorType, calls *int) *fc.FunctionContext {
	var ds []declarations.FunctionDeclaration
	var registrations []fc.ImplementationRegistration
	for i, op := range ops {
		m := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{typ, typ}, semantics.BoolType), "comparison", utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(op), []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull})
		d := functions.DeclarationFromMetadata(fu.NewFunctionName("reconstruction", fmt.Sprint(i)), m)
		ds = append(ds, d)
		registrations = append(registrations, fc.ImplementationRegistration{Name: d.Name, Signature: d.Signature, Implementation: func(args []*semantics.Value) (*semantics.Value, error) {
			*calls++
			a, b := args[0], args[1]
			less, equal, nan := false, false, false
			if _, ok := typ.FloatWidth(); ok {
				less, equal = a.Float() < b.Float(), a.Float() == b.Float()
				nan = math.IsNaN(a.Float()) || math.IsNaN(b.Float())
			} else if _, ok := typ.IntegerWidth(); ok {
				less, equal = a.Integer() < b.Integer(), a.Integer() == b.Integer()
			} else if typ.Equal(semantics.TimestamptzType) {
				less, equal = a.UnixMicros() < b.UnixMicros(), a.UnixMicros() == b.UnixMicros()
			} else if typ.Equal(semantics.BoolType) {
				equal = a.Bool() == b.Bool()
			} else {
				c := strings.Compare(a.VarChar(), b.VarChar())
				less, equal = c < 0, c == 0
			}
			result := false
			switch op {
			case fu.Equal:
				result = equal
			case fu.NotEqual:
				result = !equal
			case fu.LessThan:
				result = less
			case fu.LessThanOrEqual:
				result = less || equal
			case fu.GreaterThan:
				result = !nan && !less && !equal
			case fu.GreaterThanOrEqual:
				result = !nan && !less
			}
			return semantics.NewBool(semantics.BoolType, result), nil
		}})
	}
	return fc.NewFunctionContext(fc.NewFunctionCatalog(ds), registrations)
}

// Checks evaluation against exact set membership, re-extraction, NULL preservation and zero reconstruction callbacks.
func TestReconstructionSemantics(t *testing.T) {
	bound := uint64(3)
	for _, typ := range []*semantics.Type{semantics.BoolType, semantics.Int8Type, semantics.Int64Type, semantics.Float32Type, semantics.Float64Type, semantics.NewVarCharType(&bound, false)} {
		t.Run(typ.String(), func(t *testing.T) {
			var values []*semantics.Value
			if typ.Equal(semantics.BoolType) {
				values = []*semantics.Value{semantics.NewBool(typ, false), semantics.NewBool(typ, true)}
			} else if _, ok := typ.IntegerWidth(); ok {
				for _, n := range []int64{-2, -1, 0, 1, 2, 3} {
					values = append(values, semantics.NewInteger(typ, n))
				}
			} else if _, ok := typ.FloatWidth(); ok {
				for _, n := range []float64{math.Inf(-1), -1, math.Copysign(0, -1), 1, math.Inf(1), math.NaN()} {
					values = append(values, semantics.NewFloat(typ, n))
				}
			} else {
				for _, v := range []string{"", "a", "b", "c", "d"} {
					values = append(values, semantics.NewVarChar(typ, v))
				}
			}
			ops := []fu.OperatorType{fu.Equal, fu.NotEqual, fu.LessThan, fu.LessThanOrEqual, fu.GreaterThan, fu.GreaterThanOrEqual}
			calls := 0
			ctx := contextFor(typ, ops, &calls)
			one, err := finite.NewEquatableValueSet(typ, values[:1])
			require.NoError(t, err)
			many, err := finite.NewEquatableValueSet(typ, values[:2])
			require.NoError(t, err)
			regions := []value_set.ValueSet{one, one.Complement(), many, many.Complement()}
			if !typ.Equal(semantics.BoolType) {
				points, err := many.ToSortedRangeSet()
				require.NoError(t, err)
				regions = append(regions, points, points.Complement())
				lo, err := ranges.NewRangeEndpoint(values[1], true)
				require.NoError(t, err)
				hi, err := ranges.NewRangeEndpoint(values[3], false)
				require.NoError(t, err)
				interval, err := ranges.NewRange(typ, lo, hi)
				require.NoError(t, err)
				r, present := interval.Get()
				require.True(t, present)
				ordered, err := sorted.NewSortedRangeSet(typ, []*ranges.Range{r}, false)
				require.NoError(t, err)
				regions = append(regions, ordered, ordered.Complement())
				if _, ok := typ.FloatWidth(); ok {
					all, err := ranges.NewRange(typ, ranges.RangeEndpoint{}, ranges.RangeEndpoint{})
					require.NoError(t, err)
					whole, _ := all.Get()
					ordered, err := sorted.NewSortedRangeSet(typ, []*ranges.Range{whole}, false)
					require.NoError(t, err)
					regions = append(regions, ordered, ordered.Complement())
				}
			}
			for _, nullable := range []bool{false, true} {
				for _, set := range regions {
					s := summary(t, typ.WithNullability(nullable), semantics.BoolType.WithNullability(nullable), set, semantics.Null)
					before := calls
					candidate := NewScalarReconstructor(ctx).Reconstruct(s, CanonicalBehavior)
					require.Equal(t, before, calls)
					expr, present := candidate.Get()
					if nullable && (set.IsEmpty() || set.IsUniversal()) {
						require.False(t, present)
						continue
					}
					require.True(t, present)
					require.True(t, expr.Type().Equal(s.Type()))
					samples := append([]*semantics.Value(nil), values...)
					if nullable {
						samples = append(samples, semantics.NewNull(s.Operand().Type()))
					}
					for _, v := range samples {
						actual, err := interpreter.NewExpressionInterpreterWithFunctionContext(ctx).Evaluate(expr, binding{v.WithNullability(nullable)})
						require.NoError(t, err)
						if v.IsNull() {
							require.True(t, actual.IsNull())
						} else {
							require.False(t, actual.IsNull())
							require.Equal(t, set.Contains(v), actual.Bool(), "%v at %v", expr, v)
						}
					}
					if _, constant := expr.(*expressions.LiteralExpression); !constant {
						result := extraction.NewScalarExtractor(ctx).Extract(expr)
						require.Equal(t, extraction.Exact, result.Status())
						roundtrip, _ := result.Summary().Get()
						require.True(t, s.TrueSet().EqualsTo(roundtrip.TrueSet()))
						require.True(t, s.NullSet().EqualsTo(roundtrip.NullSet()))
					}
				}
			}
		})
	}
}

// Unsupported semantic forms return absence; lookup and encoding contracts are asserted.
func TestReconstructionBoundaries(t *testing.T) {
	typ := semantics.Int64Type
	calls := 0
	ctx := contextFor(typ, []fu.OperatorType{fu.Equal, fu.NotEqual}, &calls)
	one, err := finite.NewEquatableValueSet(typ, []*semantics.Value{semantics.NewInteger(typ, 1)})
	require.NoError(t, err)
	for _, s := range []*facts.PredicateSummary{summary(t, typ, semantics.BoolTypeNullable, one, semantics.False), summary(t, typ.WithNullability(true), semantics.BoolTypeNullable, one, semantics.True)} {
		candidate := NewScalarReconstructor(ctx).Reconstruct(s, CanonicalBehavior)
		_, present := candidate.Get()
		require.False(t, present)
	}
	empty := one.Difference(one)
	for _, truth := range []bool{false, true} {
		set := empty
		if truth {
			set = empty.Complement()
		}
		nt := semantics.False
		if truth {
			nt = semantics.True
		}
		s := summary(t, typ.WithNullability(true), semantics.BoolTypeNullable, set, nt)
		candidate := NewScalarReconstructor(ctx).Reconstruct(s, CanonicalBehavior)
		e, present := candidate.Get()
		require.True(t, present)
		require.True(t, e.Type().Equal(semantics.BoolTypeNullable))
		require.Equal(t, truth, e.(*expressions.LiteralExpression).Value().Bool())
	}
	source := literal(t, semantics.NewBool(semantics.BoolTypeNullable, true))
	ts, err := inputs.NewInputValueSet(typ, empty, false)
	require.NoError(t, err)
	ns, err := inputs.NewInputValueSet(typ, one, false)
	require.NoError(t, err)
	generalized := facts.NewPredicateSummary(reference(typ), ts, ns, source)
	candidate := NewScalarReconstructor(ctx).Reconstruct(generalized, CanonicalBehavior)
	_, present := candidate.Get()
	require.False(t, present)
	nan, err := finite.NewEquatableValueSet(semantics.Float64Type, []*semantics.Value{semantics.NewFloat(semantics.Float64Type, math.NaN())})
	require.NoError(t, err)
	for _, set := range []value_set.ValueSet{nan, nan.Complement()} {
		candidate := NewScalarReconstructor(ctx).Reconstruct(summary(t, semantics.Float64Type, semantics.BoolType, set, semantics.False), CanonicalBehavior)
		_, present := candidate.Get()
		require.False(t, present)
	}
	many, err := finite.NewEquatableValueSet(typ, []*semantics.Value{semantics.NewInteger(typ, 1), semantics.NewInteger(typ, 3)})
	require.NoError(t, err)
	for _, set := range []value_set.ValueSet{one, many} {
		for _, ops := range [][]fu.OperatorType{nil, {fu.Equal, fu.Equal}} {
			target := contextFor(typ, ops, &calls)
			if assertions.Enabled {
				// Required comparisons must resolve uniquely before reconstruction.
				require.Panics(t, func() {
					NewScalarReconstructor(target).Reconstruct(summary(t, typ, semantics.BoolType, set, semantics.False), CanonicalBehavior)
				})
			}
		}
	}
	text := semantics.NewVarCharType(nil, false)
	invalid, err := finite.NewEquatableValueSet(text, []*semantics.Value{semantics.NewVarChar(text, "\xff")})
	require.NoError(t, err)
	if assertions.Enabled {
		// Reconstruction relies on the literal constructor's encoding assertion.
		require.Panics(t, func() {
			NewScalarReconstructor(ctx).Reconstruct(summary(t, text, semantics.BoolType, invalid, semantics.False), CanonicalBehavior)
		})
	}
	require.Zero(t, calls)
}

// Shared children count per occurrence, including each IN candidate position.
func TestExpressionSize(t *testing.T) {
	x := reference(semantics.Int64Type)
	v := literal(t, semantics.NewInteger(semantics.Int64Type, 1))
	in := expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{x, v, v})
	tree := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{in, in})
	require.Equal(t, ExpressionSize{EstimatedOperations: 7, NodeCount: 9, LiteralOccurrences: 4, InPredicateEntries: 4}, MeasureExpression(tree))
}

func TestFilteringReconstruction(t *testing.T) {
	typ := semantics.Int64Type.WithNullability(true)
	calls := 0
	ctx := contextFor(semantics.Int64Type, []fu.OperatorType{fu.Equal}, &calls)
	one, err := finite.NewEquatableValueSet(typ, []*semantics.Value{semantics.NewInteger(typ, 1)})
	require.NoError(t, err)
	empty := one.Difference(one)
	for _, nullOnValues := range []bool{false, true} {
		ts, err := inputs.NewInputValueSet(typ, empty, false)
		require.NoError(t, err)
		nullValues := empty
		if nullOnValues {
			nullValues = one
		}
		ns, err := inputs.NewInputValueSet(typ, nullValues, true)
		require.NoError(t, err)
		s := facts.NewPredicateSummary(reference(typ), ts, ns, literal(t, semantics.NewBool(semantics.BoolTypeNullable, true)))
		_, present := NewScalarReconstructor(ctx).Reconstruct(s, CanonicalBehavior).Get()
		require.False(t, present)
		result, present := NewScalarReconstructor(ctx).Reconstruct(s, TrueOnlyFiltering).Get()
		require.True(t, present)
		require.True(t, result.Type().Equal(s.Type()))
		require.False(t, result.(*expressions.LiteralExpression).Value().Bool())
	}
	// NULL itself can belong to the TRUE set even when the non-null set is empty.
	s := summary(t, typ, semantics.BoolTypeNullable, empty, semantics.True)
	_, present := NewScalarReconstructor(ctx).Reconstruct(s, TrueOnlyFiltering).Get()
	require.False(t, present)
	require.Zero(t, calls)
}
