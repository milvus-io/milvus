package facts_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	extraction "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/fact_extraction"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/facts"
	inputs "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/input_value_set"
	finite "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/equatable_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func reference(typ *semantics.Type) *expressions.ReferenceExpression {
	return expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: typ.Kind(), Nullable: typ.Nullable()}, typ, "x")
}

func region(t *testing.T, typ *semantics.Type, mask int) *inputs.InputValueSet {
	t.Helper()
	var values []*semantics.Value
	for bit := 0; bit < 2; bit++ {
		if mask&(1<<bit) != 0 {
			values = append(values, semantics.NewBool(semantics.BoolType, bit == 1))
		}
	}
	nonNull, err := finite.NewEquatableValueSet(semantics.BoolType, values)
	require.NoError(t, err)
	result, err := inputs.NewInputValueSet(typ, nonNull, mask&4 != 0)
	require.NoError(t, err)
	return result
}

// Exhausts disjoint outcome regions, including NULL results on non-null inputs and conservative result nullability.
func TestOutcomeRegions(t *testing.T) {
	require.Equal(t, semantics.False, semantics.TruthValue(0))
	for _, nullable := range []bool{false, true} {
		typ := semantics.BoolType.WithNullability(nullable)
		operand := reference(typ)
		limit := 3
		if nullable {
			limit = 7
		}
		for _, resultType := range []*semantics.Type{semantics.BoolType, semantics.BoolTypeNullable} {
			source := expressions.NewLiteralExpression(semantics.NewBool(resultType, true))
			// The source is a carrier fixture: these tests validate representation, not producer exactness.
			for trueMask := 0; trueMask <= limit; trueMask++ {
				for nullMask := 0; nullMask <= limit; nullMask++ {
					trueSet, nullSet := region(t, typ, trueMask), region(t, typ, nullMask)
					if trueMask&nullMask != 0 || (!resultType.Nullable() && nullMask != 0) {
						if assertions.Enabled {
							require.Panics(t, func() { facts.NewPredicateSummary(operand, trueSet, nullSet, source) })
						}
						continue
					}
					summary := facts.NewPredicateSummary(operand, trueSet, nullSet, source)
					require.Same(t, operand, summary.Operand())
					require.Same(t, source, summary.Source())
					require.Same(t, trueSet, summary.TrueSet())
					require.Same(t, nullSet, summary.NullSet())
					require.Same(t, resultType, summary.Type())
					truth, present := summary.NullTruth().Get()
					require.Equal(t, nullable, present)
					if present {
						want := semantics.False
						if trueMask&4 != 0 {
							want = semantics.True
						} else if nullMask&4 != 0 {
							want = semantics.Null
						}
						require.Equal(t, want, truth)
					}
					falseSet := summary.TrueSet().Union(summary.NullSet()).Complement()
					for bit := 0; bit < 2; bit++ {
						require.Equal(t, (trueMask|nullMask)&(1<<bit) == 0, falseSet.NonNullValues().Contains(semantics.NewBool(semantics.BoolType, bit == 1)))
					}
					require.Equal(t, nullable && (trueMask|nullMask)&4 == 0, falseSet.IncludesNull())
				}
			}
		}
	}
}

// Rejects full-Type associations and non-Boolean sources before invoking set algebra.
func TestSummaryAssociations(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("debug assertions disabled")
	}
	operand := reference(semantics.BoolTypeNullable)
	empty := region(t, semantics.BoolTypeNullable, 0)
	nonNull := region(t, semantics.BoolType, 0)
	for _, pair := range [][2]*inputs.InputValueSet{{nonNull, empty}, {empty, nonNull}} {
		require.Panics(t, func() { facts.NewPredicateSummary(operand, pair[0], pair[1], operand) })
	}
	require.Panics(t, func() { facts.NewPredicateSummary(operand, empty, empty, reference(semantics.Int64Type)) })
	require.Panics(t, func() { facts.NewPredicateSummary(nil, empty, empty, operand) })
	require.Panics(t, func() { facts.NewPredicateSummary(operand, nil, empty, operand) })
	require.Panics(t, func() { facts.NewPredicateSummary(operand, empty, nil, operand) })
	require.Panics(t, func() { facts.NewPredicateSummary(operand, empty, empty, nil) })
}

// Exact and unsupported results retain the source Type and expose only the applicable optional payload.
func TestAnalysisResult(t *testing.T) {
	source := reference(semantics.BoolTypeNullable)
	summary := facts.NewPredicateSummary(source, region(t, source.Type(), 2), region(t, source.Type(), 4), source)
	exact := extraction.NewExactAnalysisResult(summary)
	require.Equal(t, extraction.Exact, exact.Status())
	require.Same(t, source, exact.Source())
	require.Same(t, source.Type(), exact.Type())
	got, present := exact.Summary().Get()
	require.True(t, present)
	require.Same(t, summary, got)
	_, present = exact.Reason().Get()
	require.False(t, present)
	unsupported := extraction.NewUnsupportedAnalysisResult(source, "unsupported source form")
	require.Equal(t, extraction.Unsupported, unsupported.Status())
	require.Same(t, source, unsupported.Source())
	require.Same(t, source.Type(), unsupported.Type())
	_, present = unsupported.Summary().Get()
	require.False(t, present)
	reason, present := unsupported.Reason().Get()
	require.True(t, present)
	require.Equal(t, "unsupported source form", reason)
	// Invalid constructor inputs are debug precondition violations.
	if assertions.Enabled {
		for _, tc := range []struct {
			source expressions.Expression
			reason string
		}{{nil, "unsupported"}, {source, ""}, {reference(semantics.Int64Type), "unsupported"}} {
			require.Panics(t, func() { extraction.NewUnsupportedAnalysisResult(tc.source, tc.reason) })
		}
	}
}
