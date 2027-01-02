package reconstruction

import (
	"math"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/facts"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/internal/function_admission"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/ranges"
	sets "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/sorted_range_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Prefers points and isolated exclusions before expanding intervals. For NaN-inclusive float regions it negates the ordered complement, so native comparisons never accidentally lose or introduce NaN membership.
func (r *ScalarReconstructor) reconstructRanges(summary *facts.PredicateSummary, set *sets.SortedRangeSet) utils.Optional[expressions.Expression] {
	intervals := set.Ranges()
	if !set.IncludesNaN() {
		points, all := rangePoints(intervals)
		if all {
			return r.reconstructDiscrete(summary, points, true)
		}
	}
	complement := set.Complement()
	excluded := complement.(*sets.SortedRangeSet)
	if !excluded.IncludesNaN() {
		points, all := rangePoints(excluded.Ranges())
		if all {
			return r.reconstructDiscrete(summary, points, false)
		}
	}
	if set.IncludesNaN() {
		intervals = excluded.Ranges()
	}
	candidate := r.reconstructOrderedRanges(summary, intervals)
	if set.IncludesNaN() {
		candidate = expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{candidate})
	}
	return utils.Some(candidate)
}

// Recognizes stored point intervals without enumerating domains. Empty lists are left to the empty/universal handling in Reconstruct.
func rangePoints(intervals []*ranges.Range) ([]*semantics.Value, bool) {
	points := make([]*semantics.Value, 0, len(intervals))
	for _, interval := range intervals {
		value, present := rangePoint(interval)
		if !present {
			return nil, false
		}
		points = append(points, value)
	}
	return points, len(points) != 0
}

// Compares a closed endpoint's canonical point range with the input. This also recognizes extrema whose inclusive bound normalized to unbounded.
func rangePoint(interval *ranges.Range) (*semantics.Value, bool) {
	endpoint := interval.Lower()
	if !endpoint.IsInclusive() {
		endpoint = interval.Upper()
	}
	value, bounded := endpoint.Value().Get()
	if !bounded || !endpoint.IsInclusive() {
		return nil, false
	}
	point, err := ranges.NewRange(interval.Type(), endpoint, endpoint)
	assertions.True(err == nil, "constructed intervals must admit endpoint comparisons")
	singleton, present := point.Get()
	if !present {
		return nil, false
	}
	low, err := ranges.CompareLowerEndpoints(interval.Lower(), singleton.Lower())
	assertions.True(err == nil, "constructed intervals must admit endpoint comparisons")
	high, err := ranges.CompareUpperEndpoints(interval.Upper(), singleton.Upper())
	assertions.True(err == nil, "constructed intervals must admit endpoint comparisons")
	return value, low == 0 && high == 0
}

func (r *ScalarReconstructor) reconstructOrderedRanges(summary *facts.PredicateSummary, intervals []*ranges.Range) expressions.Expression {
	terms := make([]expressions.Expression, 0, len(intervals))
	for _, interval := range intervals {
		point, isPoint := rangePoint(interval)
		if isPoint {
			comparison := r.rangeComparison(summary, fu.Equal, point)
			terms = append(terms, comparison)
			continue
		}
		var bounds []expressions.Expression
		if value, present := interval.Lower().Value().Get(); present {
			op := fu.GreaterThan
			if interval.Lower().IsInclusive() {
				op = fu.GreaterThanOrEqual
			}
			comparison := r.rangeComparison(summary, op, value)
			bounds = append(bounds, comparison)
		}
		if value, present := interval.Upper().Value().Get(); present {
			op := fu.LessThan
			if interval.Upper().IsInclusive() {
				op = fu.LessThanOrEqual
			}
			comparison := r.rangeComparison(summary, op, value)
			bounds = append(bounds, comparison)
		}
		if len(bounds) == 0 {
			// A fully unbounded float interval covers every ordered value, excluding
			// NaN. x >= -Inf preserves that distinction and still propagates null.
			typ := interval.Type()
			_, floating := typ.FloatWidth()
			assertions.True(floating || typ.IsJSONNumeric(), "only a float region can be unbounded and non-universal")
			if typ.IsJSONNumeric() {
				typ = semantics.Float64Type
			}
			minimum := semantics.NewFloat(typ, math.Inf(-1))
			comparison := r.rangeComparison(summary, fu.GreaterThanOrEqual, minimum)
			bounds = append(bounds, comparison)
		}
		term := combineExpressions(expressions.And, bounds)
		terms = append(terms, term)
	}
	return combineExpressions(expressions.Or, terms)
}

func (r *ScalarReconstructor) rangeComparison(summary *facts.PredicateSummary, operator fu.OperatorType, value *semantics.Value) expressions.Expression {
	literal := reconstructLiteral(value)
	return function_admission.ResolveComparison(r.context, operator, summary.Operand(), literal)
}

// Avoids introducing a unary AND/OR around one term.
func combineExpressions(operator expressions.LogicalOperator, terms []expressions.Expression) expressions.Expression {
	if len(terms) == 1 {
		return terms[0]
	}
	return expressions.NewLogicalExpression(operator, terms)
}

// Builds a literal under the constructor's asserted encoding preconditions.
func reconstructLiteral(value *semantics.Value) *expressions.LiteralExpression {
	return expressions.NewLiteralExpression(value)
}
