package reconstruction

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/facts"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/internal/function_admission"
	finite "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/equatable_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Preserves stored entry order and shares immutable Values. Callers supply a nonempty list and have already checked null/result-Type policy.
func (r *ScalarReconstructor) reconstructDiscrete(summary *facts.PredicateSummary, entries []*semantics.Value, isInclusion bool) utils.Optional[expressions.Expression] {
	absent := utils.Optional[expressions.Expression]{}
	for _, entry := range entries {
		if _, floating := entry.Type().FloatWidth(); floating && math.IsNaN(entry.Float()) {
			return absent
		}
	}
	if len(entries) == 1 {
		literal := reconstructLiteral(entries[0])
		operator := fu.Equal
		boolean := summary.Operand().Type().Kind() == schemapb.DataType_Bool
		if !isInclusion && !boolean {
			operator = fu.NotEqual
		}
		call := function_admission.ResolveComparison(r.context, operator, summary.Operand(), literal)
		if !isInclusion && boolean {
			not := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{call})
			return utils.Some[expressions.Expression](not)
		}
		return utils.Some[expressions.Expression](call)
	}

	// Assert the target equality contract; IN stores no context or comparison handle.
	if assertions.Enabled {
		var previous *semantics.Type
		for _, entry := range entries {
			if previous == nil || !previous.Equal(entry.Type()) {
				function_admission.ResolveComparisonHandle(r.context, fu.Equal, summary.Operand().Type(), entry.Type())
				previous = entry.Type()
			}
		}
	}
	arguments := make([]expressions.Expression, len(entries)+1)
	arguments[0] = summary.Operand()
	for i, entry := range entries {
		literal := reconstructLiteral(entry)
		arguments[i+1] = literal
	}
	in := expressions.NewSpecialFormExpression(expressions.In, arguments)
	if isInclusion {
		return utils.Some[expressions.Expression](in)
	}
	not := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{in})
	return utils.Some[expressions.Expression](not)
}

// Finite storage does not force membership syntax. In discrete ordered domains,
// compare the membership candidate with normalized adjacent ranges. Keep the
// raw discrete builder separate so range-point reconstruction cannot recurse.
func (r *ScalarReconstructor) reconstructFinite(summary *facts.PredicateSummary, set *finite.EquatableValueSet) utils.Optional[expressions.Expression] {
	entries := set.Values()
	discrete := r.reconstructDiscrete(summary, entries, set.IsInclusion())
	candidate, present := discrete.Get()
	if !present || len(entries) < 2 {
		return discrete
	}
	if _, integer := set.Type().IntegerWidth(); !integer && set.Type().Kind() != schemapb.DataType_Timestamptz {
		return discrete
	}
	ordered, err := set.ToSortedRangeSet()
	// Never send an empty/universal set to interval reconstruction; the
	// top-level constant/NULL policy governs those cases.
	if err != nil || ordered.IsEmpty() || ordered.IsUniversal() {
		return discrete
	}
	alternative, present := r.reconstructRanges(summary, ordered).Get()
	if present && MeasureExpression(alternative).LessThan(MeasureExpression(candidate)) {
		return utils.Some(alternative)
	}
	return discrete
}
