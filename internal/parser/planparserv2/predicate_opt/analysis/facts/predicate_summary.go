// Package facts provides immutable predicate summaries shared by extraction,
// scoped reasoning and expression reconstruction.
package facts

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/input_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Stores exact True and NULL input regions for one operand, sharing immutable inputs.
// Construction checks representation; semantic exactness remains the producer’s obligation.
type PredicateSummary struct {
	// Identifies the referenced input whose values the summary constrains.
	operand *expressions.ReferenceExpression
	// Contains all operand inputs producing True, including NULL when applicable.
	trueSet *input_value_set.InputValueSet
	// Contains all operand inputs producing NULL, including non-null inputs.
	nullSet *input_value_set.InputValueSet
	// Preserves the source predicate's Boolean type, including its declared nullability.
	resultType *semantics.Type
	// Retains the original predicate expression described by this summary.
	source expressions.Expression
}

// Shares disjoint outcome regions matching the full operand Type and retains the source Boolean Type.
// Asserts compatible inputs; a non-nullable result requires an empty NULL region.
func NewPredicateSummary(operand *expressions.ReferenceExpression, trueSet, nullSet *input_value_set.InputValueSet, source expressions.Expression) *PredicateSummary {
	assertions.True(operand != nil, "expected a constructed operand")
	assertions.True(source != nil && trueSet != nil && nullSet != nil, "expected constructed source and outcome regions")
	resultType := source.Type()
	if assertions.Enabled {
		assertions.True(resultType.Kind() == schemapb.DataType_Bool, "predicate summary source must have Boolean type")
		assertions.True(operand.Type().Equal(trueSet.Type()) && operand.Type().Equal(nullSet.Type()), "outcome sets must match the full operand Type")
		assertions.True(trueSet.IsDisjointFrom(nullSet), "True and NULL outcome regions must be disjoint")
		assertions.True(resultType.Nullable() || nullSet.IsEmpty(), "non-nullable result requires an empty NULL region")
	}
	return &PredicateSummary{operand: operand, trueSet: trueSet, nullSet: nullSet, resultType: resultType, source: source}
}

// Returns the shared reference whose full domain the sets describe.
func (s *PredicateSummary) Operand() *expressions.ReferenceExpression {
	s.assertConstructed()
	return s.operand
}

// Returns the exact inputs for which the predicate is True.
func (s *PredicateSummary) TrueSet() *input_value_set.InputValueSet {
	s.assertConstructed()
	return s.trueSet
}

// Returns the exact inputs for which the predicate is NULL.
func (s *PredicateSummary) NullSet() *input_value_set.InputValueSet {
	s.assertConstructed()
	return s.nullSet
}

// Derives the result at NULL input, absent for a non-nullable operand.
// Use NullSet for NULL results on non-null inputs.
func (s *PredicateSummary) NullTruth() utils.Optional[semantics.TruthValue] {
	s.assertConstructed()
	if !s.operand.Type().Nullable() {
		return utils.Optional[semantics.TruthValue]{}
	}
	if s.trueSet.IncludesNull() {
		return utils.Some(semantics.True)
	}
	if s.nullSet.IncludesNull() {
		return utils.Some(semantics.Null)
	}
	return utils.Some(semantics.False)
}

// Returns the original Boolean result Type, preserving conservative nullability.
func (s *PredicateSummary) Type() *semantics.Type { s.assertConstructed(); return s.resultType }

// Returns the original predicate described by the summary.
func (s *PredicateSummary) Source() expressions.Expression { s.assertConstructed(); return s.source }

func (s *PredicateSummary) assertConstructed() {
	assertions.True(s != nil && s.operand != nil, "expected a constructed predicate summary")
}
