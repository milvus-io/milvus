package fact_extraction

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/input_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

// Holds exact disjoint outcomes over a shared operand universe.
type predicateInputSets struct {
	// Inputs producing True.
	trueSet *input_value_set.InputValueSet
	// Inputs producing NULL, including possible non-null inputs.
	nullSet *input_value_set.InputValueSet
}

// Excludes both True and NULL inputs from the full universe.
func (p predicateInputSets) falseInputs() *input_value_set.InputValueSet {
	return p.trueSet.Union(p.nullSet).Complement()
}

// Exchanges True and False while retaining NULL.
func (p predicateInputSets) negate() predicateInputSets {
	return predicateInputSets{p.falseInputs(), p.nullSet}
}

// Applies three-valued AND/OR without losing NULL results on non-null inputs.
func (p predicateInputSets) combine(operator expressions.LogicalOperator, q predicateInputSets) predicateInputSets {
	var trueSet, pNeutral, qNeutral *input_value_set.InputValueSet
	switch operator {
	case expressions.And:
		trueSet = p.trueSet.Intersect(q.trueSet)
		pNeutral, qNeutral = p.trueSet, q.trueSet
	case expressions.Or:
		trueSet = p.trueSet.Union(q.trueSet)
		pNeutral, qNeutral = p.falseInputs(), q.falseInputs()
	default:
		assertions.True(false, "expected AND or OR composition")
	}
	nullSet := p.nullSet.Intersect(qNeutral.Union(q.nullSet)).Union(q.nullSet.Intersect(pNeutral))
	return predicateInputSets{trueSet, nullSet}
}
