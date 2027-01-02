package reconstruction

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

// Reports structural counts and a logical operation estimate, not native execution cost or encoded bytes. Shared subtrees are counted at each occurrence rather than once by identity.
type ExpressionSize struct {
	// Counts primitive operations assuming linear membership evaluation and no short circuiting.
	EstimatedOperations int
	// Counts all expression node occurrences, including the root.
	NodeCount int
	// Counts literal nodes, including those outside IN lists.
	LiteralOccurrences int
	// Counts IN candidate positions, excluding the target operand.
	InPredicateEntries int
}

// Measures children recursively before adding this node's contribution. Shared
// children count once per occurrence; measurement never evaluates expressions.
func MeasureExpression(expression expressions.Expression) ExpressionSize {
	assertions.True(expression != nil, "expected a constructed expression")
	var result ExpressionSize
	for i := 0; i < expression.ChildCount(); i++ {
		child := MeasureExpression(expression.ChildAt(i))
		result.EstimatedOperations += child.EstimatedOperations
		result.NodeCount += child.NodeCount
		result.LiteralOccurrences += child.LiteralOccurrences
		result.InPredicateEntries += child.InPredicateEntries
	}
	result.EstimatedOperations += EstimateNodeOperations(expression)
	result.NodeCount++
	switch typed := expression.(type) {
	case *expressions.LiteralExpression:
		result.LiteralOccurrences++
	case *expressions.SpecialFormExpression:
		if typed.Form() == expressions.In {
			result.InPredicateEntries += typed.ChildCount() - 1
		}
	}
	return result
}

// Estimates this node only; callers account for children separately. Literals and
// references are free, calls/opaque nodes cost one, AND/OR cost one per binary
// combination, and IN costs N equalities plus N-1 ORs. This intentionally does
// not model native hash/index lookups, selectivity, or short-circuit execution.
func EstimateNodeOperations(node expressions.Expression) int {
	switch typed := node.(type) {
	case *expressions.LiteralExpression, *expressions.ReferenceExpression:
		return 0
	case *expressions.MatchExpression, *expressions.ElementFilterExpression:
		// Count the wrapper once; array cardinality is unavailable to this structural estimate.
		return 1
	case *expressions.LogicalExpression:
		if typed.Operator() == expressions.Not {
			return 1
		}
		return typed.ChildCount() - 1
	case *expressions.SpecialFormExpression:
		if typed.Form() == expressions.In {
			return max(0, 2*(typed.ChildCount()-1)-1)
		}
	}
	return 1
}

// LessThan provides a stable preference shared by reconstruction and acceptance.
// Ties prefer fewer literal occurrences, then fewer total nodes.
func (s ExpressionSize) LessThan(other ExpressionSize) bool {
	if s.EstimatedOperations != other.EstimatedOperations {
		return s.EstimatedOperations < other.EstimatedOperations
	}
	if s.LiteralOccurrences != other.LiteralOccurrences {
		return s.LiteralOccurrences < other.LiteralOccurrences
	}
	return s.NodeCount < other.NodeCount
}
