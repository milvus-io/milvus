package scoped_contextual_rewriter

import (
	"slices"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/fact_extraction"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/facts"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Identifies ordered child edges in one source snapshot; the empty path denotes its root.
type occurrencePath []int

// pathBufferCapacity bounds the shared depth-first traversal buffer; deeper
// trees grow it amortized without reallocating per edge.
const pathBufferCapacity = 8

// Includes equality, identifying either the frozen guard or one of its protected ancestors.
func (p occurrencePath) isPrefixOf(other occurrencePath) bool {
	return len(p) <= len(other) && slices.Equal(p, other[:len(p)])
}

// Resolves original edges, retaining malformed paths as checked replacement failures.
func (p occurrencePath) resolve(source expressions.Expression) (expressions.Expression, error) {
	assertions.True(source != nil, "expected a source expression")
	for _, index := range p {
		if index < 0 || index >= source.ChildCount() {
			return nil, invalidAttempt("invalid occurrence path")
		}
		source = source.ChildAt(index)
	}
	return source, nil
}

// Associates a whole conjunct with its owned occurrence path.
type conjunctOccurrence struct {
	// Ordered edges through AND ancestors.
	path occurrencePath
	// Shared immutable complete conjunct.
	expression expressions.Expression
}

// Associates an exact single-reference summary with a retained conjunct.
type guardCandidate struct {
	conjunctOccurrence
	// Exact meaning of the entire conjunct.
	summary *facts.PredicateSummary
}

// Enumerates AND leaves in source order, keeping OR and NOT subtrees intact.
func enumerateConjuncts(source expressions.Expression) []conjunctOccurrence {
	assertions.True(source != nil, "expected a source expression")
	result := make([]conjunctOccurrence, 0, countConjuncts(source))
	buffer := make(occurrencePath, 0, pathBufferCapacity)
	var visit func(expressions.Expression, occurrencePath)
	visit = func(node expressions.Expression, path occurrencePath) {
		if group, ok := node.(*expressions.LogicalExpression); ok && group.Operator() == expressions.And {
			for i := 0; i < group.ChildCount(); i++ {
				visit(group.ChildAt(i), append(path, i))
			}
		} else {
			// Clone the shared buffer because the path outlives this descent.
			result = append(result, conjunctOccurrence{slices.Clone(path), node})
		}
	}
	visit(source, buffer)
	return result
}

// countConjuncts returns the number of AND leaves without allocating.
func countConjuncts(source expressions.Expression) int {
	if group, ok := source.(*expressions.LogicalExpression); ok && group.Operator() == expressions.And {
		total := 0
		for i := 0; i < group.ChildCount(); i++ {
			total += countConjuncts(group.ChildAt(i))
		}
		return total
	}
	return 1
}

// Searches exposed references by full semantic identity; opaque subtrees remain hidden.
func containsOperand(source expressions.Expression, operand *expressions.ReferenceExpression) bool {
	if ref, ok := source.(*expressions.ReferenceExpression); ok {
		return ref.Equal(operand)
	}
	for i := 0; i < source.ChildCount(); i++ {
		if containsOperand(source.ChildAt(i), operand) {
			return true
		}
	}
	return false
}

// Retains exact guards with another same-reference potential target, without installing assumptions.
func selectGuards(extractor *fact_extraction.ScalarExtractor, source *expressions.LogicalExpression) []guardCandidate {
	assertions.True(extractor != nil && source != nil, "expected guard selection inputs")
	if source.Operator() != expressions.And {
		return nil
	}
	conjuncts := enumerateConjuncts(source)
	var result []guardCandidate
	for _, conjunct := range conjuncts {
		analysis := extractor.Extract(conjunct.expression)
		summary, exact := analysis.Summary().Get()
		if !exact {
			continue
		}
		for _, target := range conjuncts {
			if !slices.Equal(target.path, conjunct.path) && containsOperand(target.expression, summary.Operand()) {
				result = append(result, guardCandidate{conjunct, summary})
				break
			}
		}
	}
	return result
}

// Preserves the replacement-error category for invalid snapshot associations.
func invalidAttempt(message string) error {
	return rewriter.NewInvalidReplacementError(merr.WrapErrServiceInternalMsg("scoped rewrite: %s", message))
}
