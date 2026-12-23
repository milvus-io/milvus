package fact_extraction

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/facts"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/input_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/factory"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Combines only exact summaries about the same reference and full Type. Boolean literals acquire that domain from a nonconstant child; unsupported or mixed-operand children prevent an exact parent summary.
func (e *ScalarExtractor) extractLogical(node *expressions.LogicalExpression) AnalysisResult {
	// Collect child summaries and literal truths before choosing a common operand domain.
	count := node.ChildCount()
	summaries := make([]*facts.PredicateSummary, count)
	truths := make([]semantics.TruthValue, count)
	var operand *expressions.ReferenceExpression
	unsupported := false
	for i := 0; i < count; i++ {
		child := node.ChildAt(i)
		// A known Boolean literal needs no extraction; its set is assigned after domain selection.
		if literal, ok := child.(*expressions.LiteralExpression); ok && !literal.Value().IsNull() {
			if literal.Value().Bool() {
				truths[i] = semantics.True
			}
			continue
		}
		// Recursively analyze non-literals in the same operand universe.
		result := e.Extract(child)
		summary, present := result.Summary().Get()
		if !present {
			unsupported = true
			continue
		}
		// Every exact child must constrain the same column identity and full Type.
		summaries[i] = summary
		if operand == nil {
			operand = summary.Operand()
		} else if !operand.Equal(summary.Operand()) {
			unsupported = true
		}
	}
	// Unsupported or mixed-operand groups have no exact single-reference summary.
	if unsupported {
		return NewUnsupportedAnalysisResult(node, "logical group contains unsupported or mixed-operand children")
	}
	// Constants alone do not identify a value universe for a predicate summary.
	if operand == nil {
		return NewUnsupportedAnalysisResult(node, "constant-only group has no operand universe")
	}
	// Lift admitted non-null literals into the common operand universe.
	var combined predicateInputSets
	for i, summary := range summaries {
		var child predicateInputSets
		if summary != nil {
			child = predicateInputSets{summary.TrueSet(), summary.NullSet()}
		} else {
			empty, createErr := factory.NewValueSet(operand.Type(), nil)
			assertions.True(createErr == nil, "admitted domain must support empty outcomes")
			emptyOutcome, createErr := input_value_set.NewInputValueSet(operand.Type(), empty, false)
			assertions.True(createErr == nil, "admitted operand must support empty outcomes")
			child = predicateInputSets{emptyOutcome, emptyOutcome}
			if truths[i] == semantics.True {
				child.trueSet = emptyOutcome.Complement()
			}
		}
		if i == 0 {
			combined = child
			continue
		}
		combined = combined.combine(node.Operator(), child)
	}
	if node.Operator() == expressions.Not {
		combined = combined.negate()
	}
	return NewExactAnalysisResult(facts.NewPredicateSummary(operand, combined.trueSet, combined.nullSet, node))
}
