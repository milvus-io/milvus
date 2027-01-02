// Package folding_rewriter adapts the interpreter for explicit test schedules.
// Keep it separate so serving rules do not depend on the interpreter.
package folding_rewriter

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Partially interprets each supplied subtree once, using its Environment as rewrite context.
// A present result prevents default traversal from interpreting descendants a second time.
type FoldingRewriter struct {
	// Shared interpreter owning admission and ordered evaluation.
	evaluator *interpreter.ExpressionInterpreter
	// Whether semantic evaluation failures retain the original whole subtree.
	preserveSemanticFailures bool
}

var _ rewriter.ExpressionRewriter[interpreter.Environment] = (*FoldingRewriter)(nil)

// Selects semantic-failure preservation explicitly; binding, catalog and contract errors always propagate.
func NewFoldingRewriter(evaluator *interpreter.ExpressionInterpreter, preserveSemanticFailures bool) *FoldingRewriter {
	assertions.True(evaluator != nil, "expected an interpreter")
	return &FoldingRewriter{evaluator: evaluator, preserveSemanticFailures: preserveSemanticFailures}
}

// Publishes a known literal or residual, retaining the original when a known Value has no native literal encoding.
func (r *FoldingRewriter) RewriteExpression(node expressions.Expression, context interpreter.Environment, _ *rewriter.ExpressionTreeRewriter[interpreter.Environment]) (utils.Optional[expressions.Expression], error) {
	assertions.True(r != nil && r.evaluator != nil, "expected a constructed folding rule")
	absent := utils.Optional[expressions.Expression]{}
	result, err := r.evaluator.PartialEvaluate(node, context)
	if err != nil {
		if r.preserveSemanticFailures && preservableFailure(err) {
			return utils.Some(node), nil
		}
		return absent, err
	}
	if value, known := result.Known(); known {
		if literal, ok := node.(*expressions.LiteralExpression); ok && literal.Value().Equal(value) {
			return utils.Some(node), nil
		}
		if !expressions.LiteralEncodable(value) {
			return utils.Some(node), nil
		}
		literal := expressions.NewLiteralExpression(value)
		return utils.Some[expressions.Expression](literal), nil
	}
	residual, _ := result.Residual()
	return utils.Some(residual), nil
}

// Inspects all wrapped and joined categories so contract failures override semantic preservation.
func preservableFailure(err error) bool {
	semantic, blocked := false, false
	var visit func(error)
	visit = func(cause error) {
		switch failure := cause.(type) {
		case *fc.EvaluationError:
			semantic = semantic || failure.Category() == fc.EvaluationFailure
			blocked = blocked || failure.Category() == fc.EvaluationContractViolation
		case *fc.CatalogError, *functions.FunctionBindingError, *functions.DeclarationBindingError:
			blocked = true
		case *interpreter.Error:
			blocked = blocked || failure.Category() == interpreter.InvalidBinding || failure.Category() == interpreter.InvalidResult
		}
		switch wrapped := cause.(type) {
		case interface{ Unwrap() []error }:
			for _, child := range wrapped.Unwrap() {
				visit(child)
			}
		case interface{ Unwrap() error }:
			visit(wrapped.Unwrap())
		}
	}
	visit(err)
	return semantic && !blocked
}

// Delegates the whole subtree to partial interpretation without default descent.
func (r *FoldingRewriter) RewriteLiteral(node *expressions.LiteralExpression, context interpreter.Environment, tree *rewriter.ExpressionTreeRewriter[interpreter.Environment]) (utils.Optional[expressions.Expression], error) {
	return r.RewriteExpression(node, context, tree)
}

// Delegates the whole subtree to partial interpretation without default descent.
func (r *FoldingRewriter) RewriteReference(node *expressions.ReferenceExpression, context interpreter.Environment, tree *rewriter.ExpressionTreeRewriter[interpreter.Environment]) (utils.Optional[expressions.Expression], error) {
	return r.RewriteExpression(node, context, tree)
}

// Delegates the whole subtree to partial interpretation without default descent.
func (r *FoldingRewriter) RewriteCall(node *expressions.CallExpression, context interpreter.Environment, tree *rewriter.ExpressionTreeRewriter[interpreter.Environment]) (utils.Optional[expressions.Expression], error) {
	return r.RewriteExpression(node, context, tree)
}

// Delegates the whole subtree to partial interpretation without default descent.
func (r *FoldingRewriter) RewriteLogical(node *expressions.LogicalExpression, context interpreter.Environment, tree *rewriter.ExpressionTreeRewriter[interpreter.Environment]) (utils.Optional[expressions.Expression], error) {
	return r.RewriteExpression(node, context, tree)
}

// Delegates the whole subtree to partial interpretation without default descent.
func (r *FoldingRewriter) RewriteSpecialForm(node *expressions.SpecialFormExpression, context interpreter.Environment, tree *rewriter.ExpressionTreeRewriter[interpreter.Environment]) (utils.Optional[expressions.Expression], error) {
	return r.RewriteExpression(node, context, tree)
}

// Delegates the whole subtree to partial interpretation without default descent.
func (r *FoldingRewriter) RewriteOpaque(node *expressions.OpaqueExpression, context interpreter.Environment, tree *rewriter.ExpressionTreeRewriter[interpreter.Environment]) (utils.Optional[expressions.Expression], error) {
	return r.RewriteExpression(node, context, tree)
}

// Delegates the whole subtree to partial interpretation without default descent.
func (r *FoldingRewriter) RewriteElementFilter(node *expressions.ElementFilterExpression, context interpreter.Environment, tree *rewriter.ExpressionTreeRewriter[interpreter.Environment]) (utils.Optional[expressions.Expression], error) {
	return r.RewriteExpression(node, context, tree)
}

// Retains quantified evaluation as unavailable to the scalar interpreter.
func (r *FoldingRewriter) RewriteMatch(node *expressions.MatchExpression, context interpreter.Environment, tree *rewriter.ExpressionTreeRewriter[interpreter.Environment]) (utils.Optional[expressions.Expression], error) {
	return r.RewriteExpression(node, context, tree)
}

// Retains full-text evaluation as unavailable to the scalar interpreter.
func (r *FoldingRewriter) RewriteTextMatch(node *expressions.TextMatchExpression, context interpreter.Environment, tree *rewriter.ExpressionTreeRewriter[interpreter.Environment]) (utils.Optional[expressions.Expression], error) {
	return r.RewriteExpression(node, context, tree)
}
