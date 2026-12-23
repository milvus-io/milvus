// Package rewriter provides expression rewrite callbacks and occurrence traversal contracts.
package rewriter

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Supplies synchronous callbacks with caller-owned occurrence context.
// An absent result requests traversal; a present, same-Type replacement finishes the occurrence without traversing it.
type ExpressionRewriter[C any] interface {
	RewriteExpression(expressions.Expression, C, *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error)
	RewriteLiteral(*expressions.LiteralExpression, C, *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error)
	RewriteReference(*expressions.ReferenceExpression, C, *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error)
	RewriteCall(*expressions.CallExpression, C, *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error)
	RewriteLogical(*expressions.LogicalExpression, C, *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error)
	RewriteSpecialForm(*expressions.SpecialFormExpression, C, *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error)
	RewriteOpaque(*expressions.OpaqueExpression, C, *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error)
	RewriteMatch(*expressions.MatchExpression, C, *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error)
	RewriteElementFilter(*expressions.ElementFilterExpression, C, *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error)
	RewriteTextMatch(*expressions.TextMatchExpression, C, *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error)
}

// Supplies default callbacks through an optional general fallback; the zero value requests traversal.
// Go embedding does not redirect inherited callbacks to an outer RewriteExpression override; configure Fallback explicitly.
type BaseExpressionRewriter[C any] struct {
	// General behavior for inherited callbacks; configure before use and avoid cyclic chains.
	Fallback ExpressionRewriter[C]
}

// Invokes general fallback behavior or requests default traversal, preserving its result and error.
func (r BaseExpressionRewriter[C]) RewriteExpression(node expressions.Expression, context C, tree *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error) {
	assertions.True(node != nil && tree != nil, "expected an expression and tree service")
	if r.Fallback != nil {
		return r.Fallback.RewriteExpression(node, context, tree)
	}
	return utils.Optional[expressions.Expression]{}, nil
}

// Delegates to the base's general fallback without traversing children.
func (r BaseExpressionRewriter[C]) RewriteLiteral(node *expressions.LiteralExpression, context C, tree *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error) {
	assertions.True(node != nil, "expected a constructed expression")
	return r.RewriteExpression(node, context, tree)
}

// Delegates to the base's general fallback without traversing children.
func (r BaseExpressionRewriter[C]) RewriteReference(node *expressions.ReferenceExpression, context C, tree *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error) {
	assertions.True(node != nil, "expected a constructed expression")
	return r.RewriteExpression(node, context, tree)
}

// Delegates to the base's general fallback without traversing children.
func (r BaseExpressionRewriter[C]) RewriteCall(node *expressions.CallExpression, context C, tree *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error) {
	assertions.True(node != nil, "expected a constructed expression")
	return r.RewriteExpression(node, context, tree)
}

// Delegates to the base's general fallback without traversing children.
func (r BaseExpressionRewriter[C]) RewriteLogical(node *expressions.LogicalExpression, context C, tree *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error) {
	assertions.True(node != nil, "expected a constructed expression")
	return r.RewriteExpression(node, context, tree)
}

// Delegates to the base's general fallback without traversing children.
func (r BaseExpressionRewriter[C]) RewriteSpecialForm(node *expressions.SpecialFormExpression, context C, tree *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error) {
	assertions.True(node != nil, "expected a constructed expression")
	return r.RewriteExpression(node, context, tree)
}

// Delegates to the base's general fallback without traversing children.
func (r BaseExpressionRewriter[C]) RewriteOpaque(node *expressions.OpaqueExpression, context C, tree *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error) {
	assertions.True(node != nil, "expected a constructed expression")
	return r.RewriteExpression(node, context, tree)
}

// Delegates to the base's general fallback without traversing children.
func (r BaseExpressionRewriter[C]) RewriteElementFilter(node *expressions.ElementFilterExpression, context C, tree *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error) {
	assertions.True(node != nil, "expected a constructed expression")
	return r.RewriteExpression(node, context, tree)
}

// Delegates to the base's general fallback without traversing children.
func (r BaseExpressionRewriter[C]) RewriteMatch(node *expressions.MatchExpression, context C, tree *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error) {
	assertions.True(node != nil, "expected a constructed expression")
	return r.RewriteExpression(node, context, tree)
}

// Delegates to the base's general fallback without traversing children.
func (r BaseExpressionRewriter[C]) RewriteTextMatch(node *expressions.TextMatchExpression, context C, tree *ExpressionTreeRewriter[C]) (utils.Optional[expressions.Expression], error) {
	assertions.True(node != nil, "expected a constructed expression")
	return r.RewriteExpression(node, context, tree)
}
