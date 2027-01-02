package rewriter

import (
	"reflect"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Binds a rule to the concrete tree service; context belongs to each caller occurrence.
// Thread safety depends on the supplied rule and context.
type ExpressionTreeRewriter[C any] struct {
	// Callback implementation retained for the service lifetime.
	rule ExpressionRewriter[C]
}

// Binds a nonnil rule without inspecting or evaluating an expression graph.
func NewExpressionTreeRewriter[C any](rule ExpressionRewriter[C]) *ExpressionTreeRewriter[C] {
	assertions.True(rule != nil, "expected a rewrite rule")
	return &ExpressionTreeRewriter[C]{rule: rule}
}

// Identifies a rule contract failure independently of callback and reconstruction errors.
type RewriteErrorCategory uint8

const (
	// A callback supplied a nil replacement or changed the complete result Type.
	InvalidReplacement RewriteErrorCategory = iota + 1
)

// Preserves the internal error cause of a rejected rule result.
type RewriteError struct {
	// Stable rule-contract classification.
	category RewriteErrorCategory
	// Underlying Milvus error, retained for error inspection.
	cause error
}

// Classifies invalid replacement evidence while retaining its nonnil typed cause.
func NewInvalidReplacementError(cause error) *RewriteError {
	assertions.True(cause != nil, "expected a typed replacement failure cause")
	return &RewriteError{category: InvalidReplacement, cause: cause}
}

// Returns the rule-contract classification.
func (e *RewriteError) Category() RewriteErrorCategory { return e.category }

// Returns the underlying diagnostic.
func (e *RewriteError) Error() string { return e.cause.Error() }

// Preserves the underlying error code and cause.
func (e *RewriteError) Unwrap() error { return e.cause }

// Invokes this occurrence's callback; a replacement finishes it without traversing the replacement.
func (t *ExpressionTreeRewriter[C]) Rewrite(node expressions.Expression, context C) (expressions.Expression, error) {
	assertions.True(node != nil, "expected a constructed expression")
	result, err := t.dispatch(node, context)
	if err != nil {
		return nil, err
	}
	replacement, present := result.Get()
	if !present {
		if node.ChildCount() == 0 {
			// A leaf rule already declined; ordinary descent has no children to
			// rewrite, so skip the DefaultRewrite frame on the hot path.
			return node, nil
		}
		return t.DefaultRewrite(node, context)
	}
	if replacement == node {
		// The rule claimed this occurrence without replacing it; skip the
		// reflection and type checks on the hot traversal path.
		return replacement, nil
	}
	// Package-owned expression implementations are pointers; reject typed nils before accessing Type.
	if replacement == nil || reflect.ValueOf(replacement).IsNil() {
		return nil, &RewriteError{category: InvalidReplacement, cause: merr.WrapErrServiceInternalMsg("predicate rewrite: present nil replacement")}
	}
	if !node.Type().Equal(replacement.Type()) {
		return nil, &RewriteError{category: InvalidReplacement, cause: merr.WrapErrServiceInternalMsg("predicate rewrite: replacement changes result Type")}
	}
	return replacement, nil
}

// Skips only this occurrence's callback, rewriting ordered children and rebuilding only changed nodes.
func (t *ExpressionTreeRewriter[C]) DefaultRewrite(node expressions.Expression, context C) (expressions.Expression, error) {
	assertions.True(node != nil, "expected a constructed expression")
	var children []expressions.Expression
	for i, count := 0, node.ChildCount(); i < count; i++ {
		child := node.ChildAt(i)
		rewritten, err := t.Rewrite(child, context)
		if err != nil {
			return nil, merr.Wrapf(err, "predicate rewrite: child %d of %T", i, node)
		}
		if rewritten != child {
			if children == nil {
				children = node.Children()
			}
			children[i] = rewritten
		}
	}
	if children == nil {
		return node, nil
	}
	rebuilt, err := node.WithChildren(children)
	if err != nil {
		return nil, merr.Wrapf(err, "predicate rewrite: reconstruct %T", node)
	}
	return rebuilt, nil
}

// Routes one callback by concrete variant without entering opaque native regions.
func (t *ExpressionTreeRewriter[C]) dispatch(node expressions.Expression, context C) (utils.Optional[expressions.Expression], error) {
	switch n := node.(type) {
	case *expressions.LiteralExpression:
		return t.rule.RewriteLiteral(n, context, t)
	case *expressions.ReferenceExpression:
		return t.rule.RewriteReference(n, context, t)
	case *expressions.CallExpression:
		return t.rule.RewriteCall(n, context, t)
	case *expressions.LogicalExpression:
		return t.rule.RewriteLogical(n, context, t)
	case *expressions.SpecialFormExpression:
		return t.rule.RewriteSpecialForm(n, context, t)
	case *expressions.OpaqueExpression:
		return t.rule.RewriteOpaque(n, context, t)
	case *expressions.MatchExpression:
		return t.rule.RewriteMatch(n, context, t)
	case *expressions.ElementFilterExpression:
		return t.rule.RewriteElementFilter(n, context, t)
	case *expressions.TextMatchExpression:
		return t.rule.RewriteTextMatch(n, context, t)
	default:
		assertions.True(false, "expected a package-owned expression variant")
		return utils.Optional[expressions.Expression]{}, merr.WrapErrServiceInternalMsg("predicate rewrite: unknown expression variant")
	}
}
