package scoped_contextual_rewriter

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Admits a changed enclosing use independently of omission eligibility and child proof evidence.
// Unchanged siblings retain their positions even when their computations cannot be omitted.
func areScopedChildrenReplaceable(context *fc.FunctionContext, source expressions.Expression, children []expressions.Expression) (bool, error) {
	assertions.True(context != nil && source != nil, "expected constructed admission inputs")
	if source.ChildCount() != len(children) {
		return false, rewriter.NewInvalidReplacementError(merr.WrapErrServiceInternalMsg("scoped rewrite: changed child count"))
	}
	changed := false
	for i, child := range children {
		assertions.True(child != nil, "expected a constructed replacement child")
		original := source.ChildAt(i)
		if !child.Type().Equal(original.Type()) {
			return false, rewriter.NewInvalidReplacementError(merr.WrapErrServiceInternalMsg("scoped rewrite: child %d Type changed", i))
		}
		changed = changed || child != original
	}
	if !changed {
		return true, nil
	}
	switch node := source.(type) {
	case *expressions.LogicalExpression, *expressions.MatchExpression, *expressions.ElementFilterExpression:
		return true, nil
	case *expressions.CallExpression:
		metadata, err := node.Context().Metadata(node.Handle())
		if err != nil {
			return false, err
		}
		if node.ChildCount() != 2 {
			return false, nil
		}
		name, _ := metadata.BuiltInName().Get()
		if name == fu.BuiltInArrayContains || name == fu.BuiltInArrayContainsAny {
			// Preserve the builtin-first contract; equal per-position Types leave only the proposed literal shape to check.
			if !arrayCallSupported(metadata, node) {
				return false, nil
			}
			if name == fu.BuiltInArrayContainsAny {
				_, literal := children[1].(*expressions.LiteralExpression)
				return literal, nil
			}
			return true, nil
		}
		operator, present := metadata.Operator().Get()
		return present && operator.IsComparisonOperator(), nil
	case *expressions.SpecialFormExpression:
		if node.Form() != expressions.In || !isScopedInPredicateShapeSupported(node.Children()) || !isScopedInPredicateShapeSupported(children) {
			return false, nil
		}
		// The source has matching candidate domains and each replacement retains its original Type.
		left, right := children[0].Type(), children[1].Type()
		handle, err := context.ComparisonFunction(fu.Equal, left, right)
		if err != nil {
			return false, merr.Wrap(err, "scoped rewrite: IN candidate 0 equality")
		}
		metadata, err := context.Metadata(handle)
		if err != nil {
			return false, err
		}
		_, supported := functions.RecognizeScalarComparison(metadata, left, right)
		return supported, nil
	default:
		return false, nil
	}
}

// Requires a nonempty list of nonnullable literal candidates without evaluating the target.
func isScopedInPredicateShapeSupported(children []expressions.Expression) bool {
	if len(children) < 2 {
		return false
	}
	for _, child := range children[1:] {
		if _, literal := child.(*expressions.LiteralExpression); !literal || child.Type().Nullable() {
			return false
		}
	}
	return true
}

// Admits the selected array builtins on an already bound binary call.
func arrayCallSupported(metadata *functions.FunctionMetadata, call *expressions.CallExpression) bool {
	name, _ := metadata.BuiltInName().Get()
	if call.ChildAt(1).Type().Nullable() {
		return false
	}
	if name == fu.BuiltInArrayContains {
		return true
	}
	_, literal := call.ChildAt(1).(*expressions.LiteralExpression)
	return literal
}
