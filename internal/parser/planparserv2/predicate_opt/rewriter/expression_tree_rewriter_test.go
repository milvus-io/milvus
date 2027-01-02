package rewriter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type callbackRule struct {
	BaseExpressionRewriter[int]
	callback func(expressions.Expression, int, *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error)
}

func (r *callbackRule) RewriteExpression(node expressions.Expression, context int, tree *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error) {
	return r.callback(node, context, tree)
}

// Traverse shared occurrences in order and rebuild by pointer changes without mutating the original.
func TestTreeTraversal(t *testing.T) {
	leaf := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	root := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{leaf, leaf})
	replacement := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	var visited []expressions.Expression
	replace := false
	rule := &callbackRule{}
	rule.Fallback = rule
	tree := NewExpressionTreeRewriter[int](rule)
	rule.callback = func(node expressions.Expression, context int, actual *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error) {
		require.Equal(t, 9, context)
		require.Same(t, tree, actual)
		visited = append(visited, node)
		if replace && node == leaf {
			return utils.Some[expressions.Expression](replacement), nil
		}
		return utils.Optional[expressions.Expression]{}, nil
	}
	result, err := tree.Rewrite(root, 9)
	require.NoError(t, err)
	require.Same(t, root, result)
	require.Equal(t, []expressions.Expression{root, leaf, leaf}, visited)
	replace, visited = true, nil
	result, err = tree.Rewrite(root, 9)
	require.NoError(t, err)
	require.NotSame(t, root, result)
	require.True(t, root.Equal(result))
	require.Same(t, replacement, result.ChildAt(0))
	require.Same(t, replacement, result.ChildAt(1))
	require.Same(t, leaf, root.ChildAt(0))
	require.Equal(t, []expressions.Expression{root, leaf, leaf}, visited)
}

// Explicit results stop traversal; default rewriting bypasses only the current callback.
func TestTreeShortCircuitAndBypass(t *testing.T) {
	leaf := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	root := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{leaf})
	rule := &callbackRule{}
	rule.Fallback = rule
	tree := NewExpressionTreeRewriter[int](rule)
	var visited []expressions.Expression
	rule.callback = func(node expressions.Expression, _ int, _ *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error) {
		visited = append(visited, node)
		return utils.Some(node), nil
	}
	result, err := tree.Rewrite(root, 0)
	require.NoError(t, err)
	require.Same(t, root, result)
	require.Equal(t, []expressions.Expression{root}, visited)
	visited = nil
	result, err = tree.DefaultRewrite(root, 0)
	require.NoError(t, err)
	require.Same(t, root, result)
	require.Equal(t, []expressions.Expression{leaf}, visited)
	rule.callback = func(node expressions.Expression, _ int, _ *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error) {
		require.Same(t, root, node)
		return utils.Some[expressions.Expression](leaf), nil
	}
	result, err = tree.Rewrite(root, 0)
	require.NoError(t, err)
	require.Same(t, leaf, result)
}

// Invalid replacements and nested callback errors return no root while preserving their categories and causes.
func TestTreeReplacementFailures(t *testing.T) {
	leaf := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	root := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{leaf})
	nullable := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolTypeNullable, true))
	var typedNil *expressions.LiteralExpression
	rule := &callbackRule{}
	rule.Fallback = rule
	tree := NewExpressionTreeRewriter[int](rule)
	for _, replacement := range []expressions.Expression{nil, typedNil, nullable} {
		rule.callback = func(node expressions.Expression, _ int, _ *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error) {
			if node == root {
				return utils.Optional[expressions.Expression]{}, nil
			}
			return utils.Some(replacement), nil
		}
		result, err := tree.Rewrite(root, 0)
		require.Nil(t, result)
		var failure *RewriteError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, InvalidReplacement, failure.Category())
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	rule.callback = func(node expressions.Expression, _ int, _ *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error) {
		if node == root {
			return utils.Optional[expressions.Expression]{}, nil
		}
		return utils.Some[expressions.Expression](leaf), merr.ErrServiceUnavailable
	}
	result, err := tree.Rewrite(root, 0)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Same(t, leaf, root.ChildAt(0))
}

// Shared nodes receive independent derived contexts rather than a cached result from another occurrence.
func TestTreeDerivedContexts(t *testing.T) {
	leaf := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	replacement := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	root := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{leaf, leaf})
	rule := &callbackRule{}
	rule.Fallback = rule
	tree := NewExpressionTreeRewriter[int](rule)
	var contexts []int
	rule.callback = func(node expressions.Expression, context int, tree *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error) {
		if node == root {
			left, err := tree.Rewrite(node.ChildAt(0), context+1)
			if err != nil {
				return utils.Optional[expressions.Expression]{}, err
			}
			right, err := tree.Rewrite(node.ChildAt(1), context+2)
			if err != nil {
				return utils.Optional[expressions.Expression]{}, err
			}
			rebuilt, err := node.WithChildren([]expressions.Expression{left, right})
			return utils.Some(rebuilt), err
		}
		contexts = append(contexts, context)
		if context == 11 {
			return utils.Some[expressions.Expression](replacement), nil
		}
		return utils.Some(node), nil
	}
	parentContext := 10
	result, err := tree.Rewrite(root, parentContext)
	require.NoError(t, err)
	require.Equal(t, []int{11, 12}, contexts)
	require.Equal(t, 10, parentContext)
	require.Same(t, replacement, result.ChildAt(0))
	require.Same(t, leaf, result.ChildAt(1))
	require.Same(t, leaf, root.ChildAt(0))
	require.Same(t, leaf, root.ChildAt(1))
}

// Post-order rules see rebuilt children once and can simplify the parent without re-entering its callback.
func TestTreePostOrder(t *testing.T) {
	leaf := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	replacement := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	inner := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{leaf})
	root := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{inner})
	rule := &callbackRule{}
	rule.Fallback = rule
	tree := NewExpressionTreeRewriter[int](rule)
	var completed []expressions.Expression
	rule.callback = func(node expressions.Expression, context int, tree *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error) {
		rebuilt, err := tree.DefaultRewrite(node, context)
		if err != nil {
			return utils.Optional[expressions.Expression]{}, err
		}
		completed = append(completed, node)
		if node == leaf {
			return utils.Some[expressions.Expression](replacement), nil
		}
		if node == root {
			require.Same(t, replacement, rebuilt.ChildAt(0).ChildAt(0))
			return utils.Some(rebuilt.ChildAt(0).ChildAt(0)), nil
		}
		return utils.Some(rebuilt), nil
	}
	result, err := tree.Rewrite(root, 0)
	require.NoError(t, err)
	require.Same(t, replacement, result)
	require.Equal(t, []expressions.Expression{leaf, inner, root}, completed)
	require.Same(t, inner, root.ChildAt(0))
	require.Same(t, leaf, inner.ChildAt(0))
}

// Unchanged traversal allocates nothing; a later replacement preserves earlier children and source ownership.
func TestTreeDeferredChildCopy(t *testing.T) {
	left := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	right := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, false))
	root := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{left, right})
	replacement := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	replace := false
	rule := &callbackRule{}
	rule.Fallback = rule
	rule.callback = func(node expressions.Expression, _ int, _ *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error) {
		if replace && node == right {
			return utils.Some[expressions.Expression](replacement), nil
		}
		return utils.Optional[expressions.Expression]{}, nil
	}
	tree := NewExpressionTreeRewriter[int](rule)
	allocs := testing.AllocsPerRun(100, func() {
		result, err := tree.DefaultRewrite(root, 0)
		if err != nil || result != root {
			t.Fatal("unchanged traversal must preserve the root")
		}
	})
	require.Zero(t, allocs)
	replace = true
	result, err := tree.DefaultRewrite(root, 0)
	require.NoError(t, err)
	require.Same(t, left, result.ChildAt(0))
	require.Same(t, replacement, result.ChildAt(1))
	require.Same(t, right, root.ChildAt(1))
}
