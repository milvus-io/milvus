package concrete_rewriter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func flattenLogical(t *testing.T, op expressions.LogicalOperator, children ...expressions.Expression) *expressions.LogicalExpression {
	t.Helper()
	node := expressions.NewLogicalExpression(op, children)
	return node
}

// Preserve ordered occurrences, complete Types and opaque boundaries while flattening both operators.
func TestLogicalFlattening(t *testing.T) {
	a := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	b := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolTypeNullable, false))
	opaque := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}, semantics.BoolType, "opaque")
	for _, op := range []expressions.LogicalOperator{expressions.And, expressions.Or} {
		t.Run(op.String(), func(t *testing.T) {
			pair := flattenLogical(t, op, a, b)
			root := flattenLogical(t, op, flattenLogical(t, op, pair, a), opaque)
			tree := rewriter.NewExpressionTreeRewriter[struct{}](NewLogicalFlatteningRewriter())
			result, err := tree.Rewrite(root, struct{}{})
			require.NoError(t, err)
			require.True(t, result.Type().Equal(root.Type()))
			require.Equal(t, []expressions.Expression{a, b, a, opaque}, result.Children())
			require.Same(t, pair, root.ChildAt(0).ChildAt(0))
			again, err := tree.Rewrite(result, struct{}{})
			require.NoError(t, err)
			require.Same(t, result, again)
		})
	}
}

type flattenObserver struct {
	*LogicalFlatteningRewriter
	visited []expressions.Expression
	fail    expressions.Expression
	err     error
}

func (r *flattenObserver) RewriteExpression(node expressions.Expression, _ struct{}, _ *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	r.visited = append(r.visited, node)
	if node == r.fail {
		return utils.Optional[expressions.Expression]{}, r.err
	}
	return utils.Optional[expressions.Expression]{}, nil
}

// Traverse NOT and opposite-operator boundaries once, and publish no result after a boundary failure.
func TestLogicalFlatteningBoundaries(t *testing.T) {
	a := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	b := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, false))
	opposite := flattenLogical(t, expressions.Or, a, flattenLogical(t, expressions.Or, b, a))
	not := flattenLogical(t, expressions.Not, opposite)
	root := flattenLogical(t, expressions.And, flattenLogical(t, expressions.And, a, not), b)
	rule := &flattenObserver{LogicalFlatteningRewriter: NewLogicalFlatteningRewriter()}
	rule.Fallback = rule
	tree := rewriter.NewExpressionTreeRewriter[struct{}](rule)
	result, err := tree.Rewrite(root, struct{}{})
	require.NoError(t, err)
	require.Equal(t, []expressions.Expression{a, a, b, a, b}, rule.visited)
	require.Equal(t, expressions.Not, result.ChildAt(1).(*expressions.LogicalExpression).Operator())
	require.Equal(t, []expressions.Expression{a, b, a}, result.ChildAt(1).ChildAt(0).Children())
	rule.visited = nil
	rule.fail, rule.err = b, merr.WrapErrServiceInternalMsg("boundary failure")
	result, err = tree.Rewrite(root, struct{}{})
	require.Nil(t, result)
	require.ErrorIs(t, err, rule.err)
	require.Equal(t, []expressions.Expression{a, a, b}, rule.visited)
	require.Same(t, not, root.ChildAt(0).ChildAt(1))
}

// A long matching chain is collected iteratively and rebuilt as one flat group.
func TestLogicalFlatteningDeepRegion(t *testing.T) {
	leaf := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	var root expressions.Expression = leaf
	const count = 4096
	for i := 1; i < count; i++ {
		root = flattenLogical(t, expressions.And, root, leaf)
	}
	tree := rewriter.NewExpressionTreeRewriter[struct{}](NewLogicalFlatteningRewriter())
	result, err := tree.Rewrite(root, struct{}{})
	require.NoError(t, err)
	require.Equal(t, count, result.ChildCount())
	for _, child := range result.Children() {
		require.Same(t, leaf, child)
	}
	again, err := tree.Rewrite(result, struct{}{})
	require.NoError(t, err)
	require.Same(t, result, again)
}
