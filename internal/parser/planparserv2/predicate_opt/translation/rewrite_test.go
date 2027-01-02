package translation

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

type doubleNotRule struct {
	rewriter.BaseExpressionRewriter[struct{}]
	references int
	opaque     int
}

// Double negation preserves nullable Boolean semantics; explicitly recurse into the remaining operand.
func (r *doubleNotRule) RewriteLogical(node *expressions.LogicalExpression, context struct{}, tree *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	if node.Operator() == expressions.Not {
		if child, ok := node.ChildAt(0).(*expressions.LogicalExpression); ok && child.Operator() == expressions.Not {
			result, err := tree.Rewrite(child.ChildAt(0), context)
			return utils.Some(result), err
		}
	}
	return utils.Optional[expressions.Expression]{}, nil
}

func (r *doubleNotRule) RewriteReference(node *expressions.ReferenceExpression, _ struct{}, _ *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	r.references++
	return utils.Optional[expressions.Expression]{}, nil
}

func (r *doubleNotRule) RewriteOpaque(node *expressions.OpaqueExpression, _ struct{}, _ *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	r.opaque++
	return utils.Optional[expressions.Expression]{}, nil
}

type nestedIdentityRule struct {
	rewriter.BaseExpressionRewriter[struct{}]
	context *functioncontext.FunctionContext
}

// Adding integer zero preserves the value but creates a comparison shape outside native export coverage.
func (r *nestedIdentityRule) RewriteReference(node *expressions.ReferenceExpression, _ struct{}, _ *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	zero := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 0))
	handle, err := r.context.ArithmeticFunction(functionutils.Add, []*semantics.Type{node.Type(), zero.Type()})
	if err != nil {
		return utils.Optional[expressions.Expression]{}, err
	}
	var result expressions.Expression = node
	for i := 0; i < 2; i++ {
		result, err = expressions.NewCallExpression(r.context, handle, []expressions.Expression{result, zero})
		if err != nil {
			return utils.Optional[expressions.Expression]{}, err
		}
	}
	return utils.Some(result), nil
}

// Connect translation, equivalent rewriting and export while keeping opaque element scope sealed.
func TestRewriteRoundTrip(t *testing.T) {
	translator := elementNullTranslator(t)
	translator.functions = functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog([]declarations.FunctionDeclaration{
		arithmeticDeclaration("gt", functionutils.GreaterThan, semantics.Int64Type, semantics.Int64Type, semantics.BoolType),
		arithmeticDeclaration("add", functionutils.Add, semantics.Int64Type, semantics.Int64Type, semantics.Int64Type),
	}), nil)
	value := semantics.NewInteger(semantics.Int64Type, 18).GetGenericValue()
	comparison := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true}, Op: planpb.OpType_GreaterThan, Value: value,
	}}}
	match := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{
		StructName: "items", MatchType: planpb.MatchType_MatchExact, Count: 2,
		Predicate: elementNull(102, schemapb.DataType_FloatVector, planpb.NullExpr_IsNull),
	}}}
	not := func(child *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: child}}}
	}
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: not(not(comparison)), Right: match}}}
	snapshot := proto.Clone(source)
	original, err := translator.FromExpr(source, semantics.BoolType)
	require.NoError(t, err)
	rule := &doubleNotRule{}
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(original, struct{}{})
	require.NoError(t, err)
	require.True(t, result.Type().Equal(original.Type()))
	require.Same(t, original.ChildAt(0).ChildAt(0).ChildAt(0), result.ChildAt(0))
	require.Same(t, original.ChildAt(1), result.ChildAt(1))
	require.Equal(t, 1, rule.references)
	require.Equal(t, 1, rule.opaque)
	native, err := result.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(comparison, native.GetBinaryExpr().Left))
	require.Same(t, match, native.GetBinaryExpr().Right)
	reimported, err := translator.FromExpr(native, result.Type())
	require.NoError(t, err)
	require.True(t, result.Type().Equal(reimported.Type()))
	require.True(t, result.ChildAt(0).Equal(reimported.ChildAt(0)))
	again, err := reimported.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(native, again))
	native = proto.Clone(native).(*planpb.Expr)
	native.GetBinaryExpr().Right.GetMatchExpr().Predicate.Reset()
	native.GetBinaryExpr().Left.GetUnaryRangeExpr().Value.Reset()
	native, err = result.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(again, native))

	// Successful rewriting is independent of native encoding capability.
	unsupported, err := rewriter.NewExpressionTreeRewriter[struct{}](&nestedIdentityRule{context: translator.functions}).Rewrite(result, struct{}{})
	require.NoError(t, err)
	require.True(t, unsupported.Type().Equal(result.Type()))
	failed, err := unsupported.ToExpr()
	require.Nil(t, failed)
	var encoding *expressions.ExpressionError
	require.ErrorAs(t, err, &encoding)
	require.Equal(t, expressions.UnsupportedExpression, encoding.Category())
	preserved, err := original.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(snapshot, preserved))
	require.True(t, proto.Equal(snapshot, source))
}
