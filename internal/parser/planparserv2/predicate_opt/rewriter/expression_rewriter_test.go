package rewriter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type recordingRule struct {
	BaseExpressionRewriter[int]
	node    expressions.Expression
	context int
	tree    *ExpressionTreeRewriter[int]
	calls   int
	err     error
}

func (r *recordingRule) RewriteExpression(node expressions.Expression, context int, tree *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error) {
	r.node, r.context, r.tree = node, context, tree
	r.calls++
	return utils.Some(node), r.err
}

type literalRule struct{ BaseExpressionRewriter[int] }

func (r literalRule) RewriteLiteral(node *expressions.LiteralExpression, context int, tree *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error) {
	return utils.Some[expressions.Expression](node), nil
}

// Cover default and fallback routing for every variant without performing traversal.
func TestBaseCallbacks(t *testing.T) {
	literal := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	reference := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Bool}, semantics.BoolType, "flag")
	logical := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{literal})
	special := expressions.NewSpecialFormExpression(expressions.IsNull, []expressions.Expression{reference})
	opaque := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}, semantics.BoolType, "opaque")
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.BoolType, semantics.BoolType}, semantics.BoolType), "equal", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Some(functionutils.Equal), []functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull})
	ctx := functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog([]declarations.FunctionDeclaration{functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", "equal"), metadata)}), nil)
	handle, err := ctx.ComparisonFunction(functionutils.Equal, semantics.BoolType, semantics.BoolType)
	require.NoError(t, err)
	call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{reference, literal})
	require.NoError(t, err)
	recorder := &recordingRule{}
	recorder.Fallback = recorder
	tree := NewExpressionTreeRewriter[int](recorder)
	require.Same(t, recorder, tree.rule)
	for _, test := range []struct {
		node   expressions.Expression
		invoke func(ExpressionRewriter[int]) (utils.Optional[expressions.Expression], error)
	}{
		{literal, func(r ExpressionRewriter[int]) (utils.Optional[expressions.Expression], error) {
			return r.RewriteLiteral(literal, 7, tree)
		}},
		{reference, func(r ExpressionRewriter[int]) (utils.Optional[expressions.Expression], error) {
			return r.RewriteReference(reference, 7, tree)
		}},
		{call, func(r ExpressionRewriter[int]) (utils.Optional[expressions.Expression], error) {
			return r.RewriteCall(call, 7, tree)
		}},
		{logical, func(r ExpressionRewriter[int]) (utils.Optional[expressions.Expression], error) {
			return r.RewriteLogical(logical, 7, tree)
		}},
		{special, func(r ExpressionRewriter[int]) (utils.Optional[expressions.Expression], error) {
			return r.RewriteSpecialForm(special, 7, tree)
		}},
		{opaque, func(r ExpressionRewriter[int]) (utils.Optional[expressions.Expression], error) {
			return r.RewriteOpaque(opaque, 7, tree)
		}},
	} {
		result, err := test.invoke(BaseExpressionRewriter[int]{})
		require.NoError(t, err)
		_, present := result.Get()
		require.False(t, present)
		result, err = test.invoke(BaseExpressionRewriter[int]{Fallback: recorder})
		require.NoError(t, err)
		node, present := result.Get()
		require.True(t, present)
		require.Same(t, test.node, node)
		require.Same(t, node, recorder.node)
		require.Equal(t, 7, recorder.context)
		require.Same(t, tree, recorder.tree)
		rewritten, err := tree.Rewrite(test.node, 7)
		require.NoError(t, err)
		require.Same(t, test.node, rewritten)
	}
	require.Equal(t, 12, recorder.calls)
	recorder.err = merr.ErrServiceInternal
	_, err = (BaseExpressionRewriter[int]{Fallback: recorder}).RewriteExpression(literal, 9, tree)
	require.ErrorIs(t, err, recorder.err)
}

// Inherited methods do not dispatch virtually; subtype overrides bypass the configured fallback.
func TestCallbackEmbedding(t *testing.T) {
	literal := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	recorder := &recordingRule{}
	tree := NewExpressionTreeRewriter[int](recorder)
	result, err := recorder.RewriteLiteral(literal, 0, tree)
	require.NoError(t, err)
	_, present := result.Get()
	require.False(t, present)
	require.Zero(t, recorder.calls)
	rule := literalRule{BaseExpressionRewriter[int]{Fallback: recorder}}
	result, err = rule.RewriteLiteral(literal, 0, tree)
	require.NoError(t, err)
	node, present := result.Get()
	require.True(t, present)
	require.Same(t, literal, node)
	require.Zero(t, recorder.calls)
	logical := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{literal})
	_, err = rule.RewriteLogical(logical, 1, tree)
	require.NoError(t, err)
	require.Equal(t, 1, recorder.calls)
}

// A context failure during rebinding returns no root and leaves the original call operands intact.
func TestTreeReconstructionFailure(t *testing.T) {
	leaf := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	replacement := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.BoolType, semantics.BoolType}, semantics.BoolType), "equal", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Some(functionutils.Equal), []functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull})
	ctx := functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog([]declarations.FunctionDeclaration{functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", "equal"), metadata)}), nil)
	handle, err := ctx.ComparisonFunction(functionutils.Equal, semantics.BoolType, semantics.BoolType)
	require.NoError(t, err)
	root, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{leaf, leaf})
	require.NoError(t, err)
	originalContext := *ctx
	defer func() { *ctx = originalContext }()
	*ctx = *functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(nil), nil)
	rule := &callbackRule{}
	rule.Fallback = rule
	tree := NewExpressionTreeRewriter[int](rule)
	visits := 0
	rule.callback = func(node expressions.Expression, _ int, _ *ExpressionTreeRewriter[int]) (utils.Optional[expressions.Expression], error) {
		if node == leaf {
			visits++
			return utils.Some[expressions.Expression](replacement), nil
		}
		return utils.Optional[expressions.Expression]{}, nil
	}
	result, err := tree.Rewrite(root, 0)
	require.Nil(t, result)
	var failure *functioncontext.CatalogError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, functioncontext.IncompatibleHandle, failure.Category())
	require.Equal(t, 2, visits)
	require.Same(t, leaf, root.ChildAt(0))
	require.Same(t, leaf, root.ChildAt(1))
	*ctx = originalContext
	result, err = tree.Rewrite(root, 0)
	require.NoError(t, err)
	require.Same(t, replacement, result.ChildAt(0))
	require.Same(t, leaf, root.ChildAt(0))
}
