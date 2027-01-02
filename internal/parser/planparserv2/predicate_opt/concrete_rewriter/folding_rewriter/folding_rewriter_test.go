package folding_rewriter

import (
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type foldingEnvironment func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error)

func (f foldingEnvironment) Lookup(reference *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	return f(reference)
}

var missingFoldingInput = foldingEnvironment(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	return utils.Optional[*semantics.Value]{}, nil
})

func foldingCall(t *testing.T, typ *semantics.Type, implementation fc.FunctionImplementation, args ...expressions.Expression) *expressions.CallExpression {
	t.Helper()
	types := make([]*semantics.Type, len(args))
	policies := make([]fu.NullPolicy, len(args))
	for i, arg := range args {
		types[i] = arg.Type()
		policies[i] = fu.PropagateNull
	}
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature(types, typ), "fold", utils.Optional[fu.BuiltInFunctionName]{}, utils.Optional[fu.OperatorType]{}, policies)
	name := fu.NewFunctionName("fold", "function")
	declaration := functions.DeclarationFromMetadata(name, metadata)
	var registrations []fc.ImplementationRegistration
	if implementation != nil {
		registrations = []fc.ImplementationRegistration{{Name: name, Signature: declaration.Signature, Implementation: implementation}}
	}
	ctx := fc.NewFunctionContext(fc.NewFunctionCatalog([]declarations.FunctionDeclaration{declaration}), registrations)
	handle, err := ctx.LookupFunction(name, types)
	require.NoError(t, err)
	call, err := expressions.NewCallExpression(ctx, handle, args)
	require.NoError(t, err)
	return call
}

func foldingTree(preserve bool) *rewriter.ExpressionTreeRewriter[interpreter.Environment] {
	return rewriter.NewExpressionTreeRewriter[interpreter.Environment](NewFoldingRewriter(interpreter.NewExpressionInterpreter(), preserve))
}

// Fold one whole subtree, preserve exact Types and literal identity, and visit residual descendants only once.
func TestFoldingKnownAndResidual(t *testing.T) {
	integer := semantics.Int64Type
	one := expressions.NewLiteralExpression(semantics.NewInteger(integer, 1))
	executions := 0
	inner := foldingCall(t, integer, func([]*semantics.Value) (*semantics.Value, error) {
		executions++
		return semantics.NewInteger(integer, 2), nil
	}, one)
	tree := foldingTree(false)
	result, err := tree.Rewrite(inner, missingFoldingInput)
	require.NoError(t, err)
	require.Equal(t, int64(2), result.(*expressions.LiteralExpression).Value().Integer())
	require.Equal(t, 1, executions)
	result, err = tree.Rewrite(one, missingFoldingInput)
	require.NoError(t, err)
	require.Same(t, one, result)
	ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: integer.Kind()}, integer, "x")
	outer := foldingCall(t, integer, nil, ref, inner)
	result, err = tree.Rewrite(outer, missingFoldingInput)
	require.NoError(t, err)
	require.Same(t, ref, result.ChildAt(0))
	require.Equal(t, int64(2), result.ChildAt(1).(*expressions.LiteralExpression).Value().Integer())
	require.Equal(t, 2, executions)
	require.Same(t, inner, outer.ChildAt(1))
	env := foldingEnvironment(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
		return utils.Some(one.Value()), nil
	})
	result, err = tree.Rewrite(ref, env)
	require.NoError(t, err)
	require.True(t, result.Equal(one))
	yes := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolTypeNullable, true))
	not := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{yes})
	result, err = tree.Rewrite(not, missingFoldingInput)
	require.NoError(t, err)
	require.False(t, result.(*expressions.LiteralExpression).Value().Bool())
	require.True(t, result.Type().Equal(yes.Type()))
	// Dynamic IN admission belongs to the interpreter; default descent must not fold its candidate first.
	in := expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{one, inner})
	result, err = tree.Rewrite(in, missingFoldingInput)
	require.NoError(t, err)
	require.Same(t, in, result)
	require.Equal(t, 2, executions)
	opaque := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}, semantics.BoolType, "opaque")
	result, err = tree.Rewrite(opaque, missingFoldingInput)
	require.NoError(t, err)
	require.Same(t, opaque, result)
}

// Unencodable known results retain the original root rather than failing literal construction.
func TestFoldingUnencodableKnownValues(t *testing.T) {
	values := []*semantics.Value{semantics.NewNull(semantics.BoolTypeNullable), semantics.NewStruct(semantics.NewStructType(nil, false), nil), semantics.NewVarChar(semantics.NewVarCharType(nil, false), string([]byte{0xff}))}
	for _, value := range values {
		executions := 0
		node := foldingCall(t, value.Type(), func([]*semantics.Value) (*semantics.Value, error) { executions++; return value, nil })
		result, err := foldingTree(false).Rewrite(node, missingFoldingInput)
		require.NoError(t, err)
		require.Same(t, node, result)
		require.Equal(t, 1, executions)
	}
}

// Semantic preservation discards tentative child folds and returns the original whole root.
func TestFoldingSemanticFailurePolicy(t *testing.T) {
	integer := semantics.Int64Type
	failure := fc.NewEvaluationError(fc.EvaluationFailure, merr.WrapErrServiceInternalMsg("division failed"))
	first := foldingCall(t, integer, func([]*semantics.Value) (*semantics.Value, error) { return semantics.NewInteger(integer, 2), nil })
	failing := foldingCall(t, integer, func([]*semantics.Value) (*semantics.Value, error) { return nil, failure })
	root := foldingCall(t, integer, nil, first, failing)
	result, err := foldingTree(false).Rewrite(root, missingFoldingInput)
	require.Nil(t, result)
	require.ErrorIs(t, err, failure)
	result, err = foldingTree(true).Rewrite(root, missingFoldingInput)
	require.NoError(t, err)
	require.Same(t, root, result)
	require.Same(t, first, root.ChildAt(0))
}

// Binding, result and catalog failures override semantic preservation in either joined-error order.
func TestFoldingContractFailures(t *testing.T) {
	semantic := fc.NewEvaluationError(fc.EvaluationFailure, nil)
	_, invalidResult := interpreter.NewKnownResult(semantics.BoolType, semantics.NewInteger(semantics.Int64Type, 1))
	empty := fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil)
	_, lookup := empty.ComparisonFunction(fu.Equal, semantics.Int64Type, semantics.Int64Type)
	for _, strong := range []error{fc.NewEvaluationError(fc.EvaluationContractViolation, nil), invalidResult, lookup} {
		for _, joined := range []error{errors.Join(semantic, strong), errors.Join(strong, semantic)} {
			node := foldingCall(t, semantics.Int64Type, func([]*semantics.Value) (*semantics.Value, error) { return nil, joined })
			result, err := foldingTree(true).Rewrite(node, missingFoldingInput)
			require.Nil(t, result)
			require.ErrorIs(t, err, strong)
		}
	}
	ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: semantics.BoolType.Kind()}, semantics.BoolType, "flag")
	wrong := foldingEnvironment(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
		return utils.Some(semantics.NewBool(semantics.BoolTypeNullable, true)), nil
	})
	result, err := foldingTree(true).Rewrite(ref, wrong)
	require.Nil(t, result)
	var binding *interpreter.Error
	require.ErrorAs(t, err, &binding)
	require.Equal(t, interpreter.InvalidBinding, binding.Category())
	providerFailure := merr.WrapErrServiceInternalMsg("lookup failed")
	env := foldingEnvironment(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
		return utils.Optional[*semantics.Value]{}, providerFailure
	})
	result, err = foldingTree(true).Rewrite(ref, env)
	require.Nil(t, result)
	require.ErrorIs(t, err, providerFailure)
}

func TestFoldingRetainsMatchWrapper(t *testing.T) {
	calls := 0
	body := foldingCall(t, semantics.BoolType, func([]*semantics.Value) (*semantics.Value, error) {
		calls++
		return semantics.NewBool(semantics.BoolType, true), nil
	})
	match := expressions.NewMatchExpression(&planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchAll}}}, body, new(expressions.FieldScopeId))
	rule := NewFoldingRewriter(interpreter.NewExpressionInterpreter(), false)
	result, err := rewriter.NewExpressionTreeRewriter[interpreter.Environment](rule).Rewrite(match, missingFoldingInput)
	require.NoError(t, err)
	require.Same(t, match, result)
	require.Zero(t, calls)
}
