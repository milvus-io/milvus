package concrete_rewriter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func cleanupLiteral(t *testing.T, value *semantics.Value) *expressions.LiteralExpression {
	t.Helper()
	node := expressions.NewLiteralExpression(value)
	return node
}

// Exercise fixed identities, exact nullability and retained opaque evaluation after post-order cleanup.
func TestBooleanCleanupIdentities(t *testing.T) {
	ctx := fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil)
	tree := rewriter.NewExpressionTreeRewriter[struct{}](NewBooleanCleanupRewriter(ctx))
	yes := cleanupLiteral(t, semantics.NewBool(semantics.BoolType, true))
	no := cleanupLiteral(t, semantics.NewBool(semantics.BoolType, false))
	maybeYes := cleanupLiteral(t, semantics.NewBool(semantics.BoolTypeNullable, true))
	maybeNo := cleanupLiteral(t, semantics.NewBool(semantics.BoolTypeNullable, false))
	ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: semantics.BoolType.Kind()}, semantics.BoolType, "flag")
	opaque := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.5}}}, semantics.BoolType, "sampling")
	and := func(a, b expressions.Expression) *expressions.LogicalExpression {
		return flattenLogical(t, expressions.And, a, b)
	}
	or := func(a, b expressions.Expression) *expressions.LogicalExpression {
		return flattenLogical(t, expressions.Or, a, b)
	}
	not := func(a expressions.Expression) *expressions.LogicalExpression {
		return flattenLogical(t, expressions.Not, a)
	}
	narrow := and(ref, maybeYes)
	blocked := and(opaque, no)
	for _, tc := range []struct {
		name         string
		source, want expressions.Expression
	}{
		{"literal NOT", not(maybeNo), maybeYes},
		{"all literals", and(yes, maybeNo), maybeNo},
		{"OR literals", or(no, maybeYes), maybeYes},
		{"neutral left", and(yes, ref), ref},
		{"neutral right", or(ref, no), ref},
		{"absorb nullable", and(maybeYes, no), maybeNo},
		{"reference absorption", or(ref, yes), yes},
		{"exact Type refusal", narrow, narrow},
		{"retain child rewrite", and(ref, not(maybeNo)), narrow},
		{"opaque neutral", and(opaque, yes), opaque},
		{"sampling absorption refused", blocked, blocked},
		{"postorder", not(and(yes, no)), yes},
		{"flat neutral removal", flattenLogical(t, expressions.And, yes, ref, yes, ref), and(ref, ref)},
		{"flat absorption refusal", flattenLogical(t, expressions.And, yes, opaque, no), blocked},
		{"flat absorption", flattenLogical(t, expressions.Or, no, ref, yes, ref), yes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := tc.source.String()
			result, err := tree.Rewrite(tc.source, struct{}{})
			require.NoError(t, err)
			require.True(t, result.Equal(tc.want))
			require.True(t, result.Type().Equal(tc.source.Type()))
			require.Equal(t, before, tc.source.String())
			if tc.source == tc.want {
				require.Same(t, tc.source, result)
			}
		})
	}
}

// Build real catalog declarations; registered callbacks count accidental execution by a structural pass.
func cleanupContext(metadata *functions.FunctionMetadata, calls *int) *fc.FunctionContext {
	name := fu.NewFunctionName("cleanup", "function")
	declaration := functions.DeclarationFromMetadata(name, metadata)
	return fc.NewFunctionContext(fc.NewFunctionCatalog([]declarations.FunctionDeclaration{declaration}), []fc.ImplementationRegistration{{
		Name: name, Signature: declaration.Signature,
		Implementation: func([]*semantics.Value) (*semantics.Value, error) {
			*calls++
			return semantics.NewBool(semantics.BoolType, true), nil
		},
	}})
}

// Ordinary calls are omittable independently of operator classification and NULL policy.
func TestBooleanCleanupCallEligibility(t *testing.T) {
	integer := semantics.Int64Type
	array := semantics.NewArrayType(integer, false)
	one := cleanupLiteral(t, semantics.NewInteger(integer, 1))
	values := cleanupLiteral(t, semantics.NewArray(array, []*semantics.Value{one.Value()}))
	no := cleanupLiteral(t, semantics.NewBool(semantics.BoolType, false))
	for _, tc := range []struct {
		name     string
		args     []expressions.Expression
		operator utils.Optional[fu.OperatorType]
		builtin  utils.Optional[fu.BuiltInFunctionName]
		policies []fu.NullPolicy
		admitted bool
	}{
		{"comparison", []expressions.Expression{one, one}, utils.Some(fu.Equal), utils.Optional[fu.BuiltInFunctionName]{}, []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull}, true},
		{"comparison wrong policy", []expressions.Expression{one, one}, utils.Some(fu.Equal), utils.Optional[fu.BuiltInFunctionName]{}, []fu.NullPolicy{fu.NullPolicyUnspecified, fu.PropagateNull}, true},
		{"arbitrary", []expressions.Expression{one, one}, utils.Optional[fu.OperatorType]{}, utils.Optional[fu.BuiltInFunctionName]{}, []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull}, true},
		{"contains", []expressions.Expression{values, one}, utils.Optional[fu.OperatorType]{}, utils.Some(fu.BuiltInArrayContains), []fu.NullPolicy{fu.PropagateNull, fu.NullPolicyUnspecified}, true},
		{"contains any", []expressions.Expression{values, values}, utils.Optional[fu.OperatorType]{}, utils.Some(fu.BuiltInArrayContainsAny), []fu.NullPolicy{fu.PropagateNull, fu.NullPolicyUnspecified}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			types := []*semantics.Type{tc.args[0].Type(), tc.args[1].Type()}
			metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature(types, semantics.BoolType), tc.name, tc.builtin, tc.operator, tc.policies)
			ctx := cleanupContext(metadata, &calls)
			handle, err := ctx.LookupFunction(fu.NewFunctionName("cleanup", "function"), types)
			require.NoError(t, err)
			call, err := expressions.NewCallExpression(ctx, handle, tc.args)
			require.NoError(t, err)
			root := flattenLogical(t, expressions.And, call, no)
			tree := rewriter.NewExpressionTreeRewriter[struct{}](NewBooleanCleanupRewriter(ctx))
			result, err := tree.Rewrite(root, struct{}{})
			require.NoError(t, err)
			if tc.admitted {
				require.True(t, result.Equal(no))
			} else {
				require.Same(t, root, result)
			}
			require.Zero(t, calls)
		})
	}
}

// IN omission needs no equality lookup, including empty and nullable candidate lists.
func TestBooleanCleanupInPredicate(t *testing.T) {
	one := cleanupLiteral(t, semantics.NewInteger(semantics.Int64Type, 1))
	maybe := cleanupLiteral(t, semantics.NewInteger(semantics.Int64TypeNullable, 1))
	no := cleanupLiteral(t, semantics.NewBool(semantics.BoolType, false))
	calls := 0
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type, semantics.Int64Type}, semantics.BoolType), "equal", utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(fu.Equal), []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull})
	ctx := cleanupContext(metadata, &calls)
	for _, tc := range []struct {
		name     string
		args     []expressions.Expression
		admitted bool
	}{
		{"literal", []expressions.Expression{one, one}, true},
		{"empty", []expressions.Expression{one}, true},
		{"nullable candidate", []expressions.Expression{one, maybe}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := expressions.NewSpecialFormExpression(expressions.In, tc.args)
			root := flattenLogical(t, expressions.And, in, no)
			result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewBooleanCleanupRewriter(ctx)).Rewrite(root, struct{}{})
			require.NoError(t, err)
			if tc.admitted {
				require.False(t, result.(*expressions.LiteralExpression).Value().Bool())
				require.True(t, root.Type().Equal(result.Type()))
			} else {
				require.Same(t, root, result)
			}
		})
	}
	in := expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{one, one})
	missing := fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil)
	tree := rewriter.NewExpressionTreeRewriter[struct{}](NewBooleanCleanupRewriter(missing))
	result, err := tree.Rewrite(flattenLogical(t, expressions.And, in, no), struct{}{})
	require.NoError(t, err)
	require.True(t, result.Equal(no))
	require.Zero(t, calls)
}

// Arithmetic descendants may be omitted; sampling descendants still prevent cleanup.
func TestBooleanCleanupOmissionBoundaries(t *testing.T) {
	one := cleanupLiteral(t, semantics.NewInteger(semantics.Int64Type, 1))
	no := cleanupLiteral(t, semantics.NewBool(semantics.BoolType, false))
	types := []*semantics.Type{semantics.Int64Type, semantics.Int64Type}
	policies := []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull}
	addMetadata := functions.NewFunctionMetadata(functions.NewFunctionSignature(types, semantics.Int64Type), "add", utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(fu.Add), policies)
	calls := 0
	addContext := cleanupContext(addMetadata, &calls)
	addHandle, err := addContext.ArithmeticFunction(fu.Add, types)
	require.NoError(t, err)
	add, err := expressions.NewCallExpression(addContext, addHandle, []expressions.Expression{one, one})
	require.NoError(t, err)
	comparisonMetadata := functions.NewFunctionMetadata(functions.NewFunctionSignature(types, semantics.BoolType), "equal", utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(fu.Equal), policies)
	ctx := cleanupContext(comparisonMetadata, &calls)
	handle, err := ctx.ComparisonFunction(fu.Equal, semantics.Int64Type, semantics.Int64Type)
	require.NoError(t, err)
	comparison, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{add, one})
	require.NoError(t, err)
	tree := rewriter.NewExpressionTreeRewriter[struct{}](NewBooleanCleanupRewriter(ctx))
	root := flattenLogical(t, expressions.And, comparison, no)
	result, err := tree.Rewrite(root, struct{}{})
	require.NoError(t, err)
	require.True(t, result.Equal(no))
	opaque := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.5}}}, semantics.BoolType, "sampling")
	root = flattenLogical(t, expressions.And, flattenLogical(t, expressions.Or, opaque, comparison), no)
	result, err = tree.Rewrite(root, struct{}{})
	require.NoError(t, err)
	require.Same(t, root, result)
	require.Zero(t, calls)
}

type cleanupObserver struct {
	*BooleanCleanupRewriter
	visits int
}

func (r *cleanupObserver) RewriteExpression(_ expressions.Expression, _ struct{}, _ *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	r.visits++
	return utils.Optional[expressions.Expression]{}, nil
}

// Returning a rebuilt local miss must not trigger a second descent through shared occurrences.
func TestBooleanCleanupTraversal(t *testing.T) {
	ctx := fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil)
	rule := &cleanupObserver{BooleanCleanupRewriter: NewBooleanCleanupRewriter(ctx)}
	rule.Fallback = rule
	ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: semantics.BoolType.Kind()}, semantics.BoolType, "flag")
	root := flattenLogical(t, expressions.And, ref, ref)
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(root, struct{}{})
	require.NoError(t, err)
	require.Same(t, root, result)
	require.Equal(t, 2, rule.visits)
}

func TestBooleanCleanupArrayElementTypes(t *testing.T) {
	for _, value := range []*semantics.Value{
		semantics.NewBool(semantics.BoolType, true),
		semantics.NewFloat(semantics.Float64Type, 1.5),
		semantics.NewVarChar(semantics.NewVarCharType(nil, false), "a"),
	} {
		for _, builtin := range []fu.BuiltInFunctionName{fu.BuiltInArrayContains, fu.BuiltInArrayContainsAny} {
			t.Run(value.Type().String()+"/"+string(builtin), func(t *testing.T) {
				array := semantics.NewArrayType(value.Type(), false)
				input := expressions.NewLiteralExpression(semantics.NewArray(array, []*semantics.Value{value}))
				candidate := expressions.NewLiteralExpression(value)
				if builtin == fu.BuiltInArrayContainsAny {
					candidate = input
				}
				types := []*semantics.Type{array, candidate.Type()}
				metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature(types, semantics.BoolType), "contains", utils.Some(builtin), utils.Optional[fu.OperatorType]{}, []fu.NullPolicy{fu.PropagateNull, fu.NullPolicyUnspecified})
				calls := 0
				ctx := cleanupContext(metadata, &calls)
				handle, err := ctx.LookupBuiltInFunction(builtin, types)
				require.NoError(t, err)
				call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{input, candidate})
				require.NoError(t, err)
				no := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, false))
				root := flattenLogical(t, expressions.And, call, no)
				result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewBooleanCleanupRewriter(ctx)).Rewrite(root, struct{}{})
				require.NoError(t, err)
				require.True(t, result.Equal(no))
				require.Zero(t, calls)
			})
		}
	}
}
