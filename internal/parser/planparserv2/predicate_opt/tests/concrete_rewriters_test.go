package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	cr "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter"
	folding "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/folding_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type compositionEnvironment func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error)

func (f compositionEnvironment) Lookup(reference *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	return f(reference)
}

var missingCompositionInput = compositionEnvironment(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	return utils.Optional[*semantics.Value]{}, nil
})

// Explicit schedules are test inputs, not a production pipeline or fixpoint policy.
func composeConcrete(t *testing.T, node expressions.Expression, ctx *fc.FunctionContext, groupingFirst bool) expressions.Expression {
	t.Helper()
	normalization := cr.NewArrayContainsNormalizationRewriter()
	grouping := cr.NewArrayContainmentGroupingRewriter()
	rules := []rewriter.ExpressionRewriter[struct{}]{cr.NewLogicalFlatteningRewriter(), normalization, grouping}
	if groupingFirst {
		rules[1], rules[2] = grouping, normalization
	}
	for _, rule := range rules {
		result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(node, struct{}{})
		require.NoError(t, err)
		require.True(t, result.Type().Equal(node.Type()))
		node = result
	}
	rule := folding.NewFoldingRewriter(interpreter.NewExpressionInterpreterWithFunctionContext(ctx), false)
	folded, err := rewriter.NewExpressionTreeRewriter[interpreter.Environment](rule).Rewrite(node, missingCompositionInput)
	require.NoError(t, err)
	require.True(t, folded.Type().Equal(node.Type()))
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](cr.NewBooleanCleanupRewriter(ctx)).Rewrite(folded, struct{}{})
	require.NoError(t, err)
	require.True(t, result.Type().Equal(node.Type()))
	return result
}

// Imported scalar predicates compose with all five passes while a complete MatchExpr remains sealed and owned.
func TestConcreteRewriteNativeRoundTrip(t *testing.T) {
	ctx := fc.NewFunctionContext(fc.NewFunctionCatalog([]declarations.FunctionDeclaration{arithmeticDeclaration("gt", fu.GreaterThan, semantics.Int64Type, semantics.Int64Type, semantics.BoolType), arithmeticDeclaration("add", fu.Add, semantics.Int64Type, semantics.Int64Type, semantics.Int64Type)}), nil)
	translator := compositionTranslator(t, ctx, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64, Nullable: true})
	yes := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	and := func(left, right *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: left, Right: right}}}
	}
	not := func(child *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: child}}}
	}
	comparison := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true}, Op: planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, 18).GetGenericValue()}}}
	match := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchExact, Count: 2, Predicate: yes}}}
	source := and(and(comparison, yes), and(match, not(not(yes))))
	snapshot := proto.Clone(source)
	original, err := translator.FromExpr(source, semantics.BoolType)
	require.NoError(t, err)
	for _, groupingFirst := range []bool{false, true} {
		result := composeConcrete(t, original, ctx, groupingFirst)
		require.Equal(t, 2, result.ChildCount())
		require.Same(t, original.ChildAt(1).ChildAt(0), result.ChildAt(1))
		native, err := result.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(and(comparison, match), native))
		imported, err := translator.FromExpr(native, result.Type())
		require.NoError(t, err)
		require.True(t, imported.Type().Equal(result.Type()))
		require.True(t, result.ChildAt(0).Equal(imported.ChildAt(0)))
		exported, err := imported.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(native, exported))
		native = proto.Clone(native).(*planpb.Expr)
		native.GetBinaryExpr().Right.GetMatchExpr().Predicate.Reset()
		native.GetBinaryExpr().Left.GetUnaryRangeExpr().Value.Reset()
		again, err := result.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(exported, again))
	}
	// Semantic rewriting success does not imply that every computed comparison can be exported.
	expanded, err := rewriter.NewExpressionTreeRewriter[struct{}](&nestedIdentityRule{context: ctx}).Rewrite(original, struct{}{})
	require.NoError(t, err)
	unsupported := composeConcrete(t, expanded, ctx, false)
	failed, err := unsupported.ToExpr()
	require.Nil(t, failed)
	var encoding *expressions.ExpressionError
	require.ErrorAs(t, err, &encoding)
	require.Equal(t, expressions.UnsupportedExpression, encoding.Category())
	untouched, err := original.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(snapshot, untouched))
	require.True(t, proto.Equal(snapshot, source))
}

// Constructed array calls normalize/group before export; native containment re-import deliberately becomes opaque.
func TestConcreteArrayComposition(t *testing.T) {
	array := semantics.NewArrayType(semantics.Int64Type, false)
	var entries []declarations.FunctionDeclaration
	var implementations []fc.ImplementationRegistration
	executions := 0
	for _, name := range []fu.BuiltInFunctionName{fu.BuiltInArrayContains, fu.BuiltInArrayContainsAny} {
		second := semantics.Int64Type
		if name == fu.BuiltInArrayContainsAny {
			second = array
		}
		metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{array, second}, semantics.BoolType), string(name), utils.Some(name), utils.Optional[fu.OperatorType]{}, []fu.NullPolicy{fu.PropagateNull, fu.NullPolicyUnspecified})
		declaration := functions.DeclarationFromMetadata(fu.NewFunctionName("composition", string(name)), metadata)
		entries = append(entries, declaration)
		implementations = append(implementations, fc.ImplementationRegistration{Name: declaration.Name, Signature: declaration.Signature, Implementation: func(args []*semantics.Value) (*semantics.Value, error) {
			executions++
			candidates := []*semantics.Value{args[1]}
			if name == fu.BuiltInArrayContainsAny {
				candidates = args[1].Elements()
			}
			found := false
			for _, item := range args[0].Elements() {
				for _, candidate := range candidates {
					found = found || item.Integer() == candidate.Integer()
				}
			}
			return semantics.NewBool(semantics.BoolType, found), nil
		}})
	}
	ctx := fc.NewFunctionContext(fc.NewFunctionCatalog(entries), implementations)
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true}
	ref := expressions.NewReferenceExpression(column, array.WithNullability(true), "values")
	lit := func(value *semantics.Value) *expressions.LiteralExpression {
		node := expressions.NewLiteralExpression(value)
		return node
	}
	logical := func(op expressions.LogicalOperator, args ...expressions.Expression) *expressions.LogicalExpression {
		node := expressions.NewLogicalExpression(op, args)
		return node
	}
	exclusion := func(name fu.BuiltInFunctionName, value *semantics.Value) expressions.Expression {
		candidate := lit(value)
		handle, err := ctx.LookupBuiltInFunction(name, []*semantics.Type{ref.Type(), candidate.Type()})
		require.NoError(t, err)
		call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{ref, candidate})
		require.NoError(t, err)
		return logical(expressions.Not, call)
	}
	one, two := semantics.NewInteger(semantics.Int64Type, 1), semantics.NewInteger(semantics.Int64Type, 2)
	first := exclusion(fu.BuiltInArrayContainsAny, semantics.NewArray(array, []*semantics.Value{two}))
	source := logical(expressions.And, first, logical(expressions.And, lit(semantics.NewBool(semantics.BoolType, true)), exclusion(fu.BuiltInArrayContains, one), exclusion(fu.BuiltInArrayContains, two)))
	snapshot, err := source.ToExpr()
	require.NoError(t, err)
	translator := compositionTranslator(t, ctx, &schemapb.FieldSchema{FieldID: 100, Name: "values", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true})
	for _, groupingFirst := range []bool{false, true} {
		before := executions
		result := composeConcrete(t, source, ctx, groupingFirst)
		require.Equal(t, before, executions)
		require.Equal(t, expressions.Not, result.(*expressions.LogicalExpression).Operator())
		payload := result.ChildAt(0).ChildAt(1).(*expressions.LiteralExpression).Value()
		require.Equal(t, 2, payload.ElementCount())
		for j, want := range []int64{2, 1} {
			require.Equal(t, want, payload.ElementAt(j).Integer())
		}
		evaluator := interpreter.NewExpressionInterpreter()
		for _, items := range [][]*semantics.Value{nil, {}, {one}, {two}, {semantics.NewInteger(semantics.Int64Type, 3)}} {
			bound := semantics.NewNull(ref.Type())
			if items != nil {
				bound = semantics.NewArray(ref.Type(), items)
			}
			env := compositionEnvironment(func(r *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
				require.True(t, ref.Equal(r))
				return utils.Some(bound), nil
			})
			originalValue, err := evaluator.Evaluate(source, env)
			require.NoError(t, err)
			rewrittenValue, err := evaluator.Evaluate(result, env)
			require.NoError(t, err)
			require.True(t, originalValue.Equal(rewrittenValue))
			if items == nil {
				require.True(t, rewrittenValue.IsNull())
			} else {
				want := true
				for _, v := range items {
					if v.Integer() == 1 || v.Integer() == 2 {
						want = false
					}
				}
				require.Equal(t, want, rewrittenValue.Bool())
			}
		}
		native, err := result.ToExpr()
		require.NoError(t, err)
		imported, err := translator.FromExpr(native, result.Type())
		require.NoError(t, err)
		require.True(t, imported.Type().Equal(result.Type()))
		require.Equal(t, expressions.CallKind, imported.ChildAt(0).Kind())
		again, err := imported.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(native, again))
	}
	untouched, err := source.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(snapshot, untouched))
}

// Build translation services through the public constructor with an authoritative schema.
func compositionTranslator(t *testing.T, ctx *fc.FunctionContext, fields ...*schemapb.FieldSchema) *translation.Translator {
	t.Helper()
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: fields})
	require.NoError(t, err)
	return translation.NewTranslator(schema, ctx)
}

// Register exact operand domains and native promotion without evaluator implementations.
func arithmeticDeclaration(name string, operator fu.OperatorType, left, right, result *semantics.Type) declarations.FunctionDeclaration {
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{left, right}, result), name,
		utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(operator), []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull})
	return functions.DeclarationFromMetadata(fu.NewFunctionName("test", name), metadata)
}

type nestedIdentityRule struct {
	rewriter.BaseExpressionRewriter[struct{}]
	context *fc.FunctionContext
}

// Adding integer zero preserves the value but creates a comparison shape outside native export coverage.
func (r *nestedIdentityRule) RewriteReference(node *expressions.ReferenceExpression, _ struct{}, _ *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	zero := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 0))
	handle, err := r.context.ArithmeticFunction(fu.Add, []*semantics.Type{node.Type(), zero.Type()})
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
