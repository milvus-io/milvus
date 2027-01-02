package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	cr "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/scoped_contextual_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Trusted integer implementations support independent interpretation and count optimization-time evaluation.
func scopedCompositionContext(evaluations *int) *fc.FunctionContext {
	var entries []declarations.FunctionDeclaration
	var implementations []fc.ImplementationRegistration
	for _, op := range []fu.OperatorType{fu.Equal, fu.GreaterThan, fu.Add} {
		result := semantics.BoolType
		if op == fu.Add {
			result = semantics.Int64Type
		}
		declaration := arithmeticDeclaration(map[fu.OperatorType]string{fu.Equal: "eq", fu.GreaterThan: "gt", fu.Add: "add"}[op], op, semantics.Int64Type, semantics.Int64Type, result)
		entries = append(entries, declaration)
		implementations = append(implementations, fc.ImplementationRegistration{Name: declaration.Name, Signature: declaration.Signature, Implementation: func(args []*semantics.Value) (*semantics.Value, error) {
			*evaluations++
			left, right := args[0].Integer(), args[1].Integer()
			if op == fu.Add {
				return semantics.NewInteger(semantics.Int64Type, left+right), nil
			}
			value := left == right
			if op == fu.GreaterThan {
				value = left > right
			}
			return semantics.NewBool(semantics.BoolType, value), nil
		}})
	}
	return fc.NewFunctionContext(fc.NewFunctionCatalog(entries), implementations)
}

// Each call schedules one public traversal and checks the complete result Type.
func scopedPass(t *testing.T, source expressions.Expression, rule rewriter.ExpressionRewriter[struct{}]) expressions.Expression {
	t.Helper()
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(source, struct{}{})
	require.NoError(t, err)
	require.True(t, source.Type().Equal(result.Type()), expressions.PrettyPrint(result))
	return result
}

// Explicit contextual, flattening and cleanup passes preserve three-valued truth and remain stable on repetition.
func TestScopedComposition(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		typ := semantics.Int64Type.WithNullability(nullable)
		t.Run(typ.String(), func(t *testing.T) {
			evaluations := 0
			ctx := scopedCompositionContext(&evaluations)
			ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: typ.Kind(), Nullable: nullable}, typ, "x")
			literal := func(n int64) expressions.Expression {
				return expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, n))
			}
			inPredicate := func(values ...int64) expressions.Expression {
				args := []expressions.Expression{ref}
				for _, n := range values {
					args = append(args, literal(n))
				}
				return expressions.NewSpecialFormExpression(expressions.In, args)
			}
			logical := func(op expressions.LogicalOperator, args ...expressions.Expression) expressions.Expression {
				return expressions.NewLogicalExpression(op, args)
			}
			guard, broad := inPredicate(1), inPredicate(1, 2)
			contradiction := logical(expressions.Not, guard)
			for _, reverse := range []bool{false, true} {
				first, second := guard, broad
				if reverse {
					first, second = second, first
				}
				cases := []struct {
					name   string
					source expressions.Expression
					want   func(int64) bool
				}{
					{"redundancy", logical(expressions.And, first, logical(expressions.And, second, broad)), func(n int64) bool { return n == 1 }},
					{"contradiction", logical(expressions.And, first, logical(expressions.And, second, contradiction)), func(int64) bool { return false }},
					{"boundaries", logical(expressions.Or, logical(expressions.And, first, second), logical(expressions.Not, logical(expressions.And, first, second))), func(int64) bool { return true }},
				}
				for _, tc := range cases {
					t.Run(tc.name+map[bool]string{false: "/forward", true: "/reverse"}[reverse], func(t *testing.T) {
						snapshot, err := tc.source.ToExpr()
						require.NoError(t, err)
						before := evaluations
						rule := scoped.NewScopedContextualRewriter(ctx)
						accepted := scopedPass(t, tc.source, rule)
						flattened := scopedPass(t, accepted, cr.NewLogicalFlatteningRewriter())
						cleaned := scopedPass(t, flattened, cr.NewBooleanCleanupRewriter(ctx))
						repeated := scopedPass(t, cleaned, rule)
						repeated = scopedPass(t, repeated, cr.NewLogicalFlatteningRewriter())
						repeated = scopedPass(t, repeated, cr.NewBooleanCleanupRewriter(ctx))
						stable := scopedPass(t, repeated, rule)
						stable = scopedPass(t, stable, cr.NewLogicalFlatteningRewriter())
						stable = scopedPass(t, stable, cr.NewBooleanCleanupRewriter(ctx))
						require.True(t, repeated.Equal(stable), expressions.PrettyPrint(stable))
						require.Equal(t, before, evaluations)
						if tc.name == "redundancy" {
							require.True(t, guard.Equal(repeated), expressions.PrettyPrint(repeated))
							require.Equal(t, 2, accepted.ChildCount()) // Scoped rewriting preserves the nested AND.
							if nullable || reverse {
								require.Equal(t, 3, flattened.ChildCount()) // Flattening leaves neutral literals for cleanup.
							} else {
								require.Equal(t, 2, flattened.ChildCount()) // A nonnullable proof can replace the entire target AND.
							}
						}
						evaluator := interpreter.NewExpressionInterpreterWithFunctionContext(ctx)
						inputs := []*semantics.Value{}
						for _, n := range []int64{0, 1, 2, 3} {
							inputs = append(inputs, semantics.NewInteger(typ, n))
						}
						if nullable {
							inputs = append(inputs, semantics.NewNull(typ))
						}
						for _, value := range inputs {
							env := compositionEnvironment(func(r *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
								require.True(t, ref.Equal(r))
								return utils.Some(value), nil
							})
							for _, stage := range []expressions.Expression{tc.source, accepted, flattened, cleaned, repeated} {
								got, err := evaluator.Evaluate(stage, env)
								require.NoError(t, err)
								require.Equal(t, value.IsNull(), got.IsNull(), expressions.PrettyPrint(stage))
								if !value.IsNull() {
									require.Equal(t, tc.want(value.Integer()), got.Bool(), expressions.PrettyPrint(stage))
								}
							}
						}
						unchanged, err := tc.source.ToExpr()
						require.NoError(t, err)
						require.True(t, proto.Equal(snapshot, unchanged))
					})
				}
			}
		})
	}
}

// Native import/export retains sealed opaque siblings and ownership while unsupported arithmetic export stays a refusal.
func TestScopedNativeHandoff(t *testing.T) {
	evaluations := 0
	ctx := scopedCompositionContext(&evaluations)
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "x", DataType: schemapb.DataType_Int64, Nullable: true}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 102, Name: "items", Fields: []*schemapb.FieldSchema{{
			FieldID: 101, Name: "items[vec]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector,
			ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
		}}}},
	})
	require.NoError(t, err)
	translator := translation.NewTranslator(schema, ctx)
	comparison := func(n int64) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true}, Op: planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, n).GetGenericValue()}}}
	}
	and := func(left, right *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: left, Right: right}}}
	}
	elementNull := &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_FloatVector, ElementType: schemapb.DataType_FloatVector, IsElementLevel: true, Nullable: true}, Op: planpb.NullExpr_IsNull}}}
	match := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchExact, Count: 2, Predicate: elementNull}}}
	source := and(and(comparison(1), comparison(0)), match)
	snapshot := proto.Clone(source)
	original, err := translator.FromExpr(source, semantics.BoolTypeNullable)
	require.NoError(t, err)
	accepted := scopedPass(t, original, scoped.NewScopedContextualRewriter(ctx))
	flattened := scopedPass(t, accepted, cr.NewLogicalFlatteningRewriter())
	cleaned := scopedPass(t, flattened, cr.NewBooleanCleanupRewriter(ctx))
	require.Same(t, original.ChildAt(1), cleaned.ChildAt(1))
	require.Equal(t, expressions.OpaqueKind, cleaned.ChildAt(1).Kind())
	native, err := cleaned.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(and(comparison(1), match), native))
	require.Same(t, match, native.GetBinaryExpr().Right)
	imported, err := translator.FromExpr(native, cleaned.Type())
	require.NoError(t, err)
	require.True(t, cleaned.Type().Equal(imported.Type()))
	require.True(t, cleaned.ChildAt(0).Equal(imported.ChildAt(0)))
	require.False(t, cleaned.ChildAt(1).Equal(imported.ChildAt(1))) // Import creates a fresh opaque occurrence.
	again, err := imported.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(native, again))
	proto.Clone(native).(*planpb.Expr).GetBinaryExpr().Right.GetMatchExpr().Predicate.Reset()
	owned, err := cleaned.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(again, owned))
	untouched, err := original.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(snapshot, untouched))
	require.True(t, proto.Equal(snapshot, source))
	source.GetBinaryExpr().Left.Reset()
	untouched, err = original.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(snapshot, untouched))
	expanded, err := rewriter.NewExpressionTreeRewriter[struct{}](&nestedIdentityRule{context: ctx}).Rewrite(original, struct{}{})
	require.NoError(t, err)
	retained := scopedPass(t, expanded, scoped.NewScopedContextualRewriter(ctx))
	require.Same(t, expanded, retained)
	failed, err := retained.ToExpr()
	require.Nil(t, failed)
	var encoding *expressions.ExpressionError
	require.ErrorAs(t, err, &encoding)
	require.Equal(t, expressions.UnsupportedExpression, encoding.Category())
	require.Zero(t, evaluations)
}

// A late IN lookup failure discards earlier tentative replacements and leaves the same rule reusable.
func TestScopedLateFailureAndRetry(t *testing.T) {
	evaluations := 0
	ctx := scopedCompositionContext(&evaluations)
	ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}, semantics.Int64Type, "x")
	one := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	handle, err := ctx.ComparisonFunction(fu.Equal, ref.Type(), one.Type())
	require.NoError(t, err)
	guard, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{ref, one})
	require.NoError(t, err)
	// The catalog admits integer equality but deliberately has no Boolean equality for this IN.
	late := expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{guard, expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))})
	source := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{guard, guard, late})
	snapshot := expressions.PrettyPrint(source)
	tree := rewriter.NewExpressionTreeRewriter[struct{}](scoped.NewScopedContextualRewriter(ctx))
	for attempt := 0; attempt < 2; attempt++ {
		result, err := tree.Rewrite(source, struct{}{})
		require.Nil(t, result)
		var lookup *fc.CatalogError
		require.ErrorAs(t, err, &lookup)
		require.Equal(t, fc.UnsupportedLookup, lookup.Category())
		require.Equal(t, snapshot, expressions.PrettyPrint(source))
		require.Same(t, guard, source.ChildAt(1))
		clean := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{guard, guard})
		result, err = tree.Rewrite(clean, struct{}{})
		require.NoError(t, err)
		require.Same(t, guard, result.ChildAt(0))
		require.True(t, result.ChildAt(1).(*expressions.LiteralExpression).Value().Bool())
	}
	require.Zero(t, evaluations)
}
