package orchestration

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	extraction "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/fact_extraction"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/reconstruction"
	factoring "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/common_factoring_rewriter"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/scoped_contextual_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime/declarations"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func matchReference(scope *expressions.FieldScopeId) *expressions.ReferenceExpression {
	return expressions.NewScopedReferenceExpression(&planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, ElementType: schemapb.DataType_Int64, IsElementLevel: true}, semantics.Int64Type, "items[price]", scope)
}

func matchComparison(t *testing.T, ref *expressions.ReferenceExpression, op fu.OperatorType, value int64) expressions.Expression {
	t.Helper()
	ctx := runtime.SharedFunctionContext()
	literal := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, value))
	handle, err := ctx.ComparisonFunction(op, ref.Type(), literal.Type())
	require.NoError(t, err)
	call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{ref, literal})
	require.NoError(t, err)
	return call
}

func matchWrapper(body expressions.Expression, scope *expressions.FieldScopeId) *expressions.MatchExpression {
	source := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchAny}}}
	source.GetMatchExpr().ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	return expressions.NewMatchExpression(source, body, scope)
}

func TestMatchBodyRewriteSchedule(t *testing.T) {
	scope := new(expressions.FieldScopeId)
	ref := matchReference(scope)
	atom := func(op fu.OperatorType, value int64) expressions.Expression {
		return matchComparison(t, ref, op, value)
	}
	interval := func(lo, hi int64) expressions.Expression {
		return expressions.NewLogicalExpression(expressions.And, []expressions.Expression{atom(fu.GreaterThanOrEqual, lo), atom(fu.LessThanOrEqual, hi)})
	}
	for _, test := range []struct {
		name     string
		body     expressions.Expression
		expected expressions.Expression
	}{
		{"tight bounds", expressions.NewLogicalExpression(expressions.And, []expressions.Expression{atom(fu.GreaterThan, 10), atom(fu.GreaterThan, 20)}), atom(fu.GreaterThan, 20)},
		{"compact union", expressions.NewLogicalExpression(expressions.Or, []expressions.Expression{interval(4, 6), interval(0, 3), interval(8, 9)}), expressions.NewLogicalExpression(expressions.Or, []expressions.Expression{interval(0, 6), interval(8, 9)})},
		{"membership", expressions.NewLogicalExpression(expressions.Or, []expressions.Expression{atom(fu.Equal, 1), atom(fu.Equal, 3)}), expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{ref, expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1)), expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 3))})},
		{"constant body", expressions.NewLogicalExpression(expressions.And, []expressions.Expression{atom(fu.GreaterThan, 10), atom(fu.LessThan, 5)}), expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, false))},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := matchWrapper(test.body, scope)
			before, err := root.ToExpr()
			require.NoError(t, err)
			snapshot := proto.Clone(before)
			result, err := rewrite(root, runtime.SharedFunctionContext())
			require.NoError(t, err)
			require.NoError(t, expressions.CheckSanity(result))
			got := result.(*expressions.MatchExpression)
			require.Same(t, scope, got.FieldScopeId())
			require.True(t, test.expected.EquivalentConservatively(got.Predicate()), "got %s", got.Predicate())
			exported, err := got.ToExpr()
			require.NoError(t, err)
			require.Equal(t, before.GetMatchExpr().ProtoReflect().GetUnknown(), exported.GetMatchExpr().ProtoReflect().GetUnknown())
			again, err := root.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(snapshot, again))
			facts := extraction.NewScalarExtractor(runtime.SharedFunctionContext())
			_, exact := facts.Extract(root).Summary().Get()
			require.False(t, exact)
			bodySize := reconstruction.MeasureExpression(test.body)
			size := reconstruction.MeasureExpression(root)
			require.Equal(t, bodySize.NodeCount+1, size.NodeCount)
			require.Equal(t, bodySize.EstimatedOperations+1, size.EstimatedOperations)
		})
	}
}

func TestMatchSiblingScopeIsolation(t *testing.T) {
	leftScope, rightScope := new(expressions.FieldScopeId), new(expressions.FieldScopeId)
	left := matchWrapper(matchComparison(t, matchReference(leftScope), fu.GreaterThan, 10), leftScope)
	right := matchWrapper(matchComparison(t, matchReference(rightScope), fu.LessThan, 5), rightScope)
	root := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{left, right})
	result, err := rewrite(root, runtime.SharedFunctionContext())
	require.NoError(t, err)
	require.True(t, root.Equal(result))
	for _, candidate := range []expressions.Expression{root, result} {
		for _, child := range candidate.Children() {
			match := child.(*expressions.MatchExpression)
			hit := false
			for _, value := range []int64{3, 20} {
				call := match.Predicate().(*expressions.CallExpression)
				require.Same(t, match.FieldScopeId(), call.ChildAt(0).(*expressions.ReferenceExpression).FieldScopeId())
				bound := call.ChildAt(1).(*expressions.LiteralExpression).Value().Integer()
				op, present := call.Operator()
				require.True(t, present)
				switch op {
				case fu.GreaterThan:
					hit = hit || value > bound
				case fu.LessThan:
					hit = hit || value < bound
				default:
					t.Fatalf("unexpected comparison %v", op)
				}
			}
			require.True(t, hit, "each ANY must independently match [3,20]")
		}
	}
	// Contextual substitution reaches repeated references within one body.
	ref := matchReference(leftScope)
	weak := matchComparison(t, ref, fu.GreaterThan, 10)
	body := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{matchComparison(t, ref, fu.GreaterThan, 20), weak})
	typed := matchWrapper(body, leftScope)
	rewritten, err := rewriter.NewExpressionTreeRewriter[struct{}](scoped.NewScopedContextualRewriter(runtime.SharedFunctionContext())).Rewrite(typed, struct{}{})
	require.NoError(t, err)
	require.True(t, rewritten.(*expressions.MatchExpression).Predicate().ChildAt(1).(*expressions.LiteralExpression).Value().Bool())
	// An opaque element body must survive a rewrite of the document predicate.
	nativeBody, err := right.Predicate().ToExpr()
	require.NoError(t, err)
	opaque := expressions.NewOpaqueExpression(nativeBody, semantics.BoolType, "element body")
	filter := expressions.NewElementFilterExpression(opaque, typed, "items", new(expressions.FieldScopeId))
	updated, err := rewrite(filter, runtime.SharedFunctionContext())
	require.NoError(t, err)
	got := updated.(*expressions.ElementFilterExpression)
	require.Same(t, opaque, got.ElementExpr())
	require.Same(t, leftScope, got.Predicate().(*expressions.MatchExpression).FieldScopeId())
	require.True(t, body.ChildAt(0).Equal(got.Predicate().(*expressions.MatchExpression).Predicate()))
}

func TestMatchBodyFactoring(t *testing.T) {
	scope := new(expressions.FieldScopeId)
	ref := matchReference(scope)
	column := ref.ColumnInfo()
	column.FieldId = 102
	second := expressions.NewScopedReferenceExpression(column, ref.Type(), "items[quantity]", scope)
	column.FieldId = 103
	third := expressions.NewScopedReferenceExpression(column, ref.Type(), "items[rating]", scope)
	a := matchComparison(t, ref, fu.GreaterThan, 10)
	b := matchComparison(t, second, fu.Equal, 2)
	c := matchComparison(t, third, fu.Equal, 3)
	body := expressions.NewLogicalExpression(expressions.Or, []expressions.Expression{
		expressions.NewLogicalExpression(expressions.And, []expressions.Expression{a, b}),
		expressions.NewLogicalExpression(expressions.And, []expressions.Expression{a, c}),
	})
	root := matchWrapper(body, scope)
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](factoring.NewCommonFactoringRewriter(runtime.SharedFunctionContext())).Rewrite(root, struct{}{})
	require.NoError(t, err)
	expected := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{a, expressions.NewLogicalExpression(expressions.Or, []expressions.Expression{b, c})})
	require.True(t, expected.EquivalentConservatively(result.(*expressions.MatchExpression).Predicate()))
	require.Same(t, scope, result.(*expressions.MatchExpression).FieldScopeId())
}

func elementNullSchema(t *testing.T, parentNullable bool) *typeutil.SchemaHelper {
	t.Helper()
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 100, Name: "items", Nullable: parentNullable,
			Fields: []*schemapb.FieldSchema{{
				FieldID: 101, Name: "items[price]", DataType: schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int64, Nullable: parentNullable, ElementNullable: true,
			}},
		}},
	})
	require.NoError(t, err)
	return schema
}

func priceNull(op planpb.NullExpr_NullOp) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, ElementType: schemapb.DataType_Int64, IsElementLevel: true, Nullable: true},
		Op:         op,
	}}}
}

func checkElementNullOptimization(t *testing.T, wrap func(*planpb.Expr) *planpb.Expr) {
	t.Helper()
	for _, tc := range []struct {
		name        string
		input, want planpb.NullExpr_NullOp
		negate      bool
	}{
		{"null", planpb.NullExpr_IsNull, planpb.NullExpr_IsNull, false},
		{"not null", planpb.NullExpr_IsNotNull, planpb.NullExpr_IsNotNull, false},
		{"negated null", planpb.NullExpr_IsNull, planpb.NullExpr_IsNotNull, true},
		{"negated not null", planpb.NullExpr_IsNotNull, planpb.NullExpr_IsNull, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, parentNullable := range []bool{false, true} {
				schema := elementNullSchema(t, parentNullable)
				body := priceNull(tc.input)
				if tc.negate {
					body = &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: body}}}
				}
				source, want := wrap(body), wrap(priceNull(tc.want))
				before := proto.Clone(source)
				var validated *planpb.Expr
				calls := 0
				validate := func(candidate *planpb.Expr) error {
					calls++
					validated = candidate
					require.True(t, proto.Equal(want, candidate), "want %s, got %s", want, candidate)
					return nil
				}
				got, err := Optimize(source, schema, validate)
				require.NoError(t, err)
				require.Equal(t, 1, calls)
				require.Same(t, validated, got)
				require.NotSame(t, source, got)
				require.True(t, proto.Equal(before, source))

				calls = 0
				fallback := Apply(source, schema, func(candidate *planpb.Expr) error {
					require.NoError(t, validate(candidate))
					return merr.ErrServiceInternal
				})
				require.Equal(t, 1, calls)
				require.Same(t, source, fallback)
				require.True(t, proto.Equal(before, source))
			}
		})
	}
}

func TestMatchElementLevelNullOptimization(t *testing.T) {
	checkElementNullOptimization(t, func(body *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{
			StructName: "items", MatchType: planpb.MatchType_MatchExact, Count: 2, Predicate: body,
		}}}
	})
}

// A mixed array can satisfy both ANYs; the two null tests are not contradictory.
func TestMatchElementLevelNullSiblingScopes(t *testing.T) {
	anyPrice := func(op planpb.NullExpr_NullOp) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{
			StructName: "items", MatchType: planpb.MatchType_MatchAny, Predicate: priceNull(op),
		}}}
	}
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
		Op: planpb.BinaryExpr_LogicalAnd, Left: anyPrice(planpb.NullExpr_IsNull), Right: anyPrice(planpb.NullExpr_IsNotNull),
	}}}
	before := proto.Clone(source)
	got, err := Optimize(source, elementNullSchema(t, true), func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	require.True(t, proto.Equal(before, got), "got %s", got)
	require.True(t, proto.Equal(before, source))
}

type priceBinding struct {
	scope *expressions.FieldScopeId
	value *semantics.Value
}

func (b priceBinding) Lookup(ref *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	if ref.FieldScopeId() != b.scope || ref.ColumnInfo().FieldId != 101 {
		return utils.Optional[*semantics.Value]{}, nil
	}
	return utils.Some(b.value), nil
}

func TestMatchElementLevelNullDisjunction(t *testing.T) {
	comparison := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, IsElementLevel: true, Nullable: true},
		Op:         planpb.OpType_NotEqual, Value: semantics.NewInteger(semantics.Int64Type, 1).GetGenericValue(),
	}}}
	source := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{
		StructName: "items", MatchType: planpb.MatchType_MatchAny,
		Predicate: &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
			Op: planpb.BinaryExpr_LogicalOr, Left: comparison, Right: priceNull(planpb.NullExpr_IsNull),
		}}},
	}}}
	// Use the runtime declaration and its NULL propagation policy, supplying
	// only the non-null integer evaluator missing from the optimizer catalog.
	decls := declarations.ScalarComparisonDeclarations()
	var implementations []fc.ImplementationRegistration
	for _, decl := range decls {
		if decl.DisplayName == "i64.ne" {
			implementations = append(implementations, fc.ImplementationRegistration{
				Name: decl.Name, Signature: decl.Signature,
				Implementation: func(args []*semantics.Value) (*semantics.Value, error) {
					return semantics.NewBool(semantics.BoolType, args[0].Integer() != args[1].Integer()), nil
				},
			})
		}
	}
	require.Len(t, implementations, 1)
	ctx := fc.NewFunctionContext(fc.NewFunctionCatalog(decls), implementations)
	root, err := translation.NewTranslator(elementNullSchema(t, false), ctx).FromExpr(source, semantics.BoolType)
	require.NoError(t, err)
	optimized, err := rewrite(root, ctx)
	require.NoError(t, err)
	eval := interpreter.NewExpressionInterpreter()
	for _, tree := range []expressions.Expression{root, optimized} {
		match := tree.(*expressions.MatchExpression)
		body := match.Predicate().(*expressions.LogicalExpression)
		require.Equal(t, expressions.Or, body.Operator())
		require.Equal(t, 2, body.ChildCount())
		nullTest := body.ChildAt(1).(*expressions.SpecialFormExpression)
		require.Equal(t, expressions.IsNull, nullTest.Form())
		for _, tc := range []struct {
			value *semantics.Value
			want  bool
		}{
			{semantics.NewNull(semantics.Int64TypeNullable), true},
			{semantics.NewInteger(semantics.Int64TypeNullable, 1), false},
			{semantics.NewInteger(semantics.Int64TypeNullable, 2), true},
		} {
			env := priceBinding{match.FieldScopeId(), tc.value}
			cmp, err := eval.Evaluate(body.ChildAt(0), env)
			require.NoError(t, err)
			require.Equal(t, tc.value.IsNull(), cmp.IsNull())
			if !cmp.IsNull() {
				require.Equal(t, tc.want, cmp.Bool())
			}
			// The interpreter does not implement IS NULL. Bind only that leaf
			// from its operand's validity, leaving the original comparison and OR.
			operand, err := eval.Evaluate(nullTest.ChildAt(0), env)
			require.NoError(t, err)
			require.Same(t, tc.value, operand)
			bound, err := body.WithChildren([]expressions.Expression{
				body.ChildAt(0), expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, operand.IsNull())),
			})
			require.NoError(t, err)
			result, err := eval.Evaluate(bound, env)
			require.NoError(t, err)
			require.False(t, result.IsNull())
			require.Equal(t, tc.want, result.Bool())
		}
	}
}
