package translation

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Translate the element body and optional document predicate in separate scopes.
func TestElementFilterExpression(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64}, &schemapb.FieldSchema{FieldID: 101, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64})
	translator.functions = comparisonContext(functionutils.GreaterThan, semantics.Int64Type)
	element := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, IsElementLevel: true},
		Op:         planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, 50).GetGenericValue(),
	}}}
	document := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64},
		Op:         planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, 15).GetGenericValue(),
	}}}
	for _, test := range []struct {
		name   string
		source *planpb.Expr
	}{
		{"bare", &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{ElementExpr: element, StructName: "items"}}}},
		{"with predicate", &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{ElementExpr: element, StructName: "items", Predicate: document}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := proto.Clone(test.source).(*planpb.Expr)
			for _, expected := range []*semantics.Type{nil, semantics.BoolType, semantics.BoolTypeNullable} {
				result, err := translator.FromExpr(source, expected)
				require.NoError(t, err)
				require.Equal(t, expressions.ElementFilterKind, result.Kind())
				require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
				require.Equal(t, expressions.CallKind, result.ChildAt(0).Kind())
				filter := result.(*expressions.ElementFilterExpression)
				require.Equal(t, "items", filter.StructName())
				require.Same(t, filter.FieldScopeId(), filter.ElementExpr().ChildAt(0).(*expressions.ReferenceExpression).FieldScopeId())
				if test.name == "bare" {
					require.Equal(t, 1, result.ChildCount())
					require.Nil(t, filter.Predicate())
				} else {
					require.Equal(t, 2, result.ChildCount())
					require.Equal(t, expressions.CallKind, result.ChildAt(1).Kind())
					require.NotNil(t, filter.Predicate())
					require.Nil(t, filter.Predicate().ChildAt(0).(*expressions.ReferenceExpression).FieldScopeId())
				}
				exported, err := result.ToExpr()
				require.NoError(t, err)
				require.True(t, proto.Equal(source, exported))
				require.True(t, proto.Equal(source.GetElementFilterExpr().ElementExpr, exported.GetElementFilterExpr().ElementExpr))
				again, err := result.ToExpr()
				require.NoError(t, err)
				require.True(t, proto.Equal(exported, again))
			}
		})
	}
}

// Rebuilding retains child roles and accepts Boolean replacements.
func TestElementFilterExpressionWithChildren(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64})
	translator.functions = comparisonContext(functionutils.GreaterThan, semantics.Int64Type)
	element := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	source := &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{ElementExpr: element, StructName: "items"}}}
	result, err := translator.FromExpr(source, nil)
	require.NoError(t, err)
	filter := result.(*expressions.ElementFilterExpression)
	opaque := filter.ElementExpr()
	integer := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	boolean := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))

	for _, children := range [][]expressions.Expression{
		nil,
		{integer},
		{opaque, integer},
	} {
		rebuilt, err := result.WithChildren(children)
		require.Nil(t, rebuilt)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	}
	// Unchanged pointers reuse the receiver; adding a Boolean predicate rebuilds with the same name.
	same, err := result.WithChildren([]expressions.Expression{opaque})
	require.NoError(t, err)
	require.Same(t, result, same)
	rebuilt, err := result.WithChildren([]expressions.Expression{opaque, boolean})
	require.NoError(t, err)
	require.Equal(t, 2, rebuilt.ChildCount())
	require.Equal(t, "items", rebuilt.(*expressions.ElementFilterExpression).StructName())
	require.Equal(t, expressions.LiteralKind, rebuilt.ChildAt(1).Kind())
	if assertions.Enabled {
		require.Panics(t, func() { _, _ = translator.FromExpr(source, semantics.Int64Type) })
		require.Panics(t, func() { _, _ = translator.FromExpr(&planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{}}, nil) })
		require.Panics(t, func() {
			_, _ = translator.FromExpr(&planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{StructName: "items"}}}, nil)
		})
	}
}

func TestElementFilterTranslationScopeIsolation(t *testing.T) {
	tr := elementTranslator(t, schemapb.DataType_Int64)
	column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, IsElementLevel: true}
	body := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, 10).GetGenericValue()}}}
	source := &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{StructName: "items", ElementExpr: body, Predicate: &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchAny, Predicate: body}}}}}}
	var previous *expressions.FieldScopeId
	for i := 0; i < 2; i++ {
		result, err := tr.FromExpr(source, nil)
		require.NoError(t, err)
		filter := result.(*expressions.ElementFilterExpression)
		match := filter.Predicate().(*expressions.MatchExpression)
		require.NotSame(t, filter.FieldScopeId(), match.FieldScopeId())
		if previous != nil {
			require.NotSame(t, previous, filter.FieldScopeId())
		}
		previous = filter.FieldScopeId()
		elementRef := filter.ElementExpr().ChildAt(0).(*expressions.ReferenceExpression)
		matchRef := match.Predicate().ChildAt(0).(*expressions.ReferenceExpression)
		require.Same(t, filter.FieldScopeId(), elementRef.FieldScopeId())
		require.Same(t, match.FieldScopeId(), matchRef.FieldScopeId())
		require.False(t, elementRef.Equal(matchRef))
		exported, err := result.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(source, exported))
	}
}

func TestElementFilterUnsupportedBodyFallback(t *testing.T) {
	tr := elementTranslator(t, schemapb.DataType_Int8)
	column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int8, IsElementLevel: true}
	check := func(tr *Translator, body *planpb.Expr) {
		t.Helper()
		source := &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{StructName: "items", ElementExpr: body}}}
		result, err := tr.FromExpr(source, nil)
		require.NoError(t, err)
		require.Equal(t, expressions.ElementFilterKind, result.Kind())
		require.Equal(t, expressions.OpaqueKind, result.ChildAt(0).Kind())
		exported, err := result.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(source, exported))
		require.Same(t, body, exported.GetElementFilterExpr().ElementExpr)
	}
	for _, body := range []*planpb.Expr{
		{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_Equal, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 200}}}}},
		{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: column}}},
	} {
		check(tr, body)
	}
	nulls := elementNullTranslator(t)
	for _, op := range []planpb.NullExpr_NullOp{planpb.NullExpr_IsNull, planpb.NullExpr_IsNotNull} {
		check(nulls, elementNull(102, schemapb.DataType_FloatVector, op))
		check(nulls, elementNull(103, schemapb.DataType_Array, op))
	}
}

// Reusing the native body must not share a binding across the filter and sibling MATCHes.
func TestElementFilterAndMatchScalarNullScopes(t *testing.T) {
	tr := elementNullTranslator(t)
	for _, op := range []planpb.NullExpr_NullOp{planpb.NullExpr_IsNull, planpb.NullExpr_IsNotNull} {
		t.Run(op.String(), func(t *testing.T) {
			body := elementNull(101, schemapb.DataType_Int64, op)
			match := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchAny, Predicate: body}}}
			source := &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{
				StructName: "items", ElementExpr: body,
				Predicate: &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: match, Right: match}}},
			}}}
			before := proto.Clone(source)
			result, err := tr.FromExpr(source, nil)
			require.NoError(t, err)
			seen := make(map[*expressions.FieldScopeId]bool)
			check := func(expr expressions.Expression, scope *expressions.FieldScopeId) {
				t.Helper()
				require.NotNil(t, scope)
				require.False(t, seen[scope])
				seen[scope] = true
				require.True(t, expr.Type().Equal(semantics.BoolType))
				if op == planpb.NullExpr_IsNotNull {
					require.Equal(t, expressions.LogicalKind, expr.Kind())
					require.Equal(t, expressions.Not, expr.(*expressions.LogicalExpression).Operator())
					expr = expr.ChildAt(0)
				}
				require.Equal(t, expressions.SpecialFormKind, expr.Kind())
				require.Equal(t, expressions.IsNull, expr.(*expressions.SpecialFormExpression).Form())
				require.True(t, expr.Type().Equal(semantics.BoolType))
				ref := expr.ChildAt(0).(*expressions.ReferenceExpression)
				require.True(t, ref.Type().Equal(semantics.Int64Type.WithNullability(true)))
				require.Same(t, scope, ref.FieldScopeId())
			}
			filter := result.(*expressions.ElementFilterExpression)
			check(filter.ElementExpr(), filter.FieldScopeId())
			for i := 0; i < 2; i++ {
				m := filter.Predicate().ChildAt(i).(*expressions.MatchExpression)
				check(m.Predicate(), m.FieldScopeId())
			}
			exported, err := result.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(before, exported))
			require.True(t, proto.Equal(before, source))
		})
	}
}
