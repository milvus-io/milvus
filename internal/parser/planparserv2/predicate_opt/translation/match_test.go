package translation

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestMatchTranslationScopes(t *testing.T) {
	tr := elementTranslator(t, schemapb.DataType_Int64)
	column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, ElementType: schemapb.DataType_Int64, IsElementLevel: true}
	atom := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, 10).GetGenericValue()}}}
	body := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: atom, Right: atom}}}
	var previous *expressions.FieldScopeId
	for _, mode := range []planpb.MatchType{planpb.MatchType_MatchAny, planpb.MatchType_MatchAll, planpb.MatchType_MatchLeast, planpb.MatchType_MatchMost, planpb.MatchType_MatchExact} {
		source := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: mode, Count: 2, Predicate: body}}}
		source.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
		source.GetMatchExpr().ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x02})
		root := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: source, Right: source}}}
		snapshot := proto.Clone(root)
		result, err := tr.FromExpr(root, nil)
		require.NoError(t, err)
		left := result.ChildAt(0).(*expressions.MatchExpression)
		right := result.ChildAt(1).(*expressions.MatchExpression)
		require.NotSame(t, left.FieldScopeId(), right.FieldScopeId())
		if previous != nil {
			require.NotSame(t, previous, left.FieldScopeId())
		}
		previous = left.FieldScopeId()
		for _, match := range []*expressions.MatchExpression{left, right} {
			require.Same(t, match.FieldScopeId(), match.Predicate().ChildAt(0).ChildAt(0).(*expressions.ReferenceExpression).FieldScopeId())
			require.True(t, match.Predicate().ChildAt(0).ChildAt(0).Equal(match.Predicate().ChildAt(1).ChildAt(0)))
		}
		exported, err := result.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(snapshot, exported))
		require.True(t, proto.Equal(snapshot, root))
	}
}

func TestMatchUnsupportedBodyFallback(t *testing.T) {
	tr := elementTranslator(t, schemapb.DataType_Int8)
	column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int8, ElementType: schemapb.DataType_Int8, IsElementLevel: true}
	outOfRange := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_Equal, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 200}}}}}
	check := func(tr *Translator, body *planpb.Expr) {
		t.Helper()
		source := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", Predicate: body}}}
		result, err := tr.FromExpr(source, nil)
		require.NoError(t, err)
		require.Equal(t, expressions.OpaqueKind, result.Kind())
		exported, err := result.ToExpr()
		require.NoError(t, err)
		require.Same(t, source, exported)
	}
	check(tr, outOfRange)
	nulls := elementNullTranslator(t)
	for _, op := range []planpb.NullExpr_NullOp{planpb.NullExpr_IsNull, planpb.NullExpr_IsNotNull} {
		check(nulls, elementNull(102, schemapb.DataType_FloatVector, op))
		check(nulls, elementNull(103, schemapb.DataType_Array, op))
	}
}

func TestMatchOpaqueBody(t *testing.T) {
	tr := elementTranslator(t, schemapb.DataType_Int64)
	body := &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, ElementType: schemapb.DataType_Int64, IsElementLevel: true}}}}
	source := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchAny, Predicate: body}}}
	result, err := tr.FromExpr(source, nil)
	require.NoError(t, err)
	require.Equal(t, expressions.MatchKind, result.Kind())
	require.Equal(t, expressions.OpaqueKind, result.ChildAt(0).Kind())
	exported, err := result.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(source, exported))
	require.Same(t, body, exported.GetMatchExpr().Predicate)
}
