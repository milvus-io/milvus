package translation

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Preserve nested AND/OR/NOT structure and derive parent nullability without imposing it on children.
func TestTranslateLogical(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64, Nullable: true})
	translator.functions = comparisonContext(functionutils.GreaterThan, semantics.Int64Type)
	comparison := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true},
		Op:         planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, 18).GetGenericValue(),
	}}}
	constant := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	not := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: comparison}}}
	or := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalOr, Left: constant, Right: not}}}
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: or, Right: constant}}}
	result, err := translator.FromExpr(source, semantics.BoolTypeNullable)
	require.NoError(t, err)
	and := result.(*expressions.LogicalExpression)
	require.Equal(t, expressions.And, and.Operator())
	require.Equal(t, 2, and.ChildCount())
	require.True(t, and.Type().Equal(semantics.BoolTypeNullable))
	disjunction := and.ChildAt(0).(*expressions.LogicalExpression)
	require.Equal(t, expressions.Or, disjunction.Operator())
	require.Equal(t, expressions.LiteralKind, disjunction.ChildAt(0).Kind())
	require.False(t, disjunction.ChildAt(0).Type().Nullable())
	negation := disjunction.ChildAt(1).(*expressions.LogicalExpression)
	require.Equal(t, expressions.Not, negation.Operator())
	require.Equal(t, 1, negation.ChildCount())
	require.True(t, negation.Type().Nullable())
	require.Equal(t, expressions.CallKind, negation.ChildAt(0).Kind())
	require.True(t, and.ChildAt(1).(*expressions.LiteralExpression).Value().Bool())
	if assertions.Enabled {
		require.Panics(t, func() { _, _ = translator.FromExpr(source, semantics.Int64Type) })
	}
	// A failed left subtree propagates its error before visiting an absent right child.
	comparison.GetUnaryRangeExpr().Op = planpb.OpType(999)
	source.GetBinaryExpr().Right = nil
	result, err = translator.FromExpr(source, nil)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
}

// Refuse unsupported operations and assert Boolean operand preconditions.
func TestLogicalFailures(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64})
	for _, source := range []*planpb.Expr{
		{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_UnaryOp(99)}}},
		{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_BinaryOp(99)}}},
	} {
		result, err := translator.FromExpr(source, nil)
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	}
	column := &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}}}}
	source := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: column}}}
	if assertions.Enabled {
		require.Panics(t, func() { _, _ = translator.FromExpr(source, nil) })
	}
}

// Boolean use contexts accept both nullabilities without changing a reference or logical result Type.
func TestLogicalBooleanCompatibility(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "flag", DataType: schemapb.DataType_Bool, Nullable: nullable})
		column := &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Bool, Nullable: nullable}}}}
		source := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: column}}}
		for _, expected := range []*semantics.Type{semantics.BoolType, semantics.BoolTypeNullable} {
			result, err := translator.FromExpr(source, expected)
			require.NoError(t, err)
			require.Equal(t, nullable, result.Type().Nullable())
			require.Equal(t, nullable, result.ChildAt(0).Type().Nullable())
		}
	}
}
