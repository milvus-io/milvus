package tests

import (
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestOptimizeCandidate(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	comparison := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64},
		Op:         planpb.OpType_GreaterThan, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 3}},
	}}}
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
		Op:    planpb.BinaryExpr_LogicalAnd,
		Left:  &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}},
		Right: comparison,
	}}}
	before, schemaBefore := proto.Clone(source), proto.Clone(schema)
	rejection := errors.New("validation failed")
	candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return rejection })
	require.Nil(t, candidate)
	require.ErrorIs(t, err, rejection)
	require.True(t, proto.Equal(before, source))
	require.True(t, proto.Equal(schemaBefore, schema))
	var validated *planpb.Expr
	result, err := orchestration.Optimize(source, helper, func(expr *planpb.Expr) error {
		validated = expr
		return nil
	})
	require.NoError(t, err)
	require.True(t, proto.Equal(comparison, result))
	require.Same(t, validated, result)
	require.True(t, proto.Equal(before, source))
	require.True(t, proto.Equal(schemaBefore, schema))
	comparison.GetUnaryRangeExpr().Value.GetVal().(*planpb.GenericValue_Int64Val).Int64Val = 9
	require.Equal(t, int64(3), result.GetUnaryRangeExpr().Value.GetInt64Val())
}

// Arithmetic comparisons resolve the promoted overloads and export a fresh carrier rather than staying opaque.
func TestOptimizeArithmeticComparison(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{
		ColumnInfo:   &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		ArithOp:      planpb.ArithOpType_Add,
		RightOperand: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}},
		Op:           planpb.OpType_GreaterThan,
		Value:        &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 7}},
	}}}
	before := proto.Clone(source)
	candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	require.NotSame(t, source, candidate)
	require.True(t, proto.Equal(before, source))
	carrier := candidate.GetBinaryArithOpEvalRangeExpr()
	require.NotNil(t, carrier)
	require.Equal(t, planpb.ArithOpType_Add, carrier.ArithOp)
	require.Equal(t, planpb.OpType_GreaterThan, carrier.Op)
	require.Equal(t, int64(1), carrier.RightOperand.GetInt64Val())
	require.Equal(t, int64(7), carrier.Value.GetInt64Val())
}
