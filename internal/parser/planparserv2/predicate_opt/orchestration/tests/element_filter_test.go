package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Both scopes round-trip while retaining element-level field metadata.
func TestRoundTripElementFilter(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	element := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, IsElementLevel: true},
		Op:         planpb.OpType_GreaterThan, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 50}},
	}}}
	document := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64},
		Op:         planpb.OpType_GreaterThan, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 15}},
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
			before := proto.Clone(source)
			var validated *planpb.Expr
			candidate, err := orchestration.RoundTrip(source, helper, func(expr *planpb.Expr) error {
				validated = expr
				return nil
			})
			require.NoError(t, err)
			require.True(t, proto.Equal(before, candidate))
			require.NotSame(t, source, candidate)
			require.Same(t, validated, candidate)
			require.True(t, proto.Equal(source.GetElementFilterExpr().ElementExpr, candidate.GetElementFilterExpr().ElementExpr))
		})
	}
}

// Optimize rewrites the folded document predicate while preserving the element scope.
func TestOptimizeElementFilterPredicate(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	element := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, IsElementLevel: true},
		Op:         planpb.OpType_GreaterThan, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 50}},
	}}}
	lower := func(v int64) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64},
			Op:         planpb.OpType_GreaterThan, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: v}},
		}}}
	}
	predicate := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
		Op:    planpb.BinaryExpr_LogicalAnd,
		Left:  lower(15),
		Right: lower(10),
	}}}
	source := &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{
		ElementExpr: element, StructName: "items", Predicate: predicate,
	}}}
	candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	require.NotNil(t, candidate)
	filter := candidate.GetElementFilterExpr()
	require.NotNil(t, filter)
	require.Equal(t, "items", filter.StructName)
	require.True(t, proto.Equal(element, filter.ElementExpr), "element scope must be preserved verbatim")
	// The redundant lower bound folds to a single pk > 15.
	require.Nil(t, filter.Predicate.GetBinaryExpr(), "document predicate should no longer be an AND")
	unary := filter.Predicate.GetUnaryRangeExpr()
	require.NotNil(t, unary)
	require.Equal(t, planpb.OpType_GreaterThan, unary.Op)
	require.Equal(t, int64(100), unary.ColumnInfo.GetFieldId())
	require.Equal(t, int64(15), unary.Value.GetInt64Val())
}
