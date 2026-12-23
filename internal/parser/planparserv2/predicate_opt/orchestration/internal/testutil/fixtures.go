// Package testutil provides shared native fixtures for orchestration tests.
package testutil

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func Integer(n int64) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: n}}
}

func FactoringSchema(t *testing.T) *typeutil.SchemaHelper {
	t.Helper()
	var fields []*schemapb.FieldSchema
	for i, name := range []string{"f", "a", "b", "g", "c", "d"} {
		fields = append(fields, &schemapb.FieldSchema{FieldID: int64(100 + i), Name: name, DataType: schemapb.DataType_Int64, Nullable: true})
	}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: fields})
	require.NoError(t, err)
	return helper
}

func FactoringComparison(id, value int64) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: id, DataType: schemapb.DataType_Int64, Nullable: true}, Op: planpb.OpType_Equal, Value: Integer(value),
	}}}
}

func FactoringLogical(op planpb.BinaryExpr_BinaryOp, left, right *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: op, Left: left, Right: right}}}
}

func FactoringSource() *planpb.Expr {
	f, a, b := FactoringComparison(100, 1), FactoringComparison(101, 1), FactoringComparison(102, 1)
	return FactoringLogical(planpb.BinaryExpr_LogicalOr, FactoringLogical(planpb.BinaryExpr_LogicalAnd, f, a), FactoringLogical(planpb.BinaryExpr_LogicalAnd, f, b))
}

func FactoringImport(t *testing.T, source *planpb.Expr) expressions.Expression {
	t.Helper()
	root, err := translation.NewTranslator(FactoringSchema(t), runtime.SharedFunctionContext()).FromExpr(source, semantics.BoolType)
	require.NoError(t, err)
	return root
}

// Counts branching only to assert concrete reductions in scheduled-output tests.
func LogicalBranchCount(node expressions.Expression) int {
	count := 0
	if logical, ok := node.(*expressions.LogicalExpression); ok {
		count = logical.ChildCount() - 1
	}
	for i := 0; i < node.ChildCount(); i++ {
		count += LogicalBranchCount(node.ChildAt(i))
	}
	return count
}
