package planparserv2

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Segcore cost-reorders only the conjunct at the root of a filter and the
// conjuncts nested directly in it; a conjunct under NOT runs its operands in
// plan order, and each operand gets the
// candidate rows left by the operands before it. The plan must therefore keep
// the written order, so a scalar predicate written before MATCH prunes the
// rows that MATCH scans.
func TestPlanKeepsOperandOrderUnderNot(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "operand_order_plan",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "rank", DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "region", DataType: schemapb.DataType_VarChar},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 200, Name: "entries", Fields: []*schemapb.FieldSchema{
				{FieldID: 201, Name: "entries[note]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar},
				{FieldID: 202, Name: "entries[stamp]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			},
		}},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	const match = `MATCH_ANY(entries, $[note] like "%abc%" && $[stamp] >= 100)`
	requireScalar := func(t *testing.T, filter string, e *planpb.Expr, op planpb.OpType) {
		t.Helper()
		scalar := e.GetUnaryRangeExpr()
		require.NotNil(t, scalar, "%s: %v", filter, e)
		require.Equal(t, int64(101), scalar.GetColumnInfo().GetFieldId(), filter)
		require.Equal(t, op, scalar.GetOp(), filter)
	}
	requireMatch := func(t *testing.T, filter string, e *planpb.Expr) {
		t.Helper()
		m := e.GetMatchExpr()
		require.NotNil(t, m, "%s: %v", filter, e)
		require.Equal(t, "entries", m.GetStructName(), filter)
	}

	for _, tc := range []struct {
		filter      string
		op          planpb.BinaryExpr_BinaryOp
		scalarOp    planpb.OpType
		scalarFirst bool
	}{
		{`not (rank < 500 or ` + match + `)`, planpb.BinaryExpr_LogicalOr, planpb.OpType_LessThan, true},
		{`not (rank >= 500 and ` + match + `)`, planpb.BinaryExpr_LogicalAnd, planpb.OpType_GreaterEqual, true},
		// The mirrored written order is kept as well.
		{`not (` + match + ` or rank < 500)`, planpb.BinaryExpr_LogicalOr, planpb.OpType_LessThan, false},
		{`not (` + match + ` and rank >= 500)`, planpb.BinaryExpr_LogicalAnd, planpb.OpType_GreaterEqual, false},
	} {
		t.Run(tc.filter, func(t *testing.T) {
			plan, err := CreateRetrievePlan(helper, tc.filter, nil)
			require.NoError(t, err)
			not := plan.GetQuery().GetPredicates().GetUnaryExpr()
			require.NotNil(t, not, tc.filter)
			require.Equal(t, planpb.UnaryExpr_Not, not.GetOp(), tc.filter)
			inner := not.GetChild().GetBinaryExpr()
			require.NotNil(t, inner, tc.filter)
			require.Equal(t, tc.op, inner.GetOp(), tc.filter)
			if tc.scalarFirst {
				requireScalar(t, tc.filter, inner.GetLeft(), tc.scalarOp)
				requireMatch(t, tc.filter, inner.GetRight())
			} else {
				requireMatch(t, tc.filter, inner.GetLeft())
				requireScalar(t, tc.filter, inner.GetRight(), tc.scalarOp)
			}
		})
	}

	// More operands under NOT: the conjunct keeps its written order and a
	// merged range sits at the position of its first bound.
	filter := `not (rank > 10 and region == "x" and ` + match + ` and rank < 900)`
	plan, err := CreateRetrievePlan(helper, filter, nil)
	require.NoError(t, err)
	not := plan.GetQuery().GetPredicates().GetUnaryExpr()
	require.NotNil(t, not, filter)
	and := not.GetChild().GetBinaryExpr()
	require.NotNil(t, and, filter)
	require.Equal(t, planpb.BinaryExpr_LogicalAnd, and.GetOp(), filter)
	// Three operands form ((a AND b) AND c).
	left := and.GetLeft().GetBinaryExpr()
	require.NotNil(t, left, filter)
	require.NotNil(t, left.GetLeft().GetBinaryRangeExpr(), filter)
	require.Equal(t, int64(101), left.GetLeft().GetBinaryRangeExpr().GetColumnInfo().GetFieldId(), filter)
	require.Equal(t, int64(102), left.GetRight().GetUnaryRangeExpr().GetColumnInfo().GetFieldId(), filter)
	requireMatch(t, filter, and.GetRight())
}
