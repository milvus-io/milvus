package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration/internal/testutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Evaluates this fixture's native equality predicates independently of optimizer helpers.
func scheduledFactoringTruth(t *testing.T, node *planpb.Expr, values map[int64]int) int {
	t.Helper()
	if atom := node.GetUnaryRangeExpr(); atom != nil {
		require.Equal(t, planpb.OpType_Equal, atom.Op)
		require.Equal(t, int64(1), atom.Value.GetInt64Val())
		value, present := values[atom.ColumnInfo.FieldId]
		require.True(t, present)
		return value
	}
	if unary := node.GetUnaryExpr(); unary != nil {
		require.Equal(t, planpb.UnaryExpr_Not, unary.Op)
		return 2 - scheduledFactoringTruth(t, unary.Child, values)
	}
	binary := node.GetBinaryExpr()
	require.NotNil(t, binary)
	left, right := scheduledFactoringTruth(t, binary.Left, values), scheduledFactoringTruth(t, binary.Right, values)
	if binary.Op == planpb.BinaryExpr_LogicalAnd {
		return min(left, right)
	}
	require.Equal(t, planpb.BinaryExpr_LogicalOr, binary.Op)
	return max(left, right)
}

func TestScheduledFactoringThreeValuedSemantics(t *testing.T) {
	f, a, b, c := testutil.FactoringComparison(100, 1), testutil.FactoringComparison(101, 1), testutil.FactoringComparison(102, 1), testutil.FactoringComparison(103, 1)
	for _, outer := range []planpb.BinaryExpr_BinaryOp{planpb.BinaryExpr_LogicalAnd, planpb.BinaryExpr_LogicalOr} {
		inner := planpb.BinaryExpr_LogicalAnd
		if outer == planpb.BinaryExpr_LogicalAnd {
			inner = planpb.BinaryExpr_LogicalOr
		}
		for _, source := range []*planpb.Expr{
			testutil.FactoringLogical(outer, testutil.FactoringLogical(inner, f, a), testutil.FactoringLogical(outer, c, testutil.FactoringLogical(inner, f, b))),
			testutil.FactoringLogical(outer, testutil.FactoringLogical(inner, f, a), testutil.FactoringLogical(inner, f, b)),
			testutil.FactoringLogical(outer, f, testutil.FactoringLogical(inner, f, a)),
			testutil.FactoringLogical(outer, testutil.FactoringLogical(inner, f, a), testutil.FactoringLogical(inner, f, testutil.FactoringLogical(inner, a, c))),
		} {
			for _, negate := range []bool{false, true} {
				input := source
				if negate {
					input = &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: input}}}
				}
				before := proto.Clone(input)
				validations := 0
				result, err := orchestration.Optimize(input, testutil.FactoringSchema(t), func(*planpb.Expr) error { validations++; return nil })
				require.NoError(t, err)
				require.Equal(t, 1, validations)
				require.Less(t, testutil.LogicalBranchCount(testutil.FactoringImport(t, result)), testutil.LogicalBranchCount(testutil.FactoringImport(t, input)))
				require.True(t, testutil.FactoringImport(t, input).Type().Equal(testutil.FactoringImport(t, result).Type()))
				require.True(t, proto.Equal(before, input))
				for x := 0; x < 3; x++ {
					for y := 0; y < 3; y++ {
						for z := 0; z < 3; z++ {
							for w := 0; w < 3; w++ {
								values := map[int64]int{100: x, 101: y, 102: z, 103: w}
								require.Equal(t, scheduledFactoringTruth(t, input, values), scheduledFactoringTruth(t, result, values))
							}
						}
					}
				}
			}
		}
	}
}

func TestScheduledFactoringLargeResidualExport(t *testing.T) {
	f := testutil.FactoringComparison(100, 1)
	var source *planpb.Expr
	for value := int64(0); value < 17; value++ {
		branch := testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, f, testutil.FactoringComparison(101, value))
		if source == nil {
			source = branch
		} else {
			source = testutil.FactoringLogical(planpb.BinaryExpr_LogicalOr, source, branch)
		}
	}
	result, err := orchestration.Optimize(source, testutil.FactoringSchema(t), func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	lower := testutil.FactoringComparison(101, 0)
	lower.GetUnaryRangeExpr().Op = planpb.OpType_GreaterEqual
	upper := testutil.FactoringComparison(101, 16)
	upper.GetUnaryRangeExpr().Op = planpb.OpType_LessEqual
	expected := testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, f, testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, lower, upper))
	require.True(t, proto.Equal(expected, result), "want %s; got %s", expected, result)
}
