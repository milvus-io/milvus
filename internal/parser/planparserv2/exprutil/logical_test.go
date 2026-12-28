package exprutil

import (
	"fmt"
	"math/bits"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func treeDepth(e *planpb.Expr) int {
	if e == nil {
		return 0
	}
	if b := e.GetBinaryExpr(); b != nil {
		l, r := treeDepth(b.Left), treeDepth(b.Right)
		if l < r {
			l = r
		}
		return l + 1
	}
	return 1
}

func TestBalanceLogicalExprPreservesNonLogicalRoots(t *testing.T) {
	leaf := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	invalid := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
		Op: planpb.BinaryExpr_Invalid, Left: leaf, Right: leaf,
	}}}
	require.Nil(t, BalanceLogicalExpr(nil))
	require.Same(t, leaf, BalanceLogicalExpr(leaf))
	require.Same(t, invalid, BalanceLogicalExpr(invalid))
}

func TestFlattenLogicalExprSkipsNilOperands(t *testing.T) {
	op := planpb.BinaryExpr_LogicalAnd
	first, last := &planpb.Expr{}, &planpb.Expr{IsTemplate: true}
	root := &planpb.BinaryExpr{
		Op:    op,
		Left:  BuildBalancedBinary(op, []*planpb.Expr{nil, first}),
		Right: BuildBalancedBinary(op, []*planpb.Expr{last, nil}),
	}
	parts := FlattenLogicalExpr(root)
	require.Len(t, parts, 2)
	require.Same(t, first, parts[0])
	require.Same(t, last, parts[1])
}

func TestBuildBalancedBinaryEmpty(t *testing.T) {
	require.Nil(t, BuildBalancedBinary(planpb.BinaryExpr_LogicalAnd, nil))
	require.Nil(t, BuildBalancedBinary(planpb.BinaryExpr_LogicalOr, []*planpb.Expr{}))
}

func TestBuildBalancedBinaryDepthAndOrder(t *testing.T) {
	for _, op := range []planpb.BinaryExpr_BinaryOp{planpb.BinaryExpr_LogicalOr, planpb.BinaryExpr_LogicalAnd} {
		for _, n := range []int{1, 2, 3, 17, 6000} {
			t.Run(fmt.Sprintf("%s/%d", op, n), func(t *testing.T) {
				exprs := make([]*planpb.Expr, n)
				for i := range exprs {
					exprs[i] = &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
						ColumnInfo: &planpb.ColumnInfo{FieldId: 1, DataType: schemapb.DataType_Int64}, Op: planpb.OpType_Equal,
						Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: int64(i)}},
					}}}
				}
				root := BuildBalancedBinary(op, append([]*planpb.Expr(nil), exprs...))
				require.Equal(t, bits.Len(uint(n-1))+1, treeDepth(root))
				stack := []*planpb.Expr{root}
				leaves := 0
				for len(stack) > 0 {
					node := stack[len(stack)-1]
					stack = stack[:len(stack)-1]
					if binary := node.GetBinaryExpr(); binary != nil {
						require.Equal(t, op, binary.GetOp())
						stack = append(stack, binary.Right, binary.Left)
						continue
					}
					require.Less(t, leaves, len(exprs))
					require.Same(t, exprs[leaves], node, "operand %d changed position", leaves)
					leaves++
				}
				require.Equal(t, n, leaves)
				data, err := proto.Marshal(root)
				require.NoError(t, err)
				var decoded planpb.Expr
				require.NoError(t, proto.Unmarshal(data, &decoded))
				require.True(t, proto.Equal(root, &decoded), "protobuf round trip changed the expression")
			})
		}
	}
}

func TestBalanceLogicalChains(t *testing.T) {
	for _, op := range []planpb.BinaryExpr_BinaryOp{planpb.BinaryExpr_LogicalAnd, planpb.BinaryExpr_LogicalOr} {
		for _, n := range []int{3, 17, 129} {
			t.Run(fmt.Sprintf("%s/%d", op, n), func(t *testing.T) {
				leaves := make([]*planpb.Expr, n)
				for i := range leaves {
					leaves[i] = &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: &planpb.ColumnInfo{FieldId: 103, DataType: schemapb.DataType_JSON, NestedPath: []string{fmt.Sprint(i)}}}}}
				}
				chain := leaves[0]
				for _, leaf := range leaves[1:] {
					chain = &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: op, Left: chain, Right: leaf}}}
				}
				nested := BuildBalancedBinary(op, slices.Clone(leaves[1:]))
				rightDeep := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: op, Left: leaves[0], Right: nested}}}
				for _, input := range []*planpb.Expr{chain, rightDeep} {
					snapshot := proto.CloneOf(input)
					balanced := BalanceLogicalExpr(input)
					require.True(t, proto.Equal(snapshot, input))
					require.Equal(t, bits.Len(uint(n-1))+1, treeDepth(balanced))
					for _, root := range []*planpb.Expr{input, balanced} {
						actual := FlattenLogicalExpr(root.GetBinaryExpr())
						require.Len(t, actual, n)
						for i, leaf := range leaves {
							require.Same(t, leaf, actual[i], "operand %d", i)
						}
					}
				}
			})
		}
	}
}

func TestBalanceLogicalTemplateAndMixedBoundary(t *testing.T) {
	truth := func() *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	}
	a, c := truth(), truth()
	b := &planpb.Expr{IsTemplate: true, Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: truth()}}}
	mixed := BuildBalancedBinary(planpb.BinaryExpr_LogicalOr, []*planpb.Expr{b, c})
	require.True(t, mixed.GetIsTemplate())
	balanced := BalanceLogicalExpr(BuildBalancedBinary(planpb.BinaryExpr_LogicalAnd, []*planpb.Expr{a, mixed}))
	require.True(t, balanced.GetIsTemplate())
	require.Equal(t, []*planpb.Expr{a, mixed}, FlattenLogicalExpr(balanced.GetBinaryExpr()))
	require.Same(t, a, balanced.GetBinaryExpr().GetLeft())
	require.Same(t, mixed, balanced.GetBinaryExpr().GetRight())
	require.Same(t, b, mixed.GetBinaryExpr().GetLeft())
	require.Same(t, c, mixed.GetBinaryExpr().GetRight())
}
