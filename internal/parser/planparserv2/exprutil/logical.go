package exprutil

import "github.com/milvus-io/milvus/pkg/v3/proto/planpb"

// Balances a same-op AND/OR chain without folding constants or changing operands.
// Preserves source order and template flags before deferred template validation.
func BalanceLogicalExpr(expr *planpb.Expr) *planpb.Expr {
	binary := expr.GetBinaryExpr()
	if binary == nil || (binary.GetOp() != planpb.BinaryExpr_LogicalAnd && binary.GetOp() != planpb.BinaryExpr_LogicalOr) {
		return expr
	}
	return BuildBalancedBinary(binary.GetOp(), FlattenLogicalExpr(binary))
}

// Collects a same-op chain once, in source order, without
// recursing through a potentially left-deep parser tree.
func FlattenLogicalExpr(expr *planpb.BinaryExpr) []*planpb.Expr {
	parts := make([]*planpb.Expr, 0, 4)
	stack := []*planpb.Expr{expr.GetRight(), expr.GetLeft()}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == nil {
			continue
		}
		be := cur.GetBinaryExpr()
		if be != nil && be.GetOp() == expr.GetOp() {
			stack = append(stack, be.GetRight(), be.GetLeft())
			continue
		}
		parts = append(parts, cur)
	}
	return parts
}

// Preserves every operand and its template flag while
// keeping the tree height O(log N) for protobuf and recursive consumers.
// Consumes the input slice as scratch space without mutating the operands.
func BuildBalancedBinary(op planpb.BinaryExpr_BinaryOp, exprs []*planpb.Expr) *planpb.Expr {
	if len(exprs) == 0 {
		return nil
	}
	for len(exprs) > 1 {
		// Each pair is read before its result overwrites an already-read slot.
		next := exprs[:0]
		for i := 0; i < len(exprs); i += 2 {
			if i+1 < len(exprs) {
				next = append(next, &planpb.Expr{
					Expr: &planpb.Expr_BinaryExpr{
						BinaryExpr: &planpb.BinaryExpr{
							Left:  exprs[i],
							Right: exprs[i+1],
							Op:    op,
						},
					},
					IsTemplate: exprs[i].GetIsTemplate() || exprs[i+1].GetIsTemplate(),
				})
			} else {
				next = append(next, exprs[i])
			}
		}
		exprs = next
	}
	return exprs[0]
}
