package predicatetest

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// CountEqual counts subtrees of e that are proto-equal to target.
func CountEqual(e, target *planpb.Expr) int {
	if e == nil {
		return 0
	}
	n := 0
	if proto.Equal(e, target) {
		n++
	}
	switch real := e.GetExpr().(type) {
	case *planpb.Expr_BinaryExpr:
		n += CountEqual(real.BinaryExpr.GetLeft(), target) + CountEqual(real.BinaryExpr.GetRight(), target)
	case *planpb.Expr_UnaryExpr:
		n += CountEqual(real.UnaryExpr.GetChild(), target)
	}
	return n
}

func Negate(e *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: e}}}
}

func WalkLogical(expr *planpb.Expr, visit func(*planpb.Expr)) {
	if expr == nil {
		return
	}
	visit(expr)
	if binary := expr.GetBinaryExpr(); binary != nil {
		WalkLogical(binary.GetLeft(), visit)
		WalkLogical(binary.GetRight(), visit)
	}
	if unary := expr.GetUnaryExpr(); unary != nil {
		WalkLogical(unary.GetChild(), visit)
	}
}

// Shared with joint legacy omission tests; expectations do not depend on either optimizer.
func ExclusionCases() []struct {
	Name, Filter string
	Matches      func(int64) bool
} {
	return []struct {
		Name, Filter string
		Matches      func(int64) bool
	}{
		{"and_removes_one", "%s IN [1,2,3] AND %s != 2", func(x int64) bool { return (x == 1 || x == 2 || x == 3) && x != 2 }},
		{"and_excludes_all", "%s IN [1,2] AND %s != 1 AND %s != 2", func(x int64) bool { return (x == 1 || x == 2) && x != 1 && x != 2 }},
		{"and_not_in_disjoint", "%s IN [1,2] AND %s NOT IN [3,4]", func(x int64) bool { return x == 1 || x == 2 }},
		{"and_not_in_overlap", "%s IN [1,2,3] AND %s NOT IN [2,4]", func(x int64) bool { return x == 1 || x == 3 }},
		{"and_not_in_excludes_all", "%s IN [1,2] AND %s NOT IN [1,2,3]", func(int64) bool { return false }},
		{"and_equal_not_in_disjoint", "%s == 1 AND %s NOT IN [2,3]", func(x int64) bool { return x == 1 }},
		{"and_equal_not_in_overlap", "%s IN [1] AND %s NOT IN [1,2]", func(int64) bool { return false }},
		{"and_not_in_union", "%s NOT IN [1,2] AND %s NOT IN [2,3] AND %s != 4", func(x int64) bool { return x < 1 || x > 4 }},
		{"or_not_in", "%s IN [1,2] OR %s NOT IN [2,3]", func(x int64) bool { return x != 3 }},
		{"or_eq_not_in", "%s == 2 OR %s NOT IN [2,3]", func(x int64) bool { return x != 3 }},
		{"or_eq_in_not_in", "%s == 2 OR %s IN [1,3] OR %s NOT IN [1,2,3,4]", func(x int64) bool { return x != 4 }},
		{"or_eq_cancels_singleton_exclusion", "%s == 2 OR %s NOT IN [2]", func(int64) bool { return true }},
		{"or_in_cancels_exclusion", "%s IN [1,2,3] OR %s NOT IN [2,3]", func(int64) bool { return true }},
		{"or_not_in_intersection", "%s NOT IN [1,2,3] OR %s NOT IN [2,3,4]", func(x int64) bool { return x != 2 && x != 3 }},
		{"or_not_in_empty_intersection", "%s NOT IN [1,2] OR %s NOT IN [3,4]", func(int64) bool { return true }},
		{"or_mixed_exclusions", "%s NOT IN [1,2,3] OR %s != 2 OR %s IN [1,3]", func(x int64) bool { return x != 2 }},
		{"or_hit", "%s IN [1,2] OR %s != 1", func(x int64) bool { return x == 1 || x == 2 || x != 1 }},
		{"or_miss", "%s IN [1,2] OR %s != 3", func(x int64) bool { return x == 1 || x == 2 || x != 3 }},
		{"multiple_terms_keep_constraints", "%s IN [1,2] AND %s IN [3,4] AND %s != 1", func(x int64) bool { return (x == 1 || x == 2) && (x == 3 || x == 4) && x != 1 }},
		{"multiple_terms_partial_exclusion", "%s IN [1,2,3] AND %s IN [2,3,4] AND %s != 2", func(x int64) bool { return (x == 1 || x == 2 || x == 3) && (x == 2 || x == 3 || x == 4) && x != 2 }},
		{"or_two_exclusions", "%s IN [1,2] OR %s != 3 OR %s != 4", func(int64) bool { return true }},
	}
}
