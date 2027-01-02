package boolean_cleanup

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Checks omission under Boolean identities, treating opaque leaves as the only admission boundary.
// Memoized instances retain immutable expressions and require exclusive use.
type BooleanCleanupAnalyzer struct {
	omittable map[expressions.Expression]bool
	memoize   bool
}

// Creates a stateless omission analyzer without catalog or evaluation services.
func NewBooleanCleanupAnalyzer() *BooleanCleanupAnalyzer { return &BooleanCleanupAnalyzer{} }

// Reuses completed decisions for immutable expressions during one attempt.
func NewMemoizedBooleanCleanupAnalyzer() *BooleanCleanupAnalyzer {
	return &BooleanCleanupAnalyzer{memoize: true}
}

// Ordinary computations may be omitted, including their evaluation failures, provided all descendants are omittable.
// Requires a valid immutable tree; no functions are looked up or evaluated.
func (a *BooleanCleanupAnalyzer) IsOmittable(node expressions.Expression) bool {
	if opaque, ok := node.(*expressions.OpaqueExpression); ok {
		return isOpaqueOmittable(opaque)
	}
	if node.ChildCount() == 0 {
		return true
	}
	if !a.memoize {
		return a.areChildrenOmittable(node)
	}
	if omittable, found := a.omittable[node]; found {
		return omittable
	}
	omittable := a.areChildrenOmittable(node)
	if a.omittable == nil {
		a.omittable = make(map[expressions.Expression]bool)
	}
	a.omittable[node] = omittable
	return omittable
}

// A protected opaque descendant prevents omission of its enclosing computation.
func (a *BooleanCleanupAnalyzer) areChildrenOmittable(node expressions.Expression) bool {
	for i := 0; i < node.ChildCount(); i++ {
		if !a.IsOmittable(node.ChildAt(i)) {
			return false
		}
	}
	return true
}

// Random sampling is the only opaque operation that cannot be omitted.
func isOpaqueOmittable(node *expressions.OpaqueExpression) bool {
	carrier, _ := node.ToExpr()
	_, sampling := carrier.Expr.(*planpb.Expr_RandomSampleExpr)
	return !sampling
}
