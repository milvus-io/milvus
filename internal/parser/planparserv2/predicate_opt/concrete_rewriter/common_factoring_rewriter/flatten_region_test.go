package common_factoring_rewriter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
)

func TestFlattenRegion(t *testing.T) {
	a, b, c := boolRef(1), boolRef(2), boolRef(3)
	for _, op := range []expressions.LogicalOperator{expressions.And, expressions.Or} {
		opposite := expressions.And
		if op == expressions.And {
			opposite = expressions.Or
		}
		boundary := logical(opposite, a, logical(op, b, c))
		negated := logical(expressions.Not, logical(op, a, b))
		flat := logical(op, a, b, a, boundary, negated)
		require.Same(t, flat, flattenRegion(flat))
		require.Same(t, negated, flattenRegion(negated))
		var result *expressions.LogicalExpression
		allocations := testing.AllocsPerRun(100, func() { result = flattenRegion(flat) })
		require.Same(t, flat, result)
		require.Zero(t, allocations)
		nested := logical(op, a, logical(op, b, logical(op, a, c)), boundary, negated)
		before := nested.String()
		got := flattenRegion(nested)
		require.True(t, got.Equal(logical(op, a, b, a, c, boundary, negated)))
		require.Same(t, boundary, got.ChildAt(4))
		require.Same(t, negated, got.ChildAt(5))
		require.Equal(t, before, nested.String())
	}
}
