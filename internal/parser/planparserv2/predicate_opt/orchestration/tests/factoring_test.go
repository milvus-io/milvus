package tests

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration/internal/testutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestFactoredValidationFailureFallback(t *testing.T) {
	source := testutil.FactoringSource()
	injected := merr.WrapErrServiceInternalMsg("injected validation failure")
	validate := func(candidate *planpb.Expr) error {
		require.Equal(t, 2, testutil.LogicalBranchCount(testutil.FactoringImport(t, candidate)))
		return injected
	}
	candidate, err := orchestration.Optimize(source, testutil.FactoringSchema(t), validate)
	require.Nil(t, candidate)
	require.ErrorIs(t, err, injected)
	require.Same(t, source, orchestration.Apply(source, testutil.FactoringSchema(t), validate))
}

func TestScheduledFactoringRunsOnce(t *testing.T) {
	f, a, b, g, c, d := testutil.FactoringComparison(100, 1), testutil.FactoringComparison(101, 1), testutil.FactoringComparison(102, 1), testutil.FactoringComparison(103, 1), testutil.FactoringComparison(104, 1), testutil.FactoringComparison(105, 1)
	or := func(a, b *planpb.Expr) *planpb.Expr {
		return testutil.FactoringLogical(planpb.BinaryExpr_LogicalOr, a, b)
	}
	and := func(a, b *planpb.Expr) *planpb.Expr {
		return testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, a, b)
	}
	source := and(and(or(f, a), or(f, b)), and(or(g, c), or(g, d)))
	candidate, err := orchestration.Optimize(source, testutil.FactoringSchema(t), func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	require.Equal(t, 5, testutil.LogicalBranchCount(testutil.FactoringImport(t, candidate))) // Both independent groups are extracted in one pass.

	source = or(and(f, testutil.FactoringComparison(101, 1)), and(f, testutil.FactoringComparison(101, 2)))
	candidate, err = orchestration.Optimize(source, testutil.FactoringSchema(t), func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	require.Equal(t, 1, testutil.LogicalBranchCount(testutil.FactoringImport(t, candidate))) // Follow-up domain merge combines the generated residual.
	require.Len(t, candidate.GetBinaryExpr().Right.GetTermExpr().Values, 2)
}
