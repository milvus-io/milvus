package scoped_contextual_rewriter

import (
	"testing"

	"github.com/stretchr/testify/require"

	extraction "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/fact_extraction"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/scoped_reasoning"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Discovery preserves shared occurrences and whole OR/NOT conjuncts; attempts own fresh, independent branch evidence.
func TestGuardDiscoveryAndAttempts(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		calls := 0
		yes := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
		template := contextualCall(t, utils.Some(fu.Equal), utils.Optional[fu.BuiltInFunctionName]{}, semantics.BoolType, []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull}, &calls, yes, yes)
		typ := semantics.BoolType.WithNullability(nullable)
		ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: typ.Kind(), Nullable: nullable}, typ, "x")
		predicate, err := expressions.NewCallExpression(template.Context(), template.Handle(), []expressions.Expression{ref, yes})
		require.NoError(t, err)
		not := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{predicate})
		tautology := expressions.NewLogicalExpression(expressions.Or, []expressions.Expression{predicate, not})
		nested := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{predicate, predicate})
		root := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{nested, tautology, not})
		extractor := extraction.NewScalarExtractor(template.Context())
		guards := selectGuards(extractor, root)
		require.Len(t, guards, 4)
		for i, path := range []occurrencePath{{0, 0}, {0, 1}, {1}, {2}} {
			require.Equal(t, path, guards[i].path)
			node, err := path.resolve(root)
			require.NoError(t, err)
			require.Same(t, guards[i].expression, node)
		}
		require.True(t, occurrencePath{0}.isPrefixOf(guards[0].path))
		require.False(t, guards[0].path.isPrefixOf(guards[1].path))
		value, err := newRewriteAttempt(root, guards[0])
		require.NoError(t, err)
		attempt, present := value.Get()
		require.True(t, present)
		again, err := newRewriteAttempt(root, guards[0])
		require.NoError(t, err)
		other, _ := again.Get()
		require.False(t, attempt.scope.EqualsTo(other.scope))
		require.NotSame(t, attempt.premise, other.premise)
		require.True(t, attempt.input.InputSet().EqualsTo(guards[0].summary.TrueSet()))
		require.Same(t, attempt.original, attempt.trueRestriction.InputDomain())
		nullBranch, hasNull := attempt.nullRestriction.Get()
		require.Equal(t, nullable, hasNull)
		if nullable {
			require.Same(t, attempt.original, nullBranch.InputDomain())
			domain, present := nullBranch.RestrictedDomain().Get()
			require.True(t, present)
			require.True(t, domain.InputSet().EqualsTo(guards[0].summary.NullSet()))
			require.True(t, attempt.input.InputSet().IsDisjointFrom(domain.InputSet()))
		}
		guards[0].path[0] = 99
		require.Equal(t, occurrencePath{0, 0}, attempt.guard.path)
		// A nonnullable tautology gives no restriction; a nullable one removes NULL alone.
		candidate, err := newRewriteAttempt(root, guards[2])
		require.NoError(t, err)
		_, present = candidate.Get()
		require.Equal(t, nullable, present)
		contradiction := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{predicate, not})
		impossible := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{tautology})
		owner := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{impossible, contradiction})
		impossibleGuards := selectGuards(extractor, owner)
		candidate, err = newRewriteAttempt(owner, impossibleGuards[0])
		require.NoError(t, err)
		_, present = candidate.Get()
		require.False(t, present)
		opaque := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}, semantics.BoolType, "hidden")
		require.Empty(t, selectGuards(extractor, expressions.NewLogicalExpression(expressions.And, []expressions.Expression{predicate, opaque})))
		// Invalid paths and stale or partial-conjunct associations remain checked in release builds.
		for _, path := range []occurrencePath{nil, {-1}, {9}, {1, 0}, {0}} {
			bad := attempt.guard
			bad.path = path
			_, err := newRewriteAttempt(root, bad)
			var failure *rewriter.RewriteError
			require.ErrorAs(t, err, &failure)
		}
		_, err = occurrencePath{10}.resolve(root)
		require.Error(t, err)
		require.Zero(t, calls)
	}
}

// A conservative nullable predicate may have an unreachable NULL branch; preserve that explicit evidence.
func TestAttemptUnreachableNullBranch(t *testing.T) {
	calls := 0
	yes := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	call := contextualCall(t, utils.Some(fu.Equal), utils.Optional[fu.BuiltInFunctionName]{}, semantics.BoolType, []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull}, &calls, yes, yes)
	ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: semantics.BoolType.Kind()}, semantics.BoolType, "x")
	predicate, err := expressions.NewCallExpression(call.Context(), call.Handle(), []expressions.Expression{ref, yes})
	require.NoError(t, err)
	maybeNo := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolTypeNullable, false))
	guard := expressions.NewLogicalExpression(expressions.Or, []expressions.Expression{predicate, maybeNo})
	root := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{guard, predicate})
	guards := selectGuards(extraction.NewScalarExtractor(call.Context()), root)
	candidate, err := newRewriteAttempt(root, guards[0])
	require.NoError(t, err)
	attempt, present := candidate.Get()
	require.True(t, present)
	branch, present := attempt.nullRestriction.Get()
	require.True(t, present)
	require.Equal(t, scoped.Unreachable, branch.Kind())
	require.Zero(t, calls)
}

// Enumerated conjuncts own their paths despite sharing one depth-first buffer.
func TestEnumerateConjunctsOwnsPaths(t *testing.T) {
	yes := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	nested := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{yes, yes})
	root := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{nested, yes})
	conjuncts := enumerateConjuncts(root)
	require.Len(t, conjuncts, 3)
	require.Equal(t, occurrencePath{0, 0}, conjuncts[0].path)
	require.Equal(t, occurrencePath{0, 1}, conjuncts[1].path)
	require.Equal(t, occurrencePath{1}, conjuncts[2].path)
	conjuncts[0].path[0] = 99
	require.Equal(t, occurrencePath{0, 1}, conjuncts[1].path)
	require.Equal(t, occurrencePath{1}, conjuncts[2].path)
}
