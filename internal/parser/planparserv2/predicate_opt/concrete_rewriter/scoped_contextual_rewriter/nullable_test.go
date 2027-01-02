package scoped_contextual_rewriter

import (
	"testing"

	"github.com/stretchr/testify/require"

	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/scoped_reasoning"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Nullable neutralization preserves all three outcomes; contradiction must retain NULL rather than collapse to False.
func TestNullableConjunctPublication(t *testing.T) {
	calls := 0
	rule, g := scopedFixture(t, true, &calls)
	and := func(args ...expressions.Expression) *expressions.LogicalExpression {
		return expressions.NewLogicalExpression(expressions.And, args)
	}
	not := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{g})
	tautology := expressions.NewLogicalExpression(expressions.Or, []expressions.Expression{g, not})
	for _, source := range []*expressions.LogicalExpression{and(g, g), and(g, tautology), and(and(g, g), tautology), and(g, not), and(not, g)} {
		before := calls
		result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(source, struct{}{})
		require.NoError(t, err)
		require.Equal(t, before, calls)
		require.True(t, source.Type().Equal(result.Type()))
		if source.ChildAt(0) == not || source.ChildAt(1) == not {
			require.Same(t, source, result)
		} else {
			require.NotSame(t, source, result)
		}
		for _, value := range []*semantics.Value{semantics.NewBool(semantics.BoolTypeNullable, false), semantics.NewBool(semantics.BoolTypeNullable, true), semantics.NewNull(semantics.BoolTypeNullable)} {
			env := foldingEnvironment(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
				return utils.Some(value), nil
			})
			before, err := interpreter.NewExpressionInterpreter().Evaluate(source, env)
			require.NoError(t, err)
			after, err := interpreter.NewExpressionInterpreter().Evaluate(result, env)
			require.NoError(t, err)
			require.True(t, before.Equal(after))
		}
	}
	// Mixed-reference OR and arbitrary calls remain complete boundaries, even with an exposed guarded predicate.
	other := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 2, DataType: semantics.BoolType.Kind()}, semantics.BoolType, "other")
	boundary := expressions.NewLogicalExpression(expressions.Or, []expressions.Expression{g, other})
	call := foldingCall(t, semantics.BoolTypeNullable, nil, g)
	source := and(g, boundary, call, g)
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(source, struct{}{})
	require.NoError(t, err)
	require.Same(t, boundary, result.ChildAt(1))
	require.Same(t, call, result.ChildAt(2))
	require.IsType(t, &expressions.LiteralExpression{}, result.ChildAt(3))
}

// Certificates cannot be moved between attempts, occurrences or branch domains, including unreachable NULL evidence.
func TestNullableCertificateAcceptance(t *testing.T) {
	for _, unreachable := range []bool{false, true} {
		calls := 0
		rule, g := scopedFixture(t, !unreachable, &calls)
		var guard expressions.Expression = g
		if unreachable {
			guard = expressions.NewLogicalExpression(expressions.Or, []expressions.Expression{g, expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolTypeNullable, false))})
		}
		source := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{guard, g})
		selected := selectGuards(rule.extractor, source)[0]
		optional, err := newRewriteAttempt(source, selected)
		require.NoError(t, err)
		attempt, present := optional.Get()
		require.True(t, present)
		result, err := attempt.rewriteTentative(rule)
		require.NoError(t, err)
		require.Len(t, result.steps, 1)
		certificate := result.steps[0].certificate
		require.NotNil(t, certificate)
		if unreachable {
			require.Equal(t, scoped.Unreachable, certificate.nullProof.Kind())
		} else {
			require.Equal(t, scoped.KnownNonFalse, certificate.nullProof.Kind())
		}
		_, err = attempt.validateResult(result)
		require.NoError(t, err)
		otherOptional, err := newRewriteAttempt(source, selected)
		require.NoError(t, err)
		other, _ := otherOptional.Get()
		for _, mutate := range []func(*rewriteStep){
			func(s *rewriteStep) { s.certificate = nil },
			func(s *rewriteStep) { s.certificate.owner = other },
			func(s *rewriteStep) { s.certificate.path = occurrencePath{0} },
			func(s *rewriteStep) { s.certificate.nullProof = s.proof },
			func(s *rewriteStep) { s.certificate.trueProof = s.certificate.nullProof },
		} {
			bad := result
			bad.steps = append([]rewriteStep(nil), result.steps...)
			copy := *certificate
			bad.steps[0].certificate = &copy
			mutate(&bad.steps[0])
			_, err := attempt.validateResult(bad)
			var failure *rewriter.RewriteError
			require.ErrorAs(t, err, &failure)
		}
		retry, err := attempt.rewrite(rule)
		require.NoError(t, err)
		_, present = retry.Get()
		require.True(t, present)
		require.Zero(t, calls)
	}
}
