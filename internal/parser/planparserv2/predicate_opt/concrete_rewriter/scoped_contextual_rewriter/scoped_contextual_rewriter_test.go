package scoped_contextual_rewriter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func scopedFixture(t *testing.T, nullable bool, evaluations *int) (*ScopedContextualRewriter, *expressions.CallExpression) {
	t.Helper()
	meta := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.BoolType, semantics.BoolType}, semantics.BoolType), "eq", utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(fu.Equal), []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull})
	name := fu.NewFunctionName("scoped", "eq")
	decl := functions.DeclarationFromMetadata(name, meta)
	ctx := fc.NewFunctionContext(fc.NewFunctionCatalog([]declarations.FunctionDeclaration{decl}), []fc.ImplementationRegistration{{Name: name, Signature: decl.Signature, Implementation: func(args []*semantics.Value) (*semantics.Value, error) {
		*evaluations++
		return semantics.NewBool(semantics.BoolType, args[0].Bool() == args[1].Bool()), nil
	}}})
	typ := semantics.BoolType.WithNullability(nullable)
	ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: typ.Kind(), Nullable: nullable}, typ, "x")
	handle, err := ctx.ComparisonFunction(fu.Equal, typ, semantics.BoolType)
	require.NoError(t, err)
	call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{ref, expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))})
	require.NoError(t, err)
	return NewScopedContextualRewriter(ctx), call
}

// Nonnullable publication preserves complete-region truth, guard occurrence and grouping without evaluating or cleaning up.
func TestScopedNonnullablePublication(t *testing.T) {
	evaluations := 0
	rule, g := scopedFixture(t, false, &evaluations)
	and := func(args ...expressions.Expression) *expressions.LogicalExpression {
		return expressions.NewLogicalExpression(expressions.And, args)
	}
	not := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{g})
	disjunction := expressions.NewLogicalExpression(expressions.Or, []expressions.Expression{g, not})
	for _, source := range []*expressions.LogicalExpression{and(g, g), and(g, not), and(g, disjunction), and(and(g, g), not)} {
		before := evaluations
		result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(source, struct{}{})
		require.NoError(t, err)
		require.Equal(t, before, evaluations)
		require.NotSame(t, source, result)
		require.True(t, source.Type().Equal(result.Type()))
		guards := selectGuards(rule.extractor, source)
		retained, err := guards[0].path.resolve(result)
		require.NoError(t, err)
		require.Same(t, g, retained)
		require.Equal(t, source.ChildCount(), result.ChildCount())
		for _, v := range []bool{false, true} {
			env := foldingEnvironment(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
				return utils.Some(semantics.NewBool(semantics.BoolType, v)), nil
			})
			left, err := interpreter.NewExpressionInterpreter().Evaluate(source, env)
			require.NoError(t, err)
			right, err := interpreter.NewExpressionInterpreter().Evaluate(result, env)
			require.NoError(t, err)
			require.True(t, left.Equal(right))
		}
	}
	// Arbitrary parent rejection discards its tentative descendants, while an independent sibling still improves.
	opaqueParent := foldingCall(t, semantics.BoolType, nil, g)
	source := and(g, opaqueParent, g)
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(source, struct{}{})
	require.NoError(t, err)
	require.Same(t, opaqueParent, result.ChildAt(1))
	require.IsType(t, &expressions.LiteralExpression{}, result.ChildAt(2))
	// An outer OR declines, leaving its independent AND child to ordinary descent.
	root := expressions.NewLogicalExpression(expressions.Or, []expressions.Expression{and(g, g), g})
	result, err = rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(root, struct{}{})
	require.NoError(t, err)
	require.IsType(t, &expressions.LiteralExpression{}, result.ChildAt(0).ChildAt(1))
	nullable, ng := scopedFixture(t, true, &evaluations)
	owner := and(ng, ng)
	result, err = rewriter.NewExpressionTreeRewriter[struct{}](nullable).Rewrite(owner, struct{}{})
	require.NoError(t, err)
	require.Same(t, ng, result.ChildAt(0))
	require.True(t, result.ChildAt(1).(*expressions.LiteralExpression).Value().Bool())
}

// Acceptance rejects foreign owners, stale evidence and lost guards before considering structural benefit.
func TestScopedAcceptance(t *testing.T) {
	evaluations := 0
	rule, g := scopedFixture(t, false, &evaluations)
	source := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{g, g})
	guard := selectGuards(rule.extractor, source)[0]
	value, err := newRewriteAttempt(source, guard)
	require.NoError(t, err)
	attempt, _ := value.Get()
	result, err := attempt.rewriteTentative(rule)
	require.NoError(t, err)
	require.Len(t, result.steps, 1)
	_, err = attempt.validateResult(result)
	require.NoError(t, err)
	another, err := newRewriteAttempt(source, guard)
	require.NoError(t, err)
	foreign, _ := another.Get()
	for _, mutate := range []func(*rewriteResult){
		func(r *rewriteResult) { r.owner = foreign },
		func(r *rewriteResult) { r.steps = nil },
		func(r *rewriteResult) { r.steps[0].path = occurrencePath{0} },
		func(r *rewriteResult) {
			r.expression = expressions.NewLogicalExpression(expressions.And, []expressions.Expression{r.steps[0].literal, g})
		},
		func(r *rewriteResult) { r.expression = source },
	} {
		bad := result
		bad.steps = append([]rewriteStep(nil), result.steps...)
		mutate(&bad)
		_, err := attempt.validateResult(bad)
		var failure *rewriter.RewriteError
		require.ErrorAs(t, err, &failure)
	}
	retry, err := attempt.rewrite(rule)
	require.NoError(t, err)
	_, present := retry.Get()
	require.True(t, present)
	require.Zero(t, evaluations)
}

func TestAttemptRewriteResult(t *testing.T) {
	evaluations := 0
	rule, g := scopedFixture(t, false, &evaluations)
	for _, test := range []struct {
		name    string
		target  expressions.Expression
		present bool
	}{
		{"accepted", g, true},
		{"unchanged", foldingCall(t, semantics.BoolType, nil, g), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{g, test.target})
			candidate, err := newRewriteAttempt(source, selectGuards(rule.extractor, source)[0])
			require.NoError(t, err)
			attempt, present := candidate.Get()
			require.True(t, present)
			result, err := attempt.rewrite(rule)
			require.NoError(t, err)
			_, present = result.Get()
			require.Equal(t, test.present, present)
		})
	}
	var invalid *rewriteAttempt
	result, err := invalid.rewrite(rule)
	require.Error(t, err)
	_, present := result.Get()
	require.False(t, present)
	source := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{g, g})
	candidate, err := newRewriteAttempt(source, selectGuards(rule.extractor, source)[0])
	require.NoError(t, err)
	attempt, present := candidate.Get()
	require.True(t, present)
	attempt.guard.path = occurrencePath{2}
	result, err = attempt.rewrite(rule)
	var failure *rewriter.RewriteError
	require.ErrorAs(t, err, &failure)
	_, present = result.Get()
	require.False(t, present)
	require.Zero(t, evaluations)
}

// An unhelpful first guard does not prevent a later stronger guard from publishing.
func TestScopedLaterGuard(t *testing.T) {
	calls := 0
	zero := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 0))
	one := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	template := contextualCall(t, utils.Some(fu.GreaterThan), utils.Optional[fu.BuiltInFunctionName]{}, semantics.BoolType, []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull}, &calls, zero, zero)
	ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: semantics.Int64Type.Kind()}, semantics.Int64Type, "x")
	weak, err := expressions.NewCallExpression(template.Context(), template.Handle(), []expressions.Expression{ref, zero})
	require.NoError(t, err)
	strong, err := expressions.NewCallExpression(template.Context(), template.Handle(), []expressions.Expression{ref, one})
	require.NoError(t, err)
	rule := NewScopedContextualRewriter(template.Context())
	source := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{weak, strong})
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(source, struct{}{})
	require.NoError(t, err)
	require.Same(t, strong, result.ChildAt(1))
	require.True(t, result.ChildAt(0).(*expressions.LiteralExpression).Value().Bool())
	blocked := foldingCall(t, semantics.BoolType, nil, weak)
	source = expressions.NewLogicalExpression(expressions.And, []expressions.Expression{weak, blocked})
	result, err = rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(source, struct{}{})
	require.NoError(t, err)
	require.Same(t, source, result)
	require.Zero(t, calls)
}
