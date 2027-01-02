package scoped_contextual_rewriter

import (
	extraction "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/fact_extraction"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Replaces predicates under retained guards without local cleanup.
// Admitted functions and reference bindings must be stable, pure and successful on valid inputs.
type ScopedContextualRewriter struct {
	rewriter.BaseExpressionRewriter[struct{}]
	// Stable equality service for IN; calls retain their own contexts.
	context *fc.FunctionContext
	// Shared analysis service owning the attempt-local comparison-admission memo.
	extractor *extraction.ScalarExtractor
}

var _ rewriter.ExpressionRewriter[struct{}] = (*ScopedContextualRewriter)(nil)

// Shares a context without executing functions or retaining mutable attempt state.
func NewScopedContextualRewriter(context *fc.FunctionContext) *ScopedContextualRewriter {
	assertions.True(context != nil, "expected a function context")
	return &ScopedContextualRewriter{
		context:   context,
		extractor: extraction.NewScalarExtractor(context),
	}
}

// Publishes the first accepted region in guard order; absence requests ordinary descent without scoped assumptions.
func (r *ScopedContextualRewriter) RewriteLogical(source *expressions.LogicalExpression, _ struct{}, _ *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	assertions.True(r != nil && r.extractor != nil, "expected a constructed scoped rewriter")
	absent := utils.Optional[expressions.Expression]{}
	for _, guard := range selectGuards(r.extractor, source) {
		candidate, err := newRewriteAttempt(source, guard)
		if err != nil {
			return absent, err
		}
		attempt, present := candidate.Get()
		if !present {
			continue
		}
		accepted, err := attempt.rewrite(r)
		if err != nil {
			return absent, err
		}
		if _, present := accepted.Get(); present {
			return accepted, nil
		}
	}
	return absent, nil
}
