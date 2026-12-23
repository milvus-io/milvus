package common_factoring_rewriter

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Absorbs redundant groups and extracts shared scalar factors without changing complete types.
// Retains fingerprint, admission, and omission memoization for its lifetime; not safe for concurrent use.
type CommonFactoringRewriter struct {
	rewriter.BaseExpressionRewriter[struct{}]
	// Shared scalar admission, matching and omission checks.
	analyzer *factorAnalyzer
}

var _ rewriter.ExpressionRewriter[struct{}] = (*CommonFactoringRewriter)(nil)

// Uses the supplied context for IN equality resolution.
func NewCommonFactoringRewriter(context *functioncontext.FunctionContext) *CommonFactoringRewriter {
	return &CommonFactoringRewriter{analyzer: newFactorAnalyzer(context)}
}

// Flattens regions, rewrites children, then applies absorption before extraction.
func (r *CommonFactoringRewriter) RewriteLogical(node *expressions.LogicalExpression, context struct{}, tree *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	rebuilt, err := tree.DefaultRewrite(flattenRegion(node), context)
	if err != nil {
		return utils.Optional[expressions.Expression]{}, err
	}
	result, err := r.absorb(flattenRegion(rebuilt.(*expressions.LogicalExpression)))
	if err != nil {
		return utils.Optional[expressions.Expression]{}, err
	}
	if group, ok := result.(*expressions.LogicalExpression); ok {
		result, err = r.extract(group)
		if err != nil {
			return utils.Optional[expressions.Expression]{}, err
		}
	}
	return utils.Some(result), nil
}
