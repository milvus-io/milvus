package orchestration

import (
	cr "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter"
	factoring "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/common_factoring_rewriter"
	merge "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/domain_merge_rewriter"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/scoped_contextual_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Applies the finite rewrite schedule before validated export.
func Optimize(source *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
	return attempt(source, schema, validate, rewrite)
}

// rewrite applies the fixed schedule using the supplied function context.
func rewrite(root expressions.Expression, context *functioncontext.FunctionContext) (expressions.Expression, error) {
	return applyRewriters(root, rewriteRules(context))
}

// rewriteRules constructs the ordered pass sequence for an attempt.
func rewriteRules(context *functioncontext.FunctionContext) []rewriter.ExpressionRewriter[struct{}] {
	return []rewriter.ExpressionRewriter[struct{}]{
		cr.NewTermNormalizationRewriter(context),
		cr.NewLogicalFlatteningRewriter(),
		scoped.NewScopedContextualRewriter(context),
		cr.NewBooleanCleanupRewriter(context),
		factoring.NewCommonFactoringRewriter(context),
		// Merge scalar residuals exposed by factoring, then remove generated constants.
		merge.NewDomainMergeRewriter(context),
		cr.NewBooleanCleanupRewriter(context),
		cr.NewArrayContainsNormalizationRewriter(),
		cr.NewArrayContainmentGroupingRewriter(),
	}
}

// applyRewriters runs each rule once and stops at the first failure.
func applyRewriters(root expressions.Expression, rules []rewriter.ExpressionRewriter[struct{}]) (expressions.Expression, error) {
	for i, rule := range rules {
		next, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(root, struct{}{})
		if err != nil {
			return nil, merr.Wrapf(err, "predicate rewrite pass %d", i+1)
		}
		root = next
	}
	return root, nil
}
