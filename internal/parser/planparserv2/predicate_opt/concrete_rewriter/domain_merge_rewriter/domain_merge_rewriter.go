// Package domain_merge_rewriter merges same-column atoms in flat AND/OR
// regions by extracting exact per-column summaries, reconstructing one
// candidate, and replacing only strictly smaller groups. AND intersects the
// sets of values that satisfy each predicate; OR takes their union.
package domain_merge_rewriter

import (
	extraction "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/fact_extraction"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/reconstruction"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Merges same-column discrete and range atoms in flat AND/OR regions using
// exact extracted summaries and lossless reconstruction.
type DomainMergeRewriter struct {
	rewriter.BaseExpressionRewriter[struct{}]
	// Shared analysis service owning the attempt-local comparison-admission memo.
	extractor *extraction.ScalarExtractor
	// Candidate builder reusing the same target context.
	reconstructor *reconstruction.ScalarReconstructor
}

var _ rewriter.ExpressionRewriter[struct{}] = (*DomainMergeRewriter)(nil)

// Shares a context without executing functions or retaining mutable attempt state.
func NewDomainMergeRewriter(context *fc.FunctionContext) *DomainMergeRewriter {
	return &DomainMergeRewriter{
		extractor:     extraction.NewScalarExtractor(context),
		reconstructor: reconstruction.NewScalarReconstructor(context),
	}
}

// Rewrites children once and merges same-column groups in flat AND/OR regions;
// NOT and other boundaries request ordinary descent.
func (r *DomainMergeRewriter) RewriteLogical(node *expressions.LogicalExpression, _ struct{}, tree *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	absent := utils.Optional[expressions.Expression]{}
	if node.Operator() != expressions.And && node.Operator() != expressions.Or {
		return absent, nil
	}
	rebuilt, err := tree.DefaultRewrite(node, struct{}{})
	if err != nil {
		return absent, err
	}
	result, err := mergeSameColumnRegion(node.Operator(), rebuilt, rebuilt.Children(), r.extractor, r.reconstructor)
	if err != nil {
		return absent, err
	}
	return utils.Some(result), nil
}

// Reconstructs only the complete element body with filtering semantics.
func (r *DomainMergeRewriter) RewriteMatch(node *expressions.MatchExpression, _ struct{}, tree *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	return r.rewriteFilteringBody(node, tree)
}

// Keeps the optional document predicate tri-value preserving.
func (r *DomainMergeRewriter) RewriteElementFilter(node *expressions.ElementFilterExpression, _ struct{}, tree *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	return r.rewriteFilteringBody(node, tree)
}

// Descendants finish ordinary rewriting before the scope consumes its complete body.
func (r *DomainMergeRewriter) rewriteFilteringBody(node expressions.Expression, tree *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	absent := utils.Optional[expressions.Expression]{}
	rebuilt, err := tree.DefaultRewrite(node, struct{}{})
	if err != nil {
		return absent, err
	}
	body := rebuilt.ChildAt(0)
	summary, exact := r.extractor.Extract(body).Summary().Get()
	if !exact {
		return utils.Some(rebuilt), nil
	}
	candidate, present := r.reconstructor.Reconstruct(summary, reconstruction.TrueOnlyFiltering).Get()
	if !present || !candidate.Type().Equal(body.Type()) || !strictlySmaller(candidate, body) {
		return utils.Some(rebuilt), nil
	}
	children := append([]expressions.Expression(nil), rebuilt.Children()...)
	children[0] = candidate
	result, err := rebuilt.WithChildren(children)
	if err != nil {
		return absent, err
	}
	return utils.Some(result), nil
}
