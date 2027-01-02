package concrete_rewriter

import (
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Replaces singleton literal contains-any with contains, preserving input evaluation and complete Types.
// Registered array containment functions must supply matching, stable, effect-free and successful semantics.
type ArrayContainsNormalizationRewriter struct {
	rewriter.BaseExpressionRewriter[struct{}]
}

var _ rewriter.ExpressionRewriter[struct{}] = (*ArrayContainsNormalizationRewriter)(nil)

// Creates a stateless rule; each call supplies its own lookup context.
func NewArrayContainsNormalizationRewriter() *ArrayContainsNormalizationRewriter {
	return &ArrayContainsNormalizationRewriter{}
}

// Rewrites children once and retains the rebuilt call when normalization is inapplicable.
func (r *ArrayContainsNormalizationRewriter) RewriteCall(node *expressions.CallExpression, context struct{}, tree *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	rebuilt, err := tree.DefaultRewrite(node, context)
	if err != nil {
		return utils.Optional[expressions.Expression]{}, err
	}
	result, err := normalizeSingletonArrayContains(rebuilt.(*expressions.CallExpression))
	if err != nil {
		return utils.Optional[expressions.Expression]{}, err
	}
	return utils.Some(result), nil
}

// Inspects literal shape before querying the source and replacement invocation contracts.
func normalizeSingletonArrayContains(call *expressions.CallExpression) (expressions.Expression, error) {
	if call.ChildCount() != 2 {
		return call, nil
	}
	input := call.ChildAt(0)
	element, array := input.Type().Element()
	if !array || element.Nullable() {
		return call, nil
	}
	literal, ok := call.ChildAt(1).(*expressions.LiteralExpression)
	if !ok || literal.Type().Nullable() {
		return call, nil
	}
	candidateElement, array := literal.Type().Element()
	if !array || !candidateElement.Equal(element) || literal.Value().ElementCount() != 1 {
		return call, nil
	}
	ctx := call.Context()
	source, err := ctx.Metadata(call.Handle())
	if err != nil {
		return nil, err
	}
	if name, _ := source.BuiltInName().Get(); name != functionutils.BuiltInArrayContainsAny {
		return call, nil
	}
	handle, err := ctx.LookupBuiltInFunction(functionutils.BuiltInArrayContains, []*semantics.Type{input.Type(), element})
	if err != nil {
		// Only an explicit catalog miss is benign; ambiguity and contract failures propagate.
		var failure *functioncontext.CatalogError
		if errors.As(err, &failure) && failure.Category() == functioncontext.UnsupportedLookup {
			return call, nil
		}
		return nil, err
	}
	// The sole element has the same provenance as its containing literal.
	value := literal.Value().ElementAt(0)
	var candidate *expressions.LiteralExpression
	if name := literal.TemplateVariableName(); name != "" {
		candidate = expressions.NewTemplateLiteralExpression(value, name)
	} else {
		candidate = expressions.NewLiteralExpression(value)
	}
	replacement, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{input, candidate})
	if err != nil {
		return nil, err
	}
	if !replacement.Type().Equal(call.Type()) {
		return call, nil
	}
	return replacement, nil
}
