package translation

import (
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Translates the element body in its own binding and the document predicate outside it.
func (t *Translator) translateElementFilter(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr.GetElementFilterExpr()
	assertions.True(source != nil, "expected an element-filter payload")
	assertions.True(source.ElementExpr != nil, "expected an element-scoped predicate payload")
	if assertions.Enabled {
		assertions.True(expectedType == nil || semantics.BoolType.EqualIgnoringOuterNullability(expectedType), "expected a Boolean element_filter result Type")
	}
	assertions.True(context.fieldScopeId == nil, "expected element_filter outside an element scope")
	elementContext := context
	elementContext.fieldScopeId = new(expressions.FieldScopeId)
	elementExpr, err := t.fromExpr(source.ElementExpr, semantics.BoolType, elementContext)
	if err != nil {
		if !errors.Is(err, merr.ErrServiceUnimplemented) {
			return nil, err
		}
		elementExpr = preserveOpaquePredicate(source.ElementExpr, semantics.BoolType, "unsupported element filter body")
	}
	if source.Predicate == nil {
		return expressions.NewElementFilterExpression(elementExpr, nil, source.StructName, elementContext.fieldScopeId), nil
	}
	predicate, err := t.fromExpr(source.Predicate, semantics.BoolType, context)
	if err != nil {
		return nil, err
	}
	return expressions.NewElementFilterExpression(elementExpr, predicate, source.StructName, elementContext.fieldScopeId), nil
}
