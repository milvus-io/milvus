package interpreter

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Applies three-valued logic only after all ordered operands are known; decisive values never suppress errors or residuals.
func (i *ExpressionInterpreter) evaluateLogical(node *expressions.LogicalExpression, environment Environment, partial bool) (Result, error) {
	values, children, allKnown, err := i.evaluateChildren(node, environment, partial)
	if err != nil {
		return Result{}, err
	}
	if !allKnown {
		return residualWithChildren(node, children)
	}
	if node.Operator() == expressions.Not {
		if values[0].IsNull() {
			return NewKnownResult(node.Type(), semantics.NewNull(node.Type()))
		}
		return NewKnownResult(node.Type(), semantics.NewBool(node.Type(), !values[0].Bool()))
	}
	neutral := node.Operator() == expressions.And
	hasNull, decisive := false, false
	for _, value := range values {
		if value.IsNull() {
			hasNull = true
		} else {
			decisive = decisive || value.Bool() != neutral
		}
	}
	if !decisive && hasNull {
		return NewKnownResult(node.Type(), semantics.NewNull(node.Type()))
	}
	return NewKnownResult(node.Type(), semantics.NewBool(node.Type(), neutral != decisive))
}
