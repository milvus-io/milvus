package translation

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Interprets native Boolean negation without folding its child.
func (t *Translator) translateUnary(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr.GetUnaryExpr()
	assertions.True(source != nil, "expected a unary payload")
	if source.Op != planpb.UnaryExpr_Not {
		return nil, merr.Wrapf(merr.ErrServiceUnimplemented, "predicate translation: unsupported unary operator %s", source.Op)
	}
	return t.translateLogical(expressions.Not, []*planpb.Expr{source.Child}, expectedType, context)
}

// Maps binary Boolean operations while retaining their original grouping and operand order.
func (t *Translator) translateBinary(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr.GetBinaryExpr()
	assertions.True(source != nil, "expected a binary payload")
	var operator expressions.LogicalOperator
	switch source.Op {
	case planpb.BinaryExpr_LogicalAnd:
		operator = expressions.And
	case planpb.BinaryExpr_LogicalOr:
		operator = expressions.Or
	default:
		return nil, merr.Wrapf(merr.ErrServiceUnimplemented, "predicate translation: unsupported binary operator %s", source.Op)
	}
	return t.translateLogical(operator, []*planpb.Expr{source.Left, source.Right}, expectedType, context)
}

// Translates children in order and relies on logical construction for Boolean operand validity.
func (t *Translator) translateLogical(operator expressions.LogicalOperator, sources []*planpb.Expr, expectedType *semantics.Type, context translatorContext) (expressions.Expression, error) {
	children := make([]expressions.Expression, len(sources))
	for i, source := range sources {
		child, err := t.fromExpr(source, semantics.BoolType, context)
		if err != nil {
			return nil, err
		}
		children[i] = child
	}
	if assertions.Enabled {
		assertions.True(expectedType == nil || semantics.BoolType.EqualIgnoringOuterNullability(expectedType), "expected a Boolean logical result Type")
	}
	logical := expressions.NewLogicalExpression(operator, children)
	return logical, nil
}
