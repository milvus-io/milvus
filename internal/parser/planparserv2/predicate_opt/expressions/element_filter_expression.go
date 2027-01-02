package expressions

import (
	"fmt"
	"strings"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Selects elements within one binding, optionally restricted by a document predicate.
// Child 0 is the element body; child 1 is the document predicate when present.
type ElementFilterExpression struct {
	elementExpr  Expression
	predicate    Expression
	structName   string
	fieldScopeId *FieldScopeId
	typ          *semantics.Type
}

var _ Expression = (*ElementFilterExpression)(nil)

// Attaches a Boolean element body and optional document predicate to a named binding.
func NewElementFilterExpression(elementExpr Expression, predicate Expression, structName string, fieldScopeId *FieldScopeId) *ElementFilterExpression {
	assertions.True(elementExpr != nil, "expected an element-scoped expression")
	assertions.True(elementExpr.Type().Kind() == semantics.BoolType.Kind(), "element expression must be Boolean")
	assertions.True(structName != "" && fieldScopeId != nil, "expected a named element-filter binding")
	assertions.True(predicate == nil || predicate.Type().Kind() == semantics.BoolType.Kind(), "document predicate must be Boolean")
	return &ElementFilterExpression{
		elementExpr:  elementExpr,
		predicate:    predicate,
		structName:   structName,
		fieldScopeId: fieldScopeId,
		typ:          semantics.BoolTypeNullable,
	}
}

func (e *ElementFilterExpression) ElementExpr() Expression     { return e.elementExpr }
func (e *ElementFilterExpression) FieldScopeId() *FieldScopeId { return e.fieldScopeId }

func (e *ElementFilterExpression) Predicate() Expression { return e.predicate }

func (e *ElementFilterExpression) StructName() string { return e.structName }

func (e *ElementFilterExpression) Type() *semantics.Type { return e.typ }

func (e *ElementFilterExpression) Kind() ExpressionKind { return ElementFilterKind }

// Returns ordered children: the element body and, when present, the document predicate.
func (e *ElementFilterExpression) Children() []Expression {
	if e.predicate == nil {
		return []Expression{e.elementExpr}
	}
	return []Expression{e.elementExpr, e.predicate}
}

// Returns one or two depending on whether a document predicate is present.
func (e *ElementFilterExpression) ChildCount() int {
	if e.predicate == nil {
		return 1
	}
	return 2
}

// Returns index 0 (element expression) or index 1 (document predicate, only when present).
func (e *ElementFilterExpression) ChildAt(index int) Expression {
	switch index {
	case 0:
		return e.elementExpr
	case 1:
		assertions.True(e.predicate != nil, "document predicate index requires a present predicate")
		return e.predicate
	default:
		assertions.True(false, "element_filter has at most two children")
		return nil
	}
}

// Replaces Boolean children while preserving the binding and their element/document positions.
func (e *ElementFilterExpression) WithChildren(children []Expression) (Expression, error) {
	if len(children) != 1 && len(children) != 2 {
		return nil, &ExpressionError{category: IncompatibleChildren, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: element_filter operand count must be one or two")}
	}
	if assertions.Enabled {
		for _, child := range children {
			assertions.True(child != nil, "expected a constructed element_filter operand")
		}
	}
	elementExpr := children[0]
	if elementExpr.Type().Kind() != semantics.BoolType.Kind() {
		return nil, &ExpressionError{category: IncompatibleChildren, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: element expression must remain Boolean")}
	}
	var predicate Expression
	if len(children) == 2 {
		if children[1].Type().Kind() != semantics.BoolType.Kind() {
			return nil, &ExpressionError{category: IncompatibleChildren, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: document predicate must be Boolean")}
		}
		predicate = children[1]
	}
	if (e.predicate == nil) == (predicate == nil) && elementExpr == e.elementExpr && (predicate == nil || predicate == e.predicate) {
		return e, nil
	}
	return NewElementFilterExpression(elementExpr, predicate, e.structName, e.fieldScopeId), nil
}

// Compares binding identity and both predicates.
func (e *ElementFilterExpression) Equal(other Expression) bool {
	filter, ok := other.(*ElementFilterExpression)
	if !ok || e.fieldScopeId != filter.fieldScopeId || e.structName != filter.structName || !e.typ.Equal(filter.typ) || !e.elementExpr.Equal(filter.elementExpr) {
		return false
	}
	if e.predicate == nil || filter.predicate == nil {
		return e.predicate == filter.predicate
	}
	return e.predicate.Equal(filter.predicate)
}

// Returns typed diagnostic text without evaluating the retained subtrees.
func (e *ElementFilterExpression) String() string {
	parts := []string{e.elementExpr.String()}
	if e.predicate != nil {
		parts = append(parts, e.predicate.String())
	}
	return fmt.Sprintf("element_filter(%s)[%s]: %s", e.structName, strings.Join(parts, ", "), e.typ)
}

// Exports both predicates in their native positions, retaining the wrapper even for constant bodies.
func (e *ElementFilterExpression) ToExpr() (*planpb.Expr, error) {
	elementExpr, err := e.elementExpr.ToExpr()
	if err != nil {
		return nil, err
	}
	var predicate *planpb.Expr
	if e.predicate != nil {
		predicate, err = e.predicate.ToExpr()
		if err != nil {
			return nil, err
		}
	}
	return &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{
		ElementExpr: elementExpr,
		StructName:  e.structName,
		Predicate:   predicate,
	}}}, nil
}

func (*ElementFilterExpression) isExpression() {}
