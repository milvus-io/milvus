package expressions

import (
	"bytes"
	"fmt"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Quantifies a Boolean element body within one immutable binding occurrence.
type MatchExpression struct {
	predicate    Expression
	fieldScopeId *FieldScopeId
	// Borrowed immutable native wrapper; the typed predicate supplies its body.
	carrier *planpb.Expr
}

var _ Expression = (*MatchExpression)(nil)

// Borrows immutable native metadata and attaches a typed body to its existing binding.
func NewMatchExpression(source *planpb.Expr, predicate Expression, scope *FieldScopeId) *MatchExpression {
	assertions.True(source != nil && source.GetMatchExpr() != nil, "expected a native MATCH wrapper")
	node := source.GetMatchExpr()
	assertions.True(node.StructName != "" && scope != nil, "expected a named MATCH binding")
	assertions.True(node.MatchType >= planpb.MatchType_MatchAll && node.MatchType <= planpb.MatchType_MatchExact, "expected a supported MATCH mode")
	assertions.True(predicate != nil && predicate.Type().Kind() == semantics.BoolType.Kind(), "expected a Boolean MATCH body")
	return &MatchExpression{predicate: predicate, fieldScopeId: scope, carrier: source}
}

func (e *MatchExpression) Predicate() Expression       { return e.predicate }
func (e *MatchExpression) FieldScopeId() *FieldScopeId { return e.fieldScopeId }
func (e *MatchExpression) StructName() string          { return e.carrier.GetMatchExpr().StructName }
func (e *MatchExpression) MatchType() planpb.MatchType { return e.carrier.GetMatchExpr().MatchType }
func (e *MatchExpression) Count() int64                { return e.carrier.GetMatchExpr().Count }

// Keeps row validity and quantified empty-array semantics independent of body nullability.
func (e *MatchExpression) Type() *semantics.Type  { return semantics.BoolTypeNullable }
func (e *MatchExpression) Kind() ExpressionKind   { return MatchKind }
func (e *MatchExpression) Children() []Expression { return []Expression{e.predicate} }
func (e *MatchExpression) ChildCount() int        { return 1 }
func (e *MatchExpression) ChildAt(index int) Expression {
	assertions.True(index == 0, "MATCH has one child")
	return e.predicate
}

// Replaces the Boolean body without changing the binding or wrapper metadata.
func (e *MatchExpression) WithChildren(children []Expression) (Expression, error) {
	if len(children) != 1 {
		return nil, &ExpressionError{category: IncompatibleChildren, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: MATCH requires one body")}
	}
	assertions.True(children[0] != nil, "expected a constructed MATCH body")
	if children[0].Type().Kind() != semantics.BoolType.Kind() {
		return nil, &ExpressionError{category: IncompatibleChildren, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: MATCH body must remain Boolean")}
	}
	if children[0] == e.predicate {
		return e, nil
	}
	return &MatchExpression{predicate: children[0], fieldScopeId: e.fieldScopeId, carrier: e.carrier}, nil
}

// Retains binding identity and all wrapper metadata, including unknown fields.
func (e *MatchExpression) Equal(other Expression) bool {
	match, ok := other.(*MatchExpression)
	return ok && e.isSameBinding(match) && e.predicate.Equal(match.predicate)
}

func (e *MatchExpression) String() string {
	return fmt.Sprintf("match(%q, %s, count=%d)[%s]: %s", e.StructName(), e.MatchType(), e.Count(), e.predicate, e.Type())
}

// Exports a fresh wrapper while retaining the quantified body even when it is constant.
func (e *MatchExpression) ToExpr() (*planpb.Expr, error) {
	predicate, err := e.predicate.ToExpr()
	if err != nil {
		return nil, err
	}
	node := &planpb.MatchExpr{StructName: e.StructName(), MatchType: e.MatchType(), Count: e.Count(), Predicate: predicate}
	node.ProtoReflect().SetUnknown(bytes.Clone(e.carrier.GetMatchExpr().ProtoReflect().GetUnknown()))
	result := &planpb.Expr{IsTemplate: e.carrier.IsTemplate, Expr: &planpb.Expr_MatchExpr{MatchExpr: node}}
	result.ProtoReflect().SetUnknown(bytes.Clone(e.carrier.ProtoReflect().GetUnknown()))
	return result, nil
}

func (*MatchExpression) isExpression() {}

// Compares wrapper metadata independently of the superseded native body.
func (e *MatchExpression) isSameBinding(other *MatchExpression) bool {
	return e.fieldScopeId == other.fieldScopeId && e.StructName() == other.StructName() &&
		e.MatchType() == other.MatchType() && e.Count() == other.Count() && e.carrier.IsTemplate == other.carrier.IsTemplate &&
		bytes.Equal(e.carrier.ProtoReflect().GetUnknown(), other.carrier.ProtoReflect().GetUnknown()) &&
		bytes.Equal(e.carrier.GetMatchExpr().ProtoReflect().GetUnknown(), other.carrier.GetMatchExpr().ProtoReflect().GetUnknown())
}
