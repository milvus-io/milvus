package expressions

import (
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Selects Boolean composition; zero is invalid.
type LogicalOperator uint8

const (
	// N-ary conjunction, preserving operand order and grouping.
	And LogicalOperator = iota + 1
	// N-ary disjunction, preserving operand order and grouping.
	Or
	// Unary Boolean negation.
	Not
)

// Returns the diagnostic operator name; callers use defined constants only.
func (o LogicalOperator) String() string {
	switch o {
	case And:
		return "AND"
	case Or:
		return "OR"
	case Not:
		return "NOT"
	default:
		assertions.True(false, "expected a defined logical operator")
		return ""
	}
}

// Represents immutable ordered Boolean composition without evaluating or simplifying operands.
// Result nullability is conservative: any nullable operand makes the result nullable.
type LogicalExpression struct {
	// Complete Boolean result Type.
	typ *semantics.Type
	// Boolean operation with unary NOT and n-ary AND/OR.
	operator LogicalOperator
	// Privately owned ordered slice of immutable operands.
	children []Expression
}

var _ Expression = (*LogicalExpression)(nil)

// Copies Boolean operands, requiring at least two for AND/OR or one for NOT.
// Defined operators, constructed Boolean operands and matching arity are asserted preconditions.
func NewLogicalExpression(operator LogicalOperator, children []Expression) *LogicalExpression {
	assertions.True(operator == And || operator == Or || operator == Not, "expected a defined logical operator")
	assertions.True((operator == Not && len(children) == 1) || (operator != Not && len(children) >= 2), "logical operand count must match operator")
	nullable := false
	for _, child := range children {
		assertions.True(child != nil, "expected a constructed logical operand")
		assertions.True(child.Type().Kind() == schemapb.DataType_Bool, "logical operands must be Boolean")
		nullable = nullable || child.Type().Nullable()
	}
	typ := semantics.BoolType
	if nullable {
		typ = semantics.BoolTypeNullable
	}
	return &LogicalExpression{typ: typ, operator: operator, children: append([]Expression(nil), children...)}
}

// Returns the Boolean operation.
func (e *LogicalExpression) Operator() LogicalOperator { return e.operator }

// Returns the complete conservative Boolean result Type.
func (e *LogicalExpression) Type() *semantics.Type { return e.typ }

// Identifies Boolean composition.
func (e *LogicalExpression) Kind() ExpressionKind { return LogicalKind }

// Returns ordered immutable operands in a caller-owned slice.
func (e *LogicalExpression) Children() []Expression { return append([]Expression(nil), e.children...) }

// Returns the operand count without copying them.
func (e *LogicalExpression) ChildCount() int { return len(e.children) }

// Returns an existing operand; the index must be in range.
func (e *LogicalExpression) ChildAt(index int) Expression {
	return e.children[index]
}

// Preserves the operator and complete result Type; unchanged operand pointers reuse the receiver.
// Rebuilt nodes adopt the caller's children slice, which the caller must not mutate afterward.
func (e *LogicalExpression) WithChildren(children []Expression) (Expression, error) {
	if (e.operator == Not && len(children) != 1) || (e.operator != Not && len(children) < 2) {
		return nil, &ExpressionError{category: IncompatibleChildren, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: logical operand count does not match operator")}
	}
	nullable := false
	for _, child := range children {
		assertions.True(child != nil, "expected a constructed logical operand")
		if child.Type().Kind() != schemapb.DataType_Bool {
			return nil, &ExpressionError{category: IncompatibleChildren, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: logical operands must be Boolean")}
		}
		nullable = nullable || child.Type().Nullable()
	}
	typ := semantics.BoolType
	if nullable {
		typ = semantics.BoolTypeNullable
	}
	if !e.typ.Equal(typ) {
		return nil, &ExpressionError{category: IncompatibleChildren, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: replacement changes logical result Type")}
	}
	unchanged := len(children) == len(e.children)
	if unchanged {
		for i, child := range children {
			unchanged = unchanged && child == e.children[i]
		}
	}
	if unchanged {
		return e, nil
	}
	return &LogicalExpression{typ: typ, operator: e.operator, children: children}, nil
}

// Compares operator, complete Type and ordered operands independently of native encoding.
func (e *LogicalExpression) Equal(other Expression) bool {
	logical, ok := other.(*LogicalExpression)
	if !ok || e.operator != logical.operator || !e.typ.Equal(logical.typ) || len(e.children) != len(logical.children) {
		return false
	}
	for i, child := range e.children {
		if !child.Equal(logical.children[i]) {
			return false
		}
	}
	return true
}

// Returns diagnostic text without flattening the expression tree.
func (e *LogicalExpression) String() string {
	children := make([]string, len(e.children))
	for i, child := range e.children {
		children[i] = child.String()
	}
	return e.operator.String() + "(" + strings.Join(children, ", ") + "): " + e.typ.String()
}

// Builds a native tree from the operator and children, preserving operand export failures.
func (e *LogicalExpression) ToExpr() (*planpb.Expr, error) {
	operands := make([]*planpb.Expr, len(e.children))
	for i, child := range e.children {
		operand, err := child.ToExpr()
		if err != nil {
			return nil, merr.Wrapf(err, "predicate_opt: export logical operand %d", i)
		}
		operands[i] = operand
	}
	if e.operator == Not {
		// Only typed null tests own their exported descriptor. Leave opaque
		// carriers untouched even when they contain a native NullExpr.
		if test := operands[0].GetNullExpr(); test != nil {
			switch child := e.children[0].(type) {
			case *SpecialFormExpression:
				if child.Form() == IsNull {
					return &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: test.ColumnInfo, Op: planpb.NullExpr_IsNotNull}}}, nil
				}
			case *LogicalExpression:
				// Scoped IS NOT NULL imports as NOT(IS_NULL).
				if child.Operator() == Not && test.ColumnInfo.IsElementLevel && test.Op == planpb.NullExpr_IsNotNull {
					return &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: test.ColumnInfo, Op: planpb.NullExpr_IsNull}}}, nil
				}
			}
		}
		return &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: operands[0]}}}, nil
	}
	op := planpb.BinaryExpr_LogicalAnd
	if e.operator == Or {
		op = planpb.BinaryExpr_LogicalOr
	}
	// Native expressions remain binary; split in order without changing semantic grouping boundaries.
	var encode func([]*planpb.Expr) *planpb.Expr
	encode = func(children []*planpb.Expr) *planpb.Expr {
		if len(children) == 1 {
			return children[0]
		}
		mid := len(children) / 2
		return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: op, Left: encode(children[:mid]), Right: encode(children[mid:])}}}
	}
	return encode(operands), nil
}

// Marks a package-owned expression variant.
func (*LogicalExpression) isExpression() {}
