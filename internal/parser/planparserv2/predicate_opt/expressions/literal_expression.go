package expressions

import (
	"unicode/utf8"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Holds an immutable typed constant without an eagerly built native carrier.
// Construction is required; the zero value is invalid.
type LiteralExpression struct {
	// Complete effective result Type, shared with the retained Value.
	typ *semantics.Type
	// Shared immutable semantic value.
	value *semantics.Value
	// Optional name of the expression template the value was filled from; kept
	// so unchanged exports can reattach it. Rewrites may consume this metadata.
	templateVariableName string
}

var _ Expression = (*LiteralExpression)(nil)

// NewLiteralExpression shares an immutable Value. Callers must ensure LiteralEncodable(value).
func NewLiteralExpression(value *semantics.Value) *LiteralExpression {
	return newLiteralExpression(value, "")
}

// NewTemplateLiteralExpression shares a constructed Value like NewLiteralExpression and
// additionally records the expression template its value was filled from.
func NewTemplateLiteralExpression(value *semantics.Value, templateVariableName string) *LiteralExpression {
	return newLiteralExpression(value, templateVariableName)
}

func newLiteralExpression(value *semantics.Value, templateVariableName string) *LiteralExpression {
	assertions.True(value != nil, "expected a constructed Value")
	if assertions.Enabled {
		assertions.True(LiteralEncodable(value), "expected a supported native literal encoding")
	}
	return &LiteralExpression{typ: value.Type(), value: value, templateVariableName: templateVariableName}
}

// Reports native encoding support for a constructed Value, including nested elements.
func LiteralEncodable(value *semantics.Value) bool {
	if value.IsNull() {
		return false
	}
	switch value.Type().Kind() {
	case schemapb.DataType_Struct:
		return false
	case schemapb.DataType_VarChar:
		return utf8.ValidString(value.VarChar())
	case schemapb.DataType_Array:
		for i := 0; i < value.ElementCount(); i++ {
			if !LiteralEncodable(value.ElementAt(i)) {
				return false
			}
		}
	}
	return true
}

// Returns the shared immutable constant.
func (e *LiteralExpression) Value() *semantics.Value { return e.value }

// Returns the name of the expression template the value was filled from, or empty.
func (e *LiteralExpression) TemplateVariableName() string { return e.templateVariableName }

// Returns the exact Value Type, including nullability and nested metadata.
func (e *LiteralExpression) Type() *semantics.Type { return e.typ }

// Identifies a typed constant.
func (e *LiteralExpression) Kind() ExpressionKind { return LiteralKind }

// Returns no operands, including for composite constants.
func (e *LiteralExpression) Children() []Expression { return nil }

// Returns zero because value elements are not expression operands.
func (e *LiteralExpression) ChildCount() int { return 0 }

// Rejects every index in debug builds; leaves have no valid operand index.
func (e *LiteralExpression) ChildAt(index int) Expression {
	assertions.True(false, "literal has no expression children")
	return nil
}

// Reuses the receiver for an empty operand list and refuses nonempty replacements.
func (e *LiteralExpression) WithChildren(children []Expression) (Expression, error) {
	if len(children) != 0 {
		return nil, &ExpressionError{category: IncompatibleChildren, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: literal accepts no expression children")}
	}
	return e, nil
}

// Compares complete typed values and template provenance.
func (e *LiteralExpression) Equal(other Expression) bool {
	literal, ok := other.(*LiteralExpression)
	return ok && e.templateVariableName == literal.templateVariableName && e.value.Equal(literal.value)
}

// Hide template-bound values while retaining their type.
func (e *LiteralExpression) String() string {
	if e.templateVariableName != "" {
		return e.typ.String() + "(<redacted>)"
	}
	return e.value.String()
}

// Encodes Boolean constants as predicates and borrows native values for other literals.
func (e *LiteralExpression) ToExpr() (*planpb.Expr, error) {
	// Encodability is asserted at construction. Reject missing payloads in constant
	// time so a NULL Boolean cannot be exported as false in release builds.
	if !e.value.HasGenericValue() {
		return nil, unsupportedLiteral("literal has no supported native encoding")
	}
	if e.typ.Kind() == schemapb.DataType_Bool {
		result := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
		if !e.value.Bool() {
			result = &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: result}}}
		}
		return result, nil
	}
	return &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: e.value.GetGenericValue(), TemplateVariableName: e.templateVariableName}}}, nil
}

// Reports an encoding capability refusal independently of semantic validity.
func unsupportedLiteral(reason string) error {
	return &ExpressionError{category: UnsupportedExpression, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: "+reason)}
}

// Marks a package-owned expression variant.
func (*LiteralExpression) isExpression() {}
