package expressions

import (
	"fmt"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Preserves one uninterpreted native occurrence with a complete trusted Type.
// Instances are immutable leaves; reuse their pointers rather than copying wrappers.
type OpaqueExpression struct {
	// Privately owned frozen native subtree, including unknown fields.
	expr *planpb.Expr
	// Complete effective result Type supplied by trusted interpretation.
	typ *semantics.Type
	// Optional diagnostic label, excluded from identity.
	displayName string
}

var _ Expression = (*OpaqueExpression)(nil)

// Shares a trusted well-formed, acyclic native subtree and its constructed complete Type.
// The caller must treat the retained subtree as immutable; construction neither validates the plan nor infers semantics.
func NewOpaqueExpression(expr *planpb.Expr, typ *semantics.Type, displayName string) *OpaqueExpression {
	assertions.True(expr != nil && expr.Expr != nil, "expected a populated native expression")
	assertions.True(typ != nil, "expected a constructed complete Type")
	return &OpaqueExpression{expr: expr, typ: typ, displayName: displayName}
}

// Returns the complete trusted result Type.
func (e *OpaqueExpression) Type() *semantics.Type { return e.typ }

// Identifies an uninterpreted preservation boundary.
func (e *OpaqueExpression) Kind() ExpressionKind { return OpaqueKind }

// Returns the optional diagnostic label.
func (e *OpaqueExpression) DisplayName() string { return e.displayName }

// Returns no semantic operands, regardless of the retained native subtree.
func (e *OpaqueExpression) Children() []Expression { return nil }

// Returns zero; native descendants are not exposed for rewriting.
func (e *OpaqueExpression) ChildCount() int { return 0 }

// Rejects every index in debug builds; leaves have no valid operand index.
func (e *OpaqueExpression) ChildAt(index int) Expression {
	assertions.True(false, "opaque expression has no semantic children")
	return nil
}

// Preserves occurrence identity for empty rebuilding and refuses nonempty operands.
func (e *OpaqueExpression) WithChildren(children []Expression) (Expression, error) {
	if len(children) != 0 {
		return nil, &ExpressionError{category: IncompatibleChildren, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: opaque expression accepts no semantic children")}
	}
	return e, nil
}

// Compares occurrence pointers, never native content; equality does not authorize duplication or elimination.
func (e *OpaqueExpression) Equal(other Expression) bool {
	opaque, ok := other.(*OpaqueExpression)
	return ok && e == opaque
}

// Describes the Type and label without traversing the retained native subtree.
func (e *OpaqueExpression) String() string {
	return fmt.Sprintf("opaque(type=%s, name=%q)", e.typ, e.displayName)
}

// Returns the retained subtree for terminal export; callers must not mutate it while retaining the expression.
func (e *OpaqueExpression) ToExpr() (*planpb.Expr, error) {
	return e.expr, nil
}

// Marks a package-owned expression variant.
func (*OpaqueExpression) isExpression() {}
