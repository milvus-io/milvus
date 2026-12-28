// Package expressions defines immutable typed scalar expressions for predicate optimization.
package expressions

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Classifies optimizer semantics independently of native protobuf variants; zero is invalid.
type ExpressionKind uint8

const (
	// A typed constant with a supported native carrier.
	LiteralKind ExpressionKind = iota + 1
	// A bound field or supported nested path.
	ReferenceKind
	// An ordinary scalar function with a resolved handle.
	CallKind
	// Boolean AND, OR or NOT.
	LogicalKind
	// IN predicate or NULL testing with form-specific semantics.
	SpecialFormKind
	// A typed native region preserved without traversing its contents.
	OpaqueKind
	// Element_filter: an opaque element-scoped predicate AND an optional document predicate.
	ElementFilterKind
	// A quantified Boolean body over a struct-array binding.
	MatchKind
	// A native full-text predicate over a scalar text column.
	TextMatchKind
)

// Describes an immutable scalar computation with complete effective typing.
// Implementations are package-owned concrete pointers; receivers and expression inputs must be valid and non-nil.
type Expression interface {
	// Returns the complete effective result Type.
	Type() *semantics.Type
	// Returns the fixed semantic category of the concrete variant.
	Kind() ExpressionKind
	// Returns ordered immutable operands in a caller-owned slice.
	Children() []Expression
	// Returns the number of ordered operands without copying them.
	ChildCount() int
	// Returns an existing operand without allocating; the index must be in range.
	ChildAt(index int) Expression
	// Rebuilds with compatible operands while preserving the complete result Type and semantic kind.
	// Checks local validity, not equivalence; unchanged child pointers may reuse the receiver.
	WithChildren(children []Expression) (Expression, error)
	// Compares typed semantic structure independently of native representation; this is not algebraic equivalence.
	Equal(other Expression) bool
	// Structural equality suffices; ordered comparison also ignores bound literal provenance.
	// A mismatch does not prove semantic inequality, and a match does not authorize rewriting.
	EquivalentConservatively(other Expression) bool
	// Returns diagnostic text, not serialization or an identity key.
	String() string
	// Exports a potentially shared native representation; clone before mutation if retaining the expression.
	// Returns an error for unsupported encodings.
	ToExpr() (*planpb.Expr, error)
	// Marks package-owned implementations; external wrappers are unsupported.
	isExpression()
}
