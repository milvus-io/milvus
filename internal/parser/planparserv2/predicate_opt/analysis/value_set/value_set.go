package value_set

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Represents an immutable region of a non-null scalar universe using mathematical set membership.
// Operations require constructed supported representations and compatible Types; Contains requires a non-null value.
type ValueSet interface {
	Type() *semantics.Type
	// Renders diagnostics without the Type; text is neither serialization nor identity.
	String() string
	Contains(*semantics.Value) bool
	Union(ValueSet) ValueSet
	Intersect(ValueSet) ValueSet
	Difference(ValueSet) ValueSet
	IsSubsetOf(ValueSet) bool
	IsDisjointFrom(ValueSet) bool
	// Compares regions independently of representation and entry order.
	EqualsTo(ValueSet) bool
	Complement() ValueSet
	IsEmpty() bool
	IsUniversal() bool
	isValueSet()
}

// Allows representation subpackages to implement the marker; it supplies no behavior or access restriction.
type ValueSetMarker struct{}

func (ValueSetMarker) isValueSet() {}
