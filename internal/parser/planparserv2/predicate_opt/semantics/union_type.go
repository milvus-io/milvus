package semantics

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

// Identifies an optimizer-only domain; never encode this tag in a native schema.
const UnionKind schemapb.DataType = -1

// Combines one or more alternatives, flattening unions and removing structural duplicates.
// Alternative nullability moves to the root; a single remaining alternative collapses to its type.
func NewUnionType(alternatives []*Type, nullable bool) *Type {
	assertions.True(len(alternatives) > 0, "expected at least one union alternative")
	normalized := make([]*Type, 0, len(alternatives))
	var add func(*Type)
	add = func(alternative *Type) {
		assertValidType(alternative)
		nullable = nullable || alternative.Nullable()
		if alternative.IsUnion() {
			for _, child := range alternative.alternatives {
				add(child)
			}
			return
		}
		alternative = alternative.WithNullability(false)
		for _, existing := range normalized {
			if existing.Equal(alternative) {
				return
			}
		}
		normalized = append(normalized, alternative)
	}
	for _, alternative := range alternatives {
		add(alternative)
	}
	if len(normalized) == 0 {
		return nil
	}
	if len(normalized) == 1 {
		return normalized[0].WithNullability(nullable)
	}
	result := leafType(UnionKind, nullable)
	result.alternatives = normalized
	return result
}

// Reports a union at this level, excluding arrays whose elements are unions.
func (t *Type) IsUnion() bool { return t.Kind() == UnionKind }

// Returns an independent slice of immutable alternatives, or nil for a non-union.
func (t *Type) Alternatives() []*Type {
	return append([]*Type(nil), t.alternatives...)
}

// Detects optimizer-only alternatives anywhere in a composite type.
func (t *Type) containsUnion() bool {
	if t.IsUnion() {
		return true
	}
	if t.element != nil {
		return t.element.containsUnion()
	}
	for _, field := range t.fields {
		if field.Type.containsUnion() {
			return true
		}
	}
	return false
}

// Accepts an exact domain or one concrete union alternative, ignoring outer nullability.
func (t *Type) AcceptsAlternative(candidate *Type) bool {
	if t.EqualIgnoringOuterNullability(candidate) {
		return true
	}
	for _, alternative := range t.alternatives {
		if alternative.EqualIgnoringOuterNullability(candidate) {
			return true
		}
	}
	return false
}

// Identifies the exact mixed numeric domain used for JSON comparisons.
func (t *Type) IsJSONNumeric() bool {
	return t.IsUnion() && len(t.alternatives) == 2 && t.AcceptsAlternative(Int64Type) && t.AcceptsAlternative(Float64Type)
}
