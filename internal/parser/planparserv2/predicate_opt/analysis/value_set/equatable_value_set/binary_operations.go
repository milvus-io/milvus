package equatable_value_set

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/sorted_range_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

func (s *EquatableValueSet) assertCompatible(other value_set.ValueSet) {
	s.assertConstructed()
	assertions.True(other != nil, "expected a constructed ValueSet")
	assertions.True(s.typ.Equal(other.Type()), "value sets require compatible Types")
}

// Computes the exact union of compatible regions without changing operand storage.
func (s *EquatableValueSet) Union(other value_set.ValueSet) value_set.ValueSet {
	s.assertCompatible(other)
	if right, ok := other.(*EquatableValueSet); ok {
		return s.union(right)
	}
	right, ok := other.(*sorted_range_set.SortedRangeSet)
	assertions.True(ok, "expected a supported set representation")
	converted, err := s.ToSortedRangeSet()
	assertions.True(err == nil, "compatible ordered sets must convert exactly")
	return converted.Union(right)
}

// Computes the exact intersect of compatible regions without changing operand storage.
func (s *EquatableValueSet) Intersect(other value_set.ValueSet) value_set.ValueSet {
	s.assertCompatible(other)
	if right, ok := other.(*EquatableValueSet); ok {
		return s.intersect(right)
	}
	right, ok := other.(*sorted_range_set.SortedRangeSet)
	assertions.True(ok, "expected a supported set representation")
	if s.inclusion {
		return s.filterByRange(right, true)
	}
	converted, err := s.ToSortedRangeSet()
	assertions.True(err == nil, "compatible ordered sets must convert exactly")
	return converted.Intersect(right)
}

// Computes the exact difference of compatible regions without changing operand storage.
func (s *EquatableValueSet) Difference(other value_set.ValueSet) value_set.ValueSet {
	s.assertCompatible(other)
	if right, ok := other.(*EquatableValueSet); ok {
		return s.difference(right)
	}
	right, ok := other.(*sorted_range_set.SortedRangeSet)
	assertions.True(ok, "expected a supported set representation")
	if s.inclusion {
		return s.filterByRange(right, false)
	}
	converted, err := s.ToSortedRangeSet()
	assertions.True(err == nil, "compatible ordered sets must convert exactly")
	return converted.Difference(right)
}

// Compares exact regions under the compatible-Type precondition.
func (s *EquatableValueSet) IsSubsetOf(other value_set.ValueSet) bool {
	s.assertCompatible(other)
	if right, ok := other.(*EquatableValueSet); ok {
		return s.isSubsetOf(right)
	}
	return s.Difference(other).IsEmpty()
}

// Compares exact regions under the compatible-Type precondition.
func (s *EquatableValueSet) IsDisjointFrom(other value_set.ValueSet) bool {
	s.assertCompatible(other)
	if right, ok := other.(*EquatableValueSet); ok {
		return s.isDisjointFrom(right)
	}
	return s.Intersect(other).IsEmpty()
}

// Compares exact regions under the compatible-Type precondition.
func (s *EquatableValueSet) EqualsTo(other value_set.ValueSet) bool {
	s.assertCompatible(other)
	if right, ok := other.(*EquatableValueSet); ok {
		return s.equalsTo(right)
	}
	return s.Difference(other).IsEmpty() && other.Difference(s).IsEmpty()
}
