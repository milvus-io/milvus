package sorted_range_set

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

func (s *SortedRangeSet) assertCompatible(other value_set.ValueSet) {
	s.assertConstructed()
	assertions.True(other != nil, "expected a constructed ValueSet")
	assertions.True(s.typ.Equal(other.Type()), "value sets require compatible Types")
}

// Computes the exact union of compatible regions without changing operand storage.
func (s *SortedRangeSet) Union(other value_set.ValueSet) value_set.ValueSet {
	s.assertCompatible(other)
	if finite, ok := other.(value_set.FiniteValueSet); ok {
		return finite.Union(s)
	}
	result, err := s.union(asSortedRangeSet(other))
	assertions.True(err == nil, "compatible ordered sets must permit exact algebra")
	return result
}

// Computes the exact intersect of compatible regions without changing operand storage.
func (s *SortedRangeSet) Intersect(other value_set.ValueSet) value_set.ValueSet {
	s.assertCompatible(other)
	if finite, ok := other.(value_set.FiniteValueSet); ok {
		return finite.Intersect(s)
	}
	result, err := s.intersect(asSortedRangeSet(other))
	assertions.True(err == nil, "compatible ordered sets must permit exact algebra")
	return result
}

// Computes the exact difference of compatible regions without changing operand storage.
func (s *SortedRangeSet) Difference(other value_set.ValueSet) value_set.ValueSet {
	s.assertCompatible(other)
	if finite, ok := other.(value_set.FiniteValueSet); ok && !finite.IsInclusion() {
		return finite.Complement().Intersect(s)
	}
	right := asSortedRangeSet(other)
	result, err := s.intersect(right.Complement().(*SortedRangeSet))
	assertions.True(err == nil, "compatible ordered sets must permit exact algebra")
	return result
}

// Compares exact regions under the compatible-Type precondition.
func (s *SortedRangeSet) IsSubsetOf(other value_set.ValueSet) bool {
	s.assertCompatible(other)
	return s.Difference(other).IsEmpty()
}

// Compares exact regions under the compatible-Type precondition.
func (s *SortedRangeSet) IsDisjointFrom(other value_set.ValueSet) bool {
	s.assertCompatible(other)
	return s.Intersect(other).IsEmpty()
}

// Compares exact regions under the compatible-Type precondition.
func (s *SortedRangeSet) EqualsTo(other value_set.ValueSet) bool {
	s.assertCompatible(other)
	return s.Difference(other).IsEmpty() && other.Difference(s).IsEmpty()
}
