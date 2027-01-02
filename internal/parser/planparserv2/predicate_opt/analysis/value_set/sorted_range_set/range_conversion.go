package sorted_range_set

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

// Describes exact ordered conversion without importing the equatable implementation.
type rangeConvertible interface {
	ToSortedRangeSet() (*SortedRangeSet, error)
}

func asSortedRangeSet(other value_set.ValueSet) *SortedRangeSet {
	if set, ok := other.(*SortedRangeSet); ok {
		return set
	}
	convertible, ok := other.(rangeConvertible)
	assertions.True(ok, "expected a supported ordered set representation")
	result, err := convertible.ToSortedRangeSet()
	assertions.True(err == nil, "compatible ordered sets must convert exactly")
	assertions.True(result != nil && result.Type().Equal(other.Type()), "converted domain must match")
	return result
}
