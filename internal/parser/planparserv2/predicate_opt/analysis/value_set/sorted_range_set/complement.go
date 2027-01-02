package sorted_range_set

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/ranges"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

// Builds universe-relative gaps without enumerating values, flipping float NaN membership separately.
func (s *SortedRangeSet) Complement() value_set.ValueSet {
	s.assertConstructed()
	result := &SortedRangeSet{typ: s.typ, ranges: make([]*ranges.Range, 0)}
	if _, floating := s.typ.FloatWidth(); floating || s.typ.IsJSONNumeric() {
		result.includesNaN = !s.includesNaN
	}
	lower := ranges.RangeEndpoint{}
	for _, r := range s.ranges {
		if !r.Lower().IsUnbounded() {
			upper, err := flipBoundedEndpoint(r.Lower())
			assertions.True(err == nil, "constructed compatible inputs must permit exact set operations")
			gap, err := ranges.NewRange(s.typ, lower, upper)
			assertions.True(err == nil, "constructed compatible inputs must permit exact set operations")
			if interval, present := gap.Get(); present {
				result.ranges = append(result.ranges, interval)
			}
		}
		if r.Upper().IsUnbounded() {
			return result
		}
		var err error
		lower, err = flipBoundedEndpoint(r.Upper())
		assertions.True(err == nil, "constructed compatible inputs must permit exact set operations")
	}
	tail, err := ranges.NewRange(s.typ, lower, ranges.RangeEndpoint{})
	assertions.True(err == nil, "constructed compatible inputs must permit exact set operations")
	if interval, present := tail.Get(); present {
		result.ranges = append(result.ranges, interval)
	}
	return result
}
