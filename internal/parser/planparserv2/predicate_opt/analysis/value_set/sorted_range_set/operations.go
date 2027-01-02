package sorted_range_set

import "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/ranges"

// Merges ordered streams and adjoining intervals; NaN membership is OR.
func (s *SortedRangeSet) union(other *SortedRangeSet) (*SortedRangeSet, error) {
	result := make([]*ranges.Range, 0)
	i, j := 0, 0
	for i < len(s.ranges) || j < len(other.ranges) {
		var next *ranges.Range
		switch {
		case i == len(s.ranges):
			next = other.ranges[j]
			j++
		case j == len(other.ranges):
			next = s.ranges[i]
			i++
		default:
			order, err := ranges.CompareLowerEndpoints(s.ranges[i].Lower(), other.ranges[j].Lower())
			if err != nil {
				return nil, err
			}
			if order <= 0 {
				next = s.ranges[i]
				i++
			} else {
				next = other.ranges[j]
				j++
			}
		}
		var err error
		result, err = appendNormalized(result, next)
		if err != nil {
			return nil, err
		}
	}
	return &SortedRangeSet{typ: s.typ, ranges: result, includesNaN: s.includesNaN || other.includesNaN}, nil
}

// Intersects ordered streams; NaN membership is AND.
func (s *SortedRangeSet) intersect(other *SortedRangeSet) (*SortedRangeSet, error) {
	result := make([]*ranges.Range, 0)
	for i, j := 0, 0; i < len(s.ranges) && j < len(other.ranges); {
		left, right := s.ranges[i], other.ranges[j]
		lowerOrder, err := ranges.CompareLowerEndpoints(left.Lower(), right.Lower())
		if err != nil {
			return nil, err
		}
		upperOrder, err := ranges.CompareUpperEndpoints(left.Upper(), right.Upper())
		if err != nil {
			return nil, err
		}
		lower, upper := left.Lower(), left.Upper()
		if lowerOrder < 0 {
			lower = right.Lower()
		}
		if upperOrder > 0 {
			upper = right.Upper()
		}
		overlap, err := ranges.NewRange(s.typ, lower, upper)
		if err != nil {
			return nil, err
		}
		if r, present := overlap.Get(); present {
			// Each input separates its intervals by a nonempty gap. Their intersections
			// therefore remain sorted, disjoint and nonadjoining without a merging pass.
			result = append(result, r)
		}
		if upperOrder <= 0 {
			i++
		}
		if upperOrder >= 0 {
			j++
		}
	}
	return &SortedRangeSet{typ: s.typ, ranges: result, includesNaN: s.includesNaN && other.includesNaN}, nil
}
