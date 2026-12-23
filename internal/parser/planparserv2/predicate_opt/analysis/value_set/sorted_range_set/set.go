package sorted_range_set

import (
	"math"
	"slices"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/internal/scalar"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/ranges"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Stores immutable sorted, disjoint and nonadjoining intervals plus independent NaN membership.
// Construction is required; binary operations check matching Types.
type SortedRangeSet struct {
	value_set.ValueSetMarker
	// Complete non-null ordered domain.
	typ *semantics.Type
	// Owned slice of shared immutable normalized intervals.
	ranges []*ranges.Range
	// Float NaN membership, independent of ordered intervals.
	includesNaN bool
}

// Copies, sorts and merges compatible intervals without enumerating their members.
// NULL is outside the universe; NaN membership is valid only for float domains.
func NewSortedRangeSet(typ *semantics.Type, input []*ranges.Range, includesNaN bool) (*SortedRangeSet, error) {
	assertions.True(typ != nil, "expected a constructed Type")
	switch typ.Kind() {
	case semantics.UnionKind:
		if !typ.IsJSONNumeric() {
			return nil, analysis.NewError(analysis.Unsupported, "range set: unsupported union domain", nil)
		}
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Timestamptz, schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar:
	default:
		return nil, analysis.NewError(analysis.Unsupported, "range set: unsupported ordered domain", nil)
	}
	if _, floating := typ.FloatWidth(); includesNaN && !floating && !typ.IsJSONNumeric() {
		return nil, analysis.NewError(analysis.InvalidInput, "range set: NaN requires a float domain", nil)
	}
	typ = typ.WithNullability(false)
	for _, r := range input {
		assertions.True(r != nil, "expected a constructed Range")
		if !typ.Equal(r.Type()) {
			return nil, analysis.NewError(analysis.IncompatibleTypes, "range set: incompatible interval", nil)
		}
	}
	owned := slices.Clone(input)
	var comparisonErr error
	slices.SortStableFunc(owned, func(a, b *ranges.Range) int {
		if comparisonErr != nil {
			return 0
		}
		order, err := ranges.CompareLowerEndpoints(a.Lower(), b.Lower())
		comparisonErr = err
		return order
	})
	if comparisonErr != nil {
		return nil, comparisonErr
	}
	result := &SortedRangeSet{typ: typ, includesNaN: includesNaN}
	for _, r := range owned {
		var err error
		result.ranges, err = appendNormalized(result.ranges, r)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

// Returns the shared non-null domain.
func (s *SortedRangeSet) Type() *semantics.Type { s.assertConstructed(); return s.typ }

// Returns an owned slice sharing immutable intervals.
func (s *SortedRangeSet) Ranges() []*ranges.Range {
	s.assertConstructed()
	return slices.Clone(s.ranges)
}

// Reports the independent float NaN component.
func (s *SortedRangeSet) IncludesNaN() bool { s.assertConstructed(); return s.includesNaN }

// Checks membership after validating the non-null scalar domain; signed zeros share one position.
func (s *SortedRangeSet) Contains(value *semantics.Value) bool {
	s.assertConstructed()
	value, err := scalar.Normalize(s.typ, value)
	assertions.True(err == nil, "constructed compatible inputs must permit exact set operations")
	if _, floating := value.Type().FloatWidth(); floating && math.IsNaN(value.Float()) {
		return s.includesNaN
	}
	point, err := ranges.NewRangeEndpoint(value, true)
	assertions.True(err == nil, "constructed compatible inputs must permit exact set operations")
	lo, hi := 0, len(s.ranges)
	for lo < hi {
		middle := lo + (hi-lo)/2
		order, err := ranges.CompareLowerEndpoints(s.ranges[middle].Lower(), point)
		assertions.True(err == nil, "constructed compatible inputs must permit exact set operations")
		if order <= 0 {
			lo = middle + 1
		} else {
			hi = middle
		}
	}
	if lo == 0 {
		return false
	}
	order, err := ranges.CompareUpperEndpoints(s.ranges[lo-1].Upper(), point)
	assertions.True(err == nil, "compatible endpoints must be comparable")
	return order >= 0
}

// Reports whether neither ordered values nor NaN are present.
func (s *SortedRangeSet) IsEmpty() bool {
	s.assertConstructed()
	return len(s.ranges) == 0 && !s.includesNaN
}

// Requires the full ordered region and, for floats, NaN membership.
func (s *SortedRangeSet) IsUniversal() bool {
	s.assertConstructed()
	if len(s.ranges) != 1 || !s.ranges[0].Lower().IsUnbounded() || !s.ranges[0].Upper().IsUnbounded() {
		return false
	}
	_, floating := s.typ.FloatWidth()
	return (!floating && !s.typ.IsJSONNumeric()) || s.includesNaN
}

// Renders normalized intervals and NaN without the Type; text is not identity or serialization.
func (s *SortedRangeSet) String() string {
	s.assertConstructed()
	if s.IsUniversal() {
		return "ALL"
	}
	if len(s.ranges) == 0 {
		if s.includesNaN {
			return "{NaN}"
		}
		return "{}"
	}
	var out strings.Builder
	for i, r := range s.ranges {
		if i > 0 {
			out.WriteString(" ∪ ")
		}
		out.WriteString(r.String())
	}
	if s.includesNaN {
		out.WriteString(" ∪ {NaN}")
	}
	return out.String()
}

// Appends an ordered interval, merging it with the last interval when their gap is empty.
func appendNormalized(result []*ranges.Range, next *ranges.Range) ([]*ranges.Range, error) {
	if len(result) == 0 {
		return append(result, next), nil
	}
	last := result[len(result)-1]
	connected, err := rangesConnected(last, next)
	if err != nil {
		return nil, err
	}
	if !connected {
		return append(result, next), nil
	}
	order, err := ranges.CompareUpperEndpoints(last.Upper(), next.Upper())
	if err != nil {
		return nil, err
	}
	if order < 0 {
		span, err := ranges.NewRange(last.Type(), last.Lower(), next.Upper())
		if err != nil {
			return nil, err
		}
		merged, present := span.Get()
		assertions.True(present, "connected intervals must have a nonempty span")
		result[len(result)-1] = merged
	}
	return result, nil
}

// Tests adjacency using the actual discrete domain, including byte strings and width-specific floats.
func rangesConnected(left, right *ranges.Range) (bool, error) {
	if left.Upper().IsUnbounded() || right.Lower().IsUnbounded() {
		return true, nil
	}
	low, err := flipBoundedEndpoint(left.Upper())
	if err != nil {
		return false, err
	}
	high, err := flipBoundedEndpoint(right.Lower())
	if err != nil {
		return false, err
	}
	gap, err := ranges.NewRange(left.Type(), low, high)
	if err != nil {
		return false, err
	}
	_, present := gap.Get()
	return !present, nil
}

func flipBoundedEndpoint(endpoint ranges.RangeEndpoint) (ranges.RangeEndpoint, error) {
	value, present := endpoint.Value().Get()
	assertions.True(present, "expected a bounded endpoint")
	return ranges.NewRangeEndpoint(value, !endpoint.IsInclusive())
}

var _ value_set.ValueSet = (*SortedRangeSet)(nil)

func (s *SortedRangeSet) assertConstructed() {
	assertions.True(s != nil && s.typ != nil, "expected a constructed value set")
}
