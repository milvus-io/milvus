// Package factory chooses value-set representations for supported domains.
package factory

import (
	"math"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set"
	finite "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/equatable_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/internal/scalar"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/ranges"
	sets "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/sorted_range_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Constructs finite inclusions without exposing their storage representation.
// NaN is a mathematical member; predicate equality policy belongs to callers.
func NewValueSet(typ *semantics.Type, values []*semantics.Value) (value_set.ValueSet, error) {
	if typ.IsJSONNumeric() {
		set, err := jsonNumericPointSet(typ, values)
		if err != nil {
			return nil, err
		}
		return set, nil
	}
	set, err := finite.NewEquatableValueSet(typ, values)
	if err != nil {
		return nil, err
	}
	return set, nil
}

// Excludes finite values from the complete non-null universe; an empty list admits every value.
func NewExcludedValueSet(typ *semantics.Type, values []*semantics.Value) (value_set.ValueSet, error) {
	if !typ.IsJSONNumeric() {
		set, err := finite.NewExcludedEquatableValueSet(typ, values)
		if err != nil {
			return nil, err
		}
		return set, nil
	}
	set, err := jsonNumericPointSet(typ, values)
	if err != nil {
		return nil, err
	}
	return set.Complement(), nil
}

// Builds JSON numeric point ranges with exact concrete payloads and independent NaN membership.
func jsonNumericPointSet(typ *semantics.Type, values []*semantics.Value) (*sets.SortedRangeSet, error) {
	intervals := make([]*ranges.Range, 0, len(values))
	includesNaN := false
	for _, value := range values {
		normalized, err := scalar.Normalize(typ, value)
		if err != nil {
			return nil, err
		}
		if _, floating := normalized.Type().FloatWidth(); floating && math.IsNaN(normalized.Float()) {
			includesNaN = true
			continue
		}
		endpoint, err := ranges.NewRangeEndpoint(normalized, true)
		if err != nil {
			return nil, err
		}
		point, err := ranges.NewRange(typ, endpoint, endpoint)
		if err != nil {
			return nil, err
		}
		interval, present := point.Get()
		assertions.True(present, "non-NaN numeric point must be nonempty")
		intervals = append(intervals, interval)
	}
	return sets.NewSortedRangeSet(typ, intervals, includesNaN)
}
