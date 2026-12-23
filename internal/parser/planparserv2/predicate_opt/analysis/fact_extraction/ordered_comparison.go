package fact_extraction

import (
	"math"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/ranges"
	sets "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/sorted_range_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
)

// Exchanges operand positions, preserving equality operators. Its input must be an admitted comparison operator.
func reverseComparison(operator fu.OperatorType) fu.OperatorType {
	switch operator {
	case fu.LessThan:
		return fu.GreaterThan
	case fu.LessThanOrEqual:
		return fu.GreaterThanOrEqual
	case fu.GreaterThan:
		return fu.LessThan
	case fu.GreaterThanOrEqual:
		return fu.LessThanOrEqual
	default:
		return operator
	}
}

// Derives the global non-null true region of an admitted ordered comparison with a non-null literal on the right. NaN inputs never satisfy ordering, and a NaN literal gives an empty region for every operator.
func orderedComparisonSet(typ *semantics.Type, operator fu.OperatorType, literal *semantics.Value) *sets.SortedRangeSet {
	if _, floating := literal.Type().FloatWidth(); floating && math.IsNaN(literal.Float()) {
		result, err := sets.NewSortedRangeSet(typ, nil, false)
		assertions.True(err == nil, "admitted ordered domain must support an empty set")
		return result
	}
	inclusive := operator == fu.LessThanOrEqual || operator == fu.GreaterThanOrEqual
	endpoint, err := ranges.NewRangeEndpoint(literal, inclusive)
	assertions.True(err == nil, "admitted ordered inputs must construct valid ranges")
	lower, upper := ranges.RangeEndpoint{}, ranges.RangeEndpoint{}
	switch operator {
	case fu.LessThan, fu.LessThanOrEqual:
		upper = endpoint
	case fu.GreaterThan, fu.GreaterThanOrEqual:
		lower = endpoint
	default:
		assertions.True(false, "expected admitted ordered comparison")
	}
	interval, err := ranges.NewRange(typ, lower, upper)
	assertions.True(err == nil, "admitted ordered inputs must construct valid ranges")
	var intervals []*ranges.Range
	if r, present := interval.Get(); present {
		intervals = []*ranges.Range{r}
	}
	// Range construction handles extrema, discrete neighbors and empty intervals;
	// even a fully unbounded float range excludes NaN.
	result, err := sets.NewSortedRangeSet(typ, intervals, false)
	assertions.True(err == nil, "admitted ordered domain must support normalized intervals")
	return result
}
