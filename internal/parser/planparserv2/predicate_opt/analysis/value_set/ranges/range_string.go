package ranges

import "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/internal/scalar"

// Renders the normalized interval without its Type, distinguishing unbounded sides from float infinities.
// Equal closed cuts print as a singleton; diagnostic text is not serialization.
func (r *Range) String() string {
	r.assertConstructed()
	low, hasLow := r.lower.Value().Get()
	high, hasHigh := r.upper.Value().Get()
	if hasLow && hasHigh && r.lower.IsInclusive() && r.upper.IsInclusive() && low.Equal(high) {
		return "{" + scalar.Format(low) + "}"
	}
	left, right := "(", ")"
	lower, upper := "-∞", "+∞"
	if hasLow {
		lower = scalar.Format(low)
		if r.lower.IsInclusive() {
			left = "["
		}
	}
	if hasHigh {
		upper = scalar.Format(high)
		if r.upper.IsInclusive() {
			right = "]"
		}
	}
	return left + lower + "," + upper + right
}
