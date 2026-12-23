package ranges

import (
	"math"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/internal/scalar"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// The ordered float universe includes infinities but excludes NaN. The latter
// belongs to the future SortedRangeSet's separate membership component.
func newFloatRange(typ *semantics.Type, lower, upper RangeEndpoint) utils.Optional[*Range] {
	empty := utils.Optional[*Range]{}
	low, hasLow := lower.Value().Get()
	high, hasHigh := upper.Value().Get()
	if hasLow && !lower.IsInclusive() && math.IsInf(low.Float(), 1) {
		return empty
	}
	if hasHigh && !upper.IsInclusive() && math.IsInf(high.Float(), -1) {
		return empty
	}
	if hasLow && hasHigh {
		order := scalar.Compare(low, high)
		if order > 0 || (order == 0 && (!lower.IsInclusive() || !upper.IsInclusive())) {
			return empty
		}
		if order < 0 && !lower.IsInclusive() && !upper.IsInclusive() && floatAdjacent(typ, low.Float(), high.Float()) {
			return empty
		}
	}
	if hasLow && lower.IsInclusive() && math.IsInf(low.Float(), -1) {
		lower = RangeEndpoint{}
	}
	if hasHigh && upper.IsInclusive() && math.IsInf(high.Float(), 1) {
		upper = RangeEndpoint{}
	}
	return utils.Some(&Range{typ: typ, lower: lower, upper: upper})
}

// Steps within the declared float width, merging signed zeros; absence means stepping beyond infinity.
func floatNeighbor(typ *semantics.Type, number float64, upward bool) (float64, bool) {
	direction := math.Inf(1)
	if !upward {
		direction = math.Inf(-1)
	}
	if number == direction {
		return 0, false
	}
	var neighbor float64
	width, _ := typ.FloatWidth()
	if width == 32 {
		neighbor = float64(math.Nextafter32(float32(number), float32(direction)))
	} else {
		neighbor = math.Nextafter(number, direction)
	}
	if neighbor == 0 {
		neighbor = 0
	} // Canonical positive zero, including from below.
	return neighbor, true
}

// Inputs belong to typ's non-NaN universe. No real-number density assumption or
// float64 stepping is used for Float32 values.
func floatAdjacent(typ *semantics.Type, lower, upper float64) bool {
	successor, present := floatNeighbor(typ, lower, true)
	return present && successor == upper
}
