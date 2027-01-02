package ranges

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/internal/scalar"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Inputs are validated endpoints of this domain. Preserve their open/closed
// cuts, avoiding predecessor/successor allocation for arbitrarily large bounds.
func newVarCharRange(typ *semantics.Type, lower, upper RangeEndpoint) utils.Optional[*Range] {
	empty := utils.Optional[*Range]{}
	low, hasLow := lower.Value().Get()
	high, hasHigh := upper.Value().Get()
	if hasLow && !lower.IsInclusive() && isVarCharMaximum(typ, low.VarChar()) {
		return empty
	}
	if hasHigh && !upper.IsInclusive() && high.VarChar() == "" {
		return empty
	}
	if hasLow && hasHigh {
		a, b := low.VarChar(), high.VarChar()
		order := scalar.Compare(low, high)
		if order > 0 || (order == 0 && (!lower.IsInclusive() || !upper.IsInclusive())) {
			return empty
		}
		if order < 0 && !lower.IsInclusive() && !upper.IsInclusive() && varCharAdjacent(typ, a, b) {
			return empty
		}
	}
	// An inclusive minimum/maximum contributes no restriction in its direction.
	if hasLow && lower.IsInclusive() && low.VarChar() == "" {
		lower = RangeEndpoint{}
	}
	if hasHigh && upper.IsInclusive() && isVarCharMaximum(typ, high.VarChar()) {
		upper = RangeEndpoint{}
	}
	return utils.Some(&Range{typ: typ, lower: lower, upper: upper})
}

func isVarCharMaximum(typ *semantics.Type, value string) bool {
	limit, bounded := typ.MaxBytes()
	if !bounded || uint64(len(value)) != limit {
		return false
	}
	for i := range len(value) {
		if value[i] != 0xff {
			return false
		}
	}
	return true
}

// Detects bytewise adjacency using actual input lengths, never allocating by the declared bound.
func varCharAdjacent(typ *semantics.Type, lower, upper string) bool {
	limit, bounded := typ.MaxBytes()
	if !bounded || uint64(len(lower)) < limit {
		return len(upper) > 0 && len(upper)-1 == len(lower) && upper[:len(lower)] == lower && upper[len(lower)] == 0
	}
	// At the length limit, increment the rightmost non-ff byte and truncate.
	// If all bytes are ff, lower is the maximum and has no successor.
	for i := len(lower) - 1; i >= 0; i-- {
		if lower[i] != 0xff {
			return len(upper) == i+1 && upper[:i] == lower[:i] && upper[i] == lower[i]+1
		}
	}
	return false
}
