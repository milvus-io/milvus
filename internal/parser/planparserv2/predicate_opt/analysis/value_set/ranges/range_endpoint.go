package ranges

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Represents an unbounded side or a non-null typed cut; the containing range determines its direction.
// The zero value is unbounded, never SQL NULL.
type RangeEndpoint struct {
	// Absent for an unbounded side; otherwise a shared immutable Value.
	value utils.Optional[*semantics.Value]
	// Whether the bounded value belongs to the interval.
	inclusive bool
}

// Creates a bounded cut with non-null outer declaration; ordering admission belongs to range construction.
func NewRangeEndpoint(value *semantics.Value, inclusive bool) (RangeEndpoint, error) {
	assertions.True(value != nil, "expected a constructed Value")
	if value.IsNull() {
		return RangeEndpoint{}, analysis.NewError(analysis.InvalidInput, "range: NULL endpoint", nil)
	}
	return RangeEndpoint{value: utils.Some(value.WithNullability(false)), inclusive: inclusive}, nil
}

// Returns the shared bound Value, or absence for an unbounded side.
func (e RangeEndpoint) Value() utils.Optional[*semantics.Value] { return e.value }

// Reports whether the side imposes no bound.
func (e RangeEndpoint) IsUnbounded() bool { _, present := e.value.Get(); return !present }

// Reports inclusion for a bounded cut; unbounded sides return false.
func (e RangeEndpoint) IsInclusive() bool { return e.inclusive }
