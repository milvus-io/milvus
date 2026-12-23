package ranges

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/internal/scalar"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Preserves concrete bounds while testing emptiness in the combined Int64/Double universe.
func newNumericRange(typ *semantics.Type, lower, upper RangeEndpoint) utils.Optional[*Range] {
	empty := utils.Optional[*Range]{}
	low, hasLow := lower.Value().Get()
	high, hasHigh := upper.Value().Get()
	first := semantics.NewFloat(semantics.Float64Type, math.Inf(-1))
	if hasLow {
		first = low
		if !lower.IsInclusive() {
			first = numericSuccessor(low)
		}
	}
	if first == nil {
		return empty
	}
	if hasHigh {
		order := scalar.Compare(first, high)
		if order > 0 || order == 0 && !upper.IsInclusive() {
			return empty
		}
	}
	if hasLow && lower.IsInclusive() && numericInfinity(low, -1) {
		lower = RangeEndpoint{}
	}
	if hasHigh && upper.IsInclusive() && numericInfinity(high, 1) {
		upper = RangeEndpoint{}
	}
	return utils.Some(&Range{typ: typ, lower: lower, upper: upper})
}

func numericInfinity(value *semantics.Value, sign int) bool {
	return value.Type().Kind() == schemapb.DataType_Double && math.IsInf(value.Float(), sign)
}

// Chooses the smaller of the next representable integer and double, without rounding away an integer bound.
func numericSuccessor(value *semantics.Value) *semantics.Value {
	var integer *semantics.Value
	var number float64
	if value.Type().Kind() == schemapb.DataType_Int64 {
		n := value.Integer()
		number = float64(n)
		if n < math.MaxInt64 {
			integer = semantics.NewInteger(semantics.Int64Type, n+1)
		}
	} else {
		number = value.Float()
		if math.IsInf(number, 1) {
			return nil
		}
		if number < -0x1p63 {
			integer = semantics.NewInteger(semantics.Int64Type, math.MinInt64)
		} else if number < 0x1p63 {
			n := int64(number)
			if number < 0 && float64(n) > number {
				integer = semantics.NewInteger(semantics.Int64Type, n)
			} else if n < math.MaxInt64 {
				integer = semantics.NewInteger(semantics.Int64Type, n+1)
			}
		}
	}
	floating := semantics.NewFloat(semantics.Float64Type, number)
	if scalar.Compare(floating, value) <= 0 {
		floating = semantics.NewFloat(semantics.Float64Type, math.Nextafter(number, math.Inf(1)))
	}
	if integer != nil && scalar.Compare(integer, floating) < 0 {
		return integer
	}
	return floating
}
