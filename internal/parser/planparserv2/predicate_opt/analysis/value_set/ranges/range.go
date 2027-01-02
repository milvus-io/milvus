package ranges

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/internal/scalar"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Holds an immutable nonempty interval in a non-null ordered scalar domain.
// Construction is required; float intervals never contain NaN.
type Range struct {
	// Complete non-null domain.
	typ *semantics.Type
	// Normalized lower cut.
	lower RangeEndpoint
	// Normalized upper cut.
	upper RangeEndpoint
}

// Normalizes integer, float or bytewise VARCHAR bounds; an empty interval returns absence without error.
// Both endpoints are checked before emptiness shortcuts; closed extrema become unbounded.
func NewRange(typ *semantics.Type, lower, upper RangeEndpoint) (utils.Optional[*Range], error) {
	assertions.True(typ != nil, "expected a constructed Type")
	empty := utils.Optional[*Range]{}
	switch typ.Kind() {
	case semantics.UnionKind:
		if !typ.IsJSONNumeric() {
			return empty, analysis.NewError(analysis.Unsupported, "range: unsupported union domain", nil)
		}
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Timestamptz,
		schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar:
	default:
		return empty, analysis.NewError(analysis.Unsupported, "range: unsupported ordered domain", nil)
	}
	typ = typ.WithNullability(false)
	endpoints := [2]RangeEndpoint{lower, upper}
	for i, endpoint := range endpoints {
		if value, bounded := endpoint.Value().Get(); bounded {
			normalized, err := scalar.Normalize(typ, value)
			if err != nil {
				return empty, err
			}
			if _, floating := normalized.Type().FloatWidth(); floating && math.IsNaN(normalized.Float()) {
				return empty, analysis.NewError(analysis.InvalidInput, "range: NaN endpoint", nil)
			}
			endpoints[i] = RangeEndpoint{value: utils.Some(normalized), inclusive: endpoint.inclusive}
		}
	}
	lower, upper = endpoints[0], endpoints[1]
	if typ.IsJSONNumeric() {
		return newNumericRange(typ, lower, upper), nil
	}
	if _, integer := typ.IntegerWidth(); integer || typ.Kind() == schemapb.DataType_Timestamptz {
		return newIntegerRange(typ, lower, upper), nil
	}
	if _, floating := typ.FloatWidth(); floating {
		return newFloatRange(typ, lower, upper), nil
	}
	return newVarCharRange(typ, lower, upper), nil
}

func (r *Range) assertConstructed() {
	assertions.True(r != nil && r.typ != nil, "expected a constructed Range")
}

// Returns the shared non-null domain.
func (r *Range) Type() *semantics.Type { r.assertConstructed(); return r.typ }

// Returns the immutable lower cut.
func (r *Range) Lower() RangeEndpoint { r.assertConstructed(); return r.lower }

// Returns the immutable upper cut.
func (r *Range) Upper() RangeEndpoint { r.assertConstructed(); return r.upper }
