package exprutil

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Classifies comparable numeric or string bounds, rejecting NaN and unsupported literals.
// Numeric kinds share a group while the comparison retains their original precision.
func resolveJSONEffectiveType(v *planpb.GenericValue) (schemapb.DataType, bool) {
	if v == nil || v.GetVal() == nil {
		return schemapb.DataType_None, false
	}
	switch v.GetVal().(type) {
	case *planpb.GenericValue_Int64Val:
		return schemapb.DataType_Double, true
	case *planpb.GenericValue_FloatVal:
		if math.IsNaN(v.GetFloatVal()) {
			return schemapb.DataType_None, false
		}
		return schemapb.DataType_Double, true
	case *planpb.GenericValue_StringVal:
		return schemapb.DataType_VarChar, true
	case *planpb.GenericValue_BoolVal:
		// Boolean comparisons don't have meaningful ranges
		return schemapb.DataType_None, false
	default:
		return schemapb.DataType_None, false
	}
}

// Compares an int64 and float64 without lossy integer
// promotion. Callers must reject NaN before relying on the result.
func compareInt64ToFloat64(lhs int64, rhs float64) int {
	if math.IsNaN(rhs) {
		return 0
	}
	const (
		int64Lower = -0x1p63
		int64Upper = 0x1p63
	)
	if rhs < int64Lower {
		return 1
	}
	if rhs >= int64Upper {
		return -1
	}

	rhsInteger := int64(rhs)
	if lhs < rhsInteger {
		return -1
	}
	if lhs > rhsInteger {
		return 1
	}

	rhsIntegerAsFloat := float64(rhsInteger)
	if rhs > rhsIntegerAsFloat {
		return -1
	}
	if rhs < rhsIntegerAsFloat {
		return 1
	}
	return 0
}

// Compares two supported range literals exactly.
func CompareRangeValues(a, b *planpb.GenericValue) (int, bool) {
	aType, aOK := resolveJSONEffectiveType(a)
	bType, bOK := resolveJSONEffectiveType(b)
	if !aOK || !bOK || aType != bType {
		return 0, false
	}
	return cmpGeneric(aType, a, b), true
}

// -1 means a < b, 0 means a == b, 1 means a > b
func cmpGeneric(dt schemapb.DataType, a, b *planpb.GenericValue) int {
	switch dt {
	case schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64:
		ai, bi := a.GetInt64Val(), b.GetInt64Val()
		if ai < bi {
			return -1
		}
		if ai > bi {
			return 1
		}
		return 0
	case schemapb.DataType_Float, schemapb.DataType_Double:
		switch a.GetVal().(type) {
		case *planpb.GenericValue_Int64Val:
			switch b.GetVal().(type) {
			case *planpb.GenericValue_Int64Val:
				ai, bi := a.GetInt64Val(), b.GetInt64Val()
				if ai < bi {
					return -1
				}
				if ai > bi {
					return 1
				}
				return 0
			case *planpb.GenericValue_FloatVal:
				return compareInt64ToFloat64(a.GetInt64Val(), b.GetFloatVal())
			}
		case *planpb.GenericValue_FloatVal:
			switch b.GetVal().(type) {
			case *planpb.GenericValue_Int64Val:
				return -compareInt64ToFloat64(b.GetInt64Val(), a.GetFloatVal())
			case *planpb.GenericValue_FloatVal:
				af, bf := a.GetFloatVal(), b.GetFloatVal()
				if af < bf {
					return -1
				}
				if af > bf {
					return 1
				}
				return 0
			}
		}
		// Should not happen because callers gate supported literal kinds.
		return 0
	case schemapb.DataType_String,
		schemapb.DataType_VarChar:
		as, bs := a.GetStringVal(), b.GetStringVal()
		if as < bs {
			return -1
		}
		if as > bs {
			return 1
		}
		return 0
	default:
		// Callers admit comparable numeric or string literals before comparison.
		return 0
	}
}
