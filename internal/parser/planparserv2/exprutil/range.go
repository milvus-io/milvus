package exprutil

import (
	"cmp"
	"math"

	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Compare numeric or string bounds without rounding integers to float64.
// Missing and incompatible bounds are not comparable. NaN is the greatest number.
func CompareRangeValues(a, b *planpb.GenericValue) (int, bool) {
	switch x := a.GetVal().(type) {
	case *planpb.GenericValue_Int64Val:
		switch y := b.GetVal().(type) {
		case *planpb.GenericValue_Int64Val:
			return cmp.Compare(x.Int64Val, y.Int64Val), true
		case *planpb.GenericValue_FloatVal:
			return compareInt64ToFloat64(x.Int64Val, y.FloatVal), true
		}
	case *planpb.GenericValue_FloatVal:
		switch y := b.GetVal().(type) {
		case *planpb.GenericValue_Int64Val:
			return -compareInt64ToFloat64(y.Int64Val, x.FloatVal), true
		case *planpb.GenericValue_FloatVal:
			return typeutil.ScalarCompare(x.FloatVal, y.FloatVal), true
		}
	case *planpb.GenericValue_StringVal:
		if y, ok := b.GetVal().(*planpb.GenericValue_StringVal); ok {
			return cmp.Compare(x.StringVal, y.StringVal), true
		}
	}
	return 0, false
}

// Compares an int64 and float64 without lossy integer
// promotion. Never narrow a non-finite value to int64.
func compareInt64ToFloat64(lhs int64, rhs float64) int {
	const (
		int64Lower = -0x1p63
		int64Upper = 0x1p63
	)
	if rhs < int64Lower {
		return 1
	}
	if math.IsNaN(rhs) || rhs >= int64Upper {
		return -1
	}

	rhsInteger := int64(rhs)
	if order := cmp.Compare(lhs, rhsInteger); order != 0 {
		return order
	}
	return typeutil.ScalarCompare(float64(rhsInteger), rhs)
}
