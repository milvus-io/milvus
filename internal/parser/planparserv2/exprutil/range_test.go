package exprutil

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestCompareRangeValues(t *testing.T) {
	integer := func(v int64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: v}}
	}
	floating := func(v float64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: v}}
	}
	text := func(v string) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: v}}
	}
	for _, tc := range []struct {
		a, b *planpb.GenericValue
		want int
	}{
		{integer(1<<53 + 1), integer(1 << 53), 1},
		{integer(1<<53 + 1), floating(1 << 53), 1},
		{integer(math.MaxInt64), floating(0x1p63), -1},
		{integer(math.MinInt64), floating(-0x1p63), 0},
		{integer(-1), floating(-1.5), 1},
		{integer(0), floating(math.Inf(-1)), 1},
		{floating(1.5), floating(2), -1},
		{floating(math.NaN()), floating(math.Inf(1)), 1},
		{floating(math.NaN()), floating(math.Float64frombits(0xfff8000000000001)), 0},
		{integer(math.MaxInt64), floating(math.NaN()), -1},
		{floating(math.Copysign(0, -1)), floating(0), 0},
		{text("10"), text("2"), -1},
	} {
		got, ok := CompareRangeValues(tc.a, tc.b)
		require.True(t, ok)
		require.Equal(t, tc.want, got)
		got, ok = CompareRangeValues(tc.b, tc.a)
		require.True(t, ok)
		require.Equal(t, -tc.want, got)
	}
	for _, bad := range []*planpb.GenericValue{nil, {}, {Val: &planpb.GenericValue_BoolVal{}}} {
		for _, other := range []*planpb.GenericValue{bad, integer(1), floating(1)} {
			_, ok := CompareRangeValues(bad, other)
			require.False(t, ok)
			_, ok = CompareRangeValues(other, bad)
			require.False(t, ok)
		}
	}
	_, ok := CompareRangeValues(text("1"), integer(1))
	require.False(t, ok)
}
