package ranges_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/ranges"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

func endpoint(t *testing.T, value *semantics.Value, inclusive bool) ranges.RangeEndpoint {
	t.Helper()
	result, err := ranges.NewRangeEndpoint(value, inclusive)
	require.NoError(t, err)
	return result
}

func interval(t *testing.T, typ *semantics.Type, lower, upper ranges.RangeEndpoint, want string) {
	t.Helper()
	optional, err := ranges.NewRange(typ, lower, upper)
	require.NoError(t, err)
	r, present := optional.Get()
	require.Equal(t, want != "", present)
	if present {
		require.Equal(t, want, r.String())
		require.True(t, r.Type().Equal(typ.WithNullability(false)))
	}
}

// Check normalization and overflow boundaries for every integer width, including reversed and open empty cuts.
func TestIntegerRanges(t *testing.T) {
	for _, typ := range []*semantics.Type{semantics.Int8Type, semantics.Int16Type, semantics.Int32Type, semantics.Int64Type} {
		t.Run(typ.String(), func(t *testing.T) {
			width, _ := typ.IntegerWidth()
			max := int64(math.MaxInt64)
			if width != 64 {
				max = int64(1)<<(width-1) - 1
			}
			min := -max - 1
			cut := func(n int64, inclusive bool) ranges.RangeEndpoint {
				return endpoint(t, semantics.NewInteger(typ, n), inclusive)
			}
			interval(t, typ, cut(min, true), cut(max, true), "(-∞,+∞)")
			interval(t, typ, cut(max, false), ranges.RangeEndpoint{}, "")
			interval(t, typ, ranges.RangeEndpoint{}, cut(min, false), "")
			interval(t, typ, cut(0, false), cut(2, false), "{1}")
			interval(t, typ, cut(0, false), cut(1, false), "")
			interval(t, typ, cut(2, true), cut(1, true), "")
			interval(t, typ, cut(0, true), cut(2, true), "[0,2]")
		})
	}
	// A nullable bound is normalized without changing its source Value.
	v := semantics.NewInteger(semantics.Int64TypeNullable, 3)
	cut := endpoint(t, v, true)
	normalized, _ := cut.Value().Get()
	require.True(t, v.Type().Nullable())
	require.False(t, normalized.Type().Nullable())
	interval(t, semantics.Int64TypeNullable, cut, cut, "{3}")
}

// Float emptiness uses representable neighbors at the declared width, while zero normalization preserves sources.
func TestFloatRanges(t *testing.T) {
	for _, typ := range []*semantics.Type{semantics.Float32Type, semantics.Float64Type} {
		cut := func(n float64, inclusive bool) ranges.RangeEndpoint {
			return endpoint(t, semantics.NewFloat(typ, n), inclusive)
		}
		next := math.Nextafter(1, math.Inf(1))
		if typ == semantics.Float32Type {
			next = float64(math.Nextafter32(1, float32(math.Inf(1))))
		}
		interval(t, typ, cut(1, false), cut(next, false), "")
		interval(t, typ, cut(1, true), cut(2, false), "[1,2)")
		interval(t, typ, cut(math.Inf(-1), true), cut(math.Inf(1), true), "(-∞,+∞)")
		interval(t, typ, cut(math.Inf(1), false), ranges.RangeEndpoint{}, "")
		interval(t, typ, ranges.RangeEndpoint{}, cut(math.Inf(-1), false), "")
		interval(t, typ, cut(math.Inf(1), true), ranges.RangeEndpoint{}, "[+Inf,+∞)")
		interval(t, typ, cut(2, true), cut(1, true), "")
		negativeZero := semantics.NewFloat(typ, math.Copysign(0, -1))
		lower := endpoint(t, negativeZero, true)
		interval(t, typ, lower, cut(0, true), "{0}")
		require.True(t, math.Signbit(negativeZero.Float()))
		// An empty lower cut must not hide a NaN upper endpoint.
		_, err := ranges.NewRange(typ, cut(math.Inf(1), false), cut(math.NaN(), true))
		assertCategory(t, err, analysis.InvalidInput)
	}
	// Float32 neighbors are not adjacent in the Float64 universe.
	typ := semantics.Float64Type
	optional, err := ranges.NewRange(typ, endpoint(t, semantics.NewFloat(typ, 1), false), endpoint(t, semantics.NewFloat(typ, float64(math.Nextafter32(1, 2))), false))
	require.NoError(t, err)
	_, present := optional.Get()
	require.True(t, present)
}

// Bytewise cuts honor zero bounds, adjacency and extrema without allocating by large declared bounds.
func TestVarCharRanges(t *testing.T) {
	zero, one, two, huge := uint64(0), uint64(1), uint64(2), uint64(math.MaxUint64)
	for _, tc := range []struct {
		bound     *uint64
		low, high string
		inclusive bool
		want      string
	}{
		{&zero, "", "", true, "(-∞,+∞)"},
		{&zero, "", "", false, ""},
		{&one, "", "\xff", true, "(-∞,+∞)"},
		{&one, "a", "b", false, ""},
		{&two, "a\xff", "b", false, ""},
		{&two, "a", "a\x00", false, ""},
		{&two, "a", "b", false, `("a","b")`},
		{nil, "a", "a\x00", false, ""},
		{&huge, "a", "b", true, `["a","b"]`},
		{nil, "b", "a", true, ""},
	} {
		typ := semantics.NewVarCharType(tc.bound, false)
		cut := func(s string) ranges.RangeEndpoint { return endpoint(t, semantics.NewVarChar(typ, s), tc.inclusive) }
		interval(t, typ, cut(tc.low), cut(tc.high), tc.want)
	}
}

// Pin lower/upper tie-breaking and unbounded orientation, with incompatible/NaN comparisons kept as errors.
func TestEndpointOrderingAndRefusal(t *testing.T) {
	unbounded := ranges.RangeEndpoint{}
	require.True(t, unbounded.IsUnbounded())
	require.False(t, unbounded.IsInclusive())
	closed := endpoint(t, semantics.NewInteger(semantics.Int64Type, 1), true)
	open := endpoint(t, semantics.NewInteger(semantics.Int64Type, 1), false)
	for _, tc := range []struct {
		left, right ranges.RangeEndpoint
		low, high   int
	}{{unbounded, closed, -1, 1}, {closed, unbounded, 1, -1}, {unbounded, unbounded, 0, 0}, {closed, open, -1, 1}, {open, closed, 1, -1}, {closed, closed, 0, 0}} {
		got, err := ranges.CompareLowerEndpoints(tc.left, tc.right)
		require.NoError(t, err)
		require.Equal(t, tc.low, got)
		got, err = ranges.CompareUpperEndpoints(tc.left, tc.right)
		require.NoError(t, err)
		require.Equal(t, tc.high, got)
	}
	_, err := ranges.NewRangeEndpoint(semantics.NewNull(semantics.Int64TypeNullable), true)
	assertCategory(t, err, analysis.InvalidInput)
	other := endpoint(t, semantics.NewInteger(semantics.Int32Type, 1), true)
	_, err = ranges.CompareLowerEndpoints(closed, other)
	assertCategory(t, err, analysis.IncompatibleTypes)
	// Domain checks precede emptiness, including an impossible lower bound.
	max := endpoint(t, semantics.NewInteger(semantics.Int64Type, math.MaxInt64), false)
	_, err = ranges.NewRange(semantics.Int64Type, max, other)
	assertCategory(t, err, analysis.IncompatibleTypes)
	_, err = ranges.NewRange(semantics.BoolType, unbounded, unbounded)
	assertCategory(t, err, analysis.Unsupported)
	nan := endpoint(t, semantics.NewFloat(semantics.Float64Type, math.NaN()), true)
	_, err = ranges.CompareUpperEndpoints(nan, nan)
	assertCategory(t, err, analysis.InvalidInput)
	bound := uint64(1)
	a, b := semantics.NewVarCharType(&bound, false), semantics.NewVarCharType(nil, false)
	_, err = ranges.NewRange(a, endpoint(t, semantics.NewVarChar(b, "a"), true), unbounded)
	assertCategory(t, err, analysis.IncompatibleTypes)
}

func assertCategory(t *testing.T, err error, category analysis.ErrorCategory) {
	t.Helper()
	var failure *analysis.Error
	require.ErrorAs(t, err, &failure)
	require.Equal(t, category, failure.Category())
}
