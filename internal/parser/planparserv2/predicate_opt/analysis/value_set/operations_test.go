package value_set_test

import (
	"math"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis"
	vs "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set"
	equatable "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/equatable_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/factory"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/ranges"
	sorted "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/sorted_range_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

func cut(t *testing.T, v *semantics.Value, inclusive bool) ranges.RangeEndpoint {
	t.Helper()
	e, err := ranges.NewRangeEndpoint(v, inclusive)
	require.NoError(t, err)
	return e
}

func interval(t *testing.T, typ *semantics.Type, lower, upper ranges.RangeEndpoint) *ranges.Range {
	t.Helper()
	optional, err := ranges.NewRange(typ, lower, upper)
	require.NoError(t, err)
	r, ok := optional.Get()
	require.True(t, ok)
	return r
}

func rangeSet(t *testing.T, typ *semantics.Type, rs []*ranges.Range, nan bool) *sorted.SortedRangeSet {
	t.Helper()
	s, err := sorted.NewSortedRangeSet(typ, rs, nan)
	require.NoError(t, err)
	return s
}

func finiteSet(t *testing.T, typ *semantics.Type, values []*semantics.Value, include bool) *equatable.EquatableValueSet {
	t.Helper()
	s, err := equatable.NewEquatableValueSet(typ, values)
	require.NoError(t, err)
	if !include {
		s, err = equatable.NewExcludedEquatableValueSet(typ, values)
		require.NoError(t, err)
	}
	return s
}

type region struct {
	set      vs.ValueSet
	contains func(*semantics.Value) bool
}

// Check every pair against an independently enumerated complete universe, including both mixed operand orders.
func checkAlgebra(t *testing.T, universe []*semantics.Value, regions []region) {
	t.Helper()
	for i, a := range regions {
		before := a.set.String()
		complement := a.set.Complement()
		empty, all := true, true
		for _, v := range universe {
			expected := a.contains(v)
			empty = empty && !expected
			all = all && expected
			got := a.set.Contains(v)
			require.Equal(t, expected, got, "source %d", i)
			got = complement.Contains(v)
			require.Equal(t, !expected, got)
		}
		got := a.set.IsEmpty()
		require.Equal(t, empty, got)
		got = a.set.IsUniversal()
		require.Equal(t, all, got)
		for j, b := range regions {
			union := a.set.Union(b.set)
			intersection := a.set.Intersect(b.set)
			difference := a.set.Difference(b.set)
			subset, disjoint, equal := true, true, true
			for _, v := range universe {
				x, y := a.contains(v), b.contains(v)
				for _, tc := range []struct {
					s    vs.ValueSet
					want bool
				}{{union, x || y}, {intersection, x && y}, {difference, x && !y}} {
					got := tc.s.Contains(v)
					require.Equal(t, tc.want, got, "pair %d,%d value %s", i, j, v.String())
				}
				subset = subset && (!x || y)
				disjoint = disjoint && (!x || !y)
				equal = equal && (x == y)
			}
			got := a.set.IsSubsetOf(b.set)
			require.Equal(t, subset, got)
			got = a.set.IsDisjointFrom(b.set)
			require.Equal(t, disjoint, got)
			got = a.set.EqualsTo(b.set)
			require.Equal(t, equal, got)
			require.True(t, a.set.Type().Equal(union.Type()))
		}
		require.Equal(t, before, a.set.String())
	}
}

// Cover overlapping, adjoining, disjoint, empty and universal intervals over every Int8 value.
func TestIntegerRangeAlgebra(t *testing.T) {
	typ := semantics.Int8Type
	value := func(n int64) *semantics.Value { return semantics.NewInteger(typ, n) }
	closed := func(a, b int64) *ranges.Range {
		return interval(t, typ, cut(t, value(a), true), cut(t, value(b), true))
	}
	universe := make([]*semantics.Value, 256)
	for i := range universe {
		universe[i] = value(int64(i) - 128)
	}
	whole := interval(t, typ, ranges.RangeEndpoint{}, ranges.RangeEndpoint{})
	// Complete finite universes must convert to one universal range region.
	fullFinite := finiteSet(t, typ, universe, true)
	fullRanges, err := fullFinite.ToSortedRangeSet()
	require.NoError(t, err)
	all := fullRanges.IsUniversal()
	require.True(t, all)
	excluded := fullFinite.Complement()
	emptyRanges, err := excluded.(*equatable.EquatableValueSet).ToSortedRangeSet()
	require.NoError(t, err)
	empty := emptyRanges.IsEmpty()
	require.True(t, empty)
	normalized := rangeSet(t, typ, []*ranges.Range{closed(3, 5), closed(-3, 0), closed(0, 2), closed(-3, 0)}, false)
	require.Len(t, normalized.Ranges(), 1)
	require.Equal(t, "[-3,5]", normalized.String())
	checkAlgebra(t, universe, []region{
		{normalized, func(v *semantics.Value) bool { return v.Integer() >= -3 && v.Integer() <= 5 }},
		{rangeSet(t, typ, []*ranges.Range{closed(-128, -2), closed(4, 127)}, false), func(v *semantics.Value) bool { return v.Integer() <= -2 || v.Integer() >= 4 }},
		{rangeSet(t, typ, nil, false), func(*semantics.Value) bool { return false }},
		{rangeSet(t, typ, []*ranges.Range{whole}, false), func(*semantics.Value) bool { return true }},
		{finiteSet(t, typ, []*semantics.Value{value(-128), value(0), value(5), value(127)}, true), func(v *semantics.Value) bool { n := v.Integer(); return n == -128 || n == 0 || n == 5 || n == 127 }},
		{finiteSet(t, typ, []*semantics.Value{value(-1), value(0), value(1)}, false), func(v *semantics.Value) bool { n := v.Integer(); return n < -1 || n > 1 }},
	})
}

// Enumerate the entire one-byte VARCHAR universe, including invalid UTF-8 and the empty string.
func TestByteRangeAlgebra(t *testing.T) {
	bound := uint64(1)
	typ := semantics.NewVarCharType(&bound, false)
	value := func(s string) *semantics.Value { return semantics.NewVarChar(typ, s) }
	universe := []*semantics.Value{value("")}
	for i := 0; i < 256; i++ {
		universe = append(universe, value(string([]byte{byte(i)})))
	}
	middle := interval(t, typ, cut(t, value("a"), false), cut(t, value("d"), false))
	points := []*semantics.Value{value("b"), value("c")}
	checkAlgebra(t, universe, []region{
		{rangeSet(t, typ, []*ranges.Range{middle}, false), func(v *semantics.Value) bool { return v.VarChar() > "a" && v.VarChar() < "d" }},
		{finiteSet(t, typ, points, true), func(v *semantics.Value) bool { return v.VarChar() == "b" || v.VarChar() == "c" }},
		{finiteSet(t, typ, points, false), func(v *semantics.Value) bool { return v.VarChar() != "b" && v.VarChar() != "c" }},
	})
	// Alternative cuts describe the same discrete region.
	explicit := rangeSet(t, typ, []*ranges.Range{interval(t, typ, cut(t, value("b"), true), cut(t, value("c"), true))}, false)
	same := explicit.EqualsTo(rangeSet(t, typ, []*ranges.Range{middle}, false))
	require.True(t, same)
}

// NaN membership is independent of ordered intervals; conversion and every mixed operation retain it.
func TestFloatRangeMembership(t *testing.T) {
	for _, typ := range []*semantics.Type{semantics.Float32Type, semantics.Float64Type} {
		value := func(n float64) *semantics.Value { return semantics.NewFloat(typ, n) }
		whole := interval(t, typ, ranges.RangeEndpoint{}, ranges.RangeEndpoint{})
		ordered := rangeSet(t, typ, []*ranges.Range{whole}, false)
		require.Equal(t, "(-∞,+∞)", ordered.String())
		all := ordered.IsUniversal()
		require.False(t, all)
		nanOnly := ordered.Complement()
		require.Equal(t, "{NaN}", nanOnly.String())
		require.True(t, nanOnly.(*sorted.SortedRangeSet).IncludesNaN())
		require.Empty(t, nanOnly.(*sorted.SortedRangeSet).Ranges())
		finite := finiteSet(t, typ, []*semantics.Value{value(math.NaN()), value(math.Copysign(0, -1)), value(math.Inf(1))}, true)
		converted, err := finite.ToSortedRangeSet()
		require.NoError(t, err)
		same := converted.EqualsTo(finite)
		require.True(t, same)
		samples := []float64{math.Inf(-1), -1, math.Copysign(0, -1), 0, 1, math.Inf(1), math.NaN()}
		for _, left := range []vs.ValueSet{ordered, nanOnly, finite, converted} {
			excluded := finite.Complement()
			for _, right := range []vs.ValueSet{ordered, nanOnly, finite, excluded} {
				union := left.Union(right)
				intersection := left.Intersect(right)
				difference := left.Difference(right)
				for _, n := range samples {
					v := value(n)
					oracle := func(s vs.ValueSet) bool {
						switch s {
						case ordered:
							return !math.IsNaN(n)
						case nanOnly:
							return math.IsNaN(n)
						case excluded:
							return !math.IsNaN(n) && n != 0 && !math.IsInf(n, 1)
						default:
							return math.IsNaN(n) || n == 0 || math.IsInf(n, 1)
						}
					}
					a, b := oracle(left), oracle(right)
					for _, tc := range []struct {
						s    vs.ValueSet
						want bool
					}{{union, a || b}, {intersection, a && b}, {difference, a && !b}} {
						got := tc.s.Contains(v)
						require.Equal(t, tc.want, got)
					}
				}
			}
		}
		// Adjacent representable singleton values merge even though their real-number gap is nonzero.
		next := math.Nextafter(1, 2)
		if typ == semantics.Float32Type {
			next = float64(math.Nextafter32(1, 2))
		}
		adjacent := rangeSet(t, typ, []*ranges.Range{interval(t, typ, cut(t, value(1), true), cut(t, value(1), true)), interval(t, typ, cut(t, value(next), true), cut(t, value(next), true))}, false)
		require.Len(t, adjacent.Ranges(), 1)
		// An open interval between the smallest signed subnormals contains only zero.
		epsilon := math.SmallestNonzeroFloat64
		if typ == semantics.Float32Type {
			epsilon = math.SmallestNonzeroFloat32
		}
		zeroRange := rangeSet(t, typ, []*ranges.Range{interval(t, typ, cut(t, value(-epsilon), false), cut(t, value(epsilon), false))}, false)
		zeroSet := finiteSet(t, typ, []*semantics.Value{value(0)}, true)
		equal := zeroRange.EqualsTo(zeroSet)
		require.True(t, equal)
	}
}

// Storage stays immutable and incompatible/unsupported domains fail even when operands are empty.
func TestRangeOwnershipAndErrors(t *testing.T) {
	typ := semantics.Int64Type
	whole := interval(t, typ, ranges.RangeEndpoint{}, ranges.RangeEndpoint{})
	source := []*ranges.Range{whole}
	set := rangeSet(t, typ, source, false)
	source[0] = nil
	set.Ranges()[0] = nil
	require.Same(t, whole, set.Ranges()[0])
	_, err := sorted.NewSortedRangeSet(typ, nil, true)
	category(t, err, analysis.InvalidInput)
	_, err = sorted.NewSortedRangeSet(semantics.BoolType, nil, false)
	category(t, err, analysis.Unsupported)
	_, err = sorted.NewSortedRangeSet(semantics.Int32Type, []*ranges.Range{whole}, false)
	category(t, err, analysis.IncompatibleTypes)
	for _, include := range []bool{true, false} {
		boolean := finiteSet(t, semantics.BoolType, nil, include)
		_, err = boolean.ToSortedRangeSet()
		category(t, err, analysis.Unsupported)
	}
}

func category(t *testing.T, err error, want analysis.ErrorCategory) {
	t.Helper()
	var failure *analysis.Error
	require.ErrorAs(t, err, &failure)
	require.Equal(t, want, failure.Category())
}

// Debug assertions enforce compatible domains and non-null membership probes for both representations.
func TestOperationPreconditions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("debug assertions disabled")
	}
	for _, set := range []vs.ValueSet{finiteSet(t, semantics.Int64Type, nil, true), rangeSet(t, semantics.Int64Type, nil, false)} {
		bad := finiteSet(t, semantics.Int32Type, nil, true)
		for _, op := range []func(vs.ValueSet) vs.ValueSet{set.Union, set.Intersect, set.Difference} {
			require.Panics(t, func() { op(bad) })
		}
		for _, op := range []func(vs.ValueSet) bool{set.IsSubsetOf, set.IsDisjointFrom, set.EqualsTo} {
			require.Panics(t, func() { op(bad) })
		}
		require.Panics(t, func() { set.Contains(semantics.NewNull(semantics.Int64TypeNullable)) })
		require.Panics(t, func() { set.Contains(semantics.NewInteger(semantics.Int32Type, 1)) })
	}
}

func TestMixedNumericRangeAlgebra(t *testing.T) {
	typ := semantics.JSONNumericDomain
	integer := func(v int64) *semantics.Value { return semantics.NewInteger(semantics.Int64Type, v) }
	floating := func(v float64) *semantics.Value { return semantics.NewFloat(semantics.Float64Type, v) }
	values := []*semantics.Value{integer(math.MinInt64), floating(-0x1p63), floating(math.Nextafter(-0x1p63, math.Inf(-1))), integer(-9007199254740993), floating(-9007199254740992), integer(-1), floating(-0.5), integer(0), floating(math.Copysign(0, -1)), floating(math.SmallestNonzeroFloat64), integer(1), floating(1.5), integer(2), integer(9007199254740992), integer(9007199254740993), floating(9007199254740994), integer(math.MaxInt64), floating(0x1p63), floating(math.Inf(-1)), floating(math.Inf(1))}
	// Rational comparison is independent of the production mixed-number comparator.
	compare := func(a, b *semantics.Value) int {
		rational := func(v *semantics.Value) *big.Rat {
			if v.Type().Kind() == semantics.Int64Type.Kind() {
				return new(big.Rat).SetInt64(v.Integer())
			}
			return new(big.Rat).SetFloat64(v.Float())
		}
		if a.Type().Kind() == semantics.Float64Type.Kind() && math.IsInf(a.Float(), 0) {
			if b.Type().Kind() == semantics.Float64Type.Kind() && a.Float() == b.Float() {
				return 0
			}
			if math.IsInf(a.Float(), -1) {
				return -1
			}
			return 1
		}
		if b.Type().Kind() == semantics.Float64Type.Kind() && math.IsInf(b.Float(), 0) {
			if math.IsInf(b.Float(), -1) {
				return 1
			}
			return -1
		}
		return rational(a).Cmp(rational(b))
	}
	for _, lower := range values {
		for _, upper := range values {
			for _, inclusive := range []bool{false, true} {
				optional, err := ranges.NewRange(typ, cut(t, lower, inclusive), cut(t, upper, inclusive))
				require.NoError(t, err)
				var intervals []*ranges.Range
				if r, present := optional.Get(); present {
					intervals = append(intervals, r)
				}
				set := rangeSet(t, typ, intervals, false)
				inverse := set.Complement()
				require.True(t, set.Intersect(inverse).IsEmpty())
				require.True(t, set.Union(inverse).IsUniversal())
				for _, value := range values {
					low, high := compare(value, lower), compare(value, upper)
					want := (low > 0 || inclusive && low == 0) && (high < 0 || inclusive && high == 0)
					require.Equal(t, want, set.Contains(value), "%s in %s..%s inclusive=%t", value, lower, upper, inclusive)
					require.Equal(t, !want, inverse.Contains(value))
				}
				require.False(t, set.Contains(floating(math.NaN())))
				require.True(t, inverse.Contains(floating(math.NaN())))
			}
		}
	}
	// No Float64 lies between these bounds, but the exact odd integer does.
	r := interval(t, typ, cut(t, floating(9007199254740992), false), cut(t, floating(9007199254740994), false))
	require.True(t, rangeSet(t, typ, []*ranges.Range{r}, false).Contains(integer(9007199254740993)))
}

func TestValueSetFactories(t *testing.T) {
	numeric := semantics.JSONNumericDomain.WithNullability(true)
	integer := semantics.NewInteger(semantics.Int64Type, 9007199254740993)
	nan := semantics.NewFloat(semantics.Float64Type, math.NaN())
	for _, typ := range []*semantics.Type{semantics.Int64Type, numeric} {
		values := []*semantics.Value{integer, integer}
		if typ.IsJSONNumeric() {
			values = append(values, nan)
		}
		included, err := factory.NewValueSet(typ, values)
		require.NoError(t, err)
		excluded, err := factory.NewExcludedValueSet(typ, values)
		require.NoError(t, err)
		require.True(t, included.Contains(integer))
		require.False(t, excluded.Contains(integer))
		require.True(t, included.Complement().EqualsTo(excluded))
		if typ.IsJSONNumeric() {
			require.True(t, included.Contains(nan))
			require.False(t, excluded.Contains(nan))
			rounded := semantics.NewFloat(semantics.Float64Type, 9007199254740992)
			require.False(t, included.Contains(rounded))
			require.True(t, excluded.Contains(rounded))
		}
		empty, err := factory.NewValueSet(typ, nil)
		require.NoError(t, err)
		require.True(t, empty.IsEmpty())
		universal, err := factory.NewExcludedValueSet(typ, nil)
		require.NoError(t, err)
		require.True(t, universal.IsUniversal())
	}
	for _, create := range []func(*semantics.Type, []*semantics.Value) (vs.ValueSet, error){factory.NewValueSet, factory.NewExcludedValueSet} {
		for _, invalid := range []*semantics.Value{semantics.NewBool(semantics.BoolType, true), semantics.NewNull(semantics.Float64TypeNullable)} {
			set, err := create(numeric, []*semantics.Value{invalid})
			require.Error(t, err)
			require.Nil(t, set)
		}
	}
}
