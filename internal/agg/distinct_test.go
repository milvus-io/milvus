package agg

import (
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func distinctForTest(t testing.TB, name string, id int64, typ schemapb.DataType) LogicalAggregate {
	t.Helper()
	inner, err := NewAggregate(name, id, name, typ)
	require.NoError(t, err)
	op, err := WithDistinct(inner, typ)
	require.NoError(t, err)
	return op
}

func TestDistinctSharedGroupedReduction(t *testing.T) {
	plain, err := NewAggregate(kSum, 2, "plain", schemapb.DataType_Int64)
	require.NoError(t, err)
	ops := []LogicalAggregate{plain}
	names := []string{"category", "plain", kCount, kSum, kAvg, kVarPop, kVarSamp, kStddevPop, kStddevSamp}
	for _, name := range names[2:] {
		ops = append(ops, distinctForTest(t, name, 2, schemapb.DataType_Int64))
	}
	p, err := CompileAggregationPlan(ops)
	require.NoError(t, err)
	require.Len(t, p.Physical, 2)
	require.Equal(t, planpb.AggregateOp_distinct_set, p.Physical[1].Op)
	r := NewGroupAggReducer([]int64{1}, p.Physical, -1, makeTestSchema())
	part := func(values []int64, sum int64) *PartialAggregationResult {
		keys, err := genEmptyFieldDataByType(schemapb.DataType_VarChar)
		require.NoError(t, err)
		keys.GetScalars().GetStringData().Data = []string{"book", "empty"}
		sums := genEmptyLongFieldData(schemapb.DataType_Int64, []int64{sum, 0})
		typeutil.SetFieldDataValidData(sums, []bool{true, false})
		x, err := r.DecodePartial([]*schemapb.FieldData{keys, sums, setColumn(values, nil)}, 4)
		require.NoError(t, err)
		return x
	}
	merged, err := r.Merge(t.Context(), []*PartialAggregationResult{part([]int64{10, 20}, 40), part([]int64{20, 30}, 50)})
	require.NoError(t, err)
	wire, err := r.EncodePartial(merged)
	require.NoError(t, err)
	data, err := proto.Marshal(wire)
	require.NoError(t, err)
	decoded := &internalpb.RetrieveResults{}
	require.NoError(t, proto.Unmarshal(data, decoded))
	inputs, err := r.DecodeInternalResults([]*internalpb.RetrieveResults{decoded})
	require.NoError(t, err)
	m, err := p.FieldMap(names, []string{"category"})
	require.NoError(t, err)
	out, err := r.ReduceAndFinalize(t.Context(), append(inputs, part([]int64{20, 30, 40}, 90)), m)
	require.NoError(t, err)
	require.Equal(t, []string{"book", "empty"}, out[0].GetScalars().GetStringData().Data)
	require.Equal(t, int64(180), out[1].GetScalars().GetLongData().Data[0])
	require.Equal(t, []int64{4, 0}, out[2].GetScalars().GetLongData().Data)
	require.Equal(t, int64(100), out[3].GetScalars().GetLongData().Data[0])
	for i, want := range []float64{25, 125, 500.0 / 3, math.Sqrt(125), math.Sqrt(500.0 / 3)} {
		require.InDelta(t, want, out[4+i].GetScalars().GetDoubleData().Data[0], 1e-10)
	}
	for _, col := range out[3:] {
		require.Equal(t, []bool{true, false}, typeutil.GetFieldDataValidData(col))
	}
}

func doubleSetColumn(rows ...[]float64) *schemapb.FieldData {
	f := newArrayFieldData()
	a := f.GetScalars().GetArrayData()
	a.ElementType = schemapb.DataType_Double
	for _, values := range rows {
		a.Data = append(a.Data, &schemapb.ScalarField{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: values}}})
	}
	return f
}

// Compare the same unique inputs through the ordinary raw path and
// through DISTINCT. Numeric policy belongs to the wrapped aggregate.
func TestDistinctUsesOrdinaryArithmetic(t *testing.T) {
	check := func(typ schemapb.DataType, raw, set *schemapb.FieldData, n int) {
		t.Helper()
		names := []string{kCount, kSum, kAvg, kVarPop, kVarSamp, kStddevPop, kStddevSamp}
		var ops []LogicalAggregate
		for _, name := range names {
			op, err := NewAggregate(name, 2, name, typ)
			require.NoError(t, err)
			ops = append(ops, op)
		}
		core, err := NewCore(ops)
		require.NoError(t, err)
		rows := make([]int, n)
		for i := range rows {
			rows[i] = i
		}
		want, err := core.Aggregate(BatchView{columns: []*schemapb.FieldData{raw}}, rows, make([]int, n), 1)
		require.NoError(t, err)
		view := BatchView{columns: []*schemapb.FieldData{set}, refs: []uint32{0}}
		for i, op := range ops {
			d, err := WithDistinct(op, typ)
			require.NoError(t, err)
			got, err := d.Finalize(view)
			require.NoError(t, err)
			require.True(t, proto.Equal(want[i], got), "%s: expected %v, got %v", names[i], want[i], got)
		}
	}
	for _, xs := range [][]int64{{1, math.MaxInt64}, {math.MinInt64, -1}, {1 << 53, 1<<53 + 1}} {
		check(schemapb.DataType_Int64, genEmptyLongFieldData(schemapb.DataType_Int64, xs), setColumn(xs), len(xs))
	}
	for _, xs := range [][]float64{
		{},
		{1},
		{-1e16, 1, 1e16},
		{1e16, 1e16 + 2, 1e16 + 4},
		{0, 1e-200},
		{0, 0x1.8p-537},
		{9e307, 1e308},
		{-1e154, 1e154},
	} {
		check(schemapb.DataType_Double, doubleResult(xs, nil), doubleSetColumn(xs), len(xs))
	}
}

func setDistinctLimit(t *testing.T, value string) {
	t.Helper()
	limit := &paramtable.Get().CommonCfg.GroupByMaxDistinctValues
	original := limit.GetValue()
	require.NoError(t, paramtable.Get().Save(limit.Key, value))
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(limit.Key, original)) })
}

func TestDistinctLimitAcrossGroupsAndChunks(t *testing.T) {
	setDistinctLimit(t, "6")
	plan, err := CompileAggregationPlan([]LogicalAggregate{distinctForTest(t, kCount, 2, schemapb.DataType_Int64)})
	require.NoError(t, err)
	r := NewGroupAggReducer([]int64{1}, plan.Physical, -1, makeTestSchema())
	decode := func(a, b []int64) (*PartialAggregationResult, error) {
		keys, err := genEmptyFieldDataByType(schemapb.DataType_VarChar)
		require.NoError(t, err)
		keys.GetScalars().GetStringData().Data = []string{"a", "b"}
		return r.DecodePartial([]*schemapb.FieldData{keys, setColumn(a, b)}, int64(len(a)+len(b)))
	}
	_, err = decode([]int64{1, 2, 3, 4}, []int64{1, 2, 3})
	require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)
	buffer := r.NewBuffer()
	merge := func(a, b []int64) error {
		part, err := decode(a, b)
		require.NoError(t, err)
		return buffer.Merge(t.Context(), []*PartialAggregationResult{part})
	}
	require.NoError(t, merge([]int64{1, 2, 3, 4}, nil))
	// The same key in a second group consumes a slot, but replays do not.
	require.NoError(t, merge([]int64{2}, []int64{1}))
	require.NoError(t, merge(nil, nil))
	require.NoError(t, merge(nil, []int64{2}))
	require.NoError(t, merge([]int64{1, 2, 3, 4}, []int64{1, 2}))
	got, err := buffer.Result()
	require.NoError(t, err)
	cells := got.fieldDatas[1].GetScalars().GetArrayData().Data
	require.ElementsMatch(t, []int64{1, 2, 3, 4}, longValues(cells[0]))
	require.ElementsMatch(t, []int64{1, 2}, longValues(cells[1]))
	err = merge(nil, []int64{3})
	require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)
	require.ErrorContains(t, err, "common.groupBy.maxDistinctValues")
}

func TestInt8DistinctBitmap(t *testing.T) {
	setDistinctLimit(t, "514")
	op := distinctOperator(&planpb.Aggregate{FieldId: 2, InputType: schemapb.DataType_Int8})
	state, err := op.newState(schemapb.DataType_Array, false)
	require.NoError(t, err)
	require.IsType(t, &int8DistinctState{}, state)
	state.grow(1, 1)
	merge := func(col *schemapb.FieldData, rows, groups []int) error {
		t.Helper()
		cols := []*schemapb.FieldData{col}
		require.NoError(t, op.validate(cols))
		return state.update(BatchView{columns: cols, refs: []uint32{0}, rows: rows, groups: groups})
	}
	snapshot := func() []*schemapb.ScalarField {
		t.Helper()
		col, err := state.partial()
		require.NoError(t, err)
		require.NoError(t, op.validate([]*schemapb.FieldData{col}))
		a := col.GetScalars().GetArrayData()
		require.Equal(t, schemapb.DataType_Int64, a.ElementType)
		return a.Data
	}
	all := make([]int64, 256)
	for i := range all {
		all[i] = int64(math.MinInt8 + i)
	}
	// Three full words must not hide the missing bit in the fourth.
	require.NoError(t, merge(setColumn(all[:255]), nil, []int{0}))
	first := snapshot()
	state.grow(5, 5)
	bounds := []int64{math.MaxInt8, math.MinInt8}
	// The selected rows complete group 0 and charge both signed endpoints again in group 2.
	batch := setColumn(bounds, nil, all[255:])
	for range 2 {
		require.NoError(t, merge(batch, []int{2, 0, 1}, []int{0, 2, 1}))
	}
	// Equal exports can share a read-only cell. Both groups still consume quota.
	require.NoError(t, merge(setColumn(all), nil, []int{4}))
	cells := snapshot()
	require.Len(t, cells, 5)
	require.ElementsMatch(t, all[:255], longValues(first[0]))
	require.ElementsMatch(t, all, longValues(cells[0]))
	require.Same(t, cells[0], cells[4])
	require.ElementsMatch(t, bounds, longValues(cells[2]))
	require.NotNil(t, cells[1].GetLongData())
	require.Empty(t, longValues(cells[1]))
	require.Same(t, cells[1], cells[3])
	// A saturated group must not suppress the quota check for the next group.
	require.ErrorIs(t, merge(setColumn(all, []int64{0}), nil, []int{0, 2}), merr.ErrServiceQuotaExceeded)
	require.ElementsMatch(t, bounds, longValues(snapshot()[2]))
}

func TestDistinctFirstCellQuota(t *testing.T) {
	state := distinctState[int64]{limit: 3}
	state.grow(2, 2)
	require.NoError(t, state.add(0, []int64{1, 2}))
	require.NoError(t, state.add(1, nil))
	require.Nil(t, state.rows[1])

	// A new group cannot reuse the keys charged to a different group.
	require.ErrorIs(t, state.add(1, []int64{1, 2}), merr.ErrServiceQuotaExceeded)
	require.Nil(t, state.rows[1])
	require.EqualValues(t, 2, state.retained)

	require.NoError(t, state.add(1, []int64{1}))
	require.NoError(t, state.add(0, []int64{1, 2}))
	require.EqualValues(t, 3, state.retained)
	require.ElementsMatch(t, []int64{1}, state.rows[1].Collect())
}

func TestDistinctQuotaStopsAtFirstNewKeyOverLimit(t *testing.T) {
	state := distinctState[int64]{limit: 3}
	state.grow(2, 2)
	require.NoError(t, state.add(0, []int64{2, 4}))
	reads := 0
	state.read = func(cell *schemapb.ScalarField) ([]int64, bool) {
		reads++
		return longValues(cell), true
	}
	v := BatchView{
		columns: []*schemapb.FieldData{setColumn([]int64{5}, []int64{1, 2, 3})},
		refs:    []uint32{0}, rows: []int{1, 0}, groups: []int{0, 1},
	}
	require.ErrorIs(t, state.update(v), merr.ErrServiceQuotaExceeded)
	require.Equal(t, 1, reads)
	require.EqualValues(t, 3, state.retained)
	require.ElementsMatch(t, []int64{1, 2, 4}, state.rows[0].Collect())
	require.Empty(t, state.rows[1])
}

func TestDistinctGlobalLimit(t *testing.T) {
	setDistinctLimit(t, "3")
	plan, err := CompileAggregationPlan([]LogicalAggregate{distinctForTest(t, kCount, 2, schemapb.DataType_Int64)})
	require.NoError(t, err)
	r := NewGroupAggReducer(nil, plan.Physical, -1, makeTestSchema())
	_, err = r.DecodePartial([]*schemapb.FieldData{setColumn([]int64{1, 2, 3, 4})}, 4)
	require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)
	part := func(xs ...int64) *PartialAggregationResult {
		p, err := r.DecodePartial([]*schemapb.FieldData{setColumn(xs)}, int64(len(xs)))
		require.NoError(t, err)
		return p
	}
	a, b, c := part(1, 2), part(1, 2), part(3)
	for _, in := range [][]*PartialAggregationResult{
		{a, b, c}, {a, c, b}, {c, b, a}, {part(2, 3), part(1, 2), part(1, 2, 3)},
	} {
		got, err := r.Merge(t.Context(), in)
		require.NoError(t, err)
		require.ElementsMatch(t, []int64{1, 2, 3}, longValues(got.fieldDatas[0].GetScalars().GetArrayData().Data[0]))
	}
	_, err = r.Merge(t.Context(), []*PartialAggregationResult{a, c, part(3, 4)})
	require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)
}

func TestDistinctTypedEmptyAndGlobal(t *testing.T) {
	for _, tc := range []struct {
		input, element schemapb.DataType
	}{
		{schemapb.DataType_Int8, schemapb.DataType_Int64},
		{schemapb.DataType_Int16, schemapb.DataType_Int64},
		{schemapb.DataType_Int32, schemapb.DataType_Int64},
		{schemapb.DataType_Int64, schemapb.DataType_Int64},
		{schemapb.DataType_Float, schemapb.DataType_Double},
		{schemapb.DataType_Double, schemapb.DataType_Double},
		{schemapb.DataType_VarChar, schemapb.DataType_VarChar},
	} {
		dt := tc.input
		t.Run(dt.String(), func(t *testing.T) {
			schema := makeTestSchema()
			schema.Fields[1].DataType = dt
			ops := []LogicalAggregate{distinctForTest(t, kCount, 2, dt)}
			names := []string{kCount}
			if dt != schemapb.DataType_VarChar {
				ops = append(ops, distinctForTest(t, kAvg, 2, dt))
				names = append(names, kAvg)
			}
			p, err := CompileAggregationPlan(ops)
			require.NoError(t, err)
			grouped := NewGroupAggReducer([]int64{1}, p.Physical, -1, schema)
			empty, err := grouped.emptyFields()
			require.NoError(t, err)
			require.Equal(t, tc.element, empty[1].GetScalars().GetArrayData().ElementType)
			r := NewGroupAggReducer(nil, p.Physical, -1, schema)
			m, err := p.FieldMap(names, nil)
			require.NoError(t, err)
			wire, err := r.EncodePartial(&PartialAggregationResult{})
			require.NoError(t, err)
			identity, err := r.DecodePartial(wire.FieldsData, 7)
			require.NoError(t, err)
			require.True(t, identity.IsEmpty())
			require.EqualValues(t, 7, identity.GetAllRetrieveCount())
			for _, emptyInputs := range [][]*PartialAggregationResult{nil, {identity}} {
				out, err := r.ReduceAndFinalize(t.Context(), emptyInputs, m)
				require.NoError(t, err)
				require.Equal(t, []int64{0}, out[0].GetScalars().GetLongData().Data)
				if len(out) > 1 {
					require.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(out[1]))
				}
			}
			var inputs []*PartialAggregationResult
			for i := 0; i < 2; i++ {
				f := empty[1]
				a := f.GetScalars().GetArrayData()
				switch tc.element {
				case schemapb.DataType_VarChar:
					a.Data = []*schemapb.ScalarField{{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"", []string{"a", "z"}[i]}}}}}
				case schemapb.DataType_Double:
					a.Data = []*schemapb.ScalarField{{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: []float64{1.25, 2.5 + float64(i)}}}}}
				default:
					f = setColumn([]int64{1, 2 + int64(i)})
				}
				part, err := r.DecodePartial([]*schemapb.FieldData{proto.Clone(f).(*schemapb.FieldData)}, 2)
				require.NoError(t, err)
				inputs = append(inputs, part)
			}
			out, err := r.ReduceAndFinalize(t.Context(), inputs, m)
			require.NoError(t, err)
			require.Equal(t, []int64{3}, out[0].GetScalars().GetLongData().Data)
			switch tc.element {
			case schemapb.DataType_Double:
				require.InDelta(t, 7.25/3, out[1].GetScalars().GetDoubleData().Data[0], 1e-10)
			case schemapb.DataType_Int64:
				require.Equal(t, []float64{2}, doubleValues(out[1].GetScalars()))
			}
		})
	}
}

func TestDistinctEmptySetPreservesGroupAndOtherAggregates(t *testing.T) {
	distinct := distinctForTest(t, kCount, 2, schemapb.DataType_Int64)
	p, err := CompileAggregationPlan([]LogicalAggregate{distinct})
	require.NoError(t, err)
	grouped := NewGroupAggReducer([]int64{1}, p.Physical, -1, makeTestSchema())
	key, err := genEmptyFieldDataByType(schemapb.DataType_VarChar)
	require.NoError(t, err)
	key.GetScalars().GetStringData().Data = []string{"book"}
	part, err := grouped.DecodePartial([]*schemapb.FieldData{key, setColumn(nil)}, 2)
	require.NoError(t, err)
	require.False(t, part.IsEmpty())

	plain, err := NewAggregate(kCount, 2, "count(value)", schemapb.DataType_Int64)
	require.NoError(t, err)
	mixed, err := CompileAggregationPlan([]LogicalAggregate{distinct, plain})
	require.NoError(t, err)
	global := NewGroupAggReducer(nil, mixed.Physical, -1, makeTestSchema())
	zero := genEmptyLongFieldData(schemapb.DataType_Int64, []int64{0})
	part, err = global.DecodePartial([]*schemapb.FieldData{setColumn(nil), zero}, 2)
	require.NoError(t, err)
	require.False(t, part.IsEmpty())
}

func TestDistinctUnorderedSinglePartial(t *testing.T) {
	plan, err := CompileAggregationPlan([]LogicalAggregate{
		distinctForTest(t, kCount, 2, schemapb.DataType_Int64),
		distinctForTest(t, kSum, 2, schemapb.DataType_Int64),
		distinctForTest(t, kAvg, 2, schemapb.DataType_Int64),
	})
	require.NoError(t, err)
	m, err := plan.FieldMap([]string{kCount, kSum, kAvg}, nil)
	require.NoError(t, err)
	r := NewGroupAggReducer(nil, plan.Physical, -1, makeTestSchema())
	values := []int64{9, -2, 5}
	p, err := r.DecodePartial([]*schemapb.FieldData{setColumn(values)}, 3)
	require.NoError(t, err)
	out, err := r.ReduceAndFinalize(t.Context(), []*PartialAggregationResult{p}, m)
	require.NoError(t, err)
	require.Equal(t, []int64{3}, longValues(out[0].GetScalars()))
	require.Equal(t, []int64{12}, longValues(out[1].GetScalars()))
	require.Equal(t, []float64{4}, doubleValues(out[2].GetScalars()))
	require.Equal(t, []int64{9, -2, 5}, values)
}

func TestDistinctInvalidWire(t *testing.T) {
	p, err := CompileAggregationPlan([]LogicalAggregate{distinctForTest(t, kCount, 2, schemapb.DataType_Int64)})
	require.NoError(t, err)
	r := NewGroupAggReducer(nil, p.Physical, -1, makeTestSchema())
	bad := setColumn(nil)
	bad.GetScalars().GetArrayData().Data[0] = nil
	wrongType := setColumn(nil)
	wrongType.GetScalars().GetArrayData().ElementType = schemapb.DataType_Double
	null := setColumn(nil)
	typeutil.SetFieldDataValidData(null, []bool{false})
	nullElement := setColumn([]int64{1})
	typeutil.SetArrayElementValidData(nullElement.GetScalars().GetArrayData().Data[0], []bool{false})
	for _, f := range []*schemapb.FieldData{bad, wrongType, null, nullElement} {
		_, err := r.DecodePartial([]*schemapb.FieldData{f}, 1)
		require.Error(t, err)
	}
}

func TestDistinctPartialInputDomain(t *testing.T) {
	for _, tc := range []struct {
		input  schemapb.DataType
		lo, hi int64
	}{
		{schemapb.DataType_Int8, math.MinInt8, math.MaxInt8},
		{schemapb.DataType_Int16, math.MinInt16, math.MaxInt16},
		{schemapb.DataType_Int32, math.MinInt32, math.MaxInt32},
	} {
		t.Run(tc.input.String(), func(t *testing.T) {
			schema := makeTestSchema()
			schema.Fields[1].DataType = tc.input
			plan := mustPhysical([]LogicalAggregate{distinctForTest(t, kCount, 2, tc.input)})
			r := NewGroupAggReducer(nil, plan, -1, schema)
			_, err := r.DecodePartial([]*schemapb.FieldData{setColumn([]int64{tc.hi, 0, tc.lo})}, 3)
			require.NoError(t, err)
			for _, values := range [][]int64{{tc.lo - 1, 0}, {0, tc.hi + 1}, {1, tc.lo - 1, 0}, {1, tc.hi + 1, 0}} {
				_, err := r.DecodePartial([]*schemapb.FieldData{setColumn(values)}, int64(len(values)))
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			}
		})
	}
	for _, input := range []schemapb.DataType{schemapb.DataType_Float, schemapb.DataType_Double} {
		schema := makeTestSchema()
		schema.Fields[1].DataType = input
		plan := mustPhysical([]LogicalAggregate{distinctForTest(t, kCount, 2, input)})
		r := NewGroupAggReducer(nil, plan, -1, schema)
		valid := []float64{math.MaxFloat32, math.SmallestNonzeroFloat32, float64(float32(0.1)), -math.MaxFloat32}
		_, err := r.DecodePartial([]*schemapb.FieldData{doubleSetColumn(valid)}, 4)
		require.NoError(t, err)
		// The middle value rounds to 1 at Float precision. Checking endpoints would miss it.
		_, err = r.DecodePartial([]*schemapb.FieldData{doubleSetColumn([]float64{1, math.Nextafter(1, 2), 2})}, 3)
		if input == schemapb.DataType_Float {
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		} else {
			require.NoError(t, err)
		}
	}
}

func TestDistinctModifier(t *testing.T) {
	expr, ok := ParseAggregationExpression("SuM( DiStInCt  Price )")
	require.True(t, ok)
	require.Equal(t, AggregateExpression{Operator: kSum, Field: "Price", Distinct: true}, expr)
	require.Equal(t, "sum(distinct Price)", expr.Canonical())
	require.NotEqual(t, CanonicalExpression("sum(Price)"), expr.Canonical())
	for _, name := range []string{"count(distinct)", "count( distinct  )", "count(distinct distinct)"} {
		expr, ok := ParseAggregationExpression(name)
		require.True(t, ok)
		require.Equal(t, "distinct", expr.Field)
		require.Equal(t, name == "count(distinct distinct)", expr.Distinct)
	}
	for _, name := range []string{kMin, kMax} {
		op := distinctForTest(t, name, 2, schemapb.DataType_Int64)
		require.NotEqual(t, planpb.AggregateOp_distinct_set, op.PhysicalAggregates()[0].Op)
	}
}

func TestDistinctIndependentSnapshots(t *testing.T) {
	op := distinctOperator(&planpb.Aggregate{FieldId: 2, InputType: schemapb.DataType_Int64})
	state, err := op.newState(schemapb.DataType_Array, false)
	require.NoError(t, err)
	state.grow(3, 3)
	merge := func(xs []int64) []*schemapb.ScalarField {
		t.Helper()
		require.NoError(t, state.update(BatchView{
			columns: []*schemapb.FieldData{setColumn(nil, xs, nil)},
			refs:    []uint32{0}, groups: []int{0, 1, 2},
		}))
		out, err := state.partial()
		require.NoError(t, err)
		cells := out.GetScalars().GetArrayData().Data
		require.Len(t, cells, 3)
		require.NotNil(t, cells[0].GetLongData())
		require.Empty(t, longValues(cells[0]))
		require.Same(t, cells[0], cells[2])
		return cells
	}
	first := merge([]int64{7, 1, 5, 3})
	second := merge([]int64{-2, 3, 4, 6, 8, 9, 10})
	require.ElementsMatch(t, []int64{1, 3, 5, 7}, longValues(first[1]))
	require.ElementsMatch(t, []int64{-2, 1, 3, 4, 5, 6, 7, 8, 9, 10}, longValues(second[1]))
}

func TestDistinctUnionAcrossPartitions(t *testing.T) {
	// Compare the distributed union with a set built directly from the raw rows.
	rng := rand.New(rand.NewSource(57516))
	plan, err := CompileAggregationPlan([]LogicalAggregate{
		distinctForTest(t, kCount, 2, schemapb.DataType_Int64),
		distinctForTest(t, kSum, 2, schemapb.DataType_Int64),
	})
	require.NoError(t, err)
	m, err := plan.FieldMap([]string{kCount, kSum}, nil)
	require.NoError(t, err)
	r := NewGroupAggReducer(nil, plan.Physical, -1, makeTestSchema())
	for _, n := range []int{1, 2, 7, 32, 65} {
		seen := make(map[int64]bool)
		var sum int64
		var parts []*PartialAggregationResult
		for i := range n {
			values := make([]int64, rng.Intn(200))
			for j := range values {
				x := int64(rng.Intn(500) - 250)
				if !seen[x] {
					seen[x] = true
					sum += x
				}
				values[j] = x
			}
			slices.Sort(values)
			count := int64(len(values))
			values = slices.Compact(values)
			rng.Shuffle(len(values), func(i, j int) { values[i], values[j] = values[j], values[i] })
			part, err := r.DecodePartial([]*schemapb.FieldData{setColumn(values)}, count)
			require.NoError(t, err)
			parts = append(parts, part)
			if i%3 == 0 {
				parts = append(parts, part)
			}
		}
		rng.Shuffle(len(parts), func(i, j int) { parts[i], parts[j] = parts[j], parts[i] })
		out, err := r.ReduceAndFinalize(t.Context(), parts, m)
		require.NoError(t, err)
		require.Equal(t, []int64{int64(len(seen))}, longValues(out[0].GetScalars()))
		require.Equal(t, []int64{sum}, longValues(out[1].GetScalars()))
	}
}

func TestDistinctAndPercentileShareField(t *testing.T) {
	// Both partials use ARRAY<Int64>. The percentile must retain duplicates
	// during its rescan, while the DISTINCT state unions the two sets.
	median := percentileFunctions(t)[0]
	plan, err := CompileAggregationPlan([]LogicalAggregate{
		median, distinctForTest(t, kSum, 2, schemapb.DataType_Int64),
	})
	require.NoError(t, err)
	require.Len(t, plan.Physical, 2)
	m, err := plan.FieldMap([]string{kSum, median.OriginalName()}, nil)
	require.NoError(t, err)
	r := NewGroupAggReducer(nil, plan.Physical, -1, makeTestSchema())
	var parts []*PartialAggregationResult
	for _, values := range [][]int64{{1, 2}, {1, 100}} {
		part, err := r.DecodePartial([]*schemapb.FieldData{percentileArray(values), setColumn(values)}, 2)
		require.NoError(t, err)
		parts = append(parts, part)
	}
	final, err := r.ReduceForFinal(t.Context(), parts)
	require.NoError(t, err)
	out, err := finalizeAll(t.Context(), m, final, testRescan(nil, []int64{1, 2, 1, 100}))
	require.NoError(t, err)
	require.Equal(t, []int64{103}, longValues(out[0].GetScalars()))
	require.Equal(t, []float64{1.5}, doubleValues(out[1].GetScalars()))
}

func TestDistinctArrayBindings(t *testing.T) {
	require.Nil(t, newVarianceAggregate(kStddevPop, 2, "stddev_pop").bindDistinct(schemapb.DataType_Bool))
	for _, op := range []planpb.AggregateOp{planpb.AggregateOp_count, planpb.AggregateOp_sum} {
		require.Nil(t, physicalFactories[op].bindArray(schemapb.DataType_Bool))
	}
	op := distinctForTest(t, kSum, 2, schemapb.DataType_Int64)
	v := BatchView{refs: []uint32{0}, columns: []*schemapb.FieldData{setColumn([]int64{1}, []int64{2})}, rows: []int{1}}
	_, err := op.Finalize(v)
	require.ErrorContains(t, err, "unselected")
}

func TestDistinctSharingAcrossFields(t *testing.T) {
	setDistinctLimit(t, "4")
	schema := makeTestSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 3, Name: "other", DataType: schemapb.DataType_Int64})
	plan, err := CompileAggregationPlan([]LogicalAggregate{
		distinctForTest(t, kSum, 2, schemapb.DataType_Int64),
		distinctForTest(t, kCount, 3, schemapb.DataType_Int64),
		distinctForTest(t, kAvg, 2, schemapb.DataType_Int64),
	})
	require.NoError(t, err)
	require.Len(t, plan.Physical, 2)
	for i, spec := range plan.Physical {
		require.Equal(t, int64(i+2), spec.FieldId)
		require.Equal(t, planpb.AggregateMergeRule_SET_UNION, spec.MergeRule.GetFunction())
		require.Equal(t, []uint32{uint32(i)}, spec.MergeRule.GetReadRefs())
		require.Equal(t, []uint32{uint32(i)}, spec.MergeRule.GetWriteRefs())
	}
	m, err := plan.FieldMap([]string{kSum, kCount, kAvg}, nil)
	require.NoError(t, err)
	r := NewGroupAggReducer(nil, plan.Physical, -1, schema)
	part := func(a, b []int64) *PartialAggregationResult {
		p, err := r.DecodePartial([]*schemapb.FieldData{setColumn(a), setColumn(b)}, 2)
		require.NoError(t, err)
		return p
	}
	require.True(t, part(nil, nil).IsEmpty())
	require.False(t, part(nil, []int64{0}).IsEmpty())
	require.False(t, part([]int64{0}, nil).IsEmpty())
	// The two columns have the same wire type and different overlaps.
	left := part([]int64{3, 4}, []int64{1, 2})
	right := part([]int64{1, 2}, []int64{2, 3})
	for _, inputs := range [][]*PartialAggregationResult{{left, right}, {right, right, left}} {
		got, err := r.ReduceAndFinalize(t.Context(), inputs, m)
		require.NoError(t, err)
		require.Equal(t, []int64{10}, longValues(got[0].GetScalars()))
		require.Equal(t, []int64{3}, longValues(got[1].GetScalars()))
		require.Equal(t, []float64{2.5}, doubleValues(got[2].GetScalars()))
	}
}

func TestDistinctRejectsInvalidPlans(t *testing.T) {
	_, err := WithDistinct(&CountAggregate{}, schemapb.DataType_Int64)
	require.ErrorContains(t, err, "requires a field")
	_, err = WithDistinct(&CountAggregate{fieldID: 2}, schemapb.DataType_Bool)
	require.ErrorContains(t, err, "unsupported DISTINCT field type")
	_, err = WithDistinct(percentileFunctions(t)[0], schemapb.DataType_Int64)
	require.ErrorContains(t, err, "does not support DISTINCT")
	_, err = WithDistinct(newVarianceAggregate(kVarPop, 2, kVarPop), schemapb.DataType_VarChar)
	require.ErrorContains(t, err, "does not support DISTINCT")

	ops := []LogicalAggregate{distinctForTest(t, kCount, 2, schemapb.DataType_Int64)}
	core, err := NewCore(ops)
	require.NoError(t, err)
	raw := genEmptyLongFieldData(schemapb.DataType_Int64, []int64{1})
	_, err = core.Aggregate(BatchView{columns: []*schemapb.FieldData{raw}}, []int{0}, []int{0}, 1)
	require.ErrorContains(t, err, "expects segment partials")

	plan, err := CompileAggregationPlan(ops)
	require.NoError(t, err)
	for name, corrupt := range map[string]func(*planpb.Aggregate){
		"input type":          func(a *planpb.Aggregate) { a.InputType = schemapb.DataType_Double },
		"percentile metadata": func(a *planpb.Aggregate) { a.Percentile = &planpb.PercentileScan{} },
		"merge function":      func(a *planpb.Aggregate) { a.MergeRule.Function = planpb.AggregateMergeRule_ADD },
	} {
		t.Run(name, func(t *testing.T) {
			spec := proto.Clone(plan.Physical[0]).(*planpb.Aggregate)
			corrupt(spec)
			r := NewGroupAggReducer(nil, []*planpb.Aggregate{spec}, -1, makeTestSchema())
			_, err := r.DecodePartial([]*schemapb.FieldData{setColumn([]int64{1})}, 1)
			require.Error(t, err)
		})
	}
}

func TestDistinctRejectsInvalidDoubleCells(t *testing.T) {
	schema := makeTestSchema()
	schema.Fields[1].DataType = schemapb.DataType_Double
	op := distinctForTest(t, kSum, 2, schemapb.DataType_Double)
	plan, err := CompileAggregationPlan([]LogicalAggregate{op})
	require.NoError(t, err)
	r := NewGroupAggReducer(nil, plan.Physical, -1, schema)
	for _, x := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		_, err = r.DecodePartial([]*schemapb.FieldData{doubleSetColumn([]float64{x})}, 1)
		require.ErrorContains(t, err, "non-finite")
	}
	// A matching element type alone does not guarantee a valid cell payload.
	mismatch := setColumn([]int64{1})
	mismatch.GetScalars().GetArrayData().ElementType = schemapb.DataType_Double
	nullable := doubleSetColumn([]float64{1})
	nullable.GetScalars().GetArrayData().Data[0].ValidData = []bool{false}
	for _, col := range []*schemapb.FieldData{mismatch, nullable} {
		_, err = r.DecodePartial([]*schemapb.FieldData{col}, 1)
		require.Error(t, err)
	}
	_, err = op.Finalize(BatchView{refs: []uint32{0}, columns: []*schemapb.FieldData{setColumn(nil)}})
	require.ErrorContains(t, err, "unexpected DISTINCT state type")
}
