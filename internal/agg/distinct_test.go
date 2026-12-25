package agg

import (
	"math"
	"math/bits"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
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

func TestDistinctSumStopsAtOverflow(t *testing.T) {
	state, err := newSum(schemapb.DataType_Int64, true)
	require.NoError(t, err)
	state.grow(2, 2)
	col := setColumn([]int64{math.MinInt64, -1, 3}, []int64{7})
	v := BatchView{columns: []*schemapb.FieldData{col}, refs: []uint32{0}}
	err = bindArraySum(schemapb.DataType_Int64)(state, v)
	require.ErrorContains(t, err, "integer overflow")
	out, err := state.partial()
	require.NoError(t, err)
	require.Equal(t, []bool{false, false}, typeutil.GetFieldDataValidData(out))
}

func TestDistinctIntegerSumOverflow(t *testing.T) {
	for _, name := range []string{kSum, kAvg} {
		t.Run(name, func(t *testing.T) {
			op := distinctForTest(t, name, 2, schemapb.DataType_Int64)
			p, err := CompileAggregationPlan([]LogicalAggregate{op})
			require.NoError(t, err)
			r := NewGroupAggReducer(nil, p.Physical, -1, makeTestSchema())
			m, err := p.FieldMap([]string{name}, nil)
			require.NoError(t, err)
			reduce := func(values []int64) ([]*schemapb.FieldData, error) {
				part, err := r.DecodePartial([]*schemapb.FieldData{setColumn(values)}, 2)
				require.NoError(t, err)
				return r.ReduceAndFinalize(t.Context(), []*PartialAggregationResult{part}, m)
			}
			for _, values := range [][]int64{{1, math.MaxInt64}, {math.MinInt64, -1}} {
				out, err := reduce(values)
				require.ErrorContains(t, err, "integer overflow")
				require.Nil(t, out)
			}
			for _, values := range [][]int64{{math.MinInt64 + 1, -1}, {1, math.MaxInt64 - 1}} {
				limit := values[0] + values[1]
				out, err := reduce(values)
				require.NoError(t, err)
				if name == kSum {
					require.Equal(t, limit, out[0].GetScalars().GetLongData().Data[0])
				} else {
					require.Equal(t, float64(limit)/2, out[0].GetScalars().GetDoubleData().Data[0])
				}
			}
		})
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

func TestDistinctFloatPrecision(t *testing.T) {
	schema := makeTestSchema()
	schema.Fields[1].DataType = schemapb.DataType_Double
	names := []string{kSum, kAvg, kVarPop, kVarSamp, kStddevPop, kStddevSamp}
	var ops []LogicalAggregate
	for _, name := range names {
		ops = append(ops, distinctForTest(t, name, 2, schemapb.DataType_Double))
	}
	p, err := CompileAggregationPlan(ops)
	require.NoError(t, err)
	require.Len(t, p.Physical, 1)
	r := NewGroupAggReducer([]int64{1}, p.Physical, -1, schema)
	m, err := p.FieldMap(append([]string{"category"}, names...), []string{"category"})
	require.NoError(t, err)
	part := func(rows ...[]float64) *PartialAggregationResult {
		keys, err := genEmptyFieldDataByType(schemapb.DataType_VarChar)
		require.NoError(t, err)
		keys.GetScalars().GetStringData().Data = []string{"cancellation", "offset", "empty"}
		x, err := r.DecodePartial([]*schemapb.FieldData{keys, doubleSetColumn(rows...)}, 4)
		require.NoError(t, err)
		return x
	}
	out, err := r.ReduceAndFinalize(t.Context(), []*PartialAggregationResult{
		part([]float64{-1e16, 1}, []float64{1e16, 1e16 + 2}, nil),
		part([]float64{1, 1e16}, []float64{1e16 + 2, 1e16 + 4}, nil),
	}, m)
	require.NoError(t, err)
	require.Equal(t, 1.0, out[1].GetScalars().GetDoubleData().Data[0])
	require.Equal(t, 1.0/3, out[2].GetScalars().GetDoubleData().Data[0])
	for i, want := range []float64{8.0 / 3, 4, math.Sqrt(8.0 / 3), 2} {
		require.InDelta(t, want, out[3+i].GetScalars().GetDoubleData().Data[1], 1e-14)
	}
	for _, col := range out[1:] {
		require.Equal(t, []bool{true, true, false}, typeutil.GetFieldDataValidData(col))
	}
}

func TestDistinctFloatOverflow(t *testing.T) {
	schema := makeTestSchema()
	schema.Fields[1].DataType = schemapb.DataType_Double
	for _, name := range []string{kSum, kAvg, kVarPop, kVarSamp, kStddevPop, kStddevSamp} {
		t.Run(name, func(t *testing.T) {
			op := distinctForTest(t, name, 2, schemapb.DataType_Double)
			p, err := CompileAggregationPlan([]LogicalAggregate{op})
			require.NoError(t, err)
			r := NewGroupAggReducer(nil, p.Physical, -1, schema)
			m, err := p.FieldMap([]string{name}, nil)
			require.NoError(t, err)
			reduce := func(values ...float64) ([]*schemapb.FieldData, error) {
				f := doubleSetColumn(values)
				part, err := r.DecodePartial([]*schemapb.FieldData{f}, int64(len(values)))
				require.NoError(t, err)
				return r.ReduceAndFinalize(t.Context(), []*PartialAggregationResult{part}, m)
			}
			if name != kSum && name != kAvg {
				out, err := reduce(-1e154, 1e154)
				require.ErrorContains(t, err, "M2 overflow")
				require.Nil(t, out)
				// The squared difference overflows, but M2 itself still fits.
				out, err = reduce(0, 1.5e154)
				require.NoError(t, err)
				want := 1.125e308
				if name == kVarPop || name == kStddevPop {
					want /= 2
				}
				if name == kStddevPop || name == kStddevSamp {
					want = math.Sqrt(want)
				}
				require.InEpsilon(t, want, out[0].GetScalars().GetDoubleData().Data[0], 1e-14)
				return
			}
			for _, values := range [][]float64{{9e307, 1e308}, {-1e308, -9e307, 9e307, 1e308}} {
				out, err := reduce(values...)
				require.ErrorContains(t, err, "floating-point overflow")
				require.Nil(t, out)
			}
			out, err := reduce(-math.MaxFloat64, math.MaxFloat64)
			require.NoError(t, err)
			require.Equal(t, float64(0), out[0].GetScalars().GetDoubleData().Data[0])
		})
	}
}

func TestDistinctTypedEmptyAndGlobal(t *testing.T) {
	for _, dt := range []schemapb.DataType{schemapb.DataType_VarChar, schemapb.DataType_Float, schemapb.DataType_Int16} {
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
			require.Equal(t, distinctElement(dt), empty[1].GetScalars().GetArrayData().ElementType)
			r := NewGroupAggReducer(nil, p.Physical, -1, schema)
			m, err := p.FieldMap(names, nil)
			require.NoError(t, err)
			out, err := r.ReduceAndFinalize(t.Context(), nil, m)
			require.NoError(t, err)
			require.Equal(t, []int64{0}, out[0].GetScalars().GetLongData().Data)
			if len(out) > 1 {
				require.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(out[1]))
			}
			var inputs []*PartialAggregationResult
			for i := 0; i < 2; i++ {
				f := empty[1]
				a := f.GetScalars().GetArrayData()
				switch dt {
				case schemapb.DataType_VarChar:
					a.Data = []*schemapb.ScalarField{{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"", []string{"a", "z"}[i]}}}}}
				case schemapb.DataType_Float:
					a.Data = []*schemapb.ScalarField{{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: []float64{1.25, 2.5 + float64(i)}}}}}
				default:
					f = setColumn([]int64{1, 2 + int64(i)})
				}
				part, err := r.DecodePartial([]*schemapb.FieldData{proto.Clone(f).(*schemapb.FieldData)}, 2)
				require.NoError(t, err)
				inputs = append(inputs, part)
			}
			out, err = r.ReduceAndFinalize(t.Context(), inputs, m)
			require.NoError(t, err)
			require.Equal(t, []int64{3}, out[0].GetScalars().GetLongData().Data)
			if dt == schemapb.DataType_Float {
				require.InDelta(t, 7.25/3, out[1].GetScalars().GetDoubleData().Data[0], 1e-10)
			}
		})
	}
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
	for _, f := range []*schemapb.FieldData{setColumn([]int64{1, 1}), setColumn([]int64{2, 1}), bad, wrongType, null} {
		_, err := r.DecodePartial([]*schemapb.FieldData{f}, 1)
		require.Error(t, err)
	}
}

func TestDistinctModifier(t *testing.T) {
	ok, name, field, distinct := ParseAggregationExpression("SuM( DiStInCt  val )")
	require.True(t, ok && distinct)
	require.Equal(t, kSum, name)
	require.Equal(t, "val", field)
	for _, expr := range []string{"count(distinct)", "count( distinct  )", "count(distinct distinct)"} {
		ok, _, field, distinct := ParseAggregationExpression(expr)
		require.True(t, ok)
		require.Equal(t, "distinct", field)
		require.Equal(t, expr == "count(distinct distinct)", distinct)
	}
	for _, name := range []string{kMin, kMax} {
		op := distinctForTest(t, name, 2, schemapb.DataType_Int64)
		require.NotEqual(t, planpb.AggregateOp_distinct_set, op.PhysicalAggregates()[0].Op)
	}
}

func TestDistinctBalancedRuns(t *testing.T) {
	// Exercise insertions above and below existing runs, equal sizes,
	// overlapping ranges and repeated snapshots between merge rounds.
	var runs distinctRun[int64]
	state := distinctState[int64]{
		element: schemapb.DataType_Int64,
		encode: func(values []int64) *schemapb.ScalarField {
			return &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}
		},
	}
	var expected []int64
	for _, n := range []int{0, 8, 1, 4, 32, 2, 3, 7, 16, 31, 64, 128} {
		values := make([]int64, n)
		for j := range values {
			values[j] = int64(j*3 + n)
		}
		expected = append(expected, values...)
		slices.Sort(expected)
		expected = slices.Compact(expected)
		runs.add(values)
		for cur := &runs; cur.larger != nil; cur = cur.larger {
			require.Less(t, bits.Len(uint(len(cur.values))), bits.Len(uint(len(cur.larger.values))))
		}
		state.rows = []distinctRun[int64]{runs}
		out, err := state.partial()
		require.NoError(t, err)
		require.True(t, slices.Equal(expected, longValues(out.GetScalars().GetArrayData().Data[0])))
	}
}

func TestDistinctArrayBindings(t *testing.T) {
	for _, op := range []planpb.AggregateOp{planpb.AggregateOp_count, planpb.AggregateOp_sum, planpb.AggregateOp_mean, planpb.AggregateOp_m2} {
		require.Nil(t, physicalFactories[op].bindArray(schemapb.DataType_Bool))
	}
	op := distinctForTest(t, kSum, 2, schemapb.DataType_Int64)
	v := BatchView{refs: []uint32{0}, columns: []*schemapb.FieldData{setColumn([]int64{1}, []int64{2})}, rows: []int{1}}
	_, err := op.Finalize(v)
	require.ErrorContains(t, err, "unselected")
}
