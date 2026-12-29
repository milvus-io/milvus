package agg

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func testExecutor(t testing.TB, c *Core, raw bool) *executor {
	t.Helper()
	types := make([]schemapb.DataType, len(c.plans))
	for i, p := range c.plans {
		typ, err := p.operator.resultType(schemapb.DataType_Int64)
		require.NoError(t, err)
		types[i] = typ
	}
	e, err := c.executor(types, raw)
	require.NoError(t, err)
	e.grow(1, 1)
	return e
}

func testOutputs(t *testing.T, e *executor) []any {
	t.Helper()
	cols, err := e.writePartial(nil)
	require.NoError(t, err)
	out, err := e.core.finalize(cols)
	require.NoError(t, err)
	var values []any
	for _, f := range out {
		values = append(values, typeutil.GetDataIterator(f)(0))
	}
	return values
}

func TestCoreLifecycle(t *testing.T) {
	c, err := NewCore([]LogicalAggregate{NewAvgAggregate(2, "avg"), newVarianceAggregate(kStddevSamp, 2, "std")})
	require.NoError(t, err)
	left, right := testExecutor(t, c, true), testExecutor(t, c, true)
	require.Equal(t, []any{nil, nil}, testOutputs(t, left))
	f := genEmptyLongFieldData(schemapb.DataType_Int64, []int64{1, 3, 5})
	require.NoError(t, left.update(BatchView{columns: []*schemapb.FieldData{f}, groups: []int{0}}))
	require.NoError(t, right.update(BatchView{columns: []*schemapb.FieldData{f}, rows: []int{1, 2}, groups: []int{0, 0}}))
	require.Equal(t, []any{float64(1), nil}, testOutputs(t, left))
	cols, err := right.writePartial(nil)
	require.NoError(t, err)
	require.Equal(t, []int64{8}, cols[0].GetScalars().GetLongData().Data)
	require.NoError(t, left.merge(BatchView{columns: cols, rows: []int{0}, groups: []int{0}}, 1, 1))
	require.Equal(t, []any{float64(3), float64(2)}, testOutputs(t, left))
	require.Equal(t, []any{float64(4), math.Sqrt(2)}, testOutputs(t, right))
	require.ErrorIs(t, left.merge(BatchView{columns: cols, refs: []uint32{1}}, 1, 1), merr.ErrServiceInternal)
	_, err = c.finalize(cols[1:])
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

// Exercise the actual grouped merge path with independent, dense wire inputs.
// NULL and the empty string are distinct keys. Both shards contain a NULL key.
func TestBufferAndDirectFinalizationAgree(t *testing.T) {
	var operators []LogicalAggregate
	for _, name := range []string{kSum, kCount, kMin, kMax, kAvg, kStddevSamp} {
		op, err := NewAggregate(name, 2, name, schemapb.DataType_Int64)
		require.NoError(t, err)
		operators = append(operators, op)
	}
	reducer := NewGroupAggReducer([]int64{1}, mustPhysical(operators), -1, makeTestSchema())
	names := []string{kStddevSamp, kAvg, "category", kSum, kCount, kMin, kMax, kAvg}
	mapping, err := NewAggregationFieldMap(names, []string{"category"}, operators)
	require.NoError(t, err)
	shard := func(values []int64, counts []int64) *PartialAggregationResult {
		variance := varianceCols([]string{"", "", "none"}, []float64{float64(values[0]), float64(values[1]), 0}, counts, []float64{0, 0, 0})
		variance[0].ValidData = []bool{false, true, true}
		column := genEmptyLongFieldData(schemapb.DataType_Int64, values)
		column.ValidData = []bool{counts[0] > 0, counts[1] > 0, false}
		fields := []*schemapb.FieldData{variance[0], column, variance[1], variance[2], variance[3], column, column}
		partial, err := reducer.DecodePartial(fields, 3)
		require.NoError(t, err)
		return partial
	}
	left := shard([]int64{10, 0, 0}, []int64{1, 0, 0})
	right := shard([]int64{20, 5, 0}, []int64{1, 1, 0})
	empty, err := reducer.DecodePartial(nil, 0)
	require.NoError(t, err)
	single, err := reducer.ReduceAndFinalize(t.Context(), []*PartialAggregationResult{empty, left, empty}, mapping)
	require.NoError(t, err)
	require.Same(t, left.fieldDatas[1].GetScalars().GetLongData(), single[3].GetScalars().GetLongData())
	require.Equal(t, []float64{10, 0, 0}, single[1].GetScalars().GetDoubleData().GetData())
	_, err = reducer.ReduceAndFinalize(t.Context(), []*PartialAggregationResult{left, empty, nil}, mapping)
	require.ErrorContains(t, err, "nil aggregate partial")
	partials := []*PartialAggregationResult{left, right}
	buffer := reducer.NewBuffer()
	for _, partial := range partials {
		require.NoError(t, buffer.Merge(t.Context(), []*PartialAggregationResult{partial}))
	}
	merged, err := buffer.Result()
	require.NoError(t, err)
	require.Equal(t, int64(6), merged.GetAllRetrieveCount())
	remapped, err := mapping.Finalize(merged.GetFieldDatas())
	require.NoError(t, err)
	direct, err := reducer.ReduceAndFinalize(t.Context(), partials, mapping)
	require.NoError(t, err)
	require.Len(t, direct, len(names))
	for i, field := range direct {
		require.Equal(t, names[i], field.FieldName)
		require.True(t, proto.Equal(field, remapped[i]), names[i])
		require.Equal(t, field.ValidData, field.GetScalars().ValidData)
	}
	require.Equal(t, []bool{true, false, false}, direct[0].ValidData)
	require.InDelta(t, math.Sqrt(50), direct[0].GetScalars().GetDoubleData().Data[0], 1e-12)
	require.Equal(t, []float64{15, 5, 0}, direct[1].GetScalars().GetDoubleData().Data)
	require.Equal(t, []bool{false, true, true}, direct[2].ValidData)
	require.Equal(t, []string{"", "", "none"}, direct[2].GetScalars().GetStringData().Data)
	for i, want := range [][]int64{{30, 5, 0}, {2, 1, 0}, {10, 5, 0}, {20, 5, 0}} {
		require.Equal(t, want, direct[3+i].GetScalars().GetLongData().Data)
		require.Equal(t, []bool{true, true, i == 1}, typeutil.GetFieldDataValidData(direct[3+i]))
	}
	require.NotSame(t, direct[1], direct[7])
	require.True(t, proto.Equal(direct[1], direct[7]))
	require.Empty(t, left.fieldDatas[0].FieldName)
	require.Equal(t, []int64{10, 0, 0}, left.fieldDatas[1].GetScalars().GetLongData().Data)
}

func TestLogicalReductionEmptyAndMismatchedPlans(t *testing.T) {
	ops := []LogicalAggregate{&CountAggregate{fieldID: 2, originalName: "n"}, NewAvgAggregate(2, "avg")}
	for _, keys := range [][]int64{nil, {1}} {
		var keyNames []string
		if len(keys) > 0 {
			keyNames = []string{"category"}
		}
		m, err := NewAggregationFieldMap([]string{"n", "avg"}, keyNames, ops)
		require.NoError(t, err)
		plan := mustPhysical(ops)
		r := NewGroupAggReducer(keys, plan, -1, makeTestSchema())
		fields, err := r.ReduceAndFinalize(t.Context(), nil, m)
		require.NoError(t, err)
		if len(keys) == 0 {
			require.Equal(t, []int64{0}, fields[0].GetScalars().GetLongData().Data)
			require.Equal(t, []bool{true}, fields[0].ValidData)
			require.Equal(t, []bool{false}, fields[1].ValidData)
		} else {
			require.Empty(t, fields[0].GetScalars().GetLongData().Data)
			require.Empty(t, fields[1].GetScalars().GetDoubleData().Data)
		}
		plan[0], plan[1] = plan[1], plan[0]
		_, err = NewGroupAggReducer(keys, plan, -1, makeTestSchema()).ReduceAndFinalize(t.Context(), nil, m)
		require.ErrorContains(t, err, "unexpected aggregate partial")
	}
}

func mustPhysical(ops []LogicalAggregate) []*planpb.Aggregate {
	plan, err := CompileAggregationPlan(ops)
	if err != nil {
		panic(err)
	}
	return plan.Physical
}

func TestFinalizeBorrowsIdentityColumnsAndProjectsDerivedResults(t *testing.T) {
	ops := sharedMetrics()
	m, err := NewAggregationFieldMap([]string{"count", "var", "sum", "avg", "count"}, nil, ops)
	require.NoError(t, err)
	sum := genEmptyLongFieldData(schemapb.DataType_Int64, []int64{6, 0})
	sum.ValidData = []bool{true, false}
	cols := append([]*schemapb.FieldData{sum}, varianceCols(nil, []float64{3, 0}, []int64{2, 0}, []float64{2, 0})...)
	fields, err := m.Finalize(cols)
	require.NoError(t, err)
	require.Same(t, cols[2].GetScalars().GetLongData(), fields[0].GetScalars().GetLongData())
	require.Same(t, sum.GetScalars().GetLongData(), fields[2].GetScalars().GetLongData())
	require.Same(t, fields[0].GetScalars().GetLongData(), fields[4].GetScalars().GetLongData())
	require.NotSame(t, fields[0], fields[4])
	require.Empty(t, sum.FieldName)
	require.Equal(t, []bool{true, false}, typeutil.GetFieldDataValidData(fields[2]))
	for i, want := range map[int]float64{1: 1, 3: 3} {
		require.Equal(t, want, fields[i].GetScalars().GetDoubleData().GetData()[0])
		require.Equal(t, []bool{true, false}, typeutil.GetFieldDataValidData(fields[i]))
	}
	cols[1].ValidData = []bool{false, false}
	_, err = m.Finalize(cols)
	require.ErrorContains(t, err, "invalid variance state")
}

func TestFinalizeOrderedReusesSelectedSum(t *testing.T) {
	// Two logical sums share a physical column. Only the first is a sort key.
	plan, err := CompileAggregationPlan([]LogicalAggregate{
		&SumAggregate{fieldID: 2, originalName: "sum"},
		&SumAggregate{fieldID: 2, originalName: "total"},
		NewAvgAggregate(2, "avg"),
	})
	require.NoError(t, err)
	m, err := plan.OrderedFieldMap([]string{"sum", "total", "avg", "sum", "avg"}, []string{"id"}, 3)
	require.NoError(t, err)
	sum := genEmptyLongFieldData(schemapb.DataType_Int64, []int64{6, 6, 15})
	r := &FinalAggregationResult{fieldDatas: []*schemapb.FieldData{
		genEmptyLongFieldData(schemapb.DataType_Int64, []int64{1, 2, 3}),
		sum,
		genEmptyLongFieldData(schemapb.DataType_Int64, []int64{2, 1, 3}),
	}}
	selectRows := func(ctx context.Context, keys []*schemapb.FieldData, topK int64) ([]int, error) {
		require.Same(t, t.Context(), ctx)
		require.EqualValues(t, 2, topK)
		require.Same(t, sum, keys[0])
		require.Equal(t, []float64{3, 6, 5}, keys[1].GetScalars().GetDoubleData().Data)
		return []int{2, 0}, nil // sum DESC, avg ASC
	}
	fields, err := m.FinalizeOrdered(t.Context(), r, m.OrderPositions, 2, 0, nil, selectRows)
	require.NoError(t, err)
	require.Equal(t, []int64{15, 6}, fields[0].GetScalars().GetLongData().Data)
	require.Equal(t, []float64{5, 3}, fields[2].GetScalars().GetDoubleData().Data)
	require.Same(t, fields[0].GetScalars().GetLongData(), fields[1].GetScalars().GetLongData())
}

func TestReduceForFinalReusesSinglePartial(t *testing.T) {
	reducer := NewGroupAggReducer([]int64{2}, []*planpb.Aggregate{{Op: planpb.AggregateOp_count}}, -1, makeTestSchema())
	partial := func(keys, counts []int64) *PartialAggregationResult {
		p, err := reducer.DecodePartial([]*schemapb.FieldData{
			genEmptyLongFieldData(schemapb.DataType_Int64, keys),
			genEmptyLongFieldData(schemapb.DataType_Int64, counts),
		}, 1)
		require.NoError(t, err)
		return p
	}
	reduce := func(results ...*PartialAggregationResult) *FinalAggregationResult {
		final, err := reducer.ReduceForFinal(t.Context(), results)
		require.NoError(t, err)
		require.Len(t, final.fieldDatas, 2)
		require.EqualValues(t, len(results), final.GetAllRetrieveCount())
		return final
	}
	first, empty := partial([]int64{7, 8}, []int64{1, 2}), partial(nil, nil)

	final := reduce(empty, first, empty)
	for i, column := range first.fieldDatas {
		require.Same(t, column, final.fieldDatas[i])
	}

	// Two partials can contain the same group and still have to be merged.
	final = reduce(first, partial([]int64{8, 9}, []int64{5, 3}))
	require.Equal(t, []int64{7, 8, 9}, final.fieldDatas[0].GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{1, 7, 3}, final.fieldDatas[1].GetScalars().GetLongData().GetData())

	for _, column := range reduce(empty).fieldDatas {
		require.NotNil(t, column.GetScalars().GetLongData())
		require.Empty(t, column.GetScalars().GetLongData().GetData())
	}
}

func TestRepeatedGroupsRunDependentRulesInOrder(t *testing.T) {
	c, err := NewCore(sharedMetrics())
	require.NoError(t, err)
	e := testExecutor(t, c, false)
	cols := append([]*schemapb.FieldData{genEmptyLongFieldData(schemapb.DataType_Int64, []int64{10, 9, 20, 30})}, varianceCols(nil, []float64{10, 9, 20, 30}, []int64{1, 1, 1, 1}, []float64{0, 0, 0, 0})...)
	require.NoError(t, e.merge(BatchView{columns: cols, rows: []int{0, 1, 2, 3}, groups: []int{0, 1, 0, 0}}, 2, 2))
	require.Empty(t, e.states[1].(*varianceState).stats)
	require.Equal(t, []any{int64(60), int64(3), 20.0, 200.0 / 3, 10.0}, testOutputs(t, e))
}

func TestRawInputProjectionOnlyForSearch(t *testing.T) {
	ops := []LogicalAggregate{
		&CountAggregate{fieldID: 5}, &CountAggregate{fieldID: 2}, &SumAggregate{fieldID: 5},
	}
	plan, err := CompileAggregationPlan(ops)
	require.NoError(t, err)
	require.Empty(t, plan.executor.inputs)
	require.Empty(t, plan.executor.needsValues)
	for _, p := range plan.executor.plans {
		require.Nil(t, p.input)
	}

	core, err := NewCore(ops)
	require.NoError(t, err)
	require.Equal(t, []int64{5, 2}, core.inputs)
	require.Equal(t, []bool{true, false}, core.needsValues)
	require.Equal(t, []uint32{0}, core.plans[2].input)
	require.False(t, RequiresSelection(plan.Physical))
	require.True(t, RequiresSelection(append(plan.Physical, &planpb.Aggregate{Op: planpb.AggregateOp_percentile})))
	_, err = NewFieldAccessor(schemapb.DataType_Array)
	require.Error(t, err)
}

func TestGrowSliceReservesLaterHint(t *testing.T) {
	state := []int64{42}
	state = growSlice(state, 2, 100)
	require.Equal(t, []int64{42, 0}, state)
	require.GreaterOrEqual(t, cap(state), 100)

	first := &state[0]
	state = growSlice(state, 100, 100)
	require.Same(t, first, &state[0])
	require.Equal(t, int64(42), state[0])
	require.Zero(t, state[99])
}
