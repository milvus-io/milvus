package agg

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestIncrementalMergeRebindsViewsAndSharesCount(t *testing.T) {
	avg, err := NewAggregate(kAvg, 2, "avg(value)", schemapb.DataType_Double)
	require.NoError(t, err)
	variance, err := NewAggregate(kVarPop, 2, "var_pop(value)", schemapb.DataType_Double)
	require.NoError(t, err)
	operators := []LogicalAggregate{avg, variance}
	schema := makeTestSchema()
	schema.Fields[1].DataType = schemapb.DataType_Double
	reducer := NewGroupAggReducer([]int64{1}, mustPhysical(operators), -1, schema)
	outputMap, err := NewAggregationFieldMap([]string{"category", "avg(value)", "var_pop(value)"}, []string{"category"}, operators)
	require.NoError(t, err)
	partial := func(keys []string, values []float64, count int64) *PartialAggregationResult {
		fields := varianceCols(keys, values, []int64{1, 1}, []float64{0, 0})
		// AVG and variance share one count. SUM and MEAN borrow the same input here.
		fields = []*schemapb.FieldData{fields[0], fields[1], fields[1], fields[2], fields[3]}
		p, err := reducer.DecodePartial(fields, count)
		require.NoError(t, err)
		return p
	}
	first := partial([]string{"a", "b"}, []float64{10, 5}, 5)
	second := partial([]string{"b", "a"}, []float64{7, 30}, 7)
	buffer := reducer.NewBuffer()
	require.NoError(t, buffer.Merge(t.Context(), []*PartialAggregationResult{first}))
	snapshot, err := buffer.Result()
	require.NoError(t, err)
	require.NoError(t, buffer.Merge(t.Context(), []*PartialAggregationResult{second}))
	merged, err := buffer.Result()
	require.NoError(t, err)
	require.Equal(t, int64(12), merged.allRetrieveCount)
	fields, err := outputMap.Finalize(merged.fieldDatas)
	require.NoError(t, err)
	got := make(map[string][]float64)
	for row, key := range fields[0].GetScalars().GetStringData().GetData() {
		got[key] = []float64{fields[1].GetScalars().GetDoubleData().GetData()[row], fields[2].GetScalars().GetDoubleData().GetData()[row]}
	}
	require.Equal(t, map[string][]float64{"a": {20, 100}, "b": {6, 1}}, got)
	// Previously emitted results and incoming batches remain independent.
	require.Equal(t, []float64{10, 5}, snapshot.fieldDatas[1].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []float64{10, 5}, first.fieldDatas[1].GetScalars().GetDoubleData().GetData())
}

func TestBatchStateValidationRejectsMalformedArrayCells(t *testing.T) {
	operators := percentileFunctions(t)
	reducer := NewGroupAggReducer(nil, mustPhysical(operators), -1, makeTestSchema())
	for _, mutate := range []func(*schemapb.ArrayArray){
		func(array *schemapb.ArrayArray) { array.ElementType = schemapb.DataType_Double },
		func(array *schemapb.ArrayArray) { array.Data[0] = nil },
		func(array *schemapb.ArrayArray) {
			array.Data[0] = &schemapb.ScalarField{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{}}}
		},
	} {
		field := percentileArray([]int64{1})
		mutate(field.GetScalars().GetArrayData())
		_, err := reducer.DecodePartial([]*schemapb.FieldData{field}, 1)
		require.Error(t, err)
	}
}

func TestCanceledEmptyBatchFinalization(t *testing.T) {
	reducer := NewGroupAggReducer(nil, mustPhysical(percentileFunctions(t)), -1, makeTestSchema())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := reducer.ReduceForFinal(ctx, nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestSumEncodesRawStateUsingExistingWireTypes(t *testing.T) {
	for _, tc := range []struct {
		inputType schemapb.DataType
		input     any
		expected  any
	}{
		{schemapb.DataType_Int32, int32(10), int64(10)},
		{schemapb.DataType_Int64, int64(10), int64(10)},
		{schemapb.DataType_Float, float32(10), float64(10)},
		{schemapb.DataType_Double, float64(10), float64(10)},
	} {
		operator, err := NewAggregate(kSum, 2, "sum(value)", tc.inputType)
		require.NoError(t, err)
		core, err := NewCore([]LogicalAggregate{operator})
		require.NoError(t, err)
		f := testRawColumn(t, tc.inputType, tc.input)
		out, err := core.Aggregate(BatchView{columns: []*schemapb.FieldData{f}}, []int{0, 0}, []int{0, 0}, 1)
		require.NoError(t, err)
		accessor, err := NewFieldAccessor(out[0].Type)
		require.NoError(t, err)
		accessor.SetVals(out[0])
		require.IsType(t, tc.expected, accessor.ValAt(0))
		require.EqualValues(t, 20, accessor.ValAt(0))
	}
}

func TestBatchRawAndPartialAgree(t *testing.T) {
	for _, name := range []string{kSum, kCount, kAvg, kMin, kMax, kVarPop, kVarSamp, kStddevPop, kStddevSamp} {
		t.Run(name, func(t *testing.T) {
			op, err := NewAggregate(name, 2, name, schemapb.DataType_Int64)
			require.NoError(t, err)
			core, err := NewCore([]LogicalAggregate{op})
			require.NoError(t, err)
			f := genEmptyLongFieldData(schemapb.DataType_Int64, []int64{10, 0, 20, 30})
			f.ValidData = []bool{true, false, true, true}
			build := func(ids ...int) *executor {
				e := testExecutor(t, core, true)
				require.NoError(t, e.update(BatchView{columns: []*schemapb.FieldData{f}, rows: ids, groups: make([]int, len(ids))}))
				return e
			}
			raw := testOutputs(t, build(0, 1, 2, 3))
			merged := testExecutor(t, core, false)
			for _, src := range []*executor{build(0, 1), build(2, 3)} {
				partial, err := src.writePartial(nil)
				require.NoError(t, err)
				require.NoError(t, merged.merge(BatchView{columns: partial, rows: []int{0}, groups: []int{0}}, 1, 1))
			}
			require.Equal(t, raw, testOutputs(t, merged))
		})
	}
}

func TestMergeBatchBoundaries(t *testing.T) {
	const n = mergeBatchSize + 1
	keys := make([]string, n)
	means := make([]float64, n)
	counts := make([]int64, n)
	for i := range keys {
		keys[i] = "a"
		means[i], counts[i] = 10, 1
	}
	means[n-1] = 30
	cols := varianceCols(keys, means, counts, make([]float64, n))
	schema := makeTestSchema()
	schema.Fields[1].DataType = schemapb.DataType_Double
	variance, err := NewAggregate(kVarPop, 2, "var", schemapb.DataType_Double)
	require.NoError(t, err)
	reducer := NewGroupAggReducer([]int64{1}, mustPhysical([]LogicalAggregate{variance}), -1, schema)
	p, err := reducer.DecodePartial(cols, n)
	require.NoError(t, err)
	buffer := reducer.NewBuffer()
	require.NoError(t, buffer.Merge(t.Context(), []*PartialAggregationResult{p}))
	require.LessOrEqual(t, cap(buffer.rows), mergeBatchSize)
	require.LessOrEqual(t, cap(buffer.groups), mergeBatchSize)
	out, err := buffer.Drain()
	require.NoError(t, err)
	require.Equal(t, []int64{n}, out.fieldDatas[2].GetScalars().GetLongData().Data)
	require.InDelta(t, 10+20.0/n, out.fieldDatas[1].GetScalars().GetDoubleData().Data[0], 1e-10)
	require.InDelta(t, 400.0*(n-1)/n, out.fieldDatas[3].GetScalars().GetDoubleData().Data[0], 1e-10)

	// Cancel during the first merge. No second batch should be dispatched.
	sum := makeGroupAggReducer()
	layout, err := sum.layout()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var sizes []int
	apply := layout.core.merges[0].apply
	layout.core.merges[0].apply = func(w stateWriter, v BatchView) error {
		sizes = append(sizes, len(v.rows))
		cancel()
		return apply(w, v)
	}
	input, err := sum.DecodePartial([]*schemapb.FieldData{cols[0], cols[2]}, n)
	require.NoError(t, err)
	require.ErrorIs(t, sum.NewBuffer().Merge(ctx, []*PartialAggregationResult{input}), context.Canceled)
	require.Equal(t, []int{mergeBatchSize}, sizes)
}

func TestAggregationProjectionQuota(t *testing.T) {
	plan, err := CompileAggregationPlan([]LogicalAggregate{NewAvgAggregate(2, "avg")})
	require.NoError(t, err)
	m, err := plan.FieldMap([]string{"avg", "avg"}, nil)
	require.NoError(t, err)
	col := genEmptyLongFieldData(schemapb.DataType_Int64, []int64{1, 2})
	for _, limit := range []int64{0, 40, 39} {
		m.maxOutputSize = limit
		out, err := m.Finalize([]*schemapb.FieldData{col, col})
		if limit == 39 {
			require.ErrorContains(t, err, "maxOutputSize")
			require.Nil(t, out)
		} else {
			require.NoError(t, err)
			require.Len(t, out, 2)
		}
	}
	require.NoError(t, m.ValidateLayout(0, plan.Physical))
	plan.Physical[1].MergeRule = nil
	require.ErrorContains(t, m.ValidateLayout(0, plan.Physical), "unexpected aggregate partial")
	plan.Physical[0].MergeRule = nil
	require.NoError(t, m.ValidateLayout(0, plan.Physical))

	p, err := NewPercentileAggregate("percentile_cont", 2, "p", schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	m, err = NewAggregationFieldMap([]string{"p", "p"}, nil, []LogicalAggregate{p})
	require.NoError(t, err)
	m.maxOutputSize = 19
	retained := &FinalAggregationResult{stateInputs: map[int]retainedColumn{0: percentileColumn{nil}}}
	_, err = m.FinalizeBatch(t.Context(), retained, nil)
	require.ErrorContains(t, err, "maxOutputSize")
}
