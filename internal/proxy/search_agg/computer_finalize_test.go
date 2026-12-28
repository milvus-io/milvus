package search_agg

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type terminateSentinelAggregate struct{ agg.LogicalAggregate }

func (terminateSentinelAggregate) Finalize(agg.BatchView) (*schemapb.FieldData, error) {
	return testStringFieldData(0, []string{"terminated"}), nil
}

func TestFinalizeMetricsUsesAggregateFinalize(t *testing.T) {
	plans := []agg.LogicalAggregate{terminateSentinelAggregate{agg.NewAvgAggregate(100, "sentinel_metric")}}
	core, err := agg.NewCore(plans)
	require.NoError(t, err)
	input, err := core.BindInputs(func(int64) (*schemapb.FieldData, error) { return testLongFieldData(100, []int64{2}), nil })
	require.NoError(t, err)
	out, err := core.Aggregate(input, []int{0}, []int{0}, 1)
	require.NoError(t, err)
	require.Equal(t, "terminated", typeutil.GetDataIterator(out[0])(0))
}

func TestCompileRejectsMissingAggregate(t *testing.T) {
	_, err := NewContext(1, []LevelContext{{metricPlans: []agg.LogicalAggregate{nil}}}, nil, nil)
	require.ErrorContains(t, err, "nil aggregate operator")
}

func TestCompileMetricPlansUsesAvgAggregateWrapper(t *testing.T) {
	plans, err := compileMetricPlans(map[string]MetricSpec{
		"avg_value": {Op: "avg", FieldID: 100, FieldType: schemapb.DataType_Int64},
	})

	require.NoError(t, err)
	require.Len(t, plans, 1)
	require.IsType(t, &agg.AvgAggregate{}, plans[0])
}

func TestFinalizeMetricsUsesAggregateOwnedState(t *testing.T) {
	plans, err := compileMetricPlans(map[string]MetricSpec{
		"avg_value": {Op: "avg", FieldID: 100, FieldType: schemapb.DataType_Int64},
	})
	require.NoError(t, err)

	core, err := agg.NewCore(plans)
	require.NoError(t, err)
	input, err := core.BindInputs(func(int64) (*schemapb.FieldData, error) { return testLongFieldData(100, []int64{10, 20}), nil })
	require.NoError(t, err)
	out, err := core.Aggregate(input, []int{0, 1}, []int{0, 0}, 1)
	require.NoError(t, err)
	require.Equal(t, float64(15), typeutil.GetDataIterator(out[0])(0))
}

// Feed the same observations through Search's compact raw columns and Query's
// independently constructed partials. AVG must weight the unequal shards.
func TestSearchAndQueryShareMetricFinalization(t *testing.T) {
	metrics := make(map[string]MetricSpec)
	for _, name := range []string{"avg", "count", "max", "min", "sum"} {
		metrics[name] = MetricSpec{Op: name, FieldID: 102, FieldType: schemapb.DataType_Int64}
	}
	ctx := newTestAggregationContext(t, 1, []LevelContext{{OwnFieldIDs: []int64{101}, Size: 10, Metrics: metrics}}, nil, []int64{102})
	data := &schemapb.SearchResultData{
		NumQueries: 1, Topks: []int64{4},
		GroupByFieldValues: []*schemapb.FieldData{testStringFieldData(101, []string{"A", "A", "A", "A"})},
		FieldsData:         []*schemapb.FieldData{testNullableLongFieldData(102, []int64{10, 20, 60}, []bool{true, false, true, true})},
	}
	search, err := NewSearchAggregationComputer(data, ctx, true).Compute(t.Context())
	require.NoError(t, err)
	require.Len(t, search[0], 1)
	want := map[string]any{"avg": float64(30), "count": int64(3), "max": int64(60), "min": int64(10), "sum": int64(90)}
	require.Equal(t, want, search[0][0].Metrics)

	ops := ctx.Levels[0].metricPlans
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "category", DataType: schemapb.DataType_VarChar},
		{FieldID: 102, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	compiled, err := agg.CompileAggregationPlan(ops)
	require.NoError(t, err)
	r := agg.NewGroupAggReducer([]int64{101}, compiled.Physical, -1, schema)
	shard := func(sum, count, maxValue, minValue int64) *agg.PartialAggregationResult {
		fields := []*schemapb.FieldData{testStringFieldData(101, []string{"A"})}
		// Sorted aliases project [sum, count, max, min].
		for _, value := range []int64{sum, count, maxValue, minValue} {
			fields = append(fields, testLongFieldData(102, []int64{value}))
		}
		partial, err := r.DecodePartial(fields, count)
		require.NoError(t, err)
		return partial
	}
	m, err := agg.NewAggregationFieldMap([]string{"sum", "avg", "min", "count", "max"}, []string{"category"}, ops)
	require.NoError(t, err)
	parts := []*agg.PartialAggregationResult{shard(30, 2, 20, 10), shard(60, 1, 60, 60)}
	fields, err := r.ReduceAndFinalize(t.Context(), parts, m)
	require.NoError(t, err)
	merged, err := r.Merge(t.Context(), parts)
	require.NoError(t, err)
	selected, err := r.ReduceAndFinalize(t.Context(), []*agg.PartialAggregationResult{merged}, m)
	require.NoError(t, err)
	for _, columns := range [][]*schemapb.FieldData{fields, selected} {
		for i, col := range columns {
			require.Equal(t, m.NameAt(i), col.FieldName)
			require.Equal(t, search[0][0].Metrics[col.FieldName], typeutil.GetDataIterator(col)(0))
		}
	}
}

func TestFieldReadersSharedAcrossGroupingAliasesAndLevels(t *testing.T) {
	field := testNullableLongFieldData(102, []int64{10, 30}, []bool{true, false, true})
	c := NewSearchAggregationComputer(&schemapb.SearchResultData{GroupByFieldValues: []*schemapb.FieldData{field}}, &SearchAggregationContext{}, true)
	plans, err := compileMetricPlans(map[string]MetricSpec{
		"sum": {Op: "sum", FieldID: 102, FieldType: schemapb.DataType_Int64},
		"avg": {Op: "avg", FieldID: 102, FieldType: schemapb.DataType_Int64},
	})
	require.NoError(t, err)
	core, err := agg.NewCore(plans)
	require.NoError(t, err)
	calls := 0
	input, err := core.BindInputs(func(id int64) (*schemapb.FieldData, error) { calls++; return c.metricColumn(id) })
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	_, err = c.fieldReader(102)
	require.NoError(t, err)
	delete(c.fieldsByID, 102)
	for row, want := range []any{int64(10), nil, int64(30)} {
		key, err := c.extractOwnValues(reduce.RowRef{RowIdx: int64(row)}, []int64{102})
		require.NoError(t, err)
		require.Equal(t, []any{want}, key)
	}
	out, err := core.Aggregate(input, []int{1, 2}, []int{0, 1}, 2)
	require.NoError(t, err)
	require.Nil(t, typeutil.GetDataIterator(out[0])(0))
	require.Equal(t, int64(30), typeutil.GetDataIterator(out[1])(1))
}

func TestCountUsesValidityBeforeRanking(t *testing.T) {
	for _, typ := range []schemapb.DataType{schemapb.DataType_Array, schemapb.DataType_Geometry} {
		t.Run(typ.String(), func(t *testing.T) {
			ctx := newTestAggregationContext(t, 1, []LevelContext{{
				OwnFieldIDs: []int64{101}, Size: 1,
				Metrics: map[string]MetricSpec{"valid": {Op: "count", FieldID: 102, FieldType: typ}},
				Order:   []OrderCriterion{{Key: "valid", Dir: "desc"}},
			}}, nil, []int64{102})
			f := &schemapb.FieldData{FieldId: 102, Type: typ, ValidData: []bool{false, true, true}}
			data := &schemapb.SearchResultData{
				NumQueries: 1, Topks: []int64{3},
				GroupByFieldValues: []*schemapb.FieldData{testStringFieldData(101, []string{"B", "A", "A"})},
				FieldsData:         []*schemapb.FieldData{f},
			}
			out, err := NewSearchAggregationComputer(data, ctx, true).Compute(t.Context())
			require.NoError(t, err)
			require.Len(t, out[0], 1)
			require.Equal(t, "A", out[0][0].Key[101])
			require.Equal(t, int64(2), out[0][0].Metrics["valid"])
		})
	}
}

func BenchmarkGroupedSearchMetrics(b *testing.B) {
	const n = 16384
	keys, values := make([]int64, n), make([]int64, n)
	for i := range keys {
		keys[i] = int64(i % 256)
		values[i] = int64(i)
	}
	data := &schemapb.SearchResultData{NumQueries: 1, Topks: []int64{n}, GroupByFieldValues: []*schemapb.FieldData{testLongFieldData(101, keys)}, FieldsData: []*schemapb.FieldData{testLongFieldData(102, values)}}
	metrics := map[string]MetricSpec{}
	for _, name := range []string{"sum", "count", "avg", "min", "max"} {
		metrics[name] = MetricSpec{Op: name, FieldID: 102, FieldType: schemapb.DataType_Int64}
	}
	ctx, err := NewContext(1, []LevelContext{{OwnFieldIDs: []int64{101}, Size: 256, Metrics: metrics}}, nil, []int64{102})
	if err != nil {
		b.Fatal(err)
	}
	c := NewSearchAggregationComputer(data, ctx, true)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err = c.Compute(b.Context()); err != nil {
			b.Fatal(err)
		}
	}
}

func TestScoreMetricColumnBinding(t *testing.T) {
	c := SearchAggregationComputer{data: &schemapb.SearchResultData{Topks: []int64{1, 2}, Scores: []float32{1, 2}}}
	_, err := c.metricColumn(ScoreFieldID)
	require.ErrorContains(t, err, "score index")
	c.data.Scores = append(c.data.Scores, 3)
	col, err := c.metricColumn(ScoreFieldID)
	require.NoError(t, err)
	again, err := c.metricColumn(ScoreFieldID)
	require.NoError(t, err)
	require.Same(t, col, again)
	require.Same(t, &c.data.Scores[0], &col.GetScalars().GetFloatData().Data[0])
	require.Empty(t, c.fieldReaders)
}
