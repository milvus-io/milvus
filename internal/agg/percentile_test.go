package agg

import (
	"context"
	"math"
	"math/rand"
	"runtime"
	"slices"
	"sort"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func percentileArray(values ...[]int64) *schemapb.FieldData {
	rows := make([]*schemapb.ScalarField, len(values))
	for index, samples := range values {
		// One bucket leaves the interior ranks to the rescan.
		rows[index] = &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: testSummary(samples, 1)}}}
	}
	return &schemapb.FieldData{
		Type: schemapb.DataType_Array,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
				ElementType: schemapb.DataType_Int64,
				Data:        rows,
			}},
		}},
	}
}

// testSummary cuts sorted samples into equal-depth buckets, as segcore does.
func testSummary(samples []int64, buckets int) []int64 {
	if len(samples) == 0 {
		return nil
	}
	k := min(len(samples), buckets)
	words := []int64{int64(len(samples)), samples[0], int64(k)}
	last := 0
	for j := 1; j <= k; j++ {
		end := (j*len(samples) + k - 1) / k
		words = append(words, samples[end-1], int64(end-last))
		last = end
	}
	return words
}

func testRescan(fields []*schemapb.FieldData, samples []int64) AggregateRescan {
	return func(_ context.Context, scans []*planpb.Aggregate) (*FinalAggregationResult, error) {
		target := scans[0].Percentile.Targets[0]
		words := []int64{int64(len(target.Edges))}
		for i, edge := range target.Edges {
			var below, equal int64
			var values []int64
			for _, v := range samples {
				if v < edge && (i == 0 || v > target.Edges[i-1]) {
					below++
				}
				if v == edge {
					equal++
				}
				if i < len(target.CollectAfter) && target.CollectAfter[i] && v > edge && v < target.Edges[i+1] {
					values = append(values, v)
				}
			}
			words = append(words, below, equal, int64(len(values)))
			words = append(words, values...)
		}
		return &FinalAggregationResult{fieldDatas: fields, stateInputs: map[int]retainedColumn{0: percentileColumn{{words}}}}, nil
	}
}

func mergedOrder(_ context.Context, _ []*schemapb.FieldData, rows int64) ([]int, error) {
	return lo.Range(int(rows)), nil
}

// finalizeAll returns every group, as a query without ORDER BY and limit does.
func finalizeAll(ctx context.Context, m *AggregationFieldMap, r *FinalAggregationResult, rescan AggregateRescan) ([]*schemapb.FieldData, error) {
	return m.FinalizeOrdered(ctx, r, nil, typeutil.Unlimited, 0, rescan, mergedOrder)
}

func percentileResult(keys []string, values ...[]int64) *PartialAggregationResult {
	fields := make([]*schemapb.FieldData, 0, 2)
	if keys != nil {
		fields = append(fields, &schemapb.FieldData{
			Type: schemapb.DataType_VarChar,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: keys}},
			}},
		})
	}
	fields = append(fields, percentileArray(values...))
	return newPartialAggregationResult(fields, int64(len(values)))
}

func percentileFunctions(t *testing.T) []LogicalAggregate {
	cont, err := NewPercentileAggregate("percentile_cont", 2, "percentile_cont(value, 0.5)", schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	disc, err := NewPercentileAggregate("percentile_disc", 2, "percentile_disc(value, 0.5)", schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	return []LogicalAggregate{cont, disc}
}

func TestPercentileSharedPhysicalArrayAndHierarchicalMerge(t *testing.T) {
	functions := percentileFunctions(t)
	plans := mustPhysical(functions)
	require.Len(t, plans, 1)
	first := percentileResult([]string{"a"}, []int64{1})
	second := percentileResult([]string{"a"}, []int64{2, 3, 100})
	empty := percentileResult([]string{"a"}, nil)
	reducer := NewGroupAggReducer([]int64{1}, plans, 1, makeTestSchema())
	merged, err := reducer.Merge(context.Background(), []*PartialAggregationResult{first, empty, second})
	require.NoError(t, err)
	require.Equal(t, append(testSummary([]int64{1}, 1), testSummary([]int64{2, 3, 100}, 1)...), merged.fieldDatas[1].GetScalars().GetArrayData().GetData()[0].GetLongData().GetData())

	// Ordinary FieldsData must survive both RPC boundaries without special state columns.
	wire, err := reducer.EncodePartial(merged)
	require.NoError(t, err)
	blob, err := proto.Marshal(wire)
	require.NoError(t, err)
	decoded := &internalpb.RetrieveResults{}
	require.NoError(t, proto.Unmarshal(blob, decoded))
	require.Equal(t, schemapb.DataType_Array, decoded.GetFieldsData()[1].GetType())
	roundTrip, err := reducer.DecodeInternalResults([]*internalpb.RetrieveResults{decoded})
	require.NoError(t, err)
	require.Len(t, roundTrip, 1)
	segcoreWire := &segcorepb.RetrieveResults{FieldsData: roundTrip[0].fieldDatas, AllRetrieveCount: roundTrip[0].allRetrieveCount}
	blob, err = proto.Marshal(segcoreWire)
	require.NoError(t, err)
	decodedSegcore := &segcorepb.RetrieveResults{}
	require.NoError(t, proto.Unmarshal(blob, decodedSegcore))
	require.Equal(t, schemapb.DataType_Int64, decodedSegcore.GetFieldsData()[1].GetScalars().GetArrayData().GetElementType())
	partial, err := reducer.DecodePartial(decodedSegcore.GetFieldsData(), decodedSegcore.GetAllRetrieveCount())
	require.NoError(t, err)

	outputMap, err := NewAggregationFieldMap(
		[]string{"percentile_cont(value, 0.5)", "percentile_disc(value, 0.5)"},
		[]string{"category"},
		functions,
	)
	require.NoError(t, err)
	final, err := reducer.ReduceForFinal(context.Background(), []*PartialAggregationResult{partial})
	require.NoError(t, err)
	fields, err := finalizeAll(context.Background(), outputMap, final, testRescan(final.fieldDatas[:1], []int64{1, 2, 3, 100}))
	require.NoError(t, err)
	require.Equal(t, []float64{2.5}, fields[0].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []int64{2}, fields[1].GetScalars().GetLongData().GetData())
}

func TestPercentileFloatingWordOrder(t *testing.T) {
	numbers := []float64{math.Inf(-1), -math.MaxFloat64, -1.5, 0, 2.5, math.MaxFloat64, math.Inf(1)}
	var previousWord int64
	for i, n := range numbers {
		word := floatWord(n)
		require.Equal(t, n, wordFloat(word))
		if i > 0 {
			require.Less(t, previousWord, word)
		}
		previousWord = word
	}
	require.Equal(t, int64(0), floatWord(math.Copysign(0, -1)))
	require.Equal(t, int64(math.MaxInt64), floatWord(math.NaN()))
	require.Equal(t, int64(math.MaxInt64), floatWord(math.Float64frombits(0xfff8000000001234)))
	require.True(t, math.IsNaN(wordFloat(math.MaxInt64)))
}

func TestPercentileContNonFiniteInterpolation(t *testing.T) {
	inf, nan := math.Inf(1), math.NaN()
	for _, tc := range []struct{ lo, hi, fraction, want float64 }{
		{-inf, 1, 0.25, -inf},
		{1, inf, 0.5, inf},
		{-inf, inf, 0.5, nan},
		{inf, inf, 0.75, inf},
		{inf, nan, 0.5, nan},
		{2, nan, 0, 2},
		{2, nan, 0.25, nan},
		{nan, nan, 0.5, nan},
	} {
		got := wordFloat(interpolateWord(schemapb.DataType_Double, floatWord(tc.lo), floatWord(tc.hi), tc.fraction))
		if math.IsNaN(tc.want) {
			require.True(t, math.IsNaN(got))
		} else {
			require.Equal(t, tc.want, got)
		}
	}
}

func TestPercentileNaNGroupAndCandidateScan(t *testing.T) {
	for _, typ := range []schemapb.DataType{schemapb.DataType_Float, schemapb.DataType_Double} {
		t.Run(typ.String(), func(t *testing.T) {
			schema := makeTestSchema()
			schema.Fields[0].DataType, schema.Fields[1].DataType = typ, typ
			names := []string{"percentile_disc(value, 0.5)", "percentile_cont(value, 0.875)", "approx_percentile(value, 1)"}
			disc, err := NewPercentileAggregate("percentile_disc", 2, names[0], typ, 0.5)
			require.NoError(t, err)
			cont, err := NewPercentileAggregate("percentile_cont", 2, names[1], typ, 0.875)
			require.NoError(t, err)
			approx, err := NewPercentileAggregate("approx_percentile", 2, names[2], typ, 1)
			require.NoError(t, err)
			ops := []LogicalAggregate{disc, cont, approx}
			r := NewGroupAggReducer([]int64{1}, mustPhysical(ops), -1, schema)
			m, err := NewAggregationFieldMap(names, []string{"category"}, ops)
			require.NoError(t, err)

			// Candidate rows can carry a different NaN sign/payload from the
			// representative retained during the first grouping pass.
			samples := []int64{floatWord(math.Inf(-1)), 0, floatWord(7), floatWord(math.Inf(1)), floatWord(math.NaN())}
			firstKey := floatingColumn(t, typ, math.NaN())
			otherKey := floatingColumn(t, typ, math.Float64frombits(0xfff8000040000000))
			final, err := r.ReduceForFinal(t.Context(), []*PartialAggregationResult{
				newPartialAggregationResult([]*schemapb.FieldData{firstKey, percentileArray(samples[:4])}, 4),
				newPartialAggregationResult([]*schemapb.FieldData{otherKey, percentileArray(samples[4:])}, 1),
			})
			require.NoError(t, err)
			scanned := false
			rescan := func(ctx context.Context, scans []*planpb.Aggregate) (*FinalAggregationResult, error) {
				scanned = true
				require.Len(t, scans, 1)
				require.Len(t, scans[0].Percentile.Targets, 1)
				return testRescan([]*schemapb.FieldData{otherKey}, samples)(ctx, scans)
			}
			out, err := finalizeAll(t.Context(), m, final, rescan)
			require.NoError(t, err)
			require.True(t, scanned)
			require.Len(t, out, 3)
			for _, col := range out {
				require.Equal(t, []bool{true}, typeutil.GetFieldDataValidData(col))
			}
			require.Equal(t, 7.0, floatingValue(out[0], 0))
			require.True(t, math.IsNaN(floatingValue(out[1], 0)))
			require.True(t, math.IsNaN(floatingValue(out[2], 0)))
		})
	}
}

func TestPercentileTimestamptzResults(t *testing.T) {
	schema := makeTestSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 3, Name: "ts", DataType: schemapb.DataType_Timestamptz})
	percentile := percentileFunctions(t)[0].PhysicalAggregates()[0]
	minTime := &planpb.Aggregate{Op: planpb.AggregateOp_min, FieldId: 3}
	maxTime := &planpb.Aggregate{Op: planpb.AggregateOp_max, FieldId: 3}
	partials := make([]*PartialAggregationResult, 0, 2)
	for _, ts := range []int64{1000, 2000} {
		field := &schemapb.FieldData{
			Type: schemapb.DataType_Timestamptz,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{ts}}},
			}},
		}
		partials = append(partials, newPartialAggregationResult([]*schemapb.FieldData{field, percentileArray([]int64{7})}, 1))
	}
	for _, tc := range []struct {
		name       string
		groupBy    []int64
		aggregates []*planpb.Aggregate
		inputs     []*PartialAggregationResult
		values     []int64
		valid      []bool
	}{
		{"group_by_ts", []int64{3}, []*planpb.Aggregate{percentile}, partials, []int64{1000, 2000}, []bool{true, true}},
		{"min_ts", nil, []*planpb.Aggregate{minTime, percentile}, partials, []int64{1000}, []bool{true}},
		{"max_ts", nil, []*planpb.Aggregate{maxTime, percentile}, partials, []int64{2000}, []bool{true}},
		{"min_ts_empty", nil, []*planpb.Aggregate{minTime, percentile}, nil, []int64{0}, []bool{false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reducer := NewGroupAggReducer(tc.groupBy, tc.aggregates, -1, schema)
			partial, err := reducer.Merge(t.Context(), tc.inputs)
			require.NoError(t, err)
			wire, err := reducer.EncodePartial(partial)
			require.NoError(t, err)
			column := wire.GetFieldsData()[0]
			require.Equal(t, tc.values, column.GetScalars().GetTimestamptzData().GetData())
			require.Equal(t, tc.valid, typeutil.GetFieldDataValidData(column))

			final, err := reducer.ReduceForFinal(t.Context(), tc.inputs)
			require.NoError(t, err)
			column = final.fieldDatas[0]
			require.Equal(t, tc.values, column.GetScalars().GetTimestamptzData().GetData())
			require.Equal(t, tc.valid, typeutil.GetFieldDataValidData(column))
		})
	}
}

func TestPercentileContinuousInterpolationKeepsInt64Endpoints(t *testing.T) {
	dataType := schemapb.DataType_Int64
	require.Equal(t, 17.5, interpolatePercentile(dataType, 10, 40, 0.25))
	require.Equal(t, -0.5, interpolatePercentile(dataType, math.MinInt64, math.MaxInt64, 0.5))
	require.Equal(t, float64(1<<53+2), interpolatePercentile(dataType, 1<<53+1, 1<<53+2, 0.5))

	percentile := &PercentileAggregate{continuous: true, inputType: schemapb.DataType_Int64}
	value, err := (rankTarget{k: 1, j: 2, fraction: 0.5}).value(
		percentile,
		2,
		&planpb.PercentileTarget{Edges: []int64{math.MinInt64, math.MaxInt64}},
		[]candidateEdge{{equal: 1}, {below: 1, equal: 1}},
	)
	require.NoError(t, err)
	require.Equal(t, -.5, wordFloat(value))
}

func TestTimestamptzPercentileOutputs(t *testing.T) {
	schema := makeTestSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 3, Name: "ts", DataType: schemapb.DataType_Timestamptz})
	var functions []LogicalAggregate
	var outputs []string
	for _, name := range []string{"percentile_cont", "percentile_disc", "approx_percentile"} {
		output := name + "(ts, 0.5)"
		function, err := NewPercentileAggregate(name, 3, output, schemapb.DataType_Timestamptz, 0.5)
		require.NoError(t, err)
		functions = append(functions, function)
		outputs = append(outputs, output)
	}
	mapping, err := NewAggregationFieldMap(outputs, nil, functions)
	require.NoError(t, err)
	reducer := NewGroupAggReducer(nil, mustPhysical(functions), -1, schema)
	samples := []int64{1<<53 + 1, 1<<53 + 2}
	partial := percentileResult(nil, samples)
	final, err := reducer.ReduceForFinal(t.Context(), []*PartialAggregationResult{partial})
	require.NoError(t, err)
	fields, err := finalizeAll(t.Context(), mapping, final, testRescan(nil, samples))
	require.NoError(t, err)
	require.Len(t, fields, 3)
	for i, want := range []int64{samples[1], samples[0], samples[0]} {
		require.Equal(t, schemapb.DataType_Timestamptz, fields[i].GetType())
		require.Equal(t, []int64{want}, fields[i].GetScalars().GetTimestamptzData().GetData())
	}

	empty, err := reducer.ReduceForFinal(t.Context(), nil)
	require.NoError(t, err)
	fields, err = finalizeAll(t.Context(), mapping, empty, nil)
	require.NoError(t, err)
	require.Len(t, fields, 3)
	for _, field := range fields {
		require.Equal(t, schemapb.DataType_Timestamptz, field.GetType())
		require.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(field))
	}
}

func TestTimestamptzInterpolationRoundsToMicroseconds(t *testing.T) {
	dataType := schemapb.DataType_Timestamptz
	// The float64 value of 0.15 places the interpolation just below 1.5 microseconds.
	require.Equal(t, int64(1), interpolatePercentile(dataType, 0, 10, 0.15))
	require.Equal(t, int64(1), interpolatePercentile(dataType, 0, 3, 0.25))
	require.Equal(t, int64(-2), interpolatePercentile(dataType, -2, -1, 0.25))
	require.Equal(t, int64(-1), interpolatePercentile(dataType, -2, -1, 0.5))
	require.Equal(t, int64(0), interpolatePercentile(dataType, math.MinInt64, math.MaxInt64, 0.5))
}

func TestPercentilePureGlobalEmptyAndGroupedEmpty(t *testing.T) {
	functions := percentileFunctions(t)
	plans := mustPhysical(functions)
	for _, groups := range [][]int64{nil, {1}} {
		groupNames := []string(nil)
		if len(groups) > 0 {
			groupNames = []string{"category"}
		}
		mapping, err := NewAggregationFieldMap([]string{functions[0].OriginalName(), functions[1].OriginalName()}, groupNames, functions)
		require.NoError(t, err)
		reducer := NewGroupAggReducer(groups, plans, -1, makeTestSchema())
		empty, err := reducer.DecodePartial(nil, 0)
		require.NoError(t, err)
		wire, err := reducer.EncodePartial(empty)
		require.NoError(t, err)
		require.Equal(t, schemapb.DataType_Array, wire.GetFieldsData()[len(wire.GetFieldsData())-1].GetType())
		final, err := reducer.ReduceForFinal(context.Background(), []*PartialAggregationResult{empty})
		require.NoError(t, err)
		fields, err := finalizeAll(context.Background(), mapping, final, nil)
		require.NoError(t, err)
		if len(groups) == 0 {
			require.Len(t, wire.GetFieldsData()[0].GetScalars().GetArrayData().GetData(), 1)
			require.Empty(t, wire.GetFieldsData()[0].GetScalars().GetArrayData().GetData()[0].GetLongData().GetData())
			require.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(fields[0]))
			require.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(fields[1]))
		} else {
			require.Empty(t, fields[0].GetScalars().GetDoubleData().GetData())
		}
	}
}

func TestPercentileMixedAverageProjectionUsesPhysicalSlot(t *testing.T) {
	functions := percentileFunctions(t)
	avg, err := NewAggregate("avg", 2, "avg(value)", schemapb.DataType_Int64)
	require.NoError(t, err)
	functions = append(functions, avg)
	plans := mustPhysical(functions)
	require.Len(t, plans, 3)
	mapping, err := NewAggregationFieldMap([]string{"avg(value)", functions[0].OriginalName(), functions[1].OriginalName()}, nil, functions)
	require.NoError(t, err)
	first := percentileResult(nil, []int64{1, 100})
	first.fieldDatas = append(first.fieldDatas, genEmptyLongFieldData(schemapb.DataType_Int64, []int64{101}), genEmptyLongFieldData(schemapb.DataType_Int64, []int64{2}))
	second := percentileResult(nil, []int64{2, 3})
	second.fieldDatas = append(second.fieldDatas, genEmptyLongFieldData(schemapb.DataType_Int64, []int64{5}), genEmptyLongFieldData(schemapb.DataType_Int64, []int64{2}))
	reducer := NewGroupAggReducer(nil, plans, -1, makeTestSchema())
	final, err := reducer.ReduceForFinal(context.Background(), []*PartialAggregationResult{first, second})
	require.NoError(t, err)
	fields, err := finalizeAll(context.Background(), mapping, final, testRescan(nil, []int64{1, 100, 2, 3}))
	require.NoError(t, err)
	require.Equal(t, []float64{26.5}, fields[0].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []float64{2.5}, fields[1].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []int64{2}, fields[2].GetScalars().GetLongData().GetData())

	empty, err := reducer.DecodePartial(nil, 0)
	require.NoError(t, err)
	emptyFinal, err := reducer.ReduceForFinal(context.Background(), []*PartialAggregationResult{empty})
	require.NoError(t, err)
	emptyFields, err := finalizeAll(context.Background(), mapping, emptyFinal, nil)
	require.NoError(t, err)
	require.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(emptyFields[0]))
	require.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(emptyFields[1]))
	require.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(emptyFields[2]))
}

func TestPercentileSlotIsIndependentOfRepeatedFieldID(t *testing.T) {
	percentiles := percentileFunctions(t)
	sum, err := NewAggregate("sum", 2, "sum(value)", schemapb.DataType_Int64)
	require.NoError(t, err)
	// Interleave the scalar aggregate between two logical percentile projections.
	// The planner emits [percentile, sum], and both percentile
	// outputs must address physical slot 0.
	functions := []LogicalAggregate{percentiles[0], sum, percentiles[1]}
	plans := mustPhysical(functions)
	require.Len(t, plans, 2)
	require.Equal(t, planpb.AggregateOp_percentile, plans[0].GetOp())
	require.Equal(t, planpb.AggregateOp_sum, plans[1].GetOp())

	result := newPartialAggregationResult([]*schemapb.FieldData{
		genEmptyLongFieldData(schemapb.DataType_Int64, []int64{10}),
		percentileArray([]int64{1, 3}),
		genEmptyLongFieldData(schemapb.DataType_Int64, []int64{4}),
	}, 2)
	reducer := NewGroupAggReducer([]int64{2}, plans, -1, makeTestSchema())
	final, err := reducer.ReduceForFinal(context.Background(), []*PartialAggregationResult{result})
	require.NoError(t, err)
	mapping, err := NewAggregationFieldMap(
		[]string{"value", "sum(value)", functions[0].OriginalName(), functions[2].OriginalName()},
		[]string{"value"},
		functions,
	)
	require.NoError(t, err)
	require.Equal(t, []int{0, 0}, mapping.batchFinalizer.(*percentileFinalizer).percentileSlots)
	fields, err := finalizeAll(context.Background(), mapping, final, testRescan(final.fieldDatas[:1], []int64{1, 3}))
	require.NoError(t, err)
	require.Equal(t, []int64{10}, fields[0].GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{4}, fields[1].GetScalars().GetLongData().GetData())
	require.Equal(t, []float64{2}, fields[2].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []int64{1}, fields[3].GetScalars().GetLongData().GetData())
}

func TestPercentileMergeSegmentBounds(t *testing.T) {
	merger := newPercentileMerger()
	// Two segments in one source, plus a third sharing maxima with both.
	sources := percentileSources{
		{4, 1, 2, 2, 2, 5, 2, 3, -3, 2, -1, 2, 2, 1},
		{3, 2, 3, 2, 1, 2, 1, 5, 1},
	}
	b, err := merger.readBounds(sources)
	require.NoError(t, err)
	require.Equal(t, int64(10), b.n)
	require.Equal(t, int64(-3), b.min)
	require.Equal(t, int64(2), b.initialUpper)
	require.Equal(t, []bucketBoundary{{-1, 2, 3}, {2, 7, 8}, {5, 10, 10}}, b.points)

	b, err = merger.readBounds(nil)
	require.NoError(t, err)
	require.Zero(t, b.n)
	require.Empty(t, b.points)
	b, err = merger.readBounds(percentileSources{{1, 9, 1, 9, 1}})
	require.NoError(t, err)
	require.Equal(t, []bucketBoundary{{9, 1, 1}}, b.points)
}

func TestPercentileRejectsTruncatedRecords(t *testing.T) {
	_, err := newPercentileMerger().readBounds(percentileSources{{3, 1, 2, 2, 1}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = newPercentileMerger().readBounds(percentileSources{{1, 1, 1, 1, 0}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = newPercentileMerger().readBounds(percentileSources{{3, 1, 1, 3, 2}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = newPercentileMerger().readBounds(percentileSources{{2, 1, 2, 2, 1, 1, 1}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = newPercentileMerger().readBounds(percentileSources{
		{math.MaxInt64, 1, 1, 1, math.MaxInt64},
		{1, 1, 1, 1, 1},
	})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = mergeCandidateRecords(2, percentileSources{{2, 0, 1, 3, 2}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestPercentileTouchingIntervalsRetainEndpointCounts(t *testing.T) {
	first := rankTarget{lo: 16, hi: 17}
	second := rankTarget{lo: 17, hi: 18}
	target := scanTarget([]rankTarget{first, second})
	require.Equal(t, []int64{16, 17, 18}, target.Edges)
	records := percentileSources{{3, 15, 1, 0, 0, 32, 0, 0, 1, 0}, {3, 1, 0, 0, 0, 0, 0, 0, 0, 0}}
	packed, err := packCandidateRecords(records)
	require.NoError(t, err)
	edges, err := readCandidates(target, percentileSources{packed})
	require.NoError(t, err)
	for _, k := range []int64{18, 49} {
		got, err := candidateAt(target.Edges, edges, k)
		require.NoError(t, err)
		require.EqualValues(t, 17, got)
	}
	require.Empty(t, edges[0].values)
	require.Empty(t, edges[1].values)
}

func TestPercentileCellLimit(t *testing.T) {
	limit := &paramtable.Get().CommonCfg.PercentileMaxCells
	old := limit.GetValue()
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(limit.Key, old)) })
	require.NoError(t, paramtable.Get().Save(limit.Key, "1000000"))

	require.NoError(t, checkPercentileCells(100_000, 10, 0, 0))
	require.NoError(t, checkPercentileCells(100_000, 1, 1, 999))
	require.ErrorIs(t, checkPercentileCells(100_000, 10, 1, 1), merr.ErrServiceQuotaExceeded)
	require.ErrorIs(t, checkPercentileCells(100_000, 1_000, 1, 0), merr.ErrServiceQuotaExceeded)
	require.ErrorIs(t, checkPercentileCells(math.MaxInt, math.MaxInt, 0, 0), merr.ErrServiceQuotaExceeded)

	// Two different functions share one physical scan. Each still consumes
	// a cell per returned group when sorting only by a group key.
	functions := percentileFunctions(t)
	m, err := NewAggregationFieldMap([]string{functions[0].OriginalName(), functions[1].OriginalName()}, []string{"category"}, functions)
	require.NoError(t, err)
	reducer := NewGroupAggReducer([]int64{1}, mustPhysical(functions), -1, makeTestSchema())
	final, err := reducer.ReduceForFinal(t.Context(), []*PartialAggregationResult{
		percentileResult([]string{"a", "b"}, []int64{1}, []int64{2}),
	})
	require.NoError(t, err)
	require.NoError(t, paramtable.Get().Save(limit.Key, "2"))
	_, err = finalizeAll(t.Context(), m, final, nil)
	require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)
	m.maxOutputSize = m.minRowBytes // Both limits count only the returned row.
	page, err := m.FinalizeOrdered(t.Context(), final, []int{0}, 1, 1, nil, mergedOrder)
	require.NoError(t, err)
	require.Equal(t, []float64{2}, page[0].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []int64{2}, page[1].GetScalars().GetLongData().GetData())
}

func TestPercentileReducerGroupLimitAndCancellation(t *testing.T) {
	plans := mustPhysical(percentileFunctions(t))
	reducer := NewGroupAggReducer(nil, plans, -1, makeTestSchema())
	groupReducer := NewGroupAggReducer([]int64{1}, plans, -1, makeTestSchema())

	groupKey := paramtable.Get().CommonCfg.GroupByMaxGroups.Key
	groupOriginal := paramtable.Get().CommonCfg.GroupByMaxGroups.GetValue()
	require.NoError(t, paramtable.Get().Save(groupKey, "1"))
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(groupKey, groupOriginal)) })
	_, err := groupReducer.Merge(context.Background(), []*PartialAggregationResult{percentileResult([]string{"a", "b"}, []int64{1}, []int64{2})})
	require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = reducer.ReduceForFinal(ctx, []*PartialAggregationResult{percentileResult(nil, []int64{1, 2})})
	require.ErrorIs(t, err, context.Canceled)
}

func TestPercentileValidation(t *testing.T) {
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Float, schemapb.DataType_Double} {
		_, err := NewPercentileAggregate("percentile_cont", 2, "p", dataType, 0.5)
		require.NoError(t, err)
	}
	for _, p := range []float64{-1, 2, math.NaN(), math.Inf(1), math.Inf(-1)} {
		_, err := NewPercentileAggregate("percentile_cont", 2, "p", schemapb.DataType_Int64, p)
		require.Error(t, err)
	}
	_, err := NewPercentileAggregate("percentile_disc", 2, "p", schemapb.DataType_VarChar, 0.5)
	require.Error(t, err)
}

func TestBufferPropagatesAggregateUpdateFailure(t *testing.T) {
	r := NewGroupAggReducer(nil, []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 2}}, -1, makeTestSchema())
	layout, err := r.layout()
	require.NoError(t, err)
	layout.core.merges[0].apply = func(stateWriter, BatchView) error {
		return merr.WrapErrDataIntegrityMsg("test merge failure")
	}
	partial, err := r.DecodePartial([]*schemapb.FieldData{genEmptyLongFieldData(schemapb.DataType_Int64, []int64{2})}, 1)
	require.NoError(t, err)
	require.ErrorIs(t, r.NewBuffer().Merge(t.Context(), []*PartialAggregationResult{partial}), merr.ErrDataIntegrity)
}

func TestPercentileDiscreteRankUsesFloat64Product(t *testing.T) {
	samples := make([]int64, 100)
	for i := range samples {
		samples[i] = int64(i + 1)
	}
	bounds, err := newPercentileMerger().readBounds(percentileSources{testSummary(samples, 100)})
	require.NoError(t, err)
	target := bounds.target(&PercentileAggregate{p: 0.07})
	require.Equal(t, int64(8), target.k)
}

func TestPercentileContinuousFractionUsesRoundedPosition(t *testing.T) {
	bounds, err := newPercentileMerger().readBounds(percentileSources{{2400, 100, 1, 2499, 2400}})
	require.NoError(t, err)
	target := bounds.target(&PercentileAggregate{p: 0.01, continuous: true})
	require.Equal(t, int64(24), target.k)
	require.Equal(t, int64(25), target.j)
	require.Equal(t, float64(23.990000000000002)-23, target.fraction)
}

// Buckets of one sample determine every rank, however the rows are split into
// segments. The estimate is exact, and exact percentiles need no rescan.
func TestPercentileOneSamplePerBucket(t *testing.T) {
	for _, sources := range []percentileSources{
		{testSummary([]int64{100, 200, 300, 400}, 4)},
		{testSummary([]int64{100}, 4), testSummary([]int64{200}, 4), testSummary([]int64{300}, 4), testSummary([]int64{400}, 4)},
	} {
		bounds, err := newPercentileMerger().readBounds(sources)
		require.NoError(t, err)
		for _, tc := range []struct {
			percentile PercentileAggregate
			want       int64
		}{
			{PercentileAggregate{p: 0.5, approximate: true}, 200},
			{PercentileAggregate{p: 0.99, approximate: true}, 400},
			{PercentileAggregate{p: 0.5}, 200},
			{PercentileAggregate{p: 0.5, continuous: true}, floatWord(250)},
			{PercentileAggregate{p: 1, continuous: true}, floatWord(400)},
		} {
			rank := bounds.target(&tc.percentile)
			require.True(t, rank.resolved)
			got, err := rank.value(&tc.percentile, bounds.n, nil, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		}
	}
}

func TestPercentileRanksAgainstSortedObservations(t *testing.T) {
	rng := rand.New(rand.NewSource(43))
	for trial := 0; trial < 100; trial++ {
		buckets := 1 + rng.Intn(12)
		var all []int64
		var sources percentileSources
		for segment := 0; segment < 4; segment++ {
			raw := make([]int64, 1+rng.Intn(60))
			for i := range raw {
				raw[i] = int64(rng.Intn(17) - 8)
			}
			all = append(all, raw...)
			slices.Sort(raw)
			sources = append(sources, testSummary(raw, buckets))
		}
		slices.Sort(all)
		bounds, err := newPercentileMerger().readBounds(sources)
		require.NoError(t, err)
		var targets []rankTarget
		for _, p := range []float64{0, 0.1, 0.25, 0.49, 0.5, 0.51, 0.9, 1} {
			for _, continuous := range []bool{false, true} {
				target := bounds.target(&PercentileAggregate{continuous: continuous, p: p})
				targets = append(targets, target)
				if p == 0 {
					require.Equal(t, all[0], target.lo)
					continue
				}
				if p == 1 {
					require.Equal(t, all[len(all)-1], target.lo)
					continue
				}
				require.LessOrEqual(t, target.lo, all[target.k-1])
				require.GreaterOrEqual(t, target.hi, all[target.j-1])
				if target.resolved {
					require.Equal(t, all[target.k-1], target.lo)
					require.Equal(t, all[target.j-1], target.hi)
				}
				// target.lo is the estimate. Its rank is less than N/B below k.
				rank := sort.Search(len(all), func(i int) bool { return all[i] > target.lo })
				require.Less(t, (int(target.k)-rank)*buckets, len(all))
			}
		}
		scan := scanTarget(targets)
		if scan == nil {
			continue
		}
		result, err := testRescan(nil, all)(t.Context(), []*planpb.Aggregate{{Percentile: &planpb.PercentileScan{Targets: []*planpb.PercentileTarget{scan}}}})
		require.NoError(t, err)
		candidateSources := result.stateInputs[0].(percentileColumn)[0]
		edges, err := readCandidates(scan, candidateSources)
		require.NoError(t, err)
		for _, target := range targets {
			if !target.resolved {
				for _, k := range []int64{target.k, target.j} {
					got, err := candidateAt(scan.Edges, edges, k)
					require.NoError(t, err)
					require.Equal(t, all[k-1], got)
				}
			}
		}
	}
}

func TestPercentileGroupedContributionFilters(t *testing.T) {
	schema := makeTestSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 3, Name: "other", DataType: schemapb.DataType_Int64})
	other, err := NewPercentileAggregate("percentile_disc", 3, "p", schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	plans := mustPhysical([]LogicalAggregate{&CountAggregate{fieldID: 2}, percentileFunctions(t)[0], other})
	fields := percentileResult([]string{"a", "b", "c"}, nil, nil, nil).GetFieldDatas()
	fields = []*schemapb.FieldData{fields[0], genEmptyLongFieldData(schemapb.DataType_Int64, []int64{1, 1, 1}), fields[1], percentileArray(nil, nil, nil)}
	scan := &planpb.PercentileScan{Targets: []*planpb.PercentileTarget{{Edges: []int64{1}}}}
	for i := 0; i <= 2; i++ {
		if i > 0 {
			plans[i].Percentile = scan
			fields[i+1].GetScalars().GetArrayData().Data[i-1].GetLongData().Data = []int64{1, 0, 1, 0}
		}
		reducer := NewGroupAggReducer([]int64{1}, plans, -1, schema)
		layout, err := reducer.layout()
		require.NoError(t, err)
		// A summary contributes even when its cell is empty. Once both columns
		// are rescans, retain a group if either column has candidates.
		want := []string{"a", "b", "c"}
		if i == 2 {
			require.Len(t, layout.filters, 2)
			want = want[:2]
		} else {
			require.Empty(t, layout.filters)
		}
		input, err := reducer.DecodePartial(fields, 3)
		require.NoError(t, err)
		merged, err := reducer.Merge(t.Context(), []*PartialAggregationResult{input})
		require.NoError(t, err)
		require.Equal(t, want, merged.GetFieldDatas()[0].GetScalars().GetStringData().GetData())
		if i == 2 {
			retained, err := reducer.ReduceForFinal(t.Context(), []*PartialAggregationResult{input})
			require.NoError(t, err)
			for slot := 1; slot <= 2; slot++ {
				rows := retained.stateInputs[slot].(percentileColumn)
				require.Len(t, rows, 2)
				require.Equal(t, percentileSources{{1, 0, 1, 0}}, rows[slot-1])
				require.Empty(t, rows[2-slot])
			}
		}
	}
}

func TestPercentileRescanEmptyPartials(t *testing.T) {
	plans := mustPhysical(percentileFunctions(t))
	plans[0].Percentile = &planpb.PercentileScan{Targets: []*planpb.PercentileTarget{{Edges: []int64{1, 3}, CollectAfter: []bool{true, false}}}}
	for _, tc := range []struct {
		keys []string
		ids  []int64
		want int
	}{
		{nil, nil, 1}, {[]string{"a"}, []int64{1}, 0},
	} {
		reducer := NewGroupAggReducer(tc.ids, plans, -1, makeTestSchema())
		fields := percentileResult(tc.keys, nil).GetFieldDatas()
		input, err := reducer.DecodePartial(fields, 0)
		require.NoError(t, err)
		merged, err := reducer.Merge(t.Context(), []*PartialAggregationResult{input, input})
		require.NoError(t, err)
		wire, err := reducer.EncodePartial(merged)
		require.NoError(t, err)
		cells := wire.FieldsData[len(tc.ids)].GetScalars().GetArrayData().GetData()
		require.Len(t, cells, tc.want)
		if tc.want == 1 {
			require.Empty(t, cells[0].GetLongData().GetData())
		}
	}
}

// Summaries settle the groups with one row, so only group b needs a key.
func TestPercentileEncodesKeysOnlyForRescans(t *testing.T) {
	functions := percentileFunctions(t)
	m, err := NewAggregationFieldMap([]string{functions[0].OriginalName()}, []string{"category"}, functions)
	require.NoError(t, err)
	reducer := NewGroupAggReducer([]int64{1}, mustPhysical(functions), -1, makeTestSchema())
	long := string(make([]byte, 1<<20))
	final, err := reducer.ReduceForFinal(t.Context(), []*PartialAggregationResult{
		percentileResult([]string{long + "a", "b", long + "c"}, []int64{1}, []int64{2, 3}, []int64{4}),
	})
	require.NoError(t, err)

	var keys []string
	rescan := func(ctx context.Context, scans []*planpb.Aggregate) (*FinalAggregationResult, error) {
		for _, target := range scans[0].GetPercentile().GetTargets() {
			keys = append(keys, string(target.GetGroupKey()))
		}
		return testRescan(percentileResult([]string{"b"}, nil).GetFieldDatas()[:1], []int64{2, 3})(ctx, scans)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fields, err := finalizeAll(t.Context(), m, final, rescan)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	require.Equal(t, []float64{1, 2.5, 4}, fields[0].GetScalars().GetDoubleData().GetData())
	// Segcore builds the same key: a validity byte, then the length and the bytes.
	require.Equal(t, []string{"\x01\x01\x00\x00\x00\x00\x00\x00\x00b"}, keys)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(len(long)), "the long keys must not be encoded")
}

func TestPercentilePageWithEveryGroupScansOnce(t *testing.T) {
	functions := percentileFunctions(t)
	m, err := NewAggregationFieldMap([]string{functions[0].OriginalName(), functions[1].OriginalName()}, []string{"category"}, functions)
	require.NoError(t, err)
	reducer := NewGroupAggReducer([]int64{1}, mustPhysical(functions), -1, makeTestSchema())
	final, err := reducer.ReduceForFinal(t.Context(), []*PartialAggregationResult{percentileResult([]string{"a"}, []int64{1, 2})})
	require.NoError(t, err)
	scans := 0
	rescan := func(ctx context.Context, plans []*planpb.Aggregate) (*FinalAggregationResult, error) {
		scans++
		return testRescan(percentileResult([]string{"a"}, nil).GetFieldDatas()[:1], []int64{1, 2})(ctx, plans)
	}
	// Both percentiles need candidates, but only the first one is a sort key.
	fields, err := m.FinalizeOrdered(t.Context(), final, []int{1}, 1, 0, rescan, mergedOrder)
	require.NoError(t, err)
	require.Equal(t, 1, scans)
	require.Equal(t, []float64{1.5}, fields[0].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []int64{1}, fields[1].GetScalars().GetLongData().GetData())
}

func TestPercentileRepeatedExpressionSharesBatchOutput(t *testing.T) {
	ops := percentileFunctions(t)
	ops = append(ops, ops[0])
	m, err := NewAggregationFieldMap([]string{ops[0].OriginalName(), ops[1].OriginalName(), ops[0].OriginalName()}, nil, ops)
	require.NoError(t, err)
	require.Equal(t, 2, m.batchWidth)
	r := NewGroupAggReducer(nil, mustPhysical(ops), -1, makeTestSchema())
	final, err := r.ReduceForFinal(t.Context(), []*PartialAggregationResult{percentileResult(nil, []int64{1, 2})})
	require.NoError(t, err)
	fields, err := finalizeAll(t.Context(), m, final, testRescan(nil, []int64{1, 2}))
	require.NoError(t, err)
	require.Len(t, fields, 3)
	require.Same(t, fields[0].GetScalars().GetDoubleData(), fields[2].GetScalars().GetDoubleData())
	require.Equal(t, []float64{1.5}, fields[0].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []int64{1}, fields[1].GetScalars().GetLongData().GetData())
}

func TestPercentilePayloadValidatedOnceAtDecode(t *testing.T) {
	r := NewGroupAggReducer(nil, mustPhysical(percentileFunctions(t)), -1, makeTestSchema())
	layout, err := r.layout()
	require.NoError(t, err)
	plan := &layout.core.plans[0]
	validate := plan.operator.validate
	calls := 0
	plan.operator.validate = func(cols []*schemapb.FieldData) error { calls++; return validate(cols) }
	cols := []*schemapb.FieldData{percentileArray([]int64{1, 2})}
	partial, err := r.DecodePartial(cols, 2)
	require.NoError(t, err)
	_, err = r.Merge(t.Context(), []*PartialAggregationResult{partial, partial})
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	bad := percentileArray(nil)
	bad.GetScalars().GetArrayData().Data[0] = nil
	_, err = r.DecodePartial([]*schemapb.FieldData{bad}, 0)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	wrongLayout := newPartialAggregationResult([]*schemapb.FieldData{genEmptyLongFieldData(schemapb.DataType_Int64, []int64{1})}, 1)
	require.ErrorContains(t, r.NewBuffer().Merge(t.Context(), []*PartialAggregationResult{wrongLayout}), "expected Array")
}

func TestPercentileSelectionBorrowsOnlySelectedCells(t *testing.T) {
	r := NewGroupAggReducer([]int64{1}, mustPhysical(percentileFunctions(t)), -1, makeTestSchema())
	part := percentileResult([]string{"a", "b", "c"}, []int64{10}, []int64{20}, []int64{30})
	result, err := r.ReduceForFinal(t.Context(), []*PartialAggregationResult{part})
	require.NoError(t, err)
	selected, err := result.SelectRows([]int{2, 0})
	require.NoError(t, err)
	require.Equal(t, []string{"c", "a"}, selected.fieldDatas[0].GetScalars().GetStringData().GetData())
	require.Len(t, selected.stateInputs[0], 2)
	for i, row := range []int{2, 0} {
		sources := selected.stateInputs[0].(percentileColumn)[i]
		require.Same(t, &result.stateInputs[0].(percentileColumn)[row][0][0], &sources[0][0])
		require.Equal(t, percentileSources{testSummary([]int64{10 * int64(row+1)}, 1)}, sources)
	}
}

// Decode the operator's wire representation for the interpolation cases.
func interpolatePercentile(t schemapb.DataType, lo, hi int64, fraction float64) any {
	word := interpolateWord(t, lo, hi, fraction)
	if t == schemapb.DataType_Timestamptz {
		return word
	}
	return wordFloat(word)
}

func TestPercentileWriterPreservesOutputTypes(t *testing.T) {
	for _, tc := range []struct {
		typ  schemapb.DataType
		word int64
		want any
	}{
		{schemapb.DataType_Int8, -17, int32(-17)},
		{schemapb.DataType_Int16, -321, int32(-321)},
		{schemapb.DataType_Int32, -100000, int32(-100000)},
		{schemapb.DataType_Int64, math.MaxInt64, int64(math.MaxInt64)},
		{schemapb.DataType_Timestamptz, 1<<54 + 1, int64(1<<54 + 1)},
		{schemapb.DataType_Float, floatWord(-1.5), float32(-1.5)},
		{schemapb.DataType_Double, floatWord(-2.25), -2.25},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			fd, err := genEmptyFieldDataByType(tc.typ)
			require.NoError(t, err)
			write := percentileWriter(fd, 2)
			write(1, tc.word)
			a, err := NewFieldAccessor(tc.typ)
			require.NoError(t, err)
			a.SetVals(fd)
			require.Equal(t, 2, a.RowCount())
			require.Equal(t, tc.want, a.ValAt(1))
		})
	}
}

func TestPercentileBorrowSingleSummary(t *testing.T) {
	words := []int64{1, 2, 3}
	state := percentileState{rows: percentileColumn{{words[:2]}, {words[:2], words[2:]}}}
	out, err := state.partial()
	require.NoError(t, err)
	cells := out.GetScalars().GetArrayData().GetData()
	single := cells[0].GetLongData().Data
	require.Same(t, &words[0], &single[0])
	require.Equal(t, 2, cap(single))
	require.Equal(t, words, cells[1].GetLongData().Data)
	require.NotSame(t, &words[0], &cells[1].GetLongData().Data[0])
}
