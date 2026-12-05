package agg

import (
	"context"
	"math"
	"math/rand"
	"slices"
	"testing"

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
		rows[index] = &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: testSummary(samples)}}}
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

// One bucket per observation makes the expected summary independent of the implementation.
func testSummary(samples []int64) []int64 {
	if len(samples) == 0 {
		return nil
	}
	words := []int64{int64(len(samples)), samples[0], int64(len(samples))}
	for _, v := range samples {
		words = append(words, v, 1)
	}
	return words
}

func testRescan(fields []*schemapb.FieldData, samples []int64) PercentileRescan {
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
		return &FinalAggregationResult{fieldDatas: fields, stateInputs: map[int][]percentileSources{0: {{words}}}}, nil
	}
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

func percentileFunctions(t *testing.T) []AggregateBase {
	cont, err := NewPercentileAggregate("percentile_cont", 2, "percentile_cont(value, 0.5)", schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	disc, err := NewPercentileAggregate("percentile_disc", 2, "percentile_disc(value, 0.5)", schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	return []AggregateBase{cont, disc}
}

func TestPercentileSharedPhysicalArrayAndHierarchicalMerge(t *testing.T) {
	functions := percentileFunctions(t)
	plans := AggregatesToPB(functions)
	require.Len(t, plans, 1)
	first := percentileResult([]string{"a"}, []int64{1})
	second := percentileResult([]string{"a"}, []int64{2, 3, 100})
	empty := percentileResult([]string{"a"}, nil)
	reducer := NewGroupAggReducer([]int64{1}, plans, 1, makeTestSchema())
	merged, err := reducer.Merge(context.Background(), []*PartialAggregationResult{first, empty, second})
	require.NoError(t, err)
	require.Equal(t, append(testSummary([]int64{1}), testSummary([]int64{2, 3, 100})...), merged.fieldDatas[1].GetScalars().GetArrayData().GetData()[0].GetLongData().GetData())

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
	segcoreWire := &segcorepb.RetrieveResults{FieldsData: decoded.GetFieldsData(), AllRetrieveCount: decoded.GetAllRetrieveCount()}
	blob, err = proto.Marshal(segcoreWire)
	require.NoError(t, err)
	decodedSegcore := &segcorepb.RetrieveResults{}
	require.NoError(t, proto.Unmarshal(blob, decodedSegcore))
	require.Equal(t, schemapb.DataType_Int64, decodedSegcore.GetFieldsData()[1].GetScalars().GetArrayData().GetElementType())
	partial, err := reducer.DecodePartial(decodedSegcore.GetFieldsData(), decodedSegcore.GetAllRetrieveCount())
	require.NoError(t, err)
	roundTrip = []*PartialAggregationResult{partial}

	outputMap, err := NewAggregationFieldMap(
		[]string{"percentile_cont(value, 0.5)", "percentile_disc(value, 0.5)"},
		[]string{"category"},
		functions,
	)
	require.NoError(t, err)
	final, err := reducer.ReduceForFinal(context.Background(), roundTrip)
	require.NoError(t, err)
	fields, err := outputMap.FinalizePercentiles(context.Background(), final, 1, testRescan(final.fieldDatas[:1], []int64{1, 2, 3, 100}))
	require.NoError(t, err)
	fields, err = outputMap.Finalize(fields)
	require.NoError(t, err)
	require.Equal(t, []float64{2.5}, fields[0].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []int64{2}, fields[1].GetScalars().GetLongData().GetData())
}

func TestPercentileFloatingWordOrder(t *testing.T) {
	numbers := []float64{-math.MaxFloat64, -1.5, 0, 2.5, math.MaxFloat64}
	for i, n := range numbers {
		require.Equal(t, n, wordFloat(floatWord(n)))
		if i > 0 {
			require.Less(t, floatWord(numbers[i-1]), floatWord(n))
		}
	}
}

func TestPercentileContinuousInterpolationKeepsInt64Endpoints(t *testing.T) {
	require.Equal(t, math.FMA(.25, 30, 10), interpolateInt64(10, 40, .25))
	require.Equal(t, -.5, interpolateInt64(math.MinInt64, math.MaxInt64, .5))
	require.Equal(t, float64(1<<53+2), interpolateInt64(1<<53+1, 1<<53+2, .5))

	percentile := &PercentileAggregate{continuous: true, inputType: schemapb.DataType_Int64}
	value, err := (rankTarget{k: 1, j: 2, fraction: .5}).value(
		percentile,
		2,
		&planpb.PercentileTarget{Edges: []int64{math.MinInt64, math.MaxInt64}},
		[]candidateEdge{{equal: 1}, {below: 1, equal: 1}},
	)
	require.NoError(t, err)
	require.Equal(t, -.5, value.val)
}

func TestPercentilePureGlobalEmptyAndGroupedEmpty(t *testing.T) {
	functions := percentileFunctions(t)
	plans := AggregatesToPB(functions)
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
		fields, err := mapping.FinalizePercentiles(context.Background(), final, len(groups), nil)
		require.NoError(t, err)
		fields, err = mapping.Finalize(fields)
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
	functions = append(functions, avg...)
	plans := AggregatesToPB(functions)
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
	fields, err := mapping.FinalizePercentiles(context.Background(), final, 0, testRescan(nil, []int64{1, 100, 2, 3}))
	require.NoError(t, err)
	fields, err = mapping.Finalize(fields)
	require.NoError(t, err)
	require.Equal(t, []float64{26.5}, fields[0].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []float64{2.5}, fields[1].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []int64{2}, fields[2].GetScalars().GetLongData().GetData())

	empty, err := reducer.DecodePartial(nil, 0)
	require.NoError(t, err)
	emptyFinal, err := reducer.ReduceForFinal(context.Background(), []*PartialAggregationResult{empty})
	require.NoError(t, err)
	emptyFields, err := mapping.FinalizePercentiles(context.Background(), emptyFinal, 0, nil)
	require.NoError(t, err)
	emptyFields, err = mapping.Finalize(emptyFields)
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
	// AggregatesToPB still emits [exact_percentile, sum], and both percentile
	// outputs must address physical slot 0.
	functions := []AggregateBase{percentiles[0], sum[0], percentiles[1]}
	plans := AggregatesToPB(functions)
	require.Len(t, plans, 2)
	require.Equal(t, planpb.AggregateOp_exact_percentile, plans[0].GetOp())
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
	require.Equal(t, []int{0, 0}, mapping.percentileSlots)
	fields, err := mapping.FinalizePercentiles(context.Background(), final, 1, testRescan(final.fieldDatas[:1], []int64{1, 3}))
	require.NoError(t, err)
	fields, err = mapping.Finalize(fields)
	require.NoError(t, err)
	require.Equal(t, []int64{10}, fields[0].GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{4}, fields[1].GetScalars().GetLongData().GetData())
	require.Equal(t, []float64{2}, fields[2].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []int64{1}, fields[3].GetScalars().GetLongData().GetData())
}

func TestPercentileRejectsTruncatedRecords(t *testing.T) {
	_, err := readBounds(percentileSources{{3, 1, 2, 2, 1}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = readBounds(percentileSources{{1, 1, 1, 1, 0}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = readBounds(percentileSources{{3, 1, 1, 3, 2}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = readBounds(percentileSources{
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
	target := scanTarget("", []rankTarget{first, second})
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

func TestPercentileExistingOutputLimitAndCancellation(t *testing.T) {
	plans := AggregatesToPB(percentileFunctions(t))
	reducer := NewGroupAggReducer(nil, plans, -1, makeTestSchema())
	key := paramtable.Get().QuotaConfig.MaxOutputSize.Key
	original := paramtable.Get().QuotaConfig.MaxOutputSize.GetValue()
	require.NoError(t, paramtable.Get().Save(key, "1"))
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(key, original)) })
	_, err := reducer.Merge(context.Background(), []*PartialAggregationResult{percentileResult(nil, []int64{1, 2})})
	require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)
	// Grouped output is checked after the QN/Delegator query pipeline.
	groupReducer := NewGroupAggReducer([]int64{1}, plans, -1, makeTestSchema())
	_, err = groupReducer.Merge(context.Background(), []*PartialAggregationResult{percentileResult([]string{"a"}, []int64{1, 2})})
	require.NoError(t, err)

	groupKey := paramtable.Get().CommonCfg.GroupByMaxGroups.Key
	groupOriginal := paramtable.Get().CommonCfg.GroupByMaxGroups.GetValue()
	require.NoError(t, paramtable.Get().Save(groupKey, "1"))
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(groupKey, groupOriginal)) })
	_, err = groupReducer.Merge(context.Background(), []*PartialAggregationResult{percentileResult([]string{"a", "b"}, []int64{1}, []int64{2})})
	require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = reducer.ReduceForFinal(ctx, []*PartialAggregationResult{percentileResult(nil, []int64{1, 2})})
	require.ErrorIs(t, err, context.Canceled)
}

func TestPercentileValidation(t *testing.T) {
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Float, schemapb.DataType_Double} {
		_, err := NewPercentileAggregate("percentile_cont", 2, "p", dataType, .5)
		require.NoError(t, err)
	}
	for _, p := range []float64{-1, 2, math.NaN(), math.Inf(1)} {
		_, err := NewPercentileAggregate("percentile_cont", 2, "p", schemapb.DataType_Int64, p)
		require.Error(t, err)
	}
	_, err := NewPercentileAggregate("percentile_disc", 2, "p", schemapb.DataType_VarChar, .5)
	require.Error(t, err)
}

type failingPercentileUpdate struct{ AggregateBase }

func (failingPercentileUpdate) Update(*FieldValue, *FieldValue) error {
	return merr.WrapErrDataIntegrityMsg("test update failure")
}

func TestBucketPropagatesAggregateUpdateFailure(t *testing.T) {
	bucket := NewBucket()
	bucket.AddRow(NewRow([]*FieldValue{NewFieldValue(int64(1))}))
	err := bucket.Accumulate(NewRow([]*FieldValue{NewFieldValue(int64(2))}), 0, 0, []AggregateBase{failingPercentileUpdate{}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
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
			k := min(len(raw), buckets)
			words := []int64{int64(len(raw)), raw[0], int64(k)}
			last := 0
			for j := 1; j <= k; j++ {
				end := (j*len(raw) + k - 1) / k
				words = append(words, raw[end-1], int64(end-last))
				last = end
			}
			sources = append(sources, words)
		}
		slices.Sort(all)
		bounds, err := readBounds(sources)
		require.NoError(t, err)
		var targets []rankTarget
		for _, p := range []float64{0, .1, .25, .49, .5, .51, .9, 1} {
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
			}
		}
		scan := scanTarget("", targets)
		if scan == nil {
			continue
		}
		result, err := testRescan(nil, all)(t.Context(), []*planpb.Aggregate{{Percentile: &planpb.PercentileScan{Targets: []*planpb.PercentileTarget{scan}}}})
		require.NoError(t, err)
		edges, err := readCandidates(scan, result.stateInputs[0][0])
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
