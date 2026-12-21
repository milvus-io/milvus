package agg

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func sharedMetrics() []LogicalAggregate {
	return []LogicalAggregate{
		&SumAggregate{fieldID: 2, originalName: "sum"},
		&CountAggregate{fieldID: 2, originalName: "count"},
		NewAvgAggregate(2, "avg"),
		newVarianceAggregate(kVarPop, 2, "var"),
		newVarianceAggregate(kStddevSamp, 2, "std"),
	}
}

func TestSharedPlanRawAndDistributed(t *testing.T) {
	p, err := CompileAggregationPlan(sharedMetrics())
	require.NoError(t, err)
	require.Len(t, p.Physical, 4)
	for i, op := range []planpb.AggregateOp{planpb.AggregateOp_sum, planpb.AggregateOp_mean, planpb.AggregateOp_count, planpb.AggregateOp_m2} {
		require.Equal(t, op, p.Physical[i].Op)
	}
	for i, refs := range [][]uint32{{0}, {2}, {0, 2}, {1, 2, 3}, {1, 2, 3}} {
		require.Equal(t, refs, p.executor.outputs[i].columns)
	}
	require.Len(t, p.executor.merges, 3)
	require.Nil(t, p.Physical[3].MergeRule)
	require.Equal(t, []uint32{1, 3}, p.Physical[1].MergeRule.WriteRefs)

	c, err := NewCore(sharedMetrics())
	require.NoError(t, err)
	e := testExecutor(t, c, true)
	raw := genEmptyLongFieldData(schemapb.DataType_Int64, []int64{10, 0, 20, 50})
	raw.ValidData = []bool{true, false, true, true}
	input := BatchView{columns: []*schemapb.FieldData{raw}, rows: []int{0, 1, 2}, groups: []int{0, 0, 0}}
	require.NoError(t, e.update(input))
	cols := append([]*schemapb.FieldData{genEmptyLongFieldData(schemapb.DataType_Int64, []int64{70})}, varianceCols(nil, []float64{35}, []int64{2}, []float64{50})...)
	require.NoError(t, e.merge(BatchView{columns: cols, rows: []int{0}, groups: []int{0}}, 1, 1))
	input.rows, input.groups = []int{3}, []int{0}
	require.NoError(t, e.update(input))
	got := testOutputs(t, e)
	want := []any{int64(150), int64(5), 30.0, 200.0, math.Sqrt(250)}
	require.Equal(t, want, got)

	expr, err := proto.Marshal(&planpb.QueryPlanNode{Aggregates: p.Physical})
	require.NoError(t, err)
	wire, err := proto.Marshal(&internalpb.RetrieveRequest{Aggregates: p.Physical, SerializedExprPlan: expr})
	require.NoError(t, err)
	var req internalpb.RetrieveRequest
	require.NoError(t, proto.Unmarshal(wire, &req))
	var query planpb.QueryPlanNode
	require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &query))
	for i, a := range p.Physical {
		require.True(t, proto.Equal(a, req.Aggregates[i]))
		require.True(t, proto.Equal(a, query.Aggregates[i]))
	}
	mapping, err := p.FieldMap([]string{"sum", "count", "avg", "var", "std", "avg"}, nil)
	require.NoError(t, err)
	// Independently constructed segment responses for [10,20,30] and [40,50].
	shard := func(sum, n int64, mean, m2 float64) []*schemapb.FieldData {
		return append([]*schemapb.FieldData{genEmptyLongFieldData(schemapb.DataType_Int64, []int64{sum})}, varianceCols(nil, []float64{mean}, []int64{n}, []float64{m2})...)
	}
	for _, legacy := range []bool{false, true} {
		cols := req.Aggregates
		if legacy {
			cols = make([]*planpb.Aggregate, len(p.Physical))
			for i, a := range p.Physical {
				cols[i] = &planpb.Aggregate{Op: a.Op, FieldId: a.FieldId}
			}
		}
		worker := NewGroupAggReducer(nil, cols, -1, makeTestSchema())
		out, err := reduceVariance(worker, [][]*schemapb.FieldData{shard(60, 3, 20, 200), shard(90, 2, 45, 50)})
		require.NoError(t, err)
		require.Len(t, out, 4)
		require.Equal(t, []int64{5}, out[2].GetScalars().GetLongData().Data)
		result, err := mapping.Finalize(out)
		require.NoError(t, err)
		for i, v := range append(want, 30.0) {
			accessor, err := NewFieldAccessor(result[i].Type)
			require.NoError(t, err)
			accessor.SetVals(result[i])
			require.Equal(t, v, accessor.ValAt(0))
		}
	}
}

func TestExplicitNonContiguousMerge(t *testing.T) {
	// COUNT is first on the wire. Its writer must run after VARIANCE.
	cols := []*planpb.Aggregate{
		{Op: planpb.AggregateOp_count, FieldId: 2, MergeRule: independentMerge(planpb.AggregateMergeRule_ADD, 0)},
		{Op: planpb.AggregateOp_m2, FieldId: 2},
		{Op: planpb.AggregateOp_sum, FieldId: 2, MergeRule: independentMerge(planpb.AggregateMergeRule_ADD, 2)},
		{Op: planpb.AggregateOp_mean, FieldId: 2, MergeRule: &planpb.AggregateMergeRule{
			Function: planpb.AggregateMergeRule_VARIANCE, ReadRefs: []uint32{3, 0, 1}, WriteRefs: []uint32{3, 1},
		}},
	}
	part := func(sum, n int64, mean, m2 float64) []*schemapb.FieldData {
		v := varianceCols(nil, []float64{mean}, []int64{n}, []float64{m2})
		return []*schemapb.FieldData{v[1], v[2], genEmptyLongFieldData(schemapb.DataType_Int64, []int64{sum}), v[0]}
	}
	merged, err := reduceVariance(NewGroupAggReducer(nil, cols, -1, makeTestSchema()), [][]*schemapb.FieldData{part(60, 3, 20, 200), part(90, 2, 45, 50)})
	require.NoError(t, err)
	require.Equal(t, []int64{5}, merged[0].GetScalars().GetLongData().Data)
	require.Equal(t, []float64{1000}, merged[1].GetScalars().GetDoubleData().Data)
	require.Equal(t, []int64{150}, merged[2].GetScalars().GetLongData().Data)
	require.Equal(t, []float64{30}, merged[3].GetScalars().GetDoubleData().Data)
}

func TestRejectInvalidExplicitPlans(t *testing.T) {
	for name, mutate := range map[string]func([]*planpb.Aggregate){
		"missing writer":   func(p []*planpb.Aggregate) { p[2].MergeRule = nil },
		"duplicate writer": func(p []*planpb.Aggregate) { p[3].MergeRule = independentMerge(planpb.AggregateMergeRule_ADD, 3) },
		"repeated output":  func(p []*planpb.Aggregate) { p[1].MergeRule.WriteRefs[1] = 1 },
		"read bounds":      func(p []*planpb.Aggregate) { p[1].MergeRule.ReadRefs[1] = 99 },
		"write bounds":     func(p []*planpb.Aggregate) { p[1].MergeRule.WriteRefs[1] = 99 },
		"different field":  func(p []*planpb.Aggregate) { p[2].FieldId = 3 },
		"wrong function":   func(p []*planpb.Aggregate) { p[0].MergeRule.Function = planpb.AggregateMergeRule_MINIMUM },
		"unknown function": func(p []*planpb.Aggregate) { p[0].MergeRule.Function = 999 },
		"wrong order":      func(p []*planpb.Aggregate) { p[1].MergeRule.ReadRefs = []uint32{1, 3, 2} },
		"misplaced":        func(p []*planpb.Aggregate) { p[3].MergeRule, p[1].MergeRule = p[1].MergeRule, nil },
	} {
		t.Run(name, func(t *testing.T) {
			p := mustPhysical(sharedMetrics())
			mutate(p)
			_, err := bindPhysicalAggregates(p)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		})
	}
}

func TestPhysicalIdentityAndAliases(t *testing.T) {
	ops := append(sharedMetrics(), &CountAggregate{fieldID: 0, originalName: "all"}, NewAvgAggregate(3, "other"), NewAvgAggregate(2, "repeat"))
	p, err := CompileAggregationPlan(ops)
	require.NoError(t, err)
	require.Len(t, p.Physical, 7)
	require.Equal(t, []uint32{4}, p.executor.outputs[5].columns)
	require.Equal(t, []uint32{5, 6}, p.executor.outputs[6].columns)
	require.Equal(t, p.executor.outputs[2].columns, p.executor.outputs[7].columns)
	v := BatchView{columns: []*schemapb.FieldData{{FieldId: 1}, {FieldId: 2}, {FieldId: 3}}}
	refs := []uint32{2, 0}
	require.Zero(t, testing.AllocsPerRun(1000, func() { projectedViewSink = v.project(refs) }))
	require.Same(t, v.columns[2], projectedViewSink.column(0))
	require.Same(t, v.columns[0], projectedViewSink.column(1))
}

var projectedViewSink BatchView

type testRuleDeclaration struct {
	LogicalAggregate
	rules []*planpb.AggregateMergeRule
}

func (op testRuleDeclaration) MergeRules() []*planpb.AggregateMergeRule { return op.rules }

func TestRejectInvalidLocalMergeDeclarations(t *testing.T) {
	sum := &SumAggregate{fieldID: 2}
	for name, rules := range map[string][]*planpb.AggregateMergeRule{
		"missing":       nil,
		"duplicate":     {independentMerge(planpb.AggregateMergeRule_ADD, 0), independentMerge(planpb.AggregateMergeRule_ADD, 0)},
		"invalid read":  {{Function: planpb.AggregateMergeRule_ADD, ReadRefs: []uint32{2}, WriteRefs: []uint32{0}}},
		"invalid write": {independentMerge(planpb.AggregateMergeRule_ADD, 2)},
		"conflict":      {independentMerge(planpb.AggregateMergeRule_ADD, 0), independentMerge(planpb.AggregateMergeRule_MAXIMUM, 0)},
	} {
		t.Run(name, func(t *testing.T) {
			// A previous SUM must not mask a broken local declaration.
			bad := testRuleDeclaration{sum, rules}
			for _, ops := range [][]LogicalAggregate{{bad}, {sum, bad}} {
				_, err := CompileAggregationPlan(ops)
				require.ErrorIs(t, err, merr.ErrServiceInternal)
			}
		})
	}
}

func TestShareChecksEveryWriterBeforeBinding(t *testing.T) {
	rules := varianceMergeRules(0)
	writers := []*planpb.AggregateMergeRule{rules[1], rules[0], rules[1]}
	// Exercise writer conflicts independently of the legacy layout constraint.
	require.True(t, canShareStates(rules, []uint32{0, 1, 2}, writers, nil))
	require.False(t, canShareStates(rules, []uint32{0, 1, 3}, writers, nil))
	require.False(t, canShareStates(rules, []uint32{3, 1, 2}, writers, nil))
	require.False(t, canShareStates(rules, []uint32{0, 3, 2}, writers, nil))
}

// Vary descriptor identity without changing the existing variance codec.
type typedVariance struct {
	*VarianceAggregate
	typed []int
}

func (v typedVariance) PhysicalAggregates() []*planpb.Aggregate {
	cols := v.VarianceAggregate.PhysicalAggregates()
	for _, i := range v.typed {
		cols[i].InputType = schemapb.DataType_Int64
	}
	return cols
}

func TestShareOnlyCompatibleAggregateStates(t *testing.T) {
	for name, typed := range map[string][]int{
		"shared mean writer":       {2},
		"shared m2 writer":         {0},
		"shared legacy count only": {0, 2},
	} {
		t.Run(name, func(t *testing.T) {
			a := newVarianceAggregate(kVarPop, 2, "var")
			b := typedVariance{newVarianceAggregate(kStddevPop, 2, "std"), typed}
			for _, pair := range [][]LogicalAggregate{{a, b}, {b, a}} {
				sum := &SumAggregate{fieldID: 2, originalName: "sum"}
				avg := NewAvgAggregate(2, "avg")
				p, err := CompileAggregationPlan([]LogicalAggregate{sum, pair[0], pair[1], avg, pair[0]})
				require.NoError(t, err)
				require.Len(t, p.Physical, 7)
				require.Len(t, p.executor.merges, 5)
				// Later operators must still see the first COUNT and variance triple.
				for i, refs := range [][]uint32{{0}, {1, 2, 3}, {4, 5, 6}, {0, 2}, {1, 2, 3}} {
					require.Equal(t, refs, p.executor.outputs[i].columns)
				}
			}
		})
	}
}

func TestPrivateAggregateStatesRawAndDistributed(t *testing.T) {
	a := newVarianceAggregate(kVarPop, 2, "var")
	b := typedVariance{newVarianceAggregate(kStddevPop, 2, "std"), []int{0}}
	p, err := CompileAggregationPlan([]LogicalAggregate{a, b})
	require.NoError(t, err)
	c, err := NewCore([]LogicalAggregate{a, b})
	require.NoError(t, err)
	e := testExecutor(t, c, true)
	require.NoError(t, e.update(BatchView{columns: []*schemapb.FieldData{genEmptyLongFieldData(schemapb.DataType_Int64, []int64{10, 20, 30, 40, 50})}, groups: make([]int, 5)}))
	got := testOutputs(t, e)
	require.Equal(t, []any{200.0, math.Sqrt(200)}, got)

	mapping, err := p.FieldMap([]string{"std", "var"}, nil)
	require.NoError(t, err)
	shard := func(values ...float64) []*schemapb.FieldData {
		cols := func() []*schemapb.FieldData { return varianceResult(nil, [][]float64{values}) }
		return append(cols(), cols()...)
	}
	for _, legacy := range []bool{false, true} {
		cols := proto.Clone(&planpb.QueryPlanNode{Aggregates: p.Physical}).(*planpb.QueryPlanNode).Aggregates
		if legacy {
			for _, col := range cols {
				col.MergeRule = nil
			}
		}
		worker := NewGroupAggReducer(nil, cols, -1, makeTestSchema())
		first, err := reduceVariance(worker, [][]*schemapb.FieldData{shard(10, 20), shard(30)})
		require.NoError(t, err)
		merged, err := reduceVariance(worker, [][]*schemapb.FieldData{first, shard(40, 50)})
		require.NoError(t, err)
		for _, ref := range []int{1, 4} {
			require.Equal(t, []int64{5}, merged[ref].GetScalars().GetLongData().Data)
		}
		out, err := mapping.Finalize(merged)
		require.NoError(t, err)
		require.Equal(t, []float64{math.Sqrt(200)}, out[0].GetScalars().GetDoubleData().Data)
		require.Equal(t, []float64{200}, out[1].GetScalars().GetDoubleData().Data)
	}
}

func BenchmarkCompileSharedAggregates(b *testing.B) {
	ops := sharedMetrics()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := CompileAggregationPlan(ops); err != nil {
			b.Fatal(err)
		}
	}
}

func TestLegacySeparateCountsWithExplicitPlanReader(t *testing.T) {
	// A pre-rule proxy emits two independent counts for AVG and variance.
	cols := []*planpb.Aggregate{
		{Op: planpb.AggregateOp_sum, FieldId: 2},
		{Op: planpb.AggregateOp_count, FieldId: 2},
		{Op: planpb.AggregateOp_mean, FieldId: 2},
		{Op: planpb.AggregateOp_count, FieldId: 2},
		{Op: planpb.AggregateOp_m2, FieldId: 2},
	}
	shard := func(sum, count int64, mean, m2 float64) []*schemapb.FieldData {
		return append([]*schemapb.FieldData{
			genEmptyLongFieldData(schemapb.DataType_Int64, []int64{sum}),
			genEmptyLongFieldData(schemapb.DataType_Int64, []int64{count}),
		}, varianceCols(nil, []float64{mean}, []int64{count}, []float64{m2})...)
	}
	fields, err := reduceVariance(NewGroupAggReducer(nil, cols, -1, makeTestSchema()), [][]*schemapb.FieldData{shard(60, 3, 20, 200), shard(90, 2, 45, 50)})
	require.NoError(t, err)
	require.Len(t, fields, 5)
	for _, i := range []int{1, 3} {
		require.Equal(t, []int64{5}, fields[i].GetScalars().GetLongData().Data)
	}
	require.Equal(t, []float64{1000}, fields[4].GetScalars().GetDoubleData().Data)
}

func BenchmarkProjectedMergeInputs(b *testing.B) {
	view := BatchView{columns: make([]*schemapb.FieldData, 4)}
	refs := []uint32{3, 0, 2}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		projectedViewSink = view.project(refs)
	}
}

func BenchmarkSharedAggregateMerge(b *testing.B) {
	c, err := NewCore(sharedMetrics())
	if err != nil {
		b.Fatal(err)
	}
	e := testExecutor(b, c, false)
	partial := BatchView{columns: append([]*schemapb.FieldData{genEmptyLongFieldData(schemapb.DataType_Int64, []int64{60})}, varianceCols(nil, []float64{20}, []int64{3}, []float64{200})...), rows: []int{0}, groups: []int{0}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := e.merge(partial, 1, 1); err != nil {
			b.Fatal(err)
		}
	}
}

func TestBatchAndSharedScalarResultsKeepLogicalPositions(t *testing.T) {
	ps := percentileFunctions(t)
	scalar := sharedMetrics()
	private := typedVariance{newVarianceAggregate(kVarSamp, 2, "sample"), []int{2}}
	ops := []LogicalAggregate{scalar[0], ps[0], scalar[1], scalar[2], ps[1], scalar[3], private, scalar[4]}
	p, err := CompileAggregationPlan(ops)
	require.NoError(t, err)
	require.Len(t, p.Physical, 8)
	require.Equal(t, planpb.AggregateOp_percentile, p.Physical[1].Op)
	mapping, err := p.FieldMap([]string{"std", ps[1].OriginalName(), "avg", "count", ps[0].OriginalName(), "sum", "var", "sample"}, nil)
	require.NoError(t, err)
	reducer := NewGroupAggReducer(nil, p.Physical, -1, makeTestSchema())
	shard := func(x, y int64) *PartialAggregationResult {
		fields := []*schemapb.FieldData{
			genEmptyLongFieldData(schemapb.DataType_Int64, []int64{x + y}), percentileArray([]int64{x, y}),
		}
		for range 2 {
			fields = append(fields, varianceResult(nil, [][]float64{{float64(x), float64(y)}})...)
		}
		partial, err := reducer.DecodePartial(fields, 2)
		require.NoError(t, err)
		return partial
	}
	result, err := reducer.ReduceForFinal(t.Context(), []*PartialAggregationResult{shard(1, 4), shard(2, 3)})
	require.NoError(t, err)
	columns, err := mapping.FinalizeBatch(t.Context(), result, testRescan(nil, []int64{1, 2, 3, 4}))
	require.NoError(t, err)
	fields, err := mapping.Finalize(columns)
	require.NoError(t, err)
	require.Len(t, fields, 8)
	for i, want := range []any{math.Sqrt(5.0 / 3), int64(2), 2.5, int64(4), 2.5, int64(10), 1.25, 5.0 / 3} {
		accessor, err := NewFieldAccessor(fields[i].Type)
		require.NoError(t, err)
		accessor.SetVals(fields[i])
		require.Equal(t, want, accessor.ValAt(0), mapping.NameAt(i))
	}
}
