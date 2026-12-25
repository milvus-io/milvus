package agg

import (
	"strconv"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Keep setup outside the timed section. ReduceStream may already have
// combined all shards into one nonempty grouped contribution.
func BenchmarkGroupedFinalize(b *testing.B) {
	const n = 16384
	keys, sums, counts := make([]int64, n), make([]int64, n), make([]int64, n)
	means, m2 := make([]float64, n), make([]float64, n)
	for i := range keys {
		keys[i] = int64(i)
		counts[i] = 3
		sums[i] = 3 * int64(i)
		means[i] = float64(i)
		m2[i] = 2
	}
	stats := varianceCols(nil, means, counts, m2)
	for _, ops := range [][]string{{"count"}, {"avg"}, {"sum", "count", "avg", "var_pop", "stddev_samp"}} {
		b.Run(ops[len(ops)-1], func(b *testing.B) {
			var logical []LogicalAggregate
			names := []string{"key"}
			for _, op := range ops {
				name := op + "(v)"
				a, err := NewAggregate(op, 2, name, schemapb.DataType_Int64)
				if err != nil {
					b.Fatal(err)
				}
				logical = append(logical, a)
				names = append(names, name)
			}
			p, err := CompileAggregationPlan(logical)
			if err != nil {
				b.Fatal(err)
			}
			m, err := NewAggregationFieldMap(names, []string{"key"}, logical)
			if err != nil {
				b.Fatal(err)
			}
			fields := []*schemapb.FieldData{genEmptyLongFieldData(schemapb.DataType_Int64, keys)}
			for _, a := range p.Physical {
				switch a.Op {
				case planpb.AggregateOp_sum:
					fields = append(fields, genEmptyLongFieldData(schemapb.DataType_Int64, sums))
				case planpb.AggregateOp_count:
					fields = append(fields, stats[1])
				case planpb.AggregateOp_mean:
					fields = append(fields, stats[0])
				case planpb.AggregateOp_m2:
					fields = append(fields, stats[2])
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := m.Finalize(fields); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkGroupedPartialMerge(b *testing.B) {
	r := NewGroupAggReducer([]int64{100}, []*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 101}}, -1, buildTestSchema())
	parts := []*PartialAggregationResult{buildAggResult(0, 4096), buildAggResult(1024, 4096)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.Merge(b.Context(), parts); err != nil {
			b.Fatal(err)
		}
	}
}

// Keep input rows and state width fixed across different key distributions.
func BenchmarkGroupedStateGrowth(b *testing.B) {
	const groups = 100000
	aggs := make([]*planpb.Aggregate, 20)
	for i := range aggs {
		aggs[i] = &planpb.Aggregate{Op: planpb.AggregateOp_count, FieldId: 101}
	}
	const size = groups / 20
	for _, tc := range []struct {
		name       string
		partials   int
		span       func(int) (int, int)
		wantGroups int
	}{
		{"single", 1, func(int) (int, int) { return 0, groups }, groups},
		{"disjoint", 20, func(i int) (int, int) { return i * size, size }, groups},
		{"skewed", 2, func(i int) (int, int) {
			if i == 0 {
				return 0, 1
			}
			return 1, groups - 1
		}, groups},
		{"overlap", 20, func(i int) (int, int) { return i * size / 2, size }, groups/2 + size/2},
	} {
		b.Run(tc.name, func(b *testing.B) {
			r := NewGroupAggReducer([]int64{100}, aggs, -1, buildTestSchema())
			parts := make([]*PartialAggregationResult, tc.partials)
			for i := range parts {
				start, rows := tc.span(i)
				p := buildAggResult(int64(start), rows)
				// The input is read-only. Each physical count owns a separate output column.
				for j := 1; j < len(aggs); j++ {
					p.fieldDatas = append(p.fieldDatas, p.fieldDatas[1])
				}
				parts[i] = p
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				buffer := r.NewBuffer()
				if err := buffer.Merge(b.Context(), parts); err != nil {
					b.Fatal(err)
				}
				if buffer.totalGroupCount != int64(tc.wantGroups) {
					b.Fatalf("got %d groups, want %d", buffer.totalGroupCount, tc.wantGroups)
				}
			}
		})
	}
}

// Split one sorted set across many workers, or send the same keys from all
// workers. Decode outside the timer so the benchmark measures reduction.
func BenchmarkDistinctMerge(b *testing.B) {
	for _, tc := range []struct {
		name                         string
		parts, groups, width, stride int
	}{
		{"disjoint", 128, 1, 1024, 1024},
		{"interleaved", 128, 1, 1024, 1},
		{"identical", 128, 1, 1024, 0},
		{"grouped", 64, 32, 64, 64},
		{"manyGroups", 2, 4096, 2, 2},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var groupBy []int64
			schema := makeTestSchema()
			if tc.groups > 1 {
				groupBy = []int64{1}
				schema.Fields[0].DataType = schemapb.DataType_Int64
			}
			op := distinctForTest(b, kCount, 2, schemapb.DataType_Int64)
			p, err := CompileAggregationPlan([]LogicalAggregate{op})
			if err != nil {
				b.Fatal(err)
			}
			r := NewGroupAggReducer(groupBy, p.Physical, -1, schema)
			parts := make([]*PartialAggregationResult, tc.parts)
			for i := range parts {
				keys := make([]int64, tc.groups)
				rows := make([][]int64, tc.groups)
				for g := range rows {
					keys[g] = int64(g)
					rows[g] = make([]int64, tc.width)
					for j := range rows[g] {
						if tc.stride == 1 {
							rows[g][j] = int64(j*tc.parts + i)
						} else {
							rows[g][j] = int64(i*tc.stride + j)
						}
					}
				}
				fields := []*schemapb.FieldData{setColumn(rows...)}
				if groupBy != nil {
					fields = []*schemapb.FieldData{genEmptyLongFieldData(schemapb.DataType_Int64, keys), fields[0]}
				}
				parts[i], err = r.DecodePartial(fields, int64(tc.groups*tc.width))
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := r.Merge(b.Context(), parts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDistinctFinalize(b *testing.B) {
	const groups = 100000
	rows := make([][]int64, groups)
	for i := range rows {
		rows[i] = []int64{int64(i), int64(i + 1)}
	}
	v := BatchView{columns: []*schemapb.FieldData{setColumn(rows...)}, refs: []uint32{0}}
	for _, name := range []string{kCount, kSum, kAvg, kVarPop} {
		b.Run(name, func(b *testing.B) {
			op := distinctForTest(b, name, 2, schemapb.DataType_Int64)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := op.Finalize(v); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDistinctDoubleFinalize(b *testing.B) {
	for _, width := range []int{3, 65536} {
		values := make([]float64, width)
		for i := range values {
			values[i] = 1e16 + 2*float64(i)
		}
		rows := make([][]float64, 196608/width)
		for i := range rows {
			rows[i] = values
		}
		v := BatchView{columns: []*schemapb.FieldData{doubleSetColumn(rows...)}, refs: []uint32{0}}
		for _, name := range []string{kSum, kAvg, kVarPop} {
			b.Run(name+"/width="+strconv.Itoa(width), func(b *testing.B) {
				op := distinctForTest(b, name, 2, schemapb.DataType_Double)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := op.Finalize(v); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
