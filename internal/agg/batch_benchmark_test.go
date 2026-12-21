package agg

import (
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
