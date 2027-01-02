// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package agg

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type observedFinalizer struct {
	LogicalAggregate
	rows []int
}

func (o *observedFinalizer) Finalize(v BatchView) (*schemapb.FieldData, error) {
	n, err := fieldDataRowCount(v.column(0))
	if err != nil {
		return nil, err
	}
	o.rows = append(o.rows, n)
	return o.LogicalAggregate.Finalize(v)
}

func TestFinalizeOrderedEvaluatesSharedExpressionOnce(t *testing.T) {
	// Groups 20 and 30 tie on AVG. The hidden count orders them by size.
	for _, tc := range []struct {
		name          string
		ranked        []int
		limit, offset int64
	}{
		{"nulls first", []int{0, 3, 1, 2}, 2, 0},
		{"nulls last", []int{3, 1, 2, 0}, 2, 2},
		{"all groups", []int{3, 1, 2, 0}, typeutil.Unlimited, 0},
		{"empty page", nil, 2, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			avg := &observedFinalizer{LogicalAggregate: NewAvgAggregate(2, "avg(v)")}
			count := &observedFinalizer{LogicalAggregate: &CountAggregate{fieldID: 2, originalName: "count(v)"}}
			sum := &observedFinalizer{LogicalAggregate: &SumAggregate{fieldID: 2, originalName: "sum(v)"}}
			plan, err := CompileAggregationPlan([]LogicalAggregate{avg, count, sum})
			require.NoError(t, err)
			names := []string{"key", "avg(v)", "sum(v)", "AVG( v )", "avg(v)", "count(v)"}
			m, err := plan.OrderedFieldMap(names, []string{"key"}, 4)
			require.NoError(t, err)
			keys, sums, counts := []int64{10, 20, 30, 40}, []int64{0, 8, 4, 15}, []int64{0, 2, 1, 3}
			valid := []bool{false, true, true, true}
			r := &FinalAggregationResult{fieldDatas: []*schemapb.FieldData{
				genEmptyLongFieldData(schemapb.DataType_Int64, keys),
				genEmptyLongFieldData(schemapb.DataType_Int64, sums),
				genEmptyLongFieldData(schemapb.DataType_Int64, counts),
			}}
			typeutil.SetFieldDataValidData(r.fieldDatas[1], valid)
			averages := []float64{0, 4, 4, 5}
			end := len(tc.ranked)
			if tc.limit > 0 {
				end = min(end, int(tc.limit+tc.offset))
			}
			selectRows := func(_ context.Context, sortKeys []*schemapb.FieldData, topK int64) ([]int, error) {
				require.EqualValues(t, end, topK)
				require.Len(t, sortKeys, 2)
				require.Equal(t, averages[:len(tc.ranked)], sortKeys[0].GetScalars().GetDoubleData().Data)
				require.Equal(t, counts[:len(tc.ranked)], sortKeys[1].GetScalars().GetLongData().Data)
				return tc.ranked[:end], nil
			}
			got, err := m.FinalizeOrdered(t.Context(), r, m.OrderPositions, tc.limit, tc.offset, nil, selectRows)
			require.NoError(t, err)
			require.Len(t, got, 4)
			require.Equal(t, names[3], got[3].FieldName)
			require.Same(t, got[1].GetScalars().GetDoubleData(), got[3].GetScalars().GetDoubleData())
			page := tc.ranked[min(end, int(tc.offset)):end]
			require.Len(t, got[1].GetScalars().GetDoubleData().Data, len(page))
			for i, row := range page {
				require.Equal(t, keys[row], got[0].GetScalars().GetLongData().Data[i])
				require.Equal(t, averages[row], got[1].GetScalars().GetDoubleData().Data[i])
				require.Equal(t, valid[row], typeutil.GetFieldDataValidData(got[1])[i])
				require.Equal(t, sums[row], got[2].GetScalars().GetLongData().Data[i])
			}
			require.Equal(t, []int{len(tc.ranked)}, avg.rows)
			require.Equal(t, []int{len(tc.ranked)}, count.rows)
			require.Equal(t, []int{len(page)}, sum.rows)
		})
	}
}

func TestFinalizeOrderedSharedAverageWithDeferredPercentile(t *testing.T) {
	avg := &observedFinalizer{LogicalAggregate: NewAvgAggregate(2, "avg(value)")}
	median := percentileFunctions(t)[0]
	plan, err := CompileAggregationPlan([]LogicalAggregate{median, avg})
	require.NoError(t, err)
	m, err := plan.OrderedFieldMap([]string{median.OriginalName(), "avg(value)", "avg(value)"}, []string{"category"}, 2)
	require.NoError(t, err)
	partial := percentileResult([]string{"a", "b"}, []int64{1, 2}, []int64{5, 8, 20})
	partial.fieldDatas = append(partial.fieldDatas,
		genEmptyLongFieldData(schemapb.DataType_Int64, []int64{3, 33}),
		genEmptyLongFieldData(schemapb.DataType_Int64, []int64{2, 3}))
	reducer := NewGroupAggReducer([]int64{1}, plan.Physical, -1, makeTestSchema())
	final, err := reducer.ReduceForFinal(t.Context(), []*PartialAggregationResult{partial})
	require.NoError(t, err)

	// The group key is hidden but the rescan must still identify just group b.
	scans := 0
	rescan := func(ctx context.Context, req []*planpb.Aggregate) (*FinalAggregationResult, error) {
		scans++
		require.Len(t, req, 1)
		require.Len(t, req[0].GetPercentile().GetTargets(), 1)
		return testRescan(percentileResult([]string{"b"}, nil).GetFieldDatas()[:1], []int64{5, 8, 20})(ctx, req)
	}
	fields, err := m.FinalizeOrdered(t.Context(), final, m.OrderPositions, 1, 1, rescan, mergedOrder)
	require.NoError(t, err)
	require.Equal(t, 1, scans)
	require.Equal(t, []int{2}, avg.rows)
	require.Equal(t, []float64{8}, fields[0].GetScalars().GetDoubleData().Data)
	require.Equal(t, []float64{11}, fields[1].GetScalars().GetDoubleData().Data)
}

func TestFinalizeOrderedValidatesRowsBeforeProjection(t *testing.T) {
	m, err := NewAggregationFieldMap([]string{"avg(v)"}, []string{"key"}, []LogicalAggregate{NewAvgAggregate(2, "avg(v)")})
	require.NoError(t, err)
	r := &FinalAggregationResult{fieldDatas: []*schemapb.FieldData{
		genEmptyLongFieldData(schemapb.DataType_Int64, []int64{10}),
		genEmptyLongFieldData(schemapb.DataType_Int64, []int64{4}),
		genEmptyLongFieldData(schemapb.DataType_Int64, []int64{2}),
	}}
	for _, row := range []int{-1, 1} {
		selectRows := func(context.Context, []*schemapb.FieldData, int64) ([]int, error) {
			return []int{row}, nil
		}
		_, err = m.FinalizeOrdered(t.Context(), r, []int{1}, 1, 0, nil, selectRows)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
}

// The selector returns pre-ranked indices to isolate the cost of preparing
// the sort key and materializing the page from the cost of comparing groups.
func BenchmarkFinalizeOrderedSharedAverage(b *testing.B) {
	const n = 100000
	keys, sums, counts := make([]int64, n), make([]int64, n), make([]int64, n)
	ranked := make([]int, n)
	for i := range keys {
		keys[i], sums[i], counts[i] = int64(i), int64(i)*3, 3
		ranked[i] = n - 1 - i
	}
	r := &FinalAggregationResult{fieldDatas: []*schemapb.FieldData{
		genEmptyLongFieldData(schemapb.DataType_Int64, keys),
		genEmptyLongFieldData(schemapb.DataType_Int64, sums),
		genEmptyLongFieldData(schemapb.DataType_Int64, counts),
	}}
	plan, err := CompileAggregationPlan([]LogicalAggregate{NewAvgAggregate(2, "avg(v)")})
	require.NoError(b, err)
	m, err := plan.OrderedFieldMap([]string{"key", "avg(v)", "avg(v)"}, []string{"key"}, 2)
	require.NoError(b, err)
	selectRows := func(_ context.Context, _ []*schemapb.FieldData, topK int64) ([]int, error) {
		return ranked[:topK], nil
	}
	for _, tc := range []struct {
		name  string
		limit int64
	}{{"top10", 10}, {"half", n / 2}, {"all", n}} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if _, err := m.FinalizeOrdered(ctx, r, m.OrderPositions, tc.limit, 0, nil, selectRows); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
