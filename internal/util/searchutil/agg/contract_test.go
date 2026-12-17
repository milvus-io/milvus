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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestAggregationReadProjection(t *testing.T) {
	ctx := newTestAggregationContext(t, 1, []LevelContext{
		{OwnFieldIDs: []int64{101, 102}, Metrics: map[string]MetricSpec{
			"min": {Op: "min", FieldID: 103, FieldType: schemapb.DataType_Int64},
			"sum": {Op: "sum", FieldID: 101, FieldType: schemapb.DataType_Int64},
		}},
		{OwnFieldIDs: []int64{102, 104}, Metrics: map[string]MetricSpec{
			"max": {Op: "max", FieldID: 103, FieldType: schemapb.DataType_Int64},
		}, TopHits: &TopHitsConfig{Size: 1, Sort: []SortCriterion{{FieldID: 105}, {FieldID: ScoreFieldID}}}},
	}, []int64{105}, []int64{105, 101, 103, 103})
	require.Equal(t, []int64{101, 102, 104}, ctx.AllGroupByFieldIDs())
	require.Equal(t, []int64{103, 105}, ctx.ExtraOutputFieldIDs())
	require.Equal(t, []int64{103, 105}, ctx.ReadFieldIDs())
}

func TestOrderingScalarWidths(t *testing.T) {
	for _, pair := range [][2]any{
		{int(-1), int(0)},
		{int8(-1), int8(0)},
		{int16(-1), int16(0)},
		{int32(-1), int32(0)},
		{int64(-1), int64(0)},
		{uint(0), uint(1)},
		{uint8(0), uint8(1)},
		{uint16(0), uint16(1)},
		{uint32(0), uint32(1)},
		{uint64(1), uint64(1 << 63)},
		{float32(.25), float32(.5)},
		{.25, .5},
		{false, true},
		{"a", "b"},
	} {
		a, b := pair[0], pair[1]
		for _, tc := range []struct {
			left, right any
			want        int
		}{{a, b, -1}, {b, a, 1}, {b, b, 0}} {
			got, err := compareValues(tc.left, tc.right)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		}
		_, err := compareValues(a, []byte{})
		require.ErrorContains(t, err, "type mismatch")
	}
	for _, first := range []bool{true, false} {
		cmp, decided := compareNulls(nil, nil, first)
		require.True(t, decided)
		require.Zero(t, cmp)
		a, decided := compareNulls(nil, "", first)
		require.True(t, decided)
		b, decided := compareNulls("", nil, first)
		require.True(t, decided)
		require.Equal(t, first, a < 0)
		require.Equal(t, -a, b)
	}
}

func TestInconsistentBucketKeyTypes(t *testing.T) {
	level := LevelContext{OwnFieldIDs: []int64{101}, Order: []OrderCriterion{{Key: "_key", Dir: "asc"}}}
	buckets := []*AggBucketResult{
		{Key: map[int64]any{101: int64(7)}},
		{Key: map[int64]any{101: "7"}},
		{Key: map[int64]any{101: "8"}},
	}
	_, err := applyOrderAndSize(buckets, level)
	require.ErrorContains(t, err, "compare _key field 101")
}
