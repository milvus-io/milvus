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

package meta

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestAddStatsDelta(t *testing.T) {
	cases := []struct {
		name   string
		base   *datapb.Statistics
		delta  *datapb.Statistics
		expect *datapb.Statistics
	}{
		{
			name:   "nil delta returns base unchanged",
			base:   &datapb.Statistics{InsertBinlogSize: 100, InsertBinlogCount: 2},
			delta:  nil,
			expect: &datapb.Statistics{InsertBinlogSize: 100, InsertBinlogCount: 2},
		},
		{
			name:   "nil base adopts delta values",
			base:   nil,
			delta:  &datapb.Statistics{InsertBinlogSize: 50, InsertBinlogCount: 1, StatsBinlogSize: 7},
			expect: &datapb.Statistics{InsertBinlogSize: 50, InsertBinlogCount: 1, StatsBinlogSize: 7},
		},
		{
			name: "additive scalars accumulate",
			base: &datapb.Statistics{
				InsertBinlogSize: 1000, InsertBinlogCount: 4, StatsBinlogSize: 20,
			},
			delta: &datapb.Statistics{
				InsertBinlogSize: 300, InsertBinlogCount: 2, StatsBinlogSize: 5,
			},
			expect: &datapb.Statistics{
				InsertBinlogSize: 1300, InsertBinlogCount: 6, StatsBinlogSize: 25,
			},
		},
		{
			name: "delta and timestamp fields are never touched",
			base: &datapb.Statistics{
				InsertBinlogSize:   1000,
				DeltaBinlogSize:    77,
				DeltaBinlogCount:   3,
				DeleteNumRows:      9,
				TimestampFrom:      10,
				TimestampTo:        50,
				DeltaTimestampFrom: 11,
				DeltaTimestampTo:   49,
				TimestampQuantiles: []int64{1, 2, 3, 4, 5},
			},
			// A malformed increment carrying these fields must be ignored.
			delta: &datapb.Statistics{
				InsertBinlogSize:   1,
				DeltaBinlogSize:    999,
				DeltaBinlogCount:   999,
				DeleteNumRows:      999,
				TimestampFrom:      999,
				TimestampTo:        999,
				DeltaTimestampFrom: 999,
				DeltaTimestampTo:   999,
				TimestampQuantiles: []int64{9, 9, 9, 9, 9},
			},
			expect: &datapb.Statistics{
				InsertBinlogSize:   1001,
				DeltaBinlogSize:    77,
				DeltaBinlogCount:   3,
				DeleteNumRows:      9,
				TimestampFrom:      10,
				TimestampTo:        50,
				DeltaTimestampFrom: 11,
				DeltaTimestampTo:   49,
				TimestampQuantiles: []int64{1, 2, 3, 4, 5},
			},
		},
		{
			name: "null counts union: new field added, existing field accumulates",
			base: &datapb.Statistics{
				NullCounts: map[int64]int64{100: 0, 101: 5},
			},
			delta: &datapb.Statistics{
				NullCounts: map[int64]int64{101: 2, 102: 0},
			},
			expect: &datapb.Statistics{
				NullCounts: map[int64]int64{100: 0, 101: 7, 102: 0},
			},
		},
		{
			name:   "negative increment clamps at zero",
			base:   &datapb.Statistics{InsertBinlogSize: 10, InsertBinlogCount: 1, StatsBinlogSize: 3},
			delta:  &datapb.Statistics{InsertBinlogSize: -50, InsertBinlogCount: -9, StatsBinlogSize: -8},
			expect: &datapb.Statistics{InsertBinlogSize: 0, InsertBinlogCount: 0, StatsBinlogSize: 0},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := addFileStatsDelta(context.TODO(), 1, tc.base, tc.delta)
			assert.Equal(t, tc.expect.GetInsertBinlogSize(), got.GetInsertBinlogSize())
			assert.Equal(t, tc.expect.GetInsertBinlogCount(), got.GetInsertBinlogCount())
			assert.Equal(t, tc.expect.GetStatsBinlogSize(), got.GetStatsBinlogSize())
			assert.Equal(t, tc.expect.GetDeltaBinlogSize(), got.GetDeltaBinlogSize())
			assert.Equal(t, tc.expect.GetDeltaBinlogCount(), got.GetDeltaBinlogCount())
			assert.Equal(t, tc.expect.GetDeleteNumRows(), got.GetDeleteNumRows())
			assert.Equal(t, tc.expect.GetTimestampFrom(), got.GetTimestampFrom())
			assert.Equal(t, tc.expect.GetTimestampTo(), got.GetTimestampTo())
			assert.Equal(t, tc.expect.GetDeltaTimestampFrom(), got.GetDeltaTimestampFrom())
			assert.Equal(t, tc.expect.GetDeltaTimestampTo(), got.GetDeltaTimestampTo())
			assert.Equal(t, tc.expect.GetTimestampQuantiles(), got.GetTimestampQuantiles())
			assert.Equal(t, tc.expect.GetNullCounts(), got.GetNullCounts())
		})
	}
}

// TestAddStatsDeltaDoesNotAliasBase pins that the returned Statistics is
// independent of the input, so a caller mutating the result cannot corrupt
// the segment's previous state.
func TestAddStatsDeltaDoesNotAliasBase(t *testing.T) {
	base := &datapb.Statistics{
		InsertBinlogSize: 100,
		NullCounts:       map[int64]int64{100: 1},
	}
	got := addFileStatsDelta(context.TODO(), 1, base, &datapb.Statistics{
		InsertBinlogSize: 10,
		NullCounts:       map[int64]int64{101: 0},
	})

	got.InsertBinlogSize = 999
	got.NullCounts[100] = 999

	assert.EqualValues(t, 100, base.GetInsertBinlogSize())
	assert.EqualValues(t, 1, base.GetNullCounts()[100])
}

// TestAddStatsDeltaDoesNotAliasBaseNilDelta pins that the nil-delta
// pass-through also returns an object independent of base, not base itself
// — a caller mutating the result on this path must not corrupt the
// segment's previous state either.
func TestAddStatsDeltaDoesNotAliasBaseNilDelta(t *testing.T) {
	base := &datapb.Statistics{
		InsertBinlogSize: 100,
		NullCounts:       map[int64]int64{100: 1},
	}
	got := addFileStatsDelta(context.TODO(), 1, base, nil)

	got.InsertBinlogSize = 999
	got.NullCounts[100] = 999

	assert.EqualValues(t, 100, base.GetInsertBinlogSize())
	assert.EqualValues(t, 1, base.GetNullCounts()[100])
}

func TestAddStatsDeltaValidElementCounts(t *testing.T) {
	ctx := context.Background()
	base := &datapb.Statistics{
		NullCounts:         map[int64]int64{100: 0, 101: 0, 102: 0},
		ValidElementCounts: map[int64]int64{101: 5},
	}
	delta := &datapb.Statistics{
		NullCounts:         map[int64]int64{103: 0},
		ValidElementCounts: map[int64]int64{101: 2, 102: 3, 103: 4},
	}
	got := addFileStatsDelta(ctx, 1, base, delta)
	// 101 had a count: summed. 102 has data but no count: stays unknown.
	// 103 is a new column: its whole count.
	assert.Equal(t, map[int64]int64{101: 7, 103: 4}, got.GetValidElementCounts())
	assert.Equal(t, map[int64]int64{101: 5}, base.GetValidElementCounts())

	got = addFileStatsDelta(ctx, 1, nil, &datapb.Statistics{ValidElementCounts: map[int64]int64{103: 4}})
	assert.Equal(t, map[int64]int64{103: 4}, got.GetValidElementCounts())
}

func TestAddStatsDeltaMaterializedLayout(t *testing.T) {
	base := &datapb.Statistics{Formats: []string{"parquet"}, LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 102, FieldIds: []int64{100}, MemorySize: 1000}}}}
	delta := &datapb.Statistics{InsertBinlogCount: 1, Formats: []string{"parquet", "vortex"}, LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 102, FieldIds: []int64{102}, MemorySize: 5000}}}}
	out := addFileStatsDelta(t.Context(), 1, base, delta)
	assert.Equal(t, []string{"parquet", "vortex"}, out.GetFormats())
	groups := out.GetLoadResource().GetColumnGroups()
	if assert.Len(t, groups, 2) {
		assert.NotEqual(t, groups[0].GroupId, groups[1].GroupId)
		assert.Equal(t, []int64{102}, groups[0].FieldIds)
		assert.EqualValues(t, 5000, groups[0].MemorySize)
	}
	assert.Len(t, base.LoadResource.ColumnGroups, 1)
	assert.EqualValues(t, 102, delta.LoadResource.ColumnGroups[0].GroupId)
	delta.LoadResource = nil
	assert.Nil(t, addFileStatsDelta(t.Context(), 1, base, delta).LoadResource)
}

func TestMaterializationDeltaFromLegacyInsertLogs(t *testing.T) {
	original := &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 4096, StatsBinlogSize: 128}
	result := &datapb.CompactionSegment{Stats: original, InsertLogs: []*datapb.FieldBinlog{{FieldID: 103, ChildFields: []int64{103}, Format: "parquet", Binlogs: []*datapb.Binlog{{MemorySize: 4096}}}}}
	got := materializationDelta(result)
	assert.Equal(t, []string{"parquet"}, got.GetFormats())
	if assert.Len(t, got.GetLoadResource().GetColumnGroups(), 1) {
		assert.EqualValues(t, 4096, got.LoadResource.ColumnGroups[0].MemorySize)
	}
	assert.EqualValues(t, 128, got.StatsBinlogSize)
	assert.Nil(t, original.LoadResource)
}
