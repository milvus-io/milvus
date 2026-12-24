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

package backfillstats

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestNullableVectorBackfill(t *testing.T) {
	const rows int64 = 100000
	value := func(n int64) *int64 { return &n }
	data := packed.ColumnGroupEntry{
		Columns: []string{"105"}, Format: "parquet",
		Files: []packed.ColumnGroupFileEntry{{Path: "v1", EndIndex: 40000}, {Path: "v2", EndIndex: 60000}},
	}
	report := Group{FieldIDs: []int64{105}, Format: "parquet", Files: []File{
		{Path: "v1", EndIndex: 40000, MemorySize: value(20000000), Fields: map[int64]Field{105: {NullCount: value(0)}}},
		{Path: "v2", EndIndex: 60000, MemorySize: value(31200000), Fields: map[int64]Field{105: {NullCount: value(0)}}},
	}}
	stats, err := report.Measure(data, rows)
	require.NoError(t, err)
	require.Contains(t, stats.NullCounts, int64(105))
	require.Equal(t, rows, rows-stats.NullCounts[105])
	require.EqualValues(t, 51200000, stats.MemorySize)
	report.Files[1].Fields[105] = Field{NullCount: value(5)}
	stats, err = report.Measure(data, rows)
	require.NoError(t, err)
	require.EqualValues(t, 99995, rows-stats.NullCounts[105])
	report.Files[1].Fields[105] = Field{}
	_, err = report.Measure(data, rows)
	require.Error(t, err)
}

func TestProjectAddReplaceAndReplay(t *testing.T) {
	const rows int64 = 100000
	desc := func(id, path string) packed.ColumnGroupEntry {
		return packed.ColumnGroupEntry{Format: "parquet", Columns: []string{id}, Files: []packed.ColumnGroupFileEntry{{Path: path, EndIndex: rows}}}
	}
	original := desc("101", "original")
	newData := desc("105", "backfilled")
	bytes := int64(51200000)
	nulls := int64(0)
	r := Report{Groups: []Group{{Format: "parquet", FieldIDs: []int64{105}, Files: []File{{Path: "backfilled", EndIndex: rows, MemorySize: &bytes, Fields: map[int64]Field{105: {NullCount: &nulls}}}}}}}
	base := &datapb.Statistics{
		InsertBinlogSize: 4000000, InsertBinlogCount: 1, Formats: []string{"parquet"},
		TimestampFrom: 99, DeltaBinlogSize: 90, LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 500, FieldIds: []int64{101}, MemorySize: 4000000}}},
	}
	t.Run("repair missing legacy group on replacement", func(t *testing.T) {
		legacy := desc("105", "legacy")
		existing := []packed.ColumnGroupEntry{original, legacy}
		updated, err := r.Project(base, existing, []packed.ColumnGroupEntry{newData}, rows)
		require.NoError(t, err)
		require.EqualValues(t, 2, updated.InsertBinlogCount)
		require.EqualValues(t, 55200000, updated.InsertBinlogSize)
		require.Equal(t, map[int64]int64{105: 0}, updated.NullCounts)
		require.Len(t, updated.LoadResource.ColumnGroups, 2)

		existing = append(existing, desc("107", "unmeasured"))
		_, err = r.Project(base, existing, []packed.ColumnGroupEntry{newData}, rows)
		require.ErrorContains(t, err, "measured replacement of this field")

		ambiguous := proto.CloneOf(base)
		ambiguous.InsertBinlogCount++
		_, err = r.Project(ambiguous, existing[:2], []packed.ColumnGroupEntry{newData}, rows)
		require.ErrorContains(t, err, "do not cover")
	})
	before := proto.CloneOf(base)
	updated, err := r.Project(base, []packed.ColumnGroupEntry{original}, []packed.ColumnGroupEntry{newData}, rows)
	require.NoError(t, err)
	require.True(t, proto.Equal(base, before))
	require.EqualValues(t, 55200000, updated.InsertBinlogSize)
	require.EqualValues(t, 2, updated.InsertBinlogCount)
	require.Contains(t, updated.NullCounts, int64(105))
	require.Len(t, updated.LoadResource.ColumnGroups, 2)
	// A replay onto the installed layout is an absolute projection.
	layout := []packed.ColumnGroupEntry{original, newData}
	again, err := r.Project(updated, layout, []packed.ColumnGroupEntry{newData}, rows)
	require.NoError(t, err)
	require.True(t, proto.Equal(updated, again))
	nulls = 5
	bytes = 12345
	replaced, err := r.Project(updated, layout, []packed.ColumnGroupEntry{newData}, rows)
	require.NoError(t, err)
	require.EqualValues(t, 4000000+12345, replaced.InsertBinlogSize)
	require.EqualValues(t, 2, replaced.InsertBinlogCount)
	require.EqualValues(t, 99995, rows-replaced.NullCounts[105])
	current := &datapb.SegmentInfo{Stats: proto.CloneOf(base)}
	current.Stats.DeltaBinlogSize = 211
	Install(current, replaced)
	require.EqualValues(t, 211, current.Stats.DeltaBinlogSize)
	require.EqualValues(t, 99, current.Stats.TimestampFrom)
	base.InsertBinlogCount++
	_, err = r.Project(base, layout, []packed.ColumnGroupEntry{newData}, rows)
	require.Error(t, err)
}

func TestMeasureRejectsIncompleteOrMismatchedReports(t *testing.T) {
	num := func(n int64) *int64 { return &n }
	data := packed.ColumnGroupEntry{Columns: []string{"123"}, Format: "parquet", Files: []packed.ColumnGroupFileEntry{{Path: "a", EndIndex: 7}, {Path: "b", EndIndex: 3}}}
	for _, tc := range []struct {
		name   string
		change func(*Group)
	}{
		{"other object", func(g *Group) { g.Files[0].Path = "x" }},
		{"other row slice", func(g *Group) { g.Files[0].StartIndex = 1 }},
		{"missing size", func(g *Group) { g.Files[0].MemorySize = nil }},
		{"size overflow", func(g *Group) { g.Files[1].MemorySize = num(math.MaxInt64) }},
		{"wrong field", func(g *Group) { g.FieldIDs[0] = 456 }},
		{"impossible null count", func(g *Group) { g.Files[1].Fields[123] = Field{NullCount: num(4)} }},
		{"partial element count", func(g *Group) { g.Files[1].Fields[123] = Field{NullCount: num(0), ValidElementCount: num(0)} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := Group{FieldIDs: []int64{123}, Format: "parquet", Files: []File{
				{Path: "a", EndIndex: 7, MemorySize: num(8), Fields: map[int64]Field{123: {NullCount: num(0)}}},
				{Path: "b", EndIndex: 3, MemorySize: num(8), Fields: map[int64]Field{123: {NullCount: num(0)}}},
			}}
			tc.change(&g)
			_, err := g.Measure(data, 10)
			require.Error(t, err)
		})
	}
}
