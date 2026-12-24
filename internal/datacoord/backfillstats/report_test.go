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
	"strconv"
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

func TestProjectSharedGroup(t *testing.T) {
	const mib = 1 << 20
	const rows = 10000
	original := packed.ColumnGroupEntry{
		Format: "parquet", Columns: []string{"101", "102"},
		Files: []packed.ColumnGroupFileEntry{{Path: "original", EndIndex: rows}},
	}
	base := &datapb.Statistics{
		InsertBinlogSize: 100 * mib, InsertBinlogCount: 1, Formats: []string{"parquet"},
		NullCounts: map[int64]int64{101: 3, 102: 4},
		LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{
			GroupId: 102, FieldIds: []int64{101, 102}, MemorySize: 100 * mib,
			FieldMemorySizes: map[int64]int64{101: 80 * mib, 102: 20 * mib},
		}}},
	}
	var report Report
	var writes []packed.ColumnGroupEntry
	for _, id := range []int64{102, 101} {
		size, nulls := int64(30*mib), int64(0)
		path := strconv.FormatInt(id, 10)
		report.Groups = append(report.Groups, Group{Format: "vortex", FieldIDs: []int64{id}, Files: []File{{
			Path: path, EndIndex: rows, MemorySize: &size, Fields: map[int64]Field{id: {NullCount: &nulls}},
		}}})
		writes = append(writes, packed.ColumnGroupEntry{
			Format: "vortex", Columns: []string{path},
			Files: []packed.ColumnGroupFileEntry{{Path: path, EndIndex: rows}},
		})
	}
	one := Report{Groups: report.Groups[:1]}
	existing := []packed.ColumnGroupEntry{original}
	before := proto.CloneOf(base)
	got, err := one.Project(base, existing, writes[:1], rows)
	require.NoError(t, err)
	require.True(t, proto.Equal(before, base))
	require.EqualValues(t, 110*mib, got.InsertBinlogSize)
	require.EqualValues(t, 2, got.InsertBinlogCount)
	require.Equal(t, []string{"parquet", "vortex"}, got.Formats)
	require.Equal(t, map[int64]int64{101: 3, 102: 0}, got.NullCounts)
	require.Len(t, got.LoadResource.ColumnGroups, 2)
	newGroup, kept := got.LoadResource.ColumnGroups[0], got.LoadResource.ColumnGroups[1]
	require.Equal(t, []int64{102}, newGroup.FieldIds)
	require.EqualValues(t, 30*mib, newGroup.MemorySize)
	require.EqualValues(t, 102, kept.GroupId)
	require.Equal(t, []int64{101}, kept.FieldIds)
	require.EqualValues(t, 80*mib, kept.MemorySize)
	require.Empty(t, kept.FieldMemorySizes)
	remaining := original
	remaining.Columns = []string{"101"}
	replayed, err := one.Project(got, []packed.ColumnGroupEntry{remaining, writes[0]}, writes[:1], rows)
	require.NoError(t, err)
	require.True(t, proto.Equal(got, replayed))

	// Both writes split the same group. The two remaining columns still
	// reference the original files. Another group shares both files.
	t.Run("multiple replacements and shared files", func(t *testing.T) {
		wide := proto.CloneOf(base)
		wide.InsertBinlogCount = 2
		wide.InsertBinlogSize = 160 * mib
		wide.LoadResource.ColumnGroups = []*datapb.ColumnGroupStatistics{
			{
				GroupId: 7, FieldIds: []int64{101, 102, 103, 104}, MemorySize: 150 * mib,
				FieldMemorySizes: map[int64]int64{101: 80 * mib, 102: 20 * mib, 103: 50 * mib, 104: 0},
			},
			{GroupId: 9, FieldIds: []int64{105}, MemorySize: 10 * mib},
		}
		files := []packed.ColumnGroupFileEntry{{Path: "first", EndIndex: rows / 2}, {Path: "second", EndIndex: rows / 2}}
		layout := []packed.ColumnGroupEntry{
			{Format: "parquet", Columns: []string{"101", "102", "103", "104"}, Files: files},
			{Format: "parquet", Columns: []string{"105"}, Files: files},
		}
		projected, err := report.Project(wide, layout, writes, rows)
		require.NoError(t, err)
		require.EqualValues(t, 120*mib, projected.InsertBinlogSize)
		require.EqualValues(t, 4, projected.InsertBinlogCount)
		require.Len(t, projected.LoadResource.ColumnGroups, 4)
		left := projected.LoadResource.ColumnGroups[0]
		require.Equal(t, []int64{103, 104}, left.FieldIds)
		require.Equal(t, map[int64]int64{103: 50 * mib, 104: 0}, left.FieldMemorySizes)
		layout[0].Columns = []string{"103", "104"}
		again, err := report.Project(projected, append(layout, writes...), writes, rows)
		require.NoError(t, err)
		require.True(t, proto.Equal(projected, again))
	})

	for _, sizes := range []map[int64]int64{nil, {101: 80 * mib}, {101: 90 * mib, 102: 20 * mib}, {101: -1, 102: 100*mib + 1}} {
		legacy := proto.CloneOf(base)
		legacy.LoadResource.ColumnGroups[0].FieldMemorySizes = sizes
		_, err = one.Project(legacy, existing, writes[:1], rows)
		require.Error(t, err)
		// Replacing every field retires the old file once, even on legacy segments.
		all, err := report.Project(legacy, existing, writes, rows)
		require.NoError(t, err)
		require.EqualValues(t, 60*mib, all.InsertBinlogSize)
		require.EqualValues(t, 2, all.InsertBinlogCount)
		require.Equal(t, []string{"vortex"}, all.Formats)
		again, err := report.Project(all, writes, writes, rows)
		require.NoError(t, err)
		require.True(t, proto.Equal(all, again))
	}
}
