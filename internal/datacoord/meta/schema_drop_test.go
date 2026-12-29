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
	"path"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSchemaDropRejectsInvalidResult(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100}, {FieldID: 101}, {FieldID: 102}}}
	groups := []packed.ColumnGroupEntry{{Columns: []string{"100"}}, {Columns: []string{"101", "102", "103"}}}
	for _, tc := range []struct {
		name   string
		drop   int64
		output string
		rows   int64
	}{
		{"live", 100, "", 0},
		{"system", 1, "", 0},
		{"missing", 104, "", 0},
		{"unaffected", 103, "100", 3},
		{"partial", 103, "101", 3},
		{"wrong row count", 103, "101", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			delta := &datapb.SegmentManifestDelta{DroppedFieldIds: []int64{tc.drop}}
			result := &datapb.CompactionSegment{NumOfRows: 3, ManifestDelta: delta}
			if tc.output != "" {
				delta.ColumnGroups = []*datapb.ManifestColumnGroup{{Columns: []string{tc.output}, Files: []*datapb.ManifestColumnGroupFile{{EndIndex: tc.rows}}}}
				result.Stats = &datapb.Statistics{InsertBinlogCount: 1, LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{FieldIds: []int64{101}}}}}
			}
			_, err := planSchemaDrop(groups, schema, result)
			require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
		})
	}
}

func TestSchemaDropLegacyAccounting(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100}, {FieldID: 101}}}
	groups := []packed.ColumnGroupEntry{{Columns: []string{"100", "102"}}}
	result := &datapb.CompactionSegment{NumOfRows: 3, ManifestDelta: &datapb.SegmentManifestDelta{
		DroppedFieldIds: []int64{102},
		ColumnGroups: []*datapb.ManifestColumnGroup{
			{Columns: []string{"100"}, Files: []*datapb.ManifestColumnGroupFile{{EndIndex: 3}}},
			{Columns: []string{"101"}, Files: []*datapb.ManifestColumnGroupFile{{EndIndex: 3}}},
		},
	}, Stats: &datapb.Statistics{
		InsertBinlogSize: 40, InsertBinlogCount: 2,
		LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
			{GroupId: 100, FieldIds: []int64{100}, MemorySize: 30},
			{GroupId: 101, FieldIds: []int64{101}, MemorySize: 10},
		}},
	}}
	change, err := planSchemaDrop(groups, schema, result)
	require.NoError(t, err)
	segment := NewSegmentInfo(&datapb.SegmentInfo{ID: 1, StorageVersion: storage.StorageV3, NumOfRows: 3, Stats: &datapb.Statistics{InsertBinlogSize: 55}})
	require.NoError(t, change.projectStats(t.Context(), segment, result))
	// Keep the old aggregate and add only field 101.
	require.EqualValues(t, 65, segment.GetStats().GetInsertBinlogSize())
	require.Nil(t, segment.GetStats().GetLoadResource())
}

func TestSchemaDropCommit(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	dir := t.TempDir()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() { pt.Reset(pt.CommonCfg.StorageType.Key); pt.Reset(pt.LocalStorageCfg.Path.Key) })
	cfg := CreateStorageConfig()
	for _, mode := range []string{"metadata", "rewrite"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			mt, err := NewMemoryMeta(t)
			require.NoError(t, err)
			base := path.Join(dir, mode, "insert_log/1/10/500")
			group := func(file string, cols ...string) packed.ColumnGroupEntry {
				return packed.ColumnGroupEntry{Columns: cols, Format: "parquet", Files: []packed.ColumnGroupFileEntry{{Path: path.Join(base, file), EndIndex: 3}}}
			}
			source, err := packed.CommitManifestUpdates(base, packed.ManifestEarliest, cfg, &packed.ManifestUpdates{
				ColumnGroups: []packed.ColumnGroupEntry{group("pk", "100"), group("shared", "101", "102"), group("retired", "103")},
				Stats: []packed.StatEntry{
					{Key: "bm25.103", Files: []string{path.Join(base, "_stats/bm25.103/1")}, Metadata: map[string]string{"memory_size": "9"}},
					{Key: "text_index.101", Files: []string{path.Join(base, "_stats/text_index.101/1")}},
					{Key: "json_stats.102", Files: []string{path.Join(base, "_stats/json_stats.102/1")}},
					{Key: "bloom_filter.100", Files: []string{path.Join(base, "_stats/bloom_filter.100/2")}},
				},
			})
			require.NoError(t, err)
			// An L0 commit after dispatch must survive the drop.
			_, ver, err := packed.UnmarshalManifestPath(source)
			require.NoError(t, err)
			deltaPath := path.Join(base, "_delta/delta-1")
			manifest, err := packed.CommitManifestUpdates(base, ver, cfg, &packed.ManifestUpdates{
				DeltaLogs: []packed.DeltaLogEntry{{Path: deltaPath, NumEntries: 1}},
			})
			require.NoError(t, err)
			info := &datapb.SegmentInfo{
				ID: 500, CollectionID: 1, PartitionID: 10, State: commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV3, ManifestPath: manifest, SchemaVersion: 3, NumOfRows: 3, DataVersion: 4,
				TextStatsLogs: map[int64]*datapb.TextIndexStats{101: {}, 102: {}},
				Stats: &datapb.Statistics{
					InsertBinlogSize: 90, InsertBinlogCount: 3, StatsBinlogSize: 14, DeltaBinlogSize: 13, DeleteNumRows: 1,
					NullCounts: map[int64]int64{101: 1, 102: 2, 103: 3},
					LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{100}, MemorySize: 20},
						{GroupId: 1, FieldIds: []int64{101, 102}, MemorySize: 40},
						{GroupId: 2, FieldIds: []int64{103}, MemorySize: 30},
					}},
				},
			}
			require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(info)))
			task := &datapb.CompactionTask{
				Type: datapb.CompactionType_BumpSchemaVersionCompaction, CollectionID: 1, InputSegments: []int64{500},
				Schema: &schemapb.CollectionSchema{Version: 7, Fields: []*schemapb.FieldSchema{{FieldID: 100, IsPrimaryKey: true}, {FieldID: 101}}},
			}
			delta := &datapb.SegmentManifestDelta{DroppedFieldIds: []int64{102, 103}}
			seg := &datapb.CompactionSegment{SegmentID: 500, NumOfRows: 3, BaseManifest: source, StorageVersion: storage.StorageV3, ManifestDelta: delta}
			wantSize := int64(60)
			if mode == "rewrite" {
				delta.ColumnGroups = packed.ColumnGroupEntriesToProto([]packed.ColumnGroupEntry{group("rewritten", "101")})
				seg.Stats = &datapb.Statistics{
					InsertBinlogCount: 1, InsertBinlogSize: 15, NullCounts: map[int64]int64{101: 1},
					LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 101, FieldIds: []int64{101}, MemorySize: 15}}},
				}
				wantSize = 35
			}
			result := &datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{seg}}
			for range 2 {
				segments, _, err := mt.CompleteCompactionMutation(ctx, task, result)
				require.NoError(t, err)
				require.Len(t, segments, 1)
				require.EqualValues(t, 500, segments[0].GetID())
			}
			current := mt.GetSegment(ctx, 500)
			require.EqualValues(t, 7, current.GetSchemaVersion())
			require.EqualValues(t, 5, current.GetDataVersion())
			stats := current.GetStats()
			require.Equal(t, wantSize, stats.GetInsertBinlogSize())
			require.EqualValues(t, 2, stats.GetInsertBinlogCount())
			require.EqualValues(t, 13, stats.GetDeltaBinlogSize())
			require.EqualValues(t, 1, stats.GetDeleteNumRows())
			require.Equal(t, map[int64]int64{101: 1}, stats.GetNullCounts())
			require.Contains(t, current.GetTextStatsLogs(), int64(101))
			require.NotContains(t, current.GetTextStatsLogs(), int64(102))
			require.Len(t, stats.GetLoadResource().GetColumnGroups(), 2)
			require.Equal(t, []int64{101}, stats.GetLoadResource().GetColumnGroups()[1].GetFieldIds())
			manifestStats, err := packed.GetManifestStats(current.GetManifestPath(), cfg)
			require.NoError(t, err)
			require.NotContains(t, manifestStats, "bm25.103")
			require.NotContains(t, manifestStats, "json_stats.102")
			require.Contains(t, manifestStats, "bloom_filter.100")
			require.Contains(t, manifestStats, "text_index.101")
			require.EqualValues(t, 5, stats.GetStatsBinlogSize())
			before, err := packed.GetManifestStats(manifest, cfg)
			require.NoError(t, err)
			require.Len(t, before["bm25.103"].Paths, 1)
			pathsBefore, err := packed.NewStatsResolver(manifest, cfg).BM25StatsPaths()
			require.NoError(t, err)
			require.Equal(t, before["bm25.103"].Paths, pathsBefore[103])
			pathsAfter, err := packed.NewStatsResolver(current.GetManifestPath(), cfg).BM25StatsPaths()
			require.NoError(t, err)
			require.NotContains(t, pathsAfter, int64(103))
			require.Equal(t, before["text_index.101"], manifestStats["text_index.101"])
			ids, err := packed.GetManifestFieldIDs(current.GetManifestPath(), cfg)
			require.NoError(t, err)
			require.Equal(t, map[int64]struct{}{100: {}, 101: {}}, ids)
			paths, err := packed.GetDeltaLogPathsFromManifest(current.GetManifestPath(), cfg)
			require.NoError(t, err)
			require.Equal(t, []string{deltaPath}, paths)
		})
	}
}
