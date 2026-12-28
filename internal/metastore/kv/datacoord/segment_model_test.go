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

package datacoord

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	snapshotformat "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func fieldBinlogs(fieldID, logID int64) []*datapb.FieldBinlog {
	return []*datapb.FieldBinlog{{FieldID: fieldID, Binlogs: []*datapb.Binlog{{LogID: logID, EntriesNum: 5, LogSize: 7}}}}
}

func newV2Segment(id int64) *datapb.SegmentInfo {
	return &datapb.SegmentInfo{
		ID: id, CollectionID: 2, PartitionID: 1, NumOfRows: 5, State: commonpb.SegmentState_Flushed,
		Binlogs:       fieldBinlogs(100, 11),
		Deltalogs:     fieldBinlogs(100, 12),
		Statslogs:     fieldBinlogs(100, 13),
		Bm25Statslogs: fieldBinlogs(101, 14),
	}
}

// TestSegmentModelTypes_LegacyEncoding pins the keys and values of a V2
// segment: the record without binlogs at datacoord-meta/s/{coll}/{part}/{seg}
// and one FieldBinlog per field and kind, and reads them back together.
func TestSegmentModelTypes_LegacyEncoding(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(kv, "")
	segment := newV2Segment(1)
	require.NoError(t, catalog.Update(ctx, metastore.AddSegment(segment)...))

	value, err := kv.Load(ctx, "datacoord-meta/s/2/1/1")
	require.NoError(t, err)
	record := &datapb.SegmentInfo{}
	require.NoError(t, proto.Unmarshal([]byte(value), record))
	want := proto.Clone(segment).(*datapb.SegmentInfo)
	want.Binlogs, want.Deltalogs, want.Statslogs, want.Bm25Statslogs = nil, nil, nil, nil
	assert.True(t, proto.Equal(want, record), "the record holds no binlogs")
	for key, logs := range map[string][]*datapb.FieldBinlog{
		"datacoord-meta/binlog/2/1/1/100":   segment.GetBinlogs(),
		"datacoord-meta/deltalog/2/1/1/100": segment.GetDeltalogs(),
		"datacoord-meta/statslog/2/1/1/100": segment.GetStatslogs(),
		"datacoord-meta/bm25log/2/1/1/101":  segment.GetBm25Statslogs(),
	} {
		value, err := kv.Load(ctx, key)
		require.NoError(t, err, key)
		stored := &datapb.FieldBinlog{}
		require.NoError(t, proto.Unmarshal([]byte(value), stored))
		assert.True(t, proto.Equal(logs[0], stored), key)
	}

	segments, err := metastore.ListSegments(ctx, catalog, 2, "")
	require.NoError(t, err)
	require.Len(t, segments, 1)
	// Binlogs before v2.4.3 have no memory size; loading fills in the log size.
	for _, logs := range [][]*datapb.FieldBinlog{segment.Binlogs, segment.Deltalogs, segment.Statslogs, segment.Bm25Statslogs} {
		logs[0].Binlogs[0].MemorySize = 7
	}
	assert.True(t, proto.Equal(segment, segments[0]))
}

// TestSegmentModelTypes_V3 checks that a V3 segment, whose binlogs live in
// its manifest, stores its record alone and keeps its row count.
func TestSegmentModelTypes_V3(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(kv, "")
	segment := newV2Segment(1)
	segment.ManifestPath = "manifest"
	segment.NumOfRows = 42
	require.NoError(t, catalog.Update(ctx, metastore.AddSegment(segment)...))
	keys, _, err := kv.LoadWithPrefix(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{"datacoord-meta/s/2/1/1"}, keys)
	segments, err := metastore.ListSegments(ctx, catalog, 2, "")
	require.NoError(t, err)
	require.Len(t, segments, 1)
	assert.EqualValues(t, 42, segments[0].GetNumOfRows())
	assert.Empty(t, segments[0].GetBinlogs())
}

// TestSegmentModelTypes_RecalculatesRowCount checks that a V2 record is
// saved with the row count of its insert binlogs.
func TestSegmentModelTypes_RecalculatesRowCount(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(kv, "")
	segment := newV2Segment(1)
	segment.NumOfRows = 100
	require.NoError(t, catalog.Update(ctx, metastore.AddSegment(segment)...))
	segments, err := metastore.ListSegments(ctx, catalog, 2, "")
	require.NoError(t, err)
	assert.EqualValues(t, 5, segments[0].GetNumOfRows())
	assert.EqualValues(t, 100, segment.GetNumOfRows(), "the caller's segment is not changed")
}

func TestSegmentModelTypes_RejectsInvalidBinlogs(t *testing.T) {
	ctx := context.Background()
	catalog := NewCatalog(newCatalogCompactionTargetMemoryKV(), "")
	for name, log := range map[string]*datapb.Binlog{
		"no log id": {EntriesNum: 5},
		"log path":  {LogID: 1, LogPath: "a/b"},
	} {
		t.Run(name, func(t *testing.T) {
			segment := newV2Segment(1)
			segment.Binlogs[0].Binlogs = []*datapb.Binlog{log}
			assert.ErrorIs(t, catalog.Update(ctx, metastore.AddSegment(segment)...), merr.ErrServiceInternal)
		})
	}
}

func TestSegmentModelTypes_CorruptBinlogKey(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(kv, "")
	value, err := proto.Marshal(fieldBinlogs(100, 11)[0])
	require.NoError(t, err)
	require.NoError(t, kv.Save(ctx, metastore.InsertBinlogType.Root+"/2/1/x/100", string(value)))
	_, err = metastore.ListSegments(ctx, catalog, 2, "")
	assert.ErrorIs(t, err, merr.ErrDataIntegrity)
}

// TestAlterSegments covers the binlog increments, the removal of dropped
// binlog fields, and the GC-compat binlog write of a dropped segment whose
// binlogs are not stored.
func TestAlterSegments(t *testing.T) {
	ctx := context.Background()
	t.Run("increment and dropped field", func(t *testing.T) {
		kv := newCatalogCompactionTargetMemoryKV()
		catalog := NewCatalog(kv, "")
		segment := newV2Segment(1)
		require.NoError(t, catalog.Update(ctx, metastore.AddSegment(segment)...))
		segment.Binlogs = fieldBinlogs(102, 21)
		actions, err := metastore.AlterSegmentActions(ctx, catalog, []*datapb.SegmentInfo{segment},
			metastore.BinlogsIncrement{
				Segment:               segment,
				UpdateMask:            metastore.BinlogsUpdateMask{WithoutDeltalogs: true, WithoutStatslogs: true, WithoutBm25Statslogs: true},
				DroppedBinlogFieldIDs: []int64{100},
			})
		require.NoError(t, err)
		require.NoError(t, catalog.Update(ctx, actions...))
		_, err = kv.Load(ctx, "datacoord-meta/binlog/2/1/1/100")
		assert.ErrorIs(t, err, merr.ErrIoKeyNotFound)
		_, err = kv.Load(ctx, "datacoord-meta/binlog/2/1/1/102")
		assert.NoError(t, err)
	})
	t.Run("dropped segment without stored binlogs", func(t *testing.T) {
		kv := newCatalogCompactionTargetMemoryKV()
		catalog := NewCatalog(kv, "")
		segment := newV2Segment(1)
		segment.State = commonpb.SegmentState_Dropped
		actions, err := metastore.AlterSegmentActions(ctx, catalog, []*datapb.SegmentInfo{segment})
		require.NoError(t, err)
		require.NoError(t, catalog.Update(ctx, actions...))
		for _, key := range []string{"datacoord-meta/binlog/2/1/1/100", "datacoord-meta/deltalog/2/1/1/100", "datacoord-meta/statslog/2/1/1/100"} {
			_, err := kv.Load(ctx, key)
			assert.NoError(t, err, key)
		}
	})
	t.Run("dropped segment with stored binlogs", func(t *testing.T) {
		kv := newCatalogCompactionTargetMemoryKV()
		catalog := NewCatalog(kv, "")
		segment := newV2Segment(1)
		require.NoError(t, catalog.Update(ctx, metastore.AddSegment(segment)...))
		segment.State = commonpb.SegmentState_Dropped
		segment.Binlogs = fieldBinlogs(103, 31)
		actions, err := metastore.AlterSegmentActions(ctx, catalog, []*datapb.SegmentInfo{segment})
		require.NoError(t, err)
		assert.Len(t, actions, 1, "the record alone")
	})
	// A chunked write must not retire a compaction input before its output
	// or targets land, whatever order the caller passes them in.
	for _, level := range []datapb.SegmentLevel{datapb.SegmentLevel_L0, datapb.SegmentLevel_L1} {
		t.Run("retiring "+level.String()+" lands last", func(t *testing.T) {
			catalog := NewCatalog(newCatalogCompactionTargetMemoryKV(), "")
			retiring := &datapb.SegmentInfo{
				ID: 1, CollectionID: 2, PartitionID: 1, Level: level,
				State: commonpb.SegmentState_Dropped, Compacted: true, ManifestPath: "m",
			}
			output := &datapb.SegmentInfo{ID: 2, CollectionID: 2, PartitionID: 1, State: commonpb.SegmentState_Flushed, ManifestPath: "m"}
			actions, err := metastore.AlterSegmentActions(ctx, catalog, []*datapb.SegmentInfo{retiring, output})
			require.NoError(t, err)
			require.Len(t, actions, 2)
			assert.Equal(t, output, actions[0].Entry)
			assert.Equal(t, retiring, actions[1].Entry)
		})
	}
}

func TestDropSegment(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(kv, "")
	segment := newV2Segment(1)
	other := newV2Segment(10)
	require.NoError(t, catalog.Update(ctx, metastore.AddSegment(segment)...))
	require.NoError(t, catalog.Update(ctx, metastore.AddSegment(other)...))

	require.NoError(t, metastore.DropSegment(ctx, catalog, segment))
	segments, err := metastore.ListSegments(ctx, catalog, 2, "")
	require.NoError(t, err)
	require.Len(t, segments, 1, "only the segment itself is dropped, not one whose ID it prefixes")
	assert.EqualValues(t, 10, segments[0].GetID())
	keys, _, err := kv.LoadWithPrefix(ctx, "")
	require.NoError(t, err)
	for _, key := range keys {
		assert.NotContains(t, key, "/2/1/1/", "no binlog of the dropped segment is left")
	}
}

// TestUpdateSegment checks that a record update leaves the stored binlogs.
func TestUpdateSegment(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(kv, "")
	segment := newV2Segment(1)
	require.NoError(t, catalog.Update(ctx, metastore.AddSegment(segment)...))
	updated := proto.Clone(segment).(*datapb.SegmentInfo)
	updated.State = commonpb.SegmentState_Dropped
	updated.Binlogs = nil
	require.NoError(t, catalog.Update(ctx, metastore.UpdateSegment(updated)))
	segments, err := metastore.ListSegments(ctx, catalog, 2, "")
	require.NoError(t, err)
	assert.Equal(t, commonpb.SegmentState_Dropped, segments[0].GetState())
	assert.Len(t, segments[0].GetBinlogs(), 1)
}

// TestListSegments_StatsPaths checks the stats file paths of a loaded V2
// segment: a text index log is stored as a file name and loaded under the
// chunk manager root; a JSON key stats file loads relative, also from a
// record that an older version stored with full paths.
func TestListSegments_StatsPaths(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(kv, "")
	textPrefix := metautil.BuildTextIndexPrefix("files", 10, 2, 2, 1, 1, 100)
	segment := &datapb.SegmentInfo{
		ID: 1, CollectionID: 2, PartitionID: 1, State: commonpb.SegmentState_Flushed,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {FieldID: 100, BuildID: 10, Version: 2, Files: []string{textPrefix + "/index.bin"}},
		},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			101: {FieldID: 101, Files: []string{"files/json_stats/3/10/2/2/1/1/101/shredding_data/data.parquet"}},
		},
	}
	// An older version stored the full JSON key stats paths.
	value, err := proto.Marshal(segment)
	require.NoError(t, err)
	require.NoError(t, kv.Save(ctx, "datacoord-meta/s/2/1/1", string(value)))

	segments, err := metastore.ListSegments(ctx, catalog, 2, "files")
	require.NoError(t, err)
	require.Len(t, segments, 1)
	assert.Equal(t, []string{textPrefix + "/index.bin"}, segments[0].GetTextStatsLogs()[100].GetFiles())
	assert.Equal(t, []string{"shredding_data/data.parquet"}, segments[0].GetJsonKeyStats()[101].GetFiles())

	// A save stores the text index log as a file name, and the JSON key
	// stats files relative.
	require.NoError(t, catalog.Update(ctx, metastore.UpdateSegment(segments[0])))
	stored, err := kv.Load(ctx, "datacoord-meta/s/2/1/1")
	require.NoError(t, err)
	record := &datapb.SegmentInfo{}
	require.NoError(t, proto.Unmarshal([]byte(stored), record))
	assert.Equal(t, []string{"index.bin"}, record.GetTextStatsLogs()[100].GetFiles())
	assert.Equal(t, []string{"shredding_data/data.parquet"}, record.GetJsonKeyStats()[101].GetFiles())
	assert.Equal(t, []string{textPrefix + "/index.bin"}, segments[0].GetTextStatsLogs()[100].GetFiles(),
		"a save does not change the caller's segment")
}

// TestSegmentModelTypes_V3StatsFilesCleared verifies that V3 (manifest-backed)
// segments strip unused TextStatsLogs/JsonKeyStats Files slices on both
// Marshal and Unmarshal/ListSegments while preserving maps and scalar metadata
// and leaving the caller's input untouched.
func TestSegmentModelTypes_V3StatsFilesCleared(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(kv, "")

	committedManifest := storagev2.MarshalManifestPath("files/insert_log/2/1/1", 1)
	legacy := &datapb.SegmentInfo{
		ID: 1, CollectionID: 2, PartitionID: 1, State: commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3, ManifestPath: committedManifest,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {
				FieldID: 100, BuildID: 10, Version: 2, LogSize: 111, MemorySize: 222, CurrentScalarIndexVersion: 4,
				Files: []string{"files/insert_log/2/1/1/_stats/text_index.100/index.bin"},
			},
		},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			101: {
				FieldID: 101, BuildID: 20, Version: 3, LogSize: 333, MemorySize: 444, JsonKeyStatsDataFormat: 3,
				Files: []string{"files/insert_log/2/1/1/_stats/json_stats.101/shredding_data/data.parquet"},
			},
		},
	}

	// Legacy V3 record persisted with Files: Unmarshal + ListSegments drops
	// Files and skips BuildTextLogPaths while keeping maps and scalar fields.
	raw, err := proto.Marshal(legacy)
	require.NoError(t, err)
	require.NoError(t, kv.Save(ctx, "datacoord-meta/s/2/1/1", string(raw)))

	loaded, err := metastore.ListSegments(ctx, catalog, 2, "files")
	require.NoError(t, err)
	require.Len(t, loaded, 1)
	require.Contains(t, loaded[0].GetTextStatsLogs(), int64(100))
	assert.Empty(t, loaded[0].GetTextStatsLogs()[100].GetFiles())
	assert.EqualValues(t, 10, loaded[0].GetTextStatsLogs()[100].GetBuildID())
	assert.EqualValues(t, 2, loaded[0].GetTextStatsLogs()[100].GetVersion())
	assert.EqualValues(t, 111, loaded[0].GetTextStatsLogs()[100].GetLogSize())
	assert.EqualValues(t, 222, loaded[0].GetTextStatsLogs()[100].GetMemorySize())
	assert.EqualValues(t, 4, loaded[0].GetTextStatsLogs()[100].GetCurrentScalarIndexVersion())

	require.Contains(t, loaded[0].GetJsonKeyStats(), int64(101))
	assert.Empty(t, loaded[0].GetJsonKeyStats()[101].GetFiles())
	assert.EqualValues(t, 20, loaded[0].GetJsonKeyStats()[101].GetBuildID())
	assert.EqualValues(t, 3, loaded[0].GetJsonKeyStats()[101].GetVersion())
	assert.EqualValues(t, 333, loaded[0].GetJsonKeyStats()[101].GetLogSize())
	assert.EqualValues(t, 444, loaded[0].GetJsonKeyStats()[101].GetMemorySize())
	assert.EqualValues(t, 3, loaded[0].GetJsonKeyStats()[101].GetJsonKeyStatsDataFormat())

	// Marshal strips Files for V3 without mutating the caller's input.
	require.NoError(t, catalog.Update(ctx, metastore.UpdateSegment(legacy)))
	stored, err := kv.Load(ctx, "datacoord-meta/s/2/1/1")
	require.NoError(t, err)
	record := &datapb.SegmentInfo{}
	require.NoError(t, proto.Unmarshal([]byte(stored), record))
	assert.Empty(t, record.GetTextStatsLogs()[100].GetFiles())
	assert.EqualValues(t, 10, record.GetTextStatsLogs()[100].GetBuildID())
	assert.Empty(t, record.GetJsonKeyStats()[101].GetFiles())
	assert.EqualValues(t, 20, record.GetJsonKeyStats()[101].GetBuildID())
	assert.Equal(t, []string{"files/insert_log/2/1/1/_stats/text_index.100/index.bin"}, legacy.GetTextStatsLogs()[100].GetFiles(), "Marshal must not mutate caller segment")
	assert.Equal(t, []string{"files/insert_log/2/1/1/_stats/json_stats.101/shredding_data/data.parquet"}, legacy.GetJsonKeyStats()[101].GetFiles(), "Marshal must not mutate caller segment")

	// Path/version mismatches (non-V3 with ManifestPath, or StorageV3 with empty
	// ManifestPath) are not manifest-owned for stats GC and must preserve Files.
	for _, tc := range []struct {
		name           string
		id             int64
		storageVersion int64
		manifestPath   string
	}{
		{name: "v2_with_manifest_path", id: 2, storageVersion: storage.StorageV2, manifestPath: committedManifest},
		{name: "v3_without_manifest_path", id: 3, storageVersion: storage.StorageV3, manifestPath: ""},
		{name: "v3_earliest_manifest", id: 4, storageVersion: storage.StorageV3, manifestPath: storagev2.MarshalManifestPath("files/insert_log/2/1/4", storagev2.ManifestEarliest)},
		{name: "v3_malformed_manifest", id: 5, storageVersion: storage.StorageV3, manifestPath: "manifest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mismatchKV := newCatalogCompactionTargetMemoryKV()
			mismatchCatalog := NewCatalog(mismatchKV, "")
			textPrefix := metautil.BuildTextIndexPrefix("files", 10, 2, 2, 1, tc.id, 100)
			seg := &datapb.SegmentInfo{
				ID: tc.id, CollectionID: 2, PartitionID: 1, State: commonpb.SegmentState_Flushed,
				StorageVersion: tc.storageVersion, ManifestPath: tc.manifestPath,
				TextStatsLogs: map[int64]*datapb.TextIndexStats{
					100: {FieldID: 100, BuildID: 10, Version: 2, Files: []string{textPrefix + "/index.bin"}},
				},
				JsonKeyStats: map[int64]*datapb.JsonKeyStats{
					101: {FieldID: 101, Files: []string{"files/json_stats/3/10/2/2/1/1/101/shredding_data/data.parquet"}},
				},
			}
			require.NoError(t, mismatchCatalog.Update(ctx, metastore.UpdateSegment(seg)))
			loadedMismatch, err := metastore.ListSegments(ctx, mismatchCatalog, 2, "files")
			require.NoError(t, err)
			require.Len(t, loadedMismatch, 1)
			assert.Equal(t, []string{textPrefix + "/index.bin"}, loadedMismatch[0].GetTextStatsLogs()[100].GetFiles())
			assert.Equal(t, []string{"shredding_data/data.parquet"}, loadedMismatch[0].GetJsonKeyStats()[101].GetFiles())
		})
	}
}

func TestSegmentModelTypes_SkipsManifestDecodeWhenNoStatsFiles(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(kv, "")

	committedManifest := storagev2.MarshalManifestPath("files/insert_log/2/1/99", 1)
	var decodeCalls atomic.Int32
	patch := mockey.Mock(storagev2.CommittedManifestBasePath).To(func(desc string) (string, bool) {
		decodeCalls.Add(1)
		if desc == committedManifest {
			return "files/insert_log/2/1/99", true
		}
		return "", false
	}).Build()
	defer patch.UnPatch()

	seg := &datapb.SegmentInfo{
		ID: 99, CollectionID: 2, PartitionID: 1, State: commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3, ManifestPath: committedManifest,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {FieldID: 100, BuildID: 10, Version: 2},
		},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			101: {FieldID: 101, BuildID: 20, Version: 3, JsonKeyStatsDataFormat: 3},
		},
	}

	require.NoError(t, catalog.Update(ctx, metastore.UpdateSegment(seg)))
	loaded, err := metastore.ListSegments(ctx, catalog, 2, "files")
	require.NoError(t, err)
	require.Len(t, loaded, 1)
	assert.EqualValues(t, 0, decodeCalls.Load(), "V3 segment with no stats Files must skip manifest decode across Marshal, Unmarshal, and ListSegments")
}

func TestSegmentModelTypes_V3LegacyExternalStatsFilesPreserved(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(kv, "")

	const base = "files/insert_log/2/1/77"
	committedManifest := storagev2.MarshalManifestPath(base, 2)
	legacyTextFile := metautil.BuildTextIndexPrefix("files", 10, 2, 2, 1, 77, 100) + "/index.bin"
	legacyJSONFile := metautil.BuildJSONKeyStatsPrefix("files", 3, 20, 2, 2, 1, 77, 101) + "/meta.json"

	// Contrast: segment 77 carries legacy external non-manifest paths; segment 78 carries manifest-owned paths.
	legacySeg := &datapb.SegmentInfo{
		ID: 77, CollectionID: 2, PartitionID: 1, State: commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3, ManifestPath: committedManifest,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {FieldID: 100, BuildID: 10, Version: 2, Files: []string{legacyTextFile}},
		},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			101: {FieldID: 101, BuildID: 20, Version: 2, JsonKeyStatsDataFormat: 3, Files: []string{legacyJSONFile}},
		},
	}
	nativeBase := "files/insert_log/2/1/78"
	nativeManifest := storagev2.MarshalManifestPath(nativeBase, 2)
	nativeSeg := &datapb.SegmentInfo{
		ID: 78, CollectionID: 2, PartitionID: 1, State: commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3, ManifestPath: nativeManifest,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {FieldID: 100, BuildID: 11, Version: 2, Files: []string{nativeBase + "/_stats/text_index.100/index.bin"}},
		},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			101: {FieldID: 101, BuildID: 21, Version: 2, JsonKeyStatsDataFormat: 3, Files: []string{"shared_key_index/0"}},
		},
	}

	require.NoError(t, catalog.Update(ctx, metastore.UpdateSegment(legacySeg), metastore.UpdateSegment(nativeSeg)))
	loaded, err := metastore.ListSegments(ctx, catalog, 2, "files")
	require.NoError(t, err)
	require.Len(t, loaded, 2)

	byID := map[int64]*datapb.SegmentInfo{}
	for _, s := range loaded {
		byID[s.GetID()] = s
	}

	// Legacy external paths survive Marshal/Unmarshal/ListSegments and force Avro fallback in CanInlineV3Segment.
	require.Equal(t, []string{legacyTextFile}, byID[77].GetTextStatsLogs()[100].GetFiles())
	require.Equal(t, []string{legacyJSONFile}, byID[77].GetJsonKeyStats()[101].GetFiles())
	assert.False(t, snapshotformat.CanInlineV3Segment(&datapb.SegmentDescription{
		SegmentId:         77,
		StorageVersion:    storage.StorageV3,
		SegmentLevel:      datapb.SegmentLevel_L1,
		ManifestPath:      committedManifest,
		ManifestHasIndex:  proto.Bool(true),
		TextIndexFiles:    byID[77].GetTextStatsLogs(),
		JsonKeyIndexFiles: byID[77].GetJsonKeyStats(),
	}))

	// Manifest-owned paths are cleared to nil and inline cleanly in CanInlineV3Segment.
	require.Empty(t, byID[78].GetTextStatsLogs()[100].GetFiles())
	require.Empty(t, byID[78].GetJsonKeyStats()[101].GetFiles())
	assert.True(t, snapshotformat.CanInlineV3Segment(&datapb.SegmentDescription{
		SegmentId:         78,
		StorageVersion:    storage.StorageV3,
		SegmentLevel:      datapb.SegmentLevel_L1,
		ManifestPath:      nativeManifest,
		ManifestHasIndex:  proto.Bool(true),
		TextIndexFiles:    byID[78].GetTextStatsLogs(),
		JsonKeyIndexFiles: byID[78].GetJsonKeyStats(),
	}))
}

func TestSegmentModelTypes_V3BaselineLegacyBareTextBasenameReloadPreservesAvroFallback(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(kv, "")

	const base = "files/insert_log/2/1/88"
	committedManifest := storagev2.MarshalManifestPath(base, 3)
	expectedExpanded := metautil.BuildTextIndexPrefix("files", 10, 2, 2, 1, 88, 100) + "/index.bin"

	// Baseline 964fae3506 persisted external files/text_log/.../index.bin via
	// ExtractTextLogFilenames as bare basename "index.bin" in KV bytes.
	baselineKVRecord := &datapb.SegmentInfo{
		ID: 88, CollectionID: 2, PartitionID: 1, State: commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3, ManifestPath: committedManifest,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {FieldID: 100, BuildID: 10, Version: 2, Files: []string{"index.bin"}},
		},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			101: {FieldID: 101, BuildID: 20, Version: 2, JsonKeyStatsDataFormat: 3, Files: []string{"shared_key_index/0"}},
		},
	}
	raw, err := proto.Marshal(baselineKVRecord)
	require.NoError(t, err)
	require.NoError(t, kv.Save(ctx, "datacoord-meta/s/2/1/88", string(raw)))

	// Unmarshal must NOT clear bare "index.bin", and ListSegments must expand it
	// back to files/text_log/10/2/2/1/88/100/index.bin while V3-relative JSON
	// stats still clear to nil.
	loaded, err := metastore.ListSegments(ctx, catalog, 2, "files")
	require.NoError(t, err)
	require.Len(t, loaded, 1)
	assert.Equal(t, []string{expectedExpanded}, loaded[0].GetTextStatsLogs()[100].GetFiles())
	assert.Empty(t, loaded[0].GetJsonKeyStats()[101].GetFiles())

	// Passing through real metacache normalization keeps the expanded external
	// text path intact, so CanInlineV3Segment rejects inline and falls back to Avro.
	ms := metacache.NewMetaStore(nil)
	ms.PutSegment(loaded[0])
	cached, ok := ms.GetSegment(88)
	require.True(t, ok)
	assert.Equal(t, []string{expectedExpanded}, cached.GetTextStatsLogs()[100].GetFiles())
	assert.False(t, snapshotformat.CanInlineV3Segment(&datapb.SegmentDescription{
		SegmentId:         88,
		StorageVersion:    storage.StorageV3,
		SegmentLevel:      datapb.SegmentLevel_L1,
		ManifestPath:      committedManifest,
		ManifestHasIndex:  proto.Bool(true),
		TextIndexFiles:    cached.GetTextStatsLogs(),
		JsonKeyIndexFiles: cached.GetJsonKeyStats(),
	}))

	// Contrast: native V3 manifest-owned path with the same basename clears on
	// Marshal/reload and inlines cleanly in CanInlineV3Segment.
	nativeBase := "files/insert_log/2/1/89"
	nativeManifest := storagev2.MarshalManifestPath(nativeBase, 3)
	nativeSeg := &datapb.SegmentInfo{
		ID: 89, CollectionID: 2, PartitionID: 1, State: commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3, ManifestPath: nativeManifest,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {FieldID: 100, BuildID: 11, Version: 2, Files: []string{nativeBase + "/_stats/text_index.100/index.bin"}},
		},
	}
	require.NoError(t, catalog.Update(ctx, metastore.UpdateSegment(nativeSeg)))
	reloaded, err := metastore.ListSegments(ctx, catalog, 2, "files")
	require.NoError(t, err)
	var gotNative *datapb.SegmentInfo
	for _, s := range reloaded {
		if s.GetID() == 89 {
			gotNative = s
		}
	}
	require.NotNil(t, gotNative)
	assert.Empty(t, gotNative.GetTextStatsLogs()[100].GetFiles())
	assert.True(t, snapshotformat.CanInlineV3Segment(&datapb.SegmentDescription{
		SegmentId:        89,
		StorageVersion:   storage.StorageV3,
		SegmentLevel:     datapb.SegmentLevel_L1,
		ManifestPath:     nativeManifest,
		ManifestHasIndex: proto.Bool(true),
		TextIndexFiles:   gotNative.GetTextStatsLogs(),
	}))
}
