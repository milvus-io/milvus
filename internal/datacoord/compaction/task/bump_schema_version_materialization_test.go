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

package task

import (
	"context"
	"path"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	materializationSegmentID = int64(500)
	materializationOutputFID = int64(102)
	materializationPlanID    = int64(7001)
)

func newMaterializationTask(mt *meta.Meta, compactionTaskMeta *CompactionTaskMeta, schemaVersion int32) *BumpSchemaVersionTask {
	return NewBumpSchemaVersionTask(&datapb.CompactionTask{
		PlanID:        materializationPlanID,
		CollectionID:  1,
		PartitionID:   10,
		Type:          datapb.CompactionType_BumpSchemaVersionCompaction,
		Schema:        &schemapb.CollectionSchema{Version: schemaVersion},
		InputSegments: []int64{materializationSegmentID},
	}, nil, mt, compactionTaskMeta, nil)
}

func addMaterializationSegment(t *testing.T, mt *meta.Meta, manifestPath string, schemaVersion int32, opts ...func(*datapb.SegmentInfo)) {
	info := &datapb.SegmentInfo{
		ID:             materializationSegmentID,
		CollectionID:   1,
		PartitionID:    10,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   manifestPath,
		SchemaVersion:  schemaVersion,
	}
	for _, opt := range opts {
		opt(info)
	}
	require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(info)))
}

// materializationResult builds an in-place materialization result: one segment
// carrying the manifest delta (column-group descriptors), the InsertLogs that
// map the new column group onto SegmentInfo.Binlogs, and the footprint Stats
// increment.
func materializationResult(stats *datapb.Statistics) *datapb.CompactionPlanResult {
	return &datapb.CompactionPlanResult{
		PlanID: materializationPlanID,
		State:  datapb.CompactionTaskState_completed,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:  materializationSegmentID,
			NumOfRows:  3,
			InsertLogs: []*datapb.FieldBinlog{{FieldID: materializationOutputFID, Binlogs: []*datapb.Binlog{{LogID: 9001, EntriesNum: 3}}}},
			Stats:      stats,
			ManifestDelta: &datapb.SegmentManifestDelta{
				ColumnGroups: []*datapb.ManifestColumnGroup{{
					Columns: []string{"sparse"},
					Format:  "parquet",
					Files:   []*datapb.ManifestColumnGroupFile{{Path: "cg/9001", StartIndex: 0, EndIndex: 3}},
				}},
			},
		}},
	}
}

func TestIsMaterializationResult(t *testing.T) {
	delta := &datapb.SegmentManifestDelta{ColumnGroups: []*datapb.ManifestColumnGroup{{Format: "parquet"}}}
	seg := func(d *datapb.SegmentManifestDelta) *datapb.CompactionSegment {
		return &datapb.CompactionSegment{SegmentID: 1, ManifestDelta: d}
	}

	assert.True(t, isMaterializationResult(&datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{seg(delta)}}))
	// No manifest delta -> version-bump-only / full-rewrite, adopted through
	// CompleteCompactionMutation.
	assert.False(t, isMaterializationResult(&datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{seg(nil)}}))
	// A full rewrite produces a fresh segment but never a manifest delta; more
	// than one segment is never in-place.
	assert.False(t, isMaterializationResult(&datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{seg(delta), seg(delta)}}))
	assert.False(t, isMaterializationResult(&datapb.CompactionPlanResult{}))
}

func TestCommitBumpV3MaterializationHappyPath(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/500"
	currentManifest := packed.MarshalManifestPath(basePath, 5)
	newManifest := packed.MarshalManifestPath(basePath, 6)

	mt, dm, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	addMaterializationSegment(t, mt, currentManifest, 3)

	// DataCoord must run the loon transaction on the segment's CURRENT manifest
	// (version 5), not on the datanode's plan-time base, and stage the shipped
	// column-group descriptors.
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			assert.Equal(t, currentManifest, baseManifest)
			require.Len(t, updates.ColumnGroups, 1)
			assert.Equal(t, "parquet", updates.ColumnGroups[0].Format)
			require.Len(t, updates.ColumnGroups[0].Files, 1)
			assert.Equal(t, "cg/9001", updates.ColumnGroups[0].Files[0].Path)
			return meta.MockManifestUpdateResult(newManifest, updates), nil
		},
	).Build()
	defer commit.UnPatch()

	task := newMaterializationTask(mt, dm.compactionTaskMeta, 7)
	ids, err := task.commitBumpV3Materialization(context.Background(), materializationResult(&datapb.Statistics{
		InsertBinlogSize:  256,
		InsertBinlogCount: 1,
		StatsBinlogSize:   64,
	}))
	require.NoError(t, err)
	require.Equal(t, []UniqueID{materializationSegmentID}, ids)

	updated := mt.GetSegment(context.Background(), materializationSegmentID)
	require.NotNil(t, updated)
	// Manifest pointer advanced to the freshly committed revision.
	assert.Equal(t, newManifest, updated.GetManifestPath())
	// Schema version advanced to the task target.
	assert.EqualValues(t, 7, updated.GetSchemaVersion())
	// The new column group is registered so the materialized field is indexable.
	var found bool
	for _, fb := range updated.GetBinlogs() {
		if fb.GetFieldID() == materializationOutputFID {
			found = true
		}
	}
	assert.True(t, found, "materialized output column group must be merged into Binlogs")
	// The footprint increment is folded onto the segment's Stats.
	assert.EqualValues(t, 256, updated.GetStats().GetInsertBinlogSize())
	assert.EqualValues(t, 1, updated.GetStats().GetInsertBinlogCount())
	assert.EqualValues(t, 64, updated.GetStats().GetStatsBinlogSize())
}

func TestCommitBumpV3MaterializationReplayShortCircuits(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/500"
	currentManifest := packed.MarshalManifestPath(basePath, 5)

	mt, dm, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	// Segment already carries the target schema version: a prior attempt
	// committed and persisted. This is the restart-safe replay guard — it must
	// hold even though a recovered V3 segment's in-memory Binlogs are empty.
	addMaterializationSegment(t, mt, currentManifest, 7)

	called := false
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig, *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			called = true
			return meta.MockManifestUpdateResult("", nil), nil
		},
	).Build()
	defer commit.UnPatch()

	task := newMaterializationTask(mt, dm.compactionTaskMeta, 7)
	ids, err := task.commitBumpV3Materialization(context.Background(), materializationResult(nil))
	require.NoError(t, err)
	require.Equal(t, []UniqueID{materializationSegmentID}, ids)
	assert.False(t, called, "replay must short-circuit before any manifest transaction")
	assert.Equal(t, currentManifest, mt.GetSegment(context.Background(), materializationSegmentID).GetManifestPath())
}

func TestCommitBumpV3MaterializationRejectsStaleSchemaVersion(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/500"
	mt, dm, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	// Segment schema version is newer than this task's target: a newer bump
	// already superseded it.
	addMaterializationSegment(t, mt, packed.MarshalManifestPath(basePath, 5), 9)

	task := newMaterializationTask(mt, dm.compactionTaskMeta, 7)
	_, err = task.commitBumpV3Materialization(context.Background(), materializationResult(nil))
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
}

func TestCommitBumpV3MaterializationSegmentNotFound(t *testing.T) {
	mt, dm, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	task := newMaterializationTask(mt, dm.compactionTaskMeta, 7)
	_, err = task.commitBumpV3Materialization(context.Background(), materializationResult(nil))
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrSegmentNotFound)
}

func TestCommitBumpV3MaterializationRequiresPublishedV3Manifest(t *testing.T) {
	mt, dm, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	// StorageV3 but no manifest path published yet.
	addMaterializationSegment(t, mt, "", 3)
	task := newMaterializationTask(mt, dm.compactionTaskMeta, 7)
	_, err = task.commitBumpV3Materialization(context.Background(), materializationResult(nil))
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestCommitBumpV3MaterializationRejectsInvisibleSegment(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/500"
	mt, dm, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	addMaterializationSegment(t, mt, packed.MarshalManifestPath(basePath, 5), 3, func(info *datapb.SegmentInfo) {
		info.IsInvisible = true
	})
	task := newMaterializationTask(mt, dm.compactionTaskMeta, 7)
	_, err = task.commitBumpV3Materialization(context.Background(), materializationResult(nil))
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
}

func TestCommitBumpV3MaterializationRequiresManifestDelta(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/500"
	mt, dm, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	addMaterializationSegment(t, mt, packed.MarshalManifestPath(basePath, 5), 3)
	task := newMaterializationTask(mt, dm.compactionTaskMeta, 7)

	result := materializationResult(nil)
	result.Segments[0].ManifestDelta = &datapb.SegmentManifestDelta{} // empty column groups
	_, err = task.commitBumpV3Materialization(context.Background(), result)
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
}

func TestUpdateBumpSchemaVersionMaterializationOperatorApplies(t *testing.T) {
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	addMaterializationSegment(t, mt, packed.MarshalManifestPath("/tmp/milvus/insert_log/1/10/500", 5), 3, func(info *datapb.SegmentInfo) {
		info.Binlogs = []*datapb.FieldBinlog{{FieldID: 100, ChildFields: []int64{100}, Binlogs: []*datapb.Binlog{{LogID: 1}}}}
	})

	newGroups := []*datapb.FieldBinlog{{FieldID: materializationOutputFID, ChildFields: []int64{materializationOutputFID}, Binlogs: []*datapb.Binlog{{LogID: 9001}}}}
	err = mt.UpdateSegmentsInfo(context.Background(), meta.UpdateBumpSchemaVersionMaterializationOperator(
		materializationSegmentID, &schemapb.CollectionSchema{Version: 7}, &datapb.CompactionSegment{InsertLogs: newGroups, Stats: &datapb.Statistics{InsertBinlogSize: 100}},
	))
	require.NoError(t, err)

	updated := mt.GetSegment(context.Background(), materializationSegmentID)
	fieldIDs := make([]int64, 0, len(updated.GetBinlogs()))
	for _, fb := range updated.GetBinlogs() {
		fieldIDs = append(fieldIDs, fb.GetFieldID())
	}
	assert.ElementsMatch(t, []int64{100, materializationOutputFID}, fieldIDs)
	assert.EqualValues(t, 7, updated.GetSchemaVersion())
	assert.EqualValues(t, 100, updated.GetStats().GetInsertBinlogSize())
	// Binlogs changed, so querynodes with the segment loaded must Reopen.
	assert.EqualValues(t, 1, updated.GetDataVersion())
}

func TestUpdateBumpSchemaVersionMaterializationOperatorNeverRegressesSchemaVersion(t *testing.T) {
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	addMaterializationSegment(t, mt, packed.MarshalManifestPath("/tmp/milvus/insert_log/1/10/500", 5), 9)

	err = mt.UpdateSegmentsInfo(context.Background(), meta.UpdateBumpSchemaVersionMaterializationOperator(
		materializationSegmentID, &schemapb.CollectionSchema{Version: 7}, nil,
	))
	require.NoError(t, err)
	assert.EqualValues(t, 9, mt.GetSegment(context.Background(), materializationSegmentID).GetSchemaVersion())
}

func TestUpdateBumpSchemaVersionMaterializationOperatorRejectsDroppedGroups(t *testing.T) {
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	addMaterializationSegment(t, mt, packed.MarshalManifestPath("/tmp/milvus/insert_log/1/10/500", 5), 3, func(info *datapb.SegmentInfo) {
		// Existing group 200's only child field is 102.
		info.Binlogs = []*datapb.FieldBinlog{{FieldID: 200, ChildFields: []int64{materializationOutputFID}, Binlogs: []*datapb.Binlog{{LogID: 1}}}}
	})

	// The new group claims child field 102, which would empty group 200.
	// Materialization only ever ADDS output-field groups, so this must be refused
	// rather than silently orphan a pre-existing group's data.
	newGroups := []*datapb.FieldBinlog{{FieldID: materializationOutputFID, ChildFields: []int64{materializationOutputFID}, Binlogs: []*datapb.Binlog{{LogID: 9001}}}}
	err = mt.UpdateSegmentsInfo(context.Background(), meta.UpdateBumpSchemaVersionMaterializationOperator(
		materializationSegmentID, &schemapb.CollectionSchema{Version: 7}, &datapb.CompactionSegment{InsertLogs: newGroups},
	))
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestUpdateBumpSchemaVersionMaterializationConflictRejectedAfterV3Normalization(t *testing.T) {
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	nativeSchema := &schemapb.CollectionSchema{
		Name:    "native_materialization",
		Version: 7,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: materializationOutputFID, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{ID: 1, Schema: nativeSchema})

	addMaterializationSegment(t, mt, packed.MarshalManifestPath("/tmp/milvus/insert_log/1/10/500", 5), 3, func(info *datapb.SegmentInfo) {
		info.Binlogs = []*datapb.FieldBinlog{{FieldID: 200, ChildFields: []int64{materializationOutputFID}, Binlogs: []*datapb.Binlog{{LogID: 1, MemorySize: 512}}}}
		info.Stats = &datapb.Statistics{
			InsertBinlogSize:  512,
			InsertBinlogCount: 1,
			LoadResource: &datapb.LoadResourceStatistics{
				ColumnGroups: []*datapb.ColumnGroupStatistics{
					{GroupId: 200, FieldIds: []int64{materializationOutputFID}, MemorySize: 512},
				},
			},
		}
	})
	stored := mt.GetSegment(context.Background(), materializationSegmentID)
	require.NotNil(t, stored)
	require.Empty(t, stored.GetBinlogs(), "V3 normalization must clear cached Binlogs for native collection")

	// Even with cached Binlogs cleared, claiming sole child field 102 from
	// existing group 200 must still be rejected via Stats.LoadResource.ColumnGroups.
	newGroups := []*datapb.FieldBinlog{{FieldID: materializationOutputFID, ChildFields: []int64{materializationOutputFID}, Binlogs: []*datapb.Binlog{{LogID: 9001, MemorySize: 256}}}}
	err = mt.UpdateSegmentsInfo(context.Background(), meta.UpdateBumpSchemaVersionMaterializationOperator(
		materializationSegmentID, nativeSchema, &datapb.CompactionSegment{InsertLogs: newGroups},
	))
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestCommitBumpSchemaDrop(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	dir := t.TempDir()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() { pt.Reset(pt.CommonCfg.StorageType.Key); pt.Reset(pt.LocalStorageCfg.Path.Key) })
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	for _, mode := range []string{"metadata", "rewrite", "late LOB"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			mt, dm, err := newMemoryMetaWithCompactionTask(t)
			require.NoError(t, err)
			base := path.Join(dir, mode, "insert_log/1/10/500")
			group := func(file string, cols ...string) packed.ColumnGroupEntry {
				return packed.ColumnGroupEntry{Columns: cols, Format: "parquet", Files: []packed.ColumnGroupFileEntry{{Path: path.Join(base, file), EndIndex: 3}}}
			}
			source, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{
				ColumnGroups: []packed.ColumnGroupEntry{group("pk", "100"), group("shared", "101", "102"), group("retired", "103")},
				Stats: []packed.StatEntry{
					{Key: "bm25.103", Files: []string{path.Join(base, "_stats/bm25.103/1")}, Metadata: map[string]string{"memory_size": "9"}},
					{Key: "text_index.101", Files: []string{path.Join(base, "_stats/text_index.101/1")}},
					{Key: "json_stats.102", Files: []string{path.Join(base, "_stats/json_stats.102/1")}},
					{Key: "bloom_filter.100", Files: []string{path.Join(base, "_stats/bloom_filter.100/2")}},
				},
			})
			require.NoError(t, err)
			// Index completion advances the manifest after the worker took its
			// snapshot. The drop must carry forward the new survivor index.
			manifest, err := packed.CommitManifestUpdates(source, cfg, &packed.ManifestUpdates{
				Indexes: []packed.ManifestIndexInfo{
					{ColumnName: "101", IndexName: "keep", IndexType: "INVERTED", FieldID: 101, IndexID: 10, BuildID: 501, IndexVersion: 1, Path: "501/1", NumRows: 3, IndexFileKeys: []string{"0"}},
					{ColumnName: "102", IndexName: "drop", IndexType: "INVERTED", FieldID: 102, IndexID: 11, BuildID: 502, IndexVersion: 1, Path: "502/1", NumRows: 3, IndexFileKeys: []string{"0"}},
				},
			})
			require.NoError(t, err)
			original, err := packed.GetManifestIndexInfos(manifest, cfg)
			require.NoError(t, err)
			require.Len(t, original, 2)
			if mode == "late LOB" {
				manifest, err = packed.AddLobFilesToTransaction(manifest, cfg, []packed.LobFileInfo{{
					Path: path.Join(path.Dir(base), "lobs/102/_data/text.vortex"), FieldID: 102, TotalRows: 3, ValidRows: 3, TotalBytes: 512,
				}})
				require.NoError(t, err)
			}
			addMaterializationSegment(t, mt, manifest, 3, func(info *datapb.SegmentInfo) {
				info.NumOfRows = 3
				info.DataVersion = 4
				info.Level = datapb.SegmentLevel_L1
				info.Stats = &datapb.Statistics{
					InsertBinlogSize: 90, InsertBinlogCount: 3, StatsBinlogSize: 14, DeltaBinlogSize: 13, DeleteNumRows: 1,
					NullCounts: map[int64]int64{101: 1, 102: 2, 103: 3},
					LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{100}, MemorySize: 20},
						{GroupId: 1, FieldIds: []int64{101, 102}, MemorySize: 40},
						{GroupId: 2, FieldIds: []int64{103}, MemorySize: 30},
					}},
				}
			})
			task := newMaterializationTask(mt, dm.compactionTaskMeta, 7)
			task.GetTaskProto().Schema.Fields = []*schemapb.FieldSchema{{FieldID: 100, IsPrimaryKey: true}, {FieldID: 101, Nullable: true}}
			delta := &datapb.SegmentManifestDelta{DroppedFieldIds: []int64{102, 103}}
			seg := &datapb.CompactionSegment{SegmentID: materializationSegmentID, NumOfRows: 3, BaseManifest: source, ManifestDelta: delta}
			wantSize := int64(60)
			if mode == "rewrite" {
				delta.ColumnGroups = packed.ColumnGroupEntriesToProto([]packed.ColumnGroupEntry{group("rewritten", "101")})
				seg.Stats = &datapb.Statistics{
					// A worker from before the upgrade may still report logical sizes.
					FieldLogicalSizes: &datapb.FieldLogicalSizes{Version: 1, RowCount: 3}, //nolint:staticcheck
					InsertBinlogCount: 1, InsertBinlogSize: 15, NullCounts: map[int64]int64{101: 1},
					LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 101, FieldIds: []int64{101}, MemorySize: 15}}},
				}
				wantSize = 35
			}
			result := &datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{seg}}
			// A prepared DataView alone cannot retire a publicly readable field.
			// Exercise both top-level fields and children of an array of structs.
			mt.DataViewManager = dataview.NewManager(datacoordkv.NewCatalog(meta.NewMetaMemoryKV(), ""), nil)
			_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 1, SchemaVersion: 7, VChannels: []string{"v1"}})
			require.NoError(t, err)
			public := &schemapb.CollectionSchema{Version: 6, Fields: task.GetTaskProto().GetSchema().GetFields()}
			if mode == "rewrite" {
				public.StructArrayFields = []*schemapb.StructArrayFieldSchema{{Fields: []*schemapb.FieldSchema{{FieldID: 103}}}}
			} else {
				public.Fields = append(public.Fields, &schemapb.FieldSchema{FieldID: 102, Nullable: true})
			}
			mt.MetaStore.PutCollection(&meta.CollectionInfo{ID: 1, Schema: public})
			_, err = task.commitBumpV3Materialization(ctx, result)
			require.ErrorIs(t, err, merr.ErrServiceNotReady)
			require.Equal(t, manifest, mt.GetSegment(ctx, materializationSegmentID).GetManifestPath())
			require.EqualValues(t, 3, mt.GetSegment(ctx, materializationSegmentID).GetSchemaVersion())
			mt.MetaStore.PutCollection(&meta.CollectionInfo{ID: 1, Schema: task.GetTaskProto().GetSchema()})
			if mode == "late LOB" {
				_, err = task.commitBumpV3Materialization(ctx, result)
				require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
				require.ErrorContains(t, err, "external LOBs")
				require.Equal(t, manifest, mt.GetSegment(ctx, materializationSegmentID).GetManifestPath())
				return
			}
			for range 2 {
				ids, err := task.commitBumpV3Materialization(ctx, result)
				require.NoError(t, err)
				require.Equal(t, []int64{materializationSegmentID}, ids)
			}
			current := mt.GetSegment(ctx, materializationSegmentID)
			require.EqualValues(t, 7, current.GetSchemaVersion())
			require.EqualValues(t, 5, current.GetDataVersion())
			stats := current.GetStats()
			require.Equal(t, wantSize, stats.GetInsertBinlogSize())
			require.Nil(t, stats.GetFieldLogicalSizes())             //nolint:staticcheck // deprecated statistics stay cleared
			require.Empty(t, current.GetFieldLogicalSizesManifest()) //nolint:staticcheck
			require.EqualValues(t, 2, stats.GetInsertBinlogCount())
			require.EqualValues(t, 13, stats.GetDeltaBinlogSize())
			require.EqualValues(t, 1, stats.GetDeleteNumRows())
			require.Equal(t, map[int64]int64{101: 1}, stats.GetNullCounts())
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
			indexes, err := packed.GetManifestIndexInfos(current.GetManifestPath(), cfg)
			require.NoError(t, err)
			require.Len(t, indexes, 1)
			require.EqualValues(t, 501, indexes[0].BuildID)
			require.Contains(t, original, indexes[0])
			ids, err := packed.GetManifestFieldIDs(current.GetManifestPath(), cfg)
			require.NoError(t, err)
			require.Equal(t, map[int64]struct{}{100: {}, 101: {}}, ids)
		})
	}
}
