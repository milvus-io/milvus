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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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

func TestCommitBumpV3MaterializationWithGlobalDiff(t *testing.T) {
	previousGate := Params.DataCoordCfg.EnableGlobalStats.SwapTempValue("true")
	t.Cleanup(func() { Params.DataCoordCfg.EnableGlobalStats.SwapTempValue(previousGate) })
	ctx := t.Context()
	mt, dm, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	task := newMaterializationTask(mt, dm.compactionTaskMeta, 7)
	schema := meta.GlobalStatsTestSchema(materializationOutputFID)
	schema.Version = 7
	task.GetTaskProto().Schema = schema
	task.GetTaskProto().Channel = "channel"
	mt.MetaStore.PutCollection(&meta.CollectionInfo{ID: 1, Partitions: []int64{10}})
	base := "/tmp/milvus/insert_log/1/10/500"
	current, next := packed.MarshalManifestPath(base, 5), packed.MarshalManifestPath(base, 6)
	addMaterializationSegment(t, mt, current, 3, func(s *datapb.SegmentInfo) { s.InsertChannel = "channel" })
	commits := 0
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, _ string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			commits++
			return meta.MockManifestUpdateResult(next, updates), nil
		}).Build()
	defer commit.UnPatch()
	result := materializationResult(&datapb.Statistics{InsertBinlogSize: 256})
	result.GlobalStats = []*datapb.GlobalStatsDelta{{FieldId: materializationOutputFID, TargetGlobalIds: []int64{1}, Format: model.GlobalStatsFormatMap, FileIds: []int64{9002}}}

	// Global preparation fails until the field is registered. The new column must remain unpublished.
	_, err = task.commitBumpV3Materialization(ctx, result)
	require.ErrorContains(t, err, "invalid or duplicate Global stats result target")
	require.Equal(t, current, mt.GetSegment(ctx, materializationSegmentID).GetManifestPath())
	require.EqualValues(t, 3, mt.GetSegment(ctx, materializationSegmentID).GetSchemaVersion())
	// The published manifest predates the field being materialized.
	manifestStats := mockey.Mock(packed.GetManifestStats).Return(map[string]packed.ManifestStat{}, nil).Build()
	defer manifestStats.UnPatch()
	manifestFields := mockey.Mock(packed.GetManifestFieldIDs).Return(map[int64]struct{}{}, nil).Build()
	defer manifestFields.UnPatch()
	_, err = mt.EnsureGlobalStats(1, []string{"channel"}, schema)
	require.NoError(t, err)
	for range 2 {
		ids, err := task.commitBumpV3Materialization(ctx, result)
		require.NoError(t, err)
		require.Equal(t, []int64{materializationSegmentID}, ids)
	}
	require.Equal(t, 2, commits, "the successful retry is followed by a replay without manifest I/O")
	segment := mt.GetSegment(ctx, materializationSegmentID)
	require.Equal(t, next, segment.GetManifestPath())
	require.EqualValues(t, 7, segment.GetSchemaVersion())
	require.EqualValues(t, 256, segment.GetStats().GetInsertBinlogSize())
	globals, err := metastore.ListGlobalStats(ctx, mt.Catalog)
	require.NoError(t, err)
	require.Len(t, globals, 1)
	require.EqualValues(t, 1, globals[0].Version)
	require.Len(t, globals[0].Partitions, 1)
	require.Equal(t, []int64{9002}, globals[0].Partitions[0].Diffs[model.GlobalStatsCompaction][materializationPlanID].FileIDs)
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
