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

package bulkimport

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestValidateImportResults(t *testing.T) {
	results := []*datapb.ImportTaskV3Result{{
		Rows: 10, Statistics: &datapb.Statistics{TimestampFrom: 1, TimestampTo: 100},
	}}
	require.NoError(t, validateImportResults(results, 1))
	results[0].Statistics.TimestampFrom = 101
	require.Error(t, validateImportResults(results, 1))
}

func TestApplyImportResultToPreallocatedSegment(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, 1, 4)
	require.NoError(t, err)

	results := []*datapb.ImportTaskV3Result{{
		Rows: 10, Statistics: &datapb.Statistics{TimestampFrom: 1, TimestampTo: 100},
	}}
	require.NoError(t, applyImportResults(ctx, mt, 2, 4, []int64{100}, true, results))

	segment := mt.GetSegment(ctx, 100)
	require.Equal(t, commonpb.SegmentState_Flushed, segment.GetState())
	require.True(t, segment.GetIsImporting())
	require.False(t, segment.GetIsInvisible())
	require.Equal(t, int64(10), segment.GetNumOfRows())
}

// TestApplyImportResultsZeroRowDropsPlaceholderAtAcceptance pins that a
// zero-row result drops the preallocated placeholder at acceptance instead of
// leaving it Importing for worker-drop cleanup, and that replaying the same
// result (crash between acceptance and the task Completed marker) is a no-op.
func TestApplyImportResultsZeroRowDropsPlaceholderAtAcceptance(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, 1, 4)
	require.NoError(t, err)
	require.Equal(t, commonpb.SegmentState_Importing, mt.GetSegment(ctx, 100).GetState())

	results := []*datapb.ImportTaskV3Result{{Rows: 0}}
	require.NoError(t, applyImportResults(ctx, mt, 2, 4, []int64{100}, true, results))
	require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 100).GetState())

	// Replay: already-Dropped passes validation and the drop is skipped.
	require.NoError(t, applyImportResults(ctx, mt, 2, 4, []int64{100}, true, results))
	require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 100).GetState())
}

// TestApplyImportResultsCompressesStorageV2Binlogs pins that StorageV2 writer
// results (LogPath set, LogID zero) are compressed before persistence; the
// catalog rejects zero LogIDs and stored LogPaths, so without compression the
// update below would fail.
func TestApplyImportResultsCompressesStorageV2Binlogs(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, storage.StorageV2, 4)
	require.NoError(t, err)

	results := []*datapb.ImportTaskV3Result{{
		Rows:       10,
		Statistics: &datapb.Statistics{TimestampFrom: 1, TimestampTo: 100},
		InsertLogs: []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{
			LogPath: "files/insert_log/2/3/100/0/555", EntriesNum: 10,
		}}}},
		PkLog: &datapb.FieldBinlog{FieldID: 100, Binlogs: []*datapb.Binlog{{
			LogPath: "files/stats_log/2/3/100/100/666", EntriesNum: 10,
		}}},
	}}
	require.NoError(t, applyImportResults(ctx, mt, 2, 4, []int64{100}, true, results))

	segment := mt.GetSegment(ctx, 100)
	require.Equal(t, commonpb.SegmentState_Flushed, segment.GetState())
	require.Len(t, segment.GetBinlogs(), 1)
	require.Equal(t, int64(555), segment.GetBinlogs()[0].GetBinlogs()[0].GetLogID())
	require.Empty(t, segment.GetBinlogs()[0].GetBinlogs()[0].GetLogPath())
	require.Len(t, segment.GetStatslogs(), 1)
	require.Equal(t, int64(666), segment.GetStatslogs()[0].GetBinlogs()[0].GetLogID())
	require.Empty(t, segment.GetStatslogs()[0].GetBinlogs()[0].GetLogPath())
}

// TestValidateImportResultsRejectsInvalidResults pins the row-count and
// zero-row-with-output branches of the worker result contract: a negative row
// count, a result-count mismatch, and a zero-row segment that still carries any
// output are all data-integrity errors.
func TestValidateImportResultsRejectsInvalidResults(t *testing.T) {
	require.ErrorContains(t, validateImportResults(nil, 1), "segment count mismatch")
	require.ErrorContains(t, validateImportResults([]*datapb.ImportTaskV3Result{{Rows: -1}}, 1), "invalid import segment result")
	require.ErrorContains(t, validateImportResults([]*datapb.ImportTaskV3Result{{Rows: 0, Statistics: &datapb.Statistics{}}}, 1), "has output")
	require.ErrorContains(t, validateImportResults([]*datapb.ImportTaskV3Result{{Rows: 0, InsertLogs: []*datapb.FieldBinlog{{FieldID: 1}}}}, 1), "has output")
	require.ErrorContains(t, validateImportResults([]*datapb.ImportTaskV3Result{{Rows: 0, ManifestPath: "m"}}, 1), "has output")
	require.NoError(t, validateImportResults([]*datapb.ImportTaskV3Result{{Rows: 0}}, 1))
}

// TestApplyImportResultsRejectsInvalidSegmentStates drives the pre-acceptance
// per-segment guards through applyImportResults: a target that is not importing,
// a collection mismatch, and an Importing placeholder that already carries
// output must each abort the whole update batch.
func TestApplyImportResultsRejectsInvalidSegmentStates(t *testing.T) {
	ctx := context.Background()
	newResult := func() []*datapb.ImportTaskV3Result {
		return []*datapb.ImportTaskV3Result{{Rows: 10, Statistics: &datapb.Statistics{TimestampFrom: 1, TimestampTo: 100}}}
	}

	t.Run("segment not importing", func(t *testing.T) {
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, storage.StorageV2, 4)
		require.NoError(t, err)
		require.NoError(t, mt.UpdateSegmentsInfo(ctx, meta.UpdateIsImporting(100, false)))
		err = applyImportResults(ctx, mt, 2, 4, []int64{100}, true, newResult())
		require.ErrorContains(t, err, "is not importing")
	})

	t.Run("collection mismatch", func(t *testing.T) {
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, storage.StorageV2, 4)
		require.NoError(t, err)
		err = applyImportResults(ctx, mt, 999, 4, []int64{100}, true, newResult())
		require.ErrorContains(t, err, "collection mismatch")
		// The failed operator aborts the batch: nothing was persisted.
		require.Equal(t, commonpb.SegmentState_Importing, mt.GetSegment(ctx, 100).GetState())
	})

	t.Run("importing placeholder carries output", func(t *testing.T) {
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, storage.StorageV2, 4)
		require.NoError(t, err)
		require.NoError(t, mt.UpdateSegmentsInfo(ctx, meta.UpdateImportedRows(100, 5)))
		err = applyImportResults(ctx, mt, 2, 4, []int64{100}, true, newResult())
		require.ErrorContains(t, err, "contains unaccepted output")
	})
}

// TestApplyImportResultsRejectsReplayConflict pins the non-zero replay path
// (acceptedImportSegmentMatches): a byte-identical replay of an accepted result
// is a clean no-op, while a different non-zero result for the same Flushed
// segment is a conflict.
func TestApplyImportResultsRejectsReplayConflict(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, storage.StorageV2, 4)
	require.NoError(t, err)

	accepted := []*datapb.ImportTaskV3Result{{Rows: 10, Statistics: &datapb.Statistics{TimestampFrom: 1, TimestampTo: 100}}}
	require.NoError(t, applyImportResults(ctx, mt, 2, 4, []int64{100}, true, accepted))

	// Identical replay: acceptedImportSegmentMatches holds, nothing changes.
	require.NoError(t, applyImportResults(ctx, mt, 2, 4, []int64{100}, true, accepted))
	require.Equal(t, int64(10), mt.GetSegment(ctx, 100).GetNumOfRows())

	// A different non-zero result conflicts with the accepted projection.
	conflict := []*datapb.ImportTaskV3Result{{Rows: 20, Statistics: &datapb.Statistics{TimestampFrom: 1, TimestampTo: 200}}}
	require.ErrorContains(t, applyImportResults(ctx, mt, 2, 4, []int64{100}, true, conflict), "conflicts with segment")
	require.Equal(t, int64(10), mt.GetSegment(ctx, 100).GetNumOfRows())
}

func TestImportV3FieldLogicalSizes(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, storage.StorageV3, 4)
	require.NoError(t, err)
	sizes := &datapb.FieldLogicalSizes{Version: 1, RowCount: 10, Fields: map[int64]*datapb.FieldLogicalSize{101: {}, 102: {PayloadBytes: 40, ValidityBits: 10}}}
	results := []*datapb.ImportTaskV3Result{{Rows: 10, Statistics: &datapb.Statistics{FieldLogicalSizes: sizes}}}
	require.Error(t, validateImportResults(results, 1)) // no V3 manifest
	results[0].ManifestPath = "manifest"
	require.Error(t, validateImportResults(results, 1)) // opaque legacy pointer
	results[0].ManifestPath = `{"base_path":"files/insert_log/2/3/100","ver":1}`
	sizes.RowCount = 9
	require.Error(t, validateImportResults(results, 1))
	apply := func() error { return applyImportResults(ctx, mt, 2, 4, []int64{100}, true, results) }
	require.Error(t, apply())
	require.Equal(t, int64(0), mt.GetSegment(ctx, 100).GetNumOfRows())
	sizes.RowCount = 10
	require.NoError(t, validateImportResults(results, 1))
	require.NoError(t, apply())
	sizes.Fields = map[int64]*datapb.FieldLogicalSize{102: {PayloadBytes: 40, ValidityBits: 10}, 101: {}}
	require.NoError(t, apply())
	delete(sizes.Fields, 101)
	require.ErrorContains(t, apply(), "conflicts with segment")
	stored := mt.GetSegment(ctx, 100)
	require.Empty(t, stored.GetBinlogs())
	require.Contains(t, stored.GetStats().GetFieldLogicalSizes().GetFields(), int64(101))
	require.True(t, importV3SegmentStatsNonZero(&datapb.Statistics{FieldLogicalSizes: &datapb.FieldLogicalSizes{}}))
}

// TestApplyImportResultsReplayKeepsNullCounts pins that the coord keeps the
// null counts of an importing segment, so a replayed result that carries the
// zero count of a not-nullable field still matches the accepted segment. The
// commit that clears IsImporting prunes them.
func TestApplyImportResultsReplayKeepsNullCounts(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.AddCollection(&meta.CollectionInfo{ID: 2, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "n", DataType: schemapb.DataType_VarChar, Nullable: true},
	}}})
	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, storage.StorageV2, 4)
	require.NoError(t, err)

	accepted := []*datapb.ImportTaskV3Result{{Rows: 10, Statistics: &datapb.Statistics{
		TimestampFrom: 1, TimestampTo: 100, NullCounts: map[int64]int64{100: 0, 101: 3},
	}}}
	require.NoError(t, applyImportResults(ctx, mt, 2, 4, []int64{100}, true, accepted))
	require.Equal(t, map[int64]int64{100: 0, 101: 3}, mt.GetSegment(ctx, 100).GetStats().GetNullCounts())

	// Replay of the same result, as after a restart before the task completes.
	require.NoError(t, applyImportResults(ctx, mt, 2, 4, []int64{100}, true, accepted))

	require.NoError(t, mt.UpdateSegmentsInfo(ctx, meta.UpdateIsImporting(100, false)))
	require.Equal(t, map[int64]int64{101: 3}, mt.GetSegment(ctx, 100).GetStats().GetNullCounts())
}

func TestValidateReshardManifest(t *testing.T) {
	manifest := &importv3pb.ReshardManifest{
		RunId: 3,
		Fragments: []*importv3pb.FragmentDescriptor{{
			Path: "fragment.parquet", Rows: 10, LogicalBytes: 100, PartitionId: 3,
		}},
	}
	require.NoError(t, validateReshardManifest(manifest, 3))
	// Older manifests omit run_id (0) and remain valid across upgrades, including empty ones.
	require.NoError(t, validateReshardManifest(&importv3pb.ReshardManifest{}, 3))
	require.NoError(t, validateReshardManifest(&importv3pb.ReshardManifest{RunId: 3}, 3))
	require.ErrorIs(t, validateReshardManifest(&importv3pb.ReshardManifest{RunId: 4}, 3), merr.ErrDataIntegrity)
	require.ErrorIs(t, validateReshardManifest(&importv3pb.ReshardManifest{RunId: -1}, 3), merr.ErrDataIntegrity)
	manifest.Fragments = append(manifest.Fragments, manifest.Fragments[0])
	require.ErrorIs(t, validateReshardManifest(manifest, 3), merr.ErrDataIntegrity)
}

// TestApplyImportResultsRejectsStorageVersionMismatch pins the post-validation:
// the worker derives its writer layout from live config at dispatch while the
// segment froze its storage version at planning, so a hot-flipped
// common.storage.useLoonFFI between the two produces a result whose shape
// disagrees with the segment record. Acceptance must fail loudly instead of
// persisting data QueryNode cannot load by the recorded version.
func TestApplyImportResultsRejectsStorageVersionMismatch(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, storage.StorageV2, 4)
	require.NoError(t, err)

	// V2-recorded segment + V3-shaped result (manifest path, no binlogs).
	importV3Result := []*datapb.ImportTaskV3Result{{
		Rows: 10, Statistics: &datapb.Statistics{TimestampFrom: 1, TimestampTo: 100},
		ManifestPath: "import_v3/manifest/manifest.pb",
	}}
	require.Error(t, applyImportResults(ctx, mt, 2, 4, []int64{100}, true, importV3Result))
	// The failed operator aborts the whole update batch: nothing persisted.
	require.Equal(t, commonpb.SegmentState_Importing, mt.GetSegment(ctx, 100).GetState())

	// V3-recorded segment + V2-shaped result (insert logs).
	_, err = addImportSegment(ctx, mt, 200, 1, 20, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, storage.StorageV3, 4)
	require.NoError(t, err)
	importV2Result := []*datapb.ImportTaskV3Result{{
		Rows: 10, Statistics: &datapb.Statistics{TimestampFrom: 1, TimestampTo: 100},
		InsertLogs: []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{
			LogPath: "files/insert_log/2/3/200/0/555", EntriesNum: 10,
		}}}},
	}}
	require.Error(t, applyImportResults(ctx, mt, 2, 4, []int64{200}, true, importV2Result))
}

// TestApplyImportResultsV3FieldSizeFromLoadResource reproduces the index-slot
// root cause end to end: the V3 worker ships only the manifest path plus a
// Statistics carrying LoadResource column groups (built by
// storage.BuildStatsFromFieldBinlogs from the writer's fieldBinlogs). After
// acceptance, getFieldBinlogSize must resolve the vector field's size from
// those groups — not fall back to the whole-segment aggregate, which sizes
// index task slots by every field's bytes and starves build concurrency.
func TestApplyImportResultsV3FieldSizeFromLoadResource(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, storage.StorageV3, 4)
	require.NoError(t, err)

	vectorGroupBytes := int64(200 * 1024 * 1024)
	results := []*datapb.ImportTaskV3Result{{
		Rows:         10,
		ManifestPath: "import_v3/manifest/manifest.pb",
		Statistics: &datapb.Statistics{
			TimestampFrom:    1,
			TimestampTo:      100,
			InsertBinlogSize: 900 * 1024 * 1024, // whole-segment aggregate
			LoadResource: &datapb.LoadResourceStatistics{
				ColumnGroups: []*datapb.ColumnGroupStatistics{
					{GroupId: 0, FieldIds: []int64{100, 101}, MemorySize: 700 * 1024 * 1024},
					{GroupId: 102, MemorySize: vectorGroupBytes},
				},
			},
		},
	}}
	require.NoError(t, applyImportResults(ctx, mt, 2, 4, []int64{100}, true, results))

	segment := mt.GetSegment(ctx, 100)
	require.Equal(t, commonpb.SegmentState_Flushed, segment.GetState())
	require.Empty(t, segment.GetBinlogs())
	require.Equal(t, vectorGroupBytes, segment.GetFieldBinlogSize(102))
	require.Equal(t, int64(700*1024*1024), segment.GetFieldBinlogSize(100))
}

func TestImportSegmentPublishesOnSourceWithTargetLabel(t *testing.T) {
	ctx := t.Context()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	task := &datapb.ShardSplitTaskInfo{CollectionId: 2, TaskId: 7, SourceVchannel: "source", TargetVchannels: []string{"target", "other"}, State: datapb.ShardSplitTaskState_ShardSplitCompacting}
	getActive := mockey.Mock((*meta.Meta).ActiveShardSplit).To(func(*meta.Meta, context.Context, int64) (*datapb.ShardSplitTaskInfo, error) {
		return proto.CloneOf(task), nil
	}).Build()
	defer getActive.UnPatch()
	route := routing.RouteTarget{LogicalVChannel: "target", PhysicalWriteVChannel: "source"}
	for i, level := range []datapb.SegmentLevel{datapb.SegmentLevel_L0, datapb.SegmentLevel_L1} {
		id := int64(110 + i)
		_, err := addImportSegment(ctx, mt, id, 1, 10, 2, 3, route, level, storage.StorageV2, 4)
		require.NoError(t, err)
		saved := mt.GetSegment(ctx, id)
		require.Equal(t, "source", saved.InsertChannel)
		require.Equal(t, "target", saved.SplitTargetVchannel)
		require.Equal(t, level, saved.Level)
	}
	task.State = datapb.ShardSplitTaskState_ShardSplitRetiringSource
	_, err = addImportSegment(ctx, mt, 113, 1, 10, 2, 3, route, datapb.SegmentLevel_L1, storage.StorageV2, 4)
	require.Error(t, err)
}
