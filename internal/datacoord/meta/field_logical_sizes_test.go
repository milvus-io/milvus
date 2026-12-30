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

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestSaveBinlogDropsLegacyFieldLogicalSizes(t *testing.T) {
	for _, mode := range []struct {
		name string
		full bool
	}{{"incremental", false}, {"full", true}} {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			mt, err := NewMemoryMeta(t)
			require.NoError(t, err)
			const segmentID, collectionID = 101, 2
			require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
				ID: segmentID, CollectionID: collectionID, PartitionID: 3,
				State: commonpb.SegmentState_Growing, StorageVersion: storage.StorageV3, Level: datapb.SegmentLevel_L1,
			})))
			manifest := func(ver int64) string { return packed.MarshalManifestPath("files/insert_log/2/3/101", ver) }
			request := func(revision, rows int64, tick uint64, size int64, sizes *datapb.FieldLogicalSizes) *datapb.SaveBinlogPathsRequest {
				return &datapb.SaveBinlogPathsRequest{
					SegmentID: segmentID, WithFullBinlogs: mode.full, ManifestPath: manifest(revision),
					CheckPoints: []*datapb.CheckPoint{{SegmentID: segmentID, NumOfRows: rows, Position: &msgpb.MsgPosition{Timestamp: tick}}},
					Stats:       &datapb.Statistics{InsertBinlogSize: size, FieldLogicalSizes: sizes}, //nolint:staticcheck
				}
			}
			save := func(req *datapb.SaveBinlogPathsRequest) error {
				op := AddBinlogsOperator(segmentID, req.GetField2BinlogPaths(), nil, nil, nil)
				if mode.full {
					op = UpdateBinlogsFromSaveBinlogPathsOperator(segmentID, req.GetField2BinlogPaths(), nil, nil, nil)
				}
				return mt.UpdateSegmentsInfo(ctx, op, UpdateCheckPointOperator(segmentID, req.GetCheckPoints(), mode.full), UpdateManifest(segmentID, req.GetManifestPath()), UpdateSaveBinlogStats(req))
			}
			current := func() *datapb.SegmentInfo { return mt.GetSegment(ctx, segmentID).SegmentInfo }

			// Legacy worker reporting FieldLogicalSizes is accepted smoothly,
			// with FieldLogicalSizes dropped and regular stats preserved.
			legacySizes := &datapb.FieldLogicalSizes{
				Version: 1, RowCount: 10,
				Fields: map[int64]*datapb.FieldLogicalSize{101: {}, 102: {PayloadBytes: 19, ValidityBits: 10}},
			}
			first := request(1, 10, 10, 90, legacySizes)
			require.NoError(t, save(first))
			require.EqualValues(t, 90, current().GetStats().GetInsertBinlogSize())
			require.Nil(t, current().GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
			require.Empty(t, current().GetFieldLogicalSizesManifest())  //nolint:staticcheck

			// Catalog reload keeps the cleared state and preserves InsertBinlogSize.
			mt = BootMetaWithLoader(t, mt.Catalog, collectionID, withoutDomainMetas)
			require.Empty(t, current().GetBinlogs())
			require.EqualValues(t, 90, current().GetStats().GetInsertBinlogSize())
			require.Nil(t, current().GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
			require.Empty(t, current().GetFieldLogicalSizesManifest())  //nolint:staticcheck

			// Duplicate/conflicting legacy FieldLogicalSizes reports must not fail or reject.
			duplicate := proto.CloneOf(first)
			duplicate.Stats.FieldLogicalSizes.Fields[102].ValidityBits++ //nolint:staticcheck
			require.NoError(t, save(duplicate))
			require.Nil(t, current().GetStats().GetFieldLogicalSizes()) //nolint:staticcheck

			// Stale checkpoint must not overwrite newer stats.
			newer := request(2, 20, 20, 180, legacySizes)
			require.NoError(t, save(newer))
			require.EqualValues(t, 180, current().GetStats().GetInsertBinlogSize())
			require.NoError(t, save(first))
			require.EqualValues(t, 180, current().GetStats().GetInsertBinlogSize())
			require.Nil(t, current().GetStats().GetFieldLogicalSizes()) //nolint:staticcheck

			// Final flush request with Flushed=true and no checkpoints still updates stats cleanly.
			seal := proto.CloneOf(newer)
			seal.CheckPoints = nil
			seal.Flushed = true
			seal.Stats.InsertBinlogSize = 200
			require.NoError(t, save(seal))
			require.EqualValues(t, 200, current().GetStats().GetInsertBinlogSize())
			require.Nil(t, current().GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
			require.Empty(t, current().GetFieldLogicalSizesManifest())  //nolint:staticcheck
		})
	}
}

func TestFieldLogicalSizesReloadStripping(t *testing.T) {
	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	const base = "files/insert_log/2/3/4"
	manifest := packed.MarshalManifestPath(base, 1)
	original := &datapb.SegmentInfo{
		ID: 4, CollectionID: 2, PartitionID: 3, State: commonpb.SegmentState_Flushed,
		Level: datapb.SegmentLevel_L1, NumOfRows: 10, StorageVersion: storage.StorageV3,
		ManifestPath:              manifest,
		FieldLogicalSizesManifest: manifest, //nolint:staticcheck
		Stats: &datapb.Statistics{
			InsertBinlogSize: 100,
			FieldLogicalSizes: &datapb.FieldLogicalSizes{ //nolint:staticcheck
				Version: 1, RowCount: 10,
				Fields: map[int64]*datapb.FieldLogicalSize{101: {PayloadBytes: 42, ValidityBits: 10}},
			},
		},
	}
	require.NoError(t, metastore.AlterSegments(ctx, mt.Catalog, []*datapb.SegmentInfo{original}))

	loaded := BootMetaWithLoader(t, mt.Catalog, 2, withoutDomainMetas).GetSegment(ctx, 4)
	require.NotNil(t, loaded)
	require.Empty(t, loaded.GetBinlogs())
	require.EqualValues(t, 100, loaded.GetStats().GetInsertBinlogSize())
	require.Nil(t, loaded.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
	require.Empty(t, loaded.GetFieldLogicalSizesManifest())  //nolint:staticcheck
	require.Empty(t, loaded.SegmentInfo.ProtoReflect().GetUnknown())
	require.Empty(t, loaded.GetStats().ProtoReflect().GetUnknown())
}

func TestInstallReportedStatsStripsFieldLogicalSizes(t *testing.T) {
	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	mt.AddCollection(&CollectionInfo{ID: 2, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, ExternalField: "external_id"}}}})
	manifest := packed.MarshalManifestPath("files/insert_log/2/3/4", 1)
	segment := &datapb.SegmentInfo{
		ID: 4, CollectionID: 2, PartitionID: 3, Level: datapb.SegmentLevel_L1,
		State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3,
		NumOfRows: 2, ManifestPath: manifest,
		FieldLogicalSizesManifest: manifest, //nolint:staticcheck
	}
	sizes := &datapb.FieldLogicalSizes{Version: 1, RowCount: 2, Fields: map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 16}}}
	stats := &datapb.Statistics{InsertBinlogSize: 77, FieldLogicalSizes: sizes} //nolint:staticcheck

	require.NoError(t, mt.installReportedStats(segment, stats))
	require.EqualValues(t, 77, segment.GetStats().GetInsertBinlogSize())
	require.Nil(t, segment.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
	require.Empty(t, segment.GetFieldLogicalSizesManifest())  //nolint:staticcheck
	// Caller's input stats must not be mutated.
	require.NotNil(t, stats.GetFieldLogicalSizes()) //nolint:staticcheck

	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(segment)))
	require.NoError(t, LoadAndNormalize(ctx, mt, []int64{2}))
	loaded := mt.GetSegment(ctx, 4)
	require.Nil(t, loaded.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
	require.Empty(t, loaded.GetFieldLogicalSizesManifest())  //nolint:staticcheck
	require.EqualValues(t, 77, loaded.GetStats().GetInsertBinlogSize())

	// AddSegment directly clears deprecated fields on a clone before storing in memory.
	withLegacy := &datapb.SegmentInfo{
		ID: 5, CollectionID: 2, PartitionID: 3, Level: datapb.SegmentLevel_L1,
		State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3,
		NumOfRows: 2, ManifestPath: manifest,
		FieldLogicalSizesManifest: manifest,                                                           //nolint:staticcheck
		Stats:                     &datapb.Statistics{InsertBinlogSize: 88, FieldLogicalSizes: sizes}, //nolint:staticcheck
	}
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(withLegacy)))
	added := mt.GetSegment(ctx, 5)
	require.EqualValues(t, 88, added.GetStats().GetInsertBinlogSize())
	require.Nil(t, added.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
	require.Empty(t, added.GetFieldLogicalSizesManifest())  //nolint:staticcheck
	// Caller's input segment is not mutated.
	require.NotNil(t, withLegacy.GetStats().GetFieldLogicalSizes())       //nolint:staticcheck
	require.Equal(t, manifest, withLegacy.GetFieldLogicalSizesManifest()) //nolint:staticcheck
}

func TestAddStatsDeltaDropsFieldLogicalSizes(t *testing.T) {
	ctx := context.Background()
	segment := &datapb.SegmentInfo{
		ID: 4, StorageVersion: storage.StorageV3, NumOfRows: 2,
		ManifestPath: packed.MarshalManifestPath("base", 1),
		Stats: &datapb.Statistics{
			InsertBinlogSize: 20,
			FieldLogicalSizes: &datapb.FieldLogicalSizes{ //nolint:staticcheck
				Version: 1, RowCount: 2,
				Fields: map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 17}},
			},
		},
	}
	report := &datapb.CompactionSegment{
		NumOfRows:                 2,
		FieldLogicalSizeUpdateIds: []int64{100, 101}, //nolint:staticcheck
		Stats: &datapb.Statistics{
			InsertBinlogSize: 5,
			FieldLogicalSizes: &datapb.FieldLogicalSizes{ //nolint:staticcheck
				Version: 1, RowCount: 2,
				Fields: map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 99}},
			},
		},
	}
	merged := addStatsDelta(ctx, NewSegmentInfo(segment), report)
	require.EqualValues(t, 25, merged.GetInsertBinlogSize())
	require.Nil(t, merged.GetFieldLogicalSizes()) //nolint:staticcheck
}

func TestFieldLogicalSizesCompactionAdoptionDropsLegacyReports(t *testing.T) {
	for _, typ := range []datapb.CompactionType{
		datapb.CompactionType_MixCompaction,
		datapb.CompactionType_ClusteringCompaction,
		datapb.CompactionType_SortCompaction,
		datapb.CompactionType_BumpSchemaVersionCompaction,
	} {
		t.Run(typ.String(), func(t *testing.T) {
			ctx := context.Background()
			mt, err := NewMemoryMeta(t)
			require.NoError(t, err)
			in := newCompactionCreateTsTestSegment(1, datapb.SegmentLevel_L1)
			in.StorageVersion, in.ManifestPath = storage.StorageV3, packed.MarshalManifestPath("input", 1)
			require.NoError(t, mt.AddSegment(ctx, in))
			task := &datapb.CompactionTask{
				PlanID: 11, Type: typ, InputSegments: []int64{1},
				CollectionID: in.GetCollectionID(), Channel: in.GetInsertChannel(),
				Schema:                 &schemapb.CollectionSchema{Version: 2},
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 10, End: 11},
			}
			out := &datapb.CompactionSegment{
				SegmentID: 10, NumOfRows: 2, StorageVersion: storage.StorageV3,
				Manifest: packed.MarshalManifestPath("output", 1), IsSorted: true,
				Stats: &datapb.Statistics{
					InsertBinlogSize: 128,
					FieldLogicalSizes: &datapb.FieldLogicalSizes{ //nolint:staticcheck
						Version: 1, RowCount: 3, // intentionally mismatched from NumOfRows
						Fields: map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 18}},
					},
				},
			}
			apply := func() error {
				_, err := mt.CompleteCompactionMutation(ctx, task, &datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{out}})
				return err
			}
			// Legacy compaction report with FieldLogicalSizes is accepted smoothly and stripped.
			require.NoError(t, apply())
			// Idempotent replay with changed deprecated FieldLogicalSizes also succeeds cleanly.
			out.Stats.FieldLogicalSizes.Fields[100].PayloadBytes++ //nolint:staticcheck
			require.NoError(t, apply())

			got := mt.GetSegment(ctx, 10)
			require.NotNil(t, got)
			require.EqualValues(t, 128, got.GetStats().GetInsertBinlogSize())
			require.Nil(t, got.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
			require.Empty(t, got.GetFieldLogicalSizesManifest())  //nolint:staticcheck
		})
	}
}

func TestInstallReportedStatsRollingUpgradeBackfill(t *testing.T) {
	ctx := context.Background()
	const (
		collID = int64(2)
		partID = int64(3)
	)
	nativeSchema := &schemapb.CollectionSchema{
		Name: "native",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}
	v3Binlogs := func() []*datapb.FieldBinlog {
		return []*datapb.FieldBinlog{
			{
				FieldID:     0,
				ChildFields: []int64{100},
				Format:      "parquet",
				Binlogs:     []*datapb.Binlog{{LogID: 1, EntriesNum: 10, MemorySize: 1024}},
			},
			{
				FieldID:     101,
				ChildFields: []int64{101},
				Format:      "vortex",
				Binlogs:     []*datapb.Binlog{{LogID: 2, EntriesNum: 10, MemorySize: 4096}},
			},
		}
	}

	t.Run("backfills missing LoadResource and Formats from Binlogs without mutating input stats", func(t *testing.T) {
		mt, err := NewMemoryMeta(t)
		require.NoError(t, err)
		mt.AddCollection(&CollectionInfo{ID: collID, Schema: nativeSchema})

		manifest := packed.MarshalManifestPath("files/insert_log/2/3/501", 1)
		require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: 501, CollectionID: collID, PartitionID: partID,
			State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3, NumOfRows: 10,
		})))

		// Simulate an older pre-8cbb7e0dda9 DataNode shipping Stats without LoadResource or Formats.
		reported := &datapb.Statistics{
			InsertBinlogCount: 2,
			InsertBinlogSize:  5120,
			TimestampFrom:     100,
			TimestampTo:       200,
		}
		reportedSnapshot := proto.CloneOf(reported)

		require.NoError(t, mt.UpdateSegmentsInfo(ctx,
			UpdateBinlogsFromSaveBinlogPathsOperator(501, v3Binlogs(), nil, nil, nil),
			UpdateManifest(501, manifest),
			UpdateStatusOperator(501, commonpb.SegmentState_Flushed),
			UpdateSegmentStats(501, reported),
		))

		// Caller's input stats proto must never be mutated.
		require.True(t, proto.Equal(reportedSnapshot, reported))

		// In-memory segment carries backfilled LoadResource & Formats and normalizes Binlogs away.
		memSeg := mt.GetSegment(ctx, 501)
		require.NotNil(t, memSeg)
		require.Empty(t, memSeg.GetBinlogs())
		require.Equal(t, []string{"parquet", "vortex"}, memSeg.GetStats().GetFormats())
		require.Len(t, memSeg.GetStats().GetLoadResource().GetColumnGroups(), 2)
		require.EqualValues(t, 1024, memSeg.GetStats().GetLoadResource().GetColumnGroups()[0].GetMemorySize())
		require.EqualValues(t, 4096, memSeg.GetStats().GetLoadResource().GetColumnGroups()[1].GetMemorySize())

		// Catalog persistence preserves both backfilled fields across restart.
		persisted, err := metastore.ListSegments(ctx, mt.Catalog, collID, "")
		require.NoError(t, err)
		require.Len(t, persisted, 1)
		require.Equal(t, []string{"parquet", "vortex"}, persisted[0].GetStats().GetFormats())
		require.Len(t, persisted[0].GetStats().GetLoadResource().GetColumnGroups(), 2)
	})

	t.Run("backfills only missing Formats when LoadResource is already present", func(t *testing.T) {
		mt, err := NewMemoryMeta(t)
		require.NoError(t, err)
		mt.AddCollection(&CollectionInfo{ID: collID, Schema: nativeSchema})

		manifest := packed.MarshalManifestPath("files/insert_log/2/3/502", 1)
		require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: 502, CollectionID: collID, PartitionID: partID,
			State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3, NumOfRows: 10,
		})))

		// Simulate a pre-6b0e121e939 DataNode shipping LoadResource but omitting Formats.
		customLR := &datapb.LoadResourceStatistics{
			ColumnGroups: []*datapb.ColumnGroupStatistics{
				{GroupId: 0, FieldIds: []int64{100}, MemorySize: 2222},
				{GroupId: 101, FieldIds: []int64{101}, MemorySize: 8888},
			},
		}
		reported := &datapb.Statistics{
			InsertBinlogCount: 2,
			InsertBinlogSize:  11110,
			LoadResource:      customLR,
		}
		reportedSnapshot := proto.CloneOf(reported)

		require.NoError(t, mt.UpdateSegmentsInfo(ctx,
			UpdateBinlogsFromSaveBinlogPathsOperator(502, v3Binlogs(), nil, nil, nil),
			UpdateManifest(502, manifest),
			UpdateStatusOperator(502, commonpb.SegmentState_Flushed),
			UpdateSegmentStats(502, reported),
		))

		require.True(t, proto.Equal(reportedSnapshot, reported))

		memSeg := mt.GetSegment(ctx, 502)
		require.NotNil(t, memSeg)
		require.Empty(t, memSeg.GetBinlogs())
		require.Equal(t, []string{"parquet", "vortex"}, memSeg.GetStats().GetFormats())
		require.True(t, proto.Equal(customLR, memSeg.GetStats().GetLoadResource()), "existing LoadResource must be preserved verbatim")

		persisted, err := metastore.ListSegments(ctx, mt.Catalog, collID, "")
		require.NoError(t, err)
		require.Len(t, persisted, 1)
		require.Equal(t, []string{"parquet", "vortex"}, persisted[0].GetStats().GetFormats())
		require.True(t, proto.Equal(customLR, persisted[0].GetStats().GetLoadResource()))
	})

	t.Run("backfills non-nil empty LoadResourceStatistics from Binlogs", func(t *testing.T) {
		mt, err := NewMemoryMeta(t)
		require.NoError(t, err)
		mt.AddCollection(&CollectionInfo{ID: collID, Schema: nativeSchema})

		manifest := packed.MarshalManifestPath("files/insert_log/2/3/503", 1)
		require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: 503, CollectionID: collID, PartitionID: partID,
			State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3, NumOfRows: 10,
		})))

		reported := &datapb.Statistics{
			InsertBinlogCount: 2,
			InsertBinlogSize:  5120,
			LoadResource:      &datapb.LoadResourceStatistics{},
			Formats:           []string{"parquet", "vortex"},
		}
		reportedSnapshot := proto.CloneOf(reported)

		require.NoError(t, mt.UpdateSegmentsInfo(ctx,
			UpdateBinlogsFromSaveBinlogPathsOperator(503, v3Binlogs(), nil, nil, nil),
			UpdateManifest(503, manifest),
			UpdateStatusOperator(503, commonpb.SegmentState_Flushed),
			UpdateSegmentStats(503, reported),
		))

		require.True(t, proto.Equal(reportedSnapshot, reported))
		memSeg := mt.GetSegment(ctx, 503)
		require.NotNil(t, memSeg)
		require.Empty(t, memSeg.GetBinlogs())
		require.Len(t, memSeg.GetStats().GetLoadResource().GetColumnGroups(), 2)
		require.EqualValues(t, 1024, memSeg.GetStats().GetLoadResource().GetColumnGroups()[0].GetMemorySize())
		require.EqualValues(t, 4096, memSeg.GetStats().GetLoadResource().GetColumnGroups()[1].GetMemorySize())
	})
}
