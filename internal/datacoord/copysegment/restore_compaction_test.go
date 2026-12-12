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

package copysegment

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type legacyFingerprintSnapshotSource struct {
	SnapshotSource
}

func (*legacyFingerprintSnapshotSource) ReadExternalSnapshotDataWithChunkManager(ctx context.Context, cm storage.ChunkManager, location string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
	return snapshotstorage.NewSnapshotReader(cm).ReadSnapshot(ctx, location, includeSegments)
}

func TestLoadCopySnapshotPreservesLegacyFingerprintAfterRestart(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		version int64
		origin  string
	}{{2, "source"}, {3, "source"}, {2, "old"}, {3, "old"}} {
		version, origin := tc.version, tc.origin
		t.Run(fmt.Sprintf("v%d/origin_%s", version, origin), func(t *testing.T) {
			ctx := t.Context()
			uri := "s3://source/root/snapshots/1/metadata/2.json"
			manifest := "s3://source/root/snapshots/1/manifests/20.avro"
			metadata := &datapb.SnapshotMetadata{
				FormatVersion: 6, Layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained,
				SnapshotInfo: &datapb.SnapshotInfo{Id: 2, CollectionId: 1, S3Location: "s3://" + origin + "/root/snapshots/1/metadata/2.json"},
				Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{}},
				ManifestList: []string{manifest}, SegmentIds: []int64{20},
			}
			segment := &datapb.SegmentDescription{
				SegmentId: 20, StorageVersion: version, SegmentLevel: datapb.SegmentLevel_L1,
				Statslogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "s3://source/root/files/stats"}}}},
			}
			if version == 2 {
				segment.Binlogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "s3://source/root/files/insert"}}}}
			} else {
				segment.ManifestPath = packed.MarshalManifestPath("s3://source/root/files/segment", 7)
				metadata.Storagev2ManifestList = []*datapb.StorageV2SegmentManifest{{SegmentId: 20, Manifest: segment.ManifestPath}}
			}
			raw, err := protojson.Marshal(metadata)
			require.NoError(t, err)
			avro, err := snapshotio.MarshalSegmentManifest(segment)
			require.NoError(t, err)
			cm := storage.NewLocalChunkManager()
			read := mockey.Mock((*storage.LocalChunkManager).Read).To(func(_ *storage.LocalChunkManager, _ context.Context, key string) ([]byte, error) {
				switch key {
				case "root/snapshots/1/metadata/2.json":
					return raw, nil
				case "root/snapshots/1/manifests/20.avro":
					return avro, nil
				default:
					return nil, merr.WrapErrDataIntegrityMsg("unexpected object key: %s", key)
				}
			}).Build()
			defer read.UnPatch()
			reader := snapshotstorage.NewSnapshotReader(cm)
			// Legacy same-prefix reads retained destination URI fields even with an old origin.
			legacySegment, err := reader.ReadSegmentManifest(ctx, manifest, 6)
			require.NoError(t, err)
			legacySegment.ManifestPath = segment.ManifestPath
			legacy := &snapshotstorage.SnapshotData{
				SnapshotInfo: proto.Clone(metadata.SnapshotInfo).(*datapb.SnapshotInfo), Collection: metadata.Collection,
				Segments: []*datapb.SegmentDescription{legacySegment}, ManifestPaths: metadata.ManifestList,
				SegmentIDs: metadata.SegmentIds, Layout: metadata.Layout,
			}
			legacy.SnapshotInfo.S3Location = uri
			fingerprint, err := snapshotstorage.SnapshotFingerprint(legacy)
			require.NoError(t, err)
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
			require.NoError(t, catalog.SaveCopySegmentJob(ctx, &datapb.CopySegmentJob{
				JobId: 100, External: true, SnapshotS3Location: uri, SnapshotFingerprint: fingerprint,
				State: datapb.CopySegmentJobState_CopySegmentJobExecuting,
			}))
			resolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{ForeignCM: cm}, nil).Build()
			defer resolve.UnPatch()
			source := &legacyFingerprintSnapshotSource{}
			restored, err := NewCopySegmentMeta(ctx, catalog, nil, nil, source, nil)
			require.NoError(t, err)
			job := restored.GetJob(ctx, 100)
			require.Nil(t, job.(*Job).SnapshotCache.data)
			task := CreateTestCopyTask(1, 200).(*Task)
			task.SnapshotMeta = source
			task.Task.Load().IdMappings[0].SourceSegmentId = 20
			_, err = AssembleCopySegmentRequest(task, job)
			require.NoError(t, err)
			require.True(t, proto.Equal(legacySegment, job.(*Job).SnapshotCache.data.Segments[0]))

			// Real content changes must still fail after another restart.
			segment.NumOfRows = 42
			avro, err = snapshotio.MarshalSegmentManifest(segment)
			require.NoError(t, err)
			restored, err = NewCopySegmentMeta(ctx, catalog, nil, nil, source, nil)
			require.NoError(t, err)
			_, err = AssembleCopySegmentRequest(task, restored.GetJob(ctx, 100))
			require.ErrorContains(t, err, "external snapshot changed after restore job creation")
		})
	}
}

func TestResolveRestoreSegmentStats(t *testing.T) {
	// Schema row size: Int64 (8B) + FloatVector dim=128 (512B) = 520 B/row.
	schema := &schemapb.CollectionSchema{
		Name: "v3_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	t.Run("authoritative snapshot Stats preserved", func(t *testing.T) {
		src := &datapb.SegmentDescription{
			SegmentId: 1, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100,
			Stats: &datapb.Statistics{InsertBinlogSize: 12345, DeleteNumRows: 3},
		}
		got := ResolveRestoreSegmentStats(src)
		require.NotNil(t, got)
		assert.Equal(t, int64(12345), got.GetInsertBinlogSize())
		assert.Equal(t, int64(3), got.GetDeleteNumRows())

		v2Src := &datapb.SegmentDescription{
			SegmentId: 2, StorageVersion: storage.StorageV2, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 10,
			Stats: &datapb.Statistics{InsertBinlogSize: 55},
		}
		got = ResolveRestoreSegmentStats(v2Src)
		require.NotNil(t, got)
		assert.Equal(t, int64(55), got.GetInsertBinlogSize())

		// Partial authoritative Stats (e.g. delete-only) is preserved without fabricating estimates at registration.
		deleteOnly := &datapb.SegmentDescription{
			SegmentId: 3, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 2000,
			Stats: &datapb.Statistics{
				DeleteNumRows:      50,
				DeltaBinlogSize:    2048,
				DeltaBinlogCount:   1,
				DeltaTimestampFrom: 30,
				DeltaTimestampTo:   40,
			},
		}
		got = ResolveRestoreSegmentStats(deleteOnly)
		require.NotNil(t, got)
		assert.Equal(t, int64(0), got.GetInsertBinlogSize())
		assert.Equal(t, int64(50), got.GetDeleteNumRows())
		assert.Equal(t, int64(2048), got.GetDeltaBinlogSize())
	})

	t.Run("legacy snapshots without Stats defer to install-time worker manifest stats", func(t *testing.T) {
		assert.Nil(t, ResolveRestoreSegmentStats(nil))
		assert.Nil(t, ResolveRestoreSegmentStats(&datapb.SegmentDescription{
			SegmentId: 700, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 2000,
			Stats: &datapb.Statistics{},
		}))
		assert.Nil(t, ResolveRestoreSegmentStats(&datapb.SegmentDescription{
			SegmentId: 701, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 2000,
			Deltalogs: []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 4, MemorySize: 64}}}},
		}))
		assert.Nil(t, ResolveRestoreSegmentStats(&datapb.SegmentDescription{
			SegmentId: 702, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L0, NumOfRows: 0,
		}))
		assert.Nil(t, ResolveRestoreSegmentStats(&datapb.SegmentDescription{
			SegmentId: 703, StorageVersion: storage.StorageV2, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100,
		}))

		assert.Equal(t, int64(0), estimateRestoreInsertSize(nil, 10))
		assert.Equal(t, int64(0), estimateRestoreInsertSize(schema, 0))
		assert.Equal(t, int64(0), estimateRestoreInsertSize(&schemapb.CollectionSchema{}, 10))
		assert.Equal(t, int64(520_000), estimateRestoreInsertSize(schema, 1000))
		assert.Equal(t, int64(math.MaxInt64), estimateRestoreInsertSize(schema, math.MaxInt64))
	})
}

func TestRestoredV3SegmentsCompactionPlanningMatchesSource(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	schema := &schemapb.CollectionSchema{
		Name: "compaction_v3",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	const segBytes = int64(400 << 20)
	const segRows = int64(800000)
	const maxPackSize = int64(640 << 20)

	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	mt := &meta.Meta{
		Ctx:         ctx,
		Catalog:     catalog,
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[typeutil.UniqueID, *meta.CollectionInfo](),
	}
	mt.AddCollection(&meta.CollectionInfo{ID: 200, Schema: schema})
	copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
	require.NoError(t, err)
	job := newTestCopyJob(300, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.CollectionId = 200
	require.NoError(t, copyMeta.AddJob(ctx, job))
	im := index.CreateTestIndexMeta(t, 200, nil, catalog)

	sourceSegs := make([]*meta.SegmentInfo, 0, 4)
	restoredSegs := make([]*meta.SegmentInfo, 0, 4)
	brokenZeroSegs := make([]*meta.SegmentInfo, 0, 4)

	for i := int64(1); i <= 4; i++ {
		srcStats := &datapb.Statistics{
			InsertBinlogSize:  segBytes,
			StatsBinlogSize:   1 << 20,
			InsertBinlogCount: 2,
		}
		srcInfo := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 100 + i, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: segRows, State: commonpb.SegmentState_Flushed,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: srcStats,
		})
		sourceSegs = append(sourceSegs, srcInfo)

		desc := &datapb.SegmentDescription{
			SegmentId: 100 + i, PartitionId: 10, ChannelName: "ch1",
			NumOfRows: segRows, SegmentLevel: datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(fmt.Sprintf("files/insert_log/100/10/%d", 100+i), 1),
			Stats:          proto.Clone(srcStats).(*datapb.Statistics),
		}
		resolved := ResolveRestoreSegmentStats(desc)
		targetID := 2000 + i
		targetSeg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: targetID, CollectionID: 200, PartitionID: 20, InsertChannel: "ch1",
			NumOfRows: segRows, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: resolved,
		})
		require.NoError(t, mt.AddSegment(ctx, targetSeg))

		task := CreateTestCopyTask(200, targetID).(*Task)
		task.Task.Load().TaskId = 1000 + i
		task.Task.Load().JobId = 300
		require.NoError(t, copyMeta.AddTask(ctx, task))
		resp := &datapb.QueryCopySegmentResponse{
			State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			SegmentResults: []*datapb.CopySegmentResult{{
				SegmentId:    targetID,
				ImportedRows: segRows,
				ManifestPath: packed.MarshalManifestPath(fmt.Sprintf("files/insert_log/200/20/%d", targetID), 1),
			}},
		}
		require.NoError(t, SyncCopySegmentTask(task, resp, copyMeta, mt, im))
		installed := mt.GetSegment(ctx, targetID)
		require.NotNil(t, installed)
		assert.Equal(t, srcInfo.GetSegmentSize(), installed.GetSegmentSize())
		assert.Equal(t, srcInfo.GetResidualSegmentSize(), installed.GetResidualSegmentSize())
		restoredSegs = append(restoredSegs, installed)

		brokenZeroSegs = append(brokenZeroSegs, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 3000 + i, CollectionID: 200, PartitionID: 20, InsertChannel: "ch1",
			NumOfRows: segRows, State: commonpb.SegmentState_Flushed,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		}))
	}

	brokenPacker := view.NewSegmentPacker("broken", brokenZeroSegs, nil)
	brokenPacked, _ := brokenPacker.Pack(maxPackSize, maxPackSize, 2, 10)
	require.Len(t, brokenPacked, 4, "zero-sized V3 segments reproduce the over-packing bug")

	sourcePacker := view.NewSegmentPacker("source", sourceSegs, nil)
	sourcePacked, _ := sourcePacker.Pack(maxPackSize, maxPackSize, 2, 10)
	assert.Empty(t, sourcePacked)

	restoredPacker := view.NewSegmentPacker("restored", restoredSegs, nil)
	restoredPacked, _ := restoredPacker.Pack(maxPackSize, maxPackSize, 2, 10)
	assert.Empty(t, restoredPacked)
}

func TestReferencedV3SnapshotPreservesNullCountsAcrossAvroAndInstall(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()

	schema := &schemapb.CollectionSchema{
		Name: "referenced_v3_null_counts",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	const (
		numRows   = int64(2000)
		nullCount = int64(1500)
	)
	srcDesc := &datapb.SegmentDescription{
		SegmentId: 5101, PartitionId: 10, ChannelName: "ch1",
		NumOfRows: numRows, SegmentLevel: datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath("files/insert_log/100/10/5101", 2),
		Binlogs: []*datapb.FieldBinlog{
			{
				FieldID: 100,
				Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: "files/insert_log/100/10/5101/100/1", EntriesNum: numRows, MemorySize: 16_000}},
			},
			{
				FieldID: 101,
				Binlogs: []*datapb.Binlog{{
					LogID: 2, LogPath: "files/insert_log/100/10/5101/101/2",
					EntriesNum: numRows, MemorySize: 2_000_000,
					FieldNullCounts: map[int64]int64{101: nullCount},
				}},
			},
		},
		Stats: &datapb.Statistics{
			InsertBinlogSize:   2_016_000,
			InsertBinlogCount:  2,
			NullCounts:         map[int64]int64{100: 0, 101: nullCount},
			ValidElementCounts: map[int64]int64{101: numRows - nullCount},
		},
	}

	ocfBytes, err := snapshotio.MarshalSegmentManifest(srcDesc)
	require.NoError(t, err)
	decoded, err := snapshotio.ParseSegmentManifest(ocfBytes, snapshotio.SnapshotFormatVersion)
	require.NoError(t, err)
	require.Len(t, decoded.GetBinlogs(), 2)
	require.Empty(t, decoded.GetBinlogs()[1].GetBinlogs()[0].GetFieldNullCounts())
	require.Equal(t, nullCount, decoded.GetStats().GetNullCounts()[101])

	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	mt := &meta.Meta{
		Ctx:         ctx,
		Catalog:     catalog,
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[typeutil.UniqueID, *meta.CollectionInfo](),
	}
	mt.AddCollection(&meta.CollectionInfo{ID: 200, Schema: schema})
	copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
	require.NoError(t, err)
	job := newTestCopyJob(405, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.CollectionId = 200
	job.External = true
	require.NoError(t, copyMeta.AddJob(ctx, job))
	im := index.CreateTestIndexMeta(t, 200, nil, catalog)

	resolved := ResolveRestoreSegmentStats(decoded)
	require.NotNil(t, resolved)
	require.Equal(t, nullCount, resolved.GetNullCounts()[101])

	targetSeg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 6101, CollectionID: 200, PartitionID: 20, InsertChannel: "ch1",
		NumOfRows: numRows, State: commonpb.SegmentState_Importing, IsImporting: true,
		Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		Stats: resolved,
	})
	require.NoError(t, mt.AddSegment(ctx, targetSeg))

	task := CreateTestCopyTask(200, 6101).(*Task)
	task.Task.Load().TaskId = 4051
	task.Task.Load().JobId = 405
	require.NoError(t, copyMeta.AddTask(ctx, task))

	resp := &datapb.QueryCopySegmentResponse{
		State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{{
			SegmentId:    6101,
			ImportedRows: numRows,
			Binlogs:      decoded.GetBinlogs(),
			ManifestPath: packed.MarshalManifestPath("files/insert_log/200/20/6101", 2),
		}},
	}
	require.NoError(t, SyncCopySegmentTask(task, resp, copyMeta, mt, im))

	installed := mt.GetSegment(ctx, 6101)
	require.NotNil(t, installed)
	assert.Equal(t, int64(2_016_000), installed.GetStats().GetInsertBinlogSize())
	assert.Equal(t, nullCount, installed.EnsureStats().GetNullCounts()[101])
	assert.Equal(t, numRows-nullCount, installed.EnsureStats().GetValidElementCounts()[101])
}

func TestAssembleCopySegmentRequestFingerprintCoversStatsAndSupportsLegacyV1(t *testing.T) {
	ctx := t.Context()
	uri := "s3://dest/root/snapshots/1/metadata/2.json"
	manifest := "s3://dest/root/snapshots/1/manifests/20.avro"
	metadata := &datapb.SnapshotMetadata{
		FormatVersion: snapshotio.SnapshotFormatVersion,
		Layout:        datapb.SnapshotLayout_SnapshotLayoutSelfContained,
		SnapshotInfo:  &datapb.SnapshotInfo{Id: 2, CollectionId: 1, S3Location: uri},
		Collection:    &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{}},
		ManifestList:  []string{manifest},
		SegmentIds:    []int64{20},
	}
	segment := &datapb.SegmentDescription{
		SegmentId: 20, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1,
		NumOfRows:    1000,
		ManifestPath: packed.MarshalManifestPath("s3://dest/root/files/segment", 7),
		Stats: &datapb.Statistics{
			InsertBinlogSize: 64 << 20,
			TimestampFrom:    100,
			TimestampTo:      200,
			NullCounts:       map[int64]int64{101: 5},
		},
	}
	metadata.Storagev2ManifestList = []*datapb.StorageV2SegmentManifest{{SegmentId: 20, Manifest: segment.ManifestPath}}

	raw, err := protojson.Marshal(metadata)
	require.NoError(t, err)
	avroBytes, err := snapshotio.MarshalSegmentManifest(segment)
	require.NoError(t, err)

	cm := storage.NewLocalChunkManager()
	read := mockey.Mock((*storage.LocalChunkManager).Read).To(func(_ *storage.LocalChunkManager, _ context.Context, key string) ([]byte, error) {
		switch key {
		case "root/snapshots/1/metadata/2.json":
			return raw, nil
		case "root/snapshots/1/manifests/20.avro":
			return avroBytes, nil
		default:
			return nil, merr.WrapErrDataIntegrityMsg("unexpected object key: %s", key)
		}
	}).Build()
	defer read.UnPatch()

	resolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{ForeignCM: cm}, nil).Build()
	defer resolve.UnPatch()

	source := &legacyFingerprintSnapshotSource{}
	loaded, err := source.ReadExternalSnapshotDataWithChunkManager(ctx, cm, uri, true)
	require.NoError(t, err)
	require.Len(t, loaded.Segments, 1)

	v1FP, err := snapshotstorage.LegacySnapshotFingerprint(loaded)
	require.NoError(t, err)
	v2FP, err := snapshotstorage.SnapshotFingerprint(loaded)
	require.NoError(t, err)
	require.NotEqual(t, v1FP, v2FP)

	// Legacy v1 fingerprint succeeds and strips unverified Stats.
	jobV1 := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{JobId: 10, External: true, SnapshotS3Location: uri, SnapshotFingerprint: v1FP},
		SnapshotCache:  &CopySegmentSnapshotCache{},
	}
	taskV1 := CreateTestCopyTask(2, 200).(*Task)
	taskV1.Task.Load().JobId = 10
	taskV1.Task.Load().IdMappings = []*datapb.CopySegmentIDMapping{{SourceSegmentId: 20, TargetSegmentId: 200, PartitionId: 1}}
	taskV1.SnapshotMeta = source
	taskV1.Meta = &meta.Meta{Segments: meta.NewSegmentsInfo()}
	taskV1.Meta.Segments.SetSegment(200, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 200, CollectionID: 2, PartitionID: 1}))
	_, err = AssembleCopySegmentRequest(taskV1, jobV1)
	require.NoError(t, err)
	assert.Nil(t, jobV1.SnapshotCache.data.Segments[0].GetStats(), "legacy v1 fingerprint must strip unverified Stats")

	// v2 fingerprint succeeds and preserves Stats.
	jobV2 := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{JobId: 11, External: true, SnapshotS3Location: uri, SnapshotFingerprint: v2FP},
		SnapshotCache:  &CopySegmentSnapshotCache{},
	}
	taskV2 := CreateTestCopyTask(2, 200).(*Task)
	taskV2.Task.Load().JobId = 11
	taskV2.Task.Load().IdMappings = []*datapb.CopySegmentIDMapping{{SourceSegmentId: 20, TargetSegmentId: 200, PartitionId: 1}}
	taskV2.SnapshotMeta = source
	taskV2.Meta = taskV1.Meta
	_, err = AssembleCopySegmentRequest(taskV2, jobV2)
	require.NoError(t, err)
	require.NotNil(t, jobV2.SnapshotCache.data.Segments[0].GetStats())
	assert.Equal(t, int64(5), jobV2.SnapshotCache.data.Segments[0].GetStats().GetNullCounts()[101])

	// Mutating ONLY NullCounts must fail v2 fingerprint validation.
	segment.Stats.NullCounts[101] = 999
	avroBytes, err = snapshotio.MarshalSegmentManifest(segment)
	require.NoError(t, err)
	jobTampered := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{JobId: 12, External: true, SnapshotS3Location: uri, SnapshotFingerprint: v2FP},
		SnapshotCache:  &CopySegmentSnapshotCache{},
	}
	taskTampered := CreateTestCopyTask(2, 200).(*Task)
	taskTampered.Task.Load().JobId = 12
	taskTampered.Task.Load().IdMappings = []*datapb.CopySegmentIDMapping{{SourceSegmentId: 20, TargetSegmentId: 200, PartitionId: 1}}
	taskTampered.SnapshotMeta = source
	taskTampered.Meta = taskV1.Meta
	_, err = AssembleCopySegmentRequest(taskTampered, jobTampered)
	require.ErrorContains(t, err, "external snapshot changed after restore job creation")
}
