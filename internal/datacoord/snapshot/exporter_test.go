// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package snapshot

import (
	"context"
	"fmt"
	"os"
	"path"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	sharedsnapshot "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	objectstore "github.com/milvus-io/milvus/pkg/v3/objectstorage/store"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotformat "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type snapshotExporterStoreTarget struct{ objectstore.ObjectStore }

func clearSegmentNonInsertFiles(segment *datapb.SegmentDescription) {
	segment.Statslogs = nil
	segment.Deltalogs = nil
	segment.Bm25Statslogs = nil
	segment.IndexFiles = nil
	segment.TextIndexFiles = nil
	segment.JsonKeyIndexFiles = nil
}

func snapshotExportStorageConfig(bucket string) *indexpb.StorageConfig {
	cfg := &indexpb.StorageConfig{BucketName: bucket}
	if bucket != "" {
		cfg.Address = "s3.us-west-2.amazonaws.com"
		cfg.CloudProvider = objectstorage.CloudProviderAWS
		cfg.Region = "us-west-2"
		cfg.UseSSL = true
	}
	return cfg
}

func TestSnapshotExporter_L0CommitTimestamps(t *testing.T) {
	for _, commit := range []uint64{0, 300} {
		t.Run(fmt.Sprint(commit), func(t *testing.T) {
			ctx := context.Background()
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			snapshot := createTestSnapshotDataForMeta()
			data := snapshot.Segments[0]
			clearSegmentNonInsertFiles(data)
			data.SegmentLevel, data.CommitTimestamp = datapb.SegmentLevel_L1, commit
			insertPath, deletePath := path.Join(cm.RootPath(), "files/insert"), path.Join(cm.RootPath(), "files/delete")
			require.NoError(t, cm.Write(ctx, insertPath, []byte("insert")))
			require.NoError(t, cm.Write(ctx, deletePath, []byte("delete")))
			data.Binlogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: insertPath}}}}
			snapshot.Segments = append(snapshot.Segments, &datapb.SegmentDescription{
				SegmentId: 1002, PartitionId: data.PartitionId, SegmentLevel: datapb.SegmentLevel_L0,
				Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: deletePath, EntriesNum: 1}}}},
			})
			snapshot.SegmentIDs = []int64{1001, 1002}
			targetStore := newSnapshotExporterStoreMock(t, func(ctx context.Context, _, src, _, dst string) error {
				bytes, err := cm.Read(ctx, src)
				if err != nil {
					return err
				}
				return cm.Write(ctx, dst, bytes)
			})
			sourceURI, err := sharedsnapshot.NewSnapshotWriter(cm).Save(ctx, snapshot)
			require.NoError(t, err)
			req := &datapb.SnapshotExportCopyRequest{
				TaskId: 1, SegmentEnd: 2,
				SnapshotId: snapshot.SnapshotInfo.GetId(), CollectionId: snapshot.SnapshotInfo.GetCollectionId(),
				SnapshotMetadataPath: sourceURI, TargetUri: path.Join(cm.RootPath(), "export"),
				SourceStorageConfig: &indexpb.StorageConfig{},
			}
			resolved := &sharedsnapshot.ResolvedForeignStorage{ForeignCM: cm, TargetStore: targetStore, ForeignStorageConfig: &indexpb.StorageConfig{}}
			copied, err := sharedsnapshot.ExecuteSnapshotExport(ctx, req, cm, resolved, make(chan struct{}, 2), nil)
			require.NoError(t, err)
			final, err := sharedsnapshot.FinalizeSnapshotExport(ctx, req, []*datapb.SnapshotExportCopyTask{{TaskId: 1, SegmentEnd: 2, Result: copied}}, cm, resolved)
			require.NoError(t, err)
			uri := final.MetadataURI
			err = commitSnapshotExportMetadata(ctx, cm, req.GetTargetUri(), uri)
			require.NoError(t, err)
			result, err := sharedsnapshot.NewSnapshotReader(cm).ReadSnapshot(ctx, uri, true)
			require.NoError(t, err)
			require.Equal(t, commit, result.Segments[0].GetCommitTimestamp(), "export preserves captured timestamps without inferring omitted values")
			require.Zero(t, result.Segments[1].GetCommitTimestamp())
			copiedDelete := result.Segments[1].GetDeltalogs()[0].GetBinlogs()[0].GetLogPath()
			require.NotEqual(t, deletePath, copiedDelete)
			payload, err := cm.Read(ctx, copiedDelete)
			require.NoError(t, err)
			require.Equal(t, []byte("delete"), payload)
		})
	}
}

func newSnapshotExporterStoreMock(
	t *testing.T,
	copyFn func(context.Context, string, string, string, string) error,
) objectstore.ObjectStore {
	t.Helper()
	target := &snapshotExporterStoreTarget{}
	mockCopy := mockey.Mock((*snapshotExporterStoreTarget).Copy).To(func(ctx context.Context, req objectstore.CopyRequest) (int64, error) {
		srcBucket := req.Source.Bucket
		src := req.Source.Key
		dstBucket := req.Destination.Bucket
		dst := req.Destination.Key
		if err := copyFn(ctx, srcBucket, src, dstBucket, dst); err != nil {
			return 0, err
		}
		// Real-file fixtures report their copied bytes; synthetic copy fixtures
		// only exercise scheduling and use zero-byte results.
		info, err := os.Stat(dst)
		if os.IsNotExist(err) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		return info.Size(), nil
	}).Build()
	t.Cleanup(func() { mockCopy.UnPatch() })
	return target
}

func TestSnapshotExporter_V3StatsPreservedInExportedOCF(t *testing.T) {
	ctx := context.Background()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))

	schema := &schemapb.CollectionSchema{
		Name: "v3_export",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	manifestFiles := make(map[string]*snapshotformat.NativeManifestFiles, 6)
	writeV3Manifest := func(segID int64) (string, string) {
		base := path.Join(cm.RootPath(), fmt.Sprintf("files/insert_log/100/1/%d", segID))
		manifestFile := path.Join(base, "_metadata/manifest-1.avro")
		dataFile := path.Join(base, "_data/0.parquet")
		require.NoError(t, cm.Write(ctx, manifestFile, []byte("manifest")))
		require.NoError(t, cm.Write(ctx, dataFile, []byte("parquet")))
		manifestFiles[fmt.Sprint(segID)] = &snapshotformat.NativeManifestFiles{
			ManifestFile: manifestFile,
			ColumnFiles:  []string{dataFile},
			ColumnGroups: []snapshotformat.NativeColumnGroupInfo{
				{FieldIDs: []int64{100, 101}, Format: "parquet", Files: []string{dataFile}},
			},
		}
		return packed.MarshalManifestPath(base, 1), dataFile
	}
	manifest1, dataFile1 := writeV3Manifest(1001)
	manifest2, dataFile2 := writeV3Manifest(1002)
	manifest3, _ := writeV3Manifest(1003)
	manifest4, dataFile4 := writeV3Manifest(1004)
	manifest5, dataFile5 := writeV3Manifest(1005)
	manifest6, dataFile6 := writeV3Manifest(1006)

	defer mockey.Mock(packed.ReadManifestFiles).To(func(_ context.Context, mp string, _ *indexpb.StorageConfig) (*snapshotformat.NativeManifestFiles, error) {
		base, _, err := packed.UnmarshalManifestPath(mp)
		if err != nil {
			return nil, err
		}
		files, ok := manifestFiles[path.Base(base)]
		if !ok {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected manifest path: %s", mp)
		}
		return files, nil
	}).Build().UnPatch()

	expectedStats1 := &datapb.Statistics{
		InsertBinlogSize:  384 << 20,
		StatsBinlogSize:   2 << 20,
		InsertBinlogCount: 4,
		DeleteNumRows:     7,
		DeltaBinlogSize:   1024,
		NullCounts:        map[int64]int64{101: 12},
	}
	withFieldSizes := proto.Clone(expectedStats1).(*datapb.Statistics)
	withFieldSizes.FieldLogicalSizes = &datapb.FieldLogicalSizes{
		Version:  storage.FieldLogicalSizeVersion,
		RowCount: 10000,
		Fields:   map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 80000}},
	}

	snapshot := createTestSnapshotDataForMeta()
	snapshot.Collection.Schema = schema
	seg1 := snapshot.Segments[0]
	clearSegmentNonInsertFiles(seg1)
	seg1.SegmentId = 1001
	seg1.StorageVersion = storage.StorageV3
	seg1.SegmentLevel = datapb.SegmentLevel_L1
	seg1.NumOfRows = 10000
	seg1.ManifestPath = manifest1
	seg1.Binlogs = []*datapb.FieldBinlog{{
		FieldID: 100,
		Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: dataFile1, EntriesNum: 10000, MemorySize: 384 << 20}},
	}}
	seg1.Stats = withFieldSizes

	// Legacy referenced V3 segment without persisted Stats but with complete insert binlogs
	// including a populated nullable vector field.
	seg2 := &datapb.SegmentDescription{
		SegmentId:      1002,
		PartitionId:    seg1.PartitionId,
		ChannelName:    seg1.ChannelName,
		SegmentLevel:   datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
		NumOfRows:      2000,
		ManifestPath:   manifest2,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 2, LogPath: dataFile2, EntriesNum: 2000, TimestampFrom: 100, TimestampTo: 200, MemorySize: 16_000}}},
			{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 3, LogPath: dataFile2, EntriesNum: 2000, TimestampFrom: 100, TimestampTo: 200, MemorySize: 2_000_000}}},
		},
	}

	// Legacy manifest-only V3 segment without Stats or Binlogs stays nil in exported bundle.
	seg3 := &datapb.SegmentDescription{
		SegmentId:      1003,
		PartitionId:    seg1.PartitionId,
		ChannelName:    seg1.ChannelName,
		SegmentLevel:   datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
		NumOfRows:      500,
		ManifestPath:   manifest3,
	}

	// Partial delete-only Stats with complete insert binlogs: export fills insert size
	// and nullable vector NullCounts while retaining cumulative delete counters.
	seg4 := &datapb.SegmentDescription{
		SegmentId:      1004,
		PartitionId:    seg1.PartitionId,
		ChannelName:    seg1.ChannelName,
		SegmentLevel:   datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
		NumOfRows:      2000,
		ManifestPath:   manifest4,
		Stats: &datapb.Statistics{
			DeleteNumRows:    50,
			DeltaBinlogSize:  1024,
			DeltaBinlogCount: 2,
		},
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 4, LogPath: dataFile4, EntriesNum: 2000, MemorySize: 16_000}}},
			{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 5, LogPath: dataFile4, EntriesNum: 2000, MemorySize: 2_000_000}}},
		},
	}

	// Single backfilled column group covering all rows (missing pk 100): preserves full-row
	// NullCounts[101] without leaking partial InsertBinlogSize, InsertBinlogCount, or LoadResource.
	seg5 := &datapb.SegmentDescription{
		SegmentId:      1005,
		PartitionId:    seg1.PartitionId,
		ChannelName:    seg1.ChannelName,
		SegmentLevel:   datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
		NumOfRows:      2000,
		ManifestPath:   manifest5,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 101, Format: "parquet", Binlogs: []*datapb.Binlog{{LogID: 6, LogPath: dataFile5, EntriesNum: 2000, TimestampFrom: 300, TimestampTo: 400, MemorySize: 2_000_000}}},
		},
	}

	// Partial-row binlog slice (EntriesNum != NumOfRows): drops all insert stats on export.
	seg6 := &datapb.SegmentDescription{
		SegmentId:      1006,
		PartitionId:    seg1.PartitionId,
		ChannelName:    seg1.ChannelName,
		SegmentLevel:   datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
		NumOfRows:      2000,
		ManifestPath:   manifest6,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 101, Format: "parquet", Binlogs: []*datapb.Binlog{{LogID: 7, LogPath: dataFile6, EntriesNum: 100, TimestampFrom: 300, TimestampTo: 400, MemorySize: 100_000}}},
		},
	}

	snapshot.Segments = []*datapb.SegmentDescription{seg1, seg2, seg3, seg4, seg5, seg6}
	snapshot.SegmentIDs = []int64{1001, 1002, 1003, 1004, 1005, 1006}

	targetStore := newSnapshotExporterStoreMock(t, func(ctx context.Context, _, src, _, dst string) error {
		payload, err := cm.Read(ctx, src)
		if err != nil {
			return err
		}
		return cm.Write(ctx, dst, payload)
	})
	sourceURI, err := sharedsnapshot.NewSnapshotWriter(cm).Save(ctx, snapshot)
	require.NoError(t, err)

	req := &datapb.SnapshotExportCopyRequest{
		TaskId: 1, SegmentEnd: 6,
		SnapshotId:           snapshot.SnapshotInfo.GetId(),
		CollectionId:         snapshot.SnapshotInfo.GetCollectionId(),
		SnapshotMetadataPath: sourceURI,
		TargetUri:            path.Join(cm.RootPath(), "exported"),
		SourceStorageConfig:  &indexpb.StorageConfig{},
	}
	resolved := &sharedsnapshot.ResolvedForeignStorage{
		ForeignCM:            cm,
		TargetStore:          targetStore,
		ForeignStorageConfig: &indexpb.StorageConfig{},
	}
	copied, err := sharedsnapshot.ExecuteSnapshotExport(ctx, req, cm, resolved, make(chan struct{}, 4), nil)
	require.NoError(t, err)
	final, err := sharedsnapshot.FinalizeSnapshotExport(ctx, req, []*datapb.SnapshotExportCopyTask{{TaskId: 1, SegmentEnd: 6, Result: copied}}, cm, resolved)
	require.NoError(t, err)
	require.NoError(t, commitSnapshotExportMetadata(ctx, cm, req.GetTargetUri(), final.MetadataURI))

	readBack, err := sharedsnapshot.NewSnapshotReader(cm).ReadSnapshot(ctx, final.MetadataURI, true)
	require.NoError(t, err)
	require.Len(t, readBack.Segments, 6)

	byID := make(map[int64]*datapb.SegmentDescription, 6)
	for _, seg := range readBack.Segments {
		byID[seg.GetSegmentId()] = seg
	}

	assert.Empty(t, byID[1001].GetBinlogs(), "exported V3 snapshot strips Binlogs")
	assert.True(t, proto.Equal(expectedStats1, byID[1001].GetStats()), "exported V3 snapshot preserves Stats without FieldLogicalSizes")

	assert.Empty(t, byID[1002].GetBinlogs(), "exported legacy V3 snapshot strips Binlogs")
	require.NotNil(t, byID[1002].GetStats())
	assert.Equal(t, int64(2_016_000), byID[1002].GetStats().GetInsertBinlogSize())
	assert.Equal(t, int64(2), byID[1002].GetStats().GetInsertBinlogCount())
	assert.Equal(t, uint64(100), byID[1002].GetStats().GetTimestampFrom())
	assert.Equal(t, uint64(200), byID[1002].GetStats().GetTimestampTo())
	nullCount, hasVecNullCount := byID[1002].GetStats().GetNullCounts()[101]
	assert.True(t, hasVecNullCount, "nullable vector field presence is preserved in derived NullCounts")
	assert.Zero(t, nullCount)

	assert.Empty(t, byID[1003].GetBinlogs())
	assert.Nil(t, byID[1003].GetStats(), "manifest-only V3 segment without stats does not bake schema estimates into export")

	assert.Empty(t, byID[1004].GetBinlogs())
	require.NotNil(t, byID[1004].GetStats())
	assert.Equal(t, int64(2_016_000), byID[1004].GetStats().GetInsertBinlogSize())
	assert.Equal(t, int64(50), byID[1004].GetStats().GetDeleteNumRows())
	assert.Equal(t, int64(1024), byID[1004].GetStats().GetDeltaBinlogSize())
	_, hasSeg4VecNulls := byID[1004].GetStats().GetNullCounts()[101]
	assert.True(t, hasSeg4VecNulls, "delete-only Stats with complete Binlogs must preserve nullable vector NullCounts on export")

	assert.Empty(t, byID[1005].GetBinlogs())
	require.NotNil(t, byID[1005].GetStats())
	assert.Zero(t, byID[1005].GetStats().GetInsertBinlogSize())
	assert.Zero(t, byID[1005].GetStats().GetInsertBinlogCount())
	assert.Nil(t, byID[1005].GetStats().GetLoadResource(), "partial column group must not leak partial LoadResource into export")
	assert.Empty(t, byID[1005].GetStats().GetFormats())
	_, hasSeg5VecNulls := byID[1005].GetStats().GetNullCounts()[101]
	assert.True(t, hasSeg5VecNulls, "full-row backfilled column group keeps NullCounts entry")

	assert.Empty(t, byID[1006].GetBinlogs())
	assert.Nil(t, byID[1006].GetStats(), "partial-row binlog slice must not pollute exported Stats")
}

func TestSnapshotExporter_V3NullableFieldUnmaterializedVsBackfilled(t *testing.T) {
	ctx := context.Background()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	const numRows = int64(100_000)

	schema := &schemapb.CollectionSchema{
		Name: "v3_nullable_export_backfill",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec8", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
			},
			{
				FieldID: 102, Name: "vec128", DataType: schemapb.DataType_FloatVector, Nullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	manifestFiles := make(map[string]*snapshotformat.NativeManifestFiles, 2)
	writeManifest := func(segID int64, withBackfilledVec128 bool) (string, string, string) {
		base := path.Join(cm.RootPath(), fmt.Sprintf("files/insert_log/100/1/%d", segID))
		manifestFile := path.Join(base, "_metadata/manifest-1.avro")
		f0 := path.Join(base, "_data/0.parquet")
		f1 := path.Join(base, "_data/1.parquet")
		require.NoError(t, cm.Write(ctx, manifestFile, []byte("manifest")))
		require.NoError(t, cm.Write(ctx, f0, []byte("pk")))
		require.NoError(t, cm.Write(ctx, f1, []byte("vec8")))
		colFiles := []string{f0, f1}
		groups := []snapshotformat.NativeColumnGroupInfo{
			{FieldIDs: []int64{0, 1, 100}, Format: "parquet", Files: []string{f0}},
			{FieldIDs: []int64{101}, Format: "parquet", Files: []string{f1}},
		}
		if withBackfilledVec128 {
			f2 := path.Join(base, "_data/2.parquet")
			require.NoError(t, cm.Write(ctx, f2, []byte("vec128")))
			colFiles = append(colFiles, f2)
			groups = append(groups, snapshotformat.NativeColumnGroupInfo{
				FieldIDs: []int64{102}, Format: "parquet", Files: []string{f2},
			})
		}
		manifestFiles[fmt.Sprint(segID)] = &snapshotformat.NativeManifestFiles{
			ManifestFile: manifestFile,
			ColumnFiles:  colFiles,
			ColumnGroups: groups,
		}
		return packed.MarshalManifestPath(base, 1), f0, f1
	}

	manifestUnmat, f0Unmat, f1Unmat := writeManifest(2001, false)
	manifestBackfilled, f0Backfilled, f1Backfilled := writeManifest(2002, true)

	defer mockey.Mock(packed.ReadManifestFiles).To(func(_ context.Context, mp string, _ *indexpb.StorageConfig) (*snapshotformat.NativeManifestFiles, error) {
		base, _, err := packed.UnmarshalManifestPath(mp)
		if err != nil {
			return nil, err
		}
		files, ok := manifestFiles[path.Base(base)]
		if !ok {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected manifest path: %s", mp)
		}
		return files, nil
	}).Build().UnPatch()

	snapshot := createTestSnapshotDataForMeta()
	snapshot.Collection.Schema = schema
	partID := snapshot.Segments[0].GetPartitionId()
	ch := snapshot.Segments[0].GetChannelName()

	// Unmaterialized nullable 128D vector: manifest has only original 2 groups.
	segUnmat := &datapb.SegmentDescription{
		SegmentId: 2001, PartitionId: partID, ChannelName: ch,
		SegmentLevel: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		NumOfRows: numRows, ManifestPath: manifestUnmat,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 0, ChildFields: []int64{0, 1, 100}, Format: "parquet", Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: f0Unmat, EntriesNum: numRows, TimestampFrom: 10, TimestampTo: 20, MemorySize: 800_000}}},
			{FieldID: 101, ChildFields: []int64{101}, Format: "parquet", Binlogs: []*datapb.Binlog{{LogID: 2, LogPath: f1Unmat, EntriesNum: numRows, TimestampFrom: 10, TimestampTo: 20, MemorySize: 3_200_000}}},
		},
	}

	// Spark-backfilled nullable 128D vector: manifest has 3rd group [102], while legacy PB binlogs
	// still list only the original 2 groups (4 MB).
	segBackfilled := &datapb.SegmentDescription{
		SegmentId: 2002, PartitionId: partID, ChannelName: ch,
		SegmentLevel: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		NumOfRows: numRows, ManifestPath: manifestBackfilled,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 0, ChildFields: []int64{0, 1, 100}, Format: "parquet", Binlogs: []*datapb.Binlog{{LogID: 3, LogPath: f0Backfilled, EntriesNum: numRows, TimestampFrom: 30, TimestampTo: 40, MemorySize: 800_000}}},
			{FieldID: 101, ChildFields: []int64{101}, Format: "parquet", Binlogs: []*datapb.Binlog{{LogID: 4, LogPath: f1Backfilled, EntriesNum: numRows, TimestampFrom: 30, TimestampTo: 40, MemorySize: 3_200_000}}},
		},
	}

	snapshot.Segments = []*datapb.SegmentDescription{segUnmat, segBackfilled}
	snapshot.SegmentIDs = []int64{2001, 2002}

	targetStore := newSnapshotExporterStoreMock(t, func(ctx context.Context, _, src, _, dst string) error {
		payload, err := cm.Read(ctx, src)
		if err != nil {
			return err
		}
		return cm.Write(ctx, dst, payload)
	})
	sourceURI, err := sharedsnapshot.NewSnapshotWriter(cm).Save(ctx, snapshot)
	require.NoError(t, err)

	req := &datapb.SnapshotExportCopyRequest{
		TaskId: 1, SegmentEnd: 2,
		SnapshotId:           snapshot.SnapshotInfo.GetId(),
		CollectionId:         snapshot.SnapshotInfo.GetCollectionId(),
		SnapshotMetadataPath: sourceURI,
		TargetUri:            path.Join(cm.RootPath(), "exported"),
		SourceStorageConfig:  &indexpb.StorageConfig{},
	}
	resolved := &sharedsnapshot.ResolvedForeignStorage{
		ForeignCM:            cm,
		TargetStore:          targetStore,
		ForeignStorageConfig: &indexpb.StorageConfig{},
	}
	copied, err := sharedsnapshot.ExecuteSnapshotExport(ctx, req, cm, resolved, make(chan struct{}, 2), nil)
	require.NoError(t, err)
	final, err := sharedsnapshot.FinalizeSnapshotExport(ctx, req, []*datapb.SnapshotExportCopyTask{{TaskId: 1, SegmentEnd: 2, Result: copied}}, cm, resolved)
	require.NoError(t, err)
	require.NoError(t, commitSnapshotExportMetadata(ctx, cm, req.GetTargetUri(), final.MetadataURI))

	readBack, err := sharedsnapshot.NewSnapshotReader(cm).ReadSnapshot(ctx, final.MetadataURI, true)
	require.NoError(t, err)
	require.Len(t, readBack.Segments, 2)
	byID := map[int64]*datapb.SegmentDescription{}
	for _, seg := range readBack.Segments {
		byID[seg.GetSegmentId()] = seg
	}

	// Unmaterialized case persists complete 4 MB / 2-group stats from PB binlogs.
	assert.Empty(t, byID[2001].GetBinlogs())
	require.NotNil(t, byID[2001].GetStats())
	assert.Equal(t, int64(4_000_000), byID[2001].GetStats().GetInsertBinlogSize())
	assert.Equal(t, int64(2), byID[2001].GetStats().GetInsertBinlogCount())
	require.Len(t, byID[2001].GetStats().GetLoadResource().GetColumnGroups(), 2)

	// Backfilled case must NOT persist stale 4 MB / 2-group insert stats into exported Stats;
	// row-level timestamps remain while insert size/count/LoadResource stay unset for worker restore.
	assert.Empty(t, byID[2002].GetBinlogs())
	require.NotNil(t, byID[2002].GetStats())
	assert.Zero(t, byID[2002].GetStats().GetInsertBinlogSize())
	assert.Zero(t, byID[2002].GetStats().GetInsertBinlogCount())
	assert.Nil(t, byID[2002].GetStats().GetLoadResource())
	assert.Empty(t, byID[2002].GetStats().GetFormats())
	assert.Equal(t, uint64(30), byID[2002].GetStats().GetTimestampFrom())
	assert.Equal(t, uint64(40), byID[2002].GetStats().GetTimestampTo())
}
