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

package importutilv2

import (
	"context"
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestEstimateSnapshotSegmentSize(t *testing.T) {
	ctx := context.Background()
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64},
		},
	}

	t.Run("prefers_field_logical_sizes", func(t *testing.T) {
		seg := &datapb.SegmentDescription{
			NumOfRows: 100,
			FieldLogicalSizes: &datapb.FieldLogicalSizes{
				Fields: map[int64]*datapb.FieldLogicalSize{
					100: {PayloadBytes: 800, ValidityBits: 10},
					101: {PayloadBytes: 800, ValidityBits: 6},
				},
			},
			Stats: &datapb.Statistics{InsertBinlogSize: 9999},
		}
		packing, decoded, rows := EstimateSnapshotSegmentSize(ctx, nil, nil, schema, seg)
		require.Equal(t, int64(1602), packing)
		require.Equal(t, int64(1602), decoded)
		require.Equal(t, int64(100), rows)
	})

	t.Run("uses_stats_insert_binlog_size", func(t *testing.T) {
		seg := &datapb.SegmentDescription{
			NumOfRows: 250,
			Stats:     &datapb.Statistics{InsertBinlogSize: 4096},
		}
		packing, decoded, rows := EstimateSnapshotSegmentSize(ctx, nil, nil, schema, seg)
		require.Equal(t, int64(4096), packing)
		require.Equal(t, int64(4096), decoded)
		require.Equal(t, int64(250), rows)
	})

	t.Run("uses_v2_binlogs_memory_or_log_size", func(t *testing.T) {
		segMem := &datapb.SegmentDescription{
			NumOfRows: 50,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 1000, LogSize: 300}}},
				{FieldID: 101, Binlogs: []*datapb.Binlog{{MemorySize: 2000, LogSize: 500}}},
			},
		}
		packing, decoded, rows := EstimateSnapshotSegmentSize(ctx, nil, nil, schema, segMem)
		require.Equal(t, int64(3000), packing)
		require.Equal(t, int64(3000), decoded)
		require.Equal(t, int64(50), rows)

		// Missing MemorySize on one binlog falls back to physical LogSize with decoded=0.
		segPartial := &datapb.SegmentDescription{
			NumOfRows: 50,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 1000, LogSize: 300}}},
				{FieldID: 101, Binlogs: []*datapb.Binlog{{MemorySize: 0, LogSize: 500}}},
			},
		}
		packing, decoded, rows = EstimateSnapshotSegmentSize(ctx, nil, nil, schema, segPartial)
		require.Equal(t, int64(800), packing)
		require.Equal(t, int64(0), decoded)
		require.Equal(t, int64(50), rows)
	})

	t.Run("falls_back_to_schema_row_estimate", func(t *testing.T) {
		seg := &datapb.SegmentDescription{
			NumOfRows:      100,
			StorageVersion: storage.StorageV3,
		}
		packing, decoded, rows := EstimateSnapshotSegmentSize(ctx, nil, nil, schema, seg)
		require.Positive(t, packing)
		require.Zero(t, decoded)
		require.Equal(t, int64(100), rows)
	})
}

func TestExpandSnapshotImportSourceBypasses256KiBWhenUnbounded(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.DataCoordCfg.MaxFilesPerImportReq.Key, "4096")
	defer params.Reset(params.DataCoordCfg.MaxFilesPerImportReq.Key)
	patch := mockey.Mock(snapshotstorage.InstanceConfigFromParamtable).To(func(*paramtable.ComponentParam) *objectstorage.Config {
		return &objectstorage.Config{Address: "localhost:9000", BucketName: "source", CloudProvider: "aws"}
	}).Build()
	defer patch.UnPatch()

	schema := &schemapb.CollectionSchema{
		Name: "target",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}

	// Build 3000 segments whose expanded descriptors exceed 256 KiB.
	const segCount = 3000
	segments := make([]*datapb.SegmentDescription, 0, segCount)
	for i := 1; i <= segCount; i++ {
		base := fmt.Sprintf("root/insert_log/1/10/%d_very_long_segment_path_padding_to_exceed_256kib", i)
		segments = append(segments, &datapb.SegmentDescription{
			SegmentId:       int64(i),
			PartitionId:     10,
			ChannelName:     "ch0",
			SegmentLevel:    datapb.SegmentLevel_L1,
			StorageVersion:  storage.StorageV3,
			ManifestPath:    packed.MarshalManifestPath(base, 1),
			CommitTimestamp: 100,
			NumOfRows:       1000,
			Stats:           &datapb.Statistics{InsertBinlogSize: 4096},
		})
	}
	snapshot := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 2, CollectionId: 1},
		Collection: &datapb.CollectionDescription{
			Schema:     schema,
			Partitions: map[string]int64{"_default": 10},
		},
		Segments: segments,
		Layout:   datapb.SnapshotLayout_SnapshotLayoutReferenced,
	}
	metadata := &datapb.SnapshotMetadata{
		FormatVersion: int32(snapshotstorage.SnapshotFormatVersion),
		SnapshotInfo:  snapshot.SnapshotInfo,
		Collection:    snapshot.Collection,
		Layout:        snapshot.Layout,
	}
	readMeta := mockey.Mock((*snapshotstorage.SnapshotReader).ReadMetadata).Return(metadata, nil).Build()
	defer readMeta.UnPatch()
	readSnap := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshotFromMetadata).Return(snapshot, nil).Build()
	defer readSnap.UnPatch()

	uri := "s3://source/root/snapshots/1/metadata/2.json"
	options := Options{
		{Key: BackupFlag, Value: "true"},
		{Key: SourceType, Value: SourceTypeSnapshot},
		{Key: SnapshotSourceURI, Value: uri},
		{Key: SnapshotLayout, Value: "referenced"},
	}
	cm := storage.NewLocalChunkManager()

	// Catalog-bounded V2 mode rejects > 256 KiB.
	_, err := ExpandSnapshotImportSource(context.Background(), []int64{10}, cm, schema, uri, options, metadata, SnapshotExpandOptions{
		MaxPlanBytes: SnapshotSourcePlanMaxBytes,
	})
	require.ErrorIs(t, err, merr.ErrImportFailed)
	require.Contains(t, err.Error(), "256 KiB")

	// Unbounded V3 mode (with metadata==nil LoadMetadata & IncludeSizes) succeeds.
	expanded, err := ExpandSnapshotImportSource(context.Background(), []int64{10}, cm, schema, uri, options, nil, SnapshotExpandOptions{
		MaxPlanBytes:        0,
		ManifestReadPermits: 4,
		LoadMetadata:        true,
		IncludeSizes:        true,
	})
	require.NoError(t, err)
	require.Len(t, expanded.Files, segCount)
	require.Equal(t, int64(4096), expanded.Files[0].PackingBytes)
	require.Equal(t, int64(4096), expanded.Files[0].DecodedBytes)
	require.Equal(t, int64(1000), expanded.Files[0].NumRows)

	// Single-scope task validation with maxPlanBytes=0 (used by PrepareSnapshotDeletes)
	// accepts > 256 KiB scopes, whereas catalog-bounded validation still rejects them.
	expandedFiles := make([]*internalpb.ImportFile, len(expanded.Files))
	for i, entry := range expanded.Files {
		expandedFiles[i] = entry.File
	}
	require.ErrorContains(t, ValidateSnapshotImportTask(expandedFiles, expanded.Options, nil), "256 KiB")
	require.NoError(t, ValidateSnapshotImportTaskWithLimit(expandedFiles, expanded.Options, nil, 0))
}

func TestFilterAndValidateSnapshotReshardTask(t *testing.T) {
	sharedVersion := EncodeSnapshotSourceVersion(SnapshotSourceCapabilities{SharedL0: true, PartitionMapping: true})
	m1 := packed.MarshalManifestPath("root/insert_log/1/10/1", 1)
	m2 := packed.MarshalManifestPath("root/insert_log/1/20/2", 1)
	files := []*internalpb.ImportFile{
		{
			Id: 1,
			SnapshotSource: &internalpb.SnapshotImportSource{
				Version: sharedVersion, ManifestPath: m1,
				SourceChannel: "ch0", SourcePartitionId: 10, TargetPartitionId: 100,
			},
		},
		{
			Id: 2,
			SnapshotSource: &internalpb.SnapshotImportSource{
				Version: sharedVersion, ManifestPath: m2,
				SourceChannel: "ch1", SourcePartitionId: 20, TargetPartitionId: 200,
			},
		},
	}
	allL0 := []*internalpb.SnapshotImportL0Source{
		{SourceChannel: "ch0", SourcePartitionId: common.AllPartitionsID, LegacyL0Deltalogs: []string{"root/delta/ch0_all"}},
		{SourceChannel: "ch0", SourcePartitionId: 10, LegacyL0Deltalogs: []string{"root/delta/ch0_p10"}},
		{SourceChannel: "ch1", SourcePartitionId: 20},
		{SourceChannel: "ch2", SourcePartitionId: 30, LegacyL0Deltalogs: []string{"root/delta/unused"}},
	}

	filtered, err := FilterSnapshotTaskL0Sources(files, allL0)
	require.NoError(t, err)
	require.Len(t, filtered, 3)

	options := Options{
		{Key: BackupFlag, Value: "true"},
		{Key: SourceType, Value: SourceTypeSnapshot},
		{Key: PartitionMapping, Value: `{"p1":"t1","p2":"t2"}`},
	}
	require.NoError(t, ValidateSnapshotReshardTask(files, options, filtered))
	require.NoError(t, ValidateSnapshotReshardTaskPartitions(files, []int64{100, 200}))
	require.ErrorIs(t, ValidateSnapshotReshardTaskPartitions(files, []int64{100}), merr.ErrServiceInternal)

	// Missing exact scope fails loudly.
	_, err = FilterSnapshotTaskL0Sources(files, allL0[:2])
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// Unexpanded preparation descriptor is rejected for worker dispatch.
	prep := []*internalpb.ImportFile{{SnapshotSource: &internalpb.SnapshotImportSource{Version: SnapshotPreparationVersion}}}
	require.ErrorIs(t, ValidateSnapshotReshardTask(prep, options, nil), merr.ErrServiceUnimplemented)
}
