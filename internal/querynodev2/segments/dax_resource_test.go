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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package segments

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestConfirmedDaxRawFieldIDs(t *testing.T) {
	base := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64},
		{FieldID: 101, DataType: schemapb.DataType_FloatVector},
	}}
	mmap := func(value string) []*commonpb.KeyValuePair {
		return []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: value}}
	}
	for _, tc := range []struct {
		name       string
		format     string
		columns    []string
		vectorMmap bool
		collection string
		scalar     string
		want       []int64
	}{
		{name: "ordinary_scalar", format: "parquet", columns: []string{"100"}, want: []int64{100}},
		{name: "vector_disabled", format: "parquet", columns: []string{"101"}},
		{name: "vector_enabled", format: "parquet", columns: []string{"101"}, vectorMmap: true, want: []int64{101}},
		{name: "mixed_mmap_group", format: "parquet", columns: []string{"100", "101"}, vectorMmap: true, want: []int64{100, 101}},
		{name: "mixed_backing_keeps_estimate", format: "parquet", columns: []string{"100", "101"}},
		{name: "vortex_keeps_estimate", format: "vortex", columns: []string{"100"}},
		{name: "unknown_format", columns: []string{"100"}},
		{name: "unknown_column", format: "parquet", columns: []string{"100", "999"}},
		{name: "struct_column", format: "parquet", columns: []string{"struct"}},
		{name: "field_disables_mmap", format: "parquet", columns: []string{"100"}, scalar: "false"},
		{name: "native_rejects_numeric_true", format: "parquet", columns: []string{"100"}, scalar: "1"},
		{name: "native_accepts_case_insensitive_true", format: "parquet", columns: []string{"100"}, scalar: "TrUe", want: []int64{100}},
		{name: "collection_disables_mmap", format: "parquet", columns: []string{"100"}, collection: "false"},
		{name: "field_overrides_collection", format: "parquet", columns: []string{"100"}, collection: "false", scalar: "true", want: []int64{100}},
		{name: "collection_enables_vector", format: "parquet", columns: []string{"101"}, collection: "true", want: []int64{101}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := proto.Clone(base).(*schemapb.CollectionSchema)
			if tc.collection != "" {
				schema.Properties = mmap(tc.collection)
			}
			if tc.scalar != "" {
				schema.Fields[0].TypeParams = mmap(tc.scalar)
			}
			got := confirmedDaxRawFieldIDs(schema, []packed.ColumnGroupEntry{{Format: tc.format, Columns: tc.columns}}, true, tc.vectorMmap)
			require.Len(t, got, len(tc.want))
			for _, id := range tc.want {
				require.Contains(t, got, id)
			}
		})
	}
}

// Exercise the opened manifest -> estimator -> admission -> reservation path.
// Only the sampled disk usage is synthetic; no DAX device is needed here.
func TestDaxRawDiskAdmission(t *testing.T) {
	paramtable.InitWithBaseTable(paramtable.NewBaseTable(
		paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files([]string{})))
	params := paramtable.Get()
	for key, value := range map[string]string{
		params.QueryNodeCfg.MmapDaxEnabled.Key:         "true",
		params.QueryNodeCfg.MmapScalarField.Key:        "true",
		params.QueryNodeCfg.TieredEvictionEnabled.Key:  "false",
		params.QueryNodeCfg.DiskCapacityLimit.Key:      "1",
		params.QueryNodeCfg.MaxDiskUsagePercentage.Key: "90",
	} {
		require.NoError(t, params.Save(key, value))
		t.Cleanup(func() { require.NoError(t, params.Reset(key)) })
	}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	root := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	manifestPath, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(filepath.Join(root, "segment"), packed.ManifestEarliest), config, &packed.ManifestUpdates{
		ColumnGroups: []packed.ColumnGroupEntry{{
			Columns: []string{"100"}, Format: "parquet",
			Files: []packed.ColumnGroupFileEntry{{Path: filepath.Join(root, "raw.parquet"), StartIndex: 0, EndIndex: 100}},
		}},
	})
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(context.Background(), manifestPath, config)
	require.NoError(t, err)
	defer manifest.Close()
	ctx := packed.WithLoadManifest(context.Background(), manifest)
	info := &querypb.SegmentLoadInfo{
		SegmentID: 1, StorageVersion: storage.StorageV3, ManifestPath: manifestPath, NumOfRows: 100,
		Stats: &datapb.Statistics{LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
			// The logical group ID deliberately differs from the manifest ordinal.
			{GroupId: 73, FieldIds: []int64{100}, MemorySize: 1 << 30},
		}}},
	}
	loader := &segmentLoader{
		duf: &diskUsageFetcher{usage: atomic.NewInt64(1 << 20), err: atomic.NewError(nil)},
	}
	reservation, err := loader.ReserveLoadResourceWithSchema(ctx, schema, info)
	require.NoError(t, err)
	require.Zero(t, loader.committedResource.DiskSize)
	reservation.Release()
	require.Zero(t, loader.committedResource)

	withFiles := proto.Clone(info).(*querypb.SegmentLoadInfo)
	withFiles.TextStatsLogs = map[int64]*datapb.TextIndexStats{100: {MemorySize: 1024}}
	first, err := loader.ReserveLoadResourceWithSchema(ctx, schema, withFiles)
	require.NoError(t, err)
	defer first.Release()
	fileReservation := loader.committedResource.DiskSize
	require.Positive(t, fileReservation)
	second, err := loader.ReserveLoadResourceWithSchema(ctx, schema, withFiles)
	require.NoError(t, err)
	defer second.Release()
	require.Equal(t, 2*fileReservation, loader.committedResource.DiskSize)
	first.Release()
	require.Equal(t, fileReservation, loader.committedResource.DiskSize)
	second.Release()
	require.Zero(t, loader.committedResource)

	for _, tc := range []string{"disabled", "missing_manifest", "different_manifest", "legacy", "l0", "file_stats", "disk_full"} {
		t.Run(tc, func(t *testing.T) {
			request := proto.Clone(info).(*querypb.SegmentLoadInfo)
			loadCtx := ctx
			want := merr.ErrSegmentRequestResourceFailed
			switch tc {
			case "disabled":
				require.NoError(t, params.Save(params.QueryNodeCfg.MmapDaxEnabled.Key, "false"))
				defer params.Save(params.QueryNodeCfg.MmapDaxEnabled.Key, "true")
			case "missing_manifest":
				loadCtx = context.Background()
			case "different_manifest":
				request.ManifestPath = packed.MarshalManifestPath(filepath.Join(root, "other"), 1)
			case "legacy":
				request.StorageVersion = storage.StorageV2
				request.BinlogPaths = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 1 << 30}}}}
			case "l0":
				request.Level = datapb.SegmentLevel_L0
			case "file_stats":
				request.TextStatsLogs = map[int64]*datapb.TextIndexStats{100: {MemorySize: 1 << 30}}
			case "disk_full":
				loader.duf.usage.Store(1 << 30)
				defer loader.duf.usage.Store(1 << 20)
				want = merr.ErrServiceDiskLimitExceeded
			}
			reservation, err := loader.ReserveLoadResourceWithSchema(loadCtx, schema, request)
			require.ErrorIs(t, err, want)
			require.Nil(t, reservation)
			require.Zero(t, loader.committedResource)
		})
	}
}

func TestExternalDaxMemoryAdmission(t *testing.T) {
	paramtable.InitWithBaseTable(paramtable.NewBaseTable(
		paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files([]string{})))
	params := paramtable.Get()
	for key, value := range map[string]string{
		params.QueryNodeCfg.MmapEnabled.Key:                         "false",
		params.QueryNodeCfg.TieredEvictionEnabled.Key:               "false",
		params.QueryNodeCfg.ExternalCollectionRawDataFactor.Key:     "2",
		params.QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key: "90",
		params.QueryNodeCfg.DiskCapacityLimit.Key:                   "1",
		params.QueryNodeCfg.MaxDiskUsagePercentage.Key:              "90",
		params.QueryNodeCfg.MmapDaxEnabled.Key:                      "true",
		params.QueryNodeCfg.MmapScalarField.Key:                     "true",
	} {
		require.NoError(t, params.Save(key, value))
		t.Cleanup(func() { require.NoError(t, params.Reset(key)) })
	}
	const mib = 1 << 20
	usedMemory := uint64(100 * mib)
	// Exercise the real estimator and reservation path; only the physical
	// memory readings are mocked to make admission deterministic.
	used := mockey.Mock(hardware.GetUsedMemoryCount).To(func() uint64 { return usedMemory }).Build()
	defer used.UnPatch()
	total := mockey.Mock(hardware.GetMemoryCount).Return(uint64(1024 * mib)).Build()
	defer total.UnPatch()
	for _, tc := range []struct {
		name, dax, mmap, warmup string
		memory, disk            uint64
	}{
		{"disable", "true", "true", "disable", 72 * mib, 64 * mib},
		{"sync", "true", "true", "sync", 72 * mib, 64 * mib},
		{"async", "true", "true", "async", 72 * mib, 64 * mib},
		{"dax_off", "false", "true", "disable", 8 * mib, 64 * mib},
		{"mmap_off", "true", "false", "disable", 8 * mib, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, params.Save(params.QueryNodeCfg.MmapDaxEnabled.Key, tc.dax))
			require.NoError(t, params.Save(params.QueryNodeCfg.MmapScalarField.Key, tc.mmap))
			schema := &schemapb.CollectionSchema{
				ExternalSource: "s3://bucket/source", ExternalSpec: `{"format":"parquet"}`,
				Fields: []*schemapb.FieldSchema{
					{FieldID: 200, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{
						FieldID: 100, Name: "value", ExternalField: "payload", DataType: schemapb.DataType_Int64,
						TypeParams: []*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: tc.warmup}},
					},
				},
			}
			info := &querypb.SegmentLoadInfo{
				SegmentID: 1, StorageVersion: storage.StorageV3, NumOfRows: 1024,
				BinlogPaths: []*datapb.FieldBinlog{{
					FieldID: 0, ChildFields: []int64{100, 200},
					Binlogs: []*datapb.Binlog{{MemorySize: 64 * mib, LogSize: 64 * mib, EntriesNum: 1024}},
				}},
				Statslogs: []*datapb.FieldBinlog{{FieldID: 200, Binlogs: []*datapb.Binlog{{MemorySize: 8 * mib}}}},
			}
			loader := &segmentLoader{
				duf: &diskUsageFetcher{usage: atomic.NewInt64(mib), err: atomic.NewError(nil)},
			}
			usedMemory = 880 * mib
			reservation, err := loader.ReserveLoadResourceWithSchema(context.Background(), schema, info)
			if tc.memory == 72*mib {
				require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
				require.Nil(t, reservation)
			} else {
				require.NoError(t, err)
				reservation.Release()
			}
			require.Zero(t, loader.committedResource)

			usedMemory = 100 * mib
			first, err := loader.ReserveLoadResourceWithSchema(context.Background(), schema, info)
			require.NoError(t, err)
			defer first.Release()
			require.Equal(t, tc.memory, loader.committedResource.MemorySize)
			require.Equal(t, tc.disk, loader.committedResource.DiskSize)
			second, err := loader.ReserveLoadResourceWithSchema(context.Background(), schema, info)
			require.NoError(t, err)
			defer second.Release()
			require.Equal(t, 2*tc.memory, loader.committedResource.MemorySize)
			require.Equal(t, 2*tc.disk, loader.committedResource.DiskSize)
			first.Release()
			require.Equal(t, tc.memory, loader.committedResource.MemorySize)
			second.Release()
			require.Zero(t, loader.committedResource)
		})
	}
}
