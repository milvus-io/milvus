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

package loadresource

import (
	"context"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestDaxLoadingEstimateOnlyExcludesConfirmedRawDiskBytes(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		{FieldID: 102, Name: "json", DataType: schemapb.DataType_JSON},
	}}
	info := &querypb.SegmentLoadInfo{
		StorageVersion: storage.StorageV3, ManifestPath: "segment/_metadata/manifest-1.avro", NumOfRows: 10,
		Stats: &datapb.Statistics{LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
			{GroupId: 7, FieldIds: []int64{100}, MemorySize: 700},
			{GroupId: 19, FieldIds: []int64{101}, MemorySize: 200},
			{GroupId: 23, FieldIds: []int64{102}, MemorySize: 100},
		}}},
		IndexInfos:       []*querypb.FieldIndexInfo{{FieldID: 100, IndexFilePaths: []string{"index"}}},
		Statslogs:        []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 111}}}},
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{102: {MemorySize: 50}},
		TextStatsLogs:    map[int64]*datapb.TextIndexStats{100: {MemorySize: 30}},
	}
	indexEstimate := mockey.Mock(EstimateIndexLoadResourceWithRunner).Return(IndexResourceUsage{MaxMemoryBytes: 123, MaxDiskBytes: 70}, nil).Build()
	defer indexEstimate.UnPatch()
	options := SegmentLoadingEstimateOptions{
		MmapScalarField: true, MmapVectorField: true, MmapJSONStats: true,
		JSONKeyStatsExpansionFactor: 2, TextIndexExpansionFactor: 3,
	}
	baseline, err := EstimateSegmentLoadingResource(context.Background(), schema, info, options, nil)
	require.NoError(t, err)
	require.EqualValues(t, 1260, baseline.DiskBytes)
	options.DaxRawFieldIDs = map[int64]struct{}{100: {}, 101: {}}
	got, err := EstimateSegmentLoadingResource(context.Background(), schema, info, options, nil)
	require.NoError(t, err)
	require.EqualValues(t, 360, got.DiskBytes) // JSON raw + index + JSON stats + text index.
	require.Equal(t, baseline.MemoryBytes, got.MemoryBytes)
	require.Equal(t, baseline.MmapFieldCount, got.MmapFieldCount)

	t.Run("partial_group_keeps_whole_disk_charge", func(t *testing.T) {
		mixed := proto.Clone(info).(*querypb.SegmentLoadInfo)
		mixed.Stats.LoadResource.ColumnGroups = []*datapb.ColumnGroupStatistics{{GroupId: 7, FieldIds: []int64{100, 102}, MemorySize: 1000}}
		got, err := EstimateSegmentLoadingResource(context.Background(), schema, mixed, options, nil)
		require.NoError(t, err)
		require.Equal(t, baseline.DiskBytes, got.DiskBytes)
	})
	for _, version := range []int64{storage.StorageV1, storage.StorageV2} {
		t.Run("legacy_"+strconv.FormatInt(version, 10), func(t *testing.T) {
			legacy := proto.Clone(info).(*querypb.SegmentLoadInfo)
			legacy.BinlogPaths, _ = ResolveSegmentEstimateLogs(schema, info)
			legacy.StorageVersion = version
			got, err := EstimateSegmentLoadingResource(context.Background(), schema, legacy, options, nil)
			require.NoError(t, err)
			require.Equal(t, baseline, got)
		})
	}
	options.MmapScalarField, options.MmapVectorField = false, false
	withoutDax := options
	withoutDax.DaxRawFieldIDs = nil
	dram, err := EstimateSegmentLoadingResource(context.Background(), schema, info, withoutDax, nil)
	require.NoError(t, err)
	got, err = EstimateSegmentLoadingResource(context.Background(), schema, info, options, nil)
	require.NoError(t, err)
	require.Equal(t, dram, got) // Exemption never removes DRAM or temporary memory.
}

func TestExternalDaxLoadingMemory(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	warmupKey := params.QueryNodeCfg.TieredWarmupVectorIndex.Key
	previousWarmup := params.QueryNodeCfg.TieredWarmupVectorIndex.GetValue()
	require.NoError(t, params.Save(warmupKey, common.WarmupDisable))
	t.Cleanup(func() { require.NoError(t, params.Save(warmupKey, previousWarmup)) })

	for _, tc := range []struct {
		name                          string
		scalarMmap, vectorMmap        bool
		collectionMmap, fieldMmap     string
		vectorField, functionOutput   bool
		mixedFields, internal, daxOff bool
		version                       int64
		retain                        bool
	}{
		{name: "scalar_global", version: storage.StorageV3, scalarMmap: true, retain: true},
		{name: "vector_global", version: storage.StorageV3, vectorMmap: true, vectorField: true, retain: true},
		{name: "mmap_disabled", version: storage.StorageV3},
		{name: "unused_vector_mmap", version: storage.StorageV3, vectorMmap: true},
		{name: "dax_disabled", version: storage.StorageV3, scalarMmap: true, daxOff: true},
		{name: "v1", scalarMmap: true, version: storage.StorageV1},
		{name: "v2", scalarMmap: true, version: storage.StorageV2},
		{name: "internal", version: storage.StorageV3, scalarMmap: true, internal: true},
		{name: "collection_enables", version: storage.StorageV3, collectionMmap: "true", retain: true},
		{name: "collection_disables", version: storage.StorageV3, scalarMmap: true, collectionMmap: "false"},
		{name: "field_overrides_collection_on", version: storage.StorageV3, collectionMmap: "true", fieldMmap: "false"},
		{name: "field_overrides_collection_off", version: storage.StorageV3, collectionMmap: "false", fieldMmap: "true", retain: true},
		{name: "virtual_pk_does_not_select_dax", version: storage.StorageV3, scalarMmap: true, fieldMmap: "false"},
		{name: "mixed_field_settings", version: storage.StorageV3, fieldMmap: "true", mixedFields: true, retain: true},
		{name: "native_case_insensitive_true", version: storage.StorageV3, fieldMmap: "TrUe", retain: true},
		{name: "native_numeric_false", version: storage.StorageV3, scalarMmap: true, fieldMmap: "1"},
		{name: "native_short_false", version: storage.StorageV3, scalarMmap: true, collectionMmap: "t"},
		{name: "function_output_selects_dax", version: storage.StorageV3, fieldMmap: "false", functionOutput: true, retain: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const rawBytes, statsBytes = 64 << 20, 8 << 20
			field := &schemapb.FieldSchema{
				FieldID: 100, Name: "value", ExternalField: "payload", DataType: schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: common.WarmupDisable}},
			}
			if tc.fieldMmap != "" {
				field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.MmapEnabledKey, Value: tc.fieldMmap})
			}
			if tc.vectorField {
				field.DataType = schemapb.DataType_FloatVector
				field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.DimKey, Value: "4"})
			}
			schema := &schemapb.CollectionSchema{
				ExternalSource: "s3://bucket/source", ExternalSpec: `{"format":"parquet"}`,
				Fields: []*schemapb.FieldSchema{
					{FieldID: 200, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					field,
				},
			}
			if tc.collectionMmap != "" {
				schema.Properties = []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: tc.collectionMmap}}
			}
			fieldIDs := []int64{100, 200}
			if tc.mixedFields || tc.functionOutput {
				other := &schemapb.FieldSchema{
					FieldID: 101, Name: "other", ExternalField: "other", DataType: schemapb.DataType_Int64,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.WarmupKey, Value: common.WarmupDisable},
						{Key: common.MmapEnabledKey, Value: "false"},
					},
				}
				if tc.functionOutput {
					other.ExternalField = ""
					other.IsFunctionOutput = true
					other.TypeParams[1].Value = "true"
				}
				schema.Fields = append(schema.Fields, other)
				fieldIDs = append(fieldIDs, other.FieldID)
			}
			if tc.internal {
				schema.ExternalSource = ""
				schema.ExternalSpec = ""
				field.ExternalField = ""
			}
			info := &querypb.SegmentLoadInfo{
				StorageVersion: tc.version, NumOfRows: 1024,
				BinlogPaths: []*datapb.FieldBinlog{{
					FieldID: 0, ChildFields: fieldIDs,
					Binlogs: []*datapb.Binlog{{MemorySize: rawBytes, LogSize: rawBytes, EntriesNum: 1024}},
				}},
				Statslogs: []*datapb.FieldBinlog{{FieldID: 200, Binlogs: []*datapb.Binlog{{MemorySize: statsBytes}}}},
			}
			options := SegmentLoadingEstimateOptions{
				MmapScalarField: tc.scalarMmap, MmapVectorField: tc.vectorMmap, ExternalRawDataFactor: 2,
			}
			baseline, err := EstimateSegmentLoadingResource(context.Background(), schema, info, options, nil)
			require.NoError(t, err)
			require.EqualValues(t, statsBytes, baseline.MemoryBytes)

			options.MmapDaxEnabled = !tc.daxOff
			got, err := EstimateSegmentLoadingResource(context.Background(), schema, info, options, nil)
			require.NoError(t, err)
			require.Equal(t, baseline.DiskBytes, got.DiskBytes)
			if !tc.retain {
				require.Equal(t, baseline, got)
				return
			}
			require.GreaterOrEqual(t, got.MemoryBytes, uint64(rawBytes+statsBytes))
			require.EqualValues(t, rawBytes/1024, info.GetEstimatedBytesPerRow())

			// DAX with disabled warmup must budget the same load as the
			// pre-existing synchronous file-mmap path for the same schema.
			options.MmapDaxEnabled = false
			field.TypeParams[0].Value = "sync"
			if tc.vectorField {
				schema.Properties = append(schema.Properties, &commonpb.KeyValuePair{Key: common.WarmupVectorIndexKey, Value: "sync"})
			}
			syncUsage, err := EstimateSegmentLoadingResource(context.Background(), schema, info, options, nil)
			require.NoError(t, err)
			require.Equal(t, syncUsage, got)
		})
	}
}
