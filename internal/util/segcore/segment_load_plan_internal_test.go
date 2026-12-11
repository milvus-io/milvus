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

package segcore

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestExternalRowEstimateBeforeNativeConversion(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, ExternalField: "value", DataType: schemapb.DataType_Int64}}}
	collection := &CCollection{schema: schema}
	for _, operation := range []string{"create", "prepared_reopen", "legacy_reopen"} {
		t.Run(operation, func(t *testing.T) {
			info := &querypb.SegmentLoadInfo{
				NumOfRows:   10,
				BinlogPaths: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 1000}}}},
			}
			stop := errors.New("stop before native call")
			called := false
			patch := mockey.Mock(convertToSegcoreSegmentLoadInfo).To(func(input *querypb.SegmentLoadInfo, manifest *packed.LoadManifest, origin packed.ManifestReadOrigin) (*segcorepb.SegmentLoadInfo, error) {
				called = true
				require.Nil(t, manifest)
				require.EqualValues(t, 100, input.GetEstimatedBytesPerRow())
				if operation == "create" {
					require.Equal(t, packed.ManifestReadCreate, origin)
				} else {
					require.Equal(t, packed.ManifestReadReopen, origin)
				}
				return nil, stop
			}).Build()
			defer patch.UnPatch()
			var err error
			switch operation {
			case "create":
				_, err = CreateCSegment(&CreateCSegmentRequest{Collection: collection, LoadInfo: info})
			case "prepared_reopen":
				_, err = PrepareSegmentLoadPlan(context.Background(), nil, schema, 0, info, false)
			case "legacy_reopen":
				err = (&cSegmentImpl{}).Reopen(context.Background(), &ReopenRequest{Collection: collection, LoadInfo: info})
			}
			require.True(t, called)
			require.ErrorIs(t, err, stop)
		})
	}
}

func TestPreparedPlanNativeResourceProfile(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	dir := t.TempDir()
	oldPath := params.LocalStorageCfg.Path.SwapTempValue(dir)
	defer params.LocalStorageCfg.Path.SwapTempValue(oldPath)
	oldMmapPath := params.QueryNodeCfg.MmapDirPath.SwapTempValue(dir)
	defer params.QueryNodeCfg.MmapDirPath.SwapTempValue(oldMmapPath)
	require.NoError(t, initcore.InitLocalChunkManager(dir))
	require.NoError(t, initcore.InitMmapManager(params, 1))
	require.NoError(t, initcore.InitTieredStorage(params))
	key := params.QueryNodeCfg.TieredEvictionEnabled.Key
	old := params.QueryNodeCfg.TieredEvictionEnabled.GetValue()
	defer params.Save(key, old)
	schema := &schemapb.CollectionSchema{Name: "profile", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
	}}
	collection, err := CreateCCollection(&CreateCCollectionRequest{CollectionID: 100, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()
	info := &querypb.SegmentLoadInfo{
		SegmentID: 100, CollectionID: 100, NumOfRows: 10,
		BinlogPaths: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{EntriesNum: 10, MemorySize: 80, LogPath: "/must/not/read/profile"}}}},
	}
	segment, err := CreateCSegment(&CreateCSegmentRequest{Collection: collection, SegmentID: 100, SegmentType: SegmentTypeSealed, LoadInfo: info})
	require.NoError(t, err)
	defer segment.Release()
	for _, tiered := range []string{"false", "true"} {
		require.NoError(t, params.Save(key, tiered))
		plan, err := PrepareSegmentLoadPlan(context.Background(), segment, schema, 0, info, true)
		require.NoError(t, err)
		require.False(t, plan.HasIndexLoads)
		require.Equal(t, tiered == "false", plan.NativeCostsReserved)
		require.EqualValues(t, 80, plan.NativeAdded.MemoryBytes)
		require.EqualValues(t, 80, plan.NativeOverhead.MemoryBytes)
		if tiered == "false" {
			require.EqualValues(t, 160, plan.EstimateLoadingResource(schema, info).MemoryBytes)
		} else {
			require.Zero(t, plan.EstimateLoadingResource(schema, info).MemoryBytes)
		}
		estimate := plan.ResourceEstimate
		plan.Close()
		peak := loadresource.AggregateLoadResources([]loadresource.LoadResourceEstimate{estimate})
		require.EqualValues(t, 160, peak.MemoryBytes)
		require.Zero(t, peak.DiskBytes)
	}
	t.Run("companion costs are deferred and use captured options", func(t *testing.T) {
		calls := 0
		patch := mockey.Mock(loadresource.PreparedLoadingResource).To(func(_ *schemapb.CollectionSchema, _ *querypb.SegmentLoadInfo, native loadresource.SegmentResourceUsage, options loadresource.SegmentLoadingEstimateOptions) loadresource.SegmentResourceUsage {
			calls++
			require.False(t, options.TieredEvictionEnabled)
			return native
		}).Build()
		defer patch.UnPatch()
		require.NoError(t, params.Save(key, "false"))
		plan, err := PrepareSegmentLoadPlan(t.Context(), segment, schema, 0, info, true)
		require.NoError(t, err)
		defer plan.Close()
		require.Zero(t, calls, "native preparation must not scan companion metadata")
		require.NoError(t, params.Save(key, "true"))
		require.Equal(t, plan.NativeLoading, plan.EstimateLoadingResource(schema, info))
		require.Equal(t, 1, calls)
	})
	info.IndexInfos = []*querypb.FieldIndexInfo{{
		FieldID: 100, IndexID: 1, BuildID: 1, NumRows: 10, IndexSize: 80,
		IndexFilePaths: []string{"/must/not/read/index"},
		IndexParams:    []*commonpb.KeyValuePair{{Key: "index_type", Value: "INVERTED"}},
	}}
	indexed, err := PrepareSegmentLoadPlan(context.Background(), segment, schema, 0, info, false)
	require.NoError(t, err)
	defer indexed.Close()
	require.True(t, indexed.HasIndexLoads)

	t.Run("JSON stats expansion reaches native plan", func(t *testing.T) {
		jsonSchema := proto.Clone(schema).(*schemapb.CollectionSchema)
		jsonSchema.Fields = append(jsonSchema.Fields, &schemapb.FieldSchema{FieldID: 101, Name: "json", DataType: schemapb.DataType_JSON})
		jsonCollection, err := CreateCCollection(&CreateCCollectionRequest{CollectionID: 100, Schema: jsonSchema})
		require.NoError(t, err)
		defer jsonCollection.Release()
		jsonInfo := proto.Clone(info).(*querypb.SegmentLoadInfo)
		jsonInfo.IndexInfos = nil
		jsonInfo.BinlogPaths = append(jsonInfo.BinlogPaths, &datapb.FieldBinlog{FieldID: 101, Binlogs: []*datapb.Binlog{{EntriesNum: 10, MemorySize: 100, LogPath: "/must/not/read/json"}}})
		jsonSegment, err := CreateCSegment(&CreateCSegmentRequest{Collection: jsonCollection, SegmentID: 100, SegmentType: SegmentTypeSealed, LoadInfo: jsonInfo})
		require.NoError(t, err)
		defer jsonSegment.Release()
		baseline, err := PrepareSegmentLoadPlan(context.Background(), jsonSegment, jsonSchema, 0, jsonInfo, false)
		require.NoError(t, err)
		defer baseline.Close()
		jsonInfo.JsonKeyStatsLogs = map[int64]*datapb.JsonKeyStats{101: {FieldID: 101, Version: 1, BuildID: 1, MemorySize: 1000, LogSize: 100, Files: []string{"/must/not/read/json_stats"}, JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion}}
		factor := params.QueryNodeCfg.JSONKeyStatsExpansionFactor.SwapTempValue("1.5")
		defer params.QueryNodeCfg.JSONKeyStatsExpansionFactor.SwapTempValue(factor)
		plan, err := PrepareSegmentLoadPlan(context.Background(), jsonSegment, jsonSchema, 0, jsonInfo, false)
		require.NoError(t, err)
		defer plan.Close()
		require.EqualValues(t, 1500, plan.NativeAdded.MemoryBytes+plan.NativeAdded.DiskBytes-baseline.NativeAdded.MemoryBytes-baseline.NativeAdded.DiskBytes)
	})
}

func TestPreparedReadStatePlanUsesCollectionScope(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	dir := t.TempDir()
	oldPath := params.LocalStorageCfg.Path.SwapTempValue(dir)
	defer params.LocalStorageCfg.Path.SwapTempValue(oldPath)
	oldMmapPath := params.QueryNodeCfg.MmapDirPath.SwapTempValue(dir)
	defer params.QueryNodeCfg.MmapDirPath.SwapTempValue(oldMmapPath)
	require.NoError(t, initcore.InitLocalChunkManager(dir))
	require.NoError(t, initcore.InitMmapManager(params, 1))
	require.NoError(t, initcore.InitTieredStorage(params))
	schema := &schemapb.CollectionSchema{Name: "scope", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "included", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "excluded", DataType: schemapb.DataType_Int64},
	}}
	collection, err := CreateCCollection(&CreateCCollectionRequest{CollectionID: 100, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()
	info := &querypb.SegmentLoadInfo{
		SegmentID: 100, CollectionID: 100, NumOfRows: 10,
		BinlogPaths: []*datapb.FieldBinlog{
			{FieldID: 100, Binlogs: []*datapb.Binlog{{EntriesNum: 10, MemorySize: 80, LogPath: "/must/not/read/pk"}}},
			{FieldID: 101, Binlogs: []*datapb.Binlog{{EntriesNum: 10, MemorySize: 80, LogPath: "/must/not/read/included"}}},
			{FieldID: 102, Binlogs: []*datapb.Binlog{{EntriesNum: 10, MemorySize: 8000, LogPath: "/must/not/read/excluded"}}},
		},
	}
	segment, err := CreateCSegment(&CreateCSegmentRequest{Collection: collection, SegmentID: 100, SegmentType: SegmentTypeSealed, LoadInfo: &querypb.SegmentLoadInfo{SegmentID: 100, CollectionID: 100}})
	require.NoError(t, err)
	defer segment.Release()
	plan, err := PrepareReadStateLoadPlan(context.Background(), segment, &ReopenRequest{Collection: collection, LoadInfo: info, LoadFields: []int64{100, 101}, FieldHints: []int64{100, 101}})
	require.NoError(t, err)
	defer plan.Close()
	require.EqualValues(t, 160, plan.NativeAdded.MemoryBytes, "the plan must exclude field 102 even though its binlogs are supplied")
}

func TestPreparedIndexEncryptionConversion(t *testing.T) {
	for _, state := range []indexpb.IndexEncryptionState{indexpb.IndexEncryptionState_INDEX_ENCRYPTION_UNKNOWN, indexpb.IndexEncryptionState_INDEX_ENCRYPTION_PLAIN, indexpb.IndexEncryptionState_INDEX_ENCRYPTION_ENCRYPTED} {
		result := convertFieldIndexInfos([]*querypb.FieldIndexInfo{{FieldID: 100, EncryptionState: state}})
		require.Equal(t, state, result[0].GetEncryptionState())
	}
}
