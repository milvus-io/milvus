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
	"github.com/milvus-io/milvus/internal/storage"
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

func TestExternalRowEstimateOnlyOnNativeCopy(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, ExternalField: "value", DataType: schemapb.DataType_Int64}}}
	collection := &CCollection{schema: schema}
	for _, operation := range []string{"create", "prepared_reopen", "legacy_reopen"} {
		t.Run(operation, func(t *testing.T) {
			info := &querypb.SegmentLoadInfo{
				EstimatedBytesPerRow: 73,
				NumOfRows:            10,
				BinlogPaths:          []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 1000}}}},
			}
			stop := errors.New("stop before native call")
			called := false
			var convert func(*querypb.SegmentLoadInfo, *schemapb.CollectionSchema, *packed.LoadManifest, packed.ManifestReadOrigin) (*segcorepb.SegmentLoadInfo, error)
			patch := mockey.Mock(convertToSegcoreSegmentLoadInfo).Origin(&convert).To(func(input *querypb.SegmentLoadInfo, captured *schemapb.CollectionSchema, manifest *packed.LoadManifest, origin packed.ManifestReadOrigin) (*segcorepb.SegmentLoadInfo, error) {
				called = true
				require.Nil(t, manifest)
				converted, err := convert(input, captured, manifest, origin)
				require.NoError(t, err)
				require.EqualValues(t, 100, converted.GetEstimatedBytesPerRow())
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
				_, err = PrepareReadStateLoadPlan(context.Background(), nil, &ReopenRequest{
					Collection: collection, LoadInfo: info, LoadFields: []int64{100},
				})
			case "legacy_reopen":
				err = (&cSegmentImpl{}).Reopen(context.Background(), &ReopenRequest{Collection: collection, LoadInfo: info})
			}
			require.True(t, called)
			require.ErrorIs(t, err, stop)
			require.EqualValues(t, 73, info.GetEstimatedBytesPerRow())
		})
	}
}

func TestPreparedReadStateRejectsMissingMetadata(t *testing.T) {
	for _, req := range []*ReopenRequest{nil, {Collection: &CCollection{}}, {LoadInfo: &querypb.SegmentLoadInfo{}}} {
		plan, err := PrepareReadStateLoadPlan(t.Context(), nil, req)
		require.Error(t, err)
		require.Nil(t, plan)
	}
}

func TestPreparedEstimateColumnGroups(t *testing.T) {
	info := &querypb.SegmentLoadInfo{
		StorageVersion: 3, ManifestPath: "manifest", NumOfRows: 10,
		Stats: &datapb.Statistics{LoadResource: &datapb.LoadResourceStatistics{
			ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 7, FieldIds: []int64{100, 101}, MemorySize: 123}},
		}},
	}
	schema := &schemapb.CollectionSchema{}
	dst := &segcorepb.SegmentLoadInfo{}
	setEstimateColumnGroups(dst, schema, info)
	require.Empty(t, dst.GetBinlogPaths())
	require.Len(t, dst.GetEstimateColumnGroups(), 1)
	group := dst.GetEstimateColumnGroups()[0]
	require.EqualValues(t, 7, group.GetFieldID())
	require.Equal(t, []int64{100, 101}, group.GetChildFields())
	require.EqualValues(t, 123, group.GetBinlogs()[0].GetMemorySize())
	require.EqualValues(t, 10, group.GetBinlogs()[0].GetEntriesNum())

	info.BinlogPaths = []*datapb.FieldBinlog{{FieldID: 7}}
	dst = &segcorepb.SegmentLoadInfo{}
	setEstimateColumnGroups(dst, schema, info)
	require.Empty(t, dst.GetEstimateColumnGroups())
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
	const pkIndex = 1024                         // PkIndexTranslator minimum per slot.
	const pkScratch = 10 * 8                     // all_pks during INT64 construction.
	const v1Peak = 80 + pkIndex + 80 + pkScratch // column, slot and both temporary buffers.
	for _, tiered := range []string{"false", "true"} {
		require.NoError(t, params.Save(key, tiered))
		plan, err := PrepareSegmentLoadPlan(context.Background(), segment)
		require.NoError(t, err)
		require.False(t, plan.HasIndexLoads)
		require.EqualValues(t, 80+pkIndex, plan.NativeLoading.InflightBytes)
		require.Zero(t, plan.NativeLoading.DiskBytes)
		require.Zero(t, plan.SharedOverhead)
		if tiered == "false" {
			require.EqualValues(t, v1Peak, plan.NativeLoading.MemoryBytes)
		} else {
			require.EqualValues(t, pkScratch, plan.NativeLoading.MemoryBytes)
		}
		plan.Close()
	}
	t.Run("tiered read state retains default buffers without new binlogs", func(t *testing.T) {
		require.NoError(t, params.Save(key, "true"))
		next := proto.Clone(schema).(*schemapb.CollectionSchema)
		next.Fields = append(next.Fields, &schemapb.FieldSchema{
			FieldID: 101, Name: "new_field", DataType: schemapb.DataType_Int64, Nullable: true,
		})
		target, err := CreateCCollection(&CreateCCollectionRequest{CollectionID: 100, Schema: next})
		require.NoError(t, err)
		defer target.Release()
		plan, err := PrepareReadStateLoadPlan(t.Context(), segment, &ReopenRequest{
			Collection: target, LoadInfo: info, LoadFields: []int64{100, 101}, FieldHints: []int64{100, 101},
		})
		require.NoError(t, err)
		defer plan.Close()
		const cell = 10*8 + 2 // nullable int64 values and validity bitmap
		require.EqualValues(t, cell, plan.NativeLoading.InflightBytes)
		require.EqualValues(t, 2*cell, plan.NativeLoading.MemoryBytes)
		next.Fields[1].TypeParams = []*commonpb.KeyValuePair{{Key: "mmap.enabled", Value: "true"}}
		mapped, err := CreateCCollection(&CreateCCollectionRequest{CollectionID: 100, Schema: next})
		require.NoError(t, err)
		defer mapped.Release()
		mmapPlan, err := PrepareReadStateLoadPlan(t.Context(), segment, &ReopenRequest{
			Collection: mapped, LoadInfo: info, LoadFields: []int64{100, 101}, FieldHints: []int64{100, 101},
		})
		require.NoError(t, err)
		defer mmapPlan.Close()
		require.EqualValues(t, cell, mmapPlan.NativeLoading.InflightBytes)
		require.Greater(t, mmapPlan.NativeLoading.MemoryBytes, uint64(cell))
	})
	t.Run("V2 separates streamed reads from private memory", func(t *testing.T) {
		v2 := proto.Clone(info).(*querypb.SegmentLoadInfo)
		v2.StorageVersion = 2
		v2.BinlogPaths[0].ChildFields = []int64{100}
		v2Segment, err := CreateCSegment(&CreateCSegmentRequest{Collection: collection, SegmentID: 100, SegmentType: SegmentTypeSealed, LoadInfo: v2})
		require.NoError(t, err)
		defer v2Segment.Release()
		for _, tiered := range []string{"false", "true"} {
			require.NoError(t, params.Save(key, tiered))
			plan, err := PrepareSegmentLoadPlan(t.Context(), v2Segment)
			require.NoError(t, err)
			plan.Close()
			require.EqualValues(t, 80+pkIndex, plan.NativeLoading.InflightBytes)
			require.Zero(t, plan.NativeLoading.DiskBytes)
			if tiered == "false" {
				require.EqualValues(t, 80+pkIndex+pkScratch, plan.NativeLoading.MemoryBytes)
				require.Equal(t, loadresource.LoadResource{MemorySize: 80}, plan.SharedOverhead)
				limit, err := loadresource.GetSharedLoadOverheadLimit()
				require.NoError(t, err)
				require.Positive(t, limit.MemorySize)
				require.Zero(t, limit.DiskSize)
			} else {
				require.Zero(t, plan.SharedOverhead)
				require.EqualValues(t, pkScratch, plan.NativeLoading.MemoryBytes)
			}
		}
	})
	t.Run("native preparation excludes companion costs", func(t *testing.T) {
		patch := mockey.Mock(loadresource.EstimateAncillaryLoadingResource).To(func(_ *schemapb.CollectionSchema, _ *querypb.SegmentLoadInfo, _ *uint64, _ float64) loadresource.SegmentResourceUsage {
			t.Fatal("native preparation must not scan companion metadata")
			return loadresource.SegmentResourceUsage{}
		}).Build()
		defer patch.UnPatch()
		require.NoError(t, params.Save(key, "false"))
		plan, err := PrepareSegmentLoadPlan(t.Context(), segment)
		require.NoError(t, err)
		defer plan.Close()
		require.NoError(t, params.Save(key, "true"))
		require.EqualValues(t, v1Peak, plan.NativeLoading.MemoryBytes)
	})
	info.IndexInfos = []*querypb.FieldIndexInfo{{
		FieldID: 100, IndexID: 1, BuildID: 1, NumRows: 10, IndexSize: 80,
		IndexFilePaths: []string{"/must/not/read/index"},
		IndexParams:    []*commonpb.KeyValuePair{{Key: "index_type", Value: "INVERTED"}},
	}}
	indexed, err := PrepareReadStateLoadPlan(context.Background(), segment, &ReopenRequest{
		Collection: collection, LoadInfo: info, LoadFields: []int64{100},
	})
	require.NoError(t, err)
	defer indexed.Close()
	require.True(t, indexed.HasIndexLoads)

	t.Run("JSON stats expansion reaches native plan", func(t *testing.T) {
		require.NoError(t, params.Save(key, "false"))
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
		baseline, err := PrepareReadStateLoadPlan(context.Background(), jsonSegment, &ReopenRequest{
			Collection: jsonCollection, LoadInfo: jsonInfo, LoadFields: []int64{100, 101},
		})
		require.NoError(t, err)
		defer baseline.Close()
		jsonInfo.JsonKeyStatsLogs = map[int64]*datapb.JsonKeyStats{101: {FieldID: 101, Version: 1, BuildID: 1, MemorySize: 1000, LogSize: 100, Files: []string{"/must/not/read/json_stats"}, JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion}}
		factor := params.QueryNodeCfg.JSONKeyStatsExpansionFactor.SwapTempValue("1.5")
		defer params.QueryNodeCfg.JSONKeyStatsExpansionFactor.SwapTempValue(factor)
		plan, err := PrepareReadStateLoadPlan(context.Background(), jsonSegment, &ReopenRequest{
			Collection: jsonCollection, LoadInfo: jsonInfo, LoadFields: []int64{100, 101},
		})
		require.NoError(t, err)
		defer plan.Close()
		require.EqualValues(t, 1500, plan.NativeLoading.MemoryBytes+plan.NativeLoading.DiskBytes-baseline.NativeLoading.MemoryBytes-baseline.NativeLoading.DiskBytes)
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
	oldTiered := params.QueryNodeCfg.TieredEvictionEnabled.SwapTempValue("false")
	defer params.QueryNodeCfg.TieredEvictionEnabled.SwapTempValue(oldTiered)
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
	require.EqualValues(t, 160+1024, plan.NativeLoading.InflightBytes)
	require.EqualValues(t, 320+1024+10*8, plan.NativeLoading.MemoryBytes, "the plan must exclude field 102 even though its binlogs are supplied")
}

func TestPreparedIndexEncryptionConversion(t *testing.T) {
	for _, state := range []indexpb.IndexEncryptionState{indexpb.IndexEncryptionState_INDEX_ENCRYPTION_UNKNOWN, indexpb.IndexEncryptionState_INDEX_ENCRYPTION_PLAIN, indexpb.IndexEncryptionState_INDEX_ENCRYPTION_ENCRYPTED} {
		result := convertFieldIndexInfos([]*querypb.FieldIndexInfo{{FieldID: 100, EncryptionState: state}})
		require.Equal(t, state, result[0].GetEncryptionState())
	}
}

func TestPrepareSegmentCreate_NilAndCloseIdempotent(t *testing.T) {
	// Arrange & Act
	preparedNilReq, err := PrepareSegmentCreate(t.Context(), nil, nil)
	require.NoError(t, err)
	require.Nil(t, preparedNilReq)

	preparedNilInfo, err := PrepareSegmentCreate(t.Context(), &CreateCSegmentRequest{}, nil)
	require.NoError(t, err)
	require.Nil(t, preparedNilInfo)

	// Assert: Close on nil or empty prepared state is a safe no-op.
	var nilPrepared *PreparedSegmentCreate
	nilPrepared.Close()
	(&PreparedSegmentCreate{}).Close()
}

func TestPrepareSegmentCreate_ReusedByCreateCSegmentWithContext(t *testing.T) {
	// Arrange
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Name: "prepared_create", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
	}}
	collection, err := CreateCCollection(&CreateCCollectionRequest{CollectionID: 100, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()

	req := &CreateCSegmentRequest{
		Collection:  collection,
		SegmentID:   101,
		SegmentType: SegmentTypeSealed,
		FieldHints:  []int64{100},
		LoadInfo: &querypb.SegmentLoadInfo{
			SegmentID:    101,
			CollectionID: 100,
			PartitionID:  1,
			NumOfRows:    10,
		},
	}

	// Act: prepare once, verify FieldHints encoded, then forbid re-conversion during create.
	prepared, err := PrepareSegmentCreate(t.Context(), req, schema)
	require.NoError(t, err)
	require.NotNil(t, prepared)
	defer prepared.Close()

	var decoded segcorepb.SegmentLoadInfo
	require.NoError(t, proto.Unmarshal(prepared.loadInfoBlob, &decoded))
	require.Equal(t, []int64{100}, decoded.GetFieldHints())
	req.FieldHints[0] = 101
	require.True(t, prepared.MatchesFieldHints(decoded.GetFieldHints()))
	require.False(t, prepared.MatchesFieldHints(req.FieldHints))
	req.FieldHints = decoded.GetFieldHints()

	convertPatch := mockey.Mock(convertToSegcoreSegmentLoadInfo).To(func(*querypb.SegmentLoadInfo, *schemapb.CollectionSchema, *packed.LoadManifest, packed.ManifestReadOrigin) (*segcorepb.SegmentLoadInfo, error) {
		return nil, errors.New("convert must not run again when Prepared is provided")
	}).Build()
	defer convertPatch.UnPatch()

	closePatch := mockey.Mock((*PreparedSegmentCreate).Close).Return().Build()
	defer closePatch.UnPatch()
	req.Prepared = prepared
	seg, err := CreateCSegmentWithContext(t.Context(), req)

	// Assert
	require.NoError(t, err)
	require.NotNil(t, seg)
	seg.Release()
	require.Zero(t, closePatch.Times(), "the caller owns the supplied Prepared")
}

func TestPrepareSegmentCreate_GrowingV3ManifestLifecycle(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Name: "growing_v3", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
	}}
	makeReq := func() *CreateCSegmentRequest {
		return &CreateCSegmentRequest{
			SegmentID:   201,
			SegmentType: SegmentTypeGrowing,
			LoadInfo: &querypb.SegmentLoadInfo{
				SegmentID:      201,
				CollectionID:   100,
				NumOfRows:      5,
				StorageVersion: storage.StorageV3,
				ManifestPath:   "base/path@1",
			},
		}
	}

	t.Run("open_manifest_error", func(t *testing.T) {
		wantErr := errors.New("open manifest failed")
		openPatch := mockey.Mock(packed.OpenLoadManifest).Return(nil, wantErr).Build()
		defer openPatch.UnPatch()

		prepared, err := PrepareSegmentCreate(t.Context(), makeReq(), schema)
		require.ErrorIs(t, err, wantErr)
		require.Nil(t, prepared)
	})

	t.Run("convert_error_closes_owned_manifest", func(t *testing.T) {
		fakeManifest := &packed.LoadManifest{}
		closeCount := 0
		openPatch := mockey.Mock(packed.OpenLoadManifest).Return(fakeManifest, nil).Build()
		defer openPatch.UnPatch()
		closePatch := mockey.Mock((*packed.LoadManifest).Close).To(func(*packed.LoadManifest) {
			closeCount++
		}).Build()
		defer closePatch.UnPatch()
		wantErr := errors.New("convert failed")
		convertPatch := mockey.Mock(convertToSegcoreSegmentLoadInfo).Return(nil, wantErr).Build()
		defer convertPatch.UnPatch()

		prepared, err := PrepareSegmentCreate(t.Context(), makeReq(), schema)
		require.ErrorIs(t, err, wantErr)
		require.Nil(t, prepared)
		require.Equal(t, 1, closeCount)
	})

	t.Run("marshal_error_closes_owned_manifest", func(t *testing.T) {
		fakeManifest := &packed.LoadManifest{}
		closeCount := 0
		openPatch := mockey.Mock(packed.OpenLoadManifest).Return(fakeManifest, nil).Build()
		defer openPatch.UnPatch()
		closePatch := mockey.Mock((*packed.LoadManifest).Close).To(func(*packed.LoadManifest) {
			closeCount++
		}).Build()
		defer closePatch.UnPatch()
		convertPatch := mockey.Mock(convertToSegcoreSegmentLoadInfo).Return(&segcorepb.SegmentLoadInfo{SegmentID: 201}, nil).Build()
		defer convertPatch.UnPatch()
		sizePatch := mockey.Mock((*packed.LoadManifest).FieldUncompressedSizes).Return(map[int64]uint64{100: 40}, true).Build()
		defer sizePatch.UnPatch()
		wantErr := errors.New("marshal failed")
		marshalPatch := mockey.Mock(proto.Marshal).Return(nil, wantErr).Build()
		defer marshalPatch.UnPatch()

		prepared, err := PrepareSegmentCreate(t.Context(), makeReq(), schema)
		require.ErrorIs(t, err, wantErr)
		require.Nil(t, prepared)
		require.Equal(t, 1, closeCount)
	})

	t.Run("success_and_idempotent_close", func(t *testing.T) {
		fakeManifest := &packed.LoadManifest{}
		closeCount := 0
		openPatch := mockey.Mock(packed.OpenLoadManifest).Return(fakeManifest, nil).Build()
		defer openPatch.UnPatch()
		closePatch := mockey.Mock((*packed.LoadManifest).Close).To(func(*packed.LoadManifest) {
			closeCount++
		}).Build()
		defer closePatch.UnPatch()
		convertPatch := mockey.Mock(convertToSegcoreSegmentLoadInfo).Return(&segcorepb.SegmentLoadInfo{SegmentID: 201}, nil).Build()
		defer convertPatch.UnPatch()
		sizePatch := mockey.Mock((*packed.LoadManifest).FieldUncompressedSizes).Return(map[int64]uint64{100: 40}, true).Build()
		defer sizePatch.UnPatch()

		prepared, err := PrepareSegmentCreate(t.Context(), makeReq(), schema)
		require.NoError(t, err)
		require.NotNil(t, prepared)
		require.True(t, prepared.growingManifest)
		require.True(t, prepared.manifestSizesComplete)
		require.Same(t, fakeManifest, prepared.manifest)
		require.Zero(t, closeCount)

		var decoded segcorepb.SegmentLoadInfo
		require.NoError(t, proto.Unmarshal(prepared.loadInfoBlob, &decoded))
		require.Equal(t, map[int64]uint64{100: 40}, decoded.GetFieldUncompressedSizes())

		prepared.Close()
		prepared.Close()
		require.Equal(t, 1, closeCount)
	})
}
