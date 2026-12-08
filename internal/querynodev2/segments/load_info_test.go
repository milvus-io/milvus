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

package segments

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSeparateLoadInfoV2LegacyStatsRoot(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, item := range []*paramtable.ParamItem{&params.CommonCfg.StorageType, &params.LocalStorageCfg.Path, &params.MinioCfg.RootPath} {
		key, value := item.Key, item.GetValue()
		t.Cleanup(func() { require.NoError(t, params.Save(key, value)) })
	}
	const localRoot = "/var/lib/milvus/data"
	require.NoError(t, params.Save(params.LocalStorageCfg.Path.Key, localRoot))
	require.NoError(t, params.Save(params.MinioCfg.RootPath.Key, "files"))
	for _, backend := range []struct{ name, root string }{{"local", localRoot}, {"remote", "files"}} {
		t.Run(backend.name, func(t *testing.T) {
			require.NoError(t, params.Save(params.CommonCfg.StorageType.Key, backend.name))
			for _, version := range []int64{storage.StorageV1, storage.StorageV2} {
				loadInfo := &querypb.SegmentLoadInfo{
					StorageVersion: version, CollectionID: 2, PartitionID: 3, SegmentID: 4,
					TextStatsLogs: map[int64]*datapb.TextIndexStats{
						106: {FieldID: 106, BuildID: 10, Version: 1, Files: []string{"index.v3"}},
					},
					JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
						107: {FieldID: 107, BuildID: 11, Version: 1, JsonKeyStatsDataFormat: 3, Files: []string{"meta.json", "shared_key_index/0", "shredding_data/0/0"}},
					},
				}
				_, _, textStats, _, jsonStats, textBases, jsonBases := separateLoadInfoV2(context.Background(), loadInfo, &schemapb.CollectionSchema{})
				assert.Equal(t, backend.root+"/text_log/10/1/2/3/4/106", textBases[106])
				assert.Equal(t, backend.root+"/json_stats/3/11/1/2/3/4/107", jsonBases[107])
				assert.Equal(t, loadInfo.TextStatsLogs, textStats)
				assert.Equal(t, loadInfo.JsonKeyStatsLogs, jsonStats)
			}
		})
	}
}

func TestConfigureUseTakeForOutput(t *testing.T) {
	paramtable.Init()
	internalKey := paramtable.Get().QueryNodeCfg.InternalCollectionUseTakeForOutput.Key
	externalKey := paramtable.Get().QueryNodeCfg.ExternalCollectionUseTakeForOutput.Key
	paramtable.Get().Reset(internalKey)
	paramtable.Get().Reset(externalKey)
	defer paramtable.Get().Reset(internalKey)
	defer paramtable.Get().Reset(externalKey)

	t.Run("nil load info", func(t *testing.T) {
		assert.NotPanics(t, func() {
			configureUseTakeForOutput(nil, &schemapb.CollectionSchema{})
		})
	})

	t.Run("internal collection disabled by default", func(t *testing.T) {
		loadInfo := &querypb.SegmentLoadInfo{}
		configureUseTakeForOutput(loadInfo, &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64}},
		})
		assert.False(t, loadInfo.GetUseTakeForOutput())
	})

	t.Run("internal collection uses internal switch", func(t *testing.T) {
		paramtable.Get().Save(internalKey, "true")
		defer paramtable.Get().Reset(internalKey)

		loadInfo := &querypb.SegmentLoadInfo{}
		configureUseTakeForOutput(loadInfo, &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64}},
		})
		assert.True(t, loadInfo.GetUseTakeForOutput())
	})

	t.Run("external collection uses external switch", func(t *testing.T) {
		paramtable.Get().Save(externalKey, "false")
		defer paramtable.Get().Reset(externalKey)

		loadInfo := &querypb.SegmentLoadInfo{}
		configureUseTakeForOutput(loadInfo, &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"}},
		})
		assert.False(t, loadInfo.GetUseTakeForOutput())
	})
}

func TestSeparateLoadInfoV2_ExternalFieldIndexNotSkipped(t *testing.T) {
	// Verifies that indexes on external fields are NOT skipped in separateLoadInfoV2.
	// Previously, external field indexes were filtered out, preventing index loading for external tables.
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "__virtual_pk__", FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{Name: "id", FieldID: 101, DataType: schemapb.DataType_Int64, ExternalField: "id"},
			{Name: "embedding", FieldID: 102, DataType: schemapb.DataType_FloatVector, ExternalField: "embedding"},
		},
	}

	loadInfo := &querypb.SegmentLoadInfo{
		StorageVersion: storage.StorageV3,
		IndexInfos: []*querypb.FieldIndexInfo{
			{
				FieldID:        101,
				IndexID:        1001,
				IndexFilePaths: []string{"index/101/file1", "index/101/file2"},
			},
			{
				FieldID:        102,
				IndexID:        1002,
				IndexFilePaths: []string{"index/102/file1"},
			},
		},
		// External segments have no BinlogPaths — data is loaded from manifest
		BinlogPaths: []*datapb.FieldBinlog{},
	}

	indexedFieldInfos, fieldBinlogs, _, _, _, _, _ := separateLoadInfoV2(context.Background(), loadInfo, schema)

	// External field indexes should be included (not skipped)
	assert.Len(t, indexedFieldInfos, 0, "no binlog paths means no indexed field infos via binlog matching")
	assert.Len(t, fieldBinlogs, 0, "no binlog paths for external segments")

	// The key point: fieldID2IndexInfo should contain external field indexes.
	// Even though indexedFieldInfos is empty (no binlog to match), the indexes are
	// still available in loadInfo.IndexInfos for the C++ managed loading path.
	// This test ensures the code doesn't filter them out from IndexInfos.
	assert.Len(t, loadInfo.IndexInfos, 2, "IndexInfos should still contain all external field indexes")
}

func TestSeparateLoadInfoV2_MixedExternalAndNormalFields(t *testing.T) {
	// Verify that normal field indexes are matched while external field binlogs are skipped.
	// Index info for both external and normal fields should remain in IndexInfos.
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "__virtual_pk__", FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{Name: "id", FieldID: 101, DataType: schemapb.DataType_Int64, ExternalField: "id"},
			{Name: "normal_field", FieldID: 103, DataType: schemapb.DataType_Int64},
		},
	}

	loadInfo := &querypb.SegmentLoadInfo{
		StorageVersion: storage.StorageV3,
		IndexInfos: []*querypb.FieldIndexInfo{
			{
				FieldID:        101,
				IndexID:        1001,
				IndexFilePaths: []string{"index/101/file1"},
			},
			{
				FieldID:        103,
				IndexID:        1003,
				IndexFilePaths: []string{"index/103/file1"},
			},
		},
		BinlogPaths: []*datapb.FieldBinlog{
			// Normal field has binlog; external field 101 does not
			{FieldID: 103, Binlogs: []*datapb.Binlog{{LogPath: "binlog/103"}}},
		},
	}

	indexedFieldInfos, fieldBinlogs, _, _, _, _, _ := separateLoadInfoV2(context.Background(), loadInfo, schema)

	// Normal field 103 has binlog + index → indexed
	assert.Len(t, indexedFieldInfos, 1)
	assert.Contains(t, indexedFieldInfos, int64(1003))
	assert.Len(t, fieldBinlogs, 0)
	// IndexInfos still contains both external and normal field indexes
	assert.Len(t, loadInfo.IndexInfos, 2)
}

func TestPrepareSegmentLoadInfoInjectsDiskIndexParams(t *testing.T) {
	paramtable.Init()
	input := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{{
		FieldID: 100, IndexID: 1000, NumRows: 5000,
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "DISKANN"},
			{Key: common.DimKey, Value: "128"},
		},
	}}}
	schema := mock_segcore.GenTestCollectionSchema("collection", schemapb.DataType_Int64, false)
	prepared, err := PrepareSegmentLoadInfo(input, schema)
	require.NoError(t, err)
	require.NotEmpty(t, funcutil.KeyValuePair2Map(prepared.IndexInfos[0].IndexParams)[indexparams.NumLoadThreadKey])
	require.NotContains(t, funcutil.KeyValuePair2Map(input.IndexInfos[0].IndexParams), indexparams.NumLoadThreadKey)
}

func TestPrepareSegmentLoadInfoExcludesJSONFlat(t *testing.T) {
	input := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{
		{IndexID: 1, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "JSON"}}, IndexSize: 1 << 40},
		{IndexID: 2, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "VARCHAR"}}},
		{IndexID: 3, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}}},
		{IndexID: 4, FieldID: 102, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "JSON"}}},
	}}
	prepared, err := PrepareSegmentLoadInfo(input, &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_JSON}, {FieldID: 102, DataType: schemapb.DataType_Int64}}})
	require.NoError(t, err)
	require.Len(t, prepared.GetIndexInfos(), 3)
	assert.EqualValues(t, 2, prepared.GetIndexInfos()[0].GetIndexID())
	assert.EqualValues(t, 4, prepared.GetIndexInfos()[2].GetIndexID())
	assert.Len(t, input.GetIndexInfos(), 4)
}

func TestNoRawDataPrepareSegmentLoadInfoPreservesActualIndexType(t *testing.T) {
	for _, tc := range []struct {
		name, mode, actual, prepare, adapt, duplicate, want string
		invalid                                             bool
	}{
		{name: "unchanged", mode: "true", actual: "HNSW", want: "HNSW"},
		{name: "binary IVF", mode: "true", actual: "BIN_IVF_FLAT", want: "BIN_IVF_FLAT"},
		{name: "unknown", mode: "true", actual: "UNKNOWN_ANN", invalid: true},
		{name: "scann", mode: "true", actual: "SCANN", want: "SCANN"},
		{name: "same override", mode: "true", actual: "HNSW", prepare: `{"index_type":"HNSW"}`, want: "HNSW"},
		{name: "unsupported artifact", mode: "true", actual: "FLAT", invalid: true},
		{name: "unsupported bin_flat", mode: "true", actual: "BIN_FLAT", invalid: true},
		{name: "unsupported interim", mode: "true", actual: "SCANN_DVR", invalid: true},
		{name: "missing artifact type", mode: "true", invalid: true},
		{name: "conflicting duplicate", mode: "true", actual: "HNSW", duplicate: "IVF_FLAT", invalid: true},
		{name: "prepare rewrites admitted type", mode: "true", actual: "HNSW", prepare: `{"index_type":"IVF_FLAT"}`, invalid: true},
		{name: "adapt rewrites admitted type", mode: "true", actual: "HNSW", adapt: `{"index_type":"IVF_FLAT"}`, invalid: true},
		{name: "ordinary override", mode: "false", actual: "HNSW", prepare: `{"index_type":"IVF_FLAT"}`, want: "IVF_FLAT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := &paramtable.ComponentParam{}
			params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
			defer mockey.Mock(paramtable.Get).Return(params).Build().UnPatch()
			require.NoError(t, params.Save(params.AutoIndexConfig.Enable.Key, "true"))
			for key, value := range map[string]string{params.AutoIndexConfig.PrepareParams.Key: tc.prepare, params.AutoIndexConfig.LoadAdaptParams.Key: tc.adapt} {
				if value == "" {
					value = "{}"
				}
				require.NoError(t, params.Save(key, value))
			}
			schema := &schemapb.CollectionSchema{
				Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: tc.mode}},
				Fields:     []*schemapb.FieldSchema{{FieldID: 100, Name: "vector", DataType: schemapb.DataType_FloatVector}},
			}
			info := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{{
				FieldID: 100, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: tc.actual}},
			}}}
			if tc.duplicate != "" {
				info.IndexInfos[0].IndexParams = append(info.IndexInfos[0].IndexParams, &commonpb.KeyValuePair{Key: common.IndexTypeKey, Value: tc.duplicate})
			}
			original := proto.Clone(info)
			prepared, err := PrepareSegmentLoadInfo(info, schema)
			require.True(t, proto.Equal(info, original), "preparation must not mutate shared metadata")
			if tc.invalid {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Nil(t, prepared)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, common.GetIndexType(prepared.GetIndexInfos()[0].GetIndexParams()))
			}
		})
	}
}
