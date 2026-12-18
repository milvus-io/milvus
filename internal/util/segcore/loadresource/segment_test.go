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

package loadresource

import (
	"context"
	"math"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/cgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestResourceEstimateRequestUsesIndexArtifact(t *testing.T) {
	paramtable.Init()
	present, absent := true, false
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "field_100", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "field_101", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "field_102", DataType: schemapb.DataType_Int64},
	}}
	indexType := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}}
	info := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{
		{FieldID: 100, IndexID: 1, HasArtifact: &present, IndexParams: indexType},
		{FieldID: 101, IndexID: 2, HasArtifact: &absent, IndexFilePaths: []string{"ignored"}, IndexParams: indexType},
		{FieldID: 102, IndexID: 3, IndexFilePaths: []string{"legacy"}, IndexParams: indexType},
	}}
	serialized, err := MarshalResourceEstimateRequest(context.Background(), []*schemapb.CollectionSchema{schema}, []*querypb.SegmentLoadInfo{info}, false, false, false)
	require.NoError(t, err)
	var request cgopb.BatchLoadResourceRequest
	require.NoError(t, proto.Unmarshal(serialized, &request))
	indexes := request.GetSegments()[0].GetIndexes()
	require.Len(t, indexes, 2)
	require.EqualValues(t, 100, indexes[0].GetField().GetFieldID())
	require.EqualValues(t, 102, indexes[1].GetField().GetFieldID())
	require.Empty(t, indexes[0].GetIndexFiles())
	require.Empty(t, indexes[1].GetIndexFiles())
	require.Equal(t, []string{"legacy"}, info.IndexInfos[2].GetIndexFilePaths())

	info.IndexInfos[0].IndexParams = append(indexType, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: "true"})
	for _, enabled := range []bool{false, true} {
		e, err := NewSegmentFinalEstimator(schema, SegmentFinalEstimateOptions{TieredEvictionEnabled: enabled})
		require.NoError(t, err)
		data, err := marshalResourceEstimateRequest(t.Context(), e, []*schemapb.CollectionSchema{schema}, []*querypb.SegmentLoadInfo{info}, false, false, false)
		require.NoError(t, err)
		require.NoError(t, proto.Unmarshal(data, &request))
		require.Equal(t, enabled, request.GetSegments()[0].GetIndexes()[0].GetSupportEviction())
	}
}

func TestEstimateTantivyValidityBitmapBytesWordAligned(t *testing.T) {
	require.EqualValues(t, 0, estimateTantivyValidityBitmapBytes(-1))
	require.EqualValues(t, 0, estimateTantivyValidityBitmapBytes(0))
	require.EqualValues(t, 8, estimateTantivyValidityBitmapBytes(1))
	require.EqualValues(t, 8, estimateTantivyValidityBitmapBytes(64))
	require.EqualValues(t, 16, estimateTantivyValidityBitmapBytes(65))
	require.EqualValues(t, 24, estimateTantivyValidityBitmapBytes(129))
}

func TestManifestScalarRawIndexEstimates(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64},
	}}
	for _, manifest := range []string{"", "manifest"} {
		t.Run(manifest, func(t *testing.T) {
			info := &querypb.SegmentLoadInfo{
				SegmentID:      1,
				NumOfRows:      10,
				StorageVersion: 3,
				ManifestPath:   manifest,
				IndexInfos:     []*querypb.FieldIndexInfo{{FieldID: 101, NumRows: 10, IndexSize: 128, IndexFilePaths: []string{"scalar.idx"}, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}}}},
			}
			estimate := func() uint64 {
				final, err := EstimateSegmentFinalResource(context.Background(), schema, info, SegmentFinalEstimateOptions{MmapScalarField: true}, nil)
				require.NoError(t, err)
				return final.DiskBytes
			}
			indexFinal := estimate()
			info.BinlogPaths = []*datapb.FieldBinlog{{FieldID: 101, Binlogs: []*datapb.Binlog{{MemorySize: 4096, EntriesNum: 10}}}}
			final := estimate()
			var raw uint64
			if manifest != "" {
				raw = 4096
			}

			require.Equal(t, indexFinal+raw, final)
		})
	}
}

func TestBM25RawGroupEstimates(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		{FieldID: 102, Name: "ordinary_sparse", DataType: schemapb.DataType_SparseFloatVector},
	}, Functions: []*schemapb.FunctionSchema{
		{Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{101}},
	}}
	const rawBytes = 4096
	for _, tc := range []struct {
		name     string
		metric   string
		hasFile  bool
		groupID  int64
		children []int64
		prefer   bool
		wantDisk uint64
	}{
		{"no index", "", false, 101, nil, false, rawBytes},
		{"unbuilt BM25", metric.BM25, false, 101, nil, false, rawBytes},
		{"indexed BM25", metric.BM25, true, 101, nil, false, 0},
		{"different group ID", metric.BM25, true, 7, []int64{101}, false, 0},
		{"mixed group", metric.BM25, true, 101, []int64{101, 100}, false, rawBytes},
		{"prefer raw", metric.BM25, true, 101, nil, true, rawBytes},
		{"sparse IP", metric.IP, true, 102, nil, false, rawBytes},
		{"ordinary sparse with BM25 metric", metric.BM25, true, 102, nil, false, rawBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &querypb.SegmentLoadInfo{SegmentID: 1, NumOfRows: 10}
			if tc.metric != "" {
				fieldID := tc.groupID
				if len(tc.children) > 0 {
					fieldID = tc.children[0]
				}
				idx := &querypb.FieldIndexInfo{FieldID: fieldID, NumRows: 10, IndexSize: 128, IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "SPARSE_WAND"},
					{Key: common.MetricTypeKey, Value: tc.metric},
				}}
				if tc.hasFile {
					idx.IndexFilePaths = []string{"sparse.idx"}
				}
				info.IndexInfos = []*querypb.FieldIndexInfo{idx}
			}
			estimate := func() uint64 {
				final, err := EstimateSegmentFinalResource(context.Background(), schema, info, SegmentFinalEstimateOptions{
					MmapVectorField: true, MmapScalarField: true, PreferFieldDataWhenIndexHasRawData: tc.prefer,
				}, nil)
				require.NoError(t, err)
				return final.DiskBytes
			}
			indexFinal := estimate()
			info.BinlogPaths = []*datapb.FieldBinlog{{
				FieldID:     tc.groupID,
				ChildFields: tc.children,
				Binlogs:     []*datapb.Binlog{{MemorySize: rawBytes, EntriesNum: 10}},
			}}
			final := estimate()
			require.Equal(t, indexFinal+tc.wantDisk, final)
		})
	}
}

func TestEstimateManifestStructWarmupWithoutEviction(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{{Key: common.WarmupScalarFieldKey, Value: common.WarmupSync}},
		Fields:     []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 101, Name: "items",
			TypeParams: []*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: common.WarmupAsync}},
			Fields: []*schemapb.FieldSchema{
				{FieldID: 102, Name: "items[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
				{
					FieldID: 103, Name: "items[b]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: common.WarmupSync}, {Key: common.MmapEnabledKey, Value: "true"}},
				},
			},
		}},
	}
	info := &querypb.SegmentLoadInfo{
		StorageVersion: storage.StorageV3, ManifestPath: "files/manifest", NumOfRows: 10,
		BinlogPaths: []*datapb.FieldBinlog{{ChildFields: []int64{102, 103}, Binlogs: []*datapb.Binlog{{MemorySize: 1000, LogSize: 1000}}}},
	}
	usage, err := EstimateSegmentFinalResource(t.Context(), schema, info, SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	require.EqualValues(t, 1000, usage.MemoryBytes)
	require.EqualValues(t, 1000, usage.DiskBytes)
	require.Empty(t, schema.GetStructArrayFields()[0].GetFields()[0].GetTypeParams())
}

func TestEstimateIndexEvictionDefaults(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	oldScalar := cfg.TieredEvictableScalarIndex.SwapTempValue("false")
	defer cfg.TieredEvictableScalarIndex.SwapTempValue(oldScalar)
	oldVector := cfg.TieredEvictableVectorIndex.SwapTempValue("true")
	defer cfg.TieredEvictableVectorIndex.SwapTempValue(oldVector)
	scalar := &schemapb.FieldSchema{FieldID: 100, Name: "scalar", DataType: schemapb.DataType_Int64}
	vector := &schemapb.FieldSchema{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{scalar, vector}}
	options := SegmentFinalEstimateOptions{TieredEvictionEnabled: true}
	e, err := NewSegmentFinalEstimator(schema, options)
	require.NoError(t, err)
	cfg.TieredEvictableScalarIndex.SwapTempValue("true")
	cfg.TieredEvictableVectorIndex.SwapTempValue("false")
	index := &querypb.FieldIndexInfo{}
	require.False(t, e.indexEvictionEnabled(scalar, index))
	require.True(t, e.indexEvictionEnabled(vector, index))

	schema = &schemapb.CollectionSchema{Fields: schema.Fields, Properties: []*commonpb.KeyValuePair{
		{Key: common.EvictableScalarIndexKey, Value: "false"},
		{Key: common.EvictableVectorIndexKey, Value: "true"},
	}}
	e, err = NewSegmentFinalEstimator(schema, options)
	require.NoError(t, err)
	require.False(t, e.indexEvictionEnabled(scalar, index))
	require.True(t, e.indexEvictionEnabled(vector, index))
	index.IndexParams = []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "false"}}
	require.False(t, e.indexEvictionEnabled(vector, index))
}

func TestEstimateStatsReuseFieldPolicy(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg.TieredEvictableScalarField
	old := cfg.SwapTempValue("false")
	defer cfg.SwapTempValue(old)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 104, Name: "no_stats", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "text", DataType: schemapb.DataType_VarChar},
		{FieldID: 103, Name: "override", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "true"}}},
	}}
	estimator, err := NewSegmentFinalEstimator(schema, SegmentFinalEstimateOptions{TieredEvictionEnabled: true})
	require.NoError(t, err)
	require.Empty(t, schema.GetProperties())
	cfg.SwapTempValue("true")
	info := &querypb.SegmentLoadInfo{TextStatsLogs: map[int64]*datapb.TextIndexStats{
		102: {MemorySize: 100}, 103: {MemorySize: 200},
	}}
	for range 2 {
		usage, err := estimator.Estimate(t.Context(), info, nil)
		require.NoError(t, err)
		require.EqualValues(t, 100, usage.MemoryBytes)
	}
}

func TestEstimateSegmentResourcesInheritEvictionPolicy(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{
			{Key: common.EvictableScalarFieldKey, Value: "false"},
			{Key: common.EvictableVectorFieldKey, Value: "true"},
		},
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "json", DataType: schemapb.DataType_JSON},
			{FieldID: 102, Name: "text", DataType: schemapb.DataType_VarChar},
			{
				FieldID: 103, Name: "raw", DataType: schemapb.DataType_Int64, IsPrimaryKey: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "true"}},
			},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 104, Name: "items",
			TypeParams: []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "false"}},
			Fields: []*schemapb.FieldSchema{
				{FieldID: 105, Name: "items[vector]", DataType: schemapb.DataType_ArrayOfVector},
			},
		}},
	}
	info := &querypb.SegmentLoadInfo{
		BinlogPaths: []*datapb.FieldBinlog{
			{FieldID: 103, Binlogs: []*datapb.Binlog{{MemorySize: 100}}},
			{FieldID: 105, Binlogs: []*datapb.Binlog{{MemorySize: 200}}},
		},
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{101: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion, MemorySize: 300}},
		TextStatsLogs:    map[int64]*datapb.TextIndexStats{102: {MemorySize: 400}},
	}

	final, err := EstimateSegmentFinalResource(t.Context(), schema, info, SegmentFinalEstimateOptions{
		EnabledJSONKeyStats: true, TieredEvictionEnabled: true, TieredEvictableMemoryCacheRatio: 0.5,
	}, nil)
	require.NoError(t, err)
	require.EqualValues(t, 950, final.MemoryBytes)

	info.Statslogs = []*datapb.FieldBinlog{{FieldID: 103, Binlogs: []*datapb.Binlog{{MemorySize: 64, LogSize: 32}}}}
	peak := uint64(64)
	loading := EstimateAncillaryLoadingResource(schema, info, &peak, 1)
	require.EqualValues(t, 32+64, loading.MemoryBytes, "the Go loader reserves the encoded and decoded PK stats, without cache slots")
	require.Zero(t, loading.DiskBytes)
	require.Empty(t, schema.GetFields()[0].GetTypeParams())
	require.Empty(t, schema.GetStructArrayFields()[0].GetFields()[0].GetTypeParams())
}

func TestEstimateSegmentFinalResourceUsesBinlogStatsAndTieredRatio(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "test_final_estimate",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
			{FieldID: 102, Name: "json", DataType: schemapb.DataType_JSON},
			{FieldID: 103, Name: "bm25", DataType: schemapb.DataType_SparseFloatVector},
		},
	}
	loadInfo := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    3,
		NumOfRows:    10,
		BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID: common.TimeStampField,
				Binlogs: []*datapb.Binlog{
					{MemorySize: 80, LogSize: 50, EntriesNum: 10},
				},
			},
			{
				FieldID: 101,
				Binlogs: []*datapb.Binlog{
					{LogSize: 160},
				},
			},
			{
				FieldID: 102,
				Binlogs: []*datapb.Binlog{
					{MemorySize: 200, LogSize: 120},
				},
			},
		},
		Statslogs: []*datapb.FieldBinlog{
			{Binlogs: []*datapb.Binlog{{MemorySize: 30, LogSize: 20}}},
		},
		Deltalogs: []*datapb.FieldBinlog{
			{Binlogs: []*datapb.Binlog{{MemorySize: 40, LogSize: 40}}},
		},
		Bm25Logs: []*datapb.FieldBinlog{
			{FieldID: 103, Binlogs: []*datapb.Binlog{{MemorySize: 40, LogSize: 20}}},
		},
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
			102: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion, MemorySize: 100, LogSize: 90},
		},
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			102: {MemorySize: 50, LogSize: 40},
		},
	}

	for _, test := range []struct {
		name           string
		tieredEnabled  bool
		expectedMemory uint64
		expectedDisk   uint64
	}{
		{name: "disabled uses full evictable resource", expectedMemory: 578, expectedDisk: 310},
		{name: "enabled applies cache ratios", tieredEnabled: true, expectedMemory: 384, expectedDisk: 78},
	} {
		t.Run(test.name, func(t *testing.T) {
			usage, err := EstimateSegmentFinalResource(context.Background(), schema, loadInfo, SegmentFinalEstimateOptions{
				MmapVectorField:                    true,
				MmapScalarField:                    false,
				EnabledJSONKeyStats:                true,
				MmapJSONStats:                      true,
				TieredEvictionEnabled:              test.tieredEnabled,
				TieredEvictableMemoryCacheRatio:    0.5,
				TieredEvictableDiskCacheRatio:      0.25,
				DeltaDataExpansionFactor:           2,
				JSONKeyStatsExpansionFactor:        1.5,
				TextIndexExpansionFactor:           2,
				PreferFieldDataWhenIndexHasRawData: false,
			}, nil)

			require.NoError(t, err)
			require.Equal(t, test.expectedMemory, usage.MemoryBytes)
			require.Equal(t, test.expectedDisk, usage.DiskBytes)
		})
	}
}

func TestEstimateSegmentFinalResourceAllowsZeroTieredRatio(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "test_zero_tiered_ratio",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		},
	}
	loadInfo := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    3,
		NumOfRows:    10,
		BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 100,
				Binlogs: []*datapb.Binlog{
					{MemorySize: 100, LogSize: 80},
				},
			},
			{
				FieldID: 101,
				Binlogs: []*datapb.Binlog{
					{MemorySize: 200, LogSize: 160},
				},
			},
		},
		Statslogs: []*datapb.FieldBinlog{
			{Binlogs: []*datapb.Binlog{{MemorySize: 30, LogSize: 20}}},
		},
	}

	usage, err := EstimateSegmentFinalResource(context.Background(), schema, loadInfo, SegmentFinalEstimateOptions{
		MmapVectorField:                 true,
		TieredEvictionEnabled:           true,
		TieredEvictableMemoryCacheRatio: 0,
		TieredEvictableDiskCacheRatio:   0,
	}, nil)

	require.NoError(t, err)
	require.EqualValues(t, 30, usage.MemoryBytes)
	require.Zero(t, usage.DiskBytes)
}

func TestEstimateFinalArtifactsWithoutDecodedSize(t *testing.T) {
	require.Equal(t, uint64(math.MaxUint64), artifactBytes(0, math.MaxInt64, 3, false))
	require.Equal(t, uint64(math.MaxUint64), applyTieredRatio(math.MaxUint64, true, 1))
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		{FieldID: 101, Name: "json", DataType: schemapb.DataType_JSON},
	}}
	info := &querypb.SegmentLoadInfo{
		TextStatsLogs:    map[int64]*datapb.TextIndexStats{100: {LogSize: 80}, 102: {MemorySize: 700}},
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{101: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion, LogSize: 100}, 103: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion, LogSize: 900}},
	}
	usage, err := EstimateSegmentFinalResource(t.Context(), schema, info, SegmentFinalEstimateOptions{EnabledJSONKeyStats: true, MmapJSONStats: true, JSONKeyStatsExpansionFactor: 0.5, TextIndexExpansionFactor: 2}, nil)
	require.NoError(t, err)
	require.EqualValues(t, 100, usage.DiskBytes)
	require.EqualValues(t, 160, usage.MemoryBytes)
}

func TestEstimateFinalJSONStatsEligibility(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "json", DataType: schemapb.DataType_JSON}}}
	stats := &datapb.JsonKeyStats{LogSize: 123, JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion}
	info := &querypb.SegmentLoadInfo{JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{101: stats}}
	options := SegmentFinalEstimateOptions{MmapJSONStats: true}
	usage, err := EstimateSegmentFinalResource(t.Context(), schema, info, options, nil)
	require.NoError(t, err)
	require.Zero(t, usage)
	options.EnabledJSONKeyStats = true
	stats.JsonKeyStatsDataFormat++
	usage, err = EstimateSegmentFinalResource(t.Context(), schema, info, options, nil)
	require.NoError(t, err)
	require.Zero(t, usage)
}

func TestEstimateFinalArtifactsDroppedFields(t *testing.T) {
	info := &querypb.SegmentLoadInfo{
		NumOfRows:        10000,
		TextStatsLogs:    map[int64]*datapb.TextIndexStats{100: {LogSize: 123}},
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{101: {MemorySize: 456}},
	}
	usage, err := EstimateSegmentFinalResource(t.Context(), &schemapb.CollectionSchema{}, info, SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	require.Zero(t, usage)
}

func TestEstimateFinalTextMmapOverrides(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "TRUE"}},
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "mapped", DataType: schemapb.DataType_VarChar},
			{FieldID: 101, Name: "heap", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "1"}}},
		},
	}
	info := &querypb.SegmentLoadInfo{TextStatsLogs: map[int64]*datapb.TextIndexStats{
		100: {LogSize: 100}, 101: {LogSize: 80},
	}}
	for _, global := range []bool{false, true} {
		usage, err := EstimateSegmentFinalResource(t.Context(), schema, info, SegmentFinalEstimateOptions{MmapScalarField: global, TextIndexExpansionFactor: 0.5}, nil)
		require.NoError(t, err)
		require.EqualValues(t, 100, usage.DiskBytes)
		require.EqualValues(t, 40, usage.MemoryBytes)
	}
}

func TestEstimateDeltaUnsizedPendingLogs(t *testing.T) {
	pk := &schemapb.FieldSchema{IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk}}
	pending := &datapb.Binlog{EntriesNum: 10_000_000}
	info := &querypb.SegmentLoadInfo{Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{
		{TimestampTo: 19, EntriesNum: 500},
		{TimestampTo: 20, LogSize: 10, EntriesNum: 100},
		pending,
	}}}}
	require.EqualValues(t, 320_003_200, EstimateDeltaResources(schema, info, 3, 20).MemoryBytes)
	pk.DataType = schemapb.DataType_VarChar
	require.EqualValues(t, 480_004_800, EstimateDeltaResources(schema, info, 3, 20).MemoryBytes)
	pending.EntriesNum = math.MaxInt64
	require.Equal(t, uint64(math.MaxUint64), EstimateDeltaResources(schema, info, 3, 20).MemoryBytes)
}

func TestEstimateDeltaMixedSizeFloor(t *testing.T) {
	info := &querypb.SegmentLoadInfo{Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{
		{LogSize: 8_000_000, EntriesNum: 1_000_000},
		{LogSize: 10, MemorySize: 500, EntriesNum: 2},
	}}}}
	usage := EstimateDeltaResources(nil, info, 1, 0)
	require.EqualValues(t, 32_001_000, usage.MemoryBytes)
	require.EqualValues(t, 16_000_500, usage.InflightBytes)
}

func TestEstimateDeltaManifestRowFloor(t *testing.T) {
	pk := &schemapb.FieldSchema{IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk}}
	info := &querypb.SegmentLoadInfo{
		StorageVersion: 3, ManifestPath: "manifest",
		Stats: &datapb.Statistics{DeleteNumRows: 10_000_000},
	}
	require.EqualValues(t, 320_000_000, EstimateDeltaResources(schema, info, 3, 20).MemoryBytes)
	require.EqualValues(t, 160_000_000, EstimateDeltaResources(schema, info, 3, 0).InflightBytes)
	pk.DataType = schemapb.DataType_VarChar
	info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 100}}}}
	info.Stats.DeltaBinlogSize = 50
	require.EqualValues(t, 480_000_000, EstimateDeltaResources(schema, info, 3, 0).MemoryBytes)
	info.Stats.DeltaBinlogSize = 250_000_000
	require.EqualValues(t, 500_000_000, EstimateDeltaResources(schema, info, 3, 0).MemoryBytes)
	info.Stats.DeleteNumRows = math.MaxInt64
	require.Equal(t, uint64(math.MaxUint64), EstimateDeltaResources(schema, info, 3, 0).MemoryBytes)
	info.ManifestPath = ""
	require.EqualValues(t, 4800, EstimateDeltaResources(schema, info, 3, 0).MemoryBytes)
}

func TestEstimateDeltaWatermark(t *testing.T) {
	info := &querypb.SegmentLoadInfo{Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{
		{TimestampTo: 19, MemorySize: 1000},
		{TimestampTo: 20, MemorySize: 10},
		{TimestampTo: 21, LogSize: 5},
		{MemorySize: 7},
	}}}}
	require.EqualValues(t, 49, EstimateDeltaResources(nil, info, 3, 20).MemoryBytes)
	require.EqualValues(t, 2049, EstimateDeltaResources(nil, info, 3, 0).MemoryBytes)
	info.StorageVersion, info.ManifestPath = 3, "manifest"
	info.Stats = &datapb.Statistics{DeltaBinlogSize: 5000}
	require.EqualValues(t, 10000, EstimateDeltaResources(nil, info, 3, 20).MemoryBytes)
}

func TestEstimateFinalMixedManifestDeltas(t *testing.T) {
	info := &querypb.SegmentLoadInfo{
		StorageVersion: 3, ManifestPath: "manifest",
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 10}, {LogSize: 20}}}},
		Stats:     &datapb.Statistics{DeltaBinlogSize: 10},
	}
	for _, tc := range []struct{ aggregate, want, peak int64 }{{10, 70, 80}, {100, 100, 200}} {
		info.Stats.DeltaBinlogSize = tc.aggregate
		usage, err := EstimateSegmentFinalResource(t.Context(), &schemapb.CollectionSchema{}, info, SegmentFinalEstimateOptions{DeltaDataExpansionFactor: 3}, nil)
		require.NoError(t, err)
		require.EqualValues(t, tc.want, usage.MemoryBytes)
		loading := EstimateDeltaResources(&schemapb.CollectionSchema{}, info, 3, 0)
		require.EqualValues(t, tc.peak, loading.MemoryBytes)
		require.EqualValues(t, tc.want, loading.InflightBytes)
	}
}

func TestEstimateSegmentFinalResourceOnlyExpandsLegacyDelta(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "test_delta_estimate"}

	for _, test := range []struct {
		name           string
		memorySize     int64
		logSize        int64
		expectedMemory uint64
	}{
		{
			name:           "storage v3 summary has no disk size",
			memorySize:     100,
			expectedMemory: 100,
		},
		{
			name:           "legacy compressed size uses expansion",
			memorySize:     100,
			logSize:        100,
			expectedMemory: 300,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			usage, err := EstimateSegmentFinalResource(context.Background(), schema, &querypb.SegmentLoadInfo{
				Deltalogs: []*datapb.FieldBinlog{{
					Binlogs: []*datapb.Binlog{{MemorySize: test.memorySize, LogSize: test.logSize}},
				}},
			}, SegmentFinalEstimateOptions{DeltaDataExpansionFactor: 3}, nil)

			require.NoError(t, err)
			require.Equal(t, test.expectedMemory, usage.MemoryBytes)
			require.Zero(t, usage.DiskBytes)
		})
	}
}

func TestEstimateSegmentFinalResourceSkipsDroppedFields(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "test_dropped_fields",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}

	t.Run("index", func(t *testing.T) {
		calls := 0
		usage, err := EstimateSegmentFinalResource(context.Background(), schema, &querypb.SegmentLoadInfo{
			IndexInfos: []*querypb.FieldIndexInfo{
				{FieldID: 999, IndexFilePaths: []string{"index"}},
			},
			BinlogPaths: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 64}}},
			},
		}, SegmentFinalEstimateOptions{}, func(fn func() error) error {
			calls++
			return fn()
		})

		require.NoError(t, err)
		require.Equal(t, 1, calls)
		require.EqualValues(t, 64, usage.MemoryBytes)
		require.Zero(t, usage.DiskBytes)
	})

	t.Run("binlog group with only dropped fields", func(t *testing.T) {
		usage, err := EstimateSegmentFinalResource(context.Background(), schema, &querypb.SegmentLoadInfo{
			BinlogPaths: []*datapb.FieldBinlog{
				{
					FieldID:     200,
					ChildFields: []int64{999},
					Binlogs:     []*datapb.Binlog{{MemorySize: 128}},
				},
				{
					FieldID: 998,
					Binlogs: []*datapb.Binlog{{MemorySize: 128}},
				},
			},
		}, SegmentFinalEstimateOptions{}, nil)

		require.NoError(t, err)
		require.Zero(t, usage.MemoryBytes)
		require.Zero(t, usage.DiskBytes)
	})

	t.Run("binlog group with live and dropped fields", func(t *testing.T) {
		usage, err := EstimateSegmentFinalResource(context.Background(), schema, &querypb.SegmentLoadInfo{
			BinlogPaths: []*datapb.FieldBinlog{
				{
					FieldID:     200,
					ChildFields: []int64{999, 100},
					Binlogs:     []*datapb.Binlog{{MemorySize: 128}},
				},
			},
		}, SegmentFinalEstimateOptions{MmapVectorField: true}, nil)

		require.NoError(t, err)
		require.EqualValues(t, 128, usage.MemoryBytes)
		require.Zero(t, usage.DiskBytes)
	})
}

func TestIndexEstimatePreservesCAGRAAdaptForCPU(t *testing.T) {
	paramtable.Init()

	schema := &schemapb.CollectionSchema{
		Name: "test_gpu_adapt_for_cpu",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		},
	}
	loadInfo := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    3,
		NumOfRows:    10,
		IndexInfos: []*querypb.FieldIndexInfo{
			{
				FieldID:        101,
				IndexID:        10,
				BuildID:        11,
				IndexFilePaths: []string{"index"},
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "GPU_CAGRA"},
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: "adapt_for_cpu", Value: "true"},
				},
			},
		},
	}

	info, err := buildCLoadIndexInfo(schema.Fields[1], loadInfo.IndexInfos[0])
	require.NoError(t, err)
	require.Equal(t, metric.L2, info.GetIndexParams()[common.MetricTypeKey])
	require.Equal(t, "true", info.GetIndexParams()["adapt_for_cpu"])
}

func TestAncillaryExcludesExternalSample(t *testing.T) {
	paramtable.Init()

	schema := &schemapb.CollectionSchema{
		Name:           "test_milvus_table_real_pk",
		ExternalSource: "s3://bucket/source",
		ExternalSpec:   `{"format":"milvus-table"}`,
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:       100,
				Name:          "pk",
				DataType:      schemapb.DataType_Int64,
				IsPrimaryKey:  true,
				ExternalField: "pk",
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.WarmupKey, Value: common.WarmupDisable},
				},
			},
			{
				FieldID:       101,
				Name:          "vec",
				DataType:      schemapb.DataType_FloatVector,
				ExternalField: "vec",
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "4"},
					{Key: common.WarmupKey, Value: common.WarmupDisable},
				},
			},
		},
	}
	loadInfo := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    3,
		NumOfRows:    10,
		BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID:     0,
				ChildFields: []int64{100, 101},
				Binlogs: []*datapb.Binlog{
					{MemorySize: 1000, LogSize: 1000, EntriesNum: 10},
				},
			},
		},
	}

	usage := EstimateAncillaryLoadingResource(schema, loadInfo, new(uint64), 2)
	require.Zero(t, usage.MemoryBytes)
	require.Zero(t, usage.DiskBytes)
	require.EqualValues(t, 100, EstimateBytesPerRow(schema, loadInfo))
	require.Zero(t, loadInfo.GetEstimatedBytesPerRow())
}

func TestEstimateCoreResourcesUsesOneCoreCall(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name:   "batch_resource",
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
	}
	infos := []*querypb.SegmentLoadInfo{
		{SegmentID: 1, BinlogPaths: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 80, LogSize: 80, EntriesNum: 10}}}}, Statslogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 30}}}}},
		{SegmentID: 2, BinlogPaths: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 160, LogSize: 160, EntriesNum: 20}}}}, Statslogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 40}}}}},
	}
	calls := 0
	core, err := estimateCoreResources(context.Background(), nil, []*schemapb.CollectionSchema{schema, schema}, infos, false, false, false, func(fn func() error) error { calls++; return fn() })
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	segments := core.GetSegments()
	require.Len(t, segments, 2)
	require.EqualValues(t, 80, segments[0].GetFinalMemoryBytes())
	require.EqualValues(t, 160, segments[1].GetFinalMemoryBytes())
}

func TestEstimateCoreResourcesValidatesInput(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "empty"}
	for _, test := range []struct {
		name    string
		schemas []*schemapb.CollectionSchema
		infos   []*querypb.SegmentLoadInfo
	}{
		{name: "count mismatch", schemas: []*schemapb.CollectionSchema{schema}},
		{name: "nil schema", schemas: []*schemapb.CollectionSchema{nil}, infos: []*querypb.SegmentLoadInfo{{}}},
		{name: "nil segment", schemas: []*schemapb.CollectionSchema{schema}, infos: []*querypb.SegmentLoadInfo{nil}},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := estimateCoreResources(context.Background(), nil, test.schemas, test.infos, false, false, false, func(fn func() error) error { t.Fatal("invalid metadata must not reach segcore"); return nil })
			require.Error(t, err)
		})
	}
	core, err := estimateCoreResources(context.Background(), nil, nil, nil, false, false, false, func(fn func() error) error { t.Fatal("empty batch must not reach segcore"); return nil })
	require.NoError(t, err)
	require.Empty(t, core.GetSegments())
}

func TestEstimateCoreResourcesPropagatesRunnerFailure(t *testing.T) {
	_, err := estimateCoreResources(context.Background(), nil, []*schemapb.CollectionSchema{{Name: "runner_failure"}}, []*querypb.SegmentLoadInfo{{}}, false, false, false, func(fn func() error) error { return context.Canceled })
	require.ErrorIs(t, err, context.Canceled)
}

func TestEstimateBytesPerRowWithoutSample(t *testing.T) {
	external := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, ExternalField: "value", DataType: schemapb.DataType_Int64}}}
	info := &querypb.SegmentLoadInfo{NumOfRows: 10, EstimatedBytesPerRow: 73}
	require.EqualValues(t, 73, EstimateBytesPerRow(external, info))
	info.BinlogPaths = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 1000}}}}
	require.EqualValues(t, 73, EstimateBytesPerRow(&schemapb.CollectionSchema{}, info))
	info.NumOfRows = 0
	require.EqualValues(t, 73, EstimateBytesPerRow(external, info))
	info.NumOfRows = 10
	require.EqualValues(t, 100, EstimateBytesPerRow(external, info))
	require.EqualValues(t, 73, info.GetEstimatedBytesPerRow())
}

// Go policy must consume the native peak once, while preserving stats/delete
// costs even when tiered storage reserves evictable resources independently.
func TestPreparedLoadingResourceProfile(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	key := params.QueryNodeCfg.TieredEvictionEnabled.Key
	old := params.QueryNodeCfg.TieredEvictionEnabled.GetValue()
	defer params.Save(key, old)
	schema := &schemapb.CollectionSchema{}
	info := &querypb.SegmentLoadInfo{
		Statslogs:     []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 30}}}},
		Deltalogs:     []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 20, LogSize: 10}}}},
		TextStatsLogs: map[int64]*datapb.TextIndexStats{101: {MemorySize: 3000}},
	}
	added := LoadResource{MemorySize: 1000, DiskSize: 2000}
	overhead := LoadResource{MemorySize: 100, DiskSize: 200}
	for _, tiered := range []bool{false, true} {
		require.NoError(t, params.Save(key, strconv.FormatBool(tiered)))
		options := DefaultSegmentLoadingEstimateOptions()
		native := PreparedNativeLoadingResource(added, overhead, 8, 0, LoadResource{MemorySize: 40, DiskSize: 60}, 3, options)
		ancillary := EstimateAncillaryLoadingResource(schema, info, new(uint64), 2)
		expected := uint64(8 + 30 + 2*20)
		if !tiered {
			expected += 1100
			require.EqualValues(t, 2200, native.DiskBytes)
		} else {
			expected += 40
			require.EqualValues(t, 60, native.DiskBytes)
		}
		require.Equal(t, expected, native.MemoryBytes+ancillary.MemoryBytes)
		require.Equal(t, 3, native.MmapFieldCount)
	}
}

func TestPreparedResourcesSplitNativeAndAncillary(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	key := params.QueryNodeCfg.TieredEvictionEnabled.Key
	old := params.QueryNodeCfg.TieredEvictionEnabled.GetValue()
	defer params.Save(key, old)
	schema := &schemapb.CollectionSchema{}
	info := &querypb.SegmentLoadInfo{
		BinlogPaths: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 100000, LogSize: 200000}}}},
		Statslogs:   []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 30}}}},
		Deltalogs:   []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 20}}}},
	}
	added := LoadResource{MemorySize: 110, DiskSize: 220}
	for _, tiered := range []bool{false, true} {
		require.NoError(t, params.Save(key, strconv.FormatBool(tiered)))
		native := PreparedNativeLoadingResource(added, LoadResource{}, 8, 40, LoadResource{}, 3, DefaultSegmentLoadingEstimateOptions())
		ancillary := EstimateAncillaryLoadingResource(schema, info, new(uint64), 2)
		require.EqualValues(t, 70, ancillary.MemoryBytes)
		require.Zero(t, ancillary.DiskBytes)
		require.Equal(t, 3, native.MmapFieldCount)
		if tiered {
			require.EqualValues(t, 8, native.MemoryBytes)
		} else {
			require.EqualValues(t, 220, native.DiskBytes)
		}
	}
}

func TestResourceEstimateValidatesSchemaLookup(t *testing.T) {
	lookupError := errors.New("schema lookup requested")
	lookup := mockey.Mock(typeutil.CreateSchemaHelper).Return(nil, lookupError).Build()
	defer lookup.UnPatch()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64}}}
	info := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{{FieldID: 100, IndexFilePaths: []string{"already-captured"}}}}
	_, err := MarshalResourceEstimateRequest(context.Background(), []*schemapb.CollectionSchema{schema}, []*querypb.SegmentLoadInfo{info}, false, false, false)
	require.ErrorIs(t, err, lookupError, "stateless requests must still validate schema lookups")
	require.Equal(t, 1, lookup.Times())
}

func TestLoadingExtrasSaturate(t *testing.T) {
	schema := &schemapb.CollectionSchema{}
	info := &querypb.SegmentLoadInfo{Statslogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: math.MaxInt64}, {MemorySize: math.MaxInt64}, {MemorySize: 8}}}}}
	usage := EstimateAncillaryLoadingResource(schema, info, new(uint64), 2)
	require.Equal(t, uint64(math.MaxUint64), usage.MemoryBytes)
	require.Equal(t, uint64(math.MaxUint64), scaleLoadBytes(float64(math.MaxUint64), 2))
	require.Equal(t, uint64(12), scaleLoadBytes(8, 1.5))
	native := PreparedNativeLoadingResource(
		LoadResource{MemorySize: math.MaxUint64 - 1, DiskSize: math.MaxUint64},
		LoadResource{MemorySize: 2, DiskSize: 1}, 8, 0, LoadResource{}, 0, SegmentLoadingEstimateOptions{})
	require.Equal(t, uint64(math.MaxUint64), native.MemoryBytes)
	require.Equal(t, uint64(math.MaxUint64), native.DiskBytes)
}

func TestAncillaryResourcesExcludeNativeStats(t *testing.T) {
	info := &querypb.SegmentLoadInfo{JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{101: {MemorySize: 1000}}, TextStatsLogs: map[int64]*datapb.TextIndexStats{102: {MemorySize: 1000}}, NumOfRows: 10}
	require.Zero(t, EstimateAncillaryLoadingResource(&schemapb.CollectionSchema{}, info, new(uint64), 2))
}

func TestPreparedInterimUsesCapturedNativeDecision(t *testing.T) {
	options := SegmentLoadingEstimateOptions{TempSegmentIndexFactor: 2}
	usage := PreparedNativeLoadingResource(LoadResource{}, LoadResource{}, 0, 40, LoadResource{}, 0, options)
	require.EqualValues(t, 80, usage.MemoryBytes)
}

func TestAncillaryPKStatsFallback(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, IsPrimaryKey: true}}}
	info := &querypb.SegmentLoadInfo{Statslogs: []*datapb.FieldBinlog{
		{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 7}}},
		{FieldID: 101, Binlogs: []*datapb.Binlog{{MemorySize: 3}}},
	}}
	require.EqualValues(t, 3, EstimateAncillaryLoadingResource(schema, info, nil, 2).MemoryBytes)
	require.EqualValues(t, 17, EstimateAncillaryLoadingResource(schema, info, new(uint64), 2).MemoryBytes)
	info.Statslogs[0].Binlogs = append(info.Statslogs[0].Binlogs,
		&datapb.Binlog{LogSize: 11}, &datapb.Binlog{LogSize: 5, MemorySize: 9})
	peak := uint64(32)
	require.EqualValues(t, 53, EstimateAncillaryLoadingResource(schema, info, &peak, 2).MemoryBytes)
	peak = 80
	require.EqualValues(t, 83, EstimateAncillaryLoadingResource(schema, info, &peak, 2).MemoryBytes)
	require.EqualValues(t, 3, EstimateAncillaryLoadingResource(schema, info, nil, 2).MemoryBytes)
	info.Statslogs[0].Binlogs = []*datapb.Binlog{{MemorySize: 64, LogSize: 8}, {LogSize: 16}}
	peak = 128
	mixed := EstimateAncillaryLoadingResource(schema, info, &peak, 2)
	require.EqualValues(t, 131, mixed.MemoryBytes)
	require.EqualValues(t, 80, mixed.InflightBytes)
}

func TestTryReserveRejectsUnrepresentableSize(t *testing.T) {
	for _, usage := range []LoadResource{{MemorySize: math.MaxInt64 + 1}, {DiskSize: math.MaxInt64 + 1}} {
		reserved, err := TryReserve(t.Context(), usage)
		require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
		require.False(t, reserved)
	}
}

func TestSkipRawDataBinlogsAndStorageV3Rule(t *testing.T) {
	paramtable.Init()

	schema := &schemapb.CollectionSchema{
		Name: "multi_raw_and_v3_test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "val", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}}},
			{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
			{FieldID: 103, Name: "val2", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}}},
		},
	}

	// Multi-field binlog group: skipped iff every child field can skip raw data,
	// and never skipped when PreferFieldDataWhenIndexHasRawData is true.
	mkGroup := func(groupMem int64, bothIndexed bool) *querypb.SegmentLoadInfo {
		infos := []*querypb.FieldIndexInfo{
			{
				FieldID:        101,
				IndexID:        1,
				BuildID:        11,
				IndexSize:      50,
				IndexFilePaths: []string{"val_trie"},
				IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "TRIE"}},
			},
		}
		if bothIndexed {
			infos = append(infos, &querypb.FieldIndexInfo{
				FieldID:        103,
				IndexID:        4,
				BuildID:        14,
				IndexSize:      50,
				IndexFilePaths: []string{"val2_trie"},
				IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "TRIE"}},
			})
		}
		return &querypb.SegmentLoadInfo{
			CollectionID: 1,
			PartitionID:  2,
			SegmentID:    3,
			NumOfRows:    10,
			BinlogPaths: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{101, 103}, Binlogs: []*datapb.Binlog{{MemorySize: groupMem, LogSize: groupMem, EntriesNum: 10}}},
			},
			IndexInfos: infos,
		}
	}
	partialZero, err := EstimateSegmentFinalResource(context.Background(), schema, mkGroup(0, false), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	partialWithGroup, err := EstimateSegmentFinalResource(context.Background(), schema, mkGroup(500, false), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	require.EqualValues(t, 500, partialWithGroup.MemoryBytes-partialZero.MemoryBytes, "partially covered group must keep raw column")

	fullZero, err := EstimateSegmentFinalResource(context.Background(), schema, mkGroup(0, true), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	fullWithGroup, err := EstimateSegmentFinalResource(context.Background(), schema, mkGroup(500, true), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	require.Equal(t, fullZero.MemoryBytes, fullWithGroup.MemoryBytes, "fully covered group skips raw column")

	preferWithGroup, err := EstimateSegmentFinalResource(context.Background(), schema, mkGroup(500, true), SegmentFinalEstimateOptions{PreferFieldDataWhenIndexHasRawData: true}, nil)
	require.NoError(t, err)
	require.EqualValues(t, 500, preferWithGroup.MemoryBytes-fullZero.MemoryBytes, "PreferFieldDataWhenIndexHasRawData keeps raw column")

	// Non-StorageV3: 1 scalar index with raw data skips column 101; >=2 scalar indexes keep column 101.
	mkNonV3 := func(valMem int64, twoIndexes bool) *querypb.SegmentLoadInfo {
		infos := []*querypb.FieldIndexInfo{
			{
				FieldID:        101,
				IndexID:        1,
				BuildID:        11,
				IndexSize:      50,
				IndexFilePaths: []string{"val_trie"},
				IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "TRIE"}},
			},
		}
		if twoIndexes {
			infos = append(infos, &querypb.FieldIndexInfo{
				FieldID:        101,
				IndexID:        2,
				BuildID:        12,
				IndexSize:      50,
				IndexFilePaths: []string{"val_sort"},
				IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}},
			})
		}
		return &querypb.SegmentLoadInfo{
			CollectionID: 1,
			PartitionID:  2,
			SegmentID:    3,
			NumOfRows:    10,
			BinlogPaths: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 80, LogSize: 80, EntriesNum: 10}}},
				{FieldID: 101, Binlogs: []*datapb.Binlog{{MemorySize: valMem, LogSize: valMem, EntriesNum: 10}}},
			},
			IndexInfos: infos,
		}
	}

	singleZero, err := EstimateSegmentFinalResource(context.Background(), schema, mkNonV3(0, false), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	singleWithCol, err := EstimateSegmentFinalResource(context.Background(), schema, mkNonV3(600, false), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	require.Equal(t, singleZero.MemoryBytes, singleWithCol.MemoryBytes, "single scalar index with raw data skips non-StorageV3 column")

	multiZero, err := EstimateSegmentFinalResource(context.Background(), schema, mkNonV3(0, true), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	multiWithCol, err := EstimateSegmentFinalResource(context.Background(), schema, mkNonV3(600, true), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	// Raw column (600) is kept when >=2 indexes exist on field 101.
	require.EqualValues(t, 600, multiWithCol.MemoryBytes-multiZero.MemoryBytes)

	// StorageV3: scalar column group is NEVER skipped even with a single index with raw data,
	// whereas vector column group IS skipped when its vector index carries raw data (FLAT).
	mkV3 := func(valMem, vecMem int64) *querypb.SegmentLoadInfo {
		return &querypb.SegmentLoadInfo{
			CollectionID:   1,
			PartitionID:    2,
			SegmentID:      3,
			NumOfRows:      10,
			StorageVersion: storage.StorageV3,
			ManifestPath:   "manifest",
			BinlogPaths: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{100}, Binlogs: []*datapb.Binlog{{MemorySize: 80, LogSize: 80, EntriesNum: 10}}},
				{FieldID: 1, ChildFields: []int64{101}, Binlogs: []*datapb.Binlog{{MemorySize: valMem, LogSize: valMem, EntriesNum: 10}}},
				{FieldID: 2, ChildFields: []int64{102}, Binlogs: []*datapb.Binlog{{MemorySize: vecMem, LogSize: vecMem, EntriesNum: 10}}},
			},
			IndexInfos: []*querypb.FieldIndexInfo{
				{
					FieldID:        101,
					IndexID:        1,
					BuildID:        11,
					IndexSize:      50,
					IndexFilePaths: []string{"val_trie"},
					IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "TRIE"}},
				},
				{
					FieldID:             102,
					IndexID:             3,
					BuildID:             13,
					IndexSize:           160,
					CurrentIndexVersion: 1,
					IndexFilePaths:      []string{"vec_flat"},
					IndexParams: []*commonpb.KeyValuePair{
						{Key: common.IndexTypeKey, Value: "FLAT"},
						{Key: common.MetricTypeKey, Value: metric.L2},
					},
				},
			},
		}
	}

	v3Base, err := EstimateSegmentFinalResource(context.Background(), schema, mkV3(0, 0), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	v3WithVecOnly, err := EstimateSegmentFinalResource(context.Background(), schema, mkV3(0, 800), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	require.Equal(t, v3Base.MemoryBytes, v3WithVecOnly.MemoryBytes, "StorageV3 skips vector column group when vector index has raw data")

	v3WithScalar, err := EstimateSegmentFinalResource(context.Background(), schema, mkV3(600, 800), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	require.EqualValues(t, 600, v3WithScalar.MemoryBytes-v3WithVecOnly.MemoryBytes, "StorageV3 never skips scalar column group")
}

func TestPrimaryKeyColumnNeverSkippedEvenWhenAllIndexesHaveRawData(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{
		Name: "pk_raw_test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_VarChar, IsPrimaryKey: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}}},
			{FieldID: 101, Name: "val", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}}},
		},
	}
	mkLoadInfo := func(pkMem, valMem int64) *querypb.SegmentLoadInfo {
		return &querypb.SegmentLoadInfo{
			CollectionID: 1,
			PartitionID:  2,
			SegmentID:    3,
			NumOfRows:    10,
			BinlogPaths: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: pkMem, LogSize: pkMem, EntriesNum: 10}}},
				{FieldID: 101, Binlogs: []*datapb.Binlog{{MemorySize: valMem, LogSize: valMem, EntriesNum: 10}}},
			},
			IndexInfos: []*querypb.FieldIndexInfo{
				{
					FieldID:        100,
					IndexID:        1,
					BuildID:        11,
					IndexSize:      50,
					IndexFilePaths: []string{"pk_trie"},
					IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "TRIE"}},
				},
				{
					FieldID:        101,
					IndexID:        2,
					BuildID:        12,
					IndexSize:      50,
					IndexFilePaths: []string{"val_trie"},
					IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "TRIE"}},
				},
			},
		}
	}

	baseFinal, err := EstimateSegmentFinalResource(context.Background(), schema, mkLoadInfo(0, 600), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	withPKFinal, err := EstimateSegmentFinalResource(context.Background(), schema, mkLoadInfo(400, 600), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	// Non-PK val (600) is skipped because TRIE provides raw data; changing valMem to 0 leaves usage unchanged.
	zeroValFinal, err := EstimateSegmentFinalResource(context.Background(), schema, mkLoadInfo(400, 0), SegmentFinalEstimateOptions{}, nil)
	require.NoError(t, err)
	require.Equal(t, zeroValFinal.MemoryBytes, withPKFinal.MemoryBytes)
	// PK (400) is NEVER skipped.
	require.EqualValues(t, 400, withPKFinal.MemoryBytes-baseFinal.MemoryBytes)
}
