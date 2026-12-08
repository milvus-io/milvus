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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/pkg/v2/common"
	"github.com/milvus-io/milvus/pkg/v2/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/metric"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

func TestEstimateTantivyValidityBitmapBytesWordAligned(t *testing.T) {
	require.EqualValues(t, 0, estimateTantivyValidityBitmapBytes(-1))
	require.EqualValues(t, 0, estimateTantivyValidityBitmapBytes(0))
	require.EqualValues(t, 8, estimateTantivyValidityBitmapBytes(1))
	require.EqualValues(t, 8, estimateTantivyValidityBitmapBytes(64))
	require.EqualValues(t, 16, estimateTantivyValidityBitmapBytes(65))
	require.EqualValues(t, 24, estimateTantivyValidityBitmapBytes(129))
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
		wantDisk uint64
	}{
		{"no index", "", false, 101, nil, rawBytes},
		{"unbuilt BM25", metric.BM25, false, 101, nil, rawBytes},
		{"indexed BM25", metric.BM25, true, 101, nil, 0},
		{"different group ID", metric.BM25, true, 7, []int64{101}, 0},
		{"mixed group", metric.BM25, true, 101, []int64{101, 100}, rawBytes},
		{"sparse IP", metric.IP, true, 102, nil, rawBytes},
		{"ordinary sparse with BM25 metric", metric.BM25, true, 102, nil, rawBytes},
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
			estimate := func() (uint64, uint64) {
				peak, err := EstimateSegmentLoadingResource(context.Background(), schema, info, SegmentLoadingEstimateOptions{
					MmapVectorField: true, MmapScalarField: true,
				}, nil)
				require.NoError(t, err)
				final, err := EstimateSegmentFinalResource(context.Background(), schema, info, SegmentFinalEstimateOptions{
					MmapVectorField: true, MmapScalarField: true,
				}, nil)
				require.NoError(t, err)
				return peak.DiskBytes, final.DiskBytes
			}
			indexPeak, indexFinal := estimate()
			info.BinlogPaths = []*datapb.FieldBinlog{{
				FieldID:     tc.groupID,
				ChildFields: tc.children,
				Binlogs:     []*datapb.Binlog{{MemorySize: rawBytes, EntriesNum: 10}},
			}}
			peak, final := estimate()
			require.Equal(t, indexPeak+tc.wantDisk, peak)
			require.Equal(t, indexFinal+tc.wantDisk, final)
		})
	}
}

func TestRawDataIndexStillNeedsNullableVectorColumn(t *testing.T) {
	field := &schemapb.FieldSchema{DataType: schemapb.DataType_FloatVector, Nullable: true}
	skip, err := indexSkipsRawField(nil, field, &querypb.FieldIndexInfo{}, true)
	require.NoError(t, err)
	require.False(t, skip)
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
			102: {MemorySize: 100, LogSize: 90},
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
		{name: "disabled uses full evictable resource", expectedMemory: 778, expectedDisk: 310},
		{name: "enabled applies cache ratios", tieredEnabled: true, expectedMemory: 484, expectedDisk: 190},
	} {
		t.Run(test.name, func(t *testing.T) {
			usage, err := EstimateSegmentFinalResource(context.Background(), schema, loadInfo, SegmentFinalEstimateOptions{
				MmapVectorField:                 true,
				MmapScalarField:                 false,
				MmapJSONStats:                   true,
				TieredEvictionEnabled:           test.tieredEnabled,
				TieredEvictableMemoryCacheRatio: 0.5,
				TieredEvictableDiskCacheRatio:   0.25,
				DeltaDataExpansionFactor:        2,
				JSONKeyStatsExpansionFactor:     1.5,
				TextIndexExpansionFactor:        2,
			}, nil)

			require.NoError(t, err)
			require.Equal(t, test.expectedMemory, usage.MemoryBytes)
			require.Equal(t, test.expectedDisk, usage.DiskBytes)
		})
	}
}

func TestEstimateSegmentJSONStatsResourceAccounting(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name:   "json_stats_accounting",
		Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "json", DataType: schemapb.DataType_JSON}},
	}
	loadInfo := &querypb.SegmentLoadInfo{
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
			101: {FieldID: 101, MemorySize: 101, LogSize: 80},
		},
	}

	for _, tiered := range []bool{false, true} {
		for _, mmap := range []bool{false, true} {
			for _, ratio := range []float64{0, 0.3, 1} {
				t.Run(fmt.Sprintf("tiered=%t/mmap=%t/ratio=%g", tiered, mmap, ratio), func(t *testing.T) {
					usage, err := EstimateSegmentFinalResource(context.Background(), schema, loadInfo, SegmentFinalEstimateOptions{
						MmapJSONStats:                   mmap,
						MmapScalarField:                 !mmap,
						JSONKeyStatsExpansionFactor:     1.5,
						TieredEvictionEnabled:           tiered,
						TieredEvictableMemoryCacheRatio: ratio,
						TieredEvictableDiskCacheRatio:   ratio,
					}, nil)
					require.NoError(t, err)

					// Final accounting reserves all JSON stats even when the evictable
					// cache budget is zero; the 2.6 BSON index remains resident.
					wantFinal := SegmentResourceUsage{MemoryBytes: 152}
					if mmap {
						wantFinal = SegmentResourceUsage{DiskBytes: 152}
					}
					require.Equal(t, wantFinal, usage)

					// Keep the existing 2.6 loading reservation, including its rounding
					// and omission of JSON stats when tiered eviction is enabled.
					loading, err := EstimateSegmentLoadingResource(context.Background(), schema, loadInfo, SegmentLoadingEstimateOptions{
						MmapJSONStats:               mmap,
						JSONKeyStatsExpansionFactor: 1.5,
						TieredEvictionEnabled:       tiered,
					}, nil)
					require.NoError(t, err)
					var wantLoading SegmentResourceUsage
					if !tiered {
						if mmap {
							wantLoading.DiskBytes = 151
						} else {
							wantLoading.MemoryBytes = 151
						}
					}
					require.Equal(t, wantLoading, loading)
				})
			}
		}
	}
}

func TestEstimateSegmentLoadingResourceAccountsForTantivyValidityBitmap(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "test_text_loading_estimate",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
		},
	}
	loadInfo := &querypb.SegmentLoadInfo{
		NumOfRows: 65,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			101: {FieldID: 101, MemorySize: 100},
		},
	}

	for _, test := range []struct {
		name           string
		mmap           bool
		tiered         bool
		expectedMemory uint64
		expectedDisk   uint64
	}{
		{name: "non-mmap", expectedMemory: 116},
		{name: "mmap", mmap: true, expectedMemory: 16, expectedDisk: 100},
		{name: "tiered skips loading reservation", tiered: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			usage, err := EstimateSegmentLoadingResource(context.Background(), schema, loadInfo, SegmentLoadingEstimateOptions{
				MmapScalarField:          test.mmap,
				TieredEvictionEnabled:    test.tiered,
				TextIndexExpansionFactor: 1,
			}, nil)

			require.NoError(t, err)
			require.Equal(t, test.expectedMemory, usage.MemoryBytes)
			require.Equal(t, test.expectedDisk, usage.DiskBytes)
		})
	}
}

func TestEstimateSegmentLoadingResourcePreserves26StructAccounting(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.QueryNodeCfg.MmapScalarIndex.Key, "false"))
	t.Cleanup(func() { params.Reset(params.QueryNodeCfg.MmapScalarIndex.Key) })

	schema := &schemapb.CollectionSchema{
		Name: "struct_offsets",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 200,
			Name:    "items",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 201, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			},
		}},
	}
	loadInfo := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    3,
		NumOfRows:    1_000_000,
		IndexInfos: []*querypb.FieldIndexInfo{{
			FieldID:        101,
			IndexSize:      1 << 20,
			NumRows:        1_000_000,
			IndexFilePaths: []string{"metadata-only-index"},
			IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}},
		}},
	}
	indexUsage, err := EstimateIndexLoadResource(context.Background(), schema.Fields[1], loadInfo, loadInfo.IndexInfos[0])
	require.NoError(t, err)

	for _, tiered := range []bool{false, true} {
		for _, fieldBytes := range []int64{0, 16_000_000} {
			t.Run(fmt.Sprintf("fieldBytes=%d/tiered=%t", fieldBytes, tiered), func(t *testing.T) {
				// Index updates have no struct field data in the reservation;
				// full loads include it. Neither adds schema-only offsets in 2.6.
				loadInfo.BinlogPaths = nil
				if fieldBytes > 0 {
					loadInfo.BinlogPaths = []*datapb.FieldBinlog{{
						FieldID: 201,
						Binlogs: []*datapb.Binlog{{MemorySize: fieldBytes}},
					}}
				}
				usage, err := EstimateSegmentLoadingResource(context.Background(), schema, loadInfo, SegmentLoadingEstimateOptions{
					TieredEvictionEnabled: tiered,
				}, nil)
				require.NoError(t, err)

				var expectedMemory, expectedDisk uint64
				if !tiered {
					expectedMemory = indexUsage.MaxMemoryBytes + uint64(fieldBytes)
					expectedDisk = indexUsage.MaxDiskBytes
				}
				require.Equal(t, expectedMemory, usage.MemoryBytes)
				require.Equal(t, expectedDisk, usage.DiskBytes)
			})
		}
	}
}

func TestEstimateSegmentLoadingResourceRejectsUnknownFields(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
	}
	for _, test := range []struct {
		name string
		info *querypb.SegmentLoadInfo
	}{
		{
			name: "index",
			info: &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{
				{FieldID: 999, IndexFilePaths: []string{"index"}},
			}},
		},
		{
			name: "binlog",
			info: &querypb.SegmentLoadInfo{BinlogPaths: []*datapb.FieldBinlog{
				{FieldID: 999, Binlogs: []*datapb.Binlog{{MemorySize: 128}}},
			}},
		},
		{
			name: "packed group",
			info: &querypb.SegmentLoadInfo{BinlogPaths: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{100, 999}, Binlogs: []*datapb.Binlog{{MemorySize: 128}}},
			}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			usage, err := EstimateSegmentLoadingResource(context.Background(), schema, test.info, SegmentLoadingEstimateOptions{}, nil)
			require.Error(t, err)
			require.Zero(t, usage)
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
		runnerCalled := false
		usage, err := EstimateSegmentFinalResource(context.Background(), schema, &querypb.SegmentLoadInfo{
			IndexInfos: []*querypb.FieldIndexInfo{
				{FieldID: 999, IndexFilePaths: []string{"index"}},
			},
			BinlogPaths: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 64}}},
			},
		}, SegmentFinalEstimateOptions{}, func(fn func() error) error {
			runnerCalled = true
			return fn()
		})

		require.NoError(t, err)
		require.False(t, runnerCalled)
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

func TestEstimateSegmentLoadingResourceSkipsCAGRAGPUMemoryWhenAdaptForCPU(t *testing.T) {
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

	usage, err := EstimateSegmentLoadingResource(context.Background(), schema, loadInfo, SegmentLoadingEstimateOptions{}, func(func() error) error {
		return nil
	})

	require.NoError(t, err)
	require.Empty(t, usage.FieldGPUMemoryBytes)
}
