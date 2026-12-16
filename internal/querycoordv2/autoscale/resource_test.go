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

package autoscale

import (
	"context"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestNoRawDataLoadConfigEstimatesRequiredIndexOutsidePreload(t *testing.T) {
	schema := testSchema()
	schema.Properties = []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}}
	segments := []*datapb.SegmentInfo{{ID: 1, NumOfRows: 1000, Binlogs: testRawBinlogs()}}
	indexes := map[int64][]*querypb.FieldIndexInfo{1: {testVectorIndex("HNSW", 10000)}}
	for _, tc := range []struct {
		tiered bool
		ratio  float64
		want   int64
	}{
		{false, 1, 18000}, {true, 0.5, 9000},
	} {
		usage, err := EstimateSegmentsLoadResourceForLoadConfig(t.Context(), schema, segments, indexes, []int64{1}, EstimateOptions{TieredEvictionEnabled: tc.tiered, TieredMemoryCacheRatio: tc.ratio, TieredDiskCacheRatio: tc.ratio})
		require.NoError(t, err)
		require.Equal(t, tc.want, usage.MemoryBytes)
		require.Zero(t, usage.DiskBytes)
	}
	schema.Properties = nil
	usage, err := EstimateSegmentsLoadResourceForLoadConfig(t.Context(), schema, segments, indexes, []int64{1}, EstimateOptions{})
	require.NoError(t, err)
	require.EqualValues(t, 8000, usage.MemoryBytes)
}

func TestNoRawDataPartialLoadIncludesTTLAndTextIndexes(t *testing.T) {
	schema := testSchema()
	schema.Fields[0].FieldID = 103
	schema.Fields[0].Name = common.VirtualPKFieldName
	schema.Fields[1].ExternalField = "embedding"
	schema.Properties = []*commonpb.KeyValuePair{
		{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
		{Key: common.CollectionTTLFieldKey, Value: "expires"},
	}
	schema.Fields = append(schema.Fields,
		&schemapb.FieldSchema{FieldID: 101, Name: "expires", ExternalField: "expires_at", DataType: schemapb.DataType_Timestamptz},
		&schemapb.FieldSchema{
			FieldID: 102, Name: "caption", ExternalField: "body", DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.EnableMatchKey, Value: "true"}, {Key: common.EnableAnalyzerKey, Value: "true"}},
		},
	)
	segments := []*datapb.SegmentInfo{{
		ID: 1, NumOfRows: 1000,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{102: {Files: []string{"caption.idx"}, MemorySize: 2048}},
	}}
	ann := testVectorIndex("HNSW", 10000)
	ann.IndexParams = append(ann.IndexParams, &commonpb.KeyValuePair{Key: common.MmapEnabledKey, Value: "false"})
	indexes := map[int64][]*querypb.FieldIndexInfo{1: {
		ann,
		{
			FieldID: 101, IndexFilePaths: []string{"expires.idx"}, IndexSize: 8192, NumRows: 1000, CurrentScalarIndexVersion: 3,
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}, {Key: common.MmapEnabledKey, Value: "false"}},
		},
	}}
	options := EstimateOptions{MmapScalarField: true}
	full, err := EstimateSegmentsLoadResourceForLoadConfig(t.Context(), schema, segments, indexes, nil, options)
	require.NoError(t, err)
	require.GreaterOrEqual(t, full.MemoryBytes, ann.IndexSize+indexes[1][1].IndexSize)
	require.EqualValues(t, 2048, full.DiskBytes)
	loadFields := []int64{103, 100}
	partial, err := EstimateSegmentsLoadResourceForLoadConfig(t.Context(), schema, segments, indexes, loadFields, options)
	require.NoError(t, err)
	require.Equal(t, full, partial)

	schema.Properties[1].Value = "missing"
	_, err = EstimateSegmentsLoadResourceForLoadConfig(t.Context(), schema, segments, indexes, loadFields, options)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestEstimateSegmentsLoadResourceReturnsErrorWithoutSchema(t *testing.T) {
	usage, err := EstimateSegmentsLoadResource(context.Background(), nil, nil, nil, EstimateOptions{})

	assert.ErrorIs(t, err, merr.ErrServiceInternal)
	assert.Zero(t, usage)
}

func TestEstimateSegmentsLoadResourceStopsOnCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	usage, err := EstimateSegmentsLoadResource(ctx, testSchema(), []*datapb.SegmentInfo{{ID: 1}}, nil, EstimateOptions{})

	require.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, usage)
}

func TestEstimateSegmentsLoadResourceUsesSchemaAndMmap(t *testing.T) {
	schema := testSchema()
	segments := []*datapb.SegmentInfo{
		{
			ID:        1,
			NumOfRows: 1000,
			Binlogs:   testRawBinlogs(),
			Statslogs: []*datapb.FieldBinlog{
				{Binlogs: []*datapb.Binlog{{MemorySize: 100, LogSize: 80}}},
			},
		},
	}

	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, nil, EstimateOptions{
		MmapVectorField: true,
	})

	require.NoError(t, err)
	assert.Equal(t, int64(8100), usage.MemoryBytes)
	assert.Equal(t, int64(512000), usage.DiskBytes)
}

func TestEstimateSegmentsLoadResourceDoesNotRequireRows(t *testing.T) {
	schema := testSchema()
	segments := []*datapb.SegmentInfo{
		{
			ID: 1,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 1, Binlogs: []*datapb.Binlog{{MemorySize: 100, LogSize: 80}}},
			},
		},
	}
	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, nil, EstimateOptions{})

	require.NoError(t, err)
	assert.Equal(t, int64(100), usage.MemoryBytes)
	assert.Zero(t, usage.DiskBytes)
}

func TestEstimateSegmentsLoadResourceSkipsRawVectorWhenIndexHasRawData(t *testing.T) {
	schema := testSchema()
	segments := []*datapb.SegmentInfo{{ID: 1, NumOfRows: 1000, Binlogs: testRawBinlogs()}}
	indexes := map[int64][]*querypb.FieldIndexInfo{
		1: {testVectorIndex("HNSW", 10000)},
	}

	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, indexes, EstimateOptions{})

	require.NoError(t, err)
	assert.Equal(t, int64(18000), usage.MemoryBytes)
	assert.Zero(t, usage.DiskBytes)
}

func TestEstimateSegmentsLoadResourceKeepsRawVectorWhenPreferFieldData(t *testing.T) {
	schema := testSchema()
	segments := []*datapb.SegmentInfo{{ID: 1, NumOfRows: 1000, Binlogs: testRawBinlogs()}}
	indexes := map[int64][]*querypb.FieldIndexInfo{
		1: {testVectorIndex("HNSW", 10000)},
	}

	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, indexes, EstimateOptions{
		PreferFieldDataWhenIndexHasRawData: true,
	})

	require.NoError(t, err)
	assert.Equal(t, int64(530000), usage.MemoryBytes)
	assert.Zero(t, usage.DiskBytes)
}

func TestEstimateSegmentsLoadResourceEstimatesHNSWIndexWhenSizeMissing(t *testing.T) {
	schema := testSchema()
	segments := []*datapb.SegmentInfo{{ID: 1, NumOfRows: 1000, Binlogs: testRawBinlogs()}}
	indexes := map[int64][]*querypb.FieldIndexInfo{
		1: {{
			FieldID: 100,
			NumRows: 1000,
			IndexFilePaths: []string{
				"/path/that/must/not/exist/index_file",
			},
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.DimKey, Value: "128"},
				{Key: "M", Value: "8"},
			},
		}},
	}

	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, indexes, EstimateOptions{})

	require.NoError(t, err)
	assert.Equal(t, int64(8000), usage.MemoryBytes)
	assert.Zero(t, usage.DiskBytes)
}

func TestEstimateSegmentsLoadResourceUsesCIndexEstimate(t *testing.T) {
	schema := testSchema()
	segments := []*datapb.SegmentInfo{{ID: 1, NumOfRows: 1000, Binlogs: testRawBinlogs()}}
	indexes := map[int64][]*querypb.FieldIndexInfo{
		1: {testVectorIndex("HNSW", 10000)},
	}

	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, indexes, EstimateOptions{})

	require.NoError(t, err)
	assert.Equal(t, int64(18000), usage.MemoryBytes)
	assert.Zero(t, usage.DiskBytes)
}

func TestEstimateSegmentsLoadResourceReturnsErrorWhenIndexTypeMissing(t *testing.T) {
	schema := testSchema()
	segments := []*datapb.SegmentInfo{{ID: 1, NumOfRows: 1000, Binlogs: testRawBinlogs()}}
	indexes := map[int64][]*querypb.FieldIndexInfo{
		1: {{
			FieldID:        100,
			IndexSize:      10000,
			IndexFilePaths: []string{"/path/that/must/not/exist/index_file"},
		}},
	}

	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, indexes, EstimateOptions{})

	assert.ErrorIs(t, err, merr.ErrServiceInternal)
	assert.Zero(t, usage)
}

func TestEstimateSegmentsLoadResourceKeepsFlatRawFieldWhenIndexSizeMissing(t *testing.T) {
	schema := testSchema()
	segments := []*datapb.SegmentInfo{{ID: 1, NumOfRows: 1000, Binlogs: testRawBinlogs()}}
	indexes := map[int64][]*querypb.FieldIndexInfo{
		1: {{
			FieldID: 100,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "FLAT"},
			},
		}},
	}

	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, indexes, EstimateOptions{
		MmapVectorField: true,
	})

	require.NoError(t, err)
	assert.Equal(t, int64(8000), usage.MemoryBytes)
	assert.Equal(t, int64(512000), usage.DiskBytes)
}

func TestEstimateSegmentsLoadResourceIncludesJSONKeyStats(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "field101", DataType: schemapb.DataType_JSON},
	}}
	segments := []*datapb.SegmentInfo{
		{
			ID:        1,
			NumOfRows: 1000,
			JsonKeyStats: map[int64]*datapb.JsonKeyStats{
				101: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion, MemorySize: 1000, LogSize: 800},
			},
		},
	}

	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, nil, EstimateOptions{
		EnabledJSONKeyStats:         true,
		JSONKeyStatsExpansionFactor: 1.5,
	})

	require.NoError(t, err)
	assert.Equal(t, int64(1500), usage.MemoryBytes)
	assert.Zero(t, usage.DiskBytes)

	usage, err = EstimateSegmentsLoadResource(context.Background(), schema, segments, nil, EstimateOptions{
		EnabledJSONKeyStats:         true,
		MmapJSONStats:               true,
		JSONKeyStatsExpansionFactor: 1.5,
	})

	require.NoError(t, err)
	assert.Zero(t, usage.MemoryBytes)
	assert.Equal(t, int64(1500), usage.DiskBytes)
}

func TestEstimateSegmentsLoadResourceIncludesTextStats(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "field101", DataType: schemapb.DataType_VarChar},
	}}
	segments := []*datapb.SegmentInfo{
		{
			ID:        1,
			NumOfRows: 1000,
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				101: {MemorySize: 2000, LogSize: 1500},
			},
		},
	}

	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, nil, EstimateOptions{
		TextIndexExpansionFactor: 1.25,
	})

	require.NoError(t, err)
	// 1000 rows also reserve a 128-byte word-aligned Tantivy validity bitmap.
	assert.Equal(t, int64(2628), usage.MemoryBytes)
	assert.Zero(t, usage.DiskBytes)

	usage, err = EstimateSegmentsLoadResource(context.Background(), schema, segments, nil, EstimateOptions{
		MmapScalarField:          true,
		TextIndexExpansionFactor: 1.25,
	})

	require.NoError(t, err)
	assert.Equal(t, int64(128), usage.MemoryBytes)
	assert.Equal(t, int64(2500), usage.DiskBytes)
}

func TestEstimateSegmentsLoadResourceUsesStorageV3Descriptor(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "value", DataType: schemapb.DataType_Int64}},
	}
	segments := []*datapb.SegmentInfo{{
		ID:             1,
		NumOfRows:      10,
		StorageVersion: storage.StorageV3,
		ManifestPath:   "files/manifest",
		Stats: &datapb.Statistics{
			LoadResource: &datapb.LoadResourceStatistics{
				ColumnGroups: []*datapb.ColumnGroupStatistics{{
					GroupId:    100,
					FieldIds:   []int64{100},
					MemorySize: 4096,
				}},
			},
		},
	}}

	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, nil, EstimateOptions{})

	require.NoError(t, err)
	assert.Equal(t, int64(4096), usage.MemoryBytes)
	assert.Zero(t, usage.DiskBytes)
}

func TestEstimateSegmentsLoadResourceAppliesTieredRatioToStats(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "field101", DataType: schemapb.DataType_JSON},
		{FieldID: 102, Name: "field102", DataType: schemapb.DataType_VarChar},
	}}
	segments := []*datapb.SegmentInfo{
		{
			ID:        1,
			NumOfRows: 1000,
			JsonKeyStats: map[int64]*datapb.JsonKeyStats{
				101: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion, MemorySize: 101},
			},
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				102: {MemorySize: 201},
			},
		},
	}

	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, nil, EstimateOptions{
		EnabledJSONKeyStats:    true,
		MmapScalarField:        true,
		TieredEvictionEnabled:  true,
		TieredMemoryCacheRatio: 0.3,
		TieredDiskCacheRatio:   0.5,
	})

	require.NoError(t, err)
	// The memory ratio applies to JSON stats plus the text validity bitmap.
	assert.Equal(t, int64(69), usage.MemoryBytes)
	assert.Equal(t, int64(101), usage.DiskBytes)
}

func TestEstimateSegmentsLoadResourceAllowsZeroTieredRatio(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:  101,
				Name:     "vec",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "4"},
				},
			},
		},
	}
	segments := []*datapb.SegmentInfo{
		{
			ID:        1,
			NumOfRows: 10,
			Binlogs: []*datapb.FieldBinlog{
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
		},
	}

	usage, err := EstimateSegmentsLoadResource(context.Background(), schema, segments, nil, EstimateOptions{
		MmapVectorField:        true,
		TieredEvictionEnabled:  true,
		TieredMemoryCacheRatio: 0,
		TieredDiskCacheRatio:   0,
	})

	require.NoError(t, err)
	assert.Equal(t, int64(30), usage.MemoryBytes)
	assert.Zero(t, usage.DiskBytes)
}

func TestFilterSegmentsByLoadFieldsKeepsChildFieldBinlogs(t *testing.T) {
	segments := []*datapb.SegmentInfo{
		{
			ID: 1,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 10, ChildFields: []int64{100, 101}},
				{FieldID: 11, ChildFields: []int64{102}},
				{FieldID: 200},
				{FieldID: 201},
			},
			Stats: &datapb.Statistics{
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 10, FieldIds: []int64{100, 101}},
						{GroupId: 11, FieldIds: []int64{102}},
						{GroupId: 200},
						{GroupId: 201},
					},
				},
			},
			TextStatsLogs: map[int64]*datapb.TextIndexStats{100: {}, 102: {}, 201: {}},
		},
	}

	filtered := FilterSegmentsByLoadFields(segments, []int64{100, 200}, 102)

	require.Len(t, filtered, 1)
	assert.ElementsMatch(t, []int64{100, 102}, lo.Keys(filtered[0].GetTextStatsLogs()))
	require.Len(t, filtered[0].GetBinlogs(), 2)
	assert.Equal(t, int64(10), filtered[0].GetBinlogs()[0].GetFieldID())
	assert.Equal(t, int64(200), filtered[0].GetBinlogs()[1].GetFieldID())
	require.Len(t, filtered[0].GetStats().GetLoadResource().GetColumnGroups(), 2)
	assert.Equal(t, int64(10), filtered[0].GetStats().GetLoadResource().GetColumnGroups()[0].GetGroupId())
	assert.Equal(t, int64(200), filtered[0].GetStats().GetLoadResource().GetColumnGroups()[1].GetGroupId())
}

func TestFilterLoadFieldsKeepsSystemFields(t *testing.T) {
	segments := []*datapb.SegmentInfo{
		{
			ID: 1,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: common.RowIDField},
				{FieldID: common.TimeStampField},
				{FieldID: 100},
				{FieldID: 101},
			},
			Statslogs: []*datapb.FieldBinlog{
				{FieldID: common.RowIDField},
				{FieldID: 100},
				{FieldID: 101},
			},
		},
	}

	filteredSegments := FilterSegmentsByLoadFields(segments, []int64{100})
	require.Len(t, filteredSegments, 1)
	assert.ElementsMatch(t, []int64{common.RowIDField, common.TimeStampField, 100}, lo.Map(filteredSegments[0].GetBinlogs(), func(fieldBinlog *datapb.FieldBinlog, _ int) int64 {
		return fieldBinlog.GetFieldID()
	}))
	assert.ElementsMatch(t, []int64{common.RowIDField, 100}, lo.Map(filteredSegments[0].GetStatslogs(), func(fieldBinlog *datapb.FieldBinlog, _ int) int64 {
		return fieldBinlog.GetFieldID()
	}))
}

func TestEstimateSegmentsLoadResourceForLoadConfigKeepsFullSchemaForChildFields(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "loaded", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "sibling", DataType: schemapb.DataType_Int64},
		},
	}
	segments := []*datapb.SegmentInfo{
		{
			ID:        1,
			NumOfRows: 100,
			Binlogs: []*datapb.FieldBinlog{
				{
					FieldID:     10,
					ChildFields: []int64{100, 101},
					Binlogs: []*datapb.Binlog{
						{MemorySize: 100, LogSize: 80},
					},
				},
			},
		},
	}

	usage, err := EstimateSegmentsLoadResourceForLoadConfig(context.Background(), schema, segments, nil, []int64{100}, EstimateOptions{
		MmapScalarField: true,
	})

	require.NoError(t, err)
	assert.Zero(t, usage.MemoryBytes)
	assert.Equal(t, int64(100), usage.DiskBytes)
}

func testRawBinlogs() []*datapb.FieldBinlog {
	return []*datapb.FieldBinlog{
		{
			FieldID: 1,
			Binlogs: []*datapb.Binlog{
				{MemorySize: 8000, LogSize: 8000},
			},
		},
		{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{
				{MemorySize: 512000, LogSize: 512000},
			},
		},
	}
}

func testVectorIndex(indexType string, indexSize int64) *querypb.FieldIndexInfo {
	return &querypb.FieldIndexInfo{
		FieldID:   100,
		IndexSize: indexSize,
		NumRows:   1000,
		IndexFilePaths: []string{
			"/path/that/must/not/exist/index_file",
		},
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: indexType},
			{Key: common.MetricTypeKey, Value: "L2"},
			{Key: common.DimKey, Value: "128"},
		},
	}
}

func testSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:  100,
				Name:     "vec",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
		},
	}
}

func TestPartialLoadFieldsJSONKeyStats(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "vec", ExternalField: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		{FieldID: 102, Name: "payload", ExternalField: "payload", DataType: schemapb.DataType_JSON},
	}}
	segments := []*datapb.SegmentInfo{{
		ID: 1, NumOfRows: 100, StorageVersion: storage.StorageV3, ManifestPath: "files/manifest",
		Stats: &datapb.Statistics{LoadResource: &datapb.LoadResourceStatistics{}},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			102: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion, MemorySize: 1000},
		},
	}}
	opts := EstimateOptions{EnabledJSONKeyStats: true, JSONKeyStatsExpansionFactor: 1.5}
	ordinary, err := EstimateSegmentsLoadResourceForLoadConfig(t.Context(), schema, segments, nil, []int64{100, 101}, opts)
	require.NoError(t, err)
	require.Zero(t, ordinary.MemoryBytes)
	schema.Properties = []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}}
	full, err := EstimateSegmentsLoadResource(t.Context(), schema, segments, nil, opts)
	require.NoError(t, err)
	partial, err := EstimateSegmentsLoadResourceForLoadConfig(t.Context(), schema, segments, nil, []int64{100, 101}, opts)
	require.NoError(t, err)
	require.Equal(t, int64(1500), partial.MemoryBytes)
	require.Equal(t, full, partial)
}
