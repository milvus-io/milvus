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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestSegmentLoaderTextIndexEstimate(t *testing.T) {
	suite.Run(t, &SegmentLoaderTextIndexEstimateSuite{})
}

type SegmentLoaderTextIndexEstimateSuite struct {
	suite.Suite
	schema  *schemapb.CollectionSchema
	options loadresource.SegmentFinalEstimateOptions
}

func (suite *SegmentLoaderTextIndexEstimateSuite) SetupSuite() {
	paramtable.Init()
	// Minimal schema: just a PK field + one VarChar field; no need for full schema
	// since text stats estimation only iterates loadInfo.GetTextStatsLogs() directly.
	suite.schema = &schemapb.CollectionSchema{
		Name: "test_text_estimate",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
			{FieldID: 102, Name: "text2", DataType: schemapb.DataType_VarChar},
		},
	}
}

func (suite *SegmentLoaderTextIndexEstimateSuite) SetupTest() {
	suite.options = loadresource.SegmentFinalEstimateOptions{
		TieredEvictionEnabled:           true,
		TextIndexExpansionFactor:        1,
		DeltaDataExpansionFactor:        2,
		TieredEvictableMemoryCacheRatio: 1,
		TieredEvictableDiskCacheRatio:   1,
	}
}

// baseLoadInfo returns a minimal SegmentLoadInfo with the given TextStatsLogs.
func (suite *SegmentLoaderTextIndexEstimateSuite) baseLoadInfo(textStats map[int64]*datapb.TextIndexStats) *querypb.SegmentLoadInfo {
	return &querypb.SegmentLoadInfo{
		SegmentID:     1,
		PartitionID:   2,
		CollectionID:  3,
		NumOfRows:     100,
		TextStatsLogs: textStats,
	}
}

func expectedTantivyValidityBitmapBytes(numRows int64) uint64 {
	if numRows <= 0 {
		return 0
	}
	return ((uint64(numRows)-1)/64 + 1) * 8
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_NonMmap_EvictableMemory() {
	const textIndexSize = int64(60 * 1024 * 1024) // 60 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	usage, err := estimateLogicalResourceUsageOfSegment(suite.T().Context(), suite.schema, loadInfo, suite.options)
	suite.NoError(err)
	expectedMemorySize := uint64(textIndexSize) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(expectedMemorySize, usage.MemorySize, "non-mmap text index files and validity bitmap must be in evictable memory")
	suite.EqualValues(0, usage.DiskSize)
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_Mmap_EvictableDisk() {
	suite.options.MmapScalarField = true

	const textIndexSize = int64(60 * 1024 * 1024) // 60 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	usage, err := estimateLogicalResourceUsageOfSegment(suite.T().Context(), suite.schema, loadInfo, suite.options)
	suite.NoError(err)
	suite.EqualValues(expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows()), usage.MemorySize, "mmap text index validity bitmap must be in evictable memory")
	suite.EqualValues(textIndexSize, usage.DiskSize, "mmap text index must be in evictable disk")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_CacheRatioApplied() {
	// Verify TieredEvictableMemoryCacheRatio is applied to the evictable text index size.
	const textIndexSize = int64(100 * 1024 * 1024) // 100 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	const cacheRatio = 0.5
	suite.options.TieredEvictableMemoryCacheRatio = cacheRatio
	usage, err := estimateLogicalResourceUsageOfSegment(suite.T().Context(), suite.schema, loadInfo, suite.options)
	suite.NoError(err)
	evictableMemorySize := uint64(textIndexSize) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	expected := uint64(float64(evictableMemorySize) * cacheRatio)
	suite.EqualValues(expected, usage.MemorySize, "cache ratio must be applied to evictable text index files and validity bitmap")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_EmptyTextStats_NoContribution() {
	loadInfo := suite.baseLoadInfo(nil) // no TextStatsLogs
	usage, err := estimateLogicalResourceUsageOfSegment(suite.T().Context(), suite.schema, loadInfo, suite.options)
	suite.NoError(err)
	suite.EqualValues(0, usage.MemorySize)
	suite.EqualValues(0, usage.DiskSize)
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_MultipleTextFields() {
	const size1 = int64(30 * 1024 * 1024)
	const size2 = int64(20 * 1024 * 1024)
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: size1},
		102: {FieldID: 102, MemorySize: size2},
	})
	loadInfo.NumOfRows = 65

	usage, err := estimateLogicalResourceUsageOfSegment(suite.T().Context(), suite.schema, loadInfo, suite.options)
	suite.NoError(err)
	validityBitmapBytes := expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(uint64(size1+size2)+2*validityBitmapBytes, usage.MemorySize, "each text field must include its word-aligned validity bitmap in logical estimate")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_DiskCacheRatioApplied() {
	// Verify TieredEvictableDiskCacheRatio is applied to mmap text index size.
	suite.options.MmapScalarField = true

	const textIndexSize = int64(100 * 1024 * 1024)
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	const diskCacheRatio = 0.3
	suite.options.TieredEvictableDiskCacheRatio = diskCacheRatio
	usage, err := estimateLogicalResourceUsageOfSegment(suite.T().Context(), suite.schema, loadInfo, suite.options)
	suite.NoError(err)
	suite.EqualValues(expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows()), usage.MemorySize, "mmap text index validity bitmap must remain in memory")
	expected := uint64(float64(textIndexSize) * diskCacheRatio)
	suite.EqualValues(expected, usage.DiskSize, "disk cache ratio must be applied to mmap text index")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_ExpansionFactor() {
	const textIndexSize = int64(40 * 1024 * 1024)
	const expansionFactor = 2.0
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	suite.options.TextIndexExpansionFactor = expansionFactor
	usage, err := estimateLogicalResourceUsageOfSegment(suite.T().Context(), suite.schema, loadInfo, suite.options)
	suite.NoError(err)
	expected := uint64(float64(textIndexSize)*expansionFactor) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(expected, usage.MemorySize)
}

func TestEstimateLogicalResourceUsage_DroppedFieldSkipped(t *testing.T) {
	paramtable.Init()

	// Schema only has fieldID=100 and 101; fieldID=999 is "dropped" (not in schema)
	schema := &schemapb.CollectionSchema{
		Name: "test_dropped_field",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
		},
	}

	t.Run("index on dropped field is skipped", func(t *testing.T) {
		loadInfo := &querypb.SegmentLoadInfo{
			SegmentID:    1,
			CollectionID: 10,
			NumOfRows:    100,
			IndexInfos: []*querypb.FieldIndexInfo{
				{
					FieldID:        999, // dropped field
					IndexID:        2001,
					IndexFilePaths: []string{"index/999/file1"},
				},
			},
		}
		usage, err := estimateLogicalResourceUsageOfSegment(t.Context(), schema, loadInfo, loadresource.DefaultSegmentFinalEstimateOptions())
		assert.NoError(t, err)
		assert.NotNil(t, usage)
	})

	t.Run("binlog with dropped field in child fields is skipped", func(t *testing.T) {
		loadInfo := &querypb.SegmentLoadInfo{
			SegmentID:    2,
			CollectionID: 10,
			NumOfRows:    100,
			BinlogPaths: []*datapb.FieldBinlog{
				{
					FieldID: 888, // column group containing a dropped field
					Binlogs: []*datapb.Binlog{
						{LogSize: 1024},
					},
					ChildFields: []int64{999}, // dropped field
				},
			},
		}
		usage, err := estimateLogicalResourceUsageOfSegment(t.Context(), schema, loadInfo, loadresource.DefaultSegmentFinalEstimateOptions())
		assert.NoError(t, err)
		assert.NotNil(t, usage)
	})
}

func TestResolveSegmentEstimateLogs(t *testing.T) {
	newSchema := func() *schemapb.CollectionSchema {
		return &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "value", DataType: schemapb.DataType_VarChar},
			},
		}
	}
	schema := newSchema()
	newLoadInfo := func() *querypb.SegmentLoadInfo {
		return &querypb.SegmentLoadInfo{
			StorageVersion:   storage.StorageV3,
			ManifestPath:     "files/manifest",
			NumOfRows:        10,
			IndexInfos:       []*querypb.FieldIndexInfo{{FieldID: 101}},
			TextStatsLogs:    map[int64]*datapb.TextIndexStats{101: {MemorySize: 40}},
			JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{101: {MemorySize: 50}},
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{MemorySize: 20}},
			}},
			Stats: &datapb.Statistics{
				InsertBinlogSize: 100,
				DeltaBinlogSize:  50,
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{{
						GroupId:    0,
						FieldIds:   []int64{100, 101},
						MemorySize: 100,
					}},
				},
			},
		}
	}
	loadInfo := newLoadInfo()

	binlogs := loadresource.ResolveSegmentEstimateFields(schema, loadInfo)
	deltaBytes := loadresource.EstimateDeltaResources(schema, loadInfo, 1, 0).MemoryBytes
	assert.Empty(t, loadInfo.GetBinlogPaths())
	assert.Len(t, binlogs, 1)
	assert.Equal(t, int64(0), binlogs[0].GetFieldID())
	assert.Equal(t, []int64{100, 101}, binlogs[0].GetChildFields())
	assert.Equal(t, int64(100), binlogs[0].GetBinlogs()[0].GetMemorySize())
	assert.Len(t, loadInfo.GetDeltalogs(), 1)
	assert.EqualValues(t, 100, deltaBytes)
	assert.Len(t, loadInfo.GetIndexInfos(), 1)
	binlogs[0].ChildFields[0] = 999
	assert.Equal(t, []int64{100, 101}, loadInfo.GetStats().GetLoadResource().GetColumnGroups()[0].GetFieldIds())

	manual := newLoadInfo()
	manual.Stats.LoadResource = nil
	manual.BinlogPaths = []*datapb.FieldBinlog{{
		FieldID:     0,
		ChildFields: []int64{100, 101},
		Binlogs:     []*datapb.Binlog{{EntriesNum: 10, MemorySize: 100}},
	}}
	manual.Deltalogs = append(manual.Deltalogs, &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{{MemorySize: 30}}})
	options := loadresource.DefaultSegmentFinalEstimateOptions()
	options.DeltaDataExpansionFactor = 2
	options.TextIndexExpansionFactor = 1
	options.JSONKeyStatsExpansionFactor = 1
	options.TieredEvictionEnabled = false
	assert.Equal(t, loadresource.EstimateAncillaryLoadingResource(schema, manual, new(uint64), 2), loadresource.EstimateAncillaryLoadingResource(schema, newLoadInfo(), new(uint64), 2))
	adaptedUsage, err := estimateLogicalResourceUsageOfSegment(t.Context(), schema, newLoadInfo(), options)
	assert.NoError(t, err)
	manualUsage, err := estimateLogicalResourceUsageOfSegment(t.Context(), schema, manual, options)
	assert.NoError(t, err)
	assert.Equal(t, manualUsage, adaptedUsage)

	loadInfo.GetStats().InsertBinlogSize = 99
	binlogs = loadresource.ResolveSegmentEstimateFields(schema, loadInfo)
	assert.Len(t, binlogs, 1)

	t.Run("manifest deltas independent of insert descriptors", func(t *testing.T) {
		info := newLoadInfo()
		info.Stats.LoadResource = nil
		info.Deltalogs = nil
		assert.EqualValues(t, 100, loadresource.EstimateDeltaResources(schema, info, 3, 0).MemoryBytes)
		info.BinlogPaths = []*datapb.FieldBinlog{{FieldID: 99}}
		assert.EqualValues(t, 100, loadresource.EstimateDeltaResources(schema, info, 3, 0).MemoryBytes)
		info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{
			{MemorySize: 50}, {LogSize: 10},
		}}}
		assert.EqualValues(t, 130, loadresource.EstimateDeltaResources(schema, info, 3, 0).MemoryBytes)
	})

	for name, mutate := range map[string]func(*querypb.SegmentLoadInfo, *schemapb.CollectionSchema){
		"missing delta aggregate": func(info *querypb.SegmentLoadInfo, _ *schemapb.CollectionSchema) {
			info.Stats.DeltaBinlogSize = 0
		},
		"nil stats": func(info *querypb.SegmentLoadInfo, _ *schemapb.CollectionSchema) {
			info.Stats = nil
		},
		"external": func(_ *querypb.SegmentLoadInfo, schema *schemapb.CollectionSchema) {
			schema.Fields[0].ExternalField = "external_id"
		},
		"non v3": func(info *querypb.SegmentLoadInfo, _ *schemapb.CollectionSchema) {
			info.StorageVersion = storage.StorageV2
		},
		"missing manifest": func(info *querypb.SegmentLoadInfo, _ *schemapb.CollectionSchema) {
			info.ManifestPath = ""
		},
	} {
		t.Run(name, func(t *testing.T) {
			info := newLoadInfo()
			info.BinlogPaths = []*datapb.FieldBinlog{{FieldID: 99}}
			testSchema := newSchema()
			mutate(info, testSchema)
			gotBinlogs := loadresource.ResolveSegmentEstimateFields(testSchema, info)
			gotDeltaBytes := loadresource.EstimateDeltaResources(testSchema, info, 1, 0).MemoryBytes
			assert.Equal(t, info.GetBinlogPaths(), gotBinlogs)
			assert.EqualValues(t, 40, gotDeltaBytes)
		})
	}

	t.Run("empty groups are valid for an empty segment", func(t *testing.T) {
		info := newLoadInfo()
		info.Stats.InsertBinlogSize = 0
		info.Stats.LoadResource.ColumnGroups = nil

		gotBinlogs := loadresource.ResolveSegmentEstimateFields(schema, info)
		gotDeltaBytes := loadresource.EstimateDeltaResources(schema, info, 1, 0).MemoryBytes
		assert.Empty(t, gotBinlogs)
		assert.EqualValues(t, 100, gotDeltaBytes)
	})
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_NonEvictableTextStatsNotCacheRatioed() {
	schema := &schemapb.CollectionSchema{
		Name: "test_text_estimate_nonevictable",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:  101,
				Name:     "text",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.EvictableKey, Value: "false"},
				},
			},
		},
	}

	const textIndexSize = int64(100 * 1024 * 1024)
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := loadresource.SegmentFinalEstimateOptions{
		TieredEvictionEnabled:           true,
		TextIndexExpansionFactor:        1.0,
		DeltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 0.1,
		TieredEvictableDiskCacheRatio:   0.1,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.T().Context(), schema, loadInfo, factor)
	suite.NoError(err)
	expectedMemorySize := uint64(textIndexSize) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(expectedMemorySize, usage.MemorySize, "non-evictable text stats and validity bitmap must not be multiplied by cache ratio")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_NonEvictableRawFieldNotCacheRatioed() {
	schema := &schemapb.CollectionSchema{
		Name: "test_raw_estimate_nonevictable",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:  101,
				Name:     "scalar",
				DataType: schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.EvictableKey, Value: "false"},
				},
			},
		},
	}
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    1,
		PartitionID:  2,
		CollectionID: 3,
		NumOfRows:    100,
		BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 101,
				Binlogs: []*datapb.Binlog{
					{MemorySize: 1000, LogSize: 1000},
				},
			},
		},
	}
	factor := loadresource.SegmentFinalEstimateOptions{
		TieredEvictionEnabled:           true,
		TieredEvictableMemoryCacheRatio: 0.1,
		TieredEvictableDiskCacheRatio:   0.1,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.T().Context(), schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(1000, usage.MemorySize, "non-evictable raw field must not be multiplied by cache ratio")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_StorageV2GroupAnyChildFalseIsNonEvictable() {
	schema := &schemapb.CollectionSchema{
		Name: "test_group_estimate_nonevictable",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:  101,
				Name:     "scalar_false",
				DataType: schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.EvictableKey, Value: "false"},
				},
			},
			{
				FieldID:  102,
				Name:     "scalar_true",
				DataType: schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.EvictableKey, Value: "true"},
				},
			},
		},
	}
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:      1,
		PartitionID:    2,
		CollectionID:   3,
		NumOfRows:      100,
		StorageVersion: storage.StorageV2,
		BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID:     0,
				ChildFields: []int64{101, 102},
				Binlogs: []*datapb.Binlog{
					{MemorySize: 1000, LogSize: 1000},
				},
			},
		},
	}
	factor := loadresource.SegmentFinalEstimateOptions{
		TieredEvictionEnabled:           true,
		TieredEvictableMemoryCacheRatio: 0.1,
		TieredEvictableDiskCacheRatio:   0.1,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.T().Context(), schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(1000, usage.MemorySize, "group with any non-evictable child must not be multiplied by cache ratio")
}

func TestColumnGroupEstimateMatchesSegcoreMmapAggregation(t *testing.T) {
	paramtable.Init()
	oldFactor := paramtable.Get().QueryNodeCfg.StringJSONMemoryFactor.SwapTempValue("2")
	defer paramtable.Get().QueryNodeCfg.StringJSONMemoryFactor.SwapTempValue(oldFactor)
	fieldParams := func(mmapValue string) []*commonpb.KeyValuePair {
		params := []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "false"}}
		if mmapValue == "" {
			return params
		}
		return append(params, &commonpb.KeyValuePair{Key: common.MmapEnabledKey, Value: mmapValue})
	}
	tests := []struct {
		name            string
		scalarMmap      string
		vectorMmap      string
		firstType       schemapb.DataType
		firstFieldMmap  string
		secondType      schemapb.DataType
		secondFieldMmap string
		storageVersion  int64
		manifestPath    string
		warmup          string
		expectedMemory  uint64
		expectedDisk    uint64
	}{
		{
			name:            "any explicit mmap true enables the group",
			scalarMmap:      "false",
			vectorMmap:      "false",
			firstType:       schemapb.DataType_Int32,
			firstFieldMmap:  "false",
			secondType:      schemapb.DataType_Int32,
			secondFieldMmap: "true",
			storageVersion:  storage.StorageV2,
			expectedDisk:    1000,
		},
		{
			name:           "explicit false overrides the global default",
			scalarMmap:     "true",
			vectorMmap:     "false",
			firstType:      schemapb.DataType_Int32,
			firstFieldMmap: "false",
			secondType:     schemapb.DataType_Int32,
			storageVersion: storage.StorageV2,
			expectedMemory: 1000,
		},
		{
			name:           "any vector child selects the vector default",
			scalarMmap:     "false",
			vectorMmap:     "true",
			firstType:      schemapb.DataType_Int32,
			secondType:     schemapb.DataType_FloatVector,
			storageVersion: storage.StorageV2,
			expectedDisk:   1000,
		},
		{
			name:           "mixed group preserves variable-length expansion",
			scalarMmap:     "false",
			vectorMmap:     "false",
			firstType:      schemapb.DataType_FloatVector,
			secondType:     schemapb.DataType_VarChar,
			storageVersion: storage.StorageV2,
			expectedMemory: 2000,
		},
		{
			name:            "storage v3 eager scalars share one mmap projection",
			manifestPath:    "files/manifest",
			warmup:          common.WarmupSync,
			scalarMmap:      "false",
			vectorMmap:      "false",
			firstType:       schemapb.DataType_Int32,
			firstFieldMmap:  "false",
			secondType:      schemapb.DataType_Int32,
			secondFieldMmap: "true",
			storageVersion:  storage.StorageV3,
			expectedDisk:    1000,
		},
		{
			name:            "storage v3 disabled warmup keeps selected scalars together",
			warmup:          common.WarmupDisable,
			manifestPath:    "files/manifest",
			scalarMmap:      "false",
			vectorMmap:      "false",
			firstType:       schemapb.DataType_Int32,
			firstFieldMmap:  "false",
			secondType:      schemapb.DataType_Int32,
			secondFieldMmap: "true",
			storageVersion:  storage.StorageV3,
			expectedDisk:    1000,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.warmup != "" {
				cfg := &paramtable.Get().QueryNodeCfg.TieredWarmupScalarField
				old := cfg.SwapTempValue(test.warmup)
				defer cfg.SwapTempValue(old)
			}
			oldScalarMmap := paramtable.Get().QueryNodeCfg.MmapScalarField.SwapTempValue(test.scalarMmap)
			defer paramtable.Get().QueryNodeCfg.MmapScalarField.SwapTempValue(oldScalarMmap)
			oldVectorMmap := paramtable.Get().QueryNodeCfg.MmapVectorField.SwapTempValue(test.vectorMmap)
			defer paramtable.Get().QueryNodeCfg.MmapVectorField.SwapTempValue(oldVectorMmap)

			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{
					FieldID:    101,
					Name:       "first",
					DataType:   test.firstType,
					TypeParams: fieldParams(test.firstFieldMmap),
				},
				{
					FieldID:    102,
					Name:       "second",
					DataType:   test.secondType,
					TypeParams: fieldParams(test.secondFieldMmap),
				},
			}}
			for _, field := range schema.GetFields() {
				if typeutil.IsVectorType(field.GetDataType()) {
					field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.DimKey, Value: "8"})
				}
			}
			loadInfo := &querypb.SegmentLoadInfo{
				StorageVersion: test.storageVersion,
				ManifestPath:   test.manifestPath,
				NumOfRows:      100,
				BinlogPaths: []*datapb.FieldBinlog{{
					FieldID:     0,
					ChildFields: []int64{101, 102},
					Binlogs:     []*datapb.Binlog{{MemorySize: 1000, LogSize: 1000}},
				}},
			}
			factor := loadresource.DefaultSegmentFinalEstimateOptions()
			factor.TieredEvictionEnabled = true

			logicalUsage, err := estimateLogicalResourceUsageOfSegment(t.Context(), schema, loadInfo, factor)
			require.NoError(t, err)
			assert.Equal(t, test.expectedMemory, logicalUsage.MemorySize)
			assert.Equal(t, test.expectedDisk, logicalUsage.DiskSize)
		})
	}
}

func TestTieredPreparedLoadExcludesCacheSlotReservations(t *testing.T) {
	added := loadresource.LoadResource{MemorySize: 1000, DiskSize: 2000}
	usage := loadresource.PreparedNativeLoadingResource(added, loadresource.LoadResource{}, 0, 0, loadresource.LoadResource{}, 0, loadresource.SegmentLoadingEstimateOptions{TieredEvictionEnabled: true})
	require.Zero(t, usage.MemoryBytes)
	require.Zero(t, usage.DiskBytes)
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestVectorRawEstimateUsesFieldMmapOverride() {
	tests := []struct {
		name         string
		globalMmap   string
		fieldMmap    string
		expectedMem  uint64
		expectedDisk uint64
	}{
		{name: "field disables global mmap", globalMmap: "true", fieldMmap: "false", expectedMem: 1000},
		{name: "field enables global mmap", globalMmap: "false", fieldMmap: "true", expectedDisk: 1000},
	}

	for _, test := range tests {
		suite.Run(test.name, func() {
			old := paramtable.Get().QueryNodeCfg.MmapVectorField.SwapTempValue(test.globalMmap)
			defer paramtable.Get().QueryNodeCfg.MmapVectorField.SwapTempValue(old)

			schema := &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{{
					FieldID:  101,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: "8"},
						{Key: common.MmapEnabledKey, Value: test.fieldMmap},
						{Key: common.EvictableKey, Value: "false"},
					},
				}},
			}
			loadInfo := &querypb.SegmentLoadInfo{
				NumOfRows: 100,
				BinlogPaths: []*datapb.FieldBinlog{{
					FieldID: 101,
					Binlogs: []*datapb.Binlog{{MemorySize: 1000, LogSize: 1000}},
				}},
			}
			factor := loadresource.DefaultSegmentFinalEstimateOptions()
			factor.TieredEvictionEnabled = true

			logicalUsage, err := estimateLogicalResourceUsageOfSegment(suite.T().Context(), schema, loadInfo, factor)
			suite.NoError(err)
			suite.Equal(test.expectedMem, logicalUsage.MemorySize)
			suite.Equal(test.expectedDisk, logicalUsage.DiskSize)
		})
	}
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimateIncludesJSONKeyStats() {
	oldEnabled := paramtable.Get().CommonCfg.EnabledJSONKeyStats.SwapTempValue("true")
	defer paramtable.Get().CommonCfg.EnabledJSONKeyStats.SwapTempValue(oldEnabled)
	tests := []struct {
		name         string
		mmap         string
		evictable    string
		expectedMem  uint64
		expectedDisk uint64
	}{
		{name: "non-mmap non-evictable", mmap: "false", evictable: "false", expectedMem: 200},
		{name: "non-mmap evictable", mmap: "false", evictable: "true", expectedMem: 50},
		{name: "mmap non-evictable", mmap: "true", evictable: "false", expectedDisk: 200},
		{name: "mmap evictable", mmap: "true", evictable: "true", expectedDisk: 100},
	}

	for _, test := range tests {
		suite.Run(test.name, func() {
			schema := &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{{
					FieldID:    101,
					DataType:   schemapb.DataType_JSON,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: test.evictable}},
				}},
			}
			loadInfo := &querypb.SegmentLoadInfo{
				JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
					101: {FieldID: 101, MemorySize: 100, JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion},
				},
			}
			factor := loadresource.SegmentFinalEstimateOptions{
				EnabledJSONKeyStats:             true,
				MmapJSONStats:                   test.mmap == "true",
				JSONKeyStatsExpansionFactor:     2,
				TieredEvictionEnabled:           true,
				TieredEvictableMemoryCacheRatio: 0.25,
				TieredEvictableDiskCacheRatio:   0.5,
			}

			usage, err := estimateLogicalResourceUsageOfSegment(suite.T().Context(), schema, loadInfo, factor)
			suite.NoError(err)
			suite.Equal(test.expectedMem, usage.MemorySize)
			suite.Equal(test.expectedDisk, usage.DiskSize)
		})
	}
}
