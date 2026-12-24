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

package syncmgr

import (
	"context"
	"fmt"
	"math"
	"path"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/mocks/flushcommon/mock_util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestPackWriterV3Suite(t *testing.T) {
	suite.Run(t, new(PackWriterV3Suite))
}

type PackWriterV3Suite struct {
	suite.Suite

	ctx          context.Context
	mockID       atomic.Int64
	logIDAlloc   allocator.Interface
	mockBinlogIO *mock_util.MockBinlogIO

	schema        *schemapb.CollectionSchema
	cm            storage.ChunkManager
	rootPath      string
	maxRowNum     int64
	chunkSize     uint64
	currentSplit  []storagecommon.ColumnGroup
	storageConfig *indexpb.StorageConfig
}

func (s *PackWriterV3Suite) SetupTest() {
	s.ctx = context.Background()
	s.logIDAlloc = allocator.NewLocalAllocator(1, math.MaxInt64)
	s.rootPath = s.T().TempDir()
	initcore.CleanArrowFileSystem()
	initcore.InitLocalArrowFileSystem(s.rootPath)
	paramtable.Get().Init(paramtable.NewBaseTable())
	paramtable.Get().Save(paramtable.Get().MinioCfg.RootPath.Key, "/tmp")
	paramtable.Get().Save(paramtable.Get().CommonCfg.StorageType.Key, "local")
	// force use v3
	paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")

	s.schema = &schemapb.CollectionSchema{
		Name: "sync_task_test_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
			{
				FieldID:      100,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
			},
			{
				FieldID:  101,
				Name:     "vector",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID: 102,
				Name:    "struct_array",
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:     103,
						Name:        "vector_array",
						DataType:    schemapb.DataType_ArrayOfVector,
						ElementType: schemapb.DataType_FloatVector,
						TypeParams: []*commonpb.KeyValuePair{
							{Key: common.DimKey, Value: "128"},
						},
					},
				},
			},
		},
	}
	allFields := typeutil.GetAllFieldSchemas(s.schema)
	s.currentSplit = storagecommon.SplitColumns(allFields, map[int64]storagecommon.ColumnStats{}, storagecommon.NewSelectedDataTypePolicy(), storagecommon.NewRemanentShortPolicy(-1))
	s.cm = storage.NewLocalChunkManager(objectstorage.RootPath(s.rootPath))
	s.storageConfig = &indexpb.StorageConfig{
		StorageType: "local",
		RootPath:    s.rootPath,
	}
}

func (s *PackWriterV3Suite) TearDownTest() {
	paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
	paramtable.Get().Reset(paramtable.Get().MinioCfg.RootPath.Key)
	paramtable.Get().Reset(paramtable.Get().CommonCfg.StorageType.Key)
}

func (s *PackWriterV3Suite) TestPackWriterV3_Write() {
	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(789)
	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)
	rows := 10

	bfs := pkoracle.NewBloomFilterSet()

	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	basePath := path.Join(s.rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{
		ManifestPath: manifestPath,
	}, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(1000)(seg)
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().Collection().Return(collectionID).Maybe()
	mc.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()
	mc.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
	mc.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
	}).Return().Maybe()

	deletes := &storage.DeleteData{}
	for i := 0; i < rows; i++ {
		pk := storage.NewInt64PrimaryKey(int64(i + 1))
		ts := uint64(100 + i)
		deletes.Append(pk, ts)
	}

	pack := new(SyncPack).WithCollectionID(collectionID).WithPartitionID(partitionID).WithSegmentID(segmentID).WithChannelName(channelName).WithInsertData(genInsertData(rows, s.schema)).WithDeleteData(deletes)

	parquetSplit := storagecommon.FillColumnGroupFormats(s.currentSplit, "parquet")
	bw := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, parquetSplit, manifestPath)

	gotInserts, _, _, _, writtenManifestPath, _, _, err := bw.Write(context.Background(), pack)
	s.NoError(err)
	s.Equal(gotInserts[0].Binlogs[0].GetEntriesNum(), int64(rows))
	s.Equal("parquet", gotInserts[0].GetFormat())
	assertVectorArrayValidElementCounts(s.T(), pack, gotInserts, 103)
	writtenBasePath, revision, err := packed.UnmarshalManifestPath(writtenManifestPath)
	s.NoError(err)
	s.Equal(basePath, writtenBasePath)
	s.Greater(revision, int64(0))
}

func (s *PackWriterV3Suite) TestTextFieldLogicalSizesAcrossSegmentSplits() {
	const collectionID, partitionID, pk, name, body int64 = 12, 34, 100, 104, 105
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: pk, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: name, Name: "name", DataType: schemapb.DataType_VarChar, Nullable: true},
		{FieldID: body, Name: "body", DataType: schemapb.DataType_Text},
	}}
	names := []any{"猫", "", nil, "ab"}
	bodies := []string{"x", strings.Repeat("y", 65536), strings.Repeat("z", 90000), "expired"}
	groups := []storagecommon.ColumnGroup{{GroupID: 0, Columns: []int{0, 1, 2, 3, 4}, Fields: []int64{common.RowIDField, common.TimeStampField, pk, name, body}, Format: "parquet"}}
	flush := func(segmentID int64, start, end int, collectLogicalBytes bool) (int64, bool) {
		data, err := storage.NewInsertData(schema)
		s.Require().NoError(err)
		for i := start; i < end; i++ {
			id := int64(i + 1)
			s.Require().NoError(data.Append(map[int64]any{common.RowIDField: id, common.TimeStampField: id, pk: id, name: names[i], body: bodies[i]}))
		}
		manifest := packed.MarshalManifestPath(storage.SegmentManifestBasePath(s.rootPath, collectionID, partitionID, segmentID), packed.ManifestEarliest)
		segment := &datapb.SegmentInfo{ID: segmentID, CollectionID: collectionID, PartitionID: partitionID, StorageVersion: storage.StorageV3, Level: datapb.SegmentLevel_L1, ManifestPath: manifest}
		cache := metacache.NewMetaCache(&datapb.ChannelWatchInfo{
			Schema: schema,
			Vchan:  &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "v1", UnflushedSegments: []*datapb.SegmentInfo{segment}},
		}, func(*datapb.SegmentInfo) pkoracle.PkStat { return pkoracle.NewBloomFilterSet() }, metacache.NewBM25StatsFactory)
		pack := new(SyncPack).WithCollectionID(collectionID).WithPartitionID(partitionID).WithSegmentID(segmentID).
			WithChannelName("v1").WithInsertData([]*storage.InsertData{data}).WithBatchRows(int64(end-start)).
			WithTimeRange(uint64(start+1), uint64(end)).WithLevel(datapb.SegmentLevel_L1)
		w := NewBulkPackWriterV3(cache, schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, groups, manifest)
		if collectLogicalBytes {
			w.WithCollectLogicalWriteBytes(true)
		}
		_, _, _, _, committed, _, stats, err := w.Write(s.ctx, pack)
		s.Require().NoError(err)
		s.Require().NotEqual(manifest, committed)
		group := stats.GetLoadResource().GetColumnGroups()[0]
		s.Require().True(storagecommon.FieldMemorySizesComplete(group.FieldIds, group.MemorySize, group.FieldMemorySizes))
		// Per-field FieldLogicalSizes is never populated on Statistics.
		s.Nil(stats.GetFieldLogicalSizes()) //nolint:staticcheck
		return w.PreparedStats().LogicalWriteBytes()
	}

	// Non-import flush skips logical write byte computation by default.
	_, ok := flush(999, 0, 4, false)
	s.False(ok)

	// Opt-in BulkImport path computes exact scalar logical write bytes across splits:
	// 4 PKs (32) + names ("猫"+"ab" = 5) + bodies (1+65536+90000+7 = 155544) = 155581.
	whole, ok := flush(1000, 0, 4, true)
	s.Require().True(ok)
	s.EqualValues(32+5+155544, whole)
	first, ok := flush(2000, 0, 1, true)
	s.Require().True(ok)
	second, ok := flush(2001, 1, 4, true)
	s.Require().True(ok)
	s.Equal(whole, first+second)
}

func (s *PackWriterV3Suite) TestPackWriterV3_UsesManifestFormatAfterConfigSwitch() {
	params := paramtable.Get()
	s.Require().NoError(params.Save(params.DataNodeCfg.StorageFormat.Key, "parquet"))
	s.T().Cleanup(func() {
		_ = params.Reset(params.DataNodeCfg.StorageFormat.Key)
	})

	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(789)
	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)

	bfs := pkoracle.NewBloomFilterSet()
	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	basePath := path.Join(s.rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{
		ManifestPath: manifestPath,
	}, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(1000)(seg)
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().Collection().Return(collectionID).Maybe()
	mc.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()
	mc.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
	mc.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
	}).Return().Maybe()

	parquetSplit := storagecommon.FillColumnGroupFormats(s.currentSplit, "parquet")
	bw := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, parquetSplit, manifestPath)

	firstPack := new(SyncPack).
		WithCollectionID(collectionID).
		WithPartitionID(partitionID).
		WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertData(genInsertData(5, s.schema))
	_, _, _, _, firstManifestPath, _, _, err := bw.Write(context.Background(), firstPack)
	s.Require().NoError(err)

	format, err := packed.ResolveManifestSingleWriterFormat(firstManifestPath, s.storageConfig, nil, "")
	s.Require().NoError(err)
	s.Equal("parquet", format)

	s.Require().NoError(params.Save(params.DataNodeCfg.StorageFormat.Key, "vortex"))
	bw.initialManifestPath = firstManifestPath
	writerFormat, schemaBasedFormats, err := bw.resolveInsertWriterFormats()
	s.Require().NoError(err)
	s.Equal("vortex", writerFormat)
	s.Require().Len(schemaBasedFormats, len(parquetSplit))
	for _, schemaBasedFormat := range schemaBasedFormats {
		s.Equal("parquet", schemaBasedFormat)
	}

	secondPack := new(SyncPack).
		WithCollectionID(collectionID).
		WithPartitionID(partitionID).
		WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertData(genInsertData(5, s.schema))
	_, _, _, _, secondManifestPath, _, _, err := bw.Write(context.Background(), secondPack)
	s.Require().NoError(err)

	format, err = packed.ResolveManifestSingleWriterFormat(secondManifestPath, s.storageConfig, nil, "")
	s.Require().NoError(err)
	s.Equal("parquet", format)
}

func (s *PackWriterV3Suite) TestResolveInsertWriterFormatsUsesColumnGroupFormatsWithoutReadingManifest() {
	params := paramtable.Get()
	s.Require().NoError(params.Save(params.DataNodeCfg.StorageFormat.Key, "vortex"))
	s.T().Cleanup(func() {
		_ = params.Reset(params.DataNodeCfg.StorageFormat.Key)
	})

	columnGroups := []storagecommon.ColumnGroup{
		{GroupID: 0, Columns: []int{0, 2}, Fields: []int64{common.RowIDField, 100}, Format: "parquet"},
		{GroupID: 101, Columns: []int{1}, Fields: []int64{101}, Format: "vortex"},
	}
	bw := NewBulkPackWriterV3(nil, s.schema, s.cm, s.logIDAlloc,
		packed.DefaultWriteBufferSize, 0, s.storageConfig, columnGroups,
		packed.MarshalManifestPath(path.Join(s.rootPath, "missing-manifest-segment"), 42))
	bw.initialManifestPath = bw.manifestPath

	writerFormat, schemaBasedFormats, err := bw.resolveInsertWriterFormats()
	s.Require().NoError(err)
	s.Equal("vortex", writerFormat)
	s.Equal([]string{"parquet", "vortex"}, schemaBasedFormats)
}

func (s *PackWriterV3Suite) TestResolveInsertWriterFormatsRequiresFormatsForExistingManifest() {
	params := paramtable.Get()
	s.Require().NoError(params.Save(params.DataNodeCfg.StorageFormat.Key, "vortex"))
	s.T().Cleanup(func() {
		_ = params.Reset(params.DataNodeCfg.StorageFormat.Key)
	})

	columnGroups := []storagecommon.ColumnGroup{
		{GroupID: 0, Columns: []int{0, 2}, Fields: []int64{common.RowIDField, 100}},
	}
	bw := NewBulkPackWriterV3(nil, s.schema, s.cm, s.logIDAlloc,
		packed.DefaultWriteBufferSize, 0, s.storageConfig, columnGroups,
		packed.MarshalManifestPath(path.Join(s.rootPath, "existing-manifest-segment"), 42))
	bw.initialManifestPath = bw.manifestPath

	_, _, err := bw.resolveInsertWriterFormats()
	s.Require().Error(err)
	s.Contains(err.Error(), "missing format")
}

func (s *PackWriterV3Suite) TestWriteEmptyInsertData() {
	s.logIDAlloc = allocator.NewLocalAllocator(1, 1)
	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(789)
	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)

	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	basePath := path.Join(s.rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	bfs := pkoracle.NewBloomFilterSet()
	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{ManifestPath: manifestPath}, bfs, nil, metacache.NewEmptySegmentStats())
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()

	pack := new(SyncPack).WithCollectionID(collectionID).WithPartitionID(partitionID).WithSegmentID(segmentID).WithChannelName(channelName)
	bw := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, s.currentSplit, manifestPath)

	_, _, _, _, _, _, _, err := bw.Write(context.Background(), pack)
	s.NoError(err)
}

func (s *PackWriterV3Suite) TestNoPkField() {
	s.schema = &schemapb.CollectionSchema{
		Name: "no pk field",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
		},
	}
	s.logIDAlloc = allocator.NewLocalAllocator(1, math.MaxInt64)
	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(789)

	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	basePath := path.Join(s.rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()

	buf, _ := storage.NewInsertData(s.schema)
	data := make(map[storage.FieldID]any)
	data[common.RowIDField] = int64(1)
	data[common.TimeStampField] = int64(1)
	buf.Append(data)

	pack := new(SyncPack).WithCollectionID(collectionID).WithPartitionID(partitionID).WithSegmentID(segmentID).WithChannelName(channelName).WithInsertData([]*storage.InsertData{buf})
	bw := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, s.currentSplit, manifestPath)

	_, _, _, _, _, _, _, err := bw.Write(context.Background(), pack)
	s.Error(err)
}

func (s *PackWriterV3Suite) TestWriteInsertDataError() {
	s.logIDAlloc = allocator.NewLocalAllocator(1, math.MaxInt64)
	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(789)
	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)

	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	basePath := path.Join(s.rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()

	buf, _ := storage.NewInsertData(s.schema)
	data := make(map[storage.FieldID]any)
	data[common.RowIDField] = int64(1)
	buf.Append(data)

	pack := new(SyncPack).WithCollectionID(collectionID).WithPartitionID(partitionID).WithSegmentID(segmentID).WithChannelName(channelName).WithInsertData([]*storage.InsertData{buf})
	bw := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, s.currentSplit, manifestPath)

	_, _, _, _, _, _, _, err := bw.Write(context.Background(), pack)
	s.Error(err)
}

func (s *PackWriterV3Suite) TestInvalidManifestPath() {
	s.logIDAlloc = allocator.NewLocalAllocator(1, math.MaxInt64)
	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(789)
	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)
	rows := 10

	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()

	// Use an invalid manifest path (not a valid JSON)
	invalidManifestPath := "invalid-manifest-path"

	pack := new(SyncPack).WithCollectionID(collectionID).WithPartitionID(partitionID).WithSegmentID(segmentID).WithChannelName(channelName).WithInsertData(genInsertData(rows, s.schema))
	bw := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, s.currentSplit, invalidManifestPath)

	_, _, _, _, _, _, _, err := bw.Write(context.Background(), pack)
	s.Error(err)
}

func (s *PackWriterV3Suite) TestWriteWithDeleteData() {
	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(789)
	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)
	rows := 10

	bfs := pkoracle.NewBloomFilterSet()

	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	basePath := path.Join(s.rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{
		ManifestPath: manifestPath,
	}, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(1000)(seg)
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().Collection().Return(collectionID).Maybe()
	mc.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()
	mc.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
	mc.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
	}).Return().Maybe()

	deletes := &storage.DeleteData{}
	for i := 0; i < rows; i++ {
		pk := storage.NewInt64PrimaryKey(int64(i + 1))
		ts := uint64(100 + i)
		deletes.Append(pk, ts)
	}

	// Test with only delete data (no inserts)
	pack := new(SyncPack).WithCollectionID(collectionID).WithPartitionID(partitionID).WithSegmentID(segmentID).WithChannelName(channelName).WithDeleteData(deletes)

	bw := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, s.currentSplit, manifestPath)

	gotInserts, gotDeletes, _, _, writtenManifestPath, _, _, err := bw.Write(context.Background(), pack)
	s.NoError(err)
	s.Equal(0, len(gotInserts)) // No insert binlogs when only deletes
	// For V3, delta summary is returned for compaction trigger (no path, only stats)
	s.NotNil(gotDeletes)
	s.Equal(1, len(gotDeletes.GetBinlogs()))
	s.EqualValues(int64(rows), gotDeletes.GetBinlogs()[0].GetEntriesNum())
	s.NotZero(gotDeletes.GetBinlogs()[0].GetLogID())
	s.Empty(gotDeletes.GetBinlogs()[0].GetLogPath())
	logs, err := packed.GetDeltaLogsFromManifestWithExtfs(writtenManifestPath, s.storageConfig, packed.ExternalSpecContext{})
	s.Require().NoError(err)
	s.Require().Len(logs, 1)
	s.Require().Len(logs[0].GetBinlogs(), 1)
	delta := logs[0].GetBinlogs()[0]
	data, err := packed.ReadFile(s.storageConfig, delta.GetLogPath())
	s.Require().NoError(err)
	s.EqualValues(len(data), delta.GetLogSize())
	s.Equal(delta.GetLogSize(), gotDeletes.GetBinlogs()[0].GetLogSize())
	s.Positive(delta.GetMemorySize())
	s.Equal(gotDeletes.GetBinlogs()[0].GetMemorySize(), delta.GetMemorySize())
	// Verify manifest was updated (version should be > -1)
	_, revision, err := packed.UnmarshalManifestPath(writtenManifestPath)
	s.NoError(err)
	s.Greater(revision, int64(-1))
}

func (s *PackWriterV3Suite) TestV3InheritsV2Fields() {
	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(789)

	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	basePath := path.Join(s.rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	mc := metacache.NewMockMetaCache(s.T())

	// Create V3 writer and verify it has access to V2 fields
	bw := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, packed.DefaultMultiPartUploadSize, s.storageConfig, s.currentSplit, manifestPath)

	// Verify V3 can access fields from embedded V2
	s.Equal(s.schema, bw.schema)
	s.Equal(s.cm, bw.chunkManager)
	s.Equal(s.logIDAlloc, bw.allocator)
	s.EqualValues(packed.DefaultWriteBufferSize, bw.bufferSize) // 0 was passed for bufferSize (default write buffer)
	s.EqualValues(packed.DefaultMultiPartUploadSize, bw.multiPartUploadSize)
	s.Equal(s.currentSplit, bw.columnGroups)
	s.Equal(manifestPath, bw.manifestPath)
}

// genInsertDataWithPKOffset generates insert data with PKs starting at pkOffset+1.
func genInsertDataWithPKOffset(size int, pkOffset int, schema *schemapb.CollectionSchema) []*storage.InsertData {
	buf, _ := storage.NewInsertData(schema)
	for i := 0; i < size; i++ {
		data := make(map[storage.FieldID]any)
		data[common.RowIDField] = int64(pkOffset + i + 1)
		data[common.TimeStampField] = int64(pkOffset + i + 1)
		data[100] = int64(pkOffset + i + 1) // pk field

		vector := make([]float32, 128)
		for j := range vector {
			vector[j] = float32(i+j) * 0.01
		}
		data[101] = vector

		vectorData := make([]float32, 2*128)
		for j := range vectorData {
			vectorData[j] = float32(i+j) * 0.001
		}
		vectorArray := &schemapb.VectorField{
			Dim: 128,
			Data: &schemapb.VectorField_FloatVector{
				FloatVector: &schemapb.FloatArray{Data: vectorData},
			},
		}
		data[103] = vectorArray
		buf.Append(data)
	}
	return []*storage.InsertData{buf}
}

// TestMultiBatchStatsAccumulation verifies that bloom filter and BM25 stat files
// from multiple batches accumulate in the manifest rather than being replaced.
// This is the regression test for the bug where loon_transaction_update_stat
// replaced the previous batch's stat entry, leaving only the last batch's
// bloom filter in the manifest.
func (s *PackWriterV3Suite) TestMultiBatchStatsAccumulation() {
	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(10001) // unique ID to avoid manifest collision with other tests
	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)
	batchRows := 5

	bfs := pkoracle.NewBloomFilterSet()

	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	basePath := path.Join(s.rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{
		ManifestPath: manifestPath,
	}, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(1000)(seg)
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().Collection().Return(collectionID).Maybe()
	mc.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()
	mc.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
	mc.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
	}).Return().Maybe()

	bfKey := fmt.Sprintf("bloom_filter.%d", 100) // pk field ID

	// Batch 1: PKs 1..5
	pack1 := new(SyncPack).
		WithCollectionID(collectionID).
		WithPartitionID(partitionID).
		WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertData(genInsertDataWithPKOffset(batchRows, 0, s.schema)).
		WithBatchRows(int64(batchRows))

	bw1 := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, s.currentSplit, manifestPath)
	_, _, _, _, manifest1, _, _, err := bw1.Write(context.Background(), pack1)
	s.Require().NoError(err)
	currentSplit := storagecommon.FillColumnGroupFormats(s.currentSplit, paramtable.Get().DataNodeCfg.StorageFormat.GetValue())

	stats1, err := packed.GetManifestStats(manifest1, s.storageConfig)
	s.Require().NoError(err)
	count1 := len(stats1[bfKey].Paths)
	s.Greater(count1, 0, "batch 1 should produce bloom filter files")

	// Batch 2: PKs 6..10, starting from the manifest written by batch 1
	pack2 := new(SyncPack).
		WithCollectionID(collectionID).
		WithPartitionID(partitionID).
		WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertData(genInsertDataWithPKOffset(batchRows, batchRows, s.schema)).
		WithBatchRows(int64(batchRows))

	bw2 := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, currentSplit, manifest1)
	_, _, _, _, manifest2, _, _, err := bw2.Write(context.Background(), pack2)
	s.Require().NoError(err)

	stats2, err := packed.GetManifestStats(manifest2, s.storageConfig)
	s.Require().NoError(err)
	count2 := len(stats2[bfKey].Paths)
	s.Greater(count2, count1, "batch 2 should accumulate more bloom filter files than batch 1")

	// Batch 3: PKs 11..15
	pack3 := new(SyncPack).
		WithCollectionID(collectionID).
		WithPartitionID(partitionID).
		WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertData(genInsertDataWithPKOffset(batchRows, batchRows*2, s.schema)).
		WithBatchRows(int64(batchRows))

	bw3 := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, currentSplit, manifest2)
	_, _, _, _, manifest3, _, _, err := bw3.Write(context.Background(), pack3)
	s.Require().NoError(err)

	stats3, err := packed.GetManifestStats(manifest3, s.storageConfig)
	s.Require().NoError(err)
	count3 := len(stats3[bfKey].Paths)
	s.Greater(count3, count2, "batch 3 should accumulate more bloom filter files than batch 2")
	s.NotEmpty(stats3[bfKey].Metadata["memory_size"], "memory_size metadata should be set")
	s.assertRawStatSizes(stats3[bfKey])
}

// TestWrite_PropagatesPriorStatsReadError guards against silently committing a
// truncated compound bloom blob. When the prior-batch stats read fails on a
// flush over an existing manifest, Write must return the error so the sync
// retries — dropping the prior per-batch paths under loon replace semantics
// would commit a compound holding only this sync's PKs, losing prior-batch PKs
// for delete-routing / PK-pruning.
func (s *PackWriterV3Suite) TestWrite_PropagatesPriorStatsReadError() {
	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(10007) // unique ID to avoid manifest collision with other tests
	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)
	batchRows := 5

	bfs := pkoracle.NewBloomFilterSet()
	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	basePath := path.Join(s.rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{ManifestPath: manifestPath}, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(1000)(seg)
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().Collection().Return(collectionID).Maybe()
	mc.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()
	mc.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
	mc.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
	}).Return().Maybe()

	// Batch 1 creates a real manifest (version past earliest) carrying prior
	// per-batch bloom paths.
	pack1 := new(SyncPack).
		WithCollectionID(collectionID).WithPartitionID(partitionID).WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertData(genInsertDataWithPKOffset(batchRows, 0, s.schema)).
		WithBatchRows(int64(batchRows))
	bw1 := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, s.currentSplit, manifestPath)
	_, _, _, _, manifest1, _, _, err := bw1.Write(context.Background(), pack1)
	s.Require().NoError(err)
	currentSplit := storagecommon.FillColumnGroupFormats(s.currentSplit, paramtable.Get().DataNodeCfg.StorageFormat.GetValue())

	// Fault-inject a transient prior-stats read failure on the flush.
	patched := mockey.Mock(packed.GetManifestStats).
		Return(nil, errors.New("transient manifest read failure")).Build()
	defer patched.UnPatch()

	pack2 := new(SyncPack).
		WithCollectionID(collectionID).WithPartitionID(partitionID).WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertData(genInsertDataWithPKOffset(batchRows, batchRows, s.schema)).
		WithFlush()
	bw2 := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, currentSplit, manifest1)
	_, _, _, _, _, _, _, err = bw2.Write(context.Background(), pack2)
	s.Require().Error(err, "flush must fail when prior-batch stats read fails, not commit a truncated compound blob")
}

// TestPerBatchStatPathsExcludesCompound guards the flush-merge fix: when a
// segment in Flushing state flushes over more than one sync, the pre-commit
// manifest already holds the prior flush's compound (merged) blob. That compound
// must be excluded when assembling the prior-stats-for-merge, otherwise the PK
// merge short-circuits on it (DeserializeBloomFilterStats) and the BM25 merge
// additively re-counts it (double-count). perBatchStatPaths keeps only per-batch
// blobs, which are the complete, non-redundant set.
func (s *PackWriterV3Suite) TestPerBatchStatPathsExcludesCompound() {
	base := "files/insert_log/1/10/200/_stats/bloom_filter.100"
	// Per-batch ids are allocator-assigned (large); use values that cannot
	// collide with CompoundStatsType.LogIdx() (== "1").
	perBatch1 := base + "/10"
	perBatch2 := base + "/20"
	compound := base + "/" + storage.CompoundStatsType.LogIdx()
	s.Require().NotEqual(perBatch1, compound)

	// Compound dropped, per-batch order preserved.
	s.Equal([]string{perBatch1, perBatch2}, perBatchStatPaths([]string{perBatch1, compound, perBatch2}))
	// Compound-only input yields nothing to merge from.
	s.Empty(perBatchStatPaths([]string{compound}))
	// Per-batch-only input is unchanged (the normal first-flush case).
	s.Equal([]string{perBatch1}, perBatchStatPaths([]string{perBatch1}))
	// Empty input.
	s.Empty(perBatchStatPaths(nil))
}

// TestMultiBatchBM25StatsAccumulation verifies that BM25 stat files from
// multiple batches accumulate in the manifest.
func (s *PackWriterV3Suite) TestMultiBatchBM25StatsAccumulation() {
	// Keep batch IDs distinct from the reserved compound file name.
	s.logIDAlloc = allocator.NewLocalAllocator(100, math.MaxInt64)
	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(10002) // unique ID to avoid manifest collision with other tests
	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)
	batchRows := 5

	bfs := pkoracle.NewBloomFilterSet()

	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	basePath := path.Join(s.rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{
		ManifestPath: manifestPath,
	}, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(1000)(seg)
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().Collection().Return(collectionID).Maybe()
	mc.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()
	mc.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
	mc.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
	}).Return().Maybe()

	bm25FieldID := int64(200)
	makeBM25Stats := func() map[int64]*storage.BM25Stats {
		stats := storage.NewBM25Stats()
		stats.Append(map[uint32]float32{1: 1.0, 2: 2.0})
		return map[int64]*storage.BM25Stats{bm25FieldID: stats}
	}

	bm25Key := fmt.Sprintf("bm25.%d", bm25FieldID)

	// Batch 1
	pack1 := new(SyncPack).
		WithCollectionID(collectionID).
		WithPartitionID(partitionID).
		WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertData(genInsertDataWithPKOffset(batchRows, 0, s.schema)).
		WithBatchRows(int64(batchRows)).
		WithBM25Stats(makeBM25Stats())

	bw1 := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, s.currentSplit, manifestPath)
	_, _, _, _, manifest1, _, _, err := bw1.Write(context.Background(), pack1)
	s.Require().NoError(err)
	currentSplit := storagecommon.FillColumnGroupFormats(s.currentSplit, paramtable.Get().DataNodeCfg.StorageFormat.GetValue())

	stats1, err := packed.GetManifestStats(manifest1, s.storageConfig)
	s.Require().NoError(err)
	count1 := len(stats1[bm25Key].Paths)
	s.Greater(count1, 0, "batch 1 should produce bm25 stat files")

	// Batch 2
	pack2 := new(SyncPack).
		WithCollectionID(collectionID).
		WithPartitionID(partitionID).
		WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertData(genInsertDataWithPKOffset(batchRows, batchRows, s.schema)).
		WithBatchRows(int64(batchRows)).
		WithBM25Stats(makeBM25Stats())

	bw2 := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, currentSplit, manifest1)
	_, _, _, _, manifest2, _, _, err := bw2.Write(context.Background(), pack2)
	s.Require().NoError(err)

	stats2, err := packed.GetManifestStats(manifest2, s.storageConfig)
	s.Require().NoError(err)
	count2 := len(stats2[bm25Key].Paths)
	s.Greater(count2, count1, "batch 2 should accumulate more bm25 files than batch 1")
	s.NotEmpty(stats2[bm25Key].Metadata["memory_size"], "memory_size metadata should be set")
	s.assertRawStatSizes(stats2[bm25Key])

	// Simulate a legacy manifest without typed sizes. Only BM25 has a
	// metadata total. Bloom starts accumulating metadata on the next write.
	const bloomKey = "bloom_filter.100"
	manifest, err := packed.AddStatsToManifest(manifest2, s.storageConfig, []packed.StatEntry{
		{Key: bloomKey, Files: stats2[bloomKey].Paths},
		{Key: bm25Key, Files: stats2[bm25Key].Paths, Metadata: stats2[bm25Key].Metadata},
	})
	s.Require().NoError(err)
	metadataSizes := map[string]int64{bm25Key: stats2[bm25Key].MemorySize}

	// Two appends must keep both totals unknown across commits. Subsequent
	// flushes measure all batches and count the current compound file once.
	s.schema.Functions = []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{bm25FieldID}}}
	for batch := 2; batch < 6; batch++ {
		pack := new(SyncPack).WithCollectionID(collectionID).WithPartitionID(partitionID).
			WithSegmentID(segmentID).WithChannelName(channelName).
			WithInsertData(genInsertDataWithPKOffset(batchRows, batchRows*batch, s.schema)).
			WithBatchRows(int64(batchRows)).WithBM25Stats(makeBM25Stats())
		flush := batch >= 4
		if flush {
			pack.WithFlush()
		}
		bw := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, currentSplit, manifest)
		_, _, _, _, manifest, _, _, err = bw.Write(s.ctx, pack)
		s.Require().NoError(err)
		stats, err := packed.GetManifestStats(manifest, s.storageConfig)
		s.Require().NoError(err)
		for _, key := range []string{bm25Key, bloomKey} {
			stat := stats[key]
			if flush {
				s.Require().Len(stat.Paths, batch+2)
				s.assertRawStatSizes(stat)
				if key == bm25Key {
					s.Equal(strconv.FormatInt(stat.MemorySize, 10), stat.Metadata["memory_size"])
				}
				continue
			}
			s.Require().Len(stat.Paths, batch+1)
			s.Zero(stat.FileSize, key)
			s.Zero(stat.MemorySize, key)
			blob, err := packed.ReadFile(s.storageConfig, stat.Paths[batch])
			s.Require().NoError(err)
			metadataSizes[key] += int64(len(blob))
			s.Equal(strconv.FormatInt(metadataSizes[key], 10), stat.Metadata["memory_size"], key)
		}
	}
}

func TestAppendRawStatBlobPreservesUnknownSizes(t *testing.T) {
	for _, tc := range []struct{ file, memory, wantFile, wantMemory int64 }{
		{0, 12, 0, 19},
		{40, 0, 47, 0},
		{40, 12, 47, 19},
	} {
		entry := packed.StatEntry{Files: []string{"old"}, FileSize: tc.file, MemorySize: tc.memory}
		appendRawStatBlob(&entry, "new", 7)
		require.Equal(t, tc.wantFile, entry.FileSize)
		require.Equal(t, tc.wantMemory, entry.MemorySize)
	}
}

func (s *PackWriterV3Suite) assertRawStatSizes(stat packed.ManifestStat) {
	s.T().Helper()
	var size int64
	for _, file := range stat.Paths {
		data, err := packed.ReadFile(s.storageConfig, file)
		s.Require().NoError(err)
		size += int64(len(data))
	}
	s.Positive(size)
	s.Equal(size, stat.FileSize)
	s.Equal(size, stat.MemorySize)
}

// TestWrite_SingleVersionBumpAcrossSections verifies that one Write call
// bumps the manifest version exactly once even when inserts, stats, delta,
// and bm25 are all present — the atomicity guarantee this refactor adds.
func (s *PackWriterV3Suite) TestWrite_SingleVersionBumpAcrossSections() {
	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(789)
	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)
	rows := 10

	bfs := pkoracle.NewBloomFilterSet()
	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	basePath := path.Join(s.rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{ManifestPath: manifestPath}, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(1000)(seg)
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().Collection().Return(collectionID).Maybe()
	mc.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()
	mc.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
	mc.EXPECT().UpdateSegments(mock.Anything, mock.Anything).
		Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) { action(seg) }).
		Return().Maybe()

	deletes := &storage.DeleteData{}
	for i := 0; i < rows; i++ {
		deletes.Append(storage.NewInt64PrimaryKey(int64(i+1)), uint64(100+i))
	}

	// One import sync can contain several records from the same segment.
	data := genInsertData(rows, s.schema)
	var records insertRecords
	defer func() { records.release() }()
	for _, selection := range [][]int{{0, 1, 2}, {3, 4, 5, 6, 7, 8, 9}} {
		record, err := storage.NewSelectedRecord(data[0], s.schema, selection, true)
		s.Require().NoError(err)
		records = append(records, record)
	}
	pack := new(SyncPack).
		WithCollectionID(collectionID).
		WithPartitionID(partitionID).
		WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertRecords(records).
		WithDeleteData(deletes).
		WithFlush()

	_, baseVer, err := packed.UnmarshalManifestPath(manifestPath)
	s.Require().NoError(err)

	bw := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc,
		packed.DefaultWriteBufferSize, 0, s.storageConfig, s.currentSplit, manifestPath)

	inserts, _, _, _, writtenManifestPath, _, _, err := bw.Write(context.Background(), pack)
	s.Require().NoError(err)
	s.Require().NotEmpty(inserts)
	assertVectorArrayValidElementCounts(s.T(), new(SyncPack).WithInsertData(data), inserts, 103)
	for _, group := range inserts {
		s.Require().Len(group.GetBinlogs(), 1)
		log := group.GetBinlogs()[0]
		s.EqualValues(rows, log.GetEntriesNum())
		s.EqualValues(1, log.GetTimestampFrom())
		s.EqualValues(rows, log.GetTimestampTo())
	}
	_, newVer, err := packed.UnmarshalManifestPath(writtenManifestPath)
	s.Require().NoError(err)
	s.Equalf(baseVer+1, newVer,
		"Write must produce exactly one version bump; baseVer=%d newVer=%d", baseVer, newVer)

	bfKey := fmt.Sprintf("bloom_filter.%d", int64(100))
	stats, err := packed.GetManifestStats(writtenManifestPath, s.storageConfig)
	s.Require().NoError(err)
	bfStat := stats[bfKey]
	var compoundPath string
	for _, statPath := range bfStat.Paths {
		if path.Base(statPath) == strconv.FormatInt(int64(storage.CompoundStatsType), 10) {
			compoundPath = statPath
			break
		}
	}
	s.Require().NotEmpty(compoundPath, "flush should publish a compound bloom filter")
	compoundBlob, err := packed.ReadFile(s.storageConfig, compoundPath)
	s.Require().NoError(err)
	metadataMemorySize, err := strconv.ParseInt(bfStat.Metadata["memory_size"], 10, 64)
	s.Require().NoError(err)
	s.Equal(int64(len(compoundBlob)), metadataMemorySize)

	resolvedMemorySize, err := packed.NewStatsResolver(writtenManifestPath, s.storageConfig).BloomFilterMemorySize(s.T().Context(), 100)
	s.Require().NoError(err)
	s.Equal(int64(len(compoundBlob)), resolvedMemorySize)
}

// TestWrite_RetryDoesNotLeakVersionBumps verifies that when a transient
// commit failure forces the retry loop to re-run, the eventual successful
// commit produces only one version bump, not one per attempt.
func (s *PackWriterV3Suite) TestWrite_RetryDoesNotLeakVersionBumps() {
	collectionID := int64(123)
	partitionID := int64(456)
	segmentID := int64(789)
	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)
	rows := 4

	bfs := pkoracle.NewBloomFilterSet()
	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	basePath := path.Join(s.rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)
	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{ManifestPath: manifestPath}, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(1000)(seg)
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().Collection().Return(collectionID).Maybe()
	mc.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()
	mc.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
	mc.EXPECT().UpdateSegments(mock.Anything, mock.Anything).
		Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) { action(seg) }).
		Return().Maybe()

	pack := new(SyncPack).
		WithCollectionID(collectionID).WithPartitionID(partitionID).WithSegmentID(segmentID).
		WithChannelName(channelName).WithInsertData(genInsertData(rows, s.schema))

	_, baseVer, err := packed.UnmarshalManifestPath(manifestPath)
	s.Require().NoError(err)

	var calls int32
	var origin func(string, *indexpb.StorageConfig, *packed.ManifestUpdates) (string, error)
	patched := mockey.Mock(packed.CommitManifestUpdates).
		To(func(baseManifest string, cfg *indexpb.StorageConfig, updates *packed.ManifestUpdates) (string, error) {
			if atomic.AddInt32(&calls, 1) == 1 {
				return "", packed.ErrLoonTransient
			}
			return origin(baseManifest, cfg, updates)
		}).
		Origin(&origin).
		Build()
	defer patched.UnPatch()

	bw := NewBulkPackWriterV3(mc, s.schema, s.cm, s.logIDAlloc,
		packed.DefaultWriteBufferSize, 0, s.storageConfig, s.currentSplit, manifestPath)
	_, _, _, _, newManifestPath, _, _, err := bw.Write(context.Background(), pack)
	s.Require().NoError(err)
	_, newVer, err := packed.UnmarshalManifestPath(newManifestPath)
	s.Require().NoError(err)
	s.Equal(baseVer+1, newVer, "retry must not produce extra version bumps")
	s.Equal(int32(2), atomic.LoadInt32(&calls), "exactly one retry expected")
}

// An element-nullable VectorArray sub-field of a nullable struct: every sync
// records the rows, the null rows and the valid elements of the field on its
// binlog, and the segment's collector publishes the sum over the syncs.
func (s *PackWriterV3Suite) TestWriteRecordsElementNullableValidElementCountsAcrossSyncs() {
	const (
		collectionID = int64(123)
		partitionID  = int64(456)
		segmentID    = int64(10011) // unique ID to avoid manifest collision with other tests
		fieldID      = int64(203)
	)
	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID)
	schema := &schemapb.CollectionSchema{
		Name: "element_nullable_valid_element_counts",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID:  202,
			Name:     "s",
			Nullable: true,
			Fields: []*schemapb.FieldSchema{{
				FieldID:         fieldID,
				Name:            "s[vec]",
				DataType:        schemapb.DataType_ArrayOfVector,
				ElementType:     schemapb.DataType_FloatVector,
				Nullable:        true,
				ElementNullable: true,
				TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
			}},
		}},
	}
	split := storagecommon.FillColumnGroupFormats(storagecommon.SplitColumns(typeutil.GetAllFieldSchemas(schema),
		map[int64]storagecommon.ColumnStats{}, storagecommon.NewSelectedDataTypePolicy(), storagecommon.NewRemanentShortPolicy(-1)), "parquet")

	bfs := pkoracle.NewBloomFilterSet()
	k := metautil.JoinIDPath(collectionID, partitionID, segmentID)
	manifestPath := packed.MarshalManifestPath(path.Join(s.rootPath, common.SegmentInsertLogPath, k), packed.ManifestEarliest)
	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{ManifestPath: manifestPath}, bfs, nil, metacache.NewEmptySegmentStats())
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().Collection().Return(collectionID).Maybe()
	mc.EXPECT().GetSchema(mock.Anything).Return(schema).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()
	mc.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
	mc.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
	}).Return().Maybe()

	vec := func(valid []bool, data ...float32) *schemapb.VectorField {
		return &schemapb.VectorField{
			Dim: 2, ValidData: valid,
			Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: data}},
		}
	}
	type syncCase struct {
		rows          []*schemapb.VectorField // nil is a null row
		nullRows      int64
		validElements int64
	}
	syncs := []syncCase{
		{
			rows: []*schemapb.VectorField{
				nil,                       // null row
				vec(nil),                  // empty array
				vec([]bool{false, false}), // all elements null
				vec([]bool{true, false, true}, 1, 2, 3, 4), // partly null
				vec([]bool{true, true}, 5, 6, 7, 8),        // normal
			},
			nullRows:      1,
			validElements: 4,
		},
		{
			rows: []*schemapb.VectorField{
				vec([]bool{true, true, true}, 1, 2, 3, 4, 5, 6),   // normal
				vec([]bool{false, true, true, false}, 1, 2, 3, 4), // partly null
				nil,                              // null row
				vec([]bool{false, false, false}), // all elements null
				vec(nil),                         // empty array
			},
			nullRows:      1,
			validElements: 5,
		},
	}

	bw := NewBulkPackWriterV3(mc, schema, s.cm, s.logIDAlloc, packed.DefaultWriteBufferSize, 0, s.storageConfig, split, manifestPath)
	var wantNulls, wantValidElements int64
	for i, sc := range syncs {
		buf, err := storage.NewInsertData(schema)
		s.Require().NoError(err)
		for j, row := range sc.rows {
			id := int64(i*len(sc.rows) + j + 1)
			var value any
			if row != nil {
				value = row
			}
			s.Require().NoError(buf.Append(map[storage.FieldID]any{
				common.RowIDField: id, common.TimeStampField: id, 100: id, fieldID: value,
			}))
		}
		rows := int64(len(sc.rows))
		pack := new(SyncPack).WithCollectionID(collectionID).WithPartitionID(partitionID).
			WithSegmentID(segmentID).WithChannelName(channelName).
			WithInsertData([]*storage.InsertData{buf}).
			WithTimeRange(uint64(i*10+1), uint64(i*10+5)).
			WithBatchRows(rows)

		inserts, _, _, _, _, _, segStats, err := bw.Write(context.Background(), pack)
		s.Require().NoError(err)

		var seen bool
		for _, fieldBinlog := range inserts {
			if !lo.Contains(fieldBinlog.GetChildFields(), fieldID) {
				continue
			}
			s.Require().Len(fieldBinlog.GetBinlogs(), 1)
			binlog := fieldBinlog.GetBinlogs()[0]
			s.Equal(rows, binlog.GetEntriesNum())
			s.Equal(sc.nullRows, binlog.GetFieldNullCounts()[fieldID])
			s.Equal(map[int64]int64{fieldID: sc.validElements}, binlog.GetFieldValidElementCounts())
			seen = true
		}
		s.Require().True(seen)

		wantNulls += sc.nullRows
		wantValidElements += sc.validElements
		s.Equal(wantNulls, segStats.GetNullCounts()[fieldID])
		s.Equal(map[int64]int64{fieldID: wantValidElements}, segStats.GetValidElementCounts())

		// SyncTask.Run installs the prepared stats after the DataCoord ack;
		// the next sync accumulates on top of them.
		metacache.SetStatistics(bw.PreparedStats())(seg)
	}

	published := seg.Statistics().Publish()
	s.Require().NotNil(published)
	s.Equal(int64(2), wantNulls)
	s.Equal(int64(9), wantValidElements)
	s.Equal(wantNulls, published.GetNullCounts()[fieldID])
	s.Equal(map[int64]int64{fieldID: wantValidElements}, published.GetValidElementCounts())
	s.Nil(published.GetFieldLogicalSizes()) //nolint:staticcheck
}
