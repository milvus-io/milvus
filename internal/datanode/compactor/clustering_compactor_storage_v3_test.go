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

package compactor

import (
	"context"
	"fmt"
	"io"
	"math"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	binlogio "github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/mocks/flushcommon/mock_util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestClusteringCompactionTaskStorageV3Suite(t *testing.T) {
	suite.Run(t, new(ClusteringCompactionTaskStorageV3Suite))
}

func TestClusteringInitLOBCompactionContextDecodesAcrossPartitionBases(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable())
	params := compaction.GenParams()
	task := &clusteringCompactionTask{
		collectionID: 10,
		partitionID:  20,
		plan: &datapb.CompactionPlan{
			Type: datapb.CompactionType_ClusteringCompaction,
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_Text},
			}},
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{{
				SegmentID: 1,
				Manifest: packed.MarshalManifestPath(
					params.StorageConfig.GetRootPath()+"/files/insert_log/10/20/1", 1),
			}},
		},
		compactionParams: params,
	}

	require.NoError(t, task.initLOBCompactionContext(context.Background()))
	require.NotNil(t, task.lobContext)
	require.True(t, task.lobContext.ShouldRewriteAnyField())
	require.True(t, task.lobContext.DecodeTextFromSource)
	sourceConfigs, err := task.lobContext.GetSourceTextColumnConfigs(task.plan.GetSegmentBinlogs()[0].GetManifest())
	require.NoError(t, err)
	require.Len(t, sourceConfigs, 1)
	require.Contains(t, sourceConfigs[0].LobBasePath, "/files/insert_log/10/20/lobs/101")
}

type ClusteringCompactionTaskStorageV3Suite struct {
	ClusteringCompactionTaskSuite
}

func (s *ClusteringCompactionTaskStorageV3Suite) SetupTest() {
	s.setupTest()
}

func (s *ClusteringCompactionTaskStorageV3Suite) TearDownTest() {
	initcore.CleanArrowFileSystem()
	s.ClusteringCompactionTaskSuite.TearDownTest()
}

func (s *ClusteringCompactionTaskStorageV3Suite) TestScalarAnalyzeManifestWithRowID() {
	var segmentID int64 = 1001

	rootPath := s.T().TempDir()
	paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, rootPath)
	paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().LocalStorageCfg.Path.Key)
	initcore.CleanArrowFileSystem()
	initcore.InitLocalArrowFileSystem(rootPath)
	s.task.compactionParams = compaction.GenParams()

	fBinlogs, _, _, _, manifest, _, _, err := s.initStorageV3Segments(10240, segmentID)
	s.Require().NoError(err)
	s.Require().NotEmpty(manifest)

	s.task.plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{
		{
			CollectionID:   CollectionID,
			PartitionID:    PartitionID,
			SegmentID:      segmentID,
			FieldBinlogs:   storage.SortFieldBinlogs(fBinlogs),
			StorageVersion: storage.StorageV3,
			Manifest:       manifest,
			InsertChannel:  fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", CollectionID),
		},
	}

	s.task.plan.Schema = genCollectionSchema()
	s.task.plan.ClusteringKeyField = 100
	s.task.plan.PreferSegmentRows = 2048
	s.task.plan.MaxSegmentRows = 2048
	s.task.plan.MaxSize = 1024 * 1024 * 1024
	s.task.plan.PreAllocatedSegmentIDs = &datapb.IDRange{
		Begin: 1,
		End:   101,
	}
	s.task.plan.PreAllocatedLogIDs = &datapb.IDRange{
		Begin: 200,
		End:   2000,
	}

	err = s.task.init()
	s.Require().NoError(err)
	defer s.task.cleanUp(context.Background())

	analyzeResult, err := s.task.scalarAnalyzeSegment(context.Background(), s.task.plan.SegmentBinlogs[0])
	s.Require().NoError(err)
	s.Len(analyzeResult, 10240)
}

func (s *ClusteringCompactionTaskStorageV3Suite) TestScalarCompactionWithManifest() {
	var segmentID int64 = 1001

	rootPath := s.T().TempDir()
	paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, rootPath)
	paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().LocalStorageCfg.Path.Key)
	initcore.CleanArrowFileSystem()
	initcore.InitLocalArrowFileSystem(rootPath)
	s.task.compactionParams = compaction.GenParams()

	fBinlogs, _, _, _, manifest, _, _, err := s.initStorageV3Segments(10240, segmentID)
	s.Require().NoError(err)
	s.Require().NotEmpty(manifest)

	s.task.plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{
		{
			CollectionID:   CollectionID,
			PartitionID:    PartitionID,
			SegmentID:      segmentID,
			FieldBinlogs:   storage.SortFieldBinlogs(fBinlogs),
			StorageVersion: storage.StorageV3,
			Manifest:       manifest,
			InsertChannel:  fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", CollectionID),
		},
	}

	s.task.plan.Schema = genCollectionSchema()
	s.task.plan.ClusteringKeyField = 100
	s.task.plan.PreferSegmentRows = 2048
	s.task.plan.MaxSegmentRows = 2048
	s.task.plan.MaxSize = 1024 * 1024 * 1024
	s.task.plan.PreAllocatedSegmentIDs = &datapb.IDRange{
		Begin: 1,
		End:   101,
	}
	s.task.plan.PreAllocatedLogIDs = &datapb.IDRange{
		Begin: 200,
		End:   2000,
	}

	compactionResult, err := s.task.Compact()
	s.Require().NoError(err)
	s.Require().NotNil(compactionResult)
	s.Equal(5, len(compactionResult.GetSegments()))

	var totalRows int64
	for _, segment := range compactionResult.GetSegments() {
		totalRows += segment.GetNumOfRows()
		s.EqualValues(storage.StorageV3, segment.GetStorageVersion())
		s.NotEmpty(segment.GetManifest())
		s.NotEmpty(segment.GetInsertLogs())
		s.Equal(1, len(segment.GetField2StatslogPaths()))
	}
	s.EqualValues(10239, totalRows)
}

// TestScalarCompactionWithManifestOnly reproduces the production failure where a
// clustering compaction re-selects a StorageV3 (loon manifest) output segment as
// its input. Such segments store their data in the manifest and carry empty
// FieldBinlogs by design (see completeClusterCompactionMutation, which sets
// Binlogs = seg.GetInsertLogs() — empty for v3 — and ManifestPath). Before the
// fix, the binlogNum==0 guards in scalarAnalyzeSegment and mappingSegment rejected
// these valid inputs with ErrIllegalCompactionPlan ("failed in mapping"). This
// test feeds a manifest-only input (empty FieldBinlogs) and asserts the cycle
// completes instead of being rejected.
func (s *ClusteringCompactionTaskStorageV3Suite) TestScalarCompactionWithManifestOnly() {
	var segmentID int64 = 1001

	rootPath := s.T().TempDir()
	paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, rootPath)
	paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().LocalStorageCfg.Path.Key)
	initcore.CleanArrowFileSystem()
	initcore.InitLocalArrowFileSystem(rootPath)
	s.task.compactionParams = compaction.GenParams()

	_, _, _, _, manifest, _, _, err := s.initStorageV3Segments(10240, segmentID)
	s.Require().NoError(err)
	s.Require().NotEmpty(manifest)

	// Manifest-only input: FieldBinlogs is empty, mirroring a v3 clustering output
	// re-selected as an input by a subsequent clustering trigger.
	s.task.plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{
		{
			CollectionID:   CollectionID,
			PartitionID:    PartitionID,
			SegmentID:      segmentID,
			FieldBinlogs:   nil,
			StorageVersion: storage.StorageV3,
			Manifest:       manifest,
			InsertChannel:  fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", CollectionID),
		},
	}

	s.task.plan.Schema = genCollectionSchema()
	s.task.plan.ClusteringKeyField = 100
	s.task.plan.PreferSegmentRows = 2048
	s.task.plan.MaxSegmentRows = 2048
	s.task.plan.MaxSize = 1024 * 1024 * 1024
	s.task.plan.PreAllocatedSegmentIDs = &datapb.IDRange{
		Begin: 1,
		End:   101,
	}
	s.task.plan.PreAllocatedLogIDs = &datapb.IDRange{
		Begin: 200,
		End:   2000,
	}

	compactionResult, err := s.task.Compact()
	s.Require().NoError(err)
	s.Require().NotNil(compactionResult)
	s.Equal(5, len(compactionResult.GetSegments()))

	var totalRows int64
	for _, segment := range compactionResult.GetSegments() {
		totalRows += segment.GetNumOfRows()
		s.EqualValues(storage.StorageV3, segment.GetStorageVersion())
		s.NotEmpty(segment.GetManifest())
	}
	s.EqualValues(10239, totalRows)
}

func (s *ClusteringCompactionTaskStorageV3Suite) initStorageV3Segments(rows int, segmentID int64) (
	inserts map[int64]*datapb.FieldBinlog,
	deltas *datapb.FieldBinlog,
	stats map[int64]*datapb.FieldBinlog,
	bm25Stats map[int64]*datapb.FieldBinlog,
	manifest string,
	size int64,
	segmentStats *datapb.Statistics,
	err error,
) {
	rootPath := paramtable.Get().LocalStorageCfg.Path.GetValue()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(rootPath))
	bfs := pkoracle.NewBloomFilterSet()

	k := metautil.JoinIDPath(CollectionID, PartitionID, segmentID)
	basePath := path.Join(rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{
		ManifestPath: manifestPath,
	}, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(int64(rows))(seg)
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().Collection().Return(CollectionID).Maybe()
	mc.EXPECT().GetSchema(mock.Anything).Return(genCollectionSchema()).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()
	mc.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
	mc.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
	}).Return().Maybe()

	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", CollectionID)
	deleteData := storage.NewDeleteData(
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(100)},
		[]uint64{tsoutil.ComposeTSByTime(getMilvusBirthday().Add(time.Second))},
	)
	pack := new(syncmgr.SyncPack).
		WithCollectionID(CollectionID).
		WithPartitionID(PartitionID).
		WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertData(genInsertData(rows, segmentID, genCollectionSchema())).
		WithDeleteData(deleteData)
	sch := genCollectionSchema()
	fields := typeutil.GetAllFieldSchemas(sch)
	columnGroups := storagecommon.SplitColumns(fields, map[int64]storagecommon.ColumnStats{}, storagecommon.NewSelectedDataTypePolicy(), storagecommon.NewRemanentShortPolicy(-1))
	bw := syncmgr.NewBulkPackWriterV3(mc, sch, cm, s.mockAlloc, packed.DefaultWriteBufferSize, 0, &indexpb.StorageConfig{
		StorageType: "local",
		RootPath:    rootPath,
	}, columnGroups, manifestPath)
	return bw.Write(context.Background(), pack)
}

func TestMixCompactionTaskStorageV3Suite(t *testing.T) {
	suite.Run(t, new(MixCompactionTaskStorageV3Suite))
}

type MixCompactionTaskStorageV3Suite struct {
	suite.Suite

	mockBinlogIO *mock_util.MockBinlogIO
	meta         *etcdpb.CollectionMeta
	task         *mixCompactionTask
}

func (s *MixCompactionTaskStorageV3Suite) SetupTest() {
	rootPath := s.T().TempDir()
	paramtable.Get().Save(paramtable.Get().CommonCfg.StorageType.Key, "local")
	paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")
	paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, rootPath)
	initcore.CleanArrowFileSystem()
	initcore.InitLocalArrowFileSystem(rootPath)

	s.mockBinlogIO = mock_util.NewMockBinlogIO(s.T())
	s.meta = genTestCollectionMeta()
	params, err := compaction.GenerateJSONParams(s.meta.GetSchema())
	if err != nil {
		panic(err)
	}

	plan := &datapb.CompactionPlan{
		PlanID: 999,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{{
			CollectionID:        CollectionID,
			SegmentID:           100,
			FieldBinlogs:        nil,
			Field2StatslogPaths: nil,
			Deltalogs:           nil,
		}},
		Type:                   datapb.CompactionType_MixCompaction,
		Schema:                 s.meta.GetSchema(),
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19531, End: math.MaxInt64},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 9530, End: 19530},
		MaxSize:                64 * 1024 * 1024,
		JsonParams:             params,
	}

	pk, err := typeutil.GetPrimaryFieldSchema(s.meta.GetSchema())
	s.Require().NoError(err)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(rootPath))
	s.task = NewMixCompactionTask(context.Background(), s.mockBinlogIO, cm, plan, compaction.GenParams(), []int64{pk.FieldID})
}

func (s *MixCompactionTaskStorageV3Suite) TearDownTest() {
	paramtable.Get().Reset(paramtable.Get().CommonCfg.StorageType.Key)
	paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
	paramtable.Get().Reset(paramtable.Get().LocalStorageCfg.Path.Key)
	initcore.CleanArrowFileSystem()
}

func (s *MixCompactionTaskStorageV3Suite) TestCompactV3ManifestSegments() {
	alloc := allocator.NewLocalAllocator(7777777, math.MaxInt64)

	s.task.plan.SegmentBinlogs = make([]*datapb.CompactionSegmentBinlogs, 0)
	for _, segmentID := range []int64{10, 11} {
		binlogs, _, _, _, manifest, _, _, err := s.initStorageV3Segments(1, segmentID, alloc)
		s.Require().NoError(err)
		s.Require().NotEmpty(manifest)

		s.task.plan.SegmentBinlogs = append(s.task.plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			CollectionID:   CollectionID,
			PartitionID:    PartitionID,
			SegmentID:      segmentID,
			FieldBinlogs:   storage.SortFieldBinlogs(binlogs),
			StorageVersion: storage.StorageV3,
			Manifest:       manifest,
		})
	}

	result, err := s.task.Compact()
	s.Require().NoError(err)
	s.Require().NotNil(result)
	s.Equal(s.task.plan.GetPlanID(), result.GetPlanID())
	s.Equal(1, len(result.GetSegments()))

	segment := result.GetSegments()[0]
	s.EqualValues(19531, segment.GetSegmentID())
	s.EqualValues(2, segment.GetNumOfRows())
	s.EqualValues(storage.StorageV3, segment.GetStorageVersion())
	s.NotEmpty(segment.GetManifest())
	s.NotEmpty(segment.GetInsertLogs())
	s.Equal(1, len(segment.GetField2StatslogPaths()))
	s.Empty(segment.GetDeltalogs())
}

func (s *MixCompactionTaskStorageV3Suite) TestMergeSortPreservesTextLobFiles() {
	paramtable.Get().Save(paramtable.Get().DataNodeCfg.UseMergeSort.Key, "true")
	paramtable.Get().Save(paramtable.Get().DataNodeCfg.TextInlineThreshold.Key, "1")
	defer paramtable.Get().Reset(paramtable.Get().DataNodeCfg.UseMergeSort.Key)
	defer paramtable.Get().Reset(paramtable.Get().DataNodeCfg.TextInlineThreshold.Key)

	schema := genTextLOBCompactionSchema()
	s.meta.Schema = schema
	s.task.plan.Schema = schema
	s.task.sortByFieldIDs = []int64{Int64Field}
	s.task.compactionParams = compaction.GenParams()

	alloc := allocator.NewLocalAllocator(7777777, math.MaxInt64)
	s.task.plan.SegmentBinlogs = make([]*datapb.CompactionSegmentBinlogs, 0, 2)

	totalSourceLobFiles := 0
	for _, segmentID := range []int64{10, 11} {
		binlogs, _, _, _, manifest, _, _, err := s.initTextLOBStorageV3Segment(2, segmentID, alloc)
		s.Require().NoError(err)
		s.Require().NotEmpty(manifest)

		lobFiles, err := packed.GetManifestLobFiles(manifest, s.task.compactionParams.StorageConfig)
		s.Require().NoError(err)
		s.Require().NotEmpty(lobFiles)
		totalSourceLobFiles += len(lobFiles)

		s.task.plan.SegmentBinlogs = append(s.task.plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			CollectionID:   CollectionID,
			PartitionID:    PartitionID,
			SegmentID:      segmentID,
			FieldBinlogs:   storage.SortFieldBinlogs(binlogs),
			Deltalogs:      []*datapb.FieldBinlog{},
			StorageVersion: storage.StorageV3,
			Manifest:       manifest,
			IsSorted:       true,
		})
	}

	result, err := s.task.Compact()
	s.Require().NoError(err)
	s.Require().NotNil(result)
	s.Require().Len(result.GetSegments(), 1)

	segment := result.GetSegments()[0]
	s.EqualValues(19531, segment.GetSegmentID())
	s.EqualValues(4, segment.GetNumOfRows())
	s.EqualValues(storage.StorageV3, segment.GetStorageVersion())
	s.NotEmpty(segment.GetManifest())
	s.True(segment.GetIsSorted())

	outputLobFiles, err := packed.GetManifestLobFiles(segment.GetManifest(), s.task.compactionParams.StorageConfig)
	s.Require().NoError(err)
	s.Len(outputLobFiles, totalSourceLobFiles)
	for _, lobFile := range outputLobFiles {
		s.EqualValues(StringField, lobFile.FieldID)
		s.Greater(lobFile.TotalRows, int64(0))
		s.Greater(lobFile.ValidRows, int64(0))
	}
}

func (s *MixCompactionTaskStorageV3Suite) initStorageV3Segments(rows int, segmentID int64, alloc allocator.Interface) (
	inserts map[int64]*datapb.FieldBinlog,
	deltas *datapb.FieldBinlog,
	stats map[int64]*datapb.FieldBinlog,
	bm25Stats map[int64]*datapb.FieldBinlog,
	manifest string,
	size int64,
	segmentStats *datapb.Statistics,
	err error,
) {
	rootPath := paramtable.Get().LocalStorageCfg.Path.GetValue()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(rootPath))
	bfs := pkoracle.NewBloomFilterSet()

	k := metautil.JoinIDPath(CollectionID, PartitionID, segmentID)
	basePath := path.Join(rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{
		ManifestPath: manifestPath,
	}, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(int64(rows))(seg)
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().Collection().Return(CollectionID).Maybe()
	mc.EXPECT().GetSchema(mock.Anything).Return(s.meta.GetSchema()).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()
	mc.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
	mc.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
	}).Return().Maybe()

	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", CollectionID)
	pack := new(syncmgr.SyncPack).
		WithCollectionID(CollectionID).
		WithPartitionID(PartitionID).
		WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertData(getInsertData(rows, segmentID, s.meta.GetSchema()))
	schema := s.meta.GetSchema()
	fields := typeutil.GetAllFieldSchemas(schema)
	columnGroups := storagecommon.SplitColumns(fields, map[int64]storagecommon.ColumnStats{}, storagecommon.NewSelectedDataTypePolicy(), storagecommon.NewRemanentShortPolicy(-1))
	bw := syncmgr.NewBulkPackWriterV3(mc, schema, cm, alloc, packed.DefaultWriteBufferSize, 0, &indexpb.StorageConfig{
		StorageType: "local",
		RootPath:    rootPath,
	}, columnGroups, manifestPath)
	return bw.Write(context.Background(), pack)
}

func (s *MixCompactionTaskStorageV3Suite) initTextLOBStorageV3Segment(rows int, segmentID int64, alloc allocator.Interface) (
	inserts map[int64]*datapb.FieldBinlog,
	deltas *datapb.FieldBinlog,
	stats map[int64]*datapb.FieldBinlog,
	bm25Stats map[int64]*datapb.FieldBinlog,
	manifest string,
	size int64,
	segmentStats *datapb.Statistics,
	err error,
) {
	rootPath := paramtable.Get().LocalStorageCfg.Path.GetValue()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(rootPath))
	bfs := pkoracle.NewBloomFilterSet()

	k := metautil.JoinIDPath(CollectionID, PartitionID, segmentID)
	basePath := path.Join(rootPath, common.SegmentInsertLogPath, k)
	manifestPath := packed.MarshalManifestPath(basePath, packed.ManifestEarliest)

	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{
		ManifestPath: manifestPath,
	}, bfs, nil, nil)
	metacache.UpdateNumOfRows(int64(rows))(seg)
	mc := metacache.NewMockMetaCache(s.T())
	mc.EXPECT().Collection().Return(CollectionID).Maybe()
	mc.EXPECT().GetSchema(mock.Anything).Return(s.meta.GetSchema()).Maybe()
	mc.EXPECT().GetSegmentByID(segmentID).Return(seg, true).Maybe()
	mc.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
	mc.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
	}).Return().Maybe()

	channelName := fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", CollectionID)
	pack := new(syncmgr.SyncPack).
		WithCollectionID(CollectionID).
		WithPartitionID(PartitionID).
		WithSegmentID(segmentID).
		WithChannelName(channelName).
		WithInsertData(genTextLOBInsertData(rows, segmentID, s.meta.GetSchema()))
	schema := s.meta.GetSchema()
	fields := typeutil.GetAllFieldSchemas(schema)
	columnGroups := storagecommon.SplitColumns(fields, map[int64]storagecommon.ColumnStats{}, storagecommon.NewSelectedDataTypePolicy(), storagecommon.NewRemanentShortPolicy(-1))
	bw := syncmgr.NewBulkPackWriterV3(mc, schema, cm, alloc, packed.DefaultWriteBufferSize, 0, &indexpb.StorageConfig{
		StorageType: "local",
		RootPath:    rootPath,
	}, columnGroups, manifestPath)
	return bw.Write(context.Background(), pack)
}

func genTextLOBCompactionSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:        "text_lob_schema",
		Description: "text_lob_schema",
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  common.RowIDField,
				Name:     "row_id",
				DataType: schemapb.DataType_Int64,
			},
			{
				FieldID:  common.TimeStampField,
				Name:     "Timestamp",
				DataType: schemapb.DataType_Int64,
			},
			{
				FieldID:      Int64Field,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
			},
			{
				FieldID:  StringField,
				Name:     "text",
				DataType: schemapb.DataType_Text,
			},
			{
				FieldID:     FloatVectorField,
				Name:        "vector",
				Description: "float_vector",
				DataType:    schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "4",
					},
				},
			},
		},
	}
}

func genTextLOBInsertData(rows int, seed int64, schema *schemapb.CollectionSchema) []*storage.InsertData {
	buf, _ := storage.NewInsertData(schema)
	ts := int64(tsoutil.ComposeTSByTime(getMilvusBirthday()))
	for i := 0; i < rows; i++ {
		pk := seed*100 + int64(i)
		_ = buf.Append(map[int64]interface{}{
			common.RowIDField:     pk,
			common.TimeStampField: ts,
			Int64Field:            pk,
			StringField:           fmt.Sprintf("segment-%d-row-%d-%s", seed, i, strings.Repeat("x", 256)),
			FloatVectorField:      []float32{float32(i), 1, 2, 3},
		})
	}
	return []*storage.InsertData{buf}
}

func newClusteringTextTask(fixture *bumpFixture) *clusteringCompactionTask {
	plan := proto.Clone(fixture.task.plan).(*datapb.CompactionPlan)
	plan.Type = datapb.CompactionType_ClusteringCompaction
	plan.ClusteringKeyField = bumpFxPKField
	plan.PreferSegmentRows, plan.MaxSegmentRows = 128, 128
	plan.AnalyzeResultPath = fixture.cfg.RootPath + "/analyze_stats/999"
	return NewClusteringCompactionTask(context.Background(), binlogio.NewBinlogIO(fixture.task.chunkManager), plan, fixture.task.compactionParams)
}

func TestClusteringTextRewriteAcrossPartitionNamespaces(t *testing.T) {
	setupBumpUTEnv(t)
	const textID = int64(105)
	const rows = 6
	fixture := buildBumpFixture(t, withRows(rows),
		withSourceFields(&schemapb.FieldSchema{FieldID: textID, Name: "text_lob", DataType: schemapb.DataType_Text}),
		withFillValue(func(i int, _ uint64, values map[int64]any) { values[textID] = bumpFxLobText(i) }),
		withTextLOBSource(textID), withLegacySourceNamespace())
	task := newClusteringTextTask(fixture)
	result, err := task.Compact()
	require.NoError(t, err)
	require.Len(t, result.Segments, 1)
	segment := result.Segments[0]
	require.EqualValues(t, rows, segment.NumOfRows)
	base, _, err := packed.UnmarshalManifestPath(segment.Manifest)
	require.NoError(t, err)
	require.Equal(t, storage.SegmentManifestBasePath(fixture.cfg.RootPath, CollectionID, PartitionID, segment.SegmentID), base)
	lobFiles, err := packed.GetManifestLobFiles(segment.Manifest, fixture.cfg)
	require.NoError(t, err)
	require.NotEmpty(t, lobFiles)
	require.NotNil(t, task.lobContext)
	require.True(t, task.lobContext.DecodeTextFromSource)
	configs, err := task.lobContext.GetSourceTextColumnConfigs(segment.Manifest)
	require.NoError(t, err)
	// StorageV3 clustering compaction does not persist RowID in the output
	// manifest; read it back with the same RowID-filtered schema production uses
	// so the absent-field-fill reader does not fail on the non-nullable RowID.
	reader, err := storage.NewTextDecodedManifestRecordReader(context.Background(), segment.Manifest, storage.FilterRowIDFromSchema(task.plan.Schema), configs,
		storage.WithVersion(storage.StorageV3), storage.WithStorageConfig(fixture.cfg))
	require.NoError(t, err)
	defer reader.Close()
	readRows := 0
	for {
		record, err := reader.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		for row := 0; row < record.Len(); row++ {
			require.EqualValues(t, readRows, record.Column(bumpFxPKField).(*array.Int64).Value(row))
			require.Equal(t, bumpFxLobText(readRows), record.Column(textID).(*array.String).Value(row))
			readRows++
		}
	}
	require.Equal(t, rows, readRows)
}

func TestClusteringTextAddedAfterAllSourceSegments(t *testing.T) {
	setupBumpUTEnv(t)
	const textID = int64(105)
	const rows = 6
	fixture := buildBumpFixture(t, withRows(rows), withLegacySourceNamespace(),
		withTargetAddedField(&schemapb.FieldSchema{FieldID: textID, Name: "added_text", DataType: schemapb.DataType_Text, Nullable: true}))
	task := newClusteringTextTask(fixture)
	task.compactionParams.BinLogMaxSize = 1 // Each source row produces a separate all-null TEXT batch.
	result, err := task.Compact()
	require.NoError(t, err)
	require.True(t, task.lobContext.DecodeTextFromSource)
	require.Len(t, result.Segments, 1)
	segment := result.Segments[0]
	require.EqualValues(t, rows, segment.NumOfRows)
	configs, err := task.lobContext.GetSourceTextColumnConfigs(segment.Manifest)
	require.NoError(t, err)
	// V3 output has no persisted RowID; read with the RowID-filtered schema
	// production uses (see note in the sibling text test above).
	reader, err := storage.NewTextDecodedManifestRecordReader(context.Background(), segment.Manifest, storage.FilterRowIDFromSchema(task.plan.Schema), configs,
		storage.WithVersion(storage.StorageV3), storage.WithStorageConfig(fixture.cfg))
	require.NoError(t, err)
	defer reader.Close()
	readRows := 0
	for {
		record, err := reader.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		require.Equal(t, record.Len(), record.Column(textID).NullN())
		for row := 0; row < record.Len(); row++ {
			require.EqualValues(t, readRows, record.Column(bumpFxPKField).(*array.Int64).Value(row))
			readRows++
		}
	}
	require.Equal(t, rows, readRows)
}
