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
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestClusteringCompactionTaskStorageV2Suite(t *testing.T) {
	suite.Run(t, new(ClusteringCompactionTaskStorageV2Suite))
}

type ClusteringCompactionTaskStorageV2Suite struct {
	ClusteringCompactionTaskSuite
}

func (s *ClusteringCompactionTaskStorageV2Suite) SetupTest() {
	s.setupTest()
	s.task.compactionParams = compaction.GenParams()
}

func (s *ClusteringCompactionTaskStorageV2Suite) TearDownTest() {
	localStoragePath := paramtable.Get().LocalStorageCfg.Path.GetValue()
	os.RemoveAll(filepath.Join(localStoragePath, "insert_log"))
	os.RemoveAll(filepath.Join(localStoragePath, "delta_log"))
	os.RemoveAll(filepath.Join(localStoragePath, "stats_log"))
	s.ClusteringCompactionTaskSuite.TearDownTest()
}

func (s *ClusteringCompactionTaskStorageV2Suite) TestScalarCompactionNormal() {
	s.preparScalarCompactionNormalTask()
	compactionResult, err := s.task.Compact()
	s.Require().NoError(err)
	s.Equal(len(compactionResult.GetSegments()), len(compactionResult.GetSegments()))

	for i := 0; i < len(compactionResult.GetSegments()); i++ {
		seg := compactionResult.GetSegments()[i]
		s.EqualValues(3, len(seg.InsertLogs))
	}

	s.EqualValues(10239,
		lo.SumBy(compactionResult.GetSegments(), func(seg *datapb.CompactionSegment) int64 {
			return seg.GetNumOfRows()
		}),
	)
}

func (s *ClusteringCompactionTaskStorageV2Suite) TestScalarCompactionNormal_V2ToV2Format() {
	var segmentID int64 = 1001

	fBinlogs, deltalogs, _, _, _, _, _, err := s.initStorageV2Segments(10240, segmentID)
	s.NoError(err)

	dblobs, err := getInt64DeltaBlobs(
		1,
		[]int64{100},
		[]uint64{tsoutil.ComposeTSByTime(getMilvusBirthday().Add(time.Second))},
	)
	s.Require().NoError(err)
	s.mockBinlogIO.EXPECT().Download(mock.Anything, []string{deltalogs.GetBinlogs()[0].GetLogPath()}).
		Return([][]byte{dblobs.GetValue()}, nil).Once()

	s.task.plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{
		{
			CollectionID:   1,
			SegmentID:      segmentID,
			FieldBinlogs:   storage.SortFieldBinlogs(fBinlogs),
			Deltalogs:      []*datapb.FieldBinlog{deltalogs},
			StorageVersion: storage.StorageV2,
		},
	}

	s.task.plan.Schema = genCollectionSchema()
	s.task.plan.ClusteringKeyField = 100
	s.task.plan.PreferSegmentRows = 2048
	s.task.plan.MaxSegmentRows = 2048
	s.task.plan.MaxSize = 1024 * 1024 * 1024 // max segment size = 1GB, we won't touch this value
	s.task.plan.PreAllocatedSegmentIDs = &datapb.IDRange{
		Begin: 1,
		End:   101,
	}
	s.task.plan.PreAllocatedLogIDs = &datapb.IDRange{
		Begin: 200,
		End:   2000,
	}

	compactionResultV2, err := s.task.Compact()
	s.Require().NoError(err)
	s.Equal(5, len(s.task.clusterBuffers))
	s.Equal(5, len(compactionResultV2.GetSegments()))

	totalRowNum := int64(0)
	statsRowNum := int64(0)
	for _, seg := range compactionResultV2.GetSegments() {
		s.Equal(3, len(seg.GetInsertLogs()))
		s.Equal(1, len(seg.GetField2StatslogPaths()))
		totalRowNum += seg.GetNumOfRows()
		statsRowNum += seg.GetField2StatslogPaths()[0].GetBinlogs()[0].GetEntriesNum()
	}
	s.Equal(totalRowNum, statsRowNum)
	s.EqualValues(10239,
		lo.SumBy(compactionResultV2.GetSegments(), func(seg *datapb.CompactionSegment) int64 {
			return seg.GetNumOfRows()
		}),
	)
}

func (s *ClusteringCompactionTaskStorageV2Suite) TestCompactionWithBM25Function() {
	// 8 + 8 + 8 + 7 + 8 = 39
	// 39*1024 = 39936
	// plus buffer on null bitsets etc., let's make it 45000
	// writer will automatically flush after 1024 rows.
	paramtable.Get().Save(paramtable.Get().DataNodeCfg.BinLogMaxSize.Key, "45000")
	defer paramtable.Get().Reset(paramtable.Get().DataNodeCfg.BinLogMaxSize.Key)
	s.task.compactionParams = compaction.GenParams()
	s.prepareCompactionWithBM25FunctionTask()
	compactionResult, err := s.task.Compact()
	s.Require().NoError(err)

	s.Equal(5, len(compactionResult.GetSegments()))

	for i := 0; i < len(compactionResult.GetSegments()); i++ {
		seg := compactionResult.GetSegments()[i]
		s.Equal(3, len(seg.InsertLogs))
		s.Equal(1, len(seg.Bm25Logs))
	}
}

func (s *ClusteringCompactionTaskStorageV2Suite) TestScalarCompactionNormalByMemoryLimit() {
	s.prepareScalarCompactionNormalByMemoryLimit()
	// 8+8+8+4+7+4*4=51
	// 51*1024 = 52224
	// writer will automatically flush after 1024 rows.
	// if you expect 2 buffers by memory limit and memory limit is 32m than buffer size should be 16m
	paramtable.Get().Save(paramtable.Get().DataNodeCfg.BinLogMaxSize.Key, "16777216")
	defer paramtable.Get().Reset(paramtable.Get().DataNodeCfg.BinLogMaxSize.Key)
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.ClusteringCompactionPreferSegmentSizeRatio.Key, "1")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.ClusteringCompactionPreferSegmentSizeRatio.Key)
	s.task.compactionParams = compaction.GenParams()

	compactionResult, err := s.task.Compact()
	s.Require().NoError(err)
	s.Equal(2, len(s.task.clusterBuffers))
	s.Equal(2, len(compactionResult.GetSegments()))
	segment := compactionResult.GetSegments()[0]
	s.Equal(3, len(segment.InsertLogs))
	s.Equal(1, len(segment.Field2StatslogPaths))
}

func (s *ClusteringCompactionTaskStorageV2Suite) initStorageV2Segments(rows int, segmentID int64) (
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
	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{}, bfs, nil, metacache.NewEmptySegmentStats())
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
	deleteData := storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(100)}, []uint64{tsoutil.ComposeTSByTime(getMilvusBirthday().Add(time.Second))})
	pack := new(syncmgr.SyncPack).WithCollectionID(CollectionID).WithPartitionID(PartitionID).WithSegmentID(segmentID).WithChannelName(channelName).WithInsertData(genInsertData(rows, segmentID, genCollectionSchema())).WithDeleteData(deleteData)
	sch := genCollectionSchema()
	fields := typeutil.GetAllFieldSchemas(sch)
	columnGroups := storagecommon.SplitColumns(fields, map[int64]storagecommon.ColumnStats{}, storagecommon.NewSelectedDataTypePolicy(), storagecommon.NewRemanentShortPolicy(-1))
	bw := syncmgr.NewBulkPackWriterV2(mc, sch, cm, s.mockAlloc, packed.DefaultWriteBufferSize, 0, &indexpb.StorageConfig{
		StorageType: "local",
		RootPath:    rootPath,
	}, columnGroups)
	return bw.Write(context.Background(), pack)
}

func genInsertData(size int, seed int64, schema *schemapb.CollectionSchema) []*storage.InsertData {
	buf, _ := storage.NewInsertData(schema)
	for i := 0; i < size; i++ {
		buf.Append(genRow(int64(i)))
	}
	return []*storage.InsertData{buf}
}

// Force the native writer to retain submitted Records so this test isolates
// FlushChunk behavior. This fixture does not measure production peak memory.
func TestClusteringFlushChunkRetainsNativeWriterBuffers(t *testing.T) {
	schema := clusteringWideSchema()
	task := &clusteringCompactionTask{memoryLimit: 1 << 20, flushPool: conc.NewPool[any](1)}
	defer task.flushPool.Release()
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	for i := 0; i < 4; i++ {
		buffer, _ := newClusteringTestBuffer(t, schema, 64<<10, storage.StorageV2, storage.WithBufferSize(8<<20))
		buffer.id = i
		// Install tracking only while constructing the output builders. They
		// retain the allocator; input records and other writers are untracked.
		// Keep this test sequential, with no concurrent DefaultAllocator users.
		func() {
			original := memory.DefaultAllocator
			defer func() { memory.DefaultAllocator = original }()
			memory.DefaultAllocator = alloc
			buffer.builder = storage.NewRecordBuilder(schema)
		}()
		task.clusterBuffers = append(task.clusterBuffers, buffer)
	}
	for bucket, buffer := range task.clusterBuffers {
		record := clusteringTestRecord(t, schema, bucket*64, 64)
		for row := 0; row < record.Len(); row++ {
			require.NoError(t, buffer.WriteRecord(record, row))
		}
		record.Release()
		require.NoError(t, buffer.FlushChunk())
		require.Zero(t, buffer.builder.GetRowNum())
	}
	before := alloc.CurrentAlloc()
	require.Greater(t, before, int(task.memoryLimit), "tracked output buffers alone exceed the task budget")
	require.NoError(t, task.flushLargestBuffers(context.Background()))
	require.Equal(t, before, alloc.CurrentAlloc(), "V2 FlushChunk has not freed the submitted Arrow buffers")
	t.Logf("forced writer buffering: limit=%d retained Arrow bytes=%d buckets=%d builderBytes=%d writerBytes=%d",
		task.memoryLimit, before, len(task.clusterBuffers), task.clusterBuffers[0].writer.binLogMaxSize/2, 8<<20)
	for bucket, buffer := range task.clusterBuffers {
		require.NoError(t, buffer.Close())
		segments := buffer.GetCompactionSegments()
		require.Len(t, segments, 1)
		require.EqualValues(t, 64, segments[0].NumOfRows)
		reader, err := storage.NewBinlogRecordReader(context.Background(), segments[0].InsertLogs, schema,
			storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(buffer.writer.params.StorageConfig))
		require.NoError(t, err)
		rowID := bucket * 64
		for {
			record, err := reader.Next()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			for row := 0; row < record.Len(); row++ {
				require.EqualValues(t, rowID, record.Column(100).(*array.Int64).Value(row))
				vector := record.Column(103).(*array.FixedSizeBinary).Value(row)
				for dim := 0; dim < 2048; dim++ {
					require.Equal(t, float32(rowID+dim), math.Float32frombits(binary.LittleEndian.Uint32(vector[dim*4:])))
				}
				rowID++
			}
		}
		reader.Close()
		require.Equal(t, (bucket+1)*64, rowID)
	}
	alloc.AssertSize(t, 0)
}

func (s *ClusteringCompactionTaskStorageV2Suite) TestVectorCompactionNormal() {
	var segmentID int64 = 1001
	rows := 10240
	fBinlogs, deltalogs, _, _, _, _, _, err := s.initStorageV2Segments(rows, segmentID)
	s.NoError(err)

	dblobs, err := getInt64DeltaBlobs(
		1,
		[]int64{100},
		[]uint64{tsoutil.ComposeTSByTime(getMilvusBirthday().Add(time.Second))},
	)
	s.Require().NoError(err)

	s.task.plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{
		{
			CollectionID:   CollectionID,
			PartitionID:    PartitionID,
			SegmentID:      segmentID,
			FieldBinlogs:   storage.SortFieldBinlogs(fBinlogs),
			Deltalogs:      []*datapb.FieldBinlog{deltalogs},
			StorageVersion: storage.StorageV2,
		},
	}

	s.task.plan.Schema = genCollectionSchema()
	s.task.plan.PreferSegmentRows = 2048
	s.task.plan.MaxSegmentRows = 2048
	s.task.plan.MaxSize = 1024 * 1024 * 1024 // max segment size = 1GB, we won't touch this value
	s.task.plan.PreAllocatedSegmentIDs = &datapb.IDRange{
		Begin: 1,
		End:   101,
	}
	s.task.plan.PreAllocatedLogIDs = &datapb.IDRange{
		Begin: 200,
		End:   2000,
	}
	err = s.prepareVectorAnalysis(3, []int64{segmentID}, []int64{int64(rows)})
	s.mockBinlogIO.EXPECT().Download(mock.Anything, []string{deltalogs.GetBinlogs()[0].GetLogPath()}).
		Return([][]byte{dblobs.GetValue()}, nil).Once()

	s.Require().NoError(err)
	// 8+8+8+4+7+4*4=51
	// 51*1024 = 52224
	// writer will automatically flush after 1024 rows.
	paramtable.Get().Save(paramtable.Get().DataNodeCfg.BinLogMaxSize.Key, "60000")
	defer paramtable.Get().Reset(paramtable.Get().DataNodeCfg.BinLogMaxSize.Key)
	s.task.compactionParams = compaction.GenParams()

	compactionResult, err := s.task.Compact()
	s.Require().NoError(err)
	s.Equal(3, len(s.task.clusterBuffers))
	s.Equal(3, len(compactionResult.GetSegments()))
	// Every row except the one deleted pk must reach an output segment. Rows still buffered
	// in the cluster writers (batchSize > 1) are written when the writers close.
	var outputRows int64
	for _, seg := range compactionResult.GetSegments() {
		outputRows += seg.GetNumOfRows()
	}
	s.Equal(int64(rows-1), outputRows)
}
