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
	"path"
	"sync"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/flushcommon/mock_util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestLevelZeroCompactionTaskSuite(t *testing.T) {
	suite.Run(t, new(LevelZeroCompactionTaskSuite))
}

type LevelZeroCompactionTaskSuite struct {
	suite.Suite

	mockBinlogIO *mock_util.MockBinlogIO
	task         *LevelZeroCompactionTask

	dData *storage.DeleteData
}

type l0TestRecordWriter struct {
	writes, closes     int
	writeErr, closeErr error
	onClose            func()
}

func (w *l0TestRecordWriter) Write(storage.Record) error {
	w.writes++
	return w.writeErr
}

func (w *l0TestRecordWriter) GetWrittenUncompressed() uint64 {
	return 128
}

func (w *l0TestRecordWriter) GetColumnGroupWrittenCompressed(group typeutil.UniqueID) uint64 {
	if group == 0 && w.closes == 1 {
		return 72
	}
	return 0
}

func (w *l0TestRecordWriter) Close() error {
	w.closes++
	if w.onClose != nil {
		w.onClose()
	}
	return w.closeErr
}

func (s *LevelZeroCompactionTaskSuite) SetupTest() {
	paramtable.Init()
	pathCfg := &paramtable.Get().LocalStorageCfg.Path
	old := pathCfg.SwapTempValue(s.T().TempDir())
	s.T().Cleanup(func() { pathCfg.SwapTempValue(old) })
	s.mockBinlogIO = mock_util.NewMockBinlogIO(s.T())
	// plan of the task is unset
	plan := &datapb.CompactionPlan{
		PreAllocatedLogIDs: &datapb.IDRange{
			Begin: 200,
			End:   2000,
		},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
			},
		},
	}
	s.task = NewLevelZeroCompactionTask(context.Background(), s.mockBinlogIO, nil, plan, compaction.GenParams())
	s.task.compactionParams = compaction.GenParams()

	s.dData = storage.NewDeleteData([]storage.PrimaryKey{
		storage.NewInt64PrimaryKey(1),
		storage.NewInt64PrimaryKey(2),
		storage.NewInt64PrimaryKey(3),
	}, []typeutil.Timestamp{20000, 20001, 20002})

	dataCodec := storage.NewDeleteCodec()
	blob, err := dataCodec.Serialize(0, 0, 0, s.dData)
	s.Require().NoError(err)

	// Different targets can finish uploading in parallel.
	var uploadedData sync.Map
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, kvs map[string][]byte) error {
			for k, v := range kvs {
				uploadedData.Store(k, v)
			}
			return nil
		}).Maybe()

	// Mock Download to return uploaded data or original data
	s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, paths []string) ([][]byte, error) {
			result := make([][]byte, 0, len(paths))
			for _, path := range paths {
				if data, ok := uploadedData.Load(path); ok {
					result = append(result, data.([]byte))
				} else {
					// Return original data for paths not found
					result = append(result, blob.GetValue())
				}
			}
			return result, nil
		}).Maybe()
}

func (s *LevelZeroCompactionTaskSuite) TestProcessUploadByCheckFail() {
	plan := &datapb.CompactionPlan{
		PlanID: 19530,
		Type:   datapb.CompactionType_Level0DeleteCompaction,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{
				SegmentID: 100, Level: datapb.SegmentLevel_L0, Deltalogs: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{LogPath: "a/b/c1", LogSize: 100},
							{LogPath: "a/b/c2", LogSize: 100},
							{LogPath: "a/b/c3", LogSize: 100},
							{LogPath: "a/b/c4", LogSize: 100},
						},
					},
				},
			},
			{SegmentID: 200, Level: datapb.SegmentLevel_L1, Field2StatslogPaths: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{LogID: 9999, LogSize: 100},
					},
				},
			}},
		},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
			},
		},
	}

	s.task.plan = plan
	s.task.tr = timerecord.NewTimeRecorder("test")

	data := &storage.Int64FieldData{
		Data: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9},
	}
	sw := &storage.StatsWriter{}
	err := sw.GenerateByData(common.RowIDField, schemapb.DataType_Int64, data)
	s.NoError(err)
	cm := mocks.NewChunkManager(s.T())
	cm.EXPECT().MultiRead(mock.Anything, mock.Anything).Return([][]byte{sw.GetBuffer()}, nil)
	s.task.cm = cm

	mockAlloc := allocator.NewMockAllocator(s.T())
	mockAlloc.EXPECT().AllocOne().Return(0, errors.New("mock alloc err"))
	s.task.allocator = mockAlloc

	targetSegments := lo.Filter(plan.SegmentBinlogs, func(s *datapb.CompactionSegmentBinlogs, _ int) bool {
		return s.Level == datapb.SegmentLevel_L1
	})
	l0Segments := []*datapb.CompactionSegmentBinlogs{
		{
			SegmentID: 100,
			Level:     datapb.SegmentLevel_L0,
			Deltalogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{LogPath: "a/b/c1", LogSize: 100},
					},
				},
			},
		},
	}

	segments, err := s.task.process(context.Background(), 2, targetSegments, l0Segments)
	s.Error(err)
	s.Empty(segments)
}

func (s *LevelZeroCompactionTaskSuite) TestCompactLinear() {
	plan := &datapb.CompactionPlan{
		PlanID: 19530,
		Type:   datapb.CompactionType_Level0DeleteCompaction,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{
				CollectionID: 1,
				SegmentID:    100, Level: datapb.SegmentLevel_L0, Deltalogs: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{LogPath: "a/b/c1", LogSize: 100},
							{LogPath: "a/b/c2", LogSize: 100},
							{LogPath: "a/b/c3", LogSize: 100},
							{LogPath: "a/b/c4", LogSize: 100},
						},
					},
				},
			},
			{
				CollectionID: 1,
				SegmentID:    101, Level: datapb.SegmentLevel_L0, Deltalogs: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{LogPath: "a/d/c1", LogSize: 100},
							{LogPath: "a/d/c2", LogSize: 100},
							{LogPath: "a/d/c3", LogSize: 100},
							{LogPath: "a/d/c4", LogSize: 100},
						},
					},
				},
			},
			{
				CollectionID: 1,
				SegmentID:    200, Level: datapb.SegmentLevel_L1, Field2StatslogPaths: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{LogID: 9999, LogSize: 100},
						},
					},
				},
			},
			{
				CollectionID: 1,
				SegmentID:    201, Level: datapb.SegmentLevel_L1, Field2StatslogPaths: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{LogID: 9999, LogSize: 100},
						},
					},
				},
			},
		},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
			},
		},
		PreAllocatedLogIDs: &datapb.IDRange{Begin: 11111, End: 21111},
	}

	s.task.plan = plan
	s.task.tr = timerecord.NewTimeRecorder("test")

	data := &storage.Int64FieldData{
		Data: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9},
	}
	sw := &storage.StatsWriter{}
	err := sw.GenerateByData(common.RowIDField, schemapb.DataType_Int64, data)
	s.NoError(err)
	cm := mocks.NewChunkManager(s.T())
	cm.EXPECT().MultiRead(mock.Anything, mock.Anything).Return([][]byte{sw.GetBuffer()}, nil)
	s.task.cm = cm

	s.Require().Equal(plan.GetPlanID(), s.task.GetPlanID())
	s.Require().Equal(plan.GetChannel(), s.task.GetChannelName())
	s.Require().EqualValues(1, s.task.GetCollection())

	l0Segments := lo.Filter(s.task.plan.GetSegmentBinlogs(), func(s *datapb.CompactionSegmentBinlogs, _ int) bool {
		return s.Level == datapb.SegmentLevel_L0
	})

	targetSegments := lo.Filter(s.task.plan.GetSegmentBinlogs(), func(s *datapb.CompactionSegmentBinlogs, _ int) bool {
		return s.Level == datapb.SegmentLevel_L1
	})

	segments, err := s.task.process(context.Background(), 1, targetSegments, l0Segments)
	s.NoError(err)
	s.NotEmpty(segments)
	s.Equal(2, len(segments))
	s.ElementsMatch([]int64{200, 201},
		lo.Map(segments, func(seg *datapb.CompactionSegment, _ int) int64 {
			return seg.GetSegmentID()
		}))
	for _, segment := range segments {
		s.NotNil(segment.GetDeltalogs())
	}

	mlog.Info(context.TODO(), "test segment results", mlog.Any("result", segments))
}

func (s *LevelZeroCompactionTaskSuite) TestCompactBatch() {
	plan := &datapb.CompactionPlan{
		PlanID: 19530,
		Type:   datapb.CompactionType_Level0DeleteCompaction,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{
				SegmentID: 100, Level: datapb.SegmentLevel_L0, Deltalogs: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{LogPath: "a/b/c1", LogSize: 100},
							{LogPath: "a/b/c2", LogSize: 100},
							{LogPath: "a/b/c3", LogSize: 100},
							{LogPath: "a/b/c4", LogSize: 100},
						},
					},
				},
			},
			{
				SegmentID: 101, Level: datapb.SegmentLevel_L0, Deltalogs: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{LogPath: "a/d/c1", LogSize: 100},
							{LogPath: "a/d/c2", LogSize: 100},
							{LogPath: "a/d/c3", LogSize: 100},
							{LogPath: "a/d/c4", LogSize: 100},
						},
					},
				},
			},
			{SegmentID: 200, Level: datapb.SegmentLevel_L1, Field2StatslogPaths: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{LogID: 9999, LogSize: 100},
					},
				},
			}},
			{SegmentID: 201, Level: datapb.SegmentLevel_L1, Field2StatslogPaths: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{LogID: 9999, LogSize: 100},
					},
				},
			}},
		},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
			},
		},
		PreAllocatedLogIDs: &datapb.IDRange{Begin: 11111, End: 21111},
	}

	s.task.plan = plan
	s.task.tr = timerecord.NewTimeRecorder("test")

	data := &storage.Int64FieldData{
		Data: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9},
	}
	sw := &storage.StatsWriter{}
	err := sw.GenerateByData(common.RowIDField, schemapb.DataType_Int64, data)
	s.NoError(err)
	cm := mocks.NewChunkManager(s.T())
	cm.EXPECT().MultiRead(mock.Anything, mock.Anything).Return([][]byte{sw.GetBuffer()}, nil)
	s.task.cm = cm

	l0Segments := lo.Filter(s.task.plan.GetSegmentBinlogs(), func(s *datapb.CompactionSegmentBinlogs, _ int) bool {
		return s.Level == datapb.SegmentLevel_L0
	})

	targetSegments := lo.Filter(s.task.plan.GetSegmentBinlogs(), func(s *datapb.CompactionSegmentBinlogs, _ int) bool {
		return s.Level == datapb.SegmentLevel_L1
	})

	segments, err := s.task.process(context.TODO(), 2, targetSegments, l0Segments)
	s.NoError(err)
	s.NotEmpty(segments)
	s.Equal(2, len(segments))
	s.ElementsMatch([]int64{200, 201},
		lo.Map(segments, func(seg *datapb.CompactionSegment, _ int) int64 {
			return seg.GetSegmentID()
		}))
	for _, segment := range segments {
		s.NotNil(segment.GetDeltalogs())
	}

	mlog.Info(context.TODO(), "test segment results", mlog.Any("result", segments))
}

func (s *LevelZeroCompactionTaskSuite) TestAggregateDeleteReadBuffer() {
	s.task.plan.PluginContext = []*commonpb.KeyValuePair{{Key: hookutil.CipherConfigUnsafeEZK, Value: "7:AQID"}}
	s.task.plan.ReadBasisBytes = 16 << 20
	s.task.plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{
		{CollectionID: 42, Level: datapb.SegmentLevel_L0, Manifest: "first"},
		{CollectionID: 42, Level: datapb.SegmentLevel_L0, Manifest: "second"},
		{CollectionID: 42, Level: datapb.SegmentLevel_L1, SegmentID: 1},
	}
	bfs := mockey.Mock((*LevelZeroCompactionTask).loadBF).Return(map[int64]*pkoracle.BloomFilterSet{}, nil).Build()
	defer bfs.UnPatch()
	logs := []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "delta", EntriesNum: 1}}}}
	manifest := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return(logs, nil).Build()
	defer manifest.UnPatch()
	// Both manifests feed one reader with a common delete input basis.
	stop := errors.New("stop at aggregate reader")
	patch := mockey.Mock(packed.NewFFIPackedReaderWithFragments).To(func(
		_ []string, _ string, fragments []packed.Fragment, _ *arrow.Schema, _ []string, size int64,
		_ *indexpb.StorageConfig, plugin *indexcgopb.StoragePluginContext, _ packed.ExternalSpecContext,
	) (*packed.FFIPackedReader, error) {
		s.Equal(&indexcgopb.StoragePluginContext{CollectionId: 42, EncryptionZoneId: 7, EncryptionKey: "AQID"}, plugin)
		s.Len(fragments, 2)
		s.Equal(taskcost.NewBudget(16<<20).ReadBatchBytes(1), size)
		return nil, stop
	}).Build()
	defer patch.UnPatch()
	_, err := s.task.Compact()
	s.ErrorIs(err, stop)
}

func (s *LevelZeroCompactionTaskSuite) scanDeletes(_ schemapb.DataType, visit func(*storage.DeleteBatch) error) error {
	for i := range s.dData.Pks {
		if err := visit(&storage.DeleteBatch{Pks: s.dData.Pks[i : i+1], Tss: s.dData.Tss[i : i+1]}); err != nil {
			return err
		}
	}
	return nil
}

func (s *LevelZeroCompactionTaskSuite) TestSplitAndWrite() {
	// A 32-byte share stages each 24-byte hit separately. The first two
	// targets receive two pieces each, the third receives only one.
	targets := []*datapb.CompactionSegmentBinlogs{{SegmentID: 100}, {SegmentID: 101}, {SegmentID: 102}}
	hits := map[int64][]int64{100: {1, 3}, 101: {1, 3}, 102: {3}}
	filters := make(map[int64]*pkoracle.BloomFilterSet)
	for id, keys := range hits {
		bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
		s.Require().NoError(bf.UpdatePKRange(&storage.Int64FieldData{Data: keys}))
		filters[id] = bf
	}

	ctx := s.T().Context()
	segments, err := s.task.splitAndWrite(ctx, s.scanDeletes, filters, taskcost.NewBudget(192), targets)
	s.Require().NoError(err)
	s.Require().Len(segments, len(targets))
	s.mockBinlogIO.AssertNumberOfCalls(s.T(), "Upload", len(targets))
	for i, segment := range segments {
		id := targets[i].GetSegmentID()
		s.Require().Equal(id, segment.GetSegmentID())
		keys := hits[id]
		s.Require().Len(segment.GetDeltalogs(), 1)
		logs := segment.GetDeltalogs()[0].GetBinlogs()
		s.Require().Len(logs, 1)
		log := logs[0]
		s.EqualValues(len(keys), segment.GetNumOfRows())
		s.EqualValues(1, segment.GetStats().GetDeltaBinlogCount())
		s.EqualValues(len(keys), segment.GetStats().GetDeleteNumRows())
		s.EqualValues(len(keys), log.GetEntriesNum())
		s.Equal(s.dData.Tss[keys[0]-1], log.GetTimestampFrom())
		s.Equal(s.dData.Tss[keys[len(keys)-1]-1], log.GetTimestampTo())

		s.Require().NotEmpty(log.GetLogPath())
		blobs, err := s.task.Download(ctx, []string{log.GetLogPath()})
		s.Require().NoError(err)
		s.Require().Len(blobs, 1)
		s.EqualValues(len(blobs[0]), log.GetLogSize())
		_, _, data, err := storage.NewDeleteCodec().Deserialize([]*storage.Blob{{Value: blobs[0]}})
		s.Require().NoError(err)
		s.Require().EqualValues(len(keys), data.DeleteRowCount())
		for j, key := range keys {
			s.Equal(key, data.DeletePks().Get(j).GetValue())
			s.Equal(s.dData.Tss[key-1], data.DeleteTimestamps()[j])
		}
	}
}

func (s *LevelZeroCompactionTaskSuite) TestSplitAndWriteAllocationFailure() {
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	s.Require().NoError(bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1, 3}}))
	// Both pieces for the first target use the same ID. Only opening the
	// second target can fail, after the first upload has finished.
	s.task.allocator = allocator.NewLocalAllocator(200, 201)
	results, err := s.task.splitAndWrite(s.T().Context(), s.scanDeletes,
		map[int64]*pkoracle.BloomFilterSet{100: bf, 101: bf}, taskcost.NewBudget(128),
		[]*datapb.CompactionSegmentBinlogs{{SegmentID: 100}, {SegmentID: 101}})
	s.True(allocator.IsIDExhausted(err))
	s.Empty(results)
	s.mockBinlogIO.AssertNumberOfCalls(s.T(), "Upload", 1)
}

func (s *LevelZeroCompactionTaskSuite) TestSplitAndWriteV3ReturnsDeltaSummaryWithoutManifestCommit() {
	// Each 24-byte hit fits the 32-byte share alone. Replay must keep one
	// packed log open across the two batches.
	basePath := path.Join(s.T().TempDir(), "insert_log/1/10/100")
	oldManifest := packed.MarshalManifestPath(basePath, 7)

	s.task.plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{{
		SegmentID:      100,
		CollectionID:   1,
		PartitionID:    10,
		Level:          datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
		Manifest:       oldManifest,
	}}

	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1, 3}})

	writer := &l0TestRecordWriter{}
	patchWriter := mockey.Mock(storage.NewDeltalogWriter).To(
		func(ctx context.Context, collectionID, partitionID, segmentID, logID typeutil.UniqueID, pkType schemapb.DataType, deltalogPath string, option ...storage.RwOption) (storage.RecordWriter, error) {
			s.Equal(path.Join(basePath, "_delta", "200"), deltalogPath)
			return writer, nil
		},
	).Build()
	defer patchWriter.UnPatch()

	patchManifest := mockey.Mock(packed.AddDeltaLogsToManifestOverwrite).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			return "", errors.New("DataNode must not commit V3 L0 manifest")
		},
	).Build()
	defer patchManifest.UnPatch()

	segments, err := s.task.splitAndWrite(context.Background(), s.scanDeletes, map[int64]*pkoracle.BloomFilterSet{100: bf}, taskcost.NewBudget(64), s.task.plan.GetSegmentBinlogs())
	s.NoError(err)
	s.Require().Len(segments, 1)
	s.Empty(segments[0].GetManifest())
	s.Nil(segments[0].GetManifestDelta(), "an older coordinator did not opt in")
	s.Require().Len(segments[0].GetDeltalogs(), 1)
	s.Require().Len(segments[0].GetDeltalogs()[0].GetBinlogs(), 1)
	s.NotZero(segments[0].GetDeltalogs()[0].GetBinlogs()[0].GetLogID())
	s.EqualValues(2, segments[0].GetDeltalogs()[0].GetBinlogs()[0].GetEntriesNum())
	log := segments[0].GetDeltalogs()[0].GetBinlogs()[0]
	s.Equal(path.Join(basePath, "_delta", "200"), log.GetLogPath())
	s.EqualValues(72, log.GetLogSize())
	s.EqualValues(128, log.GetMemorySize())
	s.EqualValues(20000, log.GetTimestampFrom())
	s.EqualValues(20002, log.GetTimestampTo())
	s.Equal(2, writer.writes)
	s.Equal(1, writer.closes)
}

func (s *LevelZeroCompactionTaskSuite) TestDirectDeletesKeepOneLegacyLogAcrossBuffers() {
	target := &l0Target{
		input:  &datapb.CompactionSegmentBinlogs{SegmentID: 100},
		result: &datapb.CompactionSegment{},
	}
	s.task.allocator = allocator.NewLocalAllocator(200, 201)
	batch := &storage.DeleteBatch{Pks: s.dData.Pks, Tss: s.dData.Tss}
	// A single PK and timestamp fill the share. Only one log ID is available.
	s.Require().NoError(s.task.writeDirectDeletes(s.T().Context(), target, schemapb.DataType_Int64, batch, []int{2, 0, 1}, 24))
	s.mockBinlogIO.AssertNumberOfCalls(s.T(), "Upload", 0)
	s.Require().NoError(target.finish())
	s.mockBinlogIO.AssertNumberOfCalls(s.T(), "Upload", 1)
	logs := target.result.Deltalogs[0].Binlogs
	s.Require().Len(logs, 1)
	s.EqualValues(3, logs[0].EntriesNum)
	s.EqualValues(20000, logs[0].TimestampFrom)
	s.EqualValues(20002, logs[0].TimestampTo)
	s.EqualValues(3, target.result.NumOfRows)
}

func (s *LevelZeroCompactionTaskSuite) TestDirectDeletesDiscardLegacyLogOnScanFailure() {
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	s.Require().NoError(bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1, 3}}))
	scanErr := errors.New("failed to read next delete batch")
	scan := func(pkType schemapb.DataType, visit func(*storage.DeleteBatch) error) error {
		if err := s.scanDeletes(pkType, visit); err != nil {
			return err
		}
		return scanErr
	}
	results, err := s.task.splitAndWrite(s.T().Context(), scan,
		map[int64]*pkoracle.BloomFilterSet{100: bf}, taskcost.NewBudget(64<<20),
		[]*datapb.CompactionSegmentBinlogs{{SegmentID: 100}})
	s.ErrorIs(err, scanErr)
	s.Empty(results)
	s.mockBinlogIO.AssertNumberOfCalls(s.T(), "Upload", 0)
}

func (s *LevelZeroCompactionTaskSuite) TestPackedTargetStreamsAtWriterThreshold() {
	targets := []*datapb.CompactionSegmentBinlogs{{SegmentID: 100, Manifest: packed.MarshalManifestPath(s.T().TempDir(), 1)}}
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1, 3}})
	writer := &l0TestRecordWriter{}
	patch := mockey.Mock(storage.NewDeltalogWriter).Return(writer, nil).Build()
	defer patch.UnPatch()
	scan := func(pkType schemapb.DataType, visit func(*storage.DeleteBatch) error) error {
		err := s.scanDeletes(pkType, visit)
		s.Equal(2, writer.writes)
		s.Zero(writer.closes)
		return err
	}
	segments, err := s.task.splitAndWrite(s.T().Context(), scan, map[int64]*pkoracle.BloomFilterSet{100: bf}, taskcost.NewBudget(64<<20), targets)
	s.Require().NoError(err)
	s.Require().Len(segments, 1)
	s.EqualValues(2, segments[0].GetNumOfRows())
	s.Equal(1, writer.closes)
	s.NoDirExists(storage.OutputSpillRoot())
}

func (s *LevelZeroCompactionTaskSuite) TestSplitAndWriteClosesOnFailure() {
	basePath := s.T().TempDir()
	targets := []*datapb.CompactionSegmentBinlogs{{SegmentID: 100, Manifest: packed.MarshalManifestPath(basePath, 1)}}
	cm := mocks.NewChunkManager(s.T())
	cm.EXPECT().MultiRemove(mock.Anything, []string{path.Join(basePath, "_delta", "200")}).Return(errors.New("remove failed")).Once()
	s.task.cm = cm
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1, 3}})
	writer := &l0TestRecordWriter{writeErr: errors.New("write failed"), closeErr: errors.New("cleanup failed")}
	patch := mockey.Mock(storage.NewDeltalogWriter).Return(writer, nil).Build()
	defer patch.UnPatch()
	results, err := s.task.splitAndWrite(s.T().Context(), s.scanDeletes, map[int64]*pkoracle.BloomFilterSet{100: bf}, taskcost.NewBudget(256), targets)
	s.ErrorIs(err, writer.writeErr)
	s.Empty(results)
	s.Equal(1, writer.closes)
}

func (s *LevelZeroCompactionTaskSuite) TestSplitAndWriteCancelledScanOpensNoPackedWriter() {
	ctx, cancel := context.WithCancel(s.T().Context())
	defer cancel()
	targets := []*datapb.CompactionSegmentBinlogs{{SegmentID: 100, Manifest: packed.MarshalManifestPath(s.T().TempDir(), 1)}}
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	s.Require().NoError(bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1}}))
	patch := mockey.Mock(storage.NewDeltalogWriter).Return(nil, errors.New("unexpected writer")).Build()
	defer patch.UnPatch()
	scan := func(pkType schemapb.DataType, visit func(*storage.DeleteBatch) error) error {
		err := s.scanDeletes(pkType, visit)
		cancel()
		return err
	}
	results, err := s.task.splitAndWrite(ctx, scan, map[int64]*pkoracle.BloomFilterSet{100: bf}, taskcost.NewBudget(256), targets)
	s.ErrorIs(err, context.Canceled)
	s.Empty(results)
	s.Zero(patch.Times())
}

func (s *LevelZeroCompactionTaskSuite) TestSplitAndWriteDiscardsSealedOutputsOnCancellation() {
	ctx, cancel := context.WithCancel(s.T().Context())
	defer cancel()
	basePath := s.T().TempDir()
	s.task.plan.EnableManifestDeltaLogs = true
	targets := []*datapb.CompactionSegmentBinlogs{{SegmentID: 100, StorageVersion: storage.StorageV3, Manifest: packed.MarshalManifestPath(basePath, 1)}}
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1}})
	writer := &l0TestRecordWriter{onClose: cancel}
	patch := mockey.Mock(storage.NewDeltalogWriter).Return(writer, nil).Build()
	defer patch.UnPatch()
	cm := mocks.NewChunkManager(s.T())
	cm.EXPECT().MultiRemove(mock.MatchedBy(func(ctx context.Context) bool {
		return ctx.Err() == nil && writer.closes == 1
	}), []string{path.Join(basePath, "_delta", "200")}).Return(nil).Once()
	s.task.cm = cm
	results, err := s.task.splitAndWrite(ctx, s.scanDeletes, map[int64]*pkoracle.BloomFilterSet{100: bf}, taskcost.NewBudget(256), targets)
	s.ErrorIs(err, context.Canceled)
	s.Empty(results)
	s.Equal(1, writer.closes)
}

func (s *LevelZeroCompactionTaskSuite) TestLoadBF() {
	plan := &datapb.CompactionPlan{
		PlanID: 19530,
		Type:   datapb.CompactionType_Level0DeleteCompaction,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{SegmentID: 201, Level: datapb.SegmentLevel_L1, Field2StatslogPaths: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{LogID: 9999, LogSize: 100},
					},
				},
			}},
		},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
			},
		},
	}

	s.task.plan = plan

	data := &storage.Int64FieldData{
		Data: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9},
	}
	sw := &storage.StatsWriter{}
	err := sw.GenerateByData(common.RowIDField, schemapb.DataType_Int64, data)
	s.NoError(err)
	cm := mocks.NewChunkManager(s.T())
	cm.EXPECT().MultiRead(mock.Anything, mock.Anything).Return([][]byte{sw.GetBuffer()}, nil)
	s.task.cm = cm

	bfs, err := s.task.loadBF(context.Background(), plan.SegmentBinlogs)
	s.NoError(err)

	s.Len(bfs, 1)
}

func (s *LevelZeroCompactionTaskSuite) TestLoadBFManifestMissingBloomFilterFails() {
	manifest := packed.MarshalManifestPath(path.Join(s.T().TempDir(), "insert_log/1/10/201"), 1)
	plan := &datapb.CompactionPlan{
		PlanID: 19530,
		Type:   datapb.CompactionType_Level0DeleteCompaction,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{
				CollectionID: 1,
				PartitionID:  10,
				SegmentID:    201,
				Level:        datapb.SegmentLevel_L1,
				Manifest:     manifest,
			},
		},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      100,
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
			},
		},
	}

	s.task.plan = plan
	patchStats := mockey.Mock((*packed.StatsResolver).BloomFilterPaths).Return(nil, nil).Build()
	defer patchStats.UnPatch()

	_, err := s.task.loadBF(context.Background(), plan.SegmentBinlogs)
	s.Error(err)
	s.Contains(err.Error(), "missing bloom filter stats")
}

func (s *LevelZeroCompactionTaskSuite) TestFailed() {
	s.Run("no primary key", func() {
		plan := &datapb.CompactionPlan{
			PlanID: 19530,
			Type:   datapb.CompactionType_Level0DeleteCompaction,
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
				{SegmentID: 201, Level: datapb.SegmentLevel_L1, Field2StatslogPaths: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{LogID: 9999, LogSize: 100},
						},
					},
				}},
			},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						DataType:     schemapb.DataType_Int64,
						IsPrimaryKey: false,
					},
				},
			},
		}

		s.task.plan = plan

		_, err := s.task.loadBF(context.Background(), plan.SegmentBinlogs)
		s.Error(err)
	})

	s.Run("no l1 segments", func() {
		plan := &datapb.CompactionPlan{
			PlanID: 19530,
			Type:   datapb.CompactionType_Level0DeleteCompaction,
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
				{SegmentID: 201, Level: datapb.SegmentLevel_L0},
			},
		}

		s.task.plan = plan

		_, err := s.task.Compact()
		s.Error(err)
	})
}

func (s *LevelZeroCompactionTaskSuite) TestGetStorageConfig() {
	// Verify GetStorageConfig returns the storage config from compaction params
	storageConfig := s.task.GetStorageConfig()
	s.NotNil(storageConfig)
	s.Equal(s.task.compactionParams.StorageConfig, storageConfig)
}

func (s *LevelZeroCompactionTaskSuite) TestLoadBFWithDecompression() {
	s.Run("successful decompression with root path", func() {
		// Test that DecompressBinLogWithRootPath is called with correct parameters
		plan := &datapb.CompactionPlan{
			PlanID: 19530,
			Type:   datapb.CompactionType_Level0DeleteCompaction,
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
				{
					CollectionID: 100,
					PartitionID:  200,
					SegmentID:    300,
					Level:        datapb.SegmentLevel_L1,
					Field2StatslogPaths: []*datapb.FieldBinlog{
						{
							FieldID: 1,
							Binlogs: []*datapb.Binlog{
								{LogID: 9999, LogSize: 100},
							},
						},
					},
				},
			},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      1,
						IsPrimaryKey: true,
						DataType:     schemapb.DataType_Int64,
					},
				},
			},
		}

		s.task.plan = plan

		data := &storage.Int64FieldData{
			Data: []int64{1, 2, 3, 4, 5},
		}
		sw := &storage.StatsWriter{}
		err := sw.GenerateByData(common.RowIDField, schemapb.DataType_Int64, data)
		s.NoError(err)

		cm := mocks.NewChunkManager(s.T())
		cm.EXPECT().MultiRead(mock.Anything, mock.Anything).Return([][]byte{sw.GetBuffer()}, nil)
		s.task.cm = cm

		bfs, err := s.task.loadBF(context.Background(), plan.SegmentBinlogs)
		s.NoError(err)
		s.Len(bfs, 1)
		s.Contains(bfs, int64(300))
	})

	s.Run("multiple segments with decompression", func() {
		plan := &datapb.CompactionPlan{
			PlanID: 19531,
			Type:   datapb.CompactionType_Level0DeleteCompaction,
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
				{
					CollectionID: 100,
					PartitionID:  200,
					SegmentID:    301,
					Level:        datapb.SegmentLevel_L1,
					Field2StatslogPaths: []*datapb.FieldBinlog{
						{
							FieldID: 1,
							Binlogs: []*datapb.Binlog{
								{LogID: 10001, LogSize: 100},
							},
						},
					},
				},
				{
					CollectionID: 100,
					PartitionID:  200,
					SegmentID:    302,
					Level:        datapb.SegmentLevel_L1,
					Field2StatslogPaths: []*datapb.FieldBinlog{
						{
							FieldID: 1,
							Binlogs: []*datapb.Binlog{
								{LogID: 10002, LogSize: 100},
							},
						},
					},
				},
			},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      1,
						IsPrimaryKey: true,
						DataType:     schemapb.DataType_Int64,
					},
				},
			},
		}

		s.task.plan = plan

		data1 := &storage.Int64FieldData{
			Data: []int64{1, 2, 3},
		}
		data2 := &storage.Int64FieldData{
			Data: []int64{4, 5, 6},
		}
		sw1 := &storage.StatsWriter{}
		err := sw1.GenerateByData(common.RowIDField, schemapb.DataType_Int64, data1)
		s.NoError(err)
		sw2 := &storage.StatsWriter{}
		err = sw2.GenerateByData(common.RowIDField, schemapb.DataType_Int64, data2)
		s.NoError(err)

		cm := mocks.NewChunkManager(s.T())
		cm.EXPECT().MultiRead(mock.Anything, mock.Anything).Return([][]byte{sw1.GetBuffer()}, nil).Once()
		cm.EXPECT().MultiRead(mock.Anything, mock.Anything).Return([][]byte{sw2.GetBuffer()}, nil).Once()
		s.task.cm = cm

		bfs, err := s.task.loadBF(context.Background(), plan.SegmentBinlogs)
		s.NoError(err)
		s.Len(bfs, 2)
		s.Contains(bfs, int64(301))
		s.Contains(bfs, int64(302))
	})

	s.Run("decompression with empty field2statslogpaths", func() {
		plan := &datapb.CompactionPlan{
			PlanID: 19532,
			Type:   datapb.CompactionType_Level0DeleteCompaction,
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
				{
					CollectionID:        100,
					PartitionID:         200,
					SegmentID:           303,
					Level:               datapb.SegmentLevel_L1,
					Field2StatslogPaths: []*datapb.FieldBinlog{},
				},
			},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      1,
						IsPrimaryKey: true,
						DataType:     schemapb.DataType_Int64,
					},
				},
			},
		}

		s.task.plan = plan

		cm := mocks.NewChunkManager(s.T())
		// Expect no calls since there are no stats log paths
		s.task.cm = cm

		bfs, err := s.task.loadBF(context.Background(), plan.SegmentBinlogs)
		s.NoError(err)
		s.Len(bfs, 1)
		s.Contains(bfs, int64(303))
		// Bloom filter should be empty since no stats were loaded
	})

	s.Run("verify root path parameter usage", func() {
		// Test that the root path from compactionParams.StorageConfig is used correctly
		plan := &datapb.CompactionPlan{
			PlanID: 19533,
			Type:   datapb.CompactionType_Level0DeleteCompaction,
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
				{
					CollectionID: 100,
					PartitionID:  200,
					SegmentID:    304,
					Level:        datapb.SegmentLevel_L1,
					Field2StatslogPaths: []*datapb.FieldBinlog{
						{
							FieldID: 1,
							Binlogs: []*datapb.Binlog{
								{LogID: 10003, LogSize: 100, LogPath: ""},
							},
						},
					},
				},
			},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      1,
						IsPrimaryKey: true,
						DataType:     schemapb.DataType_Int64,
					},
				},
			},
		}

		s.task.plan = plan
		// Verify that compactionParams.StorageConfig.GetRootPath() is used
		s.NotEmpty(s.task.compactionParams.StorageConfig.GetRootPath())

		data := &storage.Int64FieldData{
			Data: []int64{1, 2, 3},
		}
		sw := &storage.StatsWriter{}
		err := sw.GenerateByData(common.RowIDField, schemapb.DataType_Int64, data)
		s.NoError(err)

		cm := mocks.NewChunkManager(s.T())
		cm.EXPECT().MultiRead(mock.Anything, mock.MatchedBy(func(paths []string) bool {
			// Verify the path includes the root path
			return len(paths) > 0
		})).Return([][]byte{sw.GetBuffer()}, nil)
		s.task.cm = cm

		bfs, err := s.task.loadBF(context.Background(), plan.SegmentBinlogs)
		s.NoError(err)
		s.Len(bfs, 1)
		s.Contains(bfs, int64(304))
	})
}

func (s *LevelZeroCompactionTaskSuite) TestManifestDeltaMixedTargets() {
	base := s.T().TempDir()
	s.task.plan.EnableManifestDeltaLogs = true
	targets := []*datapb.CompactionSegmentBinlogs{
		{SegmentID: 100, StorageVersion: storage.StorageV3, Manifest: packed.MarshalManifestPath(path.Join(base, "100"), 2)},
		{SegmentID: 101, StorageVersion: storage.StorageV3, Manifest: packed.MarshalManifestPath(path.Join(base, "101"), 4)},
		{SegmentID: 102, StorageVersion: storage.StorageV2},
		{SegmentID: 103, StorageVersion: storage.StorageV1},
		{SegmentID: 104, StorageVersion: storage.StorageV3},
		{SegmentID: 105, StorageVersion: storage.StorageV3, Manifest: packed.MarshalManifestPath(path.Join(base, "105"), packed.ManifestEarliest)},
	}
	filters := make(map[int64]*pkoracle.BloomFilterSet)
	for _, target := range targets {
		bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
		s.Require().NoError(bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1, 3}}))
		filters[target.GetSegmentID()] = bf
	}
	patch := mockey.Mock(storage.NewDeltalogWriter).To(func(context.Context, int64, int64, int64, int64, schemapb.DataType, string, ...storage.RwOption) (storage.RecordWriter, error) {
		return &l0TestRecordWriter{}, nil
	}).Build()
	defer patch.UnPatch()

	// Both direct writers and spill replay retain one file per target.
	for _, basis := range []int64{384, 512 << 20} {
		budget := taskcost.NewBudget(basis)
		s.Require().Equal(basis == 384, budget.Writers(len(targets), false).Stage)
		results, err := s.task.splitAndWrite(s.T().Context(), s.scanDeletes, filters, budget, targets)
		s.Require().NoError(err)
		s.Require().Len(results, len(targets))
		for i, result := range results {
			s.Equal(targets[i].GetSegmentID(), result.GetSegmentID())
			s.EqualValues(2, result.GetNumOfRows())
			s.EqualValues(2, result.GetStats().GetDeleteNumRows())
			s.EqualValues(1, result.GetStats().GetDeltaBinlogCount())
			s.EqualValues(128, result.GetStats().GetDeltaBinlogSize())
			s.EqualValues(20000, result.GetStats().GetDeltaTimestampFrom())
			s.EqualValues(20002, result.GetStats().GetDeltaTimestampTo())
			if i >= 2 {
				s.Nil(result.GetManifestDelta())
				s.Require().Len(result.GetDeltalogs(), 1)
				continue
			}
			s.Empty(result.GetManifest())
			s.Nil(result.GetDeltalogs())
			s.Require().Len(result.GetManifestDelta().GetDeltaLogs(), 1)
			file := result.GetManifestDelta().GetDeltaLogs()[0]
			s.Positive(file.GetLogId())
			s.Equal(path.Join(base, fmt.Sprint(targets[i].SegmentID), "_delta", fmt.Sprint(file.GetLogId())), file.GetPath())
			s.EqualValues(72, file.GetLogSize())
			s.EqualValues(128, file.GetMemorySize())
			s.EqualValues(2, file.GetNumEntries())
			s.EqualValues(20000, file.GetTimestampFrom())
			s.EqualValues(20002, file.GetTimestampTo())
			legacy := LegacyL0Deltalogs(result.GetManifestDelta().GetDeltaLogs())
			s.True(proto.Equal(result.Stats, buildCompactionOutputStats(nil, legacy, nil, 0)))
			s.Equal(file.GetLogId(), legacy[0].Binlogs[0].GetLogID())
			s.Equal(file.GetPath(), legacy[0].Binlogs[0].GetLogPath())
			s.Equal(file.GetLogSize(), legacy[0].Binlogs[0].GetLogSize())
		}
	}
}

func (s *LevelZeroCompactionTaskSuite) TestManifestDeltaDiscardsPartialBatch() {
	base := s.T().TempDir()
	s.task.plan.EnableManifestDeltaLogs = true
	targets := []*datapb.CompactionSegmentBinlogs{
		{SegmentID: 100, StorageVersion: storage.StorageV3, Manifest: packed.MarshalManifestPath(path.Join(base, "100"), 2)},
		{SegmentID: 101, StorageVersion: storage.StorageV3, Manifest: packed.MarshalManifestPath(path.Join(base, "101"), 4)},
	}
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	s.Require().NoError(bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1}}))
	first := &l0TestRecordWriter{}
	second := &l0TestRecordWriter{closeErr: errors.New("second close failed")}
	patch := mockey.Mock(storage.NewDeltalogWriter).To(func(_ context.Context, _, _, id, _ int64, _ schemapb.DataType, _ string, _ ...storage.RwOption) (storage.RecordWriter, error) {
		if id == 100 {
			return first, nil
		}
		return second, nil
	}).Build()
	defer patch.UnPatch()
	cm := mocks.NewChunkManager(s.T())
	cm.EXPECT().MultiRemove(mock.MatchedBy(func(ctx context.Context) bool {
		return ctx.Err() == nil && first.closes == 1 && second.closes == 1
	}), []string{path.Join(base, "100/_delta/200"), path.Join(base, "101/_delta/201")}).Return(nil).Once()
	s.task.cm = cm
	results, err := s.task.splitAndWrite(s.T().Context(), s.scanDeletes,
		map[int64]*pkoracle.BloomFilterSet{100: bf, 101: bf}, taskcost.NewBudget(128), targets)
	s.ErrorIs(err, second.closeErr)
	s.Empty(results)
}

func (s *LevelZeroCompactionTaskSuite) TestManifestDeltaFileRoundTrip() {
	ctx := s.T().Context()
	root := s.T().TempDir()
	initcore.CleanArrowFileSystem()
	s.Require().NoError(initcore.InitLocalArrowFileSystem(root))
	defer initcore.CleanArrowFileSystem()
	s.task.cm = storage.NewLocalChunkManager(objectstorage.RootPath(root))
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	s.task.compactionParams.StorageConfig = cfg
	s.task.plan.EnableManifestDeltaLogs = true
	base := path.Join(root, "insert_log/1/10/100")
	initial, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), cfg,
		&packed.ManifestUpdates{DeltaLogs: []packed.DeltaLogEntry{{Path: path.Join(base, "_delta/marker"), NumEntries: 0}}})
	s.Require().NoError(err)
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	s.Require().NoError(bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1, 3}}))
	results, err := s.task.splitAndWrite(ctx, s.scanDeletes, map[int64]*pkoracle.BloomFilterSet{100: bf}, taskcost.NewBudget(64<<20),
		[]*datapb.CompactionSegmentBinlogs{{
			CollectionID: 1, PartitionID: 10, SegmentID: 100,
			StorageVersion: storage.StorageV3, Manifest: initial,
		}})
	s.Require().NoError(err)
	s.Require().Len(results, 1)
	s.Nil(results[0].GetDeltalogs())
	files := results[0].GetManifestDelta().GetDeltaLogs()
	s.Require().Len(files, 1)
	s.Equal(path.Join(base, "_delta/200"), files[0].GetPath())
	s.FileExists(files[0].GetPath())
	s.Positive(files[0].GetMemorySize())
	s.EqualValues(2, files[0].GetNumEntries())
	// Only the coordinator publishes the new path. Reopen that revision via
	// the same manifest-only input path used by the next compaction.
	committed, err := packed.CommitManifestUpdates(initial, cfg, &packed.ManifestUpdates{DeltaLogs: []packed.DeltaLogEntry{{
		Path: files[0].GetPath(), NumEntries: files[0].GetNumEntries(),
	}}})
	s.Require().NoError(err)
	var keys []int64
	var times []uint64
	err = compaction.VisitDeleteBatches(ctx, schemapb.DataType_Int64,
		[]*datapb.CompactionSegmentBinlogs{{Manifest: committed}}, func(batch *storage.DeleteBatch) error {
			for i, pk := range batch.Pks {
				keys = append(keys, pk.GetValue().(int64))
				times = append(times, batch.Tss[i])
			}
			return nil
		}, storage.WithStorageConfig(cfg))
	s.Require().NoError(err)
	s.Equal([]int64{1, 3}, keys)
	s.Equal([]uint64{20000, 20002}, times)
}
