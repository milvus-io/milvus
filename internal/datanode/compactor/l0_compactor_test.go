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
	"path"
	"sync"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/flushcommon/mock_util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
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

	// Rolled logs can finish uploading in parallel.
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

func (s *LevelZeroCompactionTaskSuite) TestPackedOutputPluginContext() {
	s.task.pluginContext = &indexcgopb.StoragePluginContext{CollectionId: 42, EncryptionZoneId: 7, EncryptionKey: "AQID"}
	stop := errors.New("stop at packed writer")
	patch := mockey.Mock(packed.NewPackedWriter).To(func(
		_ []string, _ *arrow.Schema, _, _ int64, _ []storagecommon.ColumnGroup, _ *indexpb.StorageConfig, plugin *indexcgopb.StoragePluginContext,
	) (*packed.PackedWriter, error) {
		s.Same(s.task.pluginContext, plugin)
		return nil, stop
	}).Build()
	defer patch.UnPatch()
	segment := &datapb.CompactionSegmentBinlogs{CollectionID: 42, Manifest: packed.MarshalManifestPath(s.T().TempDir(), 1)}
	_, err := s.task.openOutput(s.T().Context(), segment, schemapb.DataType_Int64, 1024)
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
	bfs1 := pkoracle.NewBloomFilterSetWithBatchSize(100)
	bfs1.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1, 3}})
	bfs2 := pkoracle.NewBloomFilterSetWithBatchSize(100)
	bfs2.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1, 3}})
	bfs3 := pkoracle.NewBloomFilterSetWithBatchSize(100)
	bfs3.UpdatePKRange(&storage.Int64FieldData{Data: []int64{3}})

	predicted := []int64{100, 101, 102}
	segmentBFs := map[int64]*pkoracle.BloomFilterSet{
		100: bfs1,
		101: bfs2,
		102: bfs3,
	}

	targets := []*datapb.CompactionSegmentBinlogs{{SegmentID: 100}, {SegmentID: 101}, {SegmentID: 102}}
	segments, err := s.task.splitAndWrite(s.T().Context(), s.scanDeletes, segmentBFs, taskcost.NewBudget(192), targets)
	s.Require().NoError(err)

	// Verify basic structure
	s.NotEmpty(segments)
	s.ElementsMatch(predicted, lo.Map(segments, func(seg *datapb.CompactionSegment, _ int) int64 {
		return seg.GetSegmentID()
	}))

	// Verify each segment has deltalogs and check content
	for _, segment := range segments {
		s.NotNil(segment.GetDeltalogs())
		s.NotEmpty(segment.GetDeltalogs(), "segment %d should have deltalogs", segment.GetSegmentID())

		// Each segment should have exactly 1 deltalog field
		s.Require().Len(segment.GetDeltalogs(), 1)

		// Each deltalog field should have at least 1 binlog
		deltalogField := segment.GetDeltalogs()[0]
		s.NotEmpty(deltalogField.GetBinlogs(), "segment %d should have binlog entries", segment.GetSegmentID())
	}

	// Verify the expected data distribution based on bloom filter hits
	// Test data: PK 1 (ts 20000), PK 2 (ts 20001), PK 3 (ts 20002)
	// bfs1 (seg 100): contains 1, 3
	// bfs2 (seg 101): contains 1, 3
	// bfs3 (seg 102): contains 3
	// All targets stage, including segment 102 with only one hit.

	segmentMap := lo.SliceToMap(segments, func(seg *datapb.CompactionSegment) (int64, *datapb.CompactionSegment) {
		return seg.GetSegmentID(), seg
	})

	// A 32-byte share rolls after each 24-byte hit, even on replay.
	output := segmentMap[100]
	s.Require().NotNil(output)
	logs := output.GetDeltalogs()[0].GetBinlogs()
	s.Require().Len(logs, 2)
	s.EqualValues(2, output.GetNumOfRows())
	s.EqualValues(2, output.GetStats().GetDeltaBinlogCount())
	s.EqualValues(2, output.GetStats().GetDeleteNumRows())
	for i, ts := range []uint64{20000, 20002} {
		s.EqualValues(1, logs[i].GetEntriesNum())
		s.Equal(ts, logs[i].GetTimestampFrom())
		s.Equal(ts, logs[i].GetTimestampTo())
	}

	// Helper function to read and verify deltalog content
	assertDeltalog := func(segmentID int64, expectedPKs []int64, expectedTSs []uint64) {
		seg := segmentMap[segmentID]
		s.NotNil(seg, "segment %d should exist", segmentID)
		s.NotEmpty(seg.GetDeltalogs(), "segment %d should have deltalogs", segmentID)

		deltalogField := seg.GetDeltalogs()[0]
		s.NotEmpty(deltalogField.GetBinlogs(), "segment %d should have binlogs", segmentID)

		// Read each binlog and collect all PKs and timestamps
		var allPKs []int64
		var allTSs []uint64

		for _, binlog := range deltalogField.GetBinlogs() {
			path := binlog.GetLogPath()
			s.NotEmpty(path, "binlog path should not be empty")

			// Download the deltalog data
			blobs, err := s.task.Download(context.TODO(), []string{path})
			s.NoError(err, "should be able to download deltalog for segment %d", segmentID)
			s.Require().Len(blobs, 1)
			s.EqualValues(len(blobs[0]), binlog.GetLogSize())

			// Convert [][]byte to []*Blob
			blobPtrs := make([]*storage.Blob, len(blobs))
			for i, b := range blobs {
				blobPtrs[i] = &storage.Blob{
					Key:   path,
					Value: b,
				}
			}

			// Deserialize the deltalog
			codec := storage.NewDeleteCodec()
			_, _, deltaData, err := codec.Deserialize(blobPtrs)
			s.NoError(err, "should be able to deserialize deltalog for segment %d", segmentID)
			s.NotNil(deltaData, "deltaData should not be nil")

			// Extract PKs and timestamps using DeltaData methods
			pks := deltaData.DeletePks()
			tss := deltaData.DeleteTimestamps()

			for i := 0; i < int(deltaData.DeleteRowCount()); i++ {
				pk := pks.Get(i).(*storage.Int64PrimaryKey)
				allPKs = append(allPKs, pk.Value)
				allTSs = append(allTSs, tss[i])
			}
		}

		// Verify the PKs and timestamps
		s.ElementsMatch(expectedPKs, allPKs, "segment %d should have expected PKs", segmentID)
		s.ElementsMatch(expectedTSs, allTSs, "segment %d should have expected timestamps", segmentID)

		mlog.Info(context.TODO(), "verified deltalog content",
			mlog.FieldSegmentID(segmentID),
			mlog.Int64s("pks", allPKs),
			mlog.Uint64s("tss", allTSs))
	}

	// Segment 100 should have PKs 1 and 3 with their timestamps
	assertDeltalog(100, []int64{1, 3}, []uint64{20000, 20002})

	s.Require().Len(segmentMap[101].GetDeltalogs()[0].GetBinlogs(), 2)
	s.Require().Len(segmentMap[102].GetDeltalogs()[0].GetBinlogs(), 1)
	assertDeltalog(101, []int64{1, 3}, []uint64{20000, 20002})

	// Segment 102 should have PK 3 with its timestamp
	assertDeltalog(102, []int64{3}, []uint64{20002})
}

func (s *LevelZeroCompactionTaskSuite) TestSplitAndWriteRollFailure() {
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	s.Require().NoError(bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1, 3}}))
	// The first upload must finish even if opening the next log fails.
	s.task.allocator = allocator.NewLocalAllocator(200, 201)
	results, err := s.task.splitAndWrite(s.T().Context(), s.scanDeletes,
		map[int64]*pkoracle.BloomFilterSet{100: bf}, taskcost.NewBudget(64), []*datapb.CompactionSegmentBinlogs{{SegmentID: 100}})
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
		SegmentID:    100,
		CollectionID: 1,
		PartitionID:  10,
		Level:        datapb.SegmentLevel_L1,
		Manifest:     oldManifest,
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
	targets := []*datapb.CompactionSegmentBinlogs{{SegmentID: 100, Manifest: packed.MarshalManifestPath(basePath, 1)}}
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
