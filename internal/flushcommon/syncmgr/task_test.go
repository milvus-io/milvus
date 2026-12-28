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
	"math/rand"
	"path"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/broker"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mocks/github.com/milvus-io/milvus-proto/go-api/v3/mock_hook"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type SyncTaskSuite struct {
	suite.Suite

	collectionID int64
	partitionID  int64
	segmentID    int64
	channelName  string

	metacache    *metacache.MockMetaCache
	allocator    *allocator.MockGIDAllocator
	schema       *schemapb.CollectionSchema
	chunkManager *mocks.ChunkManager
	broker       *broker.MockBroker
}

func (s *SyncTaskSuite) SetupSuite() {
	paramtable.Get().Init(paramtable.NewBaseTable())

	s.collectionID = rand.Int63n(100) + 1000
	s.partitionID = rand.Int63n(100) + 2000
	s.segmentID = rand.Int63n(1000) + 10000
	s.channelName = fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", s.collectionID)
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
	}
}

func (s *SyncTaskSuite) SetupTest() {
	s.allocator = allocator.NewMockGIDAllocator()
	s.allocator.AllocF = func(count uint32) (int64, int64, error) {
		return time.Now().Unix(), int64(count), nil
	}
	s.allocator.AllocOneF = func() (allocator.UniqueID, error) {
		return time.Now().Unix(), nil
	}

	s.chunkManager = mocks.NewChunkManager(s.T())
	s.chunkManager.EXPECT().RootPath().Return("/tmp").Maybe()
	s.chunkManager.EXPECT().Write(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	// StorageV3 flush rebuilds the merged bloom blob from prior per-batch blobs,
	// read back via chunkManager.MultiRead. The blobs themselves are written by
	// the loon FFI to local storage, which the mock chunkManager does not back,
	// so return a valid serialized PK-stats blob for each requested path.
	s.chunkManager.EXPECT().MultiRead(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, paths []string) ([][]byte, error) {
			blob := s.pkStatsBlobBytes()
			values := make([][]byte, len(paths))
			for i := range values {
				values[i] = blob
			}
			return values, nil
		}).Maybe()

	s.broker = broker.NewMockBroker(s.T())
	s.metacache = metacache.NewMockMetaCache(s.T())
	s.metacache.EXPECT().Collection().Return(s.collectionID).Maybe()
	s.metacache.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()

	initcore.InitLocalArrowFileSystem("/tmp")
}

// pkStatsBlobBytes builds a valid serialized PK-stats blob for the test PK
// field (id 100, Int64), used as the chunkManager.MultiRead payload when the
// StorageV3 flush merges prior per-batch bloom blobs.
func (s *SyncTaskSuite) pkStatsBlobBytes() []byte {
	stats, err := storage.NewPrimaryKeyStats(100, int64(schemapb.DataType_Int64), 10)
	s.Require().NoError(err)
	for i := int64(1); i <= 10; i++ {
		stats.Update(storage.NewInt64PrimaryKey(i))
	}
	blob, err := storage.NewInsertCodec().SerializePkStats(stats, 10)
	s.Require().NoError(err)
	return blob.Value
}

func (s *SyncTaskSuite) getEmptyInsertBuffer() *storage.InsertData {
	buf, err := storage.NewInsertData(s.schema)
	s.Require().NoError(err)

	return buf
}

func (s *SyncTaskSuite) getInsertBuffer() *storage.InsertData {
	buf := s.getEmptyInsertBuffer()

	// generate data
	for i := 0; i < 10; i++ {
		data := make(map[storage.FieldID]any)
		data[common.RowIDField] = int64(i + 1)
		data[common.TimeStampField] = int64(i + 1)
		data[100] = int64(i + 1)
		vector := lo.RepeatBy(128, func(_ int) float32 {
			return rand.Float32()
		})
		data[101] = vector
		err := buf.Append(data)
		s.Require().NoError(err)
	}
	return buf
}

func (s *SyncTaskSuite) getDeleteBuffer() *storage.DeleteData {
	buf := &storage.DeleteData{}
	for i := 0; i < 10; i++ {
		pk := storage.NewInt64PrimaryKey(int64(i + 1))
		ts := tsoutil.ComposeTSByTime(time.Now())
		buf.Append(pk, ts)
	}
	return buf
}

func (s *SyncTaskSuite) getSuiteSyncTask(pack *SyncPack) *SyncTask {
	task := NewSyncTask().
		WithSyncPack(pack.
			WithCollectionID(s.collectionID).
			WithPartitionID(s.partitionID).
			WithSegmentID(s.segmentID).
			WithChannelName(s.channelName)).
		WithAllocator(s.allocator).
		WithChunkManager(s.chunkManager).
		WithMetaCache(s.metacache).
		WithSchema(s.schema).
		WithStorageConfig(&indexpb.StorageConfig{
			BucketName:  paramtable.Get().MinioCfg.BucketName.GetValue(),
			StorageType: "local",
			RootPath:    "/tmp",
		})
	return task
}

func (s *SyncTaskSuite) createSegment(storageVersion int64) *metacache.SegmentInfo {
	bfs := pkoracle.NewBloomFilterSet()
	fd, err := storage.NewFieldDataBuilder(schemapb.DataType_Int64, &schemapb.FieldSchema{
		FieldID:      101,
		Name:         "ID",
		IsPrimaryKey: true,
		DataType:     schemapb.DataType_Int64,
	}).WithCapacity(16).Build()
	s.Require().NoError(err)

	ids := []int64{1, 2, 3, 4, 5, 6, 7}
	for _, id := range ids {
		err = fd.AppendRow(id)
		s.Require().NoError(err)
	}

	bfs.UpdatePKRange(fd)
	segInfo := &datapb.SegmentInfo{StorageVersion: storageVersion}

	// For StorageV3, set up a manifest path
	if storageVersion == storage.StorageV3 {
		k := fmt.Sprintf("%d/%d/%d", s.collectionID, s.partitionID, s.segmentID)
		// Complete key under the suite's local storage root ("/tmp").
		basePath := fmt.Sprintf("/tmp/insert_log/%s", k)
		// Use JSON format for manifest path: {"ver": 0, "base_path": "..."}
		segInfo.ManifestPath = packed.MarshalManifestPath(basePath, packed.ManifestEarliest)
	}

	seg := metacache.NewSegmentInfo(segInfo, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(1000)(seg)
	seg.GetBloomFilterSet().Roll()

	return seg
}

func (s *SyncTaskSuite) TestEmptyInsertRecord() {
	record := storage.NewSimpleArrowRecord(array.NewRecord(arrow.NewSchema(nil, nil), nil, 0), nil)
	defer record.Release()
	task := NewSyncTask().WithSyncPack(new(SyncPack).WithInsertRecords([]storage.Record{record})).WithSchema(s.schema)
	s.False(task.pack.hasInserts())
	s.Empty(task.calcColumnStats())
}

func (s *SyncTaskSuite) TestRunNormal() {
	s.runTestRunNormal(storage.StorageV1)
}

func (s *SyncTaskSuite) TestRunNormalWithStorageV2() {
	s.runTestRunNormal(storage.StorageV2)
}

func (s *SyncTaskSuite) TestRunNormalWithStorageV3() {
	s.runTestRunNormal(storage.StorageV3)
}

type emptyUnsafeKeyCipher struct {
	hook.Cipher
	calls int
	key   []byte
}

func (c *emptyUnsafeKeyCipher) GetUnsafeKey(ezID, collectionID int64) []byte {
	c.calls++
	if c.calls == 1 {
		return nil
	}
	return c.key
}

func (s *SyncTaskSuite) TestEncryptedWriteRejectsMissingUnsafeKey() {
	for _, storageVersion := range []int64{storage.StorageV2, storage.StorageV3} {
		s.Run(fmt.Sprintf("storage_v%d", storageVersion), func() {
			seg := s.createSegment(storageVersion)
			s.metacache.EXPECT().GetSegmentByID(s.segmentID).Return(seg, true)
			s.metacache.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg}).Maybe()
			s.metacache.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Return().Maybe()

			schema := s.schema
			s.schema = &schemapb.CollectionSchema{
				Name:       schema.GetName(),
				Fields:     schema.GetFields(),
				Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}},
			}
			defer func() { s.schema = schema }()

			s.Run("missing_cipher_plugin", func() {
				s.T().Cleanup(hookutil.SetTestCipher(nil))
				pack := new(SyncPack).WithInsertData([]*storage.InsertData{s.getInsertBuffer()})
				task := s.getSuiteSyncTask(pack).WithWriteRetryOptions(retry.AttemptAlways())
				err := task.Run(context.Background())
				s.ErrorIs(err, merr.ErrServiceUnavailable)
			})

			s.Run("empty_unsafe_key_retries_under_policy", func() {
				cipher := mock_hook.NewMockCipher(s.T())
				if storageVersion == storage.StorageV2 {
					cipher.EXPECT().GetUnsafeKey(int64(17), s.collectionID).Return(nil).Twice()
				} else {
					cipher.EXPECT().GetUnsafeKey(int64(17), s.collectionID).Return(nil).Maybe()
				}
				s.T().Cleanup(hookutil.SetTestCipher(cipher))

				pack := new(SyncPack).WithInsertData([]*storage.InsertData{s.getInsertBuffer()})
				task := s.getSuiteSyncTask(pack).WithWriteRetryOptions(retry.Attempts(2), retry.Sleep(0))
				err := task.Run(context.Background())
				s.ErrorIs(err, merr.ErrServiceUnavailable)
			})
		})
	}
}

func (s *SyncTaskSuite) TestImportWriterUsesTaskKeyset() {
	seg := s.createSegment(storage.StorageV2)
	s.metacache.EXPECT().GetSegmentByID(s.segmentID).Return(seg, true).Maybe()
	task := s.getSuiteSyncTask(new(SyncPack).WithInsertData([]*storage.InsertData{s.getInsertBuffer()}))
	target := &indexcgopb.StoragePluginContext{EncryptionZoneId: 17, CollectionId: s.collectionID, EncryptionKey: "bmV3"}
	task.pack.WithPluginContext(target)
	task.WithWriteRetryOptions(retry.Attempts(3))
	var got *indexcgopb.StoragePluginContext
	var attempts int
	open := mockey.Mock(packed.NewPackedWriter).To(func(_ []string, _ *arrow.Schema, _, _ int64,
		_ []storagecommon.ColumnGroup, _ *indexpb.StorageConfig, key *indexcgopb.StoragePluginContext,
	) (*packed.PackedWriter, error) {
		attempts++
		got = key
		return nil, merr.ErrSegcoreUnsupported
	}).Build()
	defer open.UnPatch()

	s.Require().ErrorIs(task.Run(context.Background()), merr.ErrSegcoreUnsupported)
	s.Require().Equal(1, attempts)
	s.Require().Same(target, got)
}

func (s *SyncTaskSuite) TestBulkPackWriterRetriesTransientKeyLookup() {
	schema := &schemapb.CollectionSchema{
		Name: s.schema.GetName(), Fields: s.schema.GetFields(),
		Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}},
	}
	colGroups := storagecommon.SplitColumns(schema.GetFields(), map[int64]storagecommon.ColumnStats{}, storagecommon.NewSelectedDataTypePolicy())
	retryOpts := []retry.Option{retry.Attempts(3), retry.Sleep(time.Millisecond), retry.MaxSleepTime(time.Millisecond)}
	wantCtx := &indexcgopb.StoragePluginContext{EncryptionZoneId: 17, CollectionId: s.collectionID, EncryptionKey: "bmV3"}

	for _, isV3 := range []bool{false, true} {
		s.Run(lo.Ternary(isV3, "V3", "V2"), func() {
			cipher := &emptyUnsafeKeyCipher{key: []byte("new")}
			s.T().Cleanup(hookutil.SetTestCipher(cipher))
			pack := new(SyncPack).WithCollectionID(s.collectionID).WithPartitionID(s.partitionID).
				WithSegmentID(s.segmentID).WithChannelName(s.channelName).WithInsertData([]*storage.InsertData{s.getInsertBuffer()})
			root := s.T().TempDir()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
			var opened int
			var err error
			if !isV3 {
				openMock := mockey.Mock(packed.NewPackedWriter).To(func(_ []string, _ *arrow.Schema, _, _ int64,
					_ []storagecommon.ColumnGroup, _ *indexpb.StorageConfig, key *indexcgopb.StoragePluginContext,
				) (*packed.PackedWriter, error) {
					opened++
					s.Require().Equal(wantCtx, key)
					return nil, retry.Unrecoverable(merr.ErrSegcoreUnsupported)
				}).Build()
				defer openMock.UnPatch()
				_, _, err = NewBulkPackWriterV2(s.metacache, schema, s.chunkManager, s.allocator, packed.DefaultWriteBufferSize, 0, cfg, colGroups, retryOpts...).writeInserts(context.Background(), pack)
			} else {
				openMock := mockey.Mock(packed.NewFFIPackedWriter).To(func(_ string, _ *arrow.Schema,
					_ []storagecommon.ColumnGroup, _ *indexpb.StorageConfig, key *indexcgopb.StoragePluginContext, _ ...map[string]string,
				) (*packed.FFIPackedWriter, error) {
					opened++
					s.Require().Equal(wantCtx, key)
					return nil, merr.ErrSegcoreUnsupported
				}).Build()
				defer openMock.UnPatch()
				basePath := path.Join(root, "insert_log/1/2/3")
				_, _, err = NewBulkPackWriterV3(s.metacache, schema, s.chunkManager, s.allocator, packed.DefaultWriteBufferSize, 0, cfg, colGroups,
					packed.MarshalManifestPath(basePath, packed.ManifestEarliest), retryOpts...).writeInserts(context.Background(), pack, basePath)
			}
			s.Require().ErrorIs(err, merr.ErrSegcoreUnsupported)
			s.Require().Equal(2, cipher.calls)
			s.Require().Equal(1, opened)
		})
	}
}

func (s *SyncTaskSuite) runTestRunNormal(storageVersion int64) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.broker.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).Return(nil)

	seg := s.createSegment(storageVersion)

	s.metacache.EXPECT().GetSegmentByID(s.segmentID).Return(seg, true)
	s.metacache.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg})
	s.metacache.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
	}).Return()

	isDataReleased := func(task *SyncTask) bool {
		return task.pack.insertData == nil &&
			task.pack.deltaData == nil &&
			task.pack.bm25Stats == nil
	}

	s.Run("without_data", func() {
		task := s.getSuiteSyncTask(new(SyncPack).WithCheckpoint(
			&msgpb.MsgPosition{
				ChannelName: s.channelName,
				MsgID:       []byte{1, 2, 3, 4},
				Timestamp:   100,
			}))
		task.WithMetaWriter(BrokerMetaWriter(s.broker, 1))
		err := task.Run(ctx)
		s.NoError(err)
		s.True(isDataReleased(task)) // data should be released after task finished
	})

	s.Run("with_insert_delete_cp", func() {
		task := s.getSuiteSyncTask(
			new(SyncPack).
				WithInsertData([]*storage.InsertData{s.getInsertBuffer()}).
				WithCheckpoint(&msgpb.MsgPosition{
					ChannelName: s.channelName,
					MsgID:       []byte{1, 2, 3, 4},
					Timestamp:   100,
				}))
		task.WithMetaWriter(BrokerMetaWriter(s.broker, 1)).WithSchema(s.schema)

		err := task.Run(ctx)
		s.NoError(err)
		s.True(isDataReleased(task)) // data should be released after task finished
	})

	s.Run("with_flush", func() {
		task := s.getSuiteSyncTask(
			new(SyncPack).
				WithInsertData([]*storage.InsertData{s.getInsertBuffer()}).
				WithFlush().
				WithCheckpoint(&msgpb.MsgPosition{
					ChannelName: s.channelName,
					MsgID:       []byte{1, 2, 3, 4},
					Timestamp:   100,
				}))
		task.WithMetaWriter(BrokerMetaWriter(s.broker, 1)).WithSchema(s.schema)
		err := task.Run(ctx)
		s.NoError(err)
		s.True(isDataReleased(task)) // data should be released after task finished
	})

	s.Run("with_drop", func() {
		s.metacache.EXPECT().RemoveSegments(mock.Anything, mock.Anything).Return(nil).Once()
		task := s.getSuiteSyncTask(new(SyncPack).
			WithDeleteData(s.getDeleteBuffer()).
			WithDrop().
			WithCheckpoint(&msgpb.MsgPosition{
				ChannelName: s.channelName,
				MsgID:       []byte{1, 2, 3, 4},
				Timestamp:   100,
			}))
		task.WithMetaWriter(BrokerMetaWriter(s.broker, 1)).WithSchema(s.schema)
		err := task.Run(ctx)
		s.NoError(err)
		s.True(isDataReleased(task)) // data should be released after task finished
	})
}

func (s *SyncTaskSuite) TestRunStorageV3WithFlush() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.broker.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).Return(nil)

	seg := s.createSegment(storage.StorageV3)

	s.metacache.EXPECT().GetSegmentByID(s.segmentID).Return(seg, true)
	s.metacache.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg})
	s.metacache.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
	}).Return()

	task := s.getSuiteSyncTask(
		new(SyncPack).
			WithInsertData([]*storage.InsertData{s.getInsertBuffer()}).
			WithFlush().
			WithCheckpoint(&msgpb.MsgPosition{
				ChannelName: s.channelName,
				MsgID:       []byte{1, 2, 3, 4},
				Timestamp:   100,
			}))
	task.WithMetaWriter(BrokerMetaWriter(s.broker, 1)).WithSchema(s.schema)

	err := task.Run(ctx)
	s.NoError(err)

	// Verify that the binlogs were properly captured
	// Note: For StorageV3, insertBinlogs is the only guaranteed non-nil field
	insertBinlogs, _, _, _ := task.Binlogs()
	s.NotNil(insertBinlogs)
}

func (s *SyncTaskSuite) TestRunStorageV3ManifestPathUpdated() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.broker.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).Return(nil)

	seg := s.createSegment(storage.StorageV3)
	originalManifestPath := seg.ManifestPath()

	s.metacache.EXPECT().GetSegmentByID(s.segmentID).Return(seg, true)
	s.metacache.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg})

	var capturedManifestPath string
	s.metacache.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Run(func(action metacache.SegmentAction, filters ...metacache.SegmentFilter) {
		action(seg)
		capturedManifestPath = seg.ManifestPath()
	}).Return()

	task := s.getSuiteSyncTask(
		new(SyncPack).
			WithInsertData([]*storage.InsertData{s.getInsertBuffer()}).
			WithCheckpoint(&msgpb.MsgPosition{
				ChannelName: s.channelName,
				MsgID:       []byte{1, 2, 3, 4},
				Timestamp:   100,
			}))
	task.WithMetaWriter(BrokerMetaWriter(s.broker, 1)).WithSchema(s.schema)

	err := task.Run(ctx)
	s.NoError(err)

	// Verify manifest path was updated after write (version should be incremented)
	s.NotEmpty(capturedManifestPath)
	// The manifest path should be different from original since version is incremented
	// Note: original has ver:-1, after write it should have a positive version
	if len(task.insertBinlogs) > 0 {
		s.NotEqual(originalManifestPath, capturedManifestPath)
	}
}

func (s *SyncTaskSuite) TestRunL0Segment() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.broker.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).Return(nil)

	s.Run("pure_delete_l0_flush", func() {
		bfs := pkoracle.NewBloomFilterSet()
		seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{Level: datapb.SegmentLevel_L0}, bfs, nil, metacache.NewEmptySegmentStats())
		s.metacache.EXPECT().GetSegmentByID(s.segmentID).Return(seg, true)
		s.metacache.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg})
		s.metacache.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Return()
		task := s.getSuiteSyncTask(new(SyncPack).
			WithDeleteData(s.getDeleteBuffer()).
			WithFlush().
			WithCheckpoint(&msgpb.MsgPosition{
				ChannelName: s.channelName,
				MsgID:       []byte{1, 2, 3, 4},
				Timestamp:   100,
			}))
		task.WithMetaWriter(BrokerMetaWriter(s.broker, 1)).WithSchema(s.schema)

		err := task.Run(ctx)
		s.NoError(err)
	})

	s.Run("pure_delete_l0_no_flush_storage_v2", func() {
		// should not affect l0 segment with storage v2
		bfs := pkoracle.NewBloomFilterSet()
		seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{Level: datapb.SegmentLevel_L0, StorageVersion: storage.StorageV2}, bfs, nil, metacache.NewEmptySegmentStats())
		s.metacache.EXPECT().GetSegmentByID(s.segmentID).Return(seg, true)
		s.metacache.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg})
		s.metacache.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Return()
		task := s.getSuiteSyncTask(new(SyncPack).
			WithDeleteData(s.getDeleteBuffer()).
			WithFlush().
			WithCheckpoint(&msgpb.MsgPosition{
				ChannelName: s.channelName,
				MsgID:       []byte{1, 2, 3, 4},
				Timestamp:   100,
			}))
		task.WithMetaWriter(BrokerMetaWriter(s.broker, 1)).WithSchema(s.schema)

		err := task.Run(ctx)
		s.NoError(err)
	})
}

func (s *SyncTaskSuite) TestRunError() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Run("segment_not_found", func() {
		s.metacache.EXPECT().GetSegmentByID(s.segmentID).Return(nil, false)
		flag := false
		handler := func(_ error) { flag = true }
		// segment not found should be ignored.
		task := s.getSuiteSyncTask(new(SyncPack)).WithFailureCallback(handler)

		err := task.Run(ctx)

		s.NoError(err)
		s.False(flag)
	})

	s.metacache.ExpectedCalls = nil
	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{}, pkoracle.NewBloomFilterSet(), nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(1000)(seg)
	s.metacache.EXPECT().GetSegmentByID(s.segmentID).Return(seg, true)
	s.metacache.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg})
	s.metacache.EXPECT().Collection().Return(s.collectionID).Maybe()
	s.metacache.EXPECT().GetSchema(mock.Anything).Return(s.schema).Maybe()

	s.Run("metawrite_fail", func() {
		s.broker.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).Return(errors.New("mocked"))

		task := s.getSuiteSyncTask(new(SyncPack).
			WithCheckpoint(&msgpb.MsgPosition{
				ChannelName: s.channelName,
				MsgID:       []byte{1, 2, 3, 4},
				Timestamp:   100,
			}))
		task.WithMetaWriter(BrokerMetaWriter(s.broker, 1, retry.Attempts(1)))

		err := task.Run(ctx)
		s.Error(err)
	})

	s.Run("chunk_manager_save_fail", func() {
		flag := false
		handler := func(_ error) { flag = true }
		s.chunkManager.ExpectedCalls = nil
		s.chunkManager.EXPECT().RootPath().Return("files")
		s.chunkManager.EXPECT().Write(mock.Anything, mock.Anything, mock.Anything).Return(merr.WrapErrIoPermissionDenied("mocked-key", errors.New("mocked")))
		task := s.getSuiteSyncTask(new(SyncPack).WithInsertData([]*storage.InsertData{s.getInsertBuffer()})).
			WithFailureCallback(handler).
			WithWriteRetryOptions(retry.AttemptAlways(), retry.MaxSleepTime(10*time.Second))

		err := task.Run(ctx)

		s.Error(err)
		s.True(flag)
	})
}

func (s *SyncTaskSuite) TestSyncTask_MarshalJSON() {
	t := &SyncTask{
		segmentID:   12345,
		batchRows:   100,
		level:       datapb.SegmentLevel_L0,
		tsFrom:      1000,
		tsTo:        2000,
		flushedSize: 1024,
		execTime:    2 * time.Second,
	}

	tm := &metricsinfo.SyncTask{
		SegmentID:    t.segmentID,
		BatchRows:    t.batchRows,
		SegmentLevel: t.level.String(),
		TSFrom:       tsoutil.PhysicalTimeFormat(t.tsFrom),
		TSTo:         tsoutil.PhysicalTimeFormat(t.tsTo),
		FlushSize:    t.flushedSize,
		RunningTime:  t.execTime.String(),
		NodeID:       paramtable.GetNodeID(),
	}
	expectedBytes, err := json.Marshal(tm)
	s.NoError(err)
	expectedJSON := string(expectedBytes)

	data, err := t.MarshalJSON()
	s.NoError(err)
	s.JSONEq(expectedJSON, string(data))
}

// TestSyncTask_MarshalJSONConcurrentWithRun serializes the task stats while
// Run writes flushedSize/execTime and releases the pack's delta data, the
// overlap a DataNode SyncTaskKey metrics request can hit. The race detector
// reports any unsynchronized access between the two.
func (s *SyncTaskSuite) TestSyncTask_MarshalJSONConcurrentWithRun() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.broker.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).Return(nil)

	bfs := pkoracle.NewBloomFilterSet()
	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{Level: datapb.SegmentLevel_L0}, bfs, nil, metacache.NewEmptySegmentStats())
	s.metacache.EXPECT().GetSegmentByID(s.segmentID).Return(seg, true)
	s.metacache.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg})
	s.metacache.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Return()
	deleteData := s.getDeleteBuffer()
	task := s.getSuiteSyncTask(new(SyncPack).
		WithDeleteData(deleteData).
		WithFlush().
		WithCheckpoint(&msgpb.MsgPosition{
			ChannelName: s.channelName,
			MsgID:       []byte{1, 2, 3, 4},
			Timestamp:   100,
		}))
	task.WithMetaWriter(BrokerMetaWriter(s.broker, 1)).WithSchema(s.schema)

	before := &metricsinfo.SyncTask{}
	data, err := task.MarshalJSON()
	s.Require().NoError(err)
	s.Require().NoError(json.Unmarshal(data, before))
	s.Equal(deleteData.RowCount, before.DeltaRowCount)

	done := make(chan struct{})
	readerDone := make(chan struct{})
	stopReader := func() {
		close(done)
		<-readerDone
	}
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-done:
				return
			default:
			}
			_, err := task.MarshalJSON()
			s.NoError(err)
		}
	}()

	func() {
		defer stopReader()
		err = task.Run(ctx)
	}()
	s.NoError(err)

	after := &metricsinfo.SyncTask{}
	data, err = task.MarshalJSON()
	s.Require().NoError(err)
	s.Require().NoError(json.Unmarshal(data, after))
	s.Zero(after.DeltaRowCount)
	s.Positive(after.FlushSize)
}

func TestSyncTask(t *testing.T) {
	suite.Run(t, new(SyncTaskSuite))
}
