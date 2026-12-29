package syncmgr

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus/internal/flushcommon/broker"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

type MetaWriterSuite struct {
	suite.Suite

	broker    *broker.MockBroker
	metacache *metacache.MockMetaCache

	writer MetaWriter
}

func (s *MetaWriterSuite) SetupSuite() {
	paramtable.Get().Init(paramtable.NewBaseTable())
}

func (s *MetaWriterSuite) SetupTest() {
	s.broker = broker.NewMockBroker(s.T())
	s.metacache = metacache.NewMockMetaCache(s.T())
	s.writer = BrokerMetaWriter(s.broker, 1, retry.Attempts(1))
}

func (s *MetaWriterSuite) TestNormalSave() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bfs := pkoracle.NewBloomFilterSet()
	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1,
		Binlogs: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: "test"}},
			},
		},
		Statslogs: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: "test"}},
			},
		},
		Deltalogs: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: "test"}},
			},
		},
		Bm25Statslogs: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: "test"}},
			},
		},
	}, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(1000)(seg)
	s.metacache.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg})
	s.metacache.EXPECT().GetSegmentByID(mock.Anything).Return(seg, true)
	s.metacache.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Return()
	task := NewSyncTask().WithMetaCache(s.metacache).WithSyncPack(new(SyncPack))
	s.broker.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, req *datapb.SaveBinlogPathsRequest) error {
			s.Equal(1, len(req.Field2BinlogPaths))
			s.Equal(1, len(req.Field2Bm25LogPaths))
			s.Equal(1, len(req.Field2StatslogPaths))
			s.Equal(1, len(req.Deltalogs))
			return nil
		})

	err := s.writer.UpdateSync(ctx, task)
	s.NoError(err)
}

func (s *MetaWriterSuite) TestMisroutedRegistrationReturnsToTask() {
	task := newV3RetryTask(s.T())
	task.bm25Binlogs = map[int64]*datapb.FieldBinlog{102: {FieldID: 102, Binlogs: []*datapb.Binlog{{LogID: 5}}}}
	failed := mockey.Mock((*broker.MockBroker).SaveBinlogPaths).To(func(_ context.Context, req *datapb.SaveBinlogPathsRequest) error {
		s.Require().Len(req.GetField2Bm25LogPaths(), 1)
		return merr.WrapErrChannelMisrouted(req.GetChannel())
	}).Build()
	defer failed.UnPatch()
	err := BrokerMetaWriter(s.broker, 1, retry.Attempts(3)).UpdateSync(s.T().Context(), task)
	s.ErrorIs(err, merr.ErrChannelMisrouted)
	s.Equal(1, failed.MockTimes())
}

func (s *MetaWriterSuite) TestReturnError() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.broker.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).Return(errors.New("mocked"))

	bfs := pkoracle.NewBloomFilterSet()
	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{}, bfs, nil, metacache.NewEmptySegmentStats())
	metacache.UpdateNumOfRows(1000)(seg)
	s.metacache.EXPECT().GetSegmentByID(mock.Anything).Return(seg, true)
	s.metacache.EXPECT().GetSegmentsBy(mock.Anything, mock.Anything, mock.Anything).Return([]*metacache.SegmentInfo{seg})
	task := NewSyncTask().WithMetaCache(s.metacache).WithSyncPack(new(SyncPack))
	err := s.writer.UpdateSync(ctx, task)
	s.Error(err)
}

func TestMetaWriter(t *testing.T) {
	suite.Run(t, new(MetaWriterSuite))
}

func (s *MetaWriterSuite) TestV3PublishesCommittedManifestAndClearsCachedFiles() {
	task := newV3RetryTask(s.T()).WithMetaWriter(s.writer)
	deletes := &storage.DeleteData{}
	deletes.Append(storage.NewInt64PrimaryKey(2), 4)
	task.pack.WithDeleteData(deletes)
	old := []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 10}}}}
	task.metacache.UpdateSegments(metacache.MergeSegmentAction(
		metacache.UpdateBinlogs(old), metacache.UpdateStatslogs(old),
		metacache.UpdateBm25logs(old),
	), metacache.WithSegmentIDs(task.segmentID))
	s.broker.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *datapb.SaveBinlogPathsRequest) error {
			s.True(req.GetWithFullBinlogs())
			s.Empty(req.GetField2BinlogPaths())
			s.Empty(req.GetField2StatslogPaths())
			s.Empty(req.GetField2Bm25LogPaths())
			s.Empty(req.GetDeltalogs())
			s.EqualValues(3, req.GetCheckPoints()[0].GetNumOfRows())
			s.EqualValues(3, req.GetStats().GetFieldLogicalSizes().GetRowCount())
			requireV3RetryRows(s.T(), task, req.GetManifestPath())
			deltas, err := packed.GetDeltaLogPathsFromManifest(req.GetManifestPath(), task.storageConfig)
			s.Require().NoError(err)
			s.Len(deltas, 1)
			s.EqualValues(1, req.GetStats().GetDeltaBinlogCount())
			segment, ok := task.metacache.GetSegmentByID(task.segmentID)
			s.Require().True(ok)
			s.NotEmpty(segment.Binlogs(), "old metadata must remain until acknowledgement")
			return nil
		}).Once()
	s.Require().NoError(task.Run(s.T().Context()))
	segment, ok := task.metacache.GetSegmentByID(task.segmentID)
	s.Require().True(ok)
	s.Empty(segment.Binlogs())
	s.Empty(segment.Statslogs())
	s.Empty(segment.Bm25logs())
	s.Empty(segment.Deltalogs())
	s.NotEmpty(segment.GetCurrentSplit())
}
