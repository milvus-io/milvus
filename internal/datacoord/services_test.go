package datacoord

import (
	"context"
	"fmt"
	"math/rand"
	"path"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/externalrefresh"
	"github.com/milvus-io/milvus/internal/datacoord/gc"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/segment"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	mocks2 "github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/mocks/mock_storage"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_balancer"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	types2 "github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type ServerSuite struct {
	suite.Suite

	testServer   *Server
	mockMixCoord *mocks2.MixCoord
}

func (s *ServerSuite) SetupSuite() {
	snmanager.ResetStreamingNodeManager()
	b := mock_balancer.NewMockBalancer(s.T())
	b.EXPECT().WatchChannelAssignments(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, cb balancer.WatchChannelAssignmentsCallback) error {
		<-ctx.Done()
		return ctx.Err()
	})
	b.EXPECT().GetLatestWALLocated(mock.Anything, mock.Anything).Return(0, true).Maybe()
	balance.Register(b)
}

func (s *ServerSuite) SetupTest() {
	s.testServer = newTestServer(s.T())
	s.mockMixCoord = mocks2.NewMixCoord(s.T())
	s.testServer.mixCoord = s.mockMixCoord
}

func (s *ServerSuite) TearDownTest() {
	if s.testServer != nil {
		mlog.Info(context.TODO(), "ServerSuite tears down test", mlog.String("name", s.T().Name()))
		closeTestServer(s.T(), s.testServer)
	}
}

func TestServerSuite(t *testing.T) {
	suite.Run(t, new(ServerSuite))
}

func (s *ServerSuite) TestGetFlushState_ByFlushTs() {
	s.mockMixCoord.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
		if req.CollectionID == 0 {
			return &milvuspb.DescribeCollectionResponse{
				Status:              merr.Success(),
				CollectionID:        0,
				VirtualChannelNames: []string{"ch1"},
			}, nil
		}
		return &milvuspb.DescribeCollectionResponse{
			Status:       merr.Success(),
			CollectionID: 1,
		}, nil
	})
	tests := []struct {
		description string
		inTs        Timestamp

		expected bool
	}{
		{"channel cp > flush ts", 11, true},
		{"channel cp = flush ts", 12, true},
		{"channel cp < flush ts", 13, false},
	}

	err := s.testServer.meta.UpdateChannelCheckpoint(context.TODO(), "ch1", &msgpb.MsgPosition{
		MsgID:     []byte{1},
		Timestamp: 12,
	})
	s.Require().NoError(err)
	for _, test := range tests {
		s.Run(test.description, func() {
			resp, err := s.testServer.GetFlushState(context.TODO(), &datapb.GetFlushStateRequest{FlushTs: test.inTs})
			s.NoError(err)
			s.EqualValues(&milvuspb.GetFlushStateResponse{
				Status:  merr.Success(),
				Flushed: test.expected,
			}, resp)
		})
	}

	resp, err := s.testServer.GetFlushState(context.TODO(), &datapb.GetFlushStateRequest{CollectionID: 1, FlushTs: 13})
	s.NoError(err)
	s.EqualValues(&milvuspb.GetFlushStateResponse{
		Status:  merr.Success(),
		Flushed: true,
	}, resp)
}

func (s *ServerSuite) TestGetFlushState_ByFlushTsMissingCheckpoint() {
	s.mockMixCoord.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		Status:              merr.Success(),
		CollectionID:        0,
		VirtualChannelNames: []string{"missing-cp-channel"},
	}, nil)

	resp, err := s.testServer.GetFlushState(context.TODO(), &datapb.GetFlushStateRequest{FlushTs: 13})
	s.NoError(err)
	s.EqualValues(&milvuspb.GetFlushStateResponse{
		Status:  merr.Success(),
		Flushed: false,
	}, resp)
}

func (s *ServerSuite) TestGetFlushState_BySegment() {
	s.mockMixCoord.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
		return &milvuspb.DescribeCollectionResponse{
			Status:              merr.Success(),
			VirtualChannelNames: []string{"ch1"},
		}, nil
	})
	tests := []struct {
		description string
		segID       int64
		state       commonpb.SegmentState

		expected bool
	}{
		{"flushed seg1", 1, commonpb.SegmentState_Flushed, true},
		{"flushed seg2", 2, commonpb.SegmentState_Flushed, true},
		{"sealed seg3", 3, commonpb.SegmentState_Sealed, false},
		{"compacted/dropped seg4", 4, commonpb.SegmentState_Dropped, true},
	}

	for _, test := range tests {
		s.Run(test.description, func() {
			err := s.testServer.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:    test.segID,
					State: test.state,
				},
			})

			s.Require().NoError(err)
			err = s.testServer.meta.UpdateChannelCheckpoint(context.TODO(), "ch1", &msgpb.MsgPosition{
				MsgID:     []byte{1},
				Timestamp: 12,
			})
			s.Require().NoError(err)

			resp, err := s.testServer.GetFlushState(context.TODO(), &datapb.GetFlushStateRequest{SegmentIDs: []int64{test.segID}})
			s.NoError(err)
			s.EqualValues(&milvuspb.GetFlushStateResponse{
				Status:  merr.Success(),
				Flushed: test.expected,
			}, resp)
		})
	}
}

func (s *ServerSuite) TestSaveBinlogPath_ClosedServer() {
	s.TearDownTest()
	resp, err := s.testServer.SaveBinlogPaths(context.Background(), &datapb.SaveBinlogPathsRequest{
		SegmentID: 1,
		Channel:   "test",
	})
	s.NoError(err)
	s.ErrorIs(merr.Error(resp), merr.ErrServiceNotReady)
}

func (s *ServerSuite) TestSaveBinlogPath_ChannelNotMatch() {
	resp, err := s.testServer.SaveBinlogPaths(context.Background(), &datapb.SaveBinlogPathsRequest{
		Base: &commonpb.MsgBase{
			SourceID: 1,
		},
		SegmentID: 1,
		Channel:   "test",
	})
	s.NoError(err)
	s.ErrorIs(merr.Error(resp), merr.ErrChannelNotFound)
}

func (s *ServerSuite) TestSaveBinlogPath_SaveUnhealthySegment() {
	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 0})

	segments := map[int64]commonpb.SegmentState{
		1: commonpb.SegmentState_NotExist,
		2: commonpb.SegmentState_Dropped,
	}
	for segID, state := range segments {
		info := &datapb.SegmentInfo{
			ID:            segID,
			InsertChannel: "ch1",
			State:         state,
		}
		err := s.testServer.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(info))
		s.Require().NoError(err)
	}

	tests := []struct {
		description string
		inSeg       int64

		expectedError error
	}{
		{"segment not exist", 1, merr.ErrSegmentNotFound},
		{"segment dropped", 2, nil},
		{"segment not in meta", 3, merr.ErrSegmentNotFound},
	}

	for _, test := range tests {
		s.Run(test.description, func() {
			ctx := context.Background()
			resp, err := s.testServer.SaveBinlogPaths(ctx, &datapb.SaveBinlogPathsRequest{
				Base: &commonpb.MsgBase{
					Timestamp: uint64(time.Now().Unix()),
				},
				SegmentID: test.inSeg,
				Channel:   "ch1",
			})
			s.NoError(err)
			s.ErrorIs(merr.Error(resp), test.expectedError)
		})
	}
}

func (s *ServerSuite) TestSaveBinlogPath_StorageVersionImmutable() {
	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 0})
	info := &datapb.SegmentInfo{
		ID:             10,
		InsertChannel:  "ch1",
		State:          commonpb.SegmentState_Growing,
		Level:          datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV2,
	}
	err := s.testServer.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(info))
	s.Require().NoError(err)

	resp, err := s.testServer.SaveBinlogPaths(context.Background(), &datapb.SaveBinlogPathsRequest{
		Base: &commonpb.MsgBase{
			Timestamp: uint64(time.Now().Unix()),
		},
		SegmentID:      10,
		Channel:        "ch1",
		StorageVersion: storage.StorageV3,
	})
	s.NoError(err)
	s.ErrorIs(merr.Error(resp), merr.ErrDataIntegrity)

	resp, err = s.testServer.SaveBinlogPaths(context.Background(), &datapb.SaveBinlogPathsRequest{
		Base: &commonpb.MsgBase{
			Timestamp: uint64(time.Now().Unix()),
		},
		SegmentID: 10,
		Channel:   "ch1",
	})
	s.NoError(err)
	s.ErrorIs(merr.Error(resp), merr.ErrDataIntegrity)
	seg := s.testServer.meta.GetSegment(context.TODO(), 10)
	s.EqualValues(storage.StorageV2, seg.GetStorageVersion())

	info = &datapb.SegmentInfo{
		ID:             11,
		InsertChannel:  "ch1",
		State:          commonpb.SegmentState_Growing,
		Level:          datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV1,
	}
	err = s.testServer.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(info))
	s.Require().NoError(err)

	resp, err = s.testServer.SaveBinlogPaths(context.Background(), &datapb.SaveBinlogPathsRequest{
		Base: &commonpb.MsgBase{
			Timestamp: uint64(time.Now().Unix()),
		},
		SegmentID:      11,
		Channel:        "ch1",
		StorageVersion: storage.StorageV2,
	})
	s.NoError(err)
	s.ErrorIs(merr.Error(resp), merr.ErrDataIntegrity)
	seg = s.testServer.meta.GetSegment(context.TODO(), 11)
	s.EqualValues(storage.StorageV1, seg.GetStorageVersion())
}

func (s *ServerSuite) TestSaveBinlogPath_SaveDroppedSegment() {
	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 0})

	segments := map[int64]commonpb.SegmentState{
		0: commonpb.SegmentState_Flushed,
		1: commonpb.SegmentState_Sealed,
		2: commonpb.SegmentState_Sealed,
	}
	for segID, state := range segments {
		numOfRows := int64(100)
		if segID == 2 {
			numOfRows = 0
		}
		info := &datapb.SegmentInfo{
			ID:            segID,
			InsertChannel: "ch1",
			State:         state,
			Level:         datapb.SegmentLevel_L1,
			NumOfRows:     numOfRows,
		}
		err := s.testServer.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(info))
		s.Require().NoError(err)
	}

	tests := []struct {
		description string
		inSegID     int64
		inDropped   bool
		inFlushed   bool
		numOfRows   int64

		expectedState commonpb.SegmentState
	}{
		{"segID=0, flushed to dropped", 0, true, false, 100, commonpb.SegmentState_Dropped},
		{"segID=1, sealed to flushing", 1, false, true, 100, commonpb.SegmentState_Flushed},
		// empty segment flush should be dropped directly.
		{"segID=2, sealed to dropped", 2, false, true, 0, commonpb.SegmentState_Dropped},
	}

	paramtable.Get().Save(paramtable.Get().DataCoordCfg.EnableAutoCompaction.Key, "False")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.EnableAutoCompaction.Key)
	for _, test := range tests {
		s.Run(test.description, func() {
			ctx := context.Background()
			resp, err := s.testServer.SaveBinlogPaths(ctx, &datapb.SaveBinlogPathsRequest{
				Base: &commonpb.MsgBase{
					Timestamp: uint64(time.Now().Unix()),
				},
				SegmentID: test.inSegID,
				Channel:   "ch1",
				Flushed:   test.inFlushed,
				Dropped:   test.inDropped,
			})
			s.NoError(err)
			s.EqualValues(resp.ErrorCode, commonpb.ErrorCode_Success)

			seg := s.testServer.meta.GetSegment(context.TODO(), test.inSegID)
			s.NotNil(seg)
			s.EqualValues(0, len(seg.GetBinlogs()))
			s.EqualValues(seg.NumOfRows, test.numOfRows)

			s.Equal(test.expectedState, seg.GetState())
		})
	}
}

func (s *ServerSuite) TestSaveBinlogPath_TextRequiresStorageV3Manifest() {
	s.testServer.meta.AddCollection(&meta.CollectionInfo{
		ID: 0,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, DataType: schemapb.DataType_Text},
			},
		},
	})

	addSegment := func(segmentID int64, state commonpb.SegmentState, storageVersion int64) {
		err := s.testServer.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             segmentID,
			CollectionID:   0,
			PartitionID:    1,
			InsertChannel:  "ch1",
			State:          state,
			Level:          datapb.SegmentLevel_L1,
			NumOfRows:      1,
			StorageVersion: storageVersion,
		}))
		s.Require().NoError(err)
	}

	saveBinlog := func(segmentID int64, flushed bool, storageVersion int64, binlogs []*datapb.FieldBinlog) *commonpb.Status {
		resp, err := s.testServer.SaveBinlogPaths(context.Background(), &datapb.SaveBinlogPathsRequest{
			Base:              &commonpb.MsgBase{Timestamp: uint64(time.Now().Unix())},
			SegmentID:         segmentID,
			CollectionID:      0,
			PartitionID:       1,
			Channel:           "ch1",
			SegLevel:          datapb.SegmentLevel_L1,
			Flushed:           flushed,
			StorageVersion:    storageVersion,
			Field2BinlogPaths: binlogs,
		})
		s.NoError(err)
		return resp
	}

	// Reject: a V3 segment requires a non-empty StorageV3 manifest path.
	addSegment(10, commonpb.SegmentState_Sealed, storage.StorageV3)
	resp := saveBinlog(10, true, storage.StorageV3, nil)
	s.ErrorIs(merr.Error(resp), merr.ErrParameterInvalid)

	// Reject: a V3 sync without a manifest path, even when not flushing.
	resp = saveBinlog(10, false, storage.StorageV3, nil)
	s.ErrorIs(merr.Error(resp), merr.ErrParameterInvalid)

	// Reject: a V2 segment whose data actually carries a TEXT column.
	addSegment(11, commonpb.SegmentState_Sealed, storage.StorageV2)
	resp = saveBinlog(11, true, storage.StorageV2, []*datapb.FieldBinlog{
		{FieldID: 101, Binlogs: []*datapb.Binlog{{LogPath: "files/insert_log/0/1/11/101/1", EntriesNum: 1}}},
	})
	s.ErrorIs(merr.Error(resp), merr.ErrParameterInvalid)
	s.ErrorContains(merr.Error(resp), "must be saved with StorageV3 manifest")

	// Allow: a legacy V2 segment with no binlogs at all (no TEXT column).
	addSegment(12, commonpb.SegmentState_Sealed, storage.StorageV2)
	resp = saveBinlog(12, true, storage.StorageV2, nil)
	s.True(merr.Ok(resp))

	// Allow: a legacy V2 segment carrying only non-TEXT columns.
	addSegment(13, commonpb.SegmentState_Sealed, storage.StorageV2)
	resp = saveBinlog(13, true, storage.StorageV2, []*datapb.FieldBinlog{
		{FieldID: 100, Binlogs: []*datapb.Binlog{{LogPath: "files/insert_log/0/1/13/100/1", EntriesNum: 1}}},
	})
	s.True(merr.Ok(resp))

	// Dropped segments are exempt from the TEXT storage validation.
	addSegment(14, commonpb.SegmentState_Dropped, storage.StorageV2)
	resp = saveBinlog(14, true, storage.StorageV2, nil)
	s.True(merr.Ok(resp))
}

func (s *ServerSuite) TestSaveBinlogPath_L0Segment() {
	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 0})

	seg := s.testServer.meta.GetHealthySegment(context.TODO(), 1)
	s.Require().Nil(seg)
	ctx := context.Background()
	resp, err := s.testServer.SaveBinlogPaths(ctx, &datapb.SaveBinlogPathsRequest{
		Base: &commonpb.MsgBase{
			Timestamp: uint64(time.Now().Unix()),
		},
		SegmentID:    1,
		PartitionID:  1,
		CollectionID: 0,
		SegLevel:     datapb.SegmentLevel_L0,
		Channel:      "ch1",
		Deltalogs: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "/by-dev/test/0/1/1/1/1",
						EntriesNum: 5,
					},
					{
						LogPath:    "/by-dev/test/0/1/1/1/2",
						EntriesNum: 5,
					},
				},
			},
		},
		CheckPoints: []*datapb.CheckPoint{
			{
				SegmentID: 1,
				Position: &msgpb.MsgPosition{
					ChannelName: "ch1",
					MsgID:       []byte{1, 2, 3},
					MsgGroup:    "",
					Timestamp:   0,
				},
				NumOfRows: 12,
			},
		},
		Flushed: true,
	})
	s.NoError(err)
	s.EqualValues(resp.ErrorCode, commonpb.ErrorCode_Success)

	seg = s.testServer.meta.GetHealthySegment(context.TODO(), 1)
	s.NotNil(seg)
	s.EqualValues(datapb.SegmentLevel_L0, seg.GetLevel())
}

func (s *ServerSuite) TestSaveBinlogPath_NormalCase() {
	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 0})

	segments := map[int64]int64{
		0: 0,
		1: 0,
		2: 0,
		3: 0,
	}
	for segID, collID := range segments {
		info := &datapb.SegmentInfo{
			ID:            segID,
			CollectionID:  collID,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Growing,
		}
		err := s.testServer.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(info))
		s.Require().NoError(err)
	}

	ctx := context.Background()

	resp, err := s.testServer.SaveBinlogPaths(ctx, &datapb.SaveBinlogPathsRequest{
		Base: &commonpb.MsgBase{
			Timestamp: uint64(time.Now().Unix()),
		},
		SegmentID:    1,
		CollectionID: 0,
		Channel:      "ch1",
		Field2BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "/by-dev/test/0/1/1/1/1",
						EntriesNum: 5,
					},
					{
						LogPath:    "/by-dev/test/0/1/1/1/2",
						EntriesNum: 5,
					},
				},
			},
		},
		Field2StatslogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "/by-dev/test_stats/0/1/1/1/1",
						EntriesNum: 5,
					},
					{
						LogPath:    "/by-dev/test_stats/0/1/1/1/2",
						EntriesNum: 5,
					},
				},
			},
		},
		CheckPoints: []*datapb.CheckPoint{
			{
				SegmentID: 1,
				Position: &msgpb.MsgPosition{
					ChannelName: "ch1",
					MsgID:       []byte{1, 2, 3},
					MsgGroup:    "",
					Timestamp:   0,
				},
				NumOfRows: 12,
			},
		},
		Flushed: false,
	})
	s.NoError(err)
	s.EqualValues(resp.ErrorCode, commonpb.ErrorCode_Success)

	seg := s.testServer.meta.GetHealthySegment(context.TODO(), 1)
	s.NotNil(seg)
	binlogs := seg.GetBinlogs()
	s.EqualValues(1, len(binlogs))
	fieldBinlogs := binlogs[0]
	s.NotNil(fieldBinlogs)
	s.EqualValues(2, len(fieldBinlogs.GetBinlogs()))
	s.EqualValues(1, fieldBinlogs.GetFieldID())
	s.EqualValues("", fieldBinlogs.GetBinlogs()[0].GetLogPath())
	s.EqualValues(int64(1), fieldBinlogs.GetBinlogs()[0].GetLogID())
	s.EqualValues("", fieldBinlogs.GetBinlogs()[1].GetLogPath())
	s.EqualValues(int64(2), fieldBinlogs.GetBinlogs()[1].GetLogID())

	s.EqualValues(seg.DmlPosition.ChannelName, "ch1")
	s.EqualValues(seg.DmlPosition.MsgID, []byte{1, 2, 3})
	s.EqualValues(seg.NumOfRows, 10)

	resp, err = s.testServer.SaveBinlogPaths(ctx, &datapb.SaveBinlogPathsRequest{
		Base: &commonpb.MsgBase{
			Timestamp: uint64(time.Now().Unix()),
		},
		SegmentID:           2,
		CollectionID:        0,
		Channel:             "ch1",
		Field2BinlogPaths:   []*datapb.FieldBinlog{},
		Field2StatslogPaths: []*datapb.FieldBinlog{},
		CheckPoints:         []*datapb.CheckPoint{},
		Flushed:             true,
	})
	s.NoError(err)
	s.EqualValues(resp.ErrorCode, commonpb.ErrorCode_Success)
	seg = s.testServer.meta.GetSegment(context.TODO(), 2)
	s.NotNil(seg)
	s.Equal(commonpb.SegmentState_Dropped, seg.GetState())

	resp, err = s.testServer.SaveBinlogPaths(ctx, &datapb.SaveBinlogPathsRequest{
		Base: &commonpb.MsgBase{
			Timestamp: uint64(time.Now().Unix()),
		},
		SegmentID:    3,
		CollectionID: 0,
		Channel:      "ch1",
		Field2BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "/by-dev/test/0/1/1/1/1",
						EntriesNum: 5,
					},
					{
						LogPath:    "/by-dev/test/0/1/1/1/2",
						EntriesNum: 5,
					},
				},
			},
		},
		Field2StatslogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "/by-dev/test_stats/0/1/1/1/1",
						EntriesNum: 5,
					},
					{
						LogPath:    "/by-dev/test_stats/0/1/1/1/2",
						EntriesNum: 5,
					},
				},
			},
		},
		CheckPoints: []*datapb.CheckPoint{
			{
				SegmentID: 3,
				Position: &msgpb.MsgPosition{
					ChannelName: "ch1",
					MsgID:       []byte{1, 2, 3},
					MsgGroup:    "",
					Timestamp:   0,
				},
				NumOfRows: 12,
			},
		},
		Flushed:         false,
		WithFullBinlogs: true,
	})
	s.NoError(err)
	s.EqualValues(resp.ErrorCode, commonpb.ErrorCode_Success)

	seg = s.testServer.meta.GetHealthySegment(context.TODO(), 3)
	s.NotNil(seg)
	binlogs = seg.GetBinlogs()
	s.EqualValues(1, len(binlogs))
	fieldBinlogs = binlogs[0]
	s.NotNil(fieldBinlogs)
	s.EqualValues(2, len(fieldBinlogs.GetBinlogs()))
	s.EqualValues(1, fieldBinlogs.GetFieldID())
	s.EqualValues("", fieldBinlogs.GetBinlogs()[0].GetLogPath())
	s.EqualValues(int64(1), fieldBinlogs.GetBinlogs()[0].GetLogID())
	s.EqualValues("", fieldBinlogs.GetBinlogs()[1].GetLogPath())
	s.EqualValues(int64(2), fieldBinlogs.GetBinlogs()[1].GetLogID())

	resp, err = s.testServer.SaveBinlogPaths(ctx, &datapb.SaveBinlogPathsRequest{
		Base: &commonpb.MsgBase{
			Timestamp: uint64(time.Now().Unix()),
		},
		SegmentID:    3,
		CollectionID: 0,
		Channel:      "ch1",
		Field2BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "/by-dev/test/0/1/1/1/1",
						EntriesNum: 5,
					},
					{
						LogPath:    "/by-dev/test/0/1/1/1/2",
						EntriesNum: 5,
					},
					{
						LogPath:    "/by-dev/test/0/1/1/1/3",
						EntriesNum: 5,
					},
				},
			},
		},
		Field2StatslogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "/by-dev/test_stats/0/1/1/1/1",
						EntriesNum: 5,
					},
					{
						LogPath:    "/by-dev/test_stats/0/1/1/1/2",
						EntriesNum: 5,
					},
					{
						LogPath:    "/by-dev/test_stats/0/1/1/1/3",
						EntriesNum: 5,
					},
				},
			},
		},
		CheckPoints: []*datapb.CheckPoint{
			{
				SegmentID: 3,
				Position: &msgpb.MsgPosition{
					ChannelName: "ch1",
					MsgID:       []byte{1, 2, 3},
					MsgGroup:    "",
					Timestamp:   1,
				},
				NumOfRows: 12,
			},
		},
		Flushed:         false,
		WithFullBinlogs: true,
	})
	s.NoError(err)
	s.EqualValues(resp.ErrorCode, commonpb.ErrorCode_Success)

	seg = s.testServer.meta.GetHealthySegment(context.TODO(), 3)
	s.NotNil(seg)
	binlogs = seg.GetBinlogs()
	s.EqualValues(1, len(binlogs))
	fieldBinlogs = binlogs[0]
	s.NotNil(fieldBinlogs)
	s.EqualValues(3, len(fieldBinlogs.GetBinlogs()))
	s.EqualValues(1, fieldBinlogs.GetFieldID())
	s.EqualValues("", fieldBinlogs.GetBinlogs()[0].GetLogPath())
	s.EqualValues(int64(1), fieldBinlogs.GetBinlogs()[0].GetLogID())
	s.EqualValues("", fieldBinlogs.GetBinlogs()[1].GetLogPath())
	s.EqualValues(int64(2), fieldBinlogs.GetBinlogs()[1].GetLogID())
	s.EqualValues("", fieldBinlogs.GetBinlogs()[2].GetLogPath())
	s.EqualValues(int64(3), fieldBinlogs.GetBinlogs()[2].GetLogID())

	resp, err = s.testServer.SaveBinlogPaths(ctx, &datapb.SaveBinlogPathsRequest{
		Base: &commonpb.MsgBase{
			Timestamp: uint64(time.Now().Unix()),
		},
		SegmentID:           3,
		CollectionID:        0,
		Channel:             "ch1",
		Field2BinlogPaths:   []*datapb.FieldBinlog{},
		Field2StatslogPaths: []*datapb.FieldBinlog{},
		CheckPoints: []*datapb.CheckPoint{
			{
				SegmentID: 3,
				Position: &msgpb.MsgPosition{
					ChannelName: "ch1",
					MsgID:       []byte{1, 2, 3},
					MsgGroup:    "",
					Timestamp:   0,
				},
				NumOfRows: 12,
			},
		},
		Flushed:         false,
		WithFullBinlogs: true,
	})
	s.NoError(err)
	s.EqualValues(resp.ErrorCode, commonpb.ErrorCode_Success)

	seg = s.testServer.meta.GetHealthySegment(context.TODO(), 3)
	s.NotNil(seg)
	binlogs = seg.GetBinlogs()
	s.EqualValues(1, len(binlogs))
	fieldBinlogs = binlogs[0]
	s.NotNil(fieldBinlogs)
	s.EqualValues(3, len(fieldBinlogs.GetBinlogs()))
	s.EqualValues(1, fieldBinlogs.GetFieldID())
	s.EqualValues("", fieldBinlogs.GetBinlogs()[0].GetLogPath())
	s.EqualValues(int64(1), fieldBinlogs.GetBinlogs()[0].GetLogID())
	s.EqualValues("", fieldBinlogs.GetBinlogs()[1].GetLogPath())
	s.EqualValues(int64(2), fieldBinlogs.GetBinlogs()[1].GetLogID())
	s.EqualValues("", fieldBinlogs.GetBinlogs()[2].GetLogPath())
	s.EqualValues(int64(3), fieldBinlogs.GetBinlogs()[2].GetLogID())
}

func (s *ServerSuite) TestFlush_NormalCase() {
	req := &datapb.FlushRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_Flush,
			MsgID:     0,
			Timestamp: 0,
			SourceID:  0,
		},
		DbID:         0,
		CollectionID: 0,
	}

	schema := meta.NewTestSchema()
	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 0, Schema: schema, Partitions: []int64{}, VChannelNames: []string{"channel-1"}})
	allocations, err := s.testServer.segmentManager.AllocSegment(context.TODO(), 0, 1, "channel-1", 1, storage.StorageV1)
	s.NoError(err)
	s.EqualValues(1, len(allocations))
	expireTs := allocations[0].ExpireTime
	segID := allocations[0].SegmentID

	info, err := s.testServer.segmentManager.AllocNewGrowingSegment(context.TODO(), segment.AllocNewGrowingSegmentRequest{
		CollectionID:         0,
		PartitionID:          1,
		SegmentID:            1,
		ChannelName:          "channel1-1",
		StorageVersion:       storage.StorageV1,
		IsCreatedByStreaming: true,
	})
	s.NoError(err)
	s.NotNil(info)

	resp, err := s.testServer.Flush(context.TODO(), req)
	s.NoError(err)
	s.EqualValues(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())

	s.testServer.meta.SetRowCount(segID, 1)
	ids, err := s.testServer.segmentManager.GetFlushableSegments(context.TODO(), "channel-1", expireTs)
	s.NoError(err)
	s.EqualValues(1, len(ids))
	s.EqualValues(segID, ids[0])
}

func (s *ServerSuite) TestFlush_CollectionNotExist() {
	req := &datapb.FlushRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_Flush,
			MsgID:     0,
			Timestamp: 0,
			SourceID:  0,
		},
		DbID:         0,
		CollectionID: 0,
	}

	resp, err := s.testServer.Flush(context.TODO(), req)
	s.NoError(err)
	s.EqualValues(commonpb.ErrorCode_CollectionNotExists, resp.GetStatus().GetErrorCode())

	mockHandler := meta.NewNMockHandler(s.T())
	mockHandler.EXPECT().GetCollection(mock.Anything, mock.Anything).
		Return(nil, errors.New("mock error"))
	s.testServer.handler = mockHandler

	resp2, err2 := s.testServer.Flush(context.TODO(), req)
	s.NoError(err2)
	s.EqualValues(commonpb.ErrorCode_UnexpectedError, resp2.GetStatus().GetErrorCode())
}

func (s *ServerSuite) TestFlush_ClosedServer() {
	s.TearDownTest()
	req := &datapb.FlushRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_Flush,
			MsgID:     0,
			Timestamp: 0,
			SourceID:  0,
		},
		DbID:         0,
		CollectionID: 0,
	}
	resp, err := s.testServer.Flush(context.Background(), req)
	s.NoError(err)
	s.ErrorIs(merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
}

func (s *ServerSuite) TestGetSegmentInfoChannel() {
	resp, err := s.testServer.GetSegmentInfoChannel(context.TODO(), nil)
	s.NoError(err)
	s.EqualValues(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	s.EqualValues(Params.CommonCfg.DataCoordSegmentInfo.GetValue(), resp.Value)
}

func (s *ServerSuite) TestGetSegmentInfo() {
	testSegmentID := int64(1)
	s.testServer.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:        1,
			Deltalogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 100}}}},
		},
	})

	s.testServer.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             2,
			Deltalogs:      []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 101}}}},
			CompactionFrom: []int64{1},
		},
	})

	resp, err := s.testServer.GetSegmentInfo(context.TODO(), &datapb.GetSegmentInfoRequest{
		SegmentIDs:       []int64{testSegmentID},
		IncludeUnHealthy: true,
	})
	s.NoError(err)
	s.EqualValues(2, len(resp.Infos[0].Deltalogs))
}

func (s *ServerSuite) TestAssignSegmentID() {
	s.TearDownTest()
	const collID = 100
	const collIDInvalid = 101
	const partID = 0
	const channel0 = "channel0"

	s.Run("assign segment normally", func() {
		s.SetupTest()
		defer s.TearDownTest()

		schema := meta.NewTestSchema()
		s.testServer.meta.AddCollection(&meta.CollectionInfo{
			ID:         collID,
			Schema:     schema,
			Partitions: []int64{},
		})
		req := &datapb.SegmentIDRequest{
			Count:        1000,
			ChannelName:  channel0,
			CollectionID: collID,
			PartitionID:  partID,
		}

		resp, err := s.testServer.AssignSegmentID(context.TODO(), &datapb.AssignSegmentIDRequest{
			NodeID:            0,
			PeerRole:          "",
			SegmentIDRequests: []*datapb.SegmentIDRequest{req},
		})
		s.NoError(err)
		s.EqualValues(1, len(resp.SegIDAssignments))
		assign := resp.SegIDAssignments[0]
		s.EqualValues(commonpb.ErrorCode_Success, assign.GetStatus().GetErrorCode())
		s.EqualValues(collID, assign.CollectionID)
		s.EqualValues(partID, assign.PartitionID)
		s.EqualValues(channel0, assign.ChannelName)
		s.EqualValues(1000, assign.Count)
	})

	s.Run("with closed server", func() {
		s.SetupTest()
		s.TearDownTest()

		req := &datapb.SegmentIDRequest{
			Count:        100,
			ChannelName:  channel0,
			CollectionID: collID,
			PartitionID:  partID,
		}
		resp, err := s.testServer.AssignSegmentID(context.Background(), &datapb.AssignSegmentIDRequest{
			NodeID:            0,
			PeerRole:          "",
			SegmentIDRequests: []*datapb.SegmentIDRequest{req},
		})
		s.NoError(err)
		s.ErrorIs(merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
	})

	s.Run("assign segment with invalid collection", func() {
		s.SetupTest()
		defer s.TearDownTest()

		schema := meta.NewTestSchema()
		s.testServer.meta.AddCollection(&meta.CollectionInfo{
			ID:         collID,
			Schema:     schema,
			Partitions: []int64{},
		})
		req := &datapb.SegmentIDRequest{
			Count:        1000,
			ChannelName:  channel0,
			CollectionID: collIDInvalid,
			PartitionID:  partID,
		}

		resp, err := s.testServer.AssignSegmentID(context.TODO(), &datapb.AssignSegmentIDRequest{
			NodeID:            0,
			PeerRole:          "",
			SegmentIDRequests: []*datapb.SegmentIDRequest{req},
		})
		s.NoError(err)
		s.EqualValues(1, len(resp.SegIDAssignments))
	})
}

func TestBroadcastAlteredCollection(t *testing.T) {
	t.Run("test server is closed", func(t *testing.T) {
		s := &Server{}
		s.stateCode.Store(commonpb.StateCode_Initializing)
		ctx := context.Background()
		resp, err := s.BroadcastAlteredCollection(ctx, nil)
		assert.NotNil(t, resp.Reason)
		assert.NoError(t, err)
	})

	t.Run("test meta non exist", func(t *testing.T) {
		s := &Server{meta: &meta.Meta{Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()}}
		s.stateCode.Store(commonpb.StateCode_Healthy)
		ctx := context.Background()
		req := &datapb.AlterCollectionRequest{
			CollectionID: 1,
			PartitionIDs: []int64{1},
			Properties:   []*commonpb.KeyValuePair{{Key: "k", Value: "v"}},
		}
		resp, err := s.BroadcastAlteredCollection(ctx, req)
		assert.NotNil(t, resp)
		assert.NoError(t, err)
		assert.Equal(t, 1, s.meta.Collections.Len())
	})

	t.Run("test update meta", func(t *testing.T) {
		collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
		collections.Insert(1, &meta.CollectionInfo{ID: 1})
		s := &Server{meta: &meta.Meta{Collections: collections}}
		s.stateCode.Store(commonpb.StateCode_Healthy)
		ctx := context.Background()
		req := &datapb.AlterCollectionRequest{
			CollectionID: 1,
			PartitionIDs: []int64{1},
			Properties:   []*commonpb.KeyValuePair{{Key: "k", Value: "v"}},
		}

		coll, ok := s.meta.Collections.Get(1)
		assert.True(t, ok)
		assert.Nil(t, coll.Properties)
		resp, err := s.BroadcastAlteredCollection(ctx, req)
		assert.NotNil(t, resp)
		assert.NoError(t, err)
		coll, ok = s.meta.Collections.Get(1)
		assert.True(t, ok)
		assert.NotNil(t, coll.Properties)
	})
}

func TestServer_GcConfirm(t *testing.T) {
	t.Run("closed server", func(t *testing.T) {
		s := &Server{}
		s.stateCode.Store(commonpb.StateCode_Initializing)
		resp, err := s.GcConfirm(context.TODO(), &datapb.GcConfirmRequest{CollectionId: 100, PartitionId: 10000})
		assert.NoError(t, err)
		assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("normal case", func(t *testing.T) {
		s := &Server{}
		s.stateCode.Store(commonpb.StateCode_Healthy)

		m := &meta.Meta{}
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().ListReshardTasks(mock.Anything).Return(nil, nil).Maybe()
		catalog.EXPECT().ListImportTasksV3(mock.Anything).Return(nil, nil).Maybe()
		m.Catalog = catalog

		catalog.On("GcConfirm",
			mock.Anything,
			mock.AnythingOfType("int64"),
			mock.AnythingOfType("int64")).
			Return(false)

		s.meta = m

		resp, err := s.GcConfirm(context.TODO(), &datapb.GcConfirmRequest{CollectionId: 100, PartitionId: 10000})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.False(t, resp.GetGcFinished())
	})
}

func TestGetRecoveryInfoV2(t *testing.T) {
	t.Run("test get recovery info with no segments", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)
		svr.mixCoordCreator = func(ctx context.Context) (types.MixCoord, error) {
			return meta.NewMockMixCoord(), nil
		}
		req := &datapb.GetRecoveryInfoRequestV2{
			CollectionID: 0,
		}
		resp, err := svr.GetRecoveryInfoV2(context.TODO(), req)
		assert.NoError(t, err)
		assert.EqualValues(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.EqualValues(t, 0, len(resp.GetSegments()))
		assert.EqualValues(t, 1, len(resp.GetChannels()))
	})

	createSegment := func(id, collectionID, partitionID, numOfRows int64, posTs uint64,
		channel string, state commonpb.SegmentState,
	) *datapb.SegmentInfo {
		return &datapb.SegmentInfo{
			ID:            id,
			CollectionID:  collectionID,
			PartitionID:   partitionID,
			InsertChannel: channel,
			NumOfRows:     numOfRows,
			State:         state,
			DmlPosition: &msgpb.MsgPosition{
				ChannelName: channel,
				MsgID:       []byte{},
				Timestamp:   posTs,
			},
			StartPosition: &msgpb.MsgPosition{
				ChannelName: "",
				MsgID:       []byte{},
				MsgGroup:    "",
				Timestamp:   0,
			},
		}
	}

	t.Run("test get earliest position of flushed segments as seek position", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		svr.mixCoordCreator = func(ctx context.Context) (types.MixCoord, error) {
			return meta.NewMockMixCoord(), nil
		}

		svr.meta.AddCollection(&meta.CollectionInfo{
			Schema: meta.NewTestSchema(),
		})

		err := svr.meta.UpdateChannelCheckpoint(context.TODO(), "vchan1", &msgpb.MsgPosition{
			ChannelName: "vchan1",
			Timestamp:   10,
			MsgID:       []byte{0, 0, 0, 0, 0, 0, 0, 0},
		})
		assert.NoError(t, err)

		err = svr.indexMeta.CreateIndex(context.TODO(), &model.Index{
			CollectionID: 0,
			FieldID:      2,
			IndexID:      rand.Int63n(1000),
		})
		assert.NoError(t, err)

		seg1 := createSegment(0, 0, 0, 100, 10, "vchan1", commonpb.SegmentState_Flushed)
		seg1.Binlogs = []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						EntriesNum: 20,
						LogID:      901,
					},
					{
						EntriesNum: 20,
						LogID:      902,
					},
					{
						EntriesNum: 20,
						LogID:      903,
					},
				},
			},
		}
		seg2 := createSegment(1, 0, 0, 100, 20, "vchan1", commonpb.SegmentState_Flushed)
		seg2.Binlogs = []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						EntriesNum: 30,
						LogID:      801,
					},
					{
						EntriesNum: 70,
						LogID:      802,
					},
				},
			},
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg1))
		assert.NoError(t, err)
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg2))
		assert.NoError(t, err)
		err = svr.indexMeta.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
			SegmentID: seg1.ID,
			BuildID:   seg1.ID,
		})
		assert.NoError(t, err)
		err = svr.indexMeta.FinishTask(&workerpb.IndexTaskInfo{
			BuildID: seg1.ID,
			State:   commonpb.IndexState_Finished,
		})
		assert.NoError(t, err)
		err = svr.indexMeta.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
			SegmentID: seg2.ID,
			BuildID:   seg2.ID,
		})
		assert.NoError(t, err)
		err = svr.indexMeta.FinishTask(&workerpb.IndexTaskInfo{
			BuildID: seg2.ID,
			State:   commonpb.IndexState_Finished,
		})
		assert.NoError(t, err)

		req := &datapb.GetRecoveryInfoRequestV2{
			CollectionID: 0,
		}
		resp, err := svr.GetRecoveryInfoV2(context.TODO(), req)
		assert.NoError(t, err)
		assert.EqualValues(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.EqualValues(t, 1, len(resp.GetChannels()))
		assert.EqualValues(t, 0, len(resp.GetChannels()[0].GetUnflushedSegmentIds()))
		// assert.ElementsMatch(t, []int64{0, 1}, resp.GetChannels()[0].GetFlushedSegmentIds())
		assert.EqualValues(t, 10, resp.GetChannels()[0].GetSeekPosition().GetTimestamp())
		// assert.EqualValues(t, 2, len(resp.GetSegments()))
		// Row count corrected from 100 + 100 -> 100 + 60.
		// assert.EqualValues(t, 160, resp.GetSegments()[0].GetNumOfRows()+resp.GetSegments()[1].GetNumOfRows())
	})

	t.Run("test get recovery of unflushed segments ", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)
		svr.mixCoordCreator = func(ctx context.Context) (types.MixCoord, error) {
			return meta.NewMockMixCoord(), nil
		}
		svr.meta.AddCollection(&meta.CollectionInfo{
			ID:     0,
			Schema: meta.NewTestSchema(),
		})

		err := svr.meta.UpdateChannelCheckpoint(context.TODO(), "vchan1", &msgpb.MsgPosition{
			ChannelName: "vchan1",
			Timestamp:   0,
			MsgID:       []byte{0, 0, 0, 0, 0, 0, 0, 0},
		})
		assert.NoError(t, err)

		seg1 := createSegment(3, 0, 0, 100, 30, "vchan1", commonpb.SegmentState_Growing)
		seg1.Binlogs = []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						EntriesNum: 20,
						LogID:      901,
					},
					{
						EntriesNum: 20,
						LogID:      902,
					},
					{
						EntriesNum: 20,
						LogID:      903,
					},
				},
			},
		}
		seg2 := createSegment(4, 0, 0, 100, 40, "vchan1", commonpb.SegmentState_Growing)
		seg2.Binlogs = []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						EntriesNum: 30,
						LogID:      801,
					},
					{
						EntriesNum: 70,
						LogID:      802,
					},
				},
			},
		}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg1))
		assert.NoError(t, err)
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg2))
		assert.NoError(t, err)

		req := &datapb.GetRecoveryInfoRequestV2{
			CollectionID: 0,
		}
		resp, err := svr.GetRecoveryInfoV2(context.TODO(), req)
		assert.NoError(t, err)
		assert.EqualValues(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.EqualValues(t, 0, len(resp.GetSegments()))
		assert.EqualValues(t, 1, len(resp.GetChannels()))
		assert.NotNil(t, resp.GetChannels()[0].SeekPosition)
		assert.NotEqual(t, 0, resp.GetChannels()[0].GetSeekPosition().GetTimestamp())
	})

	t.Run("test get binlogs", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)
		svr.mixCoordCreator = func(ctx context.Context) (types.MixCoord, error) {
			return meta.NewMockMixCoord(), nil
		}
		svr.meta.AddCollection(&meta.CollectionInfo{
			Schema: meta.NewTestSchema(),
		})

		binlogReq := &datapb.SaveBinlogPathsRequest{
			SegmentID:    10087,
			CollectionID: 0,
			Field2BinlogPaths: []*datapb.FieldBinlog{
				{
					FieldID: 1,
					Binlogs: []*datapb.Binlog{
						{
							LogID: 801,
						},
						{
							LogID: 801,
						},
					},
				},
			},
			Field2StatslogPaths: []*datapb.FieldBinlog{
				{
					FieldID: 1,
					Binlogs: []*datapb.Binlog{
						{
							LogID: 10000,
						},
						{
							LogID: 10000,
						},
					},
				},
			},
			Deltalogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{
							TimestampFrom: 0,
							TimestampTo:   1,
							LogPath:       metautil.BuildDeltaLogPath("a", 0, 100, 0, 100000),
							LogSize:       1,
							LogID:         100000,
						},
					},
				},
			},
			Flushed: true,
		}
		seg := createSegment(binlogReq.SegmentID, 0, 1, 100, 10, "vchan1", commonpb.SegmentState_Growing)
		err := svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg))
		assert.NoError(t, err)

		err = svr.indexMeta.CreateIndex(context.TODO(), &model.Index{
			CollectionID: 0,
			FieldID:      2,
			IndexID:      rand.Int63n(1000),
		})
		assert.NoError(t, err)
		err = svr.indexMeta.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
			SegmentID: seg.ID,
			BuildID:   seg.ID,
		})
		assert.NoError(t, err)
		err = svr.indexMeta.FinishTask(&workerpb.IndexTaskInfo{
			BuildID: seg.ID,
			State:   commonpb.IndexState_Finished,
		})
		assert.NoError(t, err)

		paramtable.Get().Save(Params.DataCoordCfg.EnableSortCompaction.Key, "false")
		defer paramtable.Get().Reset(Params.DataCoordCfg.EnableSortCompaction.Key)

		sResp, err := svr.SaveBinlogPaths(context.TODO(), binlogReq)
		assert.NoError(t, err)
		assert.EqualValues(t, commonpb.ErrorCode_Success, sResp.ErrorCode)

		req := &datapb.GetRecoveryInfoRequestV2{
			CollectionID: 0,
			PartitionIDs: []int64{1},
		}
		resp, err := svr.GetRecoveryInfoV2(context.TODO(), req)
		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.Status))
		assert.EqualValues(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.EqualValues(t, 1, len(resp.GetSegments()))
		assert.EqualValues(t, binlogReq.SegmentID, resp.GetSegments()[0].GetID())
		assert.EqualValues(t, 0, len(resp.GetSegments()[0].GetBinlogs()))
	})
	t.Run("test data version propagated to querycoord", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)
		svr.mixCoordCreator = func(ctx context.Context) (types.MixCoord, error) {
			return meta.NewMockMixCoord(), nil
		}
		svr.meta.AddCollection(&meta.CollectionInfo{
			Schema: meta.NewTestSchema(),
		})

		const expectedDataVersion int32 = 7
		binlogReq := &datapb.SaveBinlogPathsRequest{
			SegmentID:    20087,
			CollectionID: 0,
			Field2BinlogPaths: []*datapb.FieldBinlog{
				{
					FieldID: 1,
					Binlogs: []*datapb.Binlog{
						{
							LogID: 801,
						},
					},
				},
			},
			Flushed: true,
		}
		seg := createSegment(binlogReq.SegmentID, 0, 1, 100, 10, "vchan1", commonpb.SegmentState_Growing)
		seg.DataVersion = expectedDataVersion
		err := svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg))
		assert.NoError(t, err)

		err = svr.indexMeta.CreateIndex(context.TODO(), &model.Index{
			CollectionID: 0,
			FieldID:      2,
			IndexID:      rand.Int63n(1000),
		})
		assert.NoError(t, err)
		err = svr.indexMeta.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
			SegmentID: seg.ID,
			BuildID:   seg.ID,
		})
		assert.NoError(t, err)
		err = svr.indexMeta.FinishTask(&workerpb.IndexTaskInfo{
			BuildID: seg.ID,
			State:   commonpb.IndexState_Finished,
		})
		assert.NoError(t, err)

		paramtable.Get().Save(Params.DataCoordCfg.EnableSortCompaction.Key, "false")
		defer paramtable.Get().Reset(Params.DataCoordCfg.EnableSortCompaction.Key)

		sResp, err := svr.SaveBinlogPaths(context.TODO(), binlogReq)
		assert.NoError(t, err)
		assert.EqualValues(t, commonpb.ErrorCode_Success, sResp.ErrorCode)

		// Sanity check: DataVersion survives SaveBinlogPaths in meta.
		assert.EqualValues(t, expectedDataVersion, svr.meta.GetSegment(context.TODO(), binlogReq.SegmentID).GetDataVersion())

		req := &datapb.GetRecoveryInfoRequestV2{
			CollectionID: 0,
			PartitionIDs: []int64{1},
		}
		resp, err := svr.GetRecoveryInfoV2(context.TODO(), req)
		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.Status))
		assert.EqualValues(t, 1, len(resp.GetSegments()))
		assert.EqualValues(t, binlogReq.SegmentID, resp.GetSegments()[0].GetID())
		// Regression: DataVersion must be propagated to the QueryCoord response.
		assert.EqualValues(t, expectedDataVersion, resp.GetSegments()[0].GetDataVersion())
	})
	t.Run("with dropped segments", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		svr.mixCoordCreator = func(ctx context.Context) (types.MixCoord, error) {
			return meta.NewMockMixCoord(), nil
		}

		svr.meta.AddCollection(&meta.CollectionInfo{
			ID:     0,
			Schema: meta.NewTestSchema(),
		})

		err := svr.meta.UpdateChannelCheckpoint(context.TODO(), "vchan1", &msgpb.MsgPosition{
			ChannelName: "vchan1",
			Timestamp:   0,
			MsgID:       []byte{0, 0, 0, 0, 0, 0, 0, 0},
		})
		assert.NoError(t, err)

		seg1 := createSegment(7, 0, 0, 100, 30, "vchan1", commonpb.SegmentState_Growing)
		seg2 := createSegment(8, 0, 0, 100, 40, "vchan1", commonpb.SegmentState_Dropped)
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg1))
		assert.NoError(t, err)
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg2))
		assert.NoError(t, err)

		req := &datapb.GetRecoveryInfoRequestV2{
			CollectionID: 0,
		}
		resp, err := svr.GetRecoveryInfoV2(context.TODO(), req)
		assert.NoError(t, err)
		assert.EqualValues(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.EqualValues(t, 0, len(resp.GetSegments()))
		assert.EqualValues(t, 1, len(resp.GetChannels()))
		assert.NotNil(t, resp.GetChannels()[0].SeekPosition)
		assert.NotEqual(t, 0, resp.GetChannels()[0].GetSeekPosition().GetTimestamp())
		// assert.Len(t, resp.GetChannels()[0].GetDroppedSegmentIds(), 1)
		// assert.Equal(t, UniqueID(8), resp.GetChannels()[0].GetDroppedSegmentIds()[0])
	})

	t.Run("with fake segments", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)
		svr.mixCoordCreator = func(ctx context.Context) (types.MixCoord, error) {
			return meta.NewMockMixCoord(), nil
		}

		svr.meta.AddCollection(&meta.CollectionInfo{
			ID:     0,
			Schema: meta.NewTestSchema(),
		})

		err := svr.meta.UpdateChannelCheckpoint(context.TODO(), "vchan1", &msgpb.MsgPosition{
			ChannelName: "vchan1",
			Timestamp:   0,
			MsgID:       []byte{0, 0, 0, 0, 0, 0, 0, 0},
		})
		require.NoError(t, err)

		seg1 := createSegment(7, 0, 0, 100, 30, "vchan1", commonpb.SegmentState_Growing)
		seg2 := createSegment(8, 0, 0, 100, 40, "vchan1", commonpb.SegmentState_Flushed)
		seg2.IsFake = true
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg1))
		assert.NoError(t, err)
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg2))
		assert.NoError(t, err)

		req := &datapb.GetRecoveryInfoRequestV2{
			CollectionID: 0,
		}
		resp, err := svr.GetRecoveryInfoV2(context.TODO(), req)
		assert.NoError(t, err)
		assert.EqualValues(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.EqualValues(t, 0, len(resp.GetSegments()))
		assert.EqualValues(t, 1, len(resp.GetChannels()))
		assert.NotNil(t, resp.GetChannels()[0].SeekPosition)
		assert.NotEqual(t, 0, resp.GetChannels()[0].GetSeekPosition().GetTimestamp())
	})

	t.Run("v3 storage segment with manifest path and no binlogs", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)
		svr.mixCoordCreator = func(ctx context.Context) (types.MixCoord, error) {
			return meta.NewMockMixCoord(), nil
		}

		svr.meta.AddCollection(&meta.CollectionInfo{
			ID:     0,
			Schema: meta.NewTestSchema(),
		})

		err := svr.meta.UpdateChannelCheckpoint(context.TODO(), "vchan1", &msgpb.MsgPosition{
			ChannelName: "vchan1",
			Timestamp:   10,
			MsgID:       []byte{0, 0, 0, 0, 0, 0, 0, 0},
		})
		assert.NoError(t, err)

		// V3 segment: flushed, has ManifestPath but no binlogs
		seg1 := createSegment(100, 0, 0, 50, 10, "vchan1", commonpb.SegmentState_Flushed)
		seg1.Binlogs = []*datapb.FieldBinlog{} // empty binlogs for V3 storage
		seg1.ManifestPath = "files/binlogs/0/0/100/manifest_0"
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg1))
		assert.NoError(t, err)

		req := &datapb.GetRecoveryInfoRequestV2{
			CollectionID: 0,
		}
		resp, err := svr.GetRecoveryInfoV2(context.TODO(), req)
		assert.NoError(t, err)
		assert.EqualValues(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		// V3 segment should NOT be filtered out
		assert.EqualValues(t, 1, len(resp.GetSegments()))
		assert.EqualValues(t, int64(100), resp.GetSegments()[0].GetID())
		assert.EqualValues(t, "files/binlogs/0/0/100/manifest_0", resp.GetSegments()[0].GetManifestPath())
		assert.EqualValues(t, int64(50), resp.GetSegments()[0].GetNumOfRows())
	})

	t.Run("with continuous compaction", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		svr.mixCoordCreator = func(ctx context.Context) (types.MixCoord, error) {
			return meta.NewMockMixCoord(), nil
		}

		svr.meta.AddCollection(&meta.CollectionInfo{
			ID:     0,
			Schema: meta.NewTestSchema(),
		})

		err := svr.meta.UpdateChannelCheckpoint(context.TODO(), "vchan1", &msgpb.MsgPosition{
			ChannelName: "vchan1",
			Timestamp:   0,
			MsgID:       []byte{0, 0, 0, 0, 0, 0, 0, 0},
		})
		assert.NoError(t, err)

		seg1 := createSegment(9, 0, 0, 2048, 30, "vchan1", commonpb.SegmentState_Dropped)
		seg2 := createSegment(10, 0, 0, 2048, 40, "vchan1", commonpb.SegmentState_Dropped)
		seg3 := createSegment(11, 0, 0, 2048, 40, "vchan1", commonpb.SegmentState_Dropped)
		seg3.CompactionFrom = []int64{9, 10}
		seg4 := createSegment(12, 0, 0, 2048, 40, "vchan1", commonpb.SegmentState_Dropped)
		seg5 := createSegment(13, 0, 0, 2048, 40, "vchan1", commonpb.SegmentState_Flushed)
		seg5.CompactionFrom = []int64{11, 12}
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg1))
		assert.NoError(t, err)
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg2))
		assert.NoError(t, err)
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg3))
		assert.NoError(t, err)
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg4))
		assert.NoError(t, err)
		err = svr.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(seg5))
		assert.NoError(t, err)
		err = svr.indexMeta.CreateIndex(context.TODO(), &model.Index{
			CollectionID: 0,
			FieldID:      2,
			IndexID:      rand.Int63n(1000),
			IndexName:    "_default_idx_2",
		})
		assert.NoError(t, err)
		svr.indexMeta.UpdateSegmentIndex(&model.SegmentIndex{
			SegmentID:           seg4.ID,
			CollectionID:        0,
			PartitionID:         0,
			NumRows:             100,
			IndexID:             0,
			BuildID:             0,
			NodeID:              0,
			IndexVersion:        1,
			IndexState:          commonpb.IndexState_Finished,
			FailReason:          "",
			IsDeleted:           false,
			CreatedUTCTime:      0,
			IndexFileKeys:       nil,
			IndexSerializedSize: 0,
		})

		req := &datapb.GetRecoveryInfoRequestV2{
			CollectionID: 0,
		}
		resp, err := svr.GetRecoveryInfoV2(context.TODO(), req)
		assert.NoError(t, err)
		assert.EqualValues(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.NotNil(t, resp.GetChannels()[0].SeekPosition)
		assert.NotEqual(t, 0, resp.GetChannels()[0].GetSeekPosition().GetTimestamp())
		assert.ElementsMatch(t, []UniqueID{9, 10, 11, 12}, resp.GetChannels()[0].GetDroppedSegmentIds())
		// assert.ElementsMatch(t, []UniqueID{}, resp.GetChannels()[0].GetUnflushedSegmentIds())
		assert.ElementsMatch(t, []UniqueID{13}, resp.GetChannels()[0].GetFlushedSegmentIds())
	})

	t.Run("with closed server", func(t *testing.T) {
		svr := newTestServer(t)
		closeTestServer(t, svr)
		resp, err := svr.GetRecoveryInfoV2(context.TODO(), &datapb.GetRecoveryInfoRequestV2{})
		assert.NoError(t, err)
		err = merr.Error(resp.GetStatus())
		assert.ErrorIs(t, err, merr.ErrServiceNotReady)
	})
}

func TestGetRecoveryInfoV2_ManifestOnlySegment(t *testing.T) {
	const (
		collectionID = int64(1)
		partitionID  = int64(2)
		segmentID    = int64(100)
		channelName  = "recovery_manifest_v0"
	)
	manifestPath := packed.MarshalManifestPath("files/binlogs/1/2/100", 1)
	ctx := context.Background()
	channel := &meta.ChannelMeta{Name: channelName, CollectionID: collectionID}
	checkpoint := &msgpb.MsgPosition{ChannelName: channelName, MsgID: []byte{1}, Timestamp: 10}
	channelsMock := mockey.Mock((*Server).getChannelsByCollectionID).Return([]meta.RWChannel{channel}, nil).Build()
	defer channelsMock.UnPatch()
	indexMock := mockey.Mock(index.FilterInIndexedSegments).Return([]*meta.SegmentInfo(nil)).Build()
	defer indexMock.UnPatch()

	for _, test := range []struct {
		name          string
		prepare       func(*datapb.SegmentInfo)
		wantFlushed   bool
		wantGrowing   bool
		wantRecovered bool
	}{
		{name: "manifest_only", wantFlushed: true, wantRecovered: true},
		{name: "earliest_flushed", prepare: func(seg *datapb.SegmentInfo) {
			seg.ManifestPath = packed.MarshalManifestPath("files/binlogs/1/2/100", packed.ManifestEarliest)
		}},
		{name: "earliest_growing", prepare: func(seg *datapb.SegmentInfo) {
			seg.State = commonpb.SegmentState_Growing
			seg.NumOfRows = 0
			seg.ManifestPath = packed.MarshalManifestPath("files/binlogs/1/2/100", packed.ManifestEarliest)
		}},
		{name: "committed_growing", prepare: func(seg *datapb.SegmentInfo) {
			seg.State = commonpb.SegmentState_Growing
		}, wantGrowing: true},
		{name: "latest_placeholder", prepare: func(seg *datapb.SegmentInfo) {
			seg.ManifestPath = packed.MarshalManifestPath("files/binlogs/1/2/100", packed.ManifestLatest)
		}},
		{name: "invalid_manifest", prepare: func(seg *datapb.SegmentInfo) {
			seg.ManifestPath = "invalid"
		}},
		{name: "invalid_manifest_with_binlog", prepare: func(seg *datapb.SegmentInfo) {
			seg.ManifestPath = "invalid"
			seg.Binlogs = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{EntriesNum: 50}}}}
		}},
		{name: "invalid_manifest_with_start_position", prepare: func(seg *datapb.SegmentInfo) {
			seg.ManifestPath = "invalid"
			seg.StartPosition = checkpoint
		}},
		{name: "invalid_manifest_with_dml_position", prepare: func(seg *datapb.SegmentInfo) {
			seg.ManifestPath = "invalid"
			seg.DmlPosition = checkpoint
		}},
		{name: "non_v3_manifest", prepare: func(seg *datapb.SegmentInfo) {
			seg.StorageVersion = storage.StorageV2
		}},
		{name: "empty", prepare: func(seg *datapb.SegmentInfo) { seg.ManifestPath = "" }},
		{name: "legacy_binlog", prepare: func(seg *datapb.SegmentInfo) {
			seg.ManifestPath = ""
			seg.StorageVersion = storage.StorageV2
			seg.Binlogs = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{EntriesNum: 50}}}}
		}, wantFlushed: true, wantRecovered: true},
		{name: "start_position_only", prepare: func(seg *datapb.SegmentInfo) {
			seg.ManifestPath = ""
			seg.StartPosition = checkpoint
		}, wantFlushed: true},
		{name: "dml_position_only", prepare: func(seg *datapb.SegmentInfo) {
			seg.ManifestPath = ""
			seg.DmlPosition = checkpoint
		}, wantFlushed: true},
		{name: "importing", prepare: func(seg *datapb.SegmentInfo) { seg.IsImporting = true }},
		{name: "other_partition", prepare: func(seg *datapb.SegmentInfo) { seg.PartitionID++ }},
		{name: "invisible_compaction", prepare: func(seg *datapb.SegmentInfo) {
			seg.IsInvisible = true
			seg.CreatedByCompaction = true
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Model metadata recovered after fake binlogs were omitted from persistence.
			seg := &datapb.SegmentInfo{
				ID:             segmentID,
				CollectionID:   collectionID,
				PartitionID:    partitionID,
				InsertChannel:  channelName,
				State:          commonpb.SegmentState_Flushed,
				Level:          datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3,
				NumOfRows:      50,
				ManifestPath:   manifestPath,
			}
			if test.prepare != nil {
				test.prepare(seg)
			}
			svr := &Server{
				ctx: ctx,
				meta: &meta.Meta{
					Segments: meta.NewSegmentsInfo(),

					ChannelCPs: meta.NewChannelCps(),
				},
				domainMetas: domainMetas{partitionStatsMeta: &partitionstats.PartitionStatsMeta{}},
			}
			svr.meta.ChannelCPs.Checkpoints[channelName] = checkpoint
			svr.stateCode.Store(commonpb.StateCode_Healthy)
			svr.meta.Segments.SetSegment(segmentID, meta.NewSegmentInfo(seg))
			svr.handler = &ServerHandler{s: svr}

			// Keep both the channel filtering and recovery response construction real.
			resp, err := svr.GetRecoveryInfoV2(ctx, &datapb.GetRecoveryInfoRequestV2{
				CollectionID: collectionID,
				PartitionIDs: []int64{partitionID},
			})
			require.NoError(t, err)
			require.NoError(t, merr.Error(resp.GetStatus()))
			require.Len(t, resp.GetChannels(), 1)
			assert.Equal(t, checkpoint, resp.GetChannels()[0].GetSeekPosition())
			if test.wantFlushed {
				assert.Equal(t, []int64{segmentID}, resp.GetChannels()[0].GetFlushedSegmentIds())
			} else {
				assert.Empty(t, resp.GetChannels()[0].GetFlushedSegmentIds())
			}
			if test.wantGrowing {
				assert.Equal(t, []int64{segmentID}, resp.GetChannels()[0].GetUnflushedSegmentIds())
			} else {
				assert.Empty(t, resp.GetChannels()[0].GetUnflushedSegmentIds())
			}
			if test.wantRecovered {
				require.Len(t, resp.GetSegments(), 1)
				assert.Equal(t, segmentID, resp.GetSegments()[0].GetID())
				assert.Equal(t, int64(50), resp.GetSegments()[0].GetNumOfRows())
				assert.Equal(t, seg.GetManifestPath(), resp.GetSegments()[0].GetManifestPath())
			} else {
				assert.Empty(t, resp.GetSegments())
			}
		})
	}
}

func TestImportV2(t *testing.T) {
	ctx := context.Background()

	t.Run("ImportV2", func(t *testing.T) {
		// server not healthy
		s := &Server{}
		s.stateCode.Store(commonpb.StateCode_Initializing)
		resp, err := s.ImportV2(ctx, nil)
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), resp.GetStatus().GetCode())
		s.stateCode.Store(commonpb.StateCode_Healthy)
		mockHandler := meta.NewNMockHandler(t)
		mockHandler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{
			ID:            1000,
			VChannelNames: []string{"foo_1v1"},
		}, nil).Maybe()
		s.handler = mockHandler

		// parse timeout failed
		resp, err = s.ImportV2(ctx, &internalpb.ImportRequestInternal{
			Options: []*commonpb.KeyValuePair{
				{
					Key:   "timeout",
					Value: "@$#$%#%$",
				},
			},
		})
		assert.NoError(t, err)
		assert.True(t, errors.Is(merr.Error(resp.GetStatus()), merr.ErrImportFailed))

		// alloc failed
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().ListReshardTasks(mock.Anything).Return(nil, nil).Maybe()
		catalog.EXPECT().ListImportTasksV3(mock.Anything).Return(nil, nil).Maybe()
		catalog.EXPECT().ListImportJobs(mock.Anything).Return(nil, nil)
		catalog.EXPECT().ListPreImportTasks(mock.Anything).Return(nil, nil)
		catalog.EXPECT().ListPreImportTasksV3(mock.Anything).Return(nil, nil).Maybe()
		catalog.EXPECT().ListImportTasks(mock.Anything).Return(nil, nil)
		s.importMeta, err = bulkimport.NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)
		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocN(mock.Anything).Return(0, 0, merr.WrapErrServiceUnavailable("mock err"))
		s.allocator = alloc
		resp, err = s.ImportV2(ctx, &internalpb.ImportRequestInternal{})
		assert.NoError(t, err)
		assert.True(t, errors.Is(merr.Error(resp.GetStatus()), merr.ErrServiceUnavailable))
	})

	t.Run("GetImportProgress", func(t *testing.T) {
		// server not healthy
		s := &Server{}
		s.stateCode.Store(commonpb.StateCode_Initializing)
		resp, err := s.GetImportProgress(ctx, nil)
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), resp.GetStatus().GetCode())
		s.stateCode.Store(commonpb.StateCode_Healthy)

		// illegal jobID
		resp, err = s.GetImportProgress(ctx, &internalpb.GetImportProgressRequest{
			JobID: "@%$%$#%",
		})
		assert.NoError(t, err)
		assert.True(t, errors.Is(merr.Error(resp.GetStatus()), merr.ErrParameterInvalid))

		// job does not exist
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().ListReshardTasks(mock.Anything).Return(nil, nil).Maybe()
		catalog.EXPECT().ListImportTasksV3(mock.Anything).Return(nil, nil).Maybe()
		catalog.EXPECT().ListImportJobs(mock.Anything).Return(nil, nil)
		catalog.EXPECT().ListPreImportTasks(mock.Anything).Return(nil, nil)
		catalog.EXPECT().ListPreImportTasksV3(mock.Anything).Return(nil, nil).Maybe()
		catalog.EXPECT().ListImportTasks(mock.Anything).Return(nil, nil)
		catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
		wal := mock_streaming.NewMockWALAccesser(t)
		b := mock_streaming.NewMockBroadcast(t)
		wal.EXPECT().Broadcast().Return(b).Maybe()
		// streaming.SetWALForTest(wal)
		// defer streaming.RecoverWALForTest()

		s.importMeta, err = bulkimport.NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)
		resp, err = s.GetImportProgress(ctx, &internalpb.GetImportProgressRequest{
			JobID: "-1",
		})
		assert.NoError(t, err)
		// job-not-found is a server-side orchestration issue, not malformed user data
		assert.True(t, errors.Is(merr.Error(resp.GetStatus()), merr.ErrImportSysFailed))

		// normal case
		var job bulkimport.ImportJob = &bulkimport.Job{
			ImportJob: &datapb.ImportJob{
				JobID:        0,
				CollectionID: 42,
				Schema:       &schemapb.CollectionSchema{},
				State:        internalpb.ImportJobState_Failed,
			},
		}
		err = s.importMeta.AddJob(context.TODO(), job)
		assert.NoError(t, err)
		resp, err = s.GetImportProgress(ctx, &internalpb.GetImportProgressRequest{
			JobID: "0",
		})
		assert.NoError(t, err)
		assert.Equal(t, int32(0), resp.GetStatus().GetCode())
		assert.Equal(t, int64(0), resp.GetProgress())
		assert.Equal(t, internalpb.ImportJobState_Failed, resp.GetState())
		assert.Equal(t, int64(42), resp.GetCollectionId())
	})

	t.Run("ListImports", func(t *testing.T) {
		// server not healthy
		s := &Server{}
		s.stateCode.Store(commonpb.StateCode_Initializing)
		resp, err := s.ListImports(ctx, nil)
		assert.NoError(t, err)
		assert.NotEqual(t, int32(0), resp.GetStatus().GetCode())
		s.stateCode.Store(commonpb.StateCode_Healthy)

		// normal case
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().ListReshardTasks(mock.Anything).Return(nil, nil).Maybe()
		catalog.EXPECT().ListImportTasksV3(mock.Anything).Return(nil, nil).Maybe()
		catalog.EXPECT().ListImportJobs(mock.Anything).Return(nil, nil)
		catalog.EXPECT().ListPreImportTasks(mock.Anything).Return(nil, nil)
		catalog.EXPECT().ListPreImportTasksV3(mock.Anything).Return(nil, nil).Maybe()
		catalog.EXPECT().ListImportTasks(mock.Anything).Return(nil, nil)
		catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
		catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil)
		s.importMeta, err = bulkimport.NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)
		var job bulkimport.ImportJob = &bulkimport.Job{
			ImportJob: &datapb.ImportJob{
				JobID:        0,
				CollectionID: 1,
				Schema:       &schemapb.CollectionSchema{},
			},
		}
		err = s.importMeta.AddJob(context.TODO(), job)
		assert.NoError(t, err)
		taskProto := &datapb.PreImportTask{
			JobID:  0,
			TaskID: 1,
			State:  datapb.ImportTaskStateV2_Failed,
		}
		var task bulkimport.ImportTask = &bulkimport.PreImportTask{}
		task.(*bulkimport.PreImportTask).Task.Store(taskProto)
		err = s.importMeta.AddTask(context.TODO(), task)
		assert.NoError(t, err)
		resp, err = s.ListImports(ctx, &internalpb.ListImportsRequestInternal{
			CollectionID: 1,
		})
		assert.NoError(t, err)
		assert.Equal(t, int32(0), resp.GetStatus().GetCode())
		assert.Equal(t, 1, len(resp.GetJobIDs()))
		assert.Equal(t, 1, len(resp.GetStates()))
		assert.Equal(t, 1, len(resp.GetReasons()))
		assert.Equal(t, 1, len(resp.GetProgresses()))
		assert.Equal(t, []int64{1}, resp.GetCollectionIds())
	})
}

func TestGetChannelRecoveryInfo(t *testing.T) {
	ctx := context.Background()

	// server not healthy
	s := &Server{}
	s.stateCode.Store(commonpb.StateCode_Initializing)
	resp, err := s.GetChannelRecoveryInfo(ctx, nil)
	assert.NoError(t, err)
	assert.NotEqual(t, int32(0), resp.GetStatus().GetCode())
	s.stateCode.Store(commonpb.StateCode_Healthy)

	// get collection failed
	broker := broker.NewMockBroker(t)
	s.broker = broker

	// normal case
	channelInfo := &datapb.VchannelInfo{
		CollectionID:        0,
		ChannelName:         "ch-1",
		SeekPosition:        &msgpb.MsgPosition{Timestamp: 10},
		UnflushedSegmentIds: []int64{1},
		FlushedSegmentIds:   []int64{2},
		DroppedSegmentIds:   []int64{3},
		IndexedSegmentIds:   []int64{4},
	}

	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetDataVChanPositions(mock.Anything, mock.Anything).Return(channelInfo)
	s.handler = handler
	s.meta = &meta.Meta{
		Segments: meta.NewSegmentsInfo(),
	}
	s.meta.Segments.Segments[1] = meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                   1,
		CollectionID:         0,
		PartitionID:          0,
		State:                commonpb.SegmentState_Growing,
		IsCreatedByStreaming: false,
	})

	assert.NoError(t, err)
	resp, err = s.GetChannelRecoveryInfo(ctx, &datapb.GetChannelRecoveryInfoRequest{
		Vchannel: "ch-1",
	})
	assert.NoError(t, err)
	assert.Equal(t, int32(0), resp.GetStatus().GetCode())
	assert.Nil(t, resp.GetSchema())
	assert.Equal(t, channelInfo, resp.GetInfo())
}

type GcControlServiceSuite struct {
	suite.Suite

	server *Server
}

func (s *GcControlServiceSuite) SetupTest() {
	s.server = newTestServer(s.T())
}

func (s *GcControlServiceSuite) TearDownTest() {
	if s.server != nil {
		closeTestServer(s.T(), s.server)
	}
}

func (s *GcControlServiceSuite) TestClosedServer() {
	closeTestServer(s.T(), s.server)
	resp, err := s.server.GcControl(context.TODO(), &datapb.GcControlRequest{})
	s.NoError(err)
	s.False(merr.Ok(resp))
	s.server = nil
}

func (s *GcControlServiceSuite) TestUnknownCmd() {
	resp, err := s.server.GcControl(context.TODO(), &datapb.GcControlRequest{
		Command: 0,
	})
	s.NoError(err)
	s.False(merr.Ok(resp))
}

func (s *GcControlServiceSuite) TestPause() {
	resp, err := s.server.GcControl(context.TODO(), &datapb.GcControlRequest{
		Command: datapb.GcCommand_Pause,
	})
	s.Nil(err)
	s.False(merr.Ok(resp))

	resp, err = s.server.GcControl(context.TODO(), &datapb.GcControlRequest{
		Command: datapb.GcCommand_Pause,
		Params: []*commonpb.KeyValuePair{
			{Key: "duration", Value: "not_int"},
		},
	})
	s.Nil(err)
	s.False(merr.Ok(resp))

	resp, err = s.server.GcControl(context.TODO(), &datapb.GcControlRequest{
		Command: datapb.GcCommand_Pause,
		Params: []*commonpb.KeyValuePair{
			{Key: "duration", Value: "60"},
		},
	})
	s.Nil(err)
	s.True(merr.Ok(resp))
}

// A pause that times out inside the collector rolls the ticket back and returns
// the caller's context error. That error must reach the client as a failed
// status: the timeout path used to return nil, so GcControl reported Success
// while garbage collection was in fact never paused.
func (s *GcControlServiceSuite) TestPauseErrorSurfacesAsFailedStatus() {
	mockPause := mockey.Mock((*gc.GarbageCollector).Pause).Return(context.DeadlineExceeded).Build()
	defer mockPause.UnPatch()

	resp, err := s.server.GcControl(context.Background(), &datapb.GcControlRequest{
		Command: datapb.GcCommand_Pause,
		Params: []*commonpb.KeyValuePair{
			{Key: "duration", Value: "60"},
		},
	})
	s.NoError(err)
	s.False(merr.Ok(resp))
	// merr.Ok alone is satisfied by ErrorCode != Success, so assert the typed code
	// too: a status that flattens to Code=0 leaves callers unable to tell a timeout
	// from a real failure. Note merr.Error rebuilds the error from the code rather
	// than restoring the original sentinel, so assert the code, not errors.Is.
	s.Equal(merr.TimeoutCode, resp.GetCode())
	s.Equal(merr.TimeoutCode, merr.Code(merr.Error(resp)))
	// The proxy handler in proxy/management.go still branches on the deprecated
	// ErrorCode field, so it must stay non-Success.
	s.NotEqual(commonpb.ErrorCode_Success, resp.GetErrorCode())
}

// The "collector is closing" error is transient, so the retriable bit must reach
// the client: merr.CheckRPCCall in restful_mgr_routes.go is what tells a caller
// to retry, and a hand-built UnexpectedError status would report retriable=false.
func (s *GcControlServiceSuite) TestPauseUnavailableStaysRetriable() {
	mockPause := mockey.Mock((*gc.GarbageCollector).Pause).
		Return(merr.WrapErrServiceUnavailable("garbage collector is closing")).Build()
	defer mockPause.UnPatch()

	resp, err := s.server.GcControl(context.Background(), &datapb.GcControlRequest{
		Command: datapb.GcCommand_Pause,
		Params: []*commonpb.KeyValuePair{
			{Key: "duration", Value: "60"},
		},
	})
	s.NoError(err)
	s.False(merr.Ok(resp))
	s.True(resp.GetRetriable())
	s.ErrorIs(merr.Error(resp), merr.ErrServiceUnavailable)
}

func (s *GcControlServiceSuite) TestResume() {
	resp, err := s.server.GcControl(context.TODO(), &datapb.GcControlRequest{
		Command: datapb.GcCommand_Resume,
	})
	s.Nil(err)
	s.True(merr.Ok(resp))
}

func (s *GcControlServiceSuite) TestTimeoutCtx() {
	s.server.garbageCollector.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	resp, err := s.server.GcControl(ctx, &datapb.GcControlRequest{
		Command: datapb.GcCommand_Resume,
	})
	s.Nil(err)
	s.False(merr.Ok(resp))

	resp, err = s.server.GcControl(ctx, &datapb.GcControlRequest{
		Command: datapb.GcCommand_Pause,
		Params: []*commonpb.KeyValuePair{
			{Key: "duration", Value: "60"},
		},
	})
	s.Nil(err)
	s.False(merr.Ok(resp))
}

func TestGcControlService(t *testing.T) {
	suite.Run(t, new(GcControlServiceSuite))
}

// createTestFlushAllServer creates a test server for FlushAll tests
func createTestFlushAllServer() *Server {
	// Create a mock allocator that will be replaced by mockey
	mockAlloc := &allocator.MockAllocator{}
	mockBroker := &broker.MockBroker{}

	server := &Server{
		allocator: mockAlloc,
		broker:    mockBroker,
		meta: &meta.Meta{
			Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
			ChannelCPs:  meta.NewChannelCps(),
			Segments:    meta.NewSegmentsInfo(),
		},
		// handler will be set to a mock in individual tests when needed
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	return server
}

func TestServer_FlushAll(t *testing.T) {
	t.Run("server not healthy", func(t *testing.T) {
		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		req := &datapb.FlushAllRequest{}
		resp, err := server.FlushAll(context.Background(), req)

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("flush all successfully", func(t *testing.T) {
		server := createTestFlushAllServer()
		server.handler = meta.NewNMockHandler(t)

		// Mock channel.GetClusterChannels
		mockGetClusterChannels := mockey.Mock(channel.GetClusterChannels).Return(message.ClusterChannels{
			Channels:       []string{"by-dev-rootcoord-dml_0", "by-dev-rootcoord-dml_1"},
			ControlChannel: funcutil.GetControlChannel("by-dev-rootcoord-dml_0"),
		}).Build()
		defer mockGetClusterChannels.UnPatch()

		// Mock broadcaster
		var broadcastMsg message.BroadcastMutableMessage
		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, msg message.BroadcastMutableMessage) (*types2.BroadcastAppendResult, error) {
			broadcastMsg = msg
			require.True(t, msg.IsUnreplicable())
			require.False(t, msg.BroadcastHeader().AckSyncUp)
			results := make(map[string]*message.AppendResult)
			for _, vchannel := range msg.BroadcastHeader().VChannels {
				results[vchannel] = &message.AppendResult{
					MessageID:              rmq.NewRmqID(1),
					TimeTick:               tsoutil.ComposeTSByTime(time.Now()),
					LastConfirmedMessageID: rmq.NewRmqID(1),
				}
			}
			msg.WithBroadcastID(1)
			retry.Do(context.Background(), func() error {
				mlog.Info(context.TODO(), "broadcast message", mlog.FieldMessage(msg))
				return registry.CallMessageAckCallback(context.Background(), msg, results)
			}, retry.AttemptAlways())
			return &types2.BroadcastAppendResult{
				BroadcastID: 1,
				AppendResults: lo.MapValues(results, func(result *message.AppendResult, vchannel string) *types2.AppendResult {
					return &types2.AppendResult{
						MessageID:              result.MessageID,
						TimeTick:               result.TimeTick,
						LastConfirmedMessageID: result.LastConfirmedMessageID,
					}
				}),
			}, nil
		})
		bapi.EXPECT().Close().Return()

		// Register mock broadcaster
		mb := mock_broadcaster.NewMockBroadcaster(t)
		mb.EXPECT().WithUnreplicableResourceKeys(mock.Anything, mock.Anything).Return(bapi, nil)
		mb.EXPECT().Close().Return().Maybe()
		broadcast.ResetBroadcaster()
		broadcast.Register(mb)

		// Register mock balancer for balance.GetWithContext in StartBroadcastWithResourceKeys
		b := mock_balancer.NewMockBalancer(t)
		b.EXPECT().WaitUntilWALbasedDDLReady(mock.Anything).Return(nil)
		b.EXPECT().WatchChannelAssignments(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, callback balancer.WatchChannelAssignmentsCallback) error {
			<-ctx.Done()
			return ctx.Err()
		}).Maybe()
		b.EXPECT().Close().Return().Maybe()
		balance.ResetBalancer()
		balance.Register(b)

		// Register DDL callbacks so registry.CallMessageAckCallback can resolve
		RegisterDDLCallbacks(server)

		req := &datapb.FlushAllRequest{}
		resp, err := server.FlushAll(context.Background(), req)

		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.GetStatus()))
		require.Len(t, resp.GetFlushAllMsgs(), 2)
		for pchannel, protoMsg := range resp.GetFlushAllMsgs() {
			msg := message.MilvusMessageToImmutableMessage(protoMsg)
			assert.False(t, msg.IsUnreplicable(), "backup must be able to replicate the returned position")
			assert.Equal(t, message.MessageTypeFlushAll, msg.MessageType())
			assert.Equal(t, pchannel, msg.PChannel())
			assert.True(t, rmq.NewRmqID(1).EQ(msg.MessageID()))
			assert.True(t, rmq.NewRmqID(1).EQ(msg.LastConfirmedMessageID()))
			assert.NotZero(t, msg.TimeTick())
		}
		assert.True(t, broadcastMsg.IsUnreplicable(), "the original WAL broadcast must remain local")
	})
}

// createTestGetFlushAllStateServer creates a test server for GetFlushAllState tests
func createTestGetFlushAllStateServer() *Server {
	// Create a mock broker that will be replaced by mockey
	mockBroker := &broker.MockBroker{}

	server := &Server{
		broker: mockBroker,
		meta: &meta.Meta{
			ChannelCPs: meta.NewChannelCps(),
		},
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	return server
}

func TestServer_GetFlushAllState(t *testing.T) {
	t.Run("server not healthy", func(t *testing.T) {
		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		req := &milvuspb.GetFlushAllStateRequest{}
		resp, err := server.GetFlushAllState(context.Background(), req)

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("ListDatabases error", func(t *testing.T) {
		server := createTestGetFlushAllStateServer()

		// Mock ListDatabases error
		mockListDatabases := mockey.Mock(mockey.GetMethod(server.broker, "ListDatabases")).Return(nil, errors.New("list databases error")).Build()
		defer mockListDatabases.UnPatch()

		req := &milvuspb.GetFlushAllStateRequest{}

		resp, err := server.GetFlushAllState(context.Background(), req)

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("all flushed", func(t *testing.T) {
		server := createTestGetFlushAllStateServer()

		// Mock ListDatabases
		mockListDatabases := mockey.Mock(mockey.GetMethod(server.broker, "ListDatabases")).Return(&milvuspb.ListDatabasesResponse{
			Status:  merr.Success(),
			DbNames: []string{"db1", "db2"},
		}, nil).Build()
		defer mockListDatabases.UnPatch()

		// Mock ShowCollections for db1
		mockShowCollections := mockey.Mock(mockey.GetMethod(server.broker, "ShowCollections")).To(func(ctx context.Context, dbName string) (*milvuspb.ShowCollectionsResponse, error) {
			if dbName == "db1" {
				return &milvuspb.ShowCollectionsResponse{
					Status:          merr.Success(),
					CollectionIds:   []int64{100},
					CollectionNames: []string{"collection1"},
				}, nil
			}
			if dbName == "db2" {
				return &milvuspb.ShowCollectionsResponse{
					Status:          merr.Success(),
					CollectionIds:   []int64{200},
					CollectionNames: []string{"collection2"},
				}, nil
			}
			return nil, errors.New("unknown db")
		}).Build()
		defer mockShowCollections.UnPatch()

		// Mock DescribeCollectionInternal
		mockDescribeCollection := mockey.Mock(mockey.GetMethod(server.broker, "DescribeCollectionInternal")).To(func(ctx context.Context, collectionID int64) (*milvuspb.DescribeCollectionResponse, error) {
			if collectionID == 100 {
				return &milvuspb.DescribeCollectionResponse{
					Status:              merr.Success(),
					VirtualChannelNames: []string{"channel1"},
				}, nil
			}
			if collectionID == 200 {
				return &milvuspb.DescribeCollectionResponse{
					Status:              merr.Success(),
					VirtualChannelNames: []string{"channel2"},
				}, nil
			}
			return nil, errors.New("collection not found")
		}).Build()
		defer mockDescribeCollection.UnPatch()

		// Setup channel checkpoints - both flushed
		server.meta.ChannelCPs.Checkpoints["channel1"] = &msgpb.MsgPosition{Timestamp: 15000}
		server.meta.ChannelCPs.Checkpoints["channel2"] = &msgpb.MsgPosition{Timestamp: 15000}

		req := &milvuspb.GetFlushAllStateRequest{
			FlushAllTss: map[string]uint64{
				"channel1": 15000,
				"channel2": 15000,
			},
		}

		resp, err := server.GetFlushAllState(context.Background(), req)

		assert.NoError(t, merr.CheckRPCCall(resp, err))
		assert.True(t, resp.GetFlushed())
	})

	t.Run("not flushed, channel checkpoint too old", func(t *testing.T) {
		server := createTestGetFlushAllStateServer()

		// Mock ListDatabases
		mockListDatabases := mockey.Mock(mockey.GetMethod(server.broker, "ListDatabases")).Return(&milvuspb.ListDatabasesResponse{
			Status:  merr.Success(),
			DbNames: []string{"test-db"},
		}, nil).Build()
		defer mockListDatabases.UnPatch()

		// Mock ShowCollections
		mockShowCollections := mockey.Mock(mockey.GetMethod(server.broker, "ShowCollections")).Return(&milvuspb.ShowCollectionsResponse{
			Status:          merr.Success(),
			CollectionIds:   []int64{100},
			CollectionNames: []string{"collection1"},
		}, nil).Build()
		defer mockShowCollections.UnPatch()

		// Mock DescribeCollectionInternal
		mockDescribeCollection := mockey.Mock(mockey.GetMethod(server.broker, "DescribeCollectionInternal")).Return(&milvuspb.DescribeCollectionResponse{
			Status:              merr.Success(),
			VirtualChannelNames: []string{"channel1"},
		}, nil).Build()
		defer mockDescribeCollection.UnPatch()

		// Setup channel checkpoint with timestamp lower than FlushAllTs
		server.meta.ChannelCPs.Checkpoints["channel1"] = &msgpb.MsgPosition{Timestamp: 10000}

		req := &milvuspb.GetFlushAllStateRequest{
			FlushAllTss: map[string]uint64{
				"channel1": 15000,
			},
		}

		resp, err := server.GetFlushAllState(context.Background(), req)

		assert.NoError(t, merr.CheckRPCCall(resp, err))
		assert.False(t, resp.GetFlushed())
	})

	t.Run("test legacy FlushAllTs provided and flushed", func(t *testing.T) {
		server := createTestGetFlushAllStateServer()

		// Mock ListDatabases
		mockListDatabases := mockey.Mock(mockey.GetMethod(server.broker, "ListDatabases")).Return(&milvuspb.ListDatabasesResponse{
			Status:  merr.Success(),
			DbNames: []string{"test-db"},
		}, nil).Build()
		defer mockListDatabases.UnPatch()

		// Mock ShowCollections
		mockShowCollections := mockey.Mock(mockey.GetMethod(server.broker, "ShowCollections")).Return(&milvuspb.ShowCollectionsResponse{
			Status:          merr.Success(),
			CollectionIds:   []int64{100},
			CollectionNames: []string{"collection1"},
		}, nil).Build()
		defer mockShowCollections.UnPatch()

		// Mock DescribeCollectionInternal
		mockDescribeCollection := mockey.Mock(mockey.GetMethod(server.broker, "DescribeCollectionInternal")).Return(&milvuspb.DescribeCollectionResponse{
			Status:              merr.Success(),
			VirtualChannelNames: []string{"channel1"},
		}, nil).Build()
		defer mockDescribeCollection.UnPatch()

		// Setup channel checkpoint with timestamp >= deprecated FlushAllTs
		server.meta.ChannelCPs.Checkpoints["channel1"] = &msgpb.MsgPosition{Timestamp: 15000}

		req := &milvuspb.GetFlushAllStateRequest{
			FlushAllTs: 15000, // deprecated field
		}

		resp, err := server.GetFlushAllState(context.Background(), req)

		assert.NoError(t, merr.CheckRPCCall(resp, err))
		assert.True(t, resp.GetFlushed())
	})

	t.Run("test legacy FlushAllTs provided and not flushed", func(t *testing.T) {
		server := createTestGetFlushAllStateServer()

		// Mock ListDatabases
		mockListDatabases := mockey.Mock(mockey.GetMethod(server.broker, "ListDatabases")).Return(&milvuspb.ListDatabasesResponse{
			Status:  merr.Success(),
			DbNames: []string{"test-db"},
		}, nil).Build()
		defer mockListDatabases.UnPatch()

		// Mock ShowCollections
		mockShowCollections := mockey.Mock(mockey.GetMethod(server.broker, "ShowCollections")).Return(&milvuspb.ShowCollectionsResponse{
			Status:          merr.Success(),
			CollectionIds:   []int64{100},
			CollectionNames: []string{"collection1"},
		}, nil).Build()
		defer mockShowCollections.UnPatch()

		// Mock DescribeCollectionInternal
		mockDescribeCollection := mockey.Mock(mockey.GetMethod(server.broker, "DescribeCollectionInternal")).Return(&milvuspb.DescribeCollectionResponse{
			Status:              merr.Success(),
			VirtualChannelNames: []string{"channel1"},
		}, nil).Build()
		defer mockDescribeCollection.UnPatch()

		// Setup channel checkpoint with timestamp < deprecated FlushAllTs
		server.meta.ChannelCPs.Checkpoints["channel1"] = &msgpb.MsgPosition{Timestamp: 10000}

		req := &milvuspb.GetFlushAllStateRequest{
			FlushAllTs: 15000, // deprecated field
		}

		resp, err := server.GetFlushAllState(context.Background(), req)

		assert.NoError(t, merr.CheckRPCCall(resp, err))
		assert.False(t, resp.GetFlushed())
	})
}

func getWatchKV(t *testing.T) kv.WatchKV {
	rootPath := "/etcd/test/root/" + t.Name()
	kv, err := etcdkv.NewWatchKVFactory(rootPath, &Params.EtcdCfg)
	require.NoError(t, err)

	return kv
}

func TestServer_DropSegmentsByTime(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(1)
	channelName := "test-channel"
	flushTs := uint64(1000)

	t.Run("server not healthy", func(t *testing.T) {
		s := &Server{}
		s.stateCode.Store(commonpb.StateCode_Abnormal)
		err := s.DropSegmentsByTime(ctx, collectionID, map[string]uint64{channelName: flushTs})
		assert.Error(t, err)
	})

	t.Run("watch channel checkpoint failed", func(t *testing.T) {
		s := &Server{}
		s.stateCode.Store(commonpb.StateCode_Healthy)

		mt, err := meta.NewMemoryMeta(t)
		assert.NoError(t, err)
		s.meta = mt

		// WatchChannelCheckpoint will wait indefinitely, so we use a context with timeout
		ctxWithTimeout, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()

		err = s.DropSegmentsByTime(ctxWithTimeout, collectionID, map[string]uint64{channelName: flushTs})
		assert.Error(t, err)
	})

	t.Run("success - drop segments", func(t *testing.T) {
		s := &Server{}
		s.stateCode.Store(commonpb.StateCode_Healthy)

		mt, err := meta.NewMemoryMeta(t)
		assert.NoError(t, err)
		s.meta = mt

		// Set channel checkpoint to satisfy WatchChannelCheckpoint
		pos := &msgpb.MsgPosition{
			ChannelName: channelName,
			MsgID:       []byte{0, 0, 0, 0, 0, 0, 0, 0},
			Timestamp:   flushTs,
		}
		err = mt.UpdateChannelCheckpoint(ctx, channelName, pos)
		assert.NoError(t, err)

		// Add segments to drop (timestamp <= flushTs)
		seg1 := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				CollectionID: collectionID,
				State:        commonpb.SegmentState_Flushed,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: flushTs - 100, // less than flushTs
				},
			},
		}
		err = mt.AddSegment(ctx, seg1)
		assert.NoError(t, err)

		// Add segment that should not be dropped (timestamp > flushTs)
		seg2 := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           2,
				CollectionID: collectionID,
				State:        commonpb.SegmentState_Flushed,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: flushTs + 100, // greater than flushTs
				},
			},
		}
		err = mt.AddSegment(ctx, seg2)
		assert.NoError(t, err)

		// Set segment channel
		seg1.InsertChannel = channelName
		seg2.InsertChannel = channelName
		mt.Segments.SetSegment(seg1.ID, seg1)
		mt.Segments.SetSegment(seg2.ID, seg2)

		err = s.DropSegmentsByTime(ctx, collectionID, map[string]uint64{channelName: flushTs})
		assert.NoError(t, err)

		// Verify segment 1 is dropped
		seg1After := mt.GetSegment(ctx, seg1.ID)
		assert.NotNil(t, seg1After)
		assert.Equal(t, commonpb.SegmentState_Dropped, seg1After.GetState())

		// Verify segment 2 is not dropped
		seg2After := mt.GetSegment(ctx, seg2.ID)
		assert.NotNil(t, seg2After)
		assert.NotEqual(t, commonpb.SegmentState_Dropped, seg2After.GetState())
	})
}

func TestGetSegmentInfo_WithCompaction(t *testing.T) {
	setupParent := func(t *testing.T, collID, partID, parentID int64) *Server {
		t.Helper()

		svr := newTestServer(t)
		t.Cleanup(func() {
			closeTestServer(t, svr)
		})

		svr.meta.AddCollection(&meta.CollectionInfo{
			ID:         collID,
			Partitions: []int64{partID},
		})
		require.NoError(t, svr.meta.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:           parentID,
			CollectionID: collID,
			PartitionID:  partID,
			State:        commonpb.SegmentState_Dropped,
		})))
		return svr
	}

	t.Run("legacy child appends delta logs", func(t *testing.T) {
		collID := int64(100)
		partID := int64(10)
		parentID := int64(1000)
		childID := int64(1001)

		svr := setupParent(t, collID, partID, parentID)

		// Create child segment with delta logs
		child := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             childID,
			CollectionID:   collID,
			PartitionID:    partID,
			State:          commonpb.SegmentState_Flushed,
			CompactionFrom: []int64{parentID},
			NumOfRows:      100,
			Deltalogs: []*datapb.FieldBinlog{
				{
					FieldID: 0,
					Binlogs: []*datapb.Binlog{
						{LogID: 1, LogSize: 100},
					},
				},
			},
		})
		require.NoError(t, svr.meta.AddSegment(context.Background(), child))

		// Test GetSegmentInfo
		req := &datapb.GetSegmentInfoRequest{
			SegmentIDs:       []int64{parentID},
			IncludeUnHealthy: true,
		}

		resp, err := svr.GetSegmentInfo(context.Background(), req)
		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Len(t, resp.GetInfos(), 1)

		// Verify delta logs were merged from child
		info := resp.GetInfos()[0]
		assert.Equal(t, parentID, info.GetID())
		assert.NotEmpty(t, info.GetDeltalogs())
	})

	t.Run("v3 child returns child manifest path", func(t *testing.T) {
		collID := int64(101)
		partID := int64(11)
		parentID := int64(1100)
		childID := int64(1101)
		childManifest := `{"ver":3,"base_path":"files/insert_log/101/11/1101"}`

		svr := setupParent(t, collID, partID, parentID)

		child := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             childID,
			CollectionID:   collID,
			PartitionID:    partID,
			State:          commonpb.SegmentState_Flushed,
			CompactionFrom: []int64{parentID},
			ManifestPath:   childManifest,
			Deltalogs: []*datapb.FieldBinlog{{
				FieldID: 0,
				Binlogs: []*datapb.Binlog{{
					LogID:      9001,
					EntriesNum: 7,
				}},
			}},
		})
		require.NoError(t, svr.meta.AddSegment(context.Background(), child))

		resp, err := svr.GetSegmentInfo(context.Background(), &datapb.GetSegmentInfoRequest{
			SegmentIDs:       []int64{parentID},
			IncludeUnHealthy: true,
		})
		require.NoError(t, err)
		require.True(t, merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
		require.Len(t, resp.GetInfos(), 1)
		assert.Equal(t, []string{childManifest}, resp.GetInfos()[0].GetChildManifestPaths())
		assert.Empty(t, resp.GetInfos()[0].GetDeltalogs())
	})

	t.Run("mixed child chain returns legacy deltalogs and v3 manifests", func(t *testing.T) {
		collID := int64(102)
		partID := int64(12)
		parentID := int64(1200)
		legacyChildID := int64(1201)
		v3GrandChildID := int64(1202)
		grandChildManifest := `{"ver":5,"base_path":"files/insert_log/102/12/1202"}`

		svr := setupParent(t, collID, partID, parentID)

		require.NoError(t, svr.meta.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             legacyChildID,
			CollectionID:   collID,
			PartitionID:    partID,
			State:          commonpb.SegmentState_Dropped,
			CompactionFrom: []int64{parentID},
			Deltalogs: []*datapb.FieldBinlog{{
				FieldID: 0,
				Binlogs: []*datapb.Binlog{{
					LogID:      7001,
					LogSize:    100,
					EntriesNum: 3,
				}},
			}},
		})))

		require.NoError(t, svr.meta.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             v3GrandChildID,
			CollectionID:   collID,
			PartitionID:    partID,
			State:          commonpb.SegmentState_Flushed,
			CompactionFrom: []int64{legacyChildID},
			ManifestPath:   grandChildManifest,
		})))

		resp, err := svr.GetSegmentInfo(context.Background(), &datapb.GetSegmentInfoRequest{
			SegmentIDs:       []int64{parentID},
			IncludeUnHealthy: true,
		})
		require.NoError(t, err)
		require.True(t, merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
		require.Len(t, resp.GetInfos(), 1)
		assert.Len(t, resp.GetInfos()[0].GetDeltalogs(), 1)
		assert.Equal(t, []string{grandChildManifest}, resp.GetInfos()[0].GetChildManifestPaths())
	})
}

func TestGetRestoreSnapshotState(t *testing.T) {
	t.Run("job not found", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		req := &datapb.GetRestoreSnapshotStateRequest{
			JobId: 999,
		}

		resp, err := svr.GetRestoreSnapshotState(context.Background(), req)
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("job in progress", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		// Add a copy job
		job := &copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:          100,
				CollectionId:   1,
				State:          datapb.CopySegmentJobState_CopySegmentJobExecuting,
				TotalSegments:  10,
				CopiedSegments: 5,
				SnapshotName:   "test_snapshot",
				StartTs:        uint64(time.Now().UnixNano()),
			},
			Tr: timerecord.NewTimeRecorder("test job"),
		}
		err := svr.copySegmentMeta.AddJob(context.TODO(), job)
		require.NoError(t, err)

		req := &datapb.GetRestoreSnapshotStateRequest{
			JobId: 100,
		}

		resp, err := svr.GetRestoreSnapshotState(context.Background(), req)
		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.NotNil(t, resp.GetInfo())
		assert.Equal(t, int64(100), resp.GetInfo().GetJobId())
		assert.Equal(t, "test_snapshot", resp.GetInfo().GetSnapshotName())
		assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotExecuting, resp.GetInfo().GetState())
		assert.Equal(t, int32(50), resp.GetInfo().GetProgress()) // 5/10 * 100 = 50%
	})

	t.Run("job completed", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		startTime := time.Now()
		endTime := startTime.Add(10 * time.Second)

		job := &copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:          200,
				CollectionId:   1,
				State:          datapb.CopySegmentJobState_CopySegmentJobCompleted,
				TotalSegments:  10,
				CopiedSegments: 10,
				SnapshotName:   "completed_snapshot",
				StartTs:        uint64(startTime.UnixNano()),
				CompleteTs:     uint64(endTime.UnixNano()),
			},
			Tr: timerecord.NewTimeRecorder("completed job"),
		}
		err := svr.copySegmentMeta.AddJob(context.TODO(), job)
		require.NoError(t, err)

		req := &datapb.GetRestoreSnapshotStateRequest{
			JobId: 200,
		}

		resp, err := svr.GetRestoreSnapshotState(context.Background(), req)
		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.NotNil(t, resp.GetInfo())
		assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotCompleted, resp.GetInfo().GetState())
		assert.Equal(t, int32(100), resp.GetInfo().GetProgress()) // 10/10 * 100 = 100%
		assert.Greater(t, resp.GetInfo().GetTimeCost(), uint64(0))
	})
}

func TestListRestoreSnapshotJobs(t *testing.T) {
	t.Run("list all jobs", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		// Add multiple jobs
		for i := 1; i <= 3; i++ {
			job := &copysegment.Job{
				CopySegmentJob: &datapb.CopySegmentJob{
					JobId:          int64(100 + i),
					CollectionId:   1,
					State:          datapb.CopySegmentJobState_CopySegmentJobExecuting,
					TotalSegments:  int64(i * 10),
					CopiedSegments: int64(i * 5),
					SnapshotName:   fmt.Sprintf("snapshot_%d", i),
				},
				Tr: timerecord.NewTimeRecorder(fmt.Sprintf("job_%d", i)),
			}
			err := svr.copySegmentMeta.AddJob(context.TODO(), job)
			require.NoError(t, err)
		}

		req := &datapb.ListRestoreSnapshotJobsRequest{}

		resp, err := svr.ListRestoreSnapshotJobs(context.Background(), req)
		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Len(t, resp.GetJobs(), 3)
	})

	t.Run("filter by collection id", func(t *testing.T) {
		svr := newTestServer(t)
		defer closeTestServer(t, svr)

		// Add jobs for different collections
		job1 := &copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:        201,
				CollectionId: 100,
				State:        datapb.CopySegmentJobState_CopySegmentJobExecuting,
				SnapshotName: "snapshot_1",
			},
			Tr: timerecord.NewTimeRecorder("job_1"),
		}
		err := svr.copySegmentMeta.AddJob(context.TODO(), job1)
		require.NoError(t, err)

		job2 := &copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:        202,
				CollectionId: 200,
				State:        datapb.CopySegmentJobState_CopySegmentJobExecuting,
				SnapshotName: "snapshot_2",
			},
			Tr: timerecord.NewTimeRecorder("job_2"),
		}
		err = svr.copySegmentMeta.AddJob(context.TODO(), job2)
		require.NoError(t, err)

		req := &datapb.ListRestoreSnapshotJobsRequest{
			CollectionId: 100,
		}

		resp, err := svr.ListRestoreSnapshotJobs(context.Background(), req)
		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int64(201), resp.GetJobs()[0].GetJobId())
	})
}

func TestServer_CreateSnapshot_DuplicateName(t *testing.T) {
	t.Run("snapshot name already exists", func(t *testing.T) {
		ctx := context.Background()
		existingSnapshotName := "test_snapshot"

		// Mock snapshotManager.GetSnapshot to simulate existing snapshot
		mockGetSnapshot := mockey.Mock((*snapshot.Manager).GetSnapshot).To(func(
			sm *snapshot.Manager,
			ctx context.Context,
			collectionID int64,
			name string,
		) (*datapb.SnapshotInfo, error) {
			// Return a snapshot to simulate it already exists
			return &datapb.SnapshotInfo{Name: name}, nil
		}).Build()
		defer mockGetSnapshot.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		// Try to create snapshot with duplicate name
		req := &datapb.CreateSnapshotRequest{
			Name:         existingSnapshotName,
			Description:  "duplicate snapshot",
			CollectionId: 200,
		}

		resp, err := server.CreateSnapshot(ctx, req)

		// Verify error response
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Error(t, merr.Error(resp))
		assert.True(t, errors.Is(merr.Error(resp), merr.ErrParameterInvalid))
		assert.Contains(t, resp.GetReason(), "already exists")
		assert.Contains(t, resp.GetReason(), existingSnapshotName)
	})
}

func TestServer_ExportSnapshot_ForwardsForeignStorageFields(t *testing.T) {
	ctx := context.Background()

	var capturedCollectionID int64
	var capturedSnapshotName string
	var capturedDBName string
	var capturedCollectionName string
	var capturedTargetS3Path string
	var capturedExternalSpec string
	var capturedKeys []message.ResourceKey
	lockAcquired := false
	fakeHandler := &embeddedHandler{}
	mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
		&meta.CollectionInfo{
			ID:           100,
			DatabaseName: "test_db",
			Schema:       &schemapb.CollectionSchema{Name: "test_coll"},
		}, nil,
	).Build()
	defer mockGetColl.UnPatch()
	mockBroadcaster := &embeddedBroadcastAPI{}
	mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
	defer mockClose.UnPatch()
	mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			capturedKeys = keys
			lockAcquired = true
			return mockBroadcaster, nil
		}).Build()
	defer mockBroadcast.UnPatch()
	mockExport := mockey.Mock((*snapshot.Manager).ExportSnapshot).To(
		func(
			_ *snapshot.Manager,
			_ context.Context,
			collectionID int64,
			snapshotName string,
			dbName string,
			collectionName string,
			targetS3Path string,
			externalSpec string,
		) (int64, error) {
			assert.True(t, lockAcquired, "export must acquire snapshot resource lock before pinning")
			capturedCollectionID = collectionID
			capturedSnapshotName = snapshotName
			capturedDBName = dbName
			capturedCollectionName = collectionName
			capturedTargetS3Path = targetS3Path
			capturedExternalSpec = externalSpec
			return 9001, nil
		}).Build()
	defer mockExport.UnPatch()

	server := &Server{
		handler:         fakeHandler,
		snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	resp, err := server.ExportSnapshot(ctx, &datapb.ExportSnapshotRequest{
		Name:         "snapshot-1",
		CollectionId: 100,
		TargetS3Path: "s3://foreign-bucket/export-root",
		ExternalSpec: `{"extfs":{"region":"us-west-2"}}`,
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	assert.Equal(t, int64(9001), resp.GetJobId())
	assert.Equal(t, int64(100), capturedCollectionID)
	assert.Equal(t, "snapshot-1", capturedSnapshotName)
	assert.Equal(t, "test_db", capturedDBName)
	assert.Equal(t, "test_coll", capturedCollectionName)
	assert.Equal(t, "s3://foreign-bucket/export-root", capturedTargetS3Path)
	assert.Equal(t, `{"extfs":{"region":"us-west-2"}}`, capturedExternalSpec)

	byDomain := make(map[messagespb.ResourceDomain]message.ResourceKey, len(capturedKeys))
	for _, k := range capturedKeys {
		byDomain[k.Domain] = k
	}
	assert.True(t, byDomain[messagespb.ResourceDomain_ResourceDomainDBName].Shared)
	assert.Equal(t, "test_db", byDomain[messagespb.ResourceDomain_ResourceDomainDBName].Key)
	assert.True(t, byDomain[messagespb.ResourceDomain_ResourceDomainCollectionName].Shared)
	assert.Equal(t, "test_db:test_coll", byDomain[messagespb.ResourceDomain_ResourceDomainCollectionName].Key)
	assert.True(t, byDomain[messagespb.ResourceDomain_ResourceDomainSnapshotName].Shared)
	assert.Equal(t, "100:snapshot-1", byDomain[messagespb.ResourceDomain_ResourceDomainSnapshotName].Key)
}

func TestServer_RollbackRestoreSnapshot(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		ctx := context.Background()

		dropCalled := false
		mockDrop := mockey.Mock(mockey.GetMethod(&broker.MockBroker{}, "DropCollection")).To(
			func(_ *broker.MockBroker, ctx context.Context, dbName, collectionName string) error {
				dropCalled = true
				assert.Equal(t, "test_db", dbName)
				assert.Equal(t, "test_collection", collectionName)
				return nil
			}).Build()
		defer mockDrop.UnPatch()

		mockBroker := broker.NewMockBroker(t)
		server := &Server{
			broker: mockBroker,
		}

		err := server.rollbackRestoreSnapshot(ctx, "test_db", "test_collection")

		assert.NoError(t, err)
		assert.True(t, dropCalled)
	})

	t.Run("caller_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DropCollection(mock.Anything, "test_db", "test_collection").RunAndReturn(
			func(ctx context.Context, _, _ string) error { return ctx.Err() })
		server := &Server{broker: mockBroker}

		assert.NoError(t, server.rollbackRestoreSnapshot(ctx, "test_db", "test_collection"))
	})

	t.Run("drop_failed", func(t *testing.T) {
		ctx := context.Background()

		expectedErr := errors.New("drop collection failed")
		mockDrop := mockey.Mock(mockey.GetMethod(&broker.MockBroker{}, "DropCollection")).To(
			func(_ *broker.MockBroker, ctx context.Context, dbName, collectionName string) error {
				return expectedErr
			}).Build()
		defer mockDrop.UnPatch()

		mockBroker := broker.NewMockBroker(t)
		server := &Server{
			broker: mockBroker,
		}

		err := server.rollbackRestoreSnapshot(ctx, "test_db", "test_collection")

		assert.Error(t, err)
		assert.Equal(t, expectedErr, err)
	})
}

func TestServer_DropSnapshot(t *testing.T) {
	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		resp, err := server.DropSnapshot(ctx, &datapb.DropSnapshotRequest{
			Name: "test_snapshot",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
	})

	t.Run("snapshot_not_found_returns_success", func(t *testing.T) {
		ctx := context.Background()

		// Mock GetSnapshot to return ErrSnapshotNotFound — DropSnapshot should
		// treat this as idempotent success and return early BEFORE broadcast.
		mockGetSnapshot := mockey.Mock((*snapshot.Manager).GetSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
				return nil, merr.WrapErrSnapshotNotFound(name)
			}).Build()
		defer mockGetSnapshot.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.DropSnapshot(ctx, &datapb.DropSnapshotRequest{
			Name: "non_existent_snapshot",
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp))
	})

	t.Run("snapshot_lookup_generic_error_surfaces", func(t *testing.T) {
		ctx := context.Background()

		// Mock GetSnapshot to return a non-NotFound error (e.g. etcd timeout).
		// DropSnapshot must NOT swallow it as idempotent success.
		mockGetSnapshot := mockey.Mock((*snapshot.Manager).GetSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
				return nil, errors.New("etcd unavailable")
			}).Build()
		defer mockGetSnapshot.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.DropSnapshot(ctx, &datapb.DropSnapshotRequest{
			Name: "some_snapshot",
		})

		assert.NoError(t, err)
		// Non-NotFound error must be reported to caller.
		assert.Error(t, merr.Error(resp))
	})

	t.Run("snapshot_dropped_between_check_and_lock", func(t *testing.T) {
		ctx := context.Background()

		// Mock GetSnapshot: first call returns success, second returns ErrSnapshotNotFound.
		// This simulates another goroutine dropping the snapshot between the
		// pre-lock check and the post-lock double-check (TOCTOU pattern).
		callCount := 0
		mockGetSnapshot := mockey.Mock((*snapshot.Manager).GetSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
				callCount++
				if callCount == 1 {
					return &datapb.SnapshotInfo{Name: name}, nil
				}
				return nil, merr.WrapErrSnapshotNotFound(name)
			}).Build()
		defer mockGetSnapshot.UnPatch()

		// Resolve collection via datacoord-local handler cache — no broker RPC.
		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
			&meta.CollectionInfo{
				ID:           100,
				DatabaseName: "test_db",
				Schema:       &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil,
		).Build()
		defer mockGetColl.UnPatch()

		mockBroadCaster := &embeddedBroadcastAPI{}
		mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
		defer mockClose.UnPatch()

		mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return mockBroadCaster, nil
			}).Build()
		defer mockBroadcast.UnPatch()

		server := &Server{
			handler:         fakeHandler,
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.DropSnapshot(ctx, &datapb.DropSnapshotRequest{
			Name: "concurrent_dropped_snapshot",
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp))
		assert.Equal(t, 2, callCount, "GetSnapshot should be called exactly twice (pre-lock + post-lock)")
	})

	t.Run("snapshot_pinned_rejected_before_broadcast", func(t *testing.T) {
		// DropSnapshot must reject a pinned snapshot at the service layer,
		// under the exclusive broadcast lock, BEFORE invoking Broadcast().
		// This closes the retry-forever deadlock on ErrSnapshotPinned inside
		// the ack callback (which would hold the resource key lock forever).
		ctx := context.Background()

		mockGetSnapshot := mockey.Mock((*snapshot.Manager).GetSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
				return &datapb.SnapshotInfo{Name: name}, nil
			}).Build()
		defer mockGetSnapshot.UnPatch()

		// Pin check returns true — snapshot is pinned.
		hasPinsCallCount := 0
		mockHasPins := mockey.Mock((*snapshot.Manager).HasActivePins).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (bool, error) {
				hasPinsCallCount++
				return true, nil
			}).Build()
		defer mockHasPins.UnPatch()

		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
			&meta.CollectionInfo{
				ID:           100,
				DatabaseName: "test_db",
				Schema:       &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil,
		).Build()
		defer mockGetColl.UnPatch()

		mockBroadCaster := &embeddedBroadcastAPI{}
		mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
		defer mockClose.UnPatch()

		// Broadcast() must NOT be called — rejection happens before it.
		broadcastCalled := false
		mockBroadcastSend := mockey.Mock((*embeddedBroadcastAPI).Broadcast).To(
			func(b *embeddedBroadcastAPI, ctx context.Context, msg message.BroadcastMutableMessage) (*types2.BroadcastAppendResult, error) {
				broadcastCalled = true
				return nil, nil
			}).Build()
		defer mockBroadcastSend.UnPatch()

		mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return mockBroadCaster, nil
			}).Build()
		defer mockBroadcast.UnPatch()

		server := &Server{
			handler:         fakeHandler,
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.DropSnapshot(ctx, &datapb.DropSnapshotRequest{
			Name:         "pinned_snapshot",
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
		assert.True(t, errors.Is(merr.Error(resp), merr.ErrSnapshotPinned))
		assert.Equal(t, 1, hasPinsCallCount, "HasActivePins must be called exactly once under the broadcast lock")
		assert.False(t, broadcastCalled, "Broadcast must NOT be called once pin check fails")
	})

	t.Run("has_active_pins_error_surfaces", func(t *testing.T) {
		// If HasActivePins itself fails (e.g. etcd timeout), DropSnapshot must
		// surface the error instead of treating it as "not pinned" and proceeding
		// to broadcast — that would bypass the pin check.
		ctx := context.Background()

		mockGetSnapshot := mockey.Mock((*snapshot.Manager).GetSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
				return &datapb.SnapshotInfo{Name: name}, nil
			}).Build()
		defer mockGetSnapshot.UnPatch()

		mockHasPins := mockey.Mock((*snapshot.Manager).HasActivePins).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (bool, error) {
				return false, errors.New("etcd timeout during pin check")
			}).Build()
		defer mockHasPins.UnPatch()

		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
			&meta.CollectionInfo{
				ID:           100,
				DatabaseName: "test_db",
				Schema:       &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil,
		).Build()
		defer mockGetColl.UnPatch()

		mockBroadCaster := &embeddedBroadcastAPI{}
		mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
		defer mockClose.UnPatch()

		mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return mockBroadCaster, nil
			}).Build()
		defer mockBroadcast.UnPatch()

		server := &Server{
			handler:         fakeHandler,
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.DropSnapshot(ctx, &datapb.DropSnapshotRequest{
			Name:         "test_snapshot",
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
		assert.Contains(t, resp.GetReason(), "etcd timeout during pin check")
	})

	// snapshot_being_restored_returns_error test removed: pin-based protection means
	// DropSnapshot rejection for in-flight restore is covered by the pin check above —
	// restore pins the snapshot at phase 0, so HasActivePins already returns true.
}

func TestServer_DescribeSnapshot(t *testing.T) {
	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		resp, err := server.DescribeSnapshot(ctx, &datapb.DescribeSnapshotRequest{
			Name: "test_snapshot",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("snapshot_not_found", func(t *testing.T) {
		ctx := context.Background()

		// Mock DescribeSnapshot to return error
		mockDescribe := mockey.Mock((*snapshot.Manager).DescribeSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (*snapshotstorage.SnapshotData, error) {
				return nil, errors.New("snapshot not found: " + name)
			}).Build()
		defer mockDescribe.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.DescribeSnapshot(ctx, &datapb.DescribeSnapshotRequest{
			Name: "non_existent_snapshot",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("success", func(t *testing.T) {
		ctx := context.Background()
		mockBuildURI := mockey.Mock(snapshotstorage.BuildInstanceSnapshotURI).
			Return("https://s3.us-west-2.amazonaws.com/snapshot-bucket/files/snapshots/100/metadata/1.json", nil).
			Build()
		defer mockBuildURI.UnPatch()

		// Mock DescribeSnapshot to return snapshot data
		mockDescribe := mockey.Mock((*snapshot.Manager).DescribeSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (*snapshotstorage.SnapshotData, error) {
				return &snapshotstorage.SnapshotData{
					SnapshotInfo: &datapb.SnapshotInfo{
						Name:         name,
						CollectionId: 100,
					},
					Collection: &datapb.CollectionDescription{
						Schema: &schemapb.CollectionSchema{
							Name: "test_collection",
						},
					},
				}, nil
			}).Build()
		defer mockDescribe.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.DescribeSnapshot(ctx, &datapb.DescribeSnapshotRequest{
			Name: "test_snapshot",
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, "test_snapshot", resp.GetSnapshotInfo().GetName())
		assert.Equal(t, int64(100), resp.GetSnapshotInfo().GetCollectionId())
		assert.Equal(t,
			"https://s3.us-west-2.amazonaws.com/snapshot-bucket/files/snapshots/100/metadata/1.json",
			resp.GetSnapshotInfo().GetS3Location(),
		)
	})

	t.Run("success_with_collection_info", func(t *testing.T) {
		ctx := context.Background()
		mockBuildURI := mockey.Mock(snapshotstorage.BuildInstanceSnapshotURI).
			Return("https://s3.us-west-2.amazonaws.com/snapshot-bucket/files/snapshots/100/metadata/1.json", nil).
			Build()
		defer mockBuildURI.UnPatch()

		// Mock DescribeSnapshot to return snapshot data with collection info
		mockDescribe := mockey.Mock((*snapshot.Manager).DescribeSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (*snapshotstorage.SnapshotData, error) {
				return &snapshotstorage.SnapshotData{
					SnapshotInfo: &datapb.SnapshotInfo{
						Name:         name,
						CollectionId: 100,
					},
					Collection: &datapb.CollectionDescription{
						Schema: &schemapb.CollectionSchema{
							Name: "test_collection",
						},
					},
					Indexes: []*indexpb.IndexInfo{
						{IndexID: 1, IndexName: "idx1"},
					},
				}, nil
			}).Build()
		defer mockDescribe.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.DescribeSnapshot(ctx, &datapb.DescribeSnapshotRequest{
			Name:                  "test_snapshot",
			IncludeCollectionInfo: true,
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.NotNil(t, resp.GetCollectionInfo())
		assert.Equal(t, "test_collection", resp.GetCollectionInfo().GetSchema().GetName())
		assert.Len(t, resp.GetIndexInfos(), 1)
	})

	t.Run("missing_snapshot_info", func(t *testing.T) {
		ctx := context.Background()
		mockDescribe := mockey.Mock((*snapshot.Manager).DescribeSnapshot).Return(
			&snapshotstorage.SnapshotData{},
			nil,
		).Build()
		defer mockDescribe.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.DescribeSnapshot(ctx, &datapb.DescribeSnapshotRequest{Name: "invalid_snapshot"})

		require.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})
}

func TestServer_ListSnapshots(t *testing.T) {
	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		resp, err := server.ListSnapshots(ctx, &datapb.ListSnapshotsRequest{
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("success_empty_list", func(t *testing.T) {
		ctx := context.Background()

		// Mock ListSnapshots to return empty list
		mockList := mockey.Mock((*snapshot.Manager).ListSnapshots).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID, partitionID, dbID int64) ([]*datapb.SnapshotSummary, error) {
				return []*datapb.SnapshotSummary{}, nil
			}).Build()
		defer mockList.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.ListSnapshots(ctx, &datapb.ListSnapshotsRequest{
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Empty(t, resp.GetSnapshots())
	})

	t.Run("success_with_snapshots", func(t *testing.T) {
		ctx := context.Background()

		// Mock ListSnapshots to return list
		mockList := mockey.Mock((*snapshot.Manager).ListSnapshots).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID, partitionID, dbID int64) ([]*datapb.SnapshotSummary, error) {
				return []*datapb.SnapshotSummary{{Name: "snapshot1", CreateTs: 200, Description: "daily"}, {Name: "snapshot2", CreateTs: 100}}, nil
			}).Build()
		defer mockList.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.ListSnapshots(ctx, &datapb.ListSnapshotsRequest{
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, []string{"snapshot1", "snapshot2"}, resp.GetSnapshots())
		require.Len(t, resp.GetSnapshotSummaries(), 2)
		assert.Equal(t, int64(200), resp.GetSnapshotSummaries()[0].GetCreateTs())
		assert.Equal(t, "daily", resp.GetSnapshotSummaries()[0].GetDescription())
		for i, info := range resp.GetSnapshotSummaries() {
			assert.Equal(t, resp.GetSnapshots()[i], info.GetName())
		}
	})

	t.Run("list_error", func(t *testing.T) {
		ctx := context.Background()

		// Mock ListSnapshots to return error
		mockList := mockey.Mock((*snapshot.Manager).ListSnapshots).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID, partitionID, dbID int64) ([]*datapb.SnapshotSummary, error) {
				return nil, errors.New("failed to list snapshots")
			}).Build()
		defer mockList.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.ListSnapshots(ctx, &datapb.ListSnapshotsRequest{
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})
}

func TestServer_RestoreSnapshot(t *testing.T) {
	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		resp, err := server.RestoreSnapshot(ctx, &datapb.RestoreSnapshotRequest{
			Name:                 "test_snapshot",
			TargetDbName:         "default",
			TargetCollectionName: "new_collection",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("missing_snapshot_name", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.RestoreSnapshot(ctx, &datapb.RestoreSnapshotRequest{
			Name:                 "",
			TargetDbName:         "default",
			TargetCollectionName: "new_collection",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.True(t, errors.Is(merr.Error(resp.GetStatus()), merr.ErrParameterMissing))
	})

	t.Run("missing_collection_name", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.RestoreSnapshot(ctx, &datapb.RestoreSnapshotRequest{
			Name:                 "test_snapshot",
			TargetDbName:         "default",
			TargetCollectionName: "",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.True(t, errors.Is(merr.Error(resp.GetStatus()), merr.ErrParameterMissing))
	})

	t.Run("snapshot_not_found", func(t *testing.T) {
		ctx := context.Background()

		// After the Phase 0 lock refactor, the snapshot existence check is
		// performed under the restore lock by PinSnapshot (which calls
		// getSnapshotByName internally). We mock PinSnapshot to return
		// ErrSnapshotNotFound.
		mockPin := mockey.Mock((*snapshot.SnapshotMeta).PinSnapshot).Return(
			int64(0), 0, merr.WrapErrSnapshotNotFound("non_existent_snapshot")).Build()
		defer mockPin.UnPatch()

		mockBroadCaster := &embeddedBroadcastAPI{}
		mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
		defer mockClose.UnPatch()

		mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return mockBroadCaster, nil
			}).Build()
		defer mockBroadcast.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, snapshot.NewRestoreAbsentTargetBroker(t), nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		server.ddl = newDDLCallbacks(server)

		resp, err := server.RestoreSnapshot(ctx, &datapb.RestoreSnapshotRequest{
			Name:                 "non_existent_snapshot",
			TargetDbName:         "default",
			TargetCollectionName: "new_collection",
		})

		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrSnapshotNotFound)
	})
}

func TestServer_ExportSnapshot(t *testing.T) {
	ctx := context.Background()

	fakeHandler := &embeddedHandler{}
	mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
		&meta.CollectionInfo{
			ID:           100,
			DatabaseName: "test_db",
			Schema:       &schemapb.CollectionSchema{Name: "test_coll"},
		}, nil,
	).Build()
	defer mockGetColl.UnPatch()
	mockBroadcaster := &embeddedBroadcastAPI{}
	mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
	defer mockClose.UnPatch()
	mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(mockBroadcaster, nil).Build()
	defer mockBroadcast.UnPatch()
	mockExport := mockey.Mock((*snapshot.Manager).ExportSnapshot).Return(int64(0), merr.WrapErrServiceUnimplemented(errors.New("not implemented"))).Build()
	defer mockExport.UnPatch()

	server := &Server{
		handler:         fakeHandler,
		snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	resp, err := server.ExportSnapshot(ctx, &datapb.ExportSnapshotRequest{
		Name:         "test_snapshot",
		CollectionId: 100,
		TargetS3Path: "s3://bucket/export-root",
	})

	assert.NoError(t, err)
	statusErr := merr.Error(resp.GetStatus())
	assert.Error(t, statusErr)
	assert.True(t, errors.Is(statusErr, merr.ErrServiceUnimplemented))
	assert.False(t, merr.IsRetryableErr(statusErr))
}

func TestServer_GetExportSnapshotState(t *testing.T) {
	t.Run("validates request", func(t *testing.T) {
		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.GetExportSnapshotState(context.Background(), nil)
		require.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))

		resp, err = server.GetExportSnapshotState(context.Background(), &datapb.GetExportSnapshotStateRequest{})
		require.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("returns persisted job info", func(t *testing.T) {
		manager := &snapshot.Manager{}
		expected := &datapb.ExportSnapshotJobInfo{
			JobId:               9001,
			State:               datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			Progress:            100,
			SnapshotMetadataUri: "s3://bucket/export-root/snapshots/100/metadata/1.json",
		}
		mockGetState := mockey.Mock((*snapshot.Manager).GetExportSnapshotState).Return(expected, nil).Build()
		defer mockGetState.UnPatch()
		server := &Server{snapshotManager: manager}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.GetExportSnapshotState(context.Background(), &datapb.GetExportSnapshotStateRequest{JobId: 9001})

		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, expected, resp.GetInfo())
	})

	t.Run("returns lookup error in status", func(t *testing.T) {
		manager := &snapshot.Manager{}
		mockGetState := mockey.Mock((*snapshot.Manager).GetExportSnapshotState).
			Return((*datapb.ExportSnapshotJobInfo)(nil), merr.WrapErrParameterInvalidMsg("snapshot export job 9001 not found")).
			Build()
		defer mockGetState.UnPatch()
		server := &Server{snapshotManager: manager}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.GetExportSnapshotState(context.Background(), &datapb.GetExportSnapshotStateRequest{JobId: 9001})

		require.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Nil(t, resp.GetInfo())
	})
}

func TestServer_CreateSnapshot_AdditionalCases(t *testing.T) {
	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		resp, err := server.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{
			Name:         "test_snapshot",
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
	})

	t.Run("snapshot_already_exists", func(t *testing.T) {
		ctx := context.Background()

		// Mock GetSnapshot to return existing snapshot (no error means it exists)
		mockGet := mockey.Mock((*snapshot.Manager).GetSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
				return &datapb.SnapshotInfo{Name: name}, nil
			}).Build()
		defer mockGet.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{
			Name:         "existing_snapshot",
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
		assert.True(t, errors.Is(merr.Error(resp), merr.ErrParameterInvalid))
		assert.Contains(t, resp.GetReason(), "already exists")
	})

	// Regression for the defense-in-depth validation added in Server.CreateSnapshot.
	// Proxy already validates this range, but a misbehaving client could bypass Proxy
	// by calling DataCoord directly, so the owner of the feature must re-check.
	t.Run("compaction_protection_seconds_negative", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{
			Name:                        "bad_request",
			CollectionId:                100,
			CompactionProtectionSeconds: -1,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
		assert.True(t, errors.Is(merr.Error(resp), merr.ErrParameterInvalid))
		assert.Contains(t, resp.GetReason(), "non-negative")
	})

	t.Run("compaction_protection_seconds_over_max", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		maxSec := paramtable.Get().DataCoordCfg.SnapshotMaxCompactionProtectionSeconds.GetAsInt64()

		resp, err := server.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{
			Name:                        "bad_request",
			CollectionId:                100,
			CompactionProtectionSeconds: maxSec + 1,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
		assert.True(t, errors.Is(merr.Error(resp), merr.ErrParameterInvalid))
		assert.Contains(t, resp.GetReason(), "must not exceed")
	})

	t.Run("get_snapshot_unexpected_error_pre_lock", func(t *testing.T) {
		ctx := context.Background()

		// Simulate a non-NotFound failure from GetSnapshot (e.g. etcd timeout,
		// decode failure). Such errors must be surfaced — not silently treated
		// as "snapshot does not exist" — so the broadcast path is never reached.
		unexpectedErr := errors.New("etcd request timeout")
		mockGet := mockey.Mock((*snapshot.Manager).GetSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
				return nil, unexpectedErr
			}).Build()
		defer mockGet.UnPatch()

		// handler.GetCollection should NOT be invoked — pre-lock GetSnapshot
		// failure must short-circuit before collection resolution. We still
		// patch it to assert it's never called.
		handlerCalled := false
		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).To(
			func(_ *embeddedHandler, _ context.Context, _ int64) (*meta.CollectionInfo, error) {
				handlerCalled = true
				return &meta.CollectionInfo{DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "test_coll"}}, nil
			}).Build()
		defer mockGetColl.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
			handler:         fakeHandler,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{
			Name:         "any_snapshot",
			CollectionId: 100,
		})

		// Surface the underlying error rather than fall through to broadcast.
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
		assert.Contains(t, resp.GetReason(), "etcd request timeout")
		assert.False(t, handlerCalled, "handler.GetCollection must NOT be called once pre-lock GetSnapshot errors out")
	})

	t.Run("get_snapshot_unexpected_error_post_lock", func(t *testing.T) {
		ctx := context.Background()

		// First call (pre-lock): NotFound — pass through.
		// Second call (post-lock double-check): non-NotFound — must be surfaced.
		callCount := 0
		mockGet := mockey.Mock((*snapshot.Manager).GetSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
				callCount++
				if callCount == 1 {
					return nil, merr.WrapErrSnapshotNotFound(name, "first lookup")
				}
				return nil, errors.New("etcd decode failure")
			}).Build()
		defer mockGet.UnPatch()

		// Resolve collection via local handler cache — no broker RPC.
		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
			&meta.CollectionInfo{
				ID:           100,
				DatabaseName: "default",
				Schema:       &schemapb.CollectionSchema{Name: "test_collection"},
			}, nil,
		).Build()
		defer mockGetColl.UnPatch()

		// Stub out broadcaster acquisition with a closeable no-op so the flow
		// reaches the post-lock re-check.
		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return()
		mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return bapi, nil
			}).Build()
		defer mockBroadcast.UnPatch()

		fakeBroker := &meta.EmbeddedBroker{}
		mockHasCollection := mockey.Mock((*meta.EmbeddedBroker).HasCollection).Return(true, nil).Build()
		defer mockHasCollection.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
			handler:         fakeHandler,
			broker:          fakeBroker,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{
			Name:         "any_snapshot",
			CollectionId: 100,
		})

		// Post-lock check error must surface — broadcast must NOT proceed.
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
		assert.Contains(t, resp.GetReason(), "etcd decode failure")
		assert.Equal(t, 2, callCount, "GetSnapshot should be invoked twice (pre-lock + post-lock)")
	})

	t.Run("collection_dropped_after_lock_acquisition", func(t *testing.T) {
		ctx := context.Background()

		mockGet := mockey.Mock((*snapshot.Manager).GetSnapshot).Return(
			nil, merr.WrapErrSnapshotNotFound("race_snapshot", "not found"),
		).Build()
		defer mockGet.UnPatch()

		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
			&meta.CollectionInfo{
				ID:           100,
				DatabaseName: "default",
				Schema:       &schemapb.CollectionSchema{Name: "test_collection"},
			}, nil,
		).Build()
		defer mockGetColl.UnPatch()

		broadcastCalled := false
		mockBroadcaster := &embeddedBroadcastAPI{}
		mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
		defer mockClose.UnPatch()
		mockDoBroadcast := mockey.Mock((*embeddedBroadcastAPI).Broadcast).To(
			func(_ *embeddedBroadcastAPI, _ context.Context, _ message.BroadcastMutableMessage) (*types2.BroadcastAppendResult, error) {
				broadcastCalled = true
				return &types2.BroadcastAppendResult{}, nil
			}).Build()
		defer mockDoBroadcast.UnPatch()
		mockStartBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return mockBroadcaster, nil
			}).Build()
		defer mockStartBroadcast.UnPatch()

		hasCollectionCalled := false
		fakeBroker := &meta.EmbeddedBroker{}
		mockHasCollection := mockey.Mock((*meta.EmbeddedBroker).HasCollection).To(
			func(_ *meta.EmbeddedBroker, _ context.Context, collectionID int64) (bool, error) {
				hasCollectionCalled = true
				assert.Equal(t, int64(100), collectionID)
				return false, nil
			}).Build()
		defer mockHasCollection.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
			handler:         fakeHandler,
			broker:          fakeBroker,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{
			Name:         "race_snapshot",
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
		assert.True(t, errors.Is(merr.Error(resp), merr.ErrCollectionNotFound))
		assert.True(t, hasCollectionCalled, "collection availability must be checked under the resource lock")
		assert.False(t, broadcastCalled, "CreateSnapshot must not broadcast after DropCollection wins the lock race")
	})

	t.Run("collection_recheck_error_after_lock", func(t *testing.T) {
		ctx := context.Background()

		mockGet := mockey.Mock((*snapshot.Manager).GetSnapshot).Return(
			nil, merr.WrapErrSnapshotNotFound("race_snapshot", "not found"),
		).Build()
		defer mockGet.UnPatch()

		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
			&meta.CollectionInfo{
				ID:           100,
				DatabaseName: "default",
				Schema:       &schemapb.CollectionSchema{Name: "test_collection"},
			}, nil,
		).Build()
		defer mockGetColl.UnPatch()

		broadcastCalled := false
		mockBroadcaster := &embeddedBroadcastAPI{}
		mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
		defer mockClose.UnPatch()
		mockDoBroadcast := mockey.Mock((*embeddedBroadcastAPI).Broadcast).To(
			func(_ *embeddedBroadcastAPI, _ context.Context, _ message.BroadcastMutableMessage) (*types2.BroadcastAppendResult, error) {
				broadcastCalled = true
				return &types2.BroadcastAppendResult{}, nil
			}).Build()
		defer mockDoBroadcast.UnPatch()
		mockStartBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return mockBroadcaster, nil
			}).Build()
		defer mockStartBroadcast.UnPatch()

		fakeBroker := &meta.EmbeddedBroker{}
		mockHasCollection := mockey.Mock((*meta.EmbeddedBroker).HasCollection).Return(
			false, errors.New("rootcoord unavailable"),
		).Build()
		defer mockHasCollection.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
			handler:         fakeHandler,
			broker:          fakeBroker,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{
			Name:         "race_snapshot",
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
		assert.Contains(t, resp.GetReason(), "rootcoord unavailable")
		assert.False(t, broadcastCalled, "CreateSnapshot must not broadcast if the lock-held collection recheck fails")
	})
}

// TestServer_PinSnapshotData_AcquiresResourceKeyLock verifies that
// PinSnapshotData acquires the shared (db, collection, snapshot) resource key
// lock set BEFORE calling snapshotManager.PinSnapshotData. Without this, a
// concurrent DropSnapshot could slip in between its own pre-flight pin check
// and the ack callback, causing the callback to observe an active pin and
// retry forever.
func TestServer_PinSnapshotData_AcquiresResourceKeyLock(t *testing.T) {
	t.Run("locks_before_pinning", func(t *testing.T) {
		ctx := context.Background()

		// Resolve collection identity from datacoord-local handler cache — no
		// broker RPC on the hot path.
		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
			&meta.CollectionInfo{
				ID:           100,
				DatabaseName: "test_db",
				Schema:       &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil,
		).Build()
		defer mockGetColl.UnPatch()

		// Record which resource keys were requested, and assert the call order.
		var capturedKeys []message.ResourceKey
		lockAcquired := false
		mockBroadcaster := &embeddedBroadcastAPI{}
		mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
		defer mockClose.UnPatch()
		mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				capturedKeys = keys
				lockAcquired = true
				return mockBroadcaster, nil
			}).Build()
		defer mockBroadcast.UnPatch()

		// PinSnapshotData must be called AFTER the lock is acquired.
		mockPin := mockey.Mock((*snapshot.Manager).PinSnapshotData).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string, ttl int64) (int64, error) {
				assert.True(t, lockAcquired, "lock must be acquired before PinSnapshotData is called")
				return 42, nil
			}).Build()
		defer mockPin.UnPatch()

		server := &Server{
			handler:         fakeHandler,
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.PinSnapshotData(ctx, &datapb.PinSnapshotDataRequest{
			CollectionId: 100,
			Name:         "test_snapshot",
			TtlSeconds:   0,
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int64(42), resp.GetPinId())

		// The lock set must include ALL THREE shared keys (db, collection,
		// snapshot). Any one of them missing would allow a concurrent
		// DropCollection or DropSnapshot to slip in between our pre-flight
		// check and the ack callback — dropping one of these keys in a future
		// refactor would silently re-open the race. The shared snapshot key
		// must also be namespaced by collectionID so snapshots that reuse a
		// name across collections don't false-contend.
		byDomain := make(map[messagespb.ResourceDomain]message.ResourceKey, len(capturedKeys))
		for _, k := range capturedKeys {
			byDomain[k.Domain] = k
		}

		dbKey, ok := byDomain[messagespb.ResourceDomain_ResourceDomainDBName]
		assert.True(t, ok, "PinSnapshotData must acquire a DBName resource key")
		assert.True(t, dbKey.Shared, "DBName key must be shared (Pin is a reader against DropDatabase)")
		assert.Equal(t, "test_db", dbKey.Key, "DBName key must match the resolved db")

		collKey, ok := byDomain[messagespb.ResourceDomain_ResourceDomainCollectionName]
		assert.True(t, ok, "PinSnapshotData must acquire a CollectionName resource key")
		assert.True(t, collKey.Shared, "CollectionName key must be shared (Pin is a reader against DropCollection)")
		assert.Equal(t, "test_db:test_coll", collKey.Key, "CollectionName key must be db:collection namespaced")

		snapKey, ok := byDomain[messagespb.ResourceDomain_ResourceDomainSnapshotName]
		assert.True(t, ok, "PinSnapshotData must acquire a SnapshotName resource key")
		assert.True(t, snapKey.Shared, "SnapshotName key must be shared so concurrent Pins don't serialize")
		assert.Equal(t, "100:test_snapshot", snapKey.Key,
			"SnapshotName key must be collectionID:name — the composite namespace that closes the Pin/Drop TOCTOU")
	})

	t.Run("collection_lookup_failed", func(t *testing.T) {
		ctx := context.Background()

		// handler.GetCollection returning an error (collection not in datacoord
		// cache AND rootcoord fallback failed) must surface to the user rather
		// than fall through into the broadcast path.
		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
			nil, errors.New("collection gone"),
		).Build()
		defer mockGetColl.UnPatch()

		server := &Server{
			handler:         fakeHandler,
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.PinSnapshotData(ctx, &datapb.PinSnapshotDataRequest{
			CollectionId: 100,
			Name:         "test_snapshot",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("collection_not_found", func(t *testing.T) {
		// handler.GetCollection returning (nil, nil) is the "cache-miss +
		// fallback also returned nil" path — must be surfaced as
		// ErrCollectionNotFound so the client sees a clear error.
		ctx := context.Background()

		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
			nil, nil,
		).Build()
		defer mockGetColl.UnPatch()

		server := &Server{
			handler:         fakeHandler,
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.PinSnapshotData(ctx, &datapb.PinSnapshotDataRequest{
			CollectionId: 100,
			Name:         "test_snapshot",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.True(t, errors.Is(merr.Error(resp.GetStatus()), merr.ErrCollectionNotFound))
	})

	t.Run("lock_acquisition_failed", func(t *testing.T) {
		ctx := context.Background()

		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
			&meta.CollectionInfo{
				ID:           100,
				DatabaseName: "test_db",
				Schema:       &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil,
		).Build()
		defer mockGetColl.UnPatch()

		mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return nil, errors.New("lock acquisition failed")
			}).Build()
		defer mockBroadcast.UnPatch()

		// PinSnapshotData must NOT be called if lock fails.
		pinCalled := false
		mockPin := mockey.Mock((*snapshot.Manager).PinSnapshotData).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string, ttl int64) (int64, error) {
				pinCalled = true
				return 0, nil
			}).Build()
		defer mockPin.UnPatch()

		server := &Server{
			handler:         fakeHandler,
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.PinSnapshotData(ctx, &datapb.PinSnapshotDataRequest{
			CollectionId: 100,
			Name:         "test_snapshot",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.False(t, pinCalled, "PinSnapshotData must not be called when lock acquisition fails")
	})
}

func TestServer_CommitBackfillResult(t *testing.T) {
	// Small helper to build a minimal Server with a healthy state and a
	// chunk manager that always returns the supplied JSON bytes.
	newServerForCommit := func(t *testing.T, m *meta.Meta, b broker.Broker, jsonBytes []byte) *Server {
		cm := mock_storage.NewMockChunkManager(t)
		cm.EXPECT().Size(mock.Anything, mock.Anything).Return(int64(len(jsonBytes)), nil).Maybe()
		cm.EXPECT().Read(mock.Anything, mock.Anything).Return(jsonBytes, nil).Maybe()
		m.ChunkManager = cm
		if b == nil {
			// CommitBackfillResult describes the collection before classification;
			// a nil broker stands in for tests that do not exercise the broker.
			mockBroker := broker.NewMockBroker(t)
			mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
				Return(&milvuspb.DescribeCollectionResponse{
					Status: merr.Success(), DbName: "default", CollectionName: "c",
				}, nil).Maybe()
			b = mockBroker
		}
		s := &Server{
			meta:        m,
			domainMetas: domainMetas{indexMeta: index.IndexMetaFromTestMeta(m)},
			broker:      b,
		}
		s.stateCode.Store(commonpb.StateCode_Healthy)
		return s
	}

	// captureManifestCommits intercepts meta.CommitSegmentManifests so tests can
	// assert the exact commit units the backfill handler builds, instead of
	// inspecting broadcast payloads.
	captureManifestCommits := func(t *testing.T) (*[]SegmentManifestCommit, func()) {
		var captured []SegmentManifestCommit
		patch := mockey.Mock((*Server).commitSegmentManifests).To(
			func(_ *Server, _ context.Context, commits []SegmentManifestCommit) error {
				captured = append(captured, commits...)
				return nil
			}).Build()
		return &captured, func() { patch.UnPatch() }
	}

	// captureSingleManifestCommit intercepts meta.CommitSegmentManifest (the
	// per-segment commit) for replace-of-indexed-field entries, which the
	// handler routes through the single-commit path because it can retract
	// SegmentIndex records atomically with the manifest pointer.
	captureSingleManifestCommit := func(t *testing.T) (*[]SegmentManifestCommit, func()) {
		var captured []SegmentManifestCommit
		patch := mockey.Mock((*Server).commitSegmentManifest).To(
			func(_ *Server, _ context.Context, commit SegmentManifestCommit) error {
				captured = append(captured, commit)
				return nil
			}).Build()
		return &captured, func() { patch.UnPatch() }
	}

	// emptyManifestColumnGroups stubs the delta replay check to see an empty
	// manifest (no pre-existing columns), so the add/replace proceeds to the
	// manifest commit. The real manifest-descriptor path is covered by the
	// replay/conflict subtests below.
	emptyManifestColumnGroups := func(t *testing.T) func() {
		patch := mockey.Mock(packed.ReadManifestColumnGroups).To(
			func(_ string, _ *indexpb.StorageConfig) ([]packed.ColumnGroupEntry, error) {
				return nil, nil
			}).Build()
		return func() { patch.UnPatch() }
	}

	// V3 legacy happy path: 2 V3 segments with pre-baked versions are adopted
	// through meta.CommitSegmentManifests (Noop mutations, no broadcast).
	t.Run("v3_happy_path", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)

		for _, id := range []int64{1001, 1002} {
			m.AddSegment(ctx, &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:             id,
					CollectionID:   100,
					State:          commonpb.SegmentState_Flushed,
					StorageVersion: storage.StorageV3,
					ManifestPath:   packed.MarshalManifestPath("/seg/"+strconv.FormatInt(id, 10), 1),
				},
			})
		}

		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "1001": {"version": 10, "rowCount": 5, "outputPath": "s3a://bkt/seg/1001", "manifestPaths": []},
            "1002": {"version": 20, "rowCount": 7, "outputPath": "s3a://bkt/seg/1002", "manifestPaths": []}
          }
        }`

		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status:         merr.Success(),
				DbName:         "default",
				CollectionName: "test_collection",
			}, nil).Maybe()

		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		captured, unpatch := captureManifestCommits(t)
		defer unpatch()
		// Stub the delta replay check to an empty manifest view; the real
		// descriptor path is covered by the replay/conflict subtests.
		unpatchReadCGs := emptyManifestColumnGroups(t)
		defer unpatchReadCGs()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bucket/path/to/result.json",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(2), resp.GetTotalSegments())
		assert.Equal(t, int32(2), resp.GetCommittedSegments())
		assert.Equal(t, int32(0), resp.GetFailedSegments())
		// Both entries are legacy Noop adoptions with no source-version pin.
		require.Len(t, *captured, 2)
		for _, c := range *captured {
			assert.Equal(t, ManifestMutationNoop, c.Mutation.Type)
			assert.Equal(t, "", c.ExpectedManifest)
			_, ver, err := packed.UnmarshalManifestPath(c.Mutation.ManifestPath)
			require.NoError(t, err)
			assert.Greater(t, ver, int64(0))
		}
	})

	// Unhealthy state: reject without reading anything.
	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()
		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("schema_unavailable_is_retriable", func(t *testing.T) {
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		result := `{"success":true,"collectionId":100,"schemaVersion":0,"segments":{"501":{"version":10}}}`
		// The default broker returns a collection description without a schema.
		server := newServerForCommit(t, m, nil, []byte(result))

		resp, err := server.CommitBackfillResult(context.Background(), &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/result.json",
		})
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnavailable)
		assert.True(t, resp.GetStatus().GetRetriable())
		assert.Zero(t, resp.GetCommittedSegments())
		assert.Equal(t, int32(1), resp.GetFailedSegments())
	})

	t.Run("schema_version_mismatch_rejected", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 501, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/501", 1),
		}})
		// Result computed against schema version 2, collection is now at version 5.
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "schemaVersion": 2,
          "segments": {
            "501": {"version": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status:         merr.Success(),
				DbName:         "default",
				CollectionName: "c",
				Schema:         &schemapb.CollectionSchema{Version: 5},
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		wal := mock_streaming.NewMockWALAccesser(t)
		wal.EXPECT().ControlChannel().Return("by-dev-rootcoord-dml_0").Maybe()
		streaming.SetWALForTest(wal)

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/result.json",
		})
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrCollectionSchemaMismatch)
		assert.False(t, resp.GetStatus().GetRetriable())
		assert.Equal(t, int32(1), resp.GetTotalSegments())
		assert.Equal(t, int32(0), resp.GetCommittedSegments())
		assert.Equal(t, int32(1), resp.GetFailedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 1)
		assert.False(t, resp.GetSegmentStatuses()[0].GetOk())
		assert.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "schema version")
	})

	// Schema-version fence: a matching version passes and reaches broadcast.
	t.Run("schema_version_match_accepted", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 502, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/502", 1),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "schemaVersion": 5,
          "segments": {
            "502": {"version": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status:         merr.Success(),
				DbName:         "default",
				CollectionName: "c",
				Schema:         &schemapb.CollectionSchema{Version: 5},
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		captured, unpatch := captureManifestCommits(t)
		defer unpatch()
		// Stub the delta replay check to an empty manifest view; the real
		// descriptor path is covered by the replay/conflict subtests.
		unpatchReadCGs := emptyManifestColumnGroups(t)
		defer unpatchReadCGs()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/result.json",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())
		assert.Equal(t, int32(0), resp.GetFailedSegments())
		require.Len(t, *captured, 1)
		assert.Equal(t, ManifestMutationNoop, (*captured)[0].Mutation.Type)
	})

	// Schema-version fence: the fast-fail pre-check passes, but the version
	// re-read before the batch commit no longer matches (a drop/alter-function
	// committed in the window between the two reads). The commit must be
	// aborted and every segment reported failed.
	t.Run("schema_version_changed_before_commit_rejected", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 504, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/504", 1),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "schemaVersion": 0,
          "segments": {
            "504": {"version": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		// First read (fast-fail) sees version 0; the second read (immediately
		// before the batch commit) sees version 1, as if an alter/drop-function
		// committed between the two.
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status:         merr.Success(),
				DbName:         "default",
				CollectionName: "c",
				Schema:         &schemapb.CollectionSchema{Version: 0},
			}, nil).Once()
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status:         merr.Success(),
				DbName:         "default",
				CollectionName: "c",
				Schema:         &schemapb.CollectionSchema{Version: 1},
			}, nil).Once()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/result.json",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetTotalSegments())
		assert.Equal(t, int32(0), resp.GetCommittedSegments())
		assert.Equal(t, int32(1), resp.GetFailedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 1)
		assert.False(t, resp.GetSegmentStatuses()[0].GetOk())
		assert.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "schema version")
	})

	// A legacy producer may omit the schema version entirely.
	t.Run("schema_version_omitted_exempt", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 503, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/503", 1),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "503": {"version": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status:         merr.Success(),
				DbName:         "default",
				CollectionName: "c",
				Schema:         &schemapb.CollectionSchema{Version: 9},
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		captured, unpatch := captureManifestCommits(t)
		defer unpatch()
		// Stub the delta replay check to an empty manifest view; the real
		// descriptor path is covered by the replay/conflict subtests.
		unpatchReadCGs := emptyManifestColumnGroups(t)
		defer unpatchReadCGs()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/result.json",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())
		assert.Equal(t, int32(0), resp.GetFailedSegments())
		require.Len(t, *captured, 1)
	})

	t.Run("success_false_rejected", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		jsonStr := `{"success": false, "collectionId": 1, "segments": {"1": {"version": 1}}}`
		server := newServerForCommit(t, m, nil, []byte(jsonStr))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("bad_json_rejected", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		server := newServerForCommit(t, m, nil, []byte("not json"))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	// All segments fail pre-validation -> no broadcast, top-level error.
	t.Run("all_segments_prevalidation_fail", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		// Seg 1 does NOT exist in meta, so pre-validation rejects it.
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "1": {"version": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		server := newServerForCommit(t, m, nil, []byte(jsonStr))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetTotalSegments())
		assert.Equal(t, int32(1), resp.GetFailedSegments())
		assert.Equal(t, int32(0), resp.GetCommittedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 1)
		assert.False(t, resp.GetSegmentStatuses()[0].GetOk())
		assert.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "not found")
	})

	// Mixed: one segment passes pre-validation (goes to the manifest commit),
	// one fails (wrong collection).
	t.Run("partial_failure_reported", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 101, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/101", 1),
		}})
		// 102 belongs to a different collection
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 102, CollectionID: 999, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/102", 1),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "101": {"version": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []},
            "102": {"version": 20, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status:         merr.Success(),
				DbName:         "default",
				CollectionName: "c",
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		captured, unpatch := captureManifestCommits(t)
		defer unpatch()
		// Stub the delta replay check to an empty manifest view; the real
		// descriptor path is covered by the replay/conflict subtests.
		unpatchReadCGs := emptyManifestColumnGroups(t)
		defer unpatchReadCGs()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bucket/result.json",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(2), resp.GetTotalSegments())
		assert.Equal(t, int32(1), resp.GetCommittedSegments())
		assert.Equal(t, int32(1), resp.GetFailedSegments())
		// Only the passing segment reaches the manifest commit.
		require.Len(t, *captured, 1)
		assert.Equal(t, int64(101), (*captured)[0].SegmentID)
	})

	// V2 happy path: the column-group upsert operator is applied directly via
	// UpdateSegmentsInfo and lands on the segment's FieldBinlogs.
	t.Run("v2_happy_path", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 201, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV2,
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "201": {
              "version": -1,
              "rowCount": 100,
              "outputPath": "s3a://bkt/seg/201",
              "manifestPaths": ["s3a://bkt/seg/201/100/7"],
              "storage_version": 2,
              "column_groups": [
                {"field_ids":[100], "binlog_files":["s3a://bkt/seg/201/100/7"], "row_count": 100}
              ]
            }
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bucket/result.json",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())

		// The upsert is committed to the segment's FieldBinlogs in-process.
		updated := m.GetSegment(ctx, 201)
		require.NotNil(t, updated)
		var fb *datapb.FieldBinlog
		for _, b := range updated.GetBinlogs() {
			if b.GetFieldID() == 100 {
				fb = b
				break
			}
		}
		require.NotNil(t, fb)
		require.Len(t, fb.GetBinlogs(), 1)
		assert.Equal(t, int64(100), fb.GetBinlogs()[0].GetEntriesNum())
		assert.Equal(t, []int64{100}, fb.GetChildFields())
	})

	// A large V2 result is dispatched in bounded UpdateSegmentsInfo batches
	// (each holding segMu for at most maxBackfillCommitBatch records) instead of
	// one unbounded call, so a big result cannot block flush/compaction meta
	// writes for the whole commit.
	t.Run("v2_batched_update_segments_info", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)

		var segIDs []string
		var b strings.Builder
		b.WriteString(`{"success": true, "collectionId": 100, "segments": {`)
		for i := 1; i <= maxBackfillCommitBatch+5; i++ {
			id := int64(10000 + i)
			segIDs = append(segIDs, strconv.FormatInt(id, 10))
			m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: id, CollectionID: 100, State: commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV2,
			}})
			if i > 1 {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, `"%d": {"version": -1, "rowCount": 100, "storage_version": 2, "column_groups": [{"field_ids":[100], "binlog_files":["s3a://bkt/seg/%d/100/7"], "row_count": 100}]}`, id, id)
		}
		b.WriteString(`}}`)
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(b.String()))

		var updateCalls int
		patch := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(
			func(_ *meta.Meta, _ context.Context, ops ...meta.UpdateOperator) error {
				updateCalls++
				return nil
			}).Build()
		defer patch.UnPatch()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bucket/result.json",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(len(segIDs)), resp.GetCommittedSegments())
		assert.Equal(t, int32(0), resp.GetFailedSegments())
		// maxBackfillCommitBatch+5 V2 segments split across batches of
		// maxBackfillCommitBatch = 2 UpdateSegmentsInfo calls.
		assert.Equal(t, 2, updateCalls)
	})

	// Partition-scoped backfill: result.PartitionID != 0 and segment belongs
	// to a different partition -> rejected.
	t.Run("wrong_partition_rejected", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 401, CollectionID: 100, PartitionID: 999,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/401", 1),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "partitionId": 42,
          "segments": {
            "401": {"version": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		server := newServerForCommit(t, m, nil, []byte(jsonStr))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetFailedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 1)
		assert.False(t, resp.GetSegmentStatuses()[0].GetOk())
		assert.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "does not belong to the result's partition")
	})

	// Multi-partition backfill: result.PartitionID == -1 is Spark's sentinel
	// for "result spans multiple partitions". It must NOT be treated as a real
	// partition ID; segments from different partitions are all accepted.
	t.Run("multi_partition_negative_partition_id_ok", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		for _, p := range []int64{101, 102} {
			id := 1000 + p
			m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: id, CollectionID: 100, PartitionID: p,
				State:          commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath("/seg/"+strconv.FormatInt(id, 10), 1),
			}})
		}
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "partitionId": -1,
          "segments": {
            "1101": {"version": 10, "rowCount": 5, "outputPath": "x", "manifestPaths": []},
            "1102": {"version": 20, "rowCount": 7, "outputPath": "x", "manifestPaths": []}
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		captured, unpatch := captureManifestCommits(t)
		defer unpatch()
		// Stub the delta replay check to an empty manifest view; the real
		// descriptor path is covered by the replay/conflict subtests.
		unpatchReadCGs := emptyManifestColumnGroups(t)
		defer unpatchReadCGs()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(2), resp.GetTotalSegments())
		assert.Equal(t, int32(2), resp.GetCommittedSegments())
		assert.Equal(t, int32(0), resp.GetFailedSegments())
		require.Len(t, *captured, 2)
	})

	// V3 entry pointing at a segment whose actual storage version is V2 must
	// be rejected: CommitSegmentManifests requires StorageV3 and the caller
	// would otherwise see a fake committed=true.
	t.Run("v3_rejected_on_non_v3_segment", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 301, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV2, // V2 segment, JSON misroutes it as V3
			ManifestPath:   packed.MarshalManifestPath("/seg/301", 1),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "301": {"version": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		server := newServerForCommit(t, m, nil, []byte(jsonStr))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetFailedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 1)
		assert.False(t, resp.GetSegmentStatuses()[0].GetOk())
		assert.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "storage version is not V3")
	})

	// V3 entry whose version is not strictly greater than the segment's
	// current manifest version must be rejected. This prevents a stale
	// Spark retry from silently rolling the manifest pointer backwards.
	t.Run("v3_rejected_on_stale_version", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 401, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			// current manifest version = 10
			ManifestPath: packed.MarshalManifestPath("/seg/401", 10),
		}})
		// JSON reports version=5, which is less than current 10.
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "401": {"version": 5, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		server := newServerForCommit(t, m, nil, []byte(jsonStr))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetFailedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 1)
		assert.False(t, resp.GetSegmentStatuses()[0].GetOk())
		assert.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "not greater than current")
	})

	// Same-version retry must also be rejected -- the manifest commit
	// framework short-circuits on equality so the entry would otherwise
	// commit as a no-op while we report committed=true.
	t.Run("v3_rejected_on_equal_version", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 402, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/402", 7),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "402": {"version": 7, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		server := newServerForCommit(t, m, nil, []byte(jsonStr))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		require.Len(t, resp.GetSegmentStatuses(), 1)
		assert.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "not greater than current")
	})

	t.Run("v3_replace_without_write_stats_invalidates_only_replaced_counts", func(t *testing.T) {
		ctx := t.Context()
		root := t.TempDir()
		paramtable.Get().Save(Params.CommonCfg.StorageType.Key, "local")
		paramtable.Get().Save(Params.LocalStorageCfg.Path.Key, root)
		defer paramtable.Get().Reset(Params.CommonCfg.StorageType.Key)
		defer paramtable.Get().Reset(Params.LocalStorageCfg.Path.Key)
		base := path.Join(root, "seg805")
		data := path.Join(base, "_data")
		seed := &packed.ManifestUpdates{}
		for _, col := range []string{"103", "104", "105"} {
			seed.ColumnGroups = append(seed.ColumnGroups, packed.ColumnGroupEntry{
				Columns: []string{col}, Format: "parquet",
				Files: []packed.ColumnGroupFileEntry{{Path: path.Join(data, col+".parquet"), EndIndex: 250000}},
			})
		}
		manifest, err := packed.CommitManifestUpdates(base, packed.ManifestEarliest, meta.CreateStorageConfig(), seed)
		require.NoError(t, err)
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		schema := &schemapb.CollectionSchema{Version: 7, Fields: []*schemapb.FieldSchema{
			{FieldID: 103, DataType: schemapb.DataType_FloatVector, Nullable: true},
			{FieldID: 104, DataType: schemapb.DataType_ArrayOfVector, ElementNullable: true},
			{FieldID: 105, DataType: schemapb.DataType_ArrayOfVector, ElementNullable: true},
		}}
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(100)).
			Return(&milvuspb.DescribeCollectionResponse{Status: merr.Success(), Schema: schema}, nil)
		require.NoError(t, m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 805, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3, NumOfRows: 250000, ManifestPath: manifest,
			Stats: &datapb.Statistics{
				NullCounts:         map[int64]int64{103: 250000, 104: 0, 105: 0},
				ValidElementCounts: map[int64]int64{104: 0, 105: 1234},
				InsertBinlogCount:  3, InsertBinlogSize: 6000000,
				LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
					{GroupId: 103, FieldIds: []int64{103}, MemorySize: 1000000},
					{GroupId: 104, FieldIds: []int64{104}, MemorySize: 2000000},
					{GroupId: 105, FieldIds: []int64{105}, MemorySize: 3000000},
				}},
			},
		}}))
		commit := func(result string) *datapb.SegmentInfo {
			t.Helper()
			server := newServerForCommit(t, m, mockBroker, []byte(result))
			resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{ResultPath: "result.json"})
			require.NoError(t, err)
			require.EqualValues(t, 1, resp.GetCommittedSegments(), "%v", resp.GetSegmentStatuses())
			seg := m.GetSegment(ctx, 805)
			persisted, err := m.Catalog.ListSegments(ctx, 100)
			require.NoError(t, err)
			require.Len(t, persisted, 1)
			require.Equal(t, seg.GetManifestPath(), persisted[0].GetManifestPath())
			require.Equal(t, seg.EnsureStats().GetNullCounts(), persisted[0].GetStats().GetNullCounts())
			require.Equal(t, seg.EnsureStats().GetValidElementCounts(), persisted[0].GetStats().GetValidElementCounts())
			return persisted[0]
		}

		// Field 105 already has the requested file. Its counts must survive this partial replay.
		before := m.GetSegment(ctx, 805)
		result := fmt.Sprintf(`{"success":true,"collectionId":100,"schemaVersion":7,"segments":{"805":{"rowCount":250000,"ops":[
			{"type":"replace","columns":["103"],"format":"parquet","files":[{"path":%q,"endIndex":250000}]},
			{"type":"replace","columns":["104"],"format":"parquet","files":[{"path":%q,"endIndex":250000}]},
			{"type":"replace","columns":["105"],"format":"parquet","files":[{"path":%q,"endIndex":250000}]}
		]}}}`, path.Join(data, "new103.parquet"), path.Join(data, "new104.parquet"), path.Join(data, "105.parquet"))
		updated := commit(result)
		require.NotEqual(t, manifest, updated.GetManifestPath())
		require.EqualValues(t, 250000, before.GetStats().GetNullCounts()[103])
		require.Equal(t, map[int64]int64{105: 0}, updated.Stats.NullCounts)
		require.Equal(t, map[int64]int64{105: 1234}, updated.Stats.ValidElementCounts)
		require.Equal(t, updated.GetManifestPath(), commit(result).GetManifestPath())

		// A measured replacement installs its explicit zero instead of invalidating it.
		_, version, err := packed.UnmarshalManifestPath(updated.GetManifestPath())
		require.NoError(t, err)
		measured := fmt.Sprintf(`{"success":true,"collectionId":100,"schemaVersion":7,"statsContractVersion":1,"segments":{"805":{"rowCount":250000,
			"ops":[{"type":"replace","columns":["103"],"format":"parquet","files":[{"path":%[1]q,"endIndex":250000}]}],
			"writeStats":{"baseVersion":%[2]d,"groups":[{"fieldIds":[103],"format":"parquet","files":[{"path":%[1]q,"endIndex":250000,"memorySize":32000000,"fields":{"103":{"nullCount":0}}}]}]}}}}`, path.Join(data, "measured.parquet"), version)
		require.Equal(t, map[int64]int64{103: 0, 105: 0}, commit(measured).GetStats().GetNullCounts())
	})

	t.Run("v3_measured_add_retires_fake_finished_nullable_index", func(t *testing.T) {
		ctx := context.Background()
		localRoot := t.TempDir()
		paramtable.Get().Save(Params.CommonCfg.StorageType.Key, "local")
		paramtable.Get().Save(Params.LocalStorageCfg.Path.Key, localRoot)
		defer paramtable.Get().Reset(Params.CommonCfg.StorageType.Key)
		defer paramtable.Get().Reset(Params.LocalStorageCfg.Path.Key)
		base := path.Join(localRoot, "seg803")
		manifest, err := packed.CommitManifestUpdates(base, packed.ManifestEarliest, meta.CreateStorageConfig(), &packed.ManifestUpdates{ColumnGroups: []packed.ColumnGroupEntry{{
			Columns: []string{"101"}, Format: "parquet", Files: []packed.ColumnGroupFileEntry{{Path: path.Join(base, "_data", "base.parquet"), EndIndex: 100000}},
		}}})
		require.NoError(t, err)
		// Simulate an L0 publication after the writer read revision 1.
		deltaPath := path.Join(base, "_delta", "del")
		manifest, err = packed.AddDeltaLogsToManifest(manifest, meta.CreateStorageConfig(), []packed.DeltaLogEntry{{Path: deltaPath, NumEntries: 1}})
		require.NoError(t, err)
		notifications := make(chan int64, 4)
		patch := mockey.Mock(meta.GetBuildIndexChSingleton).Return(notifications).Build()
		defer patch.UnPatch()
		m, dm, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(100)).Return(&milvuspb.DescribeCollectionResponse{Status: merr.Success(), Schema: &schemapb.CollectionSchema{Version: 0, Fields: []*schemapb.FieldSchema{{FieldID: 105, Name: "v", DataType: schemapb.DataType_FloatVector, Nullable: true}}}}, nil)
		require.NoError(t, m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 803, CollectionID: 100, State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3,
			NumOfRows: 100000, ManifestPath: manifest, Stats: &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 4000000, LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 7, FieldIds: []int64{101}, MemorySize: 4000000}}}},
		}}))
		require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: 100, FieldID: 105, IndexID: 10, IndexName: "vec"}))
		require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{CollectionID: 100, SegmentID: 803, IndexID: 10, BuildID: 500, IndexState: commonpb.IndexState_Finished}))
		dataFile := path.Join(base, "_data", "vec.parquet")
		result := fmt.Sprintf(`{"success":true,"collectionId":100,"schemaVersion":0,"statsContractVersion":1,"segments":{"803":{"rowCount":100000,
            "ops":[{"type":"add","columns":["105"],"format":"parquet","files":[{"path":%[1]q,"endIndex":100000}]}],
            "writeStats":{"baseVersion":1,"groups":[{"fieldIds":[105],"format":"parquet","files":[{"path":%[1]q,"endIndex":100000,"memorySize":51200000,"fields":{"105":{"nullCount":0}}}]}]}}}}`, dataFile)
		server := newServerForCommit(t, m, mockBroker, []byte(result))
		req := &datapb.CommitBackfillResultRequest{ResultPath: "result.json"}
		var published string
		for attempt := 0; attempt < 2; attempt++ {
			resp, err := server.CommitBackfillResult(ctx, req)
			require.NoError(t, err)
			require.EqualValues(t, 1, resp.GetCommittedSegments(), "%v", resp.GetSegmentStatuses())
			seg := m.GetSegment(ctx, 803)
			require.Equal(t, map[int64]int64{105: 0}, seg.GetStats().GetNullCounts())
			require.EqualValues(t, 55200000, seg.GetStats().GetInsertBinlogSize())
			require.EqualValues(t, 2, seg.GetStats().GetInsertBinlogCount())
			if attempt == 0 {
				require.Empty(t, dm.IndexMeta.GetSegmentIndexes(100, 803))
				require.Len(t, notifications, 1)
				require.EqualValues(t, 803, <-notifications)
				published = seg.GetManifestPath()
				deltas, err := packed.GetDeltaLogPathsFromManifest(published, meta.CreateStorageConfig())
				require.NoError(t, err)
				require.Contains(t, deltas, deltaPath)
				require.NotEqual(t, manifest, published)
				require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{CollectionID: 100, SegmentID: 803, IndexID: 10, BuildID: 501, IndexState: commonpb.IndexState_InProgress}))
			} else {
				require.Empty(t, notifications)
				require.Equal(t, published, seg.GetManifestPath())
				require.Len(t, dm.IndexMeta.GetSegmentIndexes(100, 803), 1)
			}
		}
		persisted, err := m.Catalog.ListSegments(ctx, 100)
		require.NoError(t, err)
		require.Len(t, persisted, 1)
		require.Equal(t, published, persisted[0].GetManifestPath())
		require.Equal(t, map[int64]int64{105: 0}, persisted[0].GetStats().GetNullCounts())
		require.EqualValues(t, 55200000, persisted[0].GetStats().GetInsertBinlogSize())
		require.Len(t, persisted[0].GetStats().GetLoadResource().GetColumnGroups(), 2)

		conflicting := strings.Replace(result, `"nullCount":0`, `"nullCount":1`, 1)
		server = newServerForCommit(t, m, mockBroker, []byte(conflicting))
		resp, err := server.CommitBackfillResult(ctx, req)
		require.NoError(t, err)
		require.EqualValues(t, 1, resp.GetFailedSegments())
		require.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "replayed backfill statistics")
		require.Equal(t, published, m.GetSegment(ctx, 803).GetManifestPath())
		require.Equal(t, map[int64]int64{105: 0}, m.GetSegment(ctx, 803).GetStats().GetNullCounts())
		// A replace based on revision 1 cannot overwrite a concurrently added target.
		stale := strings.NewReplacer(`"type":"add"`, `"type":"replace"`, "vec.parquet", "stale.parquet").Replace(result)
		server = newServerForCommit(t, m, mockBroker, []byte(stale))
		resp, err = server.CommitBackfillResult(ctx, req)
		require.NoError(t, err)
		require.EqualValues(t, 1, resp.GetFailedSegments())
		require.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "stale segment manifest")
		require.Equal(t, published, m.GetSegment(ctx, 803).GetManifestPath())
		require.Empty(t, notifications)
	})

	// V3 entry pointing at a V3 segment that has never had a manifest written
	// (ManifestPath == "") must be rejected at pre-validation.
	t.Run("v3_rejected_on_empty_manifest_path", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 302, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			// ManifestPath intentionally empty.
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "302": {"version": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		server := newServerForCommit(t, m, nil, []byte(jsonStr))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetFailedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 1)
		assert.False(t, resp.GetSegmentStatuses()[0].GetOk())
		assert.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "no existing manifest path")
	})

	// A result JSON that exceeds the hard-cap must be rejected before Read
	// so an oversized or malicious file cannot OOM DataCoord.
	t.Run("oversized_result_rejected", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)

		cm := mock_storage.NewMockChunkManager(t)
		cm.EXPECT().Size(mock.Anything, mock.Anything).Return(maxBackfillResultBytes+1, nil)
		// Read must not be called -- assert by omitting the expectation.
		m.ChunkManager = cm

		s := &Server{meta: m}
		s.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := s.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Contains(t, resp.GetStatus().GetReason(), "exceeds limit")
	})

	// Legacy V3 entry whose sourceVersion no longer matches the segment's
	// current manifest version must be rejected: stats/index committed past the
	// base the pre-baked version was built from, so adopting it would silently
	// drop those changes.
	t.Run("v3_legacy_rejected_on_source_version_mismatch", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 403, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			// current manifest version = 10
			ManifestPath: packed.MarshalManifestPath("/seg/403", 10),
		}})
		// Result was built against source version 6, current is 10.
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "403": {"version": 12, "sourceVersion": 6, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		server := newServerForCommit(t, m, nil, []byte(jsonStr))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetFailedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 1)
		assert.False(t, resp.GetSegmentStatuses()[0].GetOk())
		assert.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "source manifest version")
	})

	// V3 delta happy path: ops (add) generate a ManifestMutationCommitUpdates
	// commit carrying the column-group descriptor, with no source-version pin.
	t.Run("v3_delta_add_happy_path", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 601, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/601", 3),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "601": {
              "rowCount": 5,
              "outputPath": "x",
              "ops": [
                {"type": "add", "columns": ["100"], "format": "parquet", "rowCount": 5,
                 "files": [{"path": "/seg/601/_data/100_abc.parquet", "startIndex": 0, "endIndex": 5}]}
              ]
            }
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		captured, unpatch := captureManifestCommits(t)
		defer unpatch()
		// Stub the delta replay check to an empty manifest view; the real
		// descriptor path is covered by the replay/conflict subtests.
		unpatchReadCGs := emptyManifestColumnGroups(t)
		defer unpatchReadCGs()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())
		require.Len(t, *captured, 1)
		commit := (*captured)[0]
		assert.Equal(t, ManifestMutationCommitUpdates, commit.Mutation.Type)
		assert.Equal(t, "", commit.ExpectedManifest)
		require.NotNil(t, commit.Mutation.Updates)
		assert.Len(t, commit.Mutation.Updates.ColumnGroups, 1)
		cg := commit.Mutation.Updates.ColumnGroups[0]
		assert.Equal(t, []string{"100"}, cg.Columns)
		require.Len(t, cg.Files, 1)
		assert.Equal(t, "/seg/601/_data/100_abc.parquet", cg.Files[0].Path)
		assert.Equal(t, int64(5), cg.Files[0].EndIndex)
	})

	// V3 delta replace: the target column is dropped and re-added in the same
	// transaction (DropColumns + ColumnGroups), no source-version pin. The
	// replace routes through the single-commit path because it drops columns
	// (retracting any index on them atomically with the pointer); the batch
	// path cannot mutate SegmentIndex records.
	t.Run("v3_delta_replace_happy_path", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 602, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/602", 3),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "602": {
              "rowCount": 5,
              "outputPath": "x",
              "ops": [
                {"type": "replace", "columns": ["100"], "format": "parquet", "rowCount": 5,
                 "files": [{"path": "/seg/602/_data/100_xyz.parquet", "startIndex": 0, "endIndex": 5}]}
              ]
            }
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		captured, unpatch := captureSingleManifestCommit(t)
		defer unpatch()
		// Stub the delta replay check to an empty manifest view; the real
		// descriptor path is covered by the replay/conflict subtests.
		unpatchReadCGs := emptyManifestColumnGroups(t)
		defer unpatchReadCGs()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())
		require.Len(t, *captured, 1)
		commit := (*captured)[0]
		assert.Equal(t, ManifestMutationCommitUpdates, commit.Mutation.Type)
		assert.Equal(t, "", commit.ExpectedManifest)
		require.NotNil(t, commit.Mutation.Updates)
		assert.Equal(t, []string{"100"}, commit.Mutation.Updates.DropColumns)
		require.Len(t, commit.Mutation.Updates.ColumnGroups, 1)
		assert.Equal(t, []string{"100"}, commit.Mutation.Updates.ColumnGroups[0].Columns)
	})

	// Re-submitting an already-committed delta replace is idempotent: the
	// replace is detected as already applied (the column exists in the manifest
	// with exactly the op's files) and reported committed without issuing
	// another manifest commit, so a retry after a lost response neither
	// republishes a new revision nor re-retracts rebuilt SegmentIndex records.
	t.Run("v3_delta_replace_replay_idempotent", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 603, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/603", 3),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "603": {
              "rowCount": 5,
              "outputPath": "x",
              "ops": [
                {"type": "replace", "columns": ["100"], "format": "parquet", "rowCount": 5,
                 "files": [{"path": "/seg/603/_data/100_xyz.parquet", "startIndex": 0, "endIndex": 5}]}
              ]
            }
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		captured, unpatch := captureSingleManifestCommit(t)
		defer unpatch()
		// The manifest already holds the replace's exact group: replay detected
		// as already applied, so no new single-segment commit is issued.
		unpatchReadCGs := mockey.Mock(packed.ReadManifestColumnGroups).To(
			func(_ string, _ *indexpb.StorageConfig) ([]packed.ColumnGroupEntry, error) {
				return []packed.ColumnGroupEntry{{
					Columns: []string{"100"},
					Format:  "parquet",
					Files:   []packed.ColumnGroupFileEntry{{Path: "/seg/603/_data/100_xyz.parquet", StartIndex: 0, EndIndex: 5}},
				}}, nil
			}).Build()
		defer unpatchReadCGs.UnPatch()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())
		assert.Equal(t, int32(0), resp.GetFailedSegments())
		require.Empty(t, *captured, "an already-applied replace must not issue another manifest commit")
	})

	// A replace of a column with a live Finished SegmentIndex record retracts
	// the record atomically with the manifest pointer (whose DropColumns strips
	// the column's index entries): after the commit, GetIndexInfos no longer
	// serves the stale index and the inspector rebuilds against the new data.
	t.Run("v3_delta_replace_indexed_field_removes_index", func(t *testing.T) {
		ctx := context.Background()
		localRoot := t.TempDir()
		paramtable.Get().Save(Params.CommonCfg.StorageType.Key, "local")
		paramtable.Get().Save(Params.LocalStorageCfg.Path.Key, localRoot)
		defer paramtable.Get().Reset(Params.CommonCfg.StorageType.Key)
		defer paramtable.Get().Reset(Params.LocalStorageCfg.Path.Key)

		cfg := meta.CreateStorageConfig()
		basePath := path.Join(localRoot, "backfill_replace_indexed", "seg810")
		oldPath := path.Join(basePath, "_data", "100_old.parquet")
		// Seed a manifest holding an old group for field 100 plus an index
		// entry on that column.
		seedManifest, err := packed.CommitManifestUpdates(basePath, packed.ManifestEarliest, cfg, &packed.ManifestUpdates{
			ColumnGroups: []packed.ColumnGroupEntry{{
				Columns: []string{"100"},
				Format:  "parquet",
				Files:   []packed.ColumnGroupFileEntry{{Path: oldPath, StartIndex: 0, EndIndex: 5}},
			}},
		})
		require.NoError(t, err)
		_, _, err = packed.UnmarshalManifestPath(seedManifest)
		require.NoError(t, err)

		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 810, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 1),
		}})
		require.NoError(t, index.IndexMetaFromTestMeta(m).CreateIndex(ctx, &model.Index{
			CollectionID: 100, FieldID: 100, IndexID: 10, IndexName: "idx_100",
		}))
		require.NoError(t, index.IndexMetaFromTestMeta(m).AddSegmentIndex(ctx, &model.SegmentIndex{
			CollectionID: 100, SegmentID: 810, IndexID: 10, BuildID: 500,
			IndexState: commonpb.IndexState_Finished, IndexVersion: 1,
		}))

		newPath := path.Join(basePath, "_data", "100_new.parquet")
		jsonStr := fmt.Sprintf(`{
          "success": true,
          "collectionId": 100,
          "segments": {
            "810": {
              "rowCount": 5,
              "outputPath": "x",
              "ops": [
                {"type": "replace", "columns": ["100"], "format": "parquet", "rowCount": 5,
                 "files": [{"path": "%s", "startIndex": 0, "endIndex": 5}]}
              ]
            }
          }
        }`, newPath)
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())

		// The SegmentIndex record is retracted in the same transaction, so the
		// stale Finished record no longer serves the old artifact and the
		// inspector will rebuild against the new column data.
		require.Empty(t, index.IndexMetaFromTestMeta(m).GetSegmentIndexes(100, 810))
		// A worker can finish after replacement removed its build.
		require.NoError(t, server.indexMeta.FinishTask(&workerpb.IndexTaskInfo{BuildID: 500, State: commonpb.IndexState_Finished}))

		// The catalog removal is durable and the manifest carries the new files.
		manifestPath := m.GetSegment(ctx, 810).GetManifestPath()
		records, err := m.Catalog.ListSegmentIndexes(ctx, 100)
		require.NoError(t, err)
		require.Empty(t, records)
		groups, err := packed.ReadManifestColumnGroups(manifestPath, cfg)
		require.NoError(t, err)
		require.Len(t, groups, 1)
		require.Equal(t, []string{"100"}, groups[0].Columns)
		require.Len(t, groups[0].Files, 1)
		require.Equal(t, newPath, groups[0].Files[0].Path)
	})

	// Re-submitting an already-committed delta add must return success instead
	// of failing on milvus-storage's existing-column rejection. Uses the real
	// manifest commit framework against a local manifest.
	t.Run("v3_delta_add_replay_idempotent", func(t *testing.T) {
		ctx := context.Background()
		localRoot := t.TempDir()
		paramtable.Get().Save(Params.CommonCfg.StorageType.Key, "local")
		paramtable.Get().Save(Params.LocalStorageCfg.Path.Key, localRoot)
		defer paramtable.Get().Reset(Params.CommonCfg.StorageType.Key)
		defer paramtable.Get().Reset(Params.LocalStorageCfg.Path.Key)

		cfg := meta.CreateStorageConfig()
		basePath := path.Join(localRoot, "backfill_replay", "seg810")
		// Seed a manifest with a 5-row group for field 101. Column-group file
		// paths are absolute object keys under the segment base (the form the
		// loon writer emits); ToRelative strips `<base>/_data/` at write and
		// ToAbsolute re-adds it at read.
		seedManifest, err := packed.CommitManifestUpdates(basePath, packed.ManifestEarliest, cfg, &packed.ManifestUpdates{
			ColumnGroups: []packed.ColumnGroupEntry{{
				Columns: []string{"101"},
				Format:  "parquet",
				Files:   []packed.ColumnGroupFileEntry{{Path: path.Join(basePath, "_data", "101.parquet"), StartIndex: 0, EndIndex: 5}},
			}},
		})
		require.NoError(t, err)
		_, seedVersion, err := packed.UnmarshalManifestPath(seedManifest)
		require.NoError(t, err)
		require.Equal(t, int64(1), seedVersion)

		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 810, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 1),
		}})

		addPath := path.Join(basePath, "_data", "100_a.parquet")
		jsonStr := fmt.Sprintf(`{
          "success": true,
          "collectionId": 100,
          "segments": {
            "810": {
              "rowCount": 5,
              "outputPath": "x",
              "ops": [
                {"type": "add", "columns": ["100"], "format": "parquet", "rowCount": 5,
                 "files": [{"path": "%s", "startIndex": 0, "endIndex": 5}]}
              ]
            }
          }
        }`, addPath)
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		// First submission commits the real manifest revision.
		first, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(first.GetStatus()))
		assert.Equal(t, int32(1), first.GetCommittedSegments())
		updated := m.GetSegment(ctx, 810)
		require.NotNil(t, updated)
		assert.Equal(t, packed.MarshalManifestPath(basePath, 2), updated.GetManifestPath())

		// Replay after a lost response: detected as already applied, reported
		// committed, no new manifest revision.
		second, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(second.GetStatus()))
		assert.Equal(t, int32(1), second.GetCommittedSegments())
		assert.Equal(t, int32(0), second.GetFailedSegments())
		assert.Equal(t, packed.MarshalManifestPath(basePath, 2), m.GetSegment(ctx, 810).GetManifestPath())
	})

	// An add whose target column already exists in the manifest with different
	// file descriptors is a conflict and must be rejected, not silently
	// overwritten.
	t.Run("v3_delta_add_conflict_rejected", func(t *testing.T) {
		ctx := context.Background()
		localRoot := t.TempDir()
		paramtable.Get().Save(Params.CommonCfg.StorageType.Key, "local")
		paramtable.Get().Save(Params.LocalStorageCfg.Path.Key, localRoot)
		defer paramtable.Get().Reset(Params.CommonCfg.StorageType.Key)
		defer paramtable.Get().Reset(Params.LocalStorageCfg.Path.Key)

		cfg := meta.CreateStorageConfig()
		basePath := path.Join(localRoot, "backfill_conflict", "seg811")
		oldPath := path.Join(basePath, "_data", "100_old.parquet")
		seedManifest, err := packed.CommitManifestUpdates(basePath, packed.ManifestEarliest, cfg, &packed.ManifestUpdates{
			ColumnGroups: []packed.ColumnGroupEntry{{
				Columns: []string{"100"},
				Format:  "parquet",
				Files:   []packed.ColumnGroupFileEntry{{Path: oldPath, StartIndex: 0, EndIndex: 5}},
			}},
		})
		require.NoError(t, err)
		_, _, err = packed.UnmarshalManifestPath(seedManifest)
		require.NoError(t, err)

		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 811, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 1),
		}})
		newPath := path.Join(basePath, "_data", "100_new.parquet")
		jsonStr := fmt.Sprintf(`{
          "success": true,
          "collectionId": 100,
          "segments": {
            "811": {
              "rowCount": 5,
              "outputPath": "x",
              "ops": [
                {"type": "add", "columns": ["100"], "format": "parquet", "rowCount": 5,
                 "files": [{"path": "%s", "startIndex": 0, "endIndex": 5}]}
              ]
            }
          }
        }`, newPath)
		server := newServerForCommit(t, m, nil, []byte(jsonStr))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetFailedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 1)
		assert.False(t, resp.GetSegmentStatuses()[0].GetOk())
		assert.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "already exists with different files")
	})

	// A single result mixing delta and legacy entries produces both commit
	// kinds in one batch, dispatched together.
	t.Run("v3_mixed_delta_and_legacy_batch", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 901, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/901", 3),
		}})
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 902, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/902", 10),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "901": {
              "rowCount": 5,
              "outputPath": "x",
              "ops": [
                {"type": "add", "columns": ["100"], "format": "parquet", "rowCount": 5,
                 "files": [{"path": "/seg/901/_data/100_a.parquet", "startIndex": 0, "endIndex": 5}]}
              ]
            },
            "902": {"version": 12, "sourceVersion": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		captured, unpatch := captureManifestCommits(t)
		defer unpatch()
		// Stub the delta replay check to an empty manifest view; the real
		// descriptor path is covered by the replay/conflict subtests.
		unpatchReadCGs := emptyManifestColumnGroups(t)
		defer unpatchReadCGs()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(2), resp.GetCommittedSegments())
		require.Len(t, *captured, 2)
		var delta, legacy *SegmentManifestCommit
		for i := range *captured {
			switch (*captured)[i].Mutation.Type {
			case ManifestMutationCommitUpdates:
				delta = &(*captured)[i]
			case ManifestMutationNoop:
				legacy = &(*captured)[i]
			}
		}
		require.NotNil(t, delta, "expected a delta CommitUpdates unit")
		require.NotNil(t, legacy, "expected a legacy Noop unit")
		require.NotNil(t, delta.Mutation.Updates)
		assert.Len(t, delta.Mutation.Updates.ColumnGroups, 1)
		assert.Equal(t, int64(902), legacy.SegmentID)
		assert.Equal(t, packed.MarshalManifestPath("/seg/902", 10), legacy.ExpectedManifest)
		assert.Equal(t, packed.MarshalManifestPath("/seg/902", 12), legacy.Mutation.ManifestPath)
	})

	// A stats/index commit landing between the handler's pre-check and the
	// manifest lock acquisition must be caught by the framework's in-lock CAS
	// (the enforcement itself is covered by segment_manifest_commit_test.go).
	// This test verifies the backfill handler maps that typed stale error to a
	// per-segment failure instead of reporting a fake committed=true.
	t.Run("v3_legacy_stale_cas_surfaces_failed", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 701, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/701", 10),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "701": {"version": 12, "sourceVersion": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		// The framework's own stale error, as produced when the pointer moved
		// past the pinned source version between pre-check and lock.
		patch := mockey.Mock((*Server).commitSegmentManifests).To(
			func(_ *Server, _ context.Context, _ []SegmentManifestCommit) error {
				return staleSegmentManifestError(701,
					packed.MarshalManifestPath("/seg/701", 10),
					packed.MarshalManifestPath("/seg/701", 11))
			}).Build()
		defer patch.UnPatch()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetFailedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 1)
		assert.False(t, resp.GetSegmentStatuses()[0].GetOk())
		assert.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "stale segment manifest")
	})

	// Re-submitting the same legacy result after a successful commit must be
	// rejected: the pointer already advanced past the source version, so the
	// legacy CAS treats the replay as stale rather than rolling back.
	t.Run("v3_legacy_idempotent_replay", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 702, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/seg/702", 10),
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "702": {"version": 12, "sourceVersion": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		first, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(first.GetStatus()))
		assert.Equal(t, int32(1), first.GetCommittedSegments())
		updated := m.GetSegment(ctx, 702)
		require.NotNil(t, updated)
		assert.Equal(t, packed.MarshalManifestPath("/seg/702", 12), updated.GetManifestPath())

		second, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.Equal(t, int32(1), second.GetFailedSegments())
		require.Len(t, second.GetSegmentStatuses(), 1)
		assert.False(t, second.GetSegmentStatuses()[0].GetOk())
		assert.Contains(t, second.GetSegmentStatuses()[0].GetReason(), "source manifest version")
	})

	// Global-cluster convention: the primary and the standby each commit the
	// same result against their own independent metadata; both succeed and
	// neither depends on the other's state.
	t.Run("v3_global_cluster_primary_standby_independent", func(t *testing.T) {
		ctx := context.Background()
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "801": {"version": 12, "sourceVersion": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		newStandalone := func(t *testing.T) *Server {
			mm, _, err := index.NewMemoryMetaWithIndex(t)
			require.NoError(t, err)
			mm.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: 801, CollectionID: 100, State: commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath("/seg/801", 10),
			}})
			b := broker.NewMockBroker(t)
			b.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
				Return(&milvuspb.DescribeCollectionResponse{
					Status: merr.Success(), DbName: "default", CollectionName: "c",
				}, nil).Maybe()
			return newServerForCommit(t, mm, b, []byte(jsonStr))
		}

		primary := newStandalone(t)
		primaryResp, err := primary.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(primaryResp.GetStatus()))
		assert.Equal(t, int32(1), primaryResp.GetCommittedSegments())

		standby := newStandalone(t)
		standbyResp, err := standby.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(standbyResp.GetStatus()))
		assert.Equal(t, int32(1), standbyResp.GetCommittedSegments())

		assert.Equal(t, packed.MarshalManifestPath("/seg/801", 12),
			primary.meta.GetSegment(ctx, 801).GetManifestPath())
		assert.Equal(t, packed.MarshalManifestPath("/seg/801", 12),
			standby.meta.GetSegment(ctx, 801).GetManifestPath())
	})

	// More commits than maxBackfillCommitBatch must be split across several
	// meta.CommitSegmentManifests calls so one failing commit cannot drag an
	// arbitrarily large batch.
	t.Run("commits_split_across_manifest_batches", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)

		segIDs := make([]int64, 0, maxBackfillCommitBatch+5)
		for i := int64(1); i <= int64(maxBackfillCommitBatch+5); i++ {
			segIDs = append(segIDs, 10000+i)
			m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: 10000 + i, CollectionID: 100, State: commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath("/seg/"+strconv.FormatInt(10000+i, 10), 1),
			}})
		}
		// Build a JSON result referencing every segment.
		var b strings.Builder
		b.WriteString(`{"success": true, "collectionId": 100, "segments": {`)
		for i, id := range segIDs {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(`"` + strconv.FormatInt(id, 10) + `": {"version": 10, "rowCount": 1, "outputPath": "x", "manifestPaths": []}`)
		}
		b.WriteString(`}}`)

		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
			}, nil).Maybe()

		server := newServerForCommit(t, m, mockBroker, []byte(b.String()))

		var commitCalls int
		var committed []SegmentManifestCommit
		patch := mockey.Mock((*Server).commitSegmentManifests).To(
			func(_ *Server, _ context.Context, cs []SegmentManifestCommit) error {
				commitCalls++
				committed = append(committed, cs...)
				return nil
			}).Build()
		defer patch.UnPatch()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bucket/result.json",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(len(segIDs)), resp.GetCommittedSegments())
		assert.Equal(t, int32(0), resp.GetFailedSegments())
		// maxBackfillCommitBatch+5 commits split across batches of
		// maxBackfillCommitBatch = 2 calls.
		batchSize := min(maxBackfillCommitBatch, paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt())
		assert.Equal(t, (len(segIDs)+batchSize-1)/batchSize, commitCalls)
		assert.Len(t, committed, len(segIDs))
	})

	// A canceled/timed-out request must not keep reading every remaining
	// manifest. errgroup.SetLimit never skips a slot (g.Go blocks instead),
	// so every closure runs; the ones that have not started yet when the
	// request is torn down record the cancellation as a per-segment failure
	// instead of classifying, and the per-segment contract still accounts for
	// every segment.
	t.Run("classification_canceled_accounts_all_segments", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)

		// Twice the classification concurrency, so more than a full worker
		// generation of closures can only run after the short-circuit check;
		// with the request already canceled, none of them reads a manifest.
		const n = backfillClassifyConcurrency * 2
		var b strings.Builder
		b.WriteString(`{"success": true, "collectionId": 100, "segments": {`)
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			id := 1100 + i
			fmt.Fprintf(&b, `"%d": {"rowCount": 5, "outputPath": "x", "ops": [{"type": "add", "columns": ["100"], "format": "parquet", "rowCount": 5, "files": [{"path": "/seg/%d/_data/100.parquet", "startIndex": 0, "endIndex": 5}]}]}`, id, id)
		}
		b.WriteString(`}}`)

		server := newServerForCommit(t, m, nil, []byte(b.String()))

		var cgReads atomic.Int32
		patch := mockey.Mock(packed.ReadManifestColumnGroups).To(
			func(_ string, _ *indexpb.StorageConfig) ([]packed.ColumnGroupEntry, error) {
				cgReads.Add(1)
				return nil, nil
			}).Build()
		defer patch.UnPatch()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bucket/result.json",
		})
		assert.NoError(t, err)
		assert.False(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(n), resp.GetTotalSegments())
		assert.Equal(t, int32(n), resp.GetFailedSegments())
		assert.Equal(t, int32(0), resp.GetCommittedSegments())
		// No manifest read may happen after the request is torn down.
		assert.Equal(t, int32(0), cgReads.Load())
		require.Len(t, resp.GetSegmentStatuses(), n)
		for _, st := range resp.GetSegmentStatuses() {
			assert.False(t, st.GetOk())
			assert.Equal(t, "v3", st.GetKind())
			assert.Contains(t, st.GetReason(), "classification canceled")
		}
	})

	// A build created after classification (the removal snapshot) but before the
	// commit must still be retracted: the replace is routed to the single-segment
	// commit by the field's index definition, and the removal set is re-enumerated
	// at publication, so the late Finished record does not survive with
	// an index built from the old column data.
	t.Run("v3_delta_replace_race_index_build", func(t *testing.T) {
		ctx := context.Background()
		localRoot := t.TempDir()
		paramtable.Get().Save(Params.CommonCfg.StorageType.Key, "local")
		paramtable.Get().Save(Params.LocalStorageCfg.Path.Key, localRoot)
		defer paramtable.Get().Reset(Params.CommonCfg.StorageType.Key)
		defer paramtable.Get().Reset(Params.LocalStorageCfg.Path.Key)

		cfg := meta.CreateStorageConfig()
		basePath := path.Join(localRoot, "backfill_replace_race", "seg812")
		oldPath := path.Join(basePath, "_data", "100_old.parquet")
		_, err := packed.CommitManifestUpdates(basePath, packed.ManifestEarliest, cfg, &packed.ManifestUpdates{
			ColumnGroups: []packed.ColumnGroupEntry{{
				Columns: []string{"100"},
				Format:  "parquet",
				Files:   []packed.ColumnGroupFileEntry{{Path: oldPath, StartIndex: 0, EndIndex: 5}},
			}},
		})
		require.NoError(t, err)

		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 812, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 1),
		}})
		// The field has an index definition but NO build record at classification:
		// a build created afterwards must still be retracted by the commit.
		require.NoError(t, index.IndexMetaFromTestMeta(m).CreateIndex(ctx, &model.Index{
			CollectionID: 100, FieldID: 100, IndexID: 10, IndexName: "idx_100",
		}))

		newPath := path.Join(basePath, "_data", "100_new.parquet")
		jsonStr := fmt.Sprintf(`{
          "success": true,
          "collectionId": 100,
          "segments": {
            "812": {
              "rowCount": 5,
              "outputPath": "x",
              "ops": [
                {"type": "replace", "columns": ["100"], "format": "parquet", "rowCount": 5,
                 "files": [{"path": "%s", "startIndex": 0, "endIndex": 5}]}
              ]
            }
          }
        }`, newPath)

		// The broker describe runs before classification, which reads no index
		// state: interleave the late build (create + finish build 500 against
		// the still-current old column) there, so the commit's under-lock
		// re-enumeration must retract a record that classification could never
		// have snapshotted.
		created := false
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, _ int64) (*milvuspb.DescribeCollectionResponse, error) {
				if !created {
					created = true
					require.NoError(t, index.IndexMetaFromTestMeta(m).AddSegmentIndex(ctx, &model.SegmentIndex{
						CollectionID: 100, SegmentID: 812, IndexID: 10, BuildID: 500,
						IndexState: commonpb.IndexState_Finished, IndexVersion: 1,
					}))
				}
				return &milvuspb.DescribeCollectionResponse{
					Status: merr.Success(), DbName: "default", CollectionName: "c",
				}, nil
			}).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())

		// The late Finished record is retracted atomically with the new pointer:
		// readers never serve an index built from the old column data, and the
		// inspector rebuilds against the new data.
		require.Empty(t, index.IndexMetaFromTestMeta(m).GetSegmentIndexes(100, 812))
	})

	// A backfill replace whose field has NO index definition at classification
	// must still retract a Finished build created during the commit window:
	// the replace routes through the single-segment commit because it drops
	// columns, and the removal set is resolved from the CURRENT index
	// definitions at publication, so a CreateIndex issued after
	// classification (which does not bump the schema version) is still caught.
	t.Run("v3_delta_replace_index_created_in_window", func(t *testing.T) {
		ctx := context.Background()
		localRoot := t.TempDir()
		paramtable.Get().Save(Params.CommonCfg.StorageType.Key, "local")
		paramtable.Get().Save(Params.LocalStorageCfg.Path.Key, localRoot)
		defer paramtable.Get().Reset(Params.CommonCfg.StorageType.Key)
		defer paramtable.Get().Reset(Params.LocalStorageCfg.Path.Key)

		cfg := meta.CreateStorageConfig()
		basePath := path.Join(localRoot, "backfill_replace_idx_window", "seg814")
		oldPath := path.Join(basePath, "_data", "100_old.parquet")
		_, err := packed.CommitManifestUpdates(basePath, packed.ManifestEarliest, cfg, &packed.ManifestUpdates{
			ColumnGroups: []packed.ColumnGroupEntry{{
				Columns: []string{"100"},
				Format:  "parquet",
				Files:   []packed.ColumnGroupFileEntry{{Path: oldPath, StartIndex: 0, EndIndex: 5}},
			}},
		})
		require.NoError(t, err)

		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 814, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 1),
		}})
		// NOTE: no index definition and no build record at classification.

		newPath := path.Join(basePath, "_data", "100_new.parquet")
		jsonStr := fmt.Sprintf(`{
          "success": true,
          "collectionId": 100,
          "segments": {
            "814": {
              "rowCount": 5,
              "outputPath": "x",
              "ops": [
                {"type": "replace", "columns": ["100"], "format": "parquet", "rowCount": 5,
                 "files": [{"path": "%s", "startIndex": 0, "endIndex": 5}]}
              ]
            }
          }
        }`, newPath)

		// The broker describe runs before classification, which reads no index
		// state: create the index definition AND finish a build against the
		// still-current old column there, so the commit resolves the removal
		// set at publication against a definition that did not exist
		// when the result was classified.
		created := false
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, _ int64) (*milvuspb.DescribeCollectionResponse, error) {
				if !created {
					created = true
					require.NoError(t, index.IndexMetaFromTestMeta(m).CreateIndex(ctx, &model.Index{
						CollectionID: 100, FieldID: 100, IndexID: 10, IndexName: "idx_100",
					}))
					require.NoError(t, index.IndexMetaFromTestMeta(m).AddSegmentIndex(ctx, &model.SegmentIndex{
						CollectionID: 100, SegmentID: 814, IndexID: 10, BuildID: 500,
						IndexState: commonpb.IndexState_Finished, IndexVersion: 1,
					}))
				}
				return &milvuspb.DescribeCollectionResponse{
					Status: merr.Success(), DbName: "default", CollectionName: "c",
				}, nil
			}).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())

		// The record created against the index definition that appeared during
		// the window is retracted atomically with the new pointer.
		require.Empty(t, index.IndexMetaFromTestMeta(m).GetSegmentIndexes(100, 814))
		groups, err := packed.ReadManifestColumnGroups(m.GetSegment(ctx, 814).GetManifestPath(), cfg)
		require.NoError(t, err)
		require.Len(t, groups, 1)
		require.Equal(t, newPath, groups[0].Files[0].Path)
	})

	// A producer must target field IDs that are live user fields: a field NAME
	// (columns are keyed by ID) would make DropColumns a no-op and land a
	// phantom column group while the real field stays untouched, and a replace
	// on the primary key / a system field / a function output must not go
	// through. The handler describes the collection and validates every op
	// column against its schema before any manifest read.
	t.Run("v3_delta_op_columns_validated_against_schema", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		for _, id := range []int64{701, 702, 703, 704, 705, 706, 707, 708} {
			m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: id, CollectionID: 100, State: commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath("/seg/"+strconv.FormatInt(id, 10), 1),
			}})
		}
		// field 100 is a backfillable user field; 101 is the primary key; 102 is
		// a function output; 103 is the partition key; 104 is the dynamic field;
		// 0 is the row-ID system field; 999 is not in the schema; "f100" is a
		// field NAME written where an ID belongs.
		cases := []struct {
			segID   int64
			column  string
			wantErr bool
		}{
			{segID: 701, column: "100", wantErr: false},
			{segID: 702, column: "999", wantErr: true},
			{segID: 703, column: "f100", wantErr: true},
			{segID: 704, column: "101", wantErr: true},
			{segID: 705, column: "102", wantErr: true},
			{segID: 706, column: "0", wantErr: true},
			{segID: 707, column: "103", wantErr: true},
			{segID: 708, column: "104", wantErr: true},
		}
		var b strings.Builder
		b.WriteString(`{"success": true, "collectionId": 100, "segments": {`)
		for i, c := range cases {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `"%d": {"rowCount": 5, "outputPath": "x", "ops": [{"type": "add", "columns": ["%s"], "format": "parquet", "rowCount": 5, "files": [{"path": "/seg/%d/_data/100.parquet", "startIndex": 0, "endIndex": 5}]}]}`, c.segID, c.column, c.segID)
		}
		b.WriteString(`}}`)

		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
				Schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: "f100", DataType: schemapb.DataType_VarChar},
						{FieldID: 101, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
						{FieldID: 102, Name: "fn_out", IsFunctionOutput: true, DataType: schemapb.DataType_FloatVector},
						{FieldID: 103, Name: "pkey", IsPartitionKey: true, DataType: schemapb.DataType_Int64},
						{FieldID: 104, Name: "$meta", IsDynamic: true, DataType: schemapb.DataType_JSON},
					},
				},
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(b.String()))

		captured, unpatch := captureManifestCommits(t)
		defer unpatch()
		unpatchReadCGs := emptyManifestColumnGroups(t)
		defer unpatchReadCGs()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())
		assert.Equal(t, int32(7), resp.GetFailedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 8)
		for _, st := range resp.GetSegmentStatuses() {
			if st.GetSegmentId() == 701 {
				assert.True(t, st.GetOk())
				continue
			}
			assert.False(t, st.GetOk())
			if st.GetSegmentId() == 703 {
				assert.Contains(t, st.GetReason(), "is not a field ID")
			} else {
				assert.Contains(t, st.GetReason(), "not a backfillable field")
			}
		}
		require.Len(t, *captured, 1)
		assert.Equal(t, int64(701), (*captured)[0].SegmentID)
	})

	// V2 column-group field IDs get the same schema validation: a valid integer
	// that is not a live user field would still register a phantom column
	// group.
	t.Run("v2_group_field_ids_validated_against_schema", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		for _, id := range []int64{201, 202, 203, 204} {
			m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: id, CollectionID: 100, State: commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV2,
			}})
		}
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "201": {
              "version": -1, "rowCount": 100, "outputPath": "s3a://bkt/seg/201",
              "manifestPaths": ["s3a://bkt/seg/201/100/7"], "storage_version": 2,
              "column_groups": [{"field_ids":[100], "binlog_files":["s3a://bkt/seg/201/100/7"], "row_count": 100}]
            },
            "202": {
              "version": -1, "rowCount": 100, "outputPath": "s3a://bkt/seg/202",
              "manifestPaths": ["s3a://bkt/seg/202/100/7"], "storage_version": 2,
              "column_groups": [{"field_ids":[999], "binlog_files":["s3a://bkt/seg/202/100/7"], "row_count": 100}]
            },
            "203": {
              "version": -1, "rowCount": 100, "outputPath": "s3a://bkt/seg/203",
              "manifestPaths": ["s3a://bkt/seg/203/100/7"], "storage_version": 2,
              "column_groups": [{"field_ids":[103], "binlog_files":["s3a://bkt/seg/203/100/7"], "row_count": 100}]
            },
            "204": {
              "version": -1, "rowCount": 100, "outputPath": "s3a://bkt/seg/204",
              "manifestPaths": ["s3a://bkt/seg/204/100/7"], "storage_version": 2,
              "column_groups": [{"field_ids":[104], "binlog_files":["s3a://bkt/seg/204/100/7"], "row_count": 100}]
            }
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), DbName: "default", CollectionName: "c",
				Schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: "f100", DataType: schemapb.DataType_Int64},
						{FieldID: 103, Name: "pkey", IsPartitionKey: true, DataType: schemapb.DataType_Int64},
						{FieldID: 104, Name: "$meta", IsDynamic: true, DataType: schemapb.DataType_JSON},
					},
				},
			}, nil).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bucket/result.json",
		})
		assert.NoError(t, err)
		assert.Equal(t, int32(1), resp.GetCommittedSegments())
		assert.Equal(t, int32(3), resp.GetFailedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 4)
		for _, st := range resp.GetSegmentStatuses() {
			if st.GetSegmentId() == 201 {
				assert.True(t, st.GetOk())
			} else {
				assert.False(t, st.GetOk())
				assert.Contains(t, st.GetReason(), "not a backfillable field")
			}
		}
	})

	// A replace on a VARCHAR field with full-text (or a JSON field with key
	// stats) must retire the stale TextStatsLogs / JsonKeyStats entries
	// atomically with the manifest pointer: needDoTextIndex /
	// needDoJSONKeyIndex only check entry existence, so without the retire the
	// next stats pass would never rebuild and text-match / JSON filters would
	// keep answering from the old column values.
	t.Run("v3_delta_replace_clears_stale_text_stats", func(t *testing.T) {
		ctx := context.Background()
		localRoot := t.TempDir()
		paramtable.Get().Save(Params.CommonCfg.StorageType.Key, "local")
		paramtable.Get().Save(Params.LocalStorageCfg.Path.Key, localRoot)
		defer paramtable.Get().Reset(Params.CommonCfg.StorageType.Key)
		defer paramtable.Get().Reset(Params.LocalStorageCfg.Path.Key)

		cfg := meta.CreateStorageConfig()
		basePath := path.Join(localRoot, "backfill_replace_text_stats", "seg815")
		oldPath := path.Join(basePath, "_data", "100_old.parquet")
		_, err := packed.CommitManifestUpdates(basePath, packed.ManifestEarliest, cfg, &packed.ManifestUpdates{
			ColumnGroups: []packed.ColumnGroupEntry{{
				Columns: []string{"100"}, Format: "parquet",
				Files: []packed.ColumnGroupFileEntry{{Path: oldPath, StartIndex: 0, EndIndex: 5}},
			}},
		})
		require.NoError(t, err)

		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 815, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 1),
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				100: {FieldID: 100, BuildID: 11, Files: []string{"text_100.parquet"}},
			},
			JsonKeyStats: map[int64]*datapb.JsonKeyStats{
				100: {FieldID: 100, BuildID: 12, Files: []string{"json_100.parquet"}},
			},
		}})

		newPath := path.Join(basePath, "_data", "100_new.parquet")
		jsonStr := fmt.Sprintf(`{
          "success": true,
          "collectionId": 100,
          "segments": {
            "815": {
              "rowCount": 5, "outputPath": "x",
              "ops": [
                {"type": "replace", "columns": ["100"], "format": "parquet", "rowCount": 5,
                 "files": [{"path": "%s", "startIndex": 0, "endIndex": 5}]}
              ]
            }
          }
        }`, newPath)

		server := newServerForCommit(t, m, nil, []byte(jsonStr))

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())

		// The stale stats for the replaced field are retired with the pointer;
		// the next stats pass rebuilds them from the replacement data.
		updated := m.GetSegment(ctx, 815)
		require.NotNil(t, updated)
		require.Nil(t, updated.GetTextStatsLogs()[100])
		require.Nil(t, updated.GetJsonKeyStats()[100])
	})

	// An already-applied add omitted by the unlocked replay pre-check must not be
	// silently dropped when a concurrent replace moves the manifest between
	// classification and commit: InspectedManifest pins the inspected pointer and
	// the batch aborts as stale, so the caller re-classifies instead of committing
	// a revision that never contained the requested column set.
	t.Run("v3_delta_replay_check_races_replace", func(t *testing.T) {
		ctx := context.Background()
		localRoot := t.TempDir()
		paramtable.Get().Save(Params.CommonCfg.StorageType.Key, "local")
		paramtable.Get().Save(Params.LocalStorageCfg.Path.Key, localRoot)
		defer paramtable.Get().Reset(Params.CommonCfg.StorageType.Key)
		defer paramtable.Get().Reset(Params.LocalStorageCfg.Path.Key)

		cfg := meta.CreateStorageConfig()
		basePath := path.Join(localRoot, "backfill_replay_race", "seg813")
		aPath := path.Join(basePath, "_data", "100_a.parquet")
		_, err := packed.CommitManifestUpdates(basePath, packed.ManifestEarliest, cfg, &packed.ManifestUpdates{
			ColumnGroups: []packed.ColumnGroupEntry{{
				Columns: []string{"100"},
				Format:  "parquet",
				Files:   []packed.ColumnGroupFileEntry{{Path: aPath, StartIndex: 0, EndIndex: 5}},
			}},
		})
		require.NoError(t, err)

		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 813, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 1),
		}})

		bPath := path.Join(basePath, "_data", "101_b.parquet")
		cPath := path.Join(basePath, "_data", "100_c.parquet")
		jsonStr := fmt.Sprintf(`{
          "success": true,
          "collectionId": 100,
          "schemaVersion": 1,
          "segments": {
            "813": {
              "rowCount": 5,
              "outputPath": "x",
              "ops": [
                {"type": "add", "columns": ["100"], "format": "parquet", "rowCount": 5,
                 "files": [{"path": "%s", "startIndex": 0, "endIndex": 5}]},
                {"type": "add", "columns": ["101"], "format": "parquet", "rowCount": 5,
                 "files": [{"path": "%s", "startIndex": 0, "endIndex": 5}]}
              ]
            }
          }
        }`, aPath, bPath)

		// The broker is consulted twice: the first describe runs before
		// classification (it supplies the schema the op-column validation reads);
		// the schema re-check immediately before the batch commit is the second.
		// Replace field 100 with a different group on that second consult, so
		// classification still reads manifest v1 (where add(100->a) is an
		// already-applied replay and is omitted), then the commit sees an
		// inspected pointer that has moved and must abort as stale instead of
		// silently dropping the omitted add(100->a) and committing add(101->b)
		// against the replacement.
		brokerCalls := 0
		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, _ int64) (*milvuspb.DescribeCollectionResponse, error) {
				brokerCalls++
				if brokerCalls > 1 {
					replace := &SegmentManifestCommit{
						SegmentID:     813,
						StorageConfig: cfg,
						Mutation: ManifestMutation{
							Type: ManifestMutationCommitUpdates,
							Updates: &packed.ManifestUpdates{
								DropColumns: []string{"100"},
								ColumnGroups: []packed.ColumnGroupEntry{{
									Columns: []string{"100"},
									Format:  "parquet",
									Files:   []packed.ColumnGroupFileEntry{{Path: cPath, StartIndex: 0, EndIndex: 5}},
								}},
							},
						},
					}
					require.NoError(t, (&Server{meta: m, domainMetas: domainMetas{indexMeta: index.IndexMetaFromTestMeta(m)}}).commitSegmentManifest(ctx, *replace))
				}
				return &milvuspb.DescribeCollectionResponse{
					Status: merr.Success(), DbName: "default", CollectionName: "c",
					Schema: &schemapb.CollectionSchema{
						Version: 1,
						Fields: []*schemapb.FieldSchema{
							{FieldID: 100, Name: "f100", DataType: schemapb.DataType_VarChar},
							{FieldID: 101, Name: "f101", DataType: schemapb.DataType_VarChar},
						},
					},
				}, nil
			}).Maybe()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		// The result is stale: the commit must not report committed=1 with the
		// 100->a/101->b pair silently reduced to 101->b against the replacement.
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetFailedSegments())
		require.Len(t, resp.GetSegmentStatuses(), 1)
		assert.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "stale")

		// The concurrent replacement won; the backfill applied nothing, so field
		// 101 is absent and field 100 holds the replacement's group, not a silent
		// commit of 101->b against it.
		require.Equal(t, packed.MarshalManifestPath(basePath, 2), m.GetSegment(ctx, 813).GetManifestPath())
		groups, err := packed.ReadManifestColumnGroups(m.GetSegment(ctx, 813).GetManifestPath(), cfg)
		require.NoError(t, err)
		require.Len(t, groups, 1)
		require.Equal(t, []string{"100"}, groups[0].Columns)
		require.Len(t, groups[0].Files, 1)
		require.Equal(t, cPath, groups[0].Files[0].Path)
	})
}

func TestServer_BatchUpdateManifest(t *testing.T) {
	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		resp, err := server.BatchUpdateManifest(ctx, &datapb.BatchUpdateManifestRequest{
			CollectionId: 100,
			Items: []*datapb.BatchUpdateManifestItem{
				{SegmentId: 1, ManifestVersion: 10},
			},
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
	})

	t.Run("describe_collection_failed", func(t *testing.T) {
		ctx := context.Background()

		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(nil, errors.New("collection not found"))

		server := &Server{
			broker: mockBroker,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.BatchUpdateManifest(ctx, &datapb.BatchUpdateManifestRequest{
			CollectionId: 100,
			Items: []*datapb.BatchUpdateManifestItem{
				{SegmentId: 1, ManifestVersion: 10},
			},
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
	})

	// A cluster that is not the primary fails StartBroadcast with ErrNotPrimary.
	// That error is returned before the segments are checked.
	t.Run("start_broadcast_failed", func(t *testing.T) {
		ctx := context.Background()

		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status:         merr.Success(),
				DbName:         "default",
				CollectionName: "test_collection",
			}, nil)

		mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return nil, broadcast.ErrNotPrimary
			}).Build()
		defer mockBroadcast.UnPatch()

		m, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            2,
			CollectionID:  200,
			PartitionID:   1,
			InsertChannel: "ch",
			State:         commonpb.SegmentState_Flushed,
		})))
		server := &Server{
			ctx:    ctx,
			meta:   m,
			broker: mockBroker,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		// Segment 2 is not in collection 100, so the segment check would reject it.
		resp, err := server.BatchUpdateManifest(ctx, &datapb.BatchUpdateManifestRequest{
			CollectionId: 100,
			Items: []*datapb.BatchUpdateManifestItem{
				{SegmentId: 2, ManifestVersion: 10},
			},
		})

		assert.NoError(t, err)
		require.Error(t, merr.Error(resp))
		assert.Contains(t, resp.GetReason(), broadcast.ErrNotPrimary.Error())
		assert.False(t, errors.Is(merr.Error(resp), merr.ErrSegmentNotFound))
	})

	t.Run("broadcast_send_failed", func(t *testing.T) {
		ctx := context.Background()

		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status:         merr.Success(),
				DbName:         "default",
				CollectionName: "test_collection",
			}, nil)

		// Mock WAL
		wal := mock_streaming.NewMockWALAccesser(t)
		wal.EXPECT().ControlChannel().Return("by-dev-rootcoord-dml_0").Maybe()
		streaming.SetWALForTest(wal)

		// Mock broadcaster
		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).Return(nil, errors.New("broadcast send failed"))
		bapi.EXPECT().Close().Return()

		mockBroadcastPatch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return bapi, nil
			}).Build()
		defer mockBroadcastPatch.UnPatch()

		server := newBatchUpdateManifestServer(mockBroker, &datapb.SegmentInfo{ID: 1, CollectionID: 100})

		resp, err := server.BatchUpdateManifest(ctx, &datapb.BatchUpdateManifestRequest{
			CollectionId: 100,
			Items: []*datapb.BatchUpdateManifestItem{
				{SegmentId: 1, ManifestVersion: 10},
			},
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
	})

	for _, tc := range []struct {
		name  string
		items []*datapb.BatchUpdateManifestItem
	}{
		{
			name: "segment_of_another_collection_rejected",
			items: []*datapb.BatchUpdateManifestItem{
				{SegmentId: 1, ManifestVersion: 10},
				{SegmentId: 3, ManifestVersion: 999999},
			},
		},
		{
			name: "segment_not_found_rejected",
			items: []*datapb.BatchUpdateManifestItem{
				{SegmentId: 1, ManifestVersion: 10},
				{SegmentId: 4, ManifestVersion: 10},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			mockBroker := broker.NewMockBroker(t)
			mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
				Return(&milvuspb.DescribeCollectionResponse{
					Status:         merr.Success(),
					DbName:         "default",
					CollectionName: "test_collection",
				}, nil)

			wal := mock_streaming.NewMockWALAccesser(t)
			wal.EXPECT().ControlChannel().Return("by-dev-rootcoord-dml_0").Maybe()
			streaming.SetWALForTest(wal)

			// No Broadcast expectation: the whole batch must be rejected
			// before anything is broadcast.
			bapi := mock_broadcaster.NewMockBroadcastAPI(t)
			bapi.EXPECT().Close().Return()

			mockBroadcastPatch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
				func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
					return bapi, nil
				}).Build()
			defer mockBroadcastPatch.UnPatch()

			// Segment 1 belongs to collection 100, segment 3 to collection
			// 200, segment 4 does not exist.
			server := newBatchUpdateManifestServer(mockBroker,
				&datapb.SegmentInfo{ID: 1, CollectionID: 100},
				&datapb.SegmentInfo{ID: 3, CollectionID: 200},
			)

			resp, err := server.BatchUpdateManifest(ctx, &datapb.BatchUpdateManifestRequest{
				CollectionId: 100,
				Items:        tc.items,
			})

			assert.NoError(t, err)
			err = merr.Error(resp)
			assert.ErrorIs(t, err, merr.ErrSegmentNotFound)
			assert.Equal(t, merr.InputError, merr.GetErrorType(err))
		})
	}

	t.Run("success", func(t *testing.T) {
		ctx := context.Background()

		mockBroker := broker.NewMockBroker(t)
		mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status:         merr.Success(),
				DbName:         "default",
				CollectionName: "test_collection",
			}, nil)

		// Mock WAL
		wal := mock_streaming.NewMockWALAccesser(t)
		wal.EXPECT().ControlChannel().Return("by-dev-rootcoord-dml_0").Maybe()
		streaming.SetWALForTest(wal)

		// Mock broadcaster
		var broadcasted message.BroadcastMutableMessage
		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, msg message.BroadcastMutableMessage) (*types2.BroadcastAppendResult, error) {
				broadcasted = msg
				return &types2.BroadcastAppendResult{
					BroadcastID: 1,
					AppendResults: map[string]*types2.AppendResult{
						"by-dev-rootcoord-dml_0": {
							MessageID:              rmq.NewRmqID(1),
							TimeTick:               tsoutil.ComposeTSByTime(time.Now()),
							LastConfirmedMessageID: rmq.NewRmqID(1),
						},
					},
				}, nil
			})
		bapi.EXPECT().Close().Return()

		mockBroadcastPatch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return bapi, nil
			}).Build()
		defer mockBroadcastPatch.UnPatch()

		server := newBatchUpdateManifestServer(mockBroker,
			&datapb.SegmentInfo{ID: 1, CollectionID: 100},
			&datapb.SegmentInfo{ID: 2, CollectionID: 100},
		)

		resp, err := server.BatchUpdateManifest(ctx, &datapb.BatchUpdateManifestRequest{
			CollectionId: 100,
			Items: []*datapb.BatchUpdateManifestItem{
				{SegmentId: 1, ManifestVersion: 10},
				{SegmentId: 2, ManifestVersion: 20},
			},
		})

		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp))
		require.NotNil(t, broadcasted)
		msg, err := message.AsMutableBatchUpdateManifestMessageV2(broadcasted)
		require.NoError(t, err)
		assert.Equal(t, int64(100), msg.Header().GetCollectionId())
		items := msg.MustBody().GetItems()
		require.Len(t, items, 2)
		assert.Equal(t, int64(1), items[0].GetSegmentId())
		assert.Equal(t, int64(10), items[0].GetManifestVersion())
		assert.Equal(t, int64(2), items[1].GetSegmentId())
		assert.Equal(t, int64(20), items[1].GetManifestVersion())
	})
}

// newBatchUpdateManifestServer returns a healthy server whose meta holds the
// given segments.
func newBatchUpdateManifestServer(b broker.Broker, segments ...*datapb.SegmentInfo) *Server {
	server := &Server{broker: b, meta: &meta.Meta{Segments: meta.NewSegmentsInfo()}}
	for _, segment := range segments {
		segment.State = commonpb.SegmentState_Flushed
		server.meta.Segments.SetSegment(segment.GetID(), meta.NewSegmentInfo(segment))
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	return server
}

// newBatchUpdateManifestCallbackMeta returns a meta where segments 1 and 2
// belong to collection 100 and segment 3 to collection 200.
func newBatchUpdateManifestCallbackMeta() *meta.Meta {
	m := &meta.Meta{Segments: meta.NewSegmentsInfo()}
	for _, segment := range []*datapb.SegmentInfo{
		{ID: 1, CollectionID: 100, State: commonpb.SegmentState_Flushed},
		{ID: 2, CollectionID: 100, State: commonpb.SegmentState_Flushed},
		{ID: 3, CollectionID: 200, State: commonpb.SegmentState_Flushed},
	} {
		m.Segments.SetSegment(segment.GetID(), meta.NewSegmentInfo(segment))
	}
	return m
}

func TestServer_BatchUpdateManifest_Callback(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		ctx := context.Background()

		registry.ResetRegistration()

		mockUpdateSegmentsInfo := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(
			func(m *meta.Meta, ctx context.Context, operators ...meta.UpdateOperator) error {
				return nil
			}).Build()
		defer mockUpdateSegmentsInfo.UnPatch()

		server := &Server{
			ctx:  ctx,
			meta: newBatchUpdateManifestCallbackMeta(),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		RegisterDDLCallbacks(server)

		msg := message.NewBatchUpdateManifestMessageBuilderV2().
			WithHeader(&message.BatchUpdateManifestMessageHeader{
				CollectionId: 100,
			}).
			WithBody(&message.BatchUpdateManifestMessageBody{
				Items: []*messagespb.BatchUpdateManifestItem{
					{SegmentId: 1, ManifestVersion: 15},
					{SegmentId: 2, ManifestVersion: 25},
				},
			}).
			WithBroadcast([]string{"control_channel"}).
			MustBuildBroadcast()

		err := registry.CallMessageAckCallback(ctx, msg, map[string]*message.AppendResult{
			"control_channel": {
				MessageID:              rmq.NewRmqID(1),
				LastConfirmedMessageID: rmq.NewRmqID(1),
				TimeTick:               1,
			},
		})
		assert.NoError(t, err)
	})

	t.Run("empty_items", func(t *testing.T) {
		ctx := context.Background()

		registry.ResetRegistration()

		server := &Server{
			ctx:  ctx,
			meta: newBatchUpdateManifestCallbackMeta(),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		RegisterDDLCallbacks(server)

		msg := message.NewBatchUpdateManifestMessageBuilderV2().
			WithHeader(&message.BatchUpdateManifestMessageHeader{
				CollectionId: 100,
			}).
			WithBody(&message.BatchUpdateManifestMessageBody{}).
			WithBroadcast([]string{"control_channel"}).
			MustBuildBroadcast()

		err := registry.CallMessageAckCallback(ctx, msg, map[string]*message.AppendResult{
			"control_channel": {
				MessageID:              rmq.NewRmqID(1),
				LastConfirmedMessageID: rmq.NewRmqID(1),
				TimeTick:               1,
			},
		})
		assert.NoError(t, err)
	})

	t.Run("update_segments_info_error", func(t *testing.T) {
		ctx := context.Background()

		registry.ResetRegistration()

		mockUpdateSegmentsInfo := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(
			func(m *meta.Meta, ctx context.Context, operators ...meta.UpdateOperator) error {
				return errors.New("update segments info failed")
			}).Build()
		defer mockUpdateSegmentsInfo.UnPatch()

		server := &Server{
			ctx:  ctx,
			meta: newBatchUpdateManifestCallbackMeta(),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		RegisterDDLCallbacks(server)

		msg := message.NewBatchUpdateManifestMessageBuilderV2().
			WithHeader(&message.BatchUpdateManifestMessageHeader{
				CollectionId: 100,
			}).
			WithBody(&message.BatchUpdateManifestMessageBody{
				Items: []*messagespb.BatchUpdateManifestItem{
					{SegmentId: 1, ManifestVersion: 15},
				},
			}).
			WithBroadcast([]string{"control_channel"}).
			MustBuildBroadcast()

		err := registry.CallMessageAckCallback(ctx, msg, map[string]*message.AppendResult{
			"control_channel": {
				MessageID:              rmq.NewRmqID(1),
				LastConfirmedMessageID: rmq.NewRmqID(1),
				TimeTick:               1,
			},
		})
		assert.Error(t, err)
	})

	t.Run("v2_column_groups_dispatches_operator", func(t *testing.T) {
		ctx := context.Background()

		registry.ResetRegistration()

		var capturedOps int
		mockUpdate := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(
			func(m *meta.Meta, ctx context.Context, operators ...meta.UpdateOperator) error {
				capturedOps = len(operators)
				return nil
			}).Build()
		defer mockUpdate.UnPatch()

		server := &Server{
			ctx:  ctx,
			meta: newBatchUpdateManifestCallbackMeta(),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		RegisterDDLCallbacks(server)

		msg := message.NewBatchUpdateManifestMessageBuilderV2().
			WithHeader(&message.BatchUpdateManifestMessageHeader{
				CollectionId: 100,
			}).
			WithBody(&message.BatchUpdateManifestMessageBody{
				Items: []*messagespb.BatchUpdateManifestItem{
					{SegmentId: 1, ManifestVersion: 15}, // V3
					{
						SegmentId: 2, // V2
						V2ColumnGroups: &messagespb.BatchUpdateManifestV2ColumnGroups{
							ColumnGroups: map[int64]*datapb.FieldBinlog{
								200: {FieldID: 200, Binlogs: []*datapb.Binlog{{LogID: 7}}},
							},
						},
					},
				},
			}).
			WithBroadcast([]string{"control_channel"}).
			MustBuildBroadcast()

		err := registry.CallMessageAckCallback(ctx, msg, map[string]*message.AppendResult{
			"control_channel": {
				MessageID:              rmq.NewRmqID(1),
				LastConfirmedMessageID: rmq.NewRmqID(1),
				TimeTick:               1,
			},
		})
		assert.NoError(t, err)
		// Two operators dispatched: one V3 UpdateManifestVersion, one V2
		// UpdateSegmentColumnGroupsOperator. Both flow through the single
		// UpdateSegmentsInfo batch call.
		assert.Equal(t, 2, capturedOps)
	})

	t.Run("item_with_both_v2_and_v3_is_skipped", func(t *testing.T) {
		ctx := context.Background()

		registry.ResetRegistration()

		var capturedOps int
		mockUpdate := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(
			func(m *meta.Meta, ctx context.Context, operators ...meta.UpdateOperator) error {
				capturedOps = len(operators)
				return nil
			}).Build()
		defer mockUpdate.UnPatch()

		server := &Server{
			ctx:  ctx,
			meta: newBatchUpdateManifestCallbackMeta(),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		RegisterDDLCallbacks(server)

		msg := message.NewBatchUpdateManifestMessageBuilderV2().
			WithHeader(&message.BatchUpdateManifestMessageHeader{
				CollectionId: 100,
			}).
			WithBody(&message.BatchUpdateManifestMessageBody{
				Items: []*messagespb.BatchUpdateManifestItem{
					{
						SegmentId:       1,
						ManifestVersion: 15,
						V2ColumnGroups: &messagespb.BatchUpdateManifestV2ColumnGroups{
							ColumnGroups: map[int64]*datapb.FieldBinlog{
								200: {FieldID: 200, Binlogs: []*datapb.Binlog{{LogID: 7}}},
							},
						},
					},
					{SegmentId: 2, ManifestVersion: 25}, // valid V3
				},
			}).
			WithBroadcast([]string{"control_channel"}).
			MustBuildBroadcast()

		err := registry.CallMessageAckCallback(ctx, msg, map[string]*message.AppendResult{
			"control_channel": {
				MessageID:              rmq.NewRmqID(1),
				LastConfirmedMessageID: rmq.NewRmqID(1),
				TimeTick:               1,
			},
		})
		assert.NoError(t, err)
		// ambiguous item is skipped, only the valid V3 item becomes an operator
		assert.Equal(t, 1, capturedOps)
	})

	t.Run("items_outside_message_collection_are_skipped", func(t *testing.T) {
		ctx := context.Background()

		registry.ResetRegistration()

		var capturedOps int
		mockUpdate := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(
			func(m *meta.Meta, ctx context.Context, operators ...meta.UpdateOperator) error {
				capturedOps = len(operators)
				return nil
			}).Build()
		defer mockUpdate.UnPatch()

		server := &Server{
			ctx:  ctx,
			meta: newBatchUpdateManifestCallbackMeta(),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		RegisterDDLCallbacks(server)

		msg := message.NewBatchUpdateManifestMessageBuilderV2().
			WithHeader(&message.BatchUpdateManifestMessageHeader{
				CollectionId: 100,
			}).
			WithBody(&message.BatchUpdateManifestMessageBody{
				Items: []*messagespb.BatchUpdateManifestItem{
					{SegmentId: 3, ManifestVersion: 999999}, // collection 200
					{SegmentId: 4, ManifestVersion: 999999}, // not in meta
					{
						SegmentId: 3, // collection 200, V2 payload
						V2ColumnGroups: &messagespb.BatchUpdateManifestV2ColumnGroups{
							ColumnGroups: map[int64]*datapb.FieldBinlog{
								200: {FieldID: 200, Binlogs: []*datapb.Binlog{{LogID: 7}}},
							},
						},
					},
					{SegmentId: 1, ManifestVersion: 15}, // collection 100
				},
			}).
			WithBroadcast([]string{"control_channel"}).
			MustBuildBroadcast()

		err := registry.CallMessageAckCallback(ctx, msg, map[string]*message.AppendResult{
			"control_channel": {
				MessageID:              rmq.NewRmqID(1),
				LastConfirmedMessageID: rmq.NewRmqID(1),
				TimeTick:               1,
			},
		})
		assert.NoError(t, err)
		// Only the item of segment 1 becomes an operator.
		assert.Equal(t, 1, capturedOps)
	})
}

// TestServer_BatchUpdateManifest_SegmentOwnership drives the RPC entry and the
// ack callback against a real in-memory meta: a request may only advance the
// manifest of segments of its own collection.
func TestServer_BatchUpdateManifest_SegmentOwnership(t *testing.T) {
	ctx := context.Background()

	registry.ResetRegistration()

	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	addSegment := func(segmentID, collectionID int64) {
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             segmentID,
			CollectionID:   collectionID,
			PartitionID:    1,
			InsertChannel:  "ch",
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(fmt.Sprintf("insert_log/%d/1/%d", collectionID, segmentID), 1),
		})))
	}
	addSegment(1, 100)
	addSegment(2, 200)
	manifestVersion := func(segmentID int64) int64 {
		_, version, err := packed.UnmarshalManifestPath(m.GetSegment(ctx, segmentID).GetManifestPath())
		require.NoError(t, err)
		return version
	}

	mockBroker := broker.NewMockBroker(t)
	mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(100)).
		Return(&milvuspb.DescribeCollectionResponse{
			Status:         merr.Success(),
			DbName:         "default",
			CollectionName: "owner_collection",
		}, nil)
	server := &Server{ctx: ctx, meta: m, broker: mockBroker}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	RegisterDDLCallbacks(server)

	controlChannel := "by-dev-rootcoord-dml_0"
	wal := mock_streaming.NewMockWALAccesser(t)
	wal.EXPECT().ControlChannel().Return(controlChannel).Maybe()
	streaming.SetWALForTest(wal)

	var broadcasted []message.BroadcastMutableMessage
	bapi := mock_broadcaster.NewMockBroadcastAPI(t)
	bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, msg message.BroadcastMutableMessage) (*types2.BroadcastAppendResult, error) {
			broadcasted = append(broadcasted, msg)
			return &types2.BroadcastAppendResult{BroadcastID: uint64(len(broadcasted))}, nil
		}).Maybe()
	bapi.EXPECT().Close().Return().Maybe()
	mockBroadcastPatch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			return bapi, nil
		}).Build()
	defer mockBroadcastPatch.UnPatch()

	ack := func(msg message.BroadcastMutableMessage) {
		require.NoError(t, registry.CallMessageAckCallback(ctx, msg, map[string]*message.AppendResult{
			controlChannel: {
				MessageID:              rmq.NewRmqID(1),
				LastConfirmedMessageID: rmq.NewRmqID(1),
				TimeTick:               1,
			},
		}))
	}
	update := func(items ...*datapb.BatchUpdateManifestItem) error {
		resp, err := server.BatchUpdateManifest(ctx, &datapb.BatchUpdateManifestRequest{CollectionId: 100, Items: items})
		require.NoError(t, err)
		return merr.Error(resp)
	}

	// A segment of the request's collection is updated.
	require.NoError(t, update(&datapb.BatchUpdateManifestItem{SegmentId: 1, ManifestVersion: 5}))
	require.Len(t, broadcasted, 1)
	ack(broadcasted[0])
	assert.Equal(t, int64(5), manifestVersion(1))

	// A batch naming a segment of another collection is rejected as a whole:
	// nothing is broadcast and neither segment changes.
	err = update(
		&datapb.BatchUpdateManifestItem{SegmentId: 1, ManifestVersion: 6},
		&datapb.BatchUpdateManifestItem{SegmentId: 2, ManifestVersion: 999999},
	)
	assert.ErrorIs(t, err, merr.ErrSegmentNotFound)
	assert.Len(t, broadcasted, 1)
	assert.Equal(t, int64(5), manifestVersion(1))
	assert.Equal(t, int64(1), manifestVersion(2))

	// So is a batch naming a segment that does not exist.
	err = update(
		&datapb.BatchUpdateManifestItem{SegmentId: 1, ManifestVersion: 6},
		&datapb.BatchUpdateManifestItem{SegmentId: 3, ManifestVersion: 6},
	)
	assert.ErrorIs(t, err, merr.ErrSegmentNotFound)
	assert.Len(t, broadcasted, 1)
	assert.Equal(t, int64(5), manifestVersion(1))

	// A message that already carries a segment of another collection (one
	// broadcast before the entry check existed) only updates its own
	// collection's segment when acked.
	ack(message.NewBatchUpdateManifestMessageBuilderV2().
		WithHeader(&message.BatchUpdateManifestMessageHeader{CollectionId: 100}).
		WithBody(&message.BatchUpdateManifestMessageBody{
			Items: []*messagespb.BatchUpdateManifestItem{
				{SegmentId: 2, ManifestVersion: 999999},
				{SegmentId: 1, ManifestVersion: 7},
			},
		}).
		WithBroadcast([]string{controlChannel}).
		MustBuildBroadcast())
	assert.Equal(t, int64(1), manifestVersion(2))
	assert.Equal(t, int64(7), manifestVersion(1))
}

func TestServer_RefreshExternalCollection(t *testing.T) {
	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		resp, err := server.RefreshExternalCollection(ctx, &datapb.RefreshExternalCollectionRequest{
			CollectionId:   100,
			CollectionName: "test_collection",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("refresh_manager_not_initialized", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{
			externalCollectionRefreshManager: nil, // Not initialized
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		server.ddl = newDDLCallbacks(server)

		resp, err := server.RefreshExternalCollection(ctx, &datapb.RefreshExternalCollectionRequest{
			CollectionId:   100,
			CollectionName: "test_collection",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Contains(t, resp.GetStatus().GetReason(), "external collection refresh manager not initialized")
	})

	t.Run("alloc_id_failed", func(t *testing.T) {
		ctx := context.Background()

		mockAllocator := allocator.NewMockAllocator(t)
		mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(0), errors.New("alloc failed"))

		// Create a mock refresh manager (non-nil)
		mockRefreshMgr := &externalrefresh.Manager{}

		server := &Server{
			allocator:                        mockAllocator,
			externalCollectionRefreshManager: mockRefreshMgr,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		server.ddl = newDDLCallbacks(server)

		// Bypass startBroadcast (broker not wired in test) and the new
		// duplicate-active-job pre-check (refreshMeta is nil here).
		mockStartBroadcast := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(&embeddedBroadcastAPI{}, nil).Build()
		defer mockStartBroadcast.UnPatch()
		mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
		defer mockClose.UnPatch()
		mockGetActive := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
		defer mockGetActive.UnPatch()

		resp, err := server.RefreshExternalCollection(ctx, &datapb.RefreshExternalCollectionRequest{
			CollectionId:   100,
			CollectionName: "test_collection",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("rejects_when_active_job_in_progress", func(t *testing.T) {
		ctx := context.Background()

		mockRefreshMgr := &externalrefresh.Manager{}
		server := &Server{
			externalCollectionRefreshManager: mockRefreshMgr,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		server.ddl = newDDLCallbacks(server)

		mockStartBroadcast := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(&embeddedBroadcastAPI{}, nil).Build()
		defer mockStartBroadcast.UnPatch()
		mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
		defer mockClose.UnPatch()
		mockGetActive := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(&datapb.ExternalCollectionRefreshJob{
			JobId:        12345,
			CollectionId: 100,
			State:        indexpb.JobState_JobStateInProgress,
		}).Build()
		defer mockGetActive.UnPatch()

		resp, err := server.RefreshExternalCollection(ctx, &datapb.RefreshExternalCollectionRequest{
			CollectionId:   100,
			CollectionName: "test_collection",
		})

		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrTaskDuplicate)
		assert.Equal(t, int64(12345), resp.GetJobId(),
			"existing jobID must be returned so the client can poll it")
		assert.Contains(t, resp.GetStatus().GetReason(), "12345")
	})

	t.Run("start_broadcaster_failed", func(t *testing.T) {
		ctx := context.Background()

		// startBroadcast now runs before AllocID, so AllocID should never
		// be reached when the broadcaster fails to start.
		mockRefreshMgr := &externalrefresh.Manager{}

		server := &Server{
			externalCollectionRefreshManager: mockRefreshMgr,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		server.ddl = newDDLCallbacks(server)

		// Mock StartBroadcastWithCollectionID to return error
		mockStartBroadcast := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(nil, errors.New("broadcaster failed")).Build()
		defer mockStartBroadcast.UnPatch()

		resp, err := server.RefreshExternalCollection(ctx, &datapb.RefreshExternalCollectionRequest{
			CollectionId:   100,
			CollectionName: "test_collection",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})
}

func TestServer_GetRefreshExternalCollectionProgress(t *testing.T) {
	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		resp, err := server.GetRefreshExternalCollectionProgress(ctx, &datapb.GetRefreshExternalCollectionProgressRequest{
			JobId: 123,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("refresh_manager_not_initialized", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{
			externalCollectionRefreshManager: nil,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.GetRefreshExternalCollectionProgress(ctx, &datapb.GetRefreshExternalCollectionProgressRequest{
			JobId: 123,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Contains(t, resp.GetStatus().GetReason(), "external collection refresh manager not initialized")
	})

	t.Run("get_job_progress_failed", func(t *testing.T) {
		ctx := context.Background()

		// Mock GetJobProgress to return error
		mockGetJobProgress := mockey.Mock((*externalrefresh.Manager).GetJobProgress).Return(nil, errors.New("job not found")).Build()
		defer mockGetJobProgress.UnPatch()

		mockRefreshMgr := &externalrefresh.Manager{}

		server := &Server{
			externalCollectionRefreshManager: mockRefreshMgr,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.GetRefreshExternalCollectionProgress(ctx, &datapb.GetRefreshExternalCollectionProgressRequest{
			JobId: 123,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("success", func(t *testing.T) {
		ctx := context.Background()

		expectedJob := &datapb.ExternalCollectionRefreshJob{
			JobId:          123,
			CollectionId:   100,
			CollectionName: "test_collection",
			State:          indexpb.JobState_JobStateInProgress,
			Progress:       50,
		}

		// Mock GetJobProgress to return success
		mockGetJobProgress := mockey.Mock((*externalrefresh.Manager).GetJobProgress).Return(expectedJob, nil).Build()
		defer mockGetJobProgress.UnPatch()

		mockRefreshMgr := &externalrefresh.Manager{}

		server := &Server{
			externalCollectionRefreshManager: mockRefreshMgr,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.GetRefreshExternalCollectionProgress(ctx, &datapb.GetRefreshExternalCollectionProgressRequest{
			JobId: 123,
		})

		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.NotNil(t, resp.GetJobInfo())
		assert.Equal(t, int64(123), resp.GetJobInfo().GetJobId())
		assert.Equal(t, indexpb.JobState_JobStateInProgress, resp.GetJobInfo().GetState())
		assert.Equal(t, int64(50), resp.GetJobInfo().GetProgress())
	})
}

func TestServer_ListRefreshExternalCollectionJobs(t *testing.T) {
	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		resp, err := server.ListRefreshExternalCollectionJobs(ctx, &datapb.ListRefreshExternalCollectionJobsRequest{
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("refresh_manager_not_initialized", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{
			externalCollectionRefreshManager: nil,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.ListRefreshExternalCollectionJobs(ctx, &datapb.ListRefreshExternalCollectionJobsRequest{
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.Contains(t, resp.GetStatus().GetReason(), "external collection refresh manager not initialized")
	})

	t.Run("list_jobs_failed", func(t *testing.T) {
		ctx := context.Background()

		// Mock ListJobs to return error
		mockListJobs := mockey.Mock((*externalrefresh.Manager).ListJobs).Return(nil, errors.New("list failed")).Build()
		defer mockListJobs.UnPatch()

		mockRefreshMgr := &externalrefresh.Manager{}

		server := &Server{
			externalCollectionRefreshManager: mockRefreshMgr,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.ListRefreshExternalCollectionJobs(ctx, &datapb.ListRefreshExternalCollectionJobsRequest{
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("success_empty_list", func(t *testing.T) {
		ctx := context.Background()

		// Mock ListJobs to return empty list
		mockListJobs := mockey.Mock((*externalrefresh.Manager).ListJobs).Return([]*datapb.ExternalCollectionRefreshJob{}, nil).Build()
		defer mockListJobs.UnPatch()

		mockRefreshMgr := &externalrefresh.Manager{}

		server := &Server{
			externalCollectionRefreshManager: mockRefreshMgr,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.ListRefreshExternalCollectionJobs(ctx, &datapb.ListRefreshExternalCollectionJobsRequest{
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Len(t, resp.GetJobs(), 0)
	})

	t.Run("success_list_all", func(t *testing.T) {
		ctx := context.Background()

		var capturedCollectionID int64
		expectedJobs := []*datapb.ExternalCollectionRefreshJob{
			{
				JobId:          123,
				CollectionId:   100,
				CollectionName: "test_collection_1",
				State:          indexpb.JobState_JobStateFinished,
				Progress:       100,
			},
			{
				JobId:          122,
				CollectionId:   200,
				CollectionName: "test_collection_2",
				State:          indexpb.JobState_JobStateFailed,
				Progress:       50,
			},
		}

		mockListJobs := mockey.Mock((*externalrefresh.Manager).ListJobs).To(
			func(_ *externalrefresh.Manager, _ context.Context, collectionID int64) ([]*datapb.ExternalCollectionRefreshJob, error) {
				capturedCollectionID = collectionID
				return expectedJobs, nil
			}).Build()
		defer mockListJobs.UnPatch()

		server := &Server{
			externalCollectionRefreshManager: &externalrefresh.Manager{},
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.ListRefreshExternalCollectionJobs(ctx, &datapb.ListRefreshExternalCollectionJobsRequest{})

		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int64(0), capturedCollectionID)
		assert.Len(t, resp.GetJobs(), 2)
	})

	t.Run("success_with_jobs", func(t *testing.T) {
		ctx := context.Background()

		expectedJobs := []*datapb.ExternalCollectionRefreshJob{
			{
				JobId:          123,
				CollectionId:   100,
				CollectionName: "test_collection",
				State:          indexpb.JobState_JobStateFinished,
				Progress:       100,
			},
			{
				JobId:          122,
				CollectionId:   100,
				CollectionName: "test_collection",
				State:          indexpb.JobState_JobStateFailed,
				Progress:       50,
				FailReason:     "connection timeout",
			},
		}

		// Mock ListJobs to return jobs
		mockListJobs := mockey.Mock((*externalrefresh.Manager).ListJobs).Return(expectedJobs, nil).Build()
		defer mockListJobs.UnPatch()

		mockRefreshMgr := &externalrefresh.Manager{}

		server := &Server{
			externalCollectionRefreshManager: mockRefreshMgr,
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.ListRefreshExternalCollectionJobs(ctx, &datapb.ListRefreshExternalCollectionJobsRequest{
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Len(t, resp.GetJobs(), 2)
		assert.Equal(t, int64(123), resp.GetJobs()[0].GetJobId())
		assert.Equal(t, indexpb.JobState_JobStateFinished, resp.GetJobs()[0].GetState())
		assert.Equal(t, int64(122), resp.GetJobs()[1].GetJobId())
		assert.Equal(t, indexpb.JobState_JobStateFailed, resp.GetJobs()[1].GetState())
	})
}

func TestServer_ListSnapshots_WithDbID(t *testing.T) {
	t.Run("dbID_flows_through_when_collectionID_is_zero", func(t *testing.T) {
		ctx := context.Background()

		var capturedCollectionID, capturedPartitionID, capturedDbID int64
		mockList := mockey.Mock((*snapshot.Manager).ListSnapshots).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID, partitionID, dbID int64) ([]*datapb.SnapshotSummary, error) {
				capturedCollectionID = collectionID
				capturedPartitionID = partitionID
				capturedDbID = dbID
				return []*datapb.SnapshotSummary{{Name: "snap1"}}, nil
			}).Build()
		defer mockList.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.ListSnapshots(ctx, &datapb.ListSnapshotsRequest{
			CollectionId: 0,
			DbId:         999,
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Len(t, resp.GetSnapshots(), 1)
		assert.Equal(t, int64(0), capturedCollectionID)
		assert.Equal(t, int64(0), capturedPartitionID)
		assert.Equal(t, int64(999), capturedDbID)
	})

	t.Run("dbID_flows_through_with_collectionID", func(t *testing.T) {
		ctx := context.Background()

		var capturedCollectionID, capturedDbID int64
		mockList := mockey.Mock((*snapshot.Manager).ListSnapshots).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID, partitionID, dbID int64) ([]*datapb.SnapshotSummary, error) {
				capturedCollectionID = collectionID
				capturedDbID = dbID
				return []*datapb.SnapshotSummary{{Name: "snap1"}, {Name: "snap2"}}, nil
			}).Build()
		defer mockList.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.ListSnapshots(ctx, &datapb.ListSnapshotsRequest{
			CollectionId: 100,
			DbId:         888,
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Len(t, resp.GetSnapshots(), 2)
		assert.Equal(t, int64(100), capturedCollectionID)
		assert.Equal(t, int64(888), capturedDbID)
	})
}

func TestServer_ListRestoreSnapshotJobs_WithDbID(t *testing.T) {
	t.Run("dbID_flows_through", func(t *testing.T) {
		ctx := context.Background()

		var capturedCollectionID, capturedDbID int64
		mockList := mockey.Mock((*snapshot.Manager).ListRestoreJobs).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionIDFilter, dbID int64) ([]*datapb.RestoreSnapshotInfo, error) {
				capturedCollectionID = collectionIDFilter
				capturedDbID = dbID
				return []*datapb.RestoreSnapshotInfo{
					{JobId: 1},
				}, nil
			}).Build()
		defer mockList.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.ListRestoreSnapshotJobs(ctx, &datapb.ListRestoreSnapshotJobsRequest{
			CollectionId: 100,
			DbId:         777,
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Len(t, resp.GetJobs(), 1)
		assert.Equal(t, int64(100), capturedCollectionID)
		assert.Equal(t, int64(777), capturedDbID)
	})

	t.Run("dbID_zero_no_filter", func(t *testing.T) {
		ctx := context.Background()

		var capturedDbID int64
		mockList := mockey.Mock((*snapshot.Manager).ListRestoreJobs).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionIDFilter, dbID int64) ([]*datapb.RestoreSnapshotInfo, error) {
				capturedDbID = dbID
				return []*datapb.RestoreSnapshotInfo{}, nil
			}).Build()
		defer mockList.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.ListRestoreSnapshotJobs(ctx, &datapb.ListRestoreSnapshotJobsRequest{
			CollectionId: 0,
			DbId:         0,
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Empty(t, resp.GetJobs())
		assert.Equal(t, int64(0), capturedDbID)
	})
}

func TestServer_RestoreSnapshot_SourceCollectionID(t *testing.T) {
	t.Run("source_collection_id_passed_correctly", func(t *testing.T) {
		ctx := context.Background()

		var capturedSourceCollectionID int64
		var capturedSnapshotName, capturedTargetCollName, capturedTargetDbName string
		mockRestore := mockey.Mock((*snapshot.Manager).RestoreSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, sourceCollectionID int64, snapshotName, targetCollectionName, targetDbName string, startRestoreLock snapshot.StartRestoreLockFunc, startBroadcaster snapshot.StartBroadcasterFunc, rollback snapshot.RollbackFunc, validateResources snapshot.ValidateResourcesFunc) (int64, error) {
				capturedSourceCollectionID = sourceCollectionID
				capturedSnapshotName = snapshotName
				capturedTargetCollName = targetCollectionName
				capturedTargetDbName = targetDbName
				return 42, nil
			}).Build()
		defer mockRestore.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.RestoreSnapshot(ctx, &datapb.RestoreSnapshotRequest{
			Name:                 "my_snapshot",
			SourceCollectionId:   12345,
			TargetDbName:         "test_db",
			TargetCollectionName: "restored_collection",
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int64(42), resp.GetJobId())
		assert.Equal(t, int64(12345), capturedSourceCollectionID)
		assert.Equal(t, "my_snapshot", capturedSnapshotName)
		assert.Equal(t, "restored_collection", capturedTargetCollName)
		assert.Equal(t, "test_db", capturedTargetDbName)
	})

	t.Run("source_collection_id_zero", func(t *testing.T) {
		ctx := context.Background()

		var capturedSourceCollectionID int64
		mockRestore := mockey.Mock((*snapshot.Manager).RestoreSnapshot).To(
			func(sm *snapshot.Manager, ctx context.Context, sourceCollectionID int64, snapshotName, targetCollectionName, targetDbName string, startRestoreLock snapshot.StartRestoreLockFunc, startBroadcaster snapshot.StartBroadcasterFunc, rollback snapshot.RollbackFunc, validateResources snapshot.ValidateResourcesFunc) (int64, error) {
				capturedSourceCollectionID = sourceCollectionID
				return 99, nil
			}).Build()
		defer mockRestore.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.RestoreSnapshot(ctx, &datapb.RestoreSnapshotRequest{
			Name:                 "my_snapshot",
			SourceCollectionId:   0,
			TargetDbName:         "default",
			TargetCollectionName: "restored_collection",
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int64(99), resp.GetJobId())
		assert.Equal(t, int64(0), capturedSourceCollectionID)
	})
}

func TestServer_RestoreSnapshot_External(t *testing.T) {
	t.Run("missing_snapshot_s3_location", func(t *testing.T) {
		ctx := context.Background()
		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.RestoreSnapshot(ctx, &datapb.RestoreSnapshotRequest{
			External:             true,
			TargetDbName:         "default",
			TargetCollectionName: "restored_collection",
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
		assert.True(t, errors.Is(merr.Error(resp.GetStatus()), merr.ErrParameterInvalid))
	})

	t.Run("delegates_to_external_restore", func(t *testing.T) {
		ctx := context.Background()

		var capturedLocation, capturedTargetCollName, capturedTargetDbName string
		var capturedExternalSpec string
		mockRestore := mockey.Mock((*snapshot.Manager).RestoreExternalSnapshot).To(
			func(
				sm *snapshot.Manager,
				ctx context.Context,
				snapshotS3Location string,
				targetCollectionName string,
				targetDbName string,
				externalSpec string,
				startExternalRestoreLock snapshot.StartExternalRestoreLockFunc,
				startBroadcaster snapshot.StartBroadcasterFunc,
				rollback snapshot.RollbackFunc,
				validateResources snapshot.ValidateResourcesFunc,
			) (int64, error) {
				capturedLocation = snapshotS3Location
				capturedTargetCollName = targetCollectionName
				capturedTargetDbName = targetDbName
				capturedExternalSpec = externalSpec
				return 10001, nil
			}).Build()
		defer mockRestore.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.RestoreSnapshot(ctx, &datapb.RestoreSnapshotRequest{
			External:             true,
			SnapshotS3Location:   "s3://bucket/files/snapshots/meta.json",
			TargetDbName:         "target_db",
			TargetCollectionName: "restored_collection",
			ExternalSpec:         `{"extfs":{"region":"us-west-2"}}`,
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int64(10001), resp.GetJobId())
		assert.Equal(t, "s3://bucket/files/snapshots/meta.json", capturedLocation)
		assert.Equal(t, "restored_collection", capturedTargetCollName)
		assert.Equal(t, "target_db", capturedTargetDbName)
		assert.Equal(t, `{"extfs":{"region":"us-west-2"}}`, capturedExternalSpec)
	})
}

func TestPinSnapshotData(t *testing.T) {
	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		resp, err := server.PinSnapshotData(ctx, &datapb.PinSnapshotDataRequest{
			Name:         "test_snap",
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})

	t.Run("success", func(t *testing.T) {
		ctx := context.Background()

		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
			&meta.CollectionInfo{
				ID:           100,
				DatabaseName: "test_db",
				Schema:       &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil,
		).Build()
		defer mockGetColl.UnPatch()

		mockBroadcaster := &embeddedBroadcastAPI{}
		mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
		defer mockClose.UnPatch()
		mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return mockBroadcaster, nil
			}).Build()
		defer mockBroadcast.UnPatch()

		mockPin := mockey.Mock((*snapshot.Manager).PinSnapshotData).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string, ttlSeconds int64) (int64, error) {
				assert.Equal(t, int64(100), collectionID)
				assert.Equal(t, "test_snap", name)
				return 5001, nil
			}).Build()
		defer mockPin.UnPatch()

		server := &Server{
			handler:         fakeHandler,
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.PinSnapshotData(ctx, &datapb.PinSnapshotDataRequest{
			Name:         "test_snap",
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, int64(5001), resp.GetPinId())
	})

	t.Run("pin_error", func(t *testing.T) {
		ctx := context.Background()

		fakeHandler := &embeddedHandler{}
		mockGetColl := mockey.Mock((*embeddedHandler).GetCollection).Return(
			&meta.CollectionInfo{
				ID:           100,
				DatabaseName: "test_db",
				Schema:       &schemapb.CollectionSchema{Name: "test_coll"},
			}, nil,
		).Build()
		defer mockGetColl.UnPatch()

		mockBroadcaster := &embeddedBroadcastAPI{}
		mockClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
		defer mockClose.UnPatch()
		mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return mockBroadcaster, nil
			}).Build()
		defer mockBroadcast.UnPatch()

		mockPin := mockey.Mock((*snapshot.Manager).PinSnapshotData).To(
			func(sm *snapshot.Manager, ctx context.Context, collectionID int64, name string, ttlSeconds int64) (int64, error) {
				return 0, errors.New("snapshot not found")
			}).Build()
		defer mockPin.UnPatch()

		server := &Server{
			handler:         fakeHandler,
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.PinSnapshotData(ctx, &datapb.PinSnapshotDataRequest{
			Name:         "nonexistent",
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})
}

func TestUnpinSnapshotData(t *testing.T) {
	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		resp, err := server.UnpinSnapshotData(ctx, &datapb.UnpinSnapshotDataRequest{
			PinId: 5001,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
	})

	t.Run("success", func(t *testing.T) {
		ctx := context.Background()

		mockUnpin := mockey.Mock((*snapshot.Manager).UnpinSnapshotData).To(
			func(sm *snapshot.Manager, ctx context.Context, pinID int64) error {
				assert.Equal(t, int64(5001), pinID)
				return nil
			}).Build()
		defer mockUnpin.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.UnpinSnapshotData(ctx, &datapb.UnpinSnapshotDataRequest{
			PinId: 5001,
		})

		assert.NoError(t, err)
		assert.NoError(t, merr.Error(resp))
	})

	t.Run("unpin_error", func(t *testing.T) {
		ctx := context.Background()

		mockUnpin := mockey.Mock((*snapshot.Manager).UnpinSnapshotData).To(
			func(sm *snapshot.Manager, ctx context.Context, pinID int64) error {
				return errors.New("snapshot not pinned")
			}).Build()
		defer mockUnpin.UnPatch()

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.UnpinSnapshotData(ctx, &datapb.UnpinSnapshotDataRequest{
			PinId: 99999,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
	})
}

func TestCommitImport_HappyPath(t *testing.T) {
	ctx := context.Background()

	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:        1001,
			CollectionID: 200,
			State:        internalpb.ImportJobState_Uncommitted,
			AutoCommit:   false,
		},
	}

	importMetaMock := bulkimport.NewMockImportMeta(t)
	// GetJob is called twice: once before lock and once after lock.
	importMetaMock.EXPECT().GetJob(mock.Anything, int64(1001)).Return(job).Times(2)

	server := &Server{
		importMeta:    importMetaMock,
		importJobLock: lock.NewKeyLock[int64](),
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	// Mock broadcastCommitImportMessage to succeed.
	broadcastMock := mockey.Mock((*Server).broadcastCommitImportMessage).
		Return(nil).Build()
	defer broadcastMock.UnPatch()

	resp, err := server.CommitImport(ctx, &datapb.CommitImportRequest{JobId: 1001})
	assert.NoError(t, err)
	assert.True(t, merr.Ok(resp))
}

func TestAbortImport_HappyPath(t *testing.T) {
	ctx := context.Background()

	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:        2001,
			CollectionID: 300,
			State:        internalpb.ImportJobState_Uncommitted,
			AutoCommit:   false,
		},
	}

	importMetaMock := bulkimport.NewMockImportMeta(t)
	importMetaMock.EXPECT().GetJob(mock.Anything, int64(2001)).Return(job).Times(2)

	server := &Server{
		importMeta:    importMetaMock,
		importJobLock: lock.NewKeyLock[int64](),
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	// Mock broadcastRollbackImportMessage to succeed.
	broadcastMock := mockey.Mock((*Server).broadcastRollbackImportMessage).
		Return(nil).Build()
	defer broadcastMock.UnPatch()

	resp, err := server.AbortImport(ctx, &datapb.AbortImportRequest{JobId: 2001})
	assert.NoError(t, err)
	assert.True(t, merr.Ok(resp))
}

func TestAbortImport_UserAbortedJobIsIdempotent(t *testing.T) {
	ctx := context.Background()

	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:      2002,
			State:      internalpb.ImportJobState_Failed,
			Reason:     "aborted by user",
			AutoCommit: false,
		},
	}

	importMetaMock := bulkimport.NewMockImportMeta(t)
	importMetaMock.EXPECT().GetJob(mock.Anything, int64(2002)).Return(job).Once()

	server := &Server{
		importMeta:    importMetaMock,
		importJobLock: lock.NewKeyLock[int64](),
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	resp, err := server.AbortImport(ctx, &datapb.AbortImportRequest{JobId: 2002})
	assert.NoError(t, err)
	assert.True(t, merr.Ok(resp))
}

func TestHandleCommitVchannelRPC(t *testing.T) {
	ctx := context.Background()

	importMetaMock := bulkimport.NewMockImportMeta(t)
	importMetaMock.EXPECT().GetJob(mock.Anything, int64(3001)).Return(&bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 3001}})
	importMetaMock.EXPECT().HandleCommitVchannel(mock.Anything, int64(3001), "vchan-0", mock.AnythingOfType("func() error")).
		RunAndReturn(func(ctx context.Context, jobID int64, vchannel string, callback func() error) error {
			// Execute the callback to verify it works correctly.
			return callback()
		})

	segIDs := []int64{10, 20, 30}
	getSegIDsMock := mockey.Mock(bulkimport.GetImportSegmentIDsByVchannel).
		Return(segIDs).Build()
	defer getSegIDsMock.UnPatch()

	updateSegsMock := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).
		Return(nil).Build()
	defer updateSegsMock.UnPatch()

	server := &Server{
		importMeta: importMetaMock,
		meta:       &meta.Meta{},
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	resp, err := server.HandleCommitVchannel(ctx, &datapb.HandleCommitVchannelRequest{
		JobId:    3001,
		Vchannel: "vchan-0",
	})
	assert.NoError(t, err)
	assert.True(t, merr.Ok(resp))
}

func TestHandleCommitVchannelRPC_MissingJob_PrimaryIsNoOp(t *testing.T) {
	importMeta, _ := bulkimport.NewTestImportMeta(t)
	mockReplicateConfiguration(t, nil)
	server := &Server{importMeta: importMeta}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	// A StreamingNode replaying an old CommitImport after checkGC removed the
	// job must get success, or it retries forever and blocks the pchannel.
	resp, err := server.HandleCommitVchannel(context.Background(), &datapb.HandleCommitVchannelRequest{
		JobId: 13, Vchannel: "vchan-0", CommitTimestamp: 300,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	require.Nil(t, importMeta.GetJob(context.Background(), 13))
}

func TestHandleCommitVchannelRPC_MissingJob_SecondaryRetries(t *testing.T) {
	importMeta, _ := bulkimport.NewTestImportMeta(t)
	mockReplicateConfiguration(t, secondaryReplicateConfiguration())
	server := &Server{importMeta: importMeta}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	resp, err := server.HandleCommitVchannel(context.Background(), &datapb.HandleCommitVchannelRequest{
		JobId: 13, Vchannel: "vchan-0", CommitTimestamp: 300,
	})
	err = merr.CheckRPCCall(resp, err)
	require.Error(t, err)
	require.True(t, errors.Is(err, merr.ErrImportSysFailed))
}

func TestHandleCommitVchannelRPC_StoresCommitTimestamp(t *testing.T) {
	ctx := context.Background()

	importMetaMock := bulkimport.NewMockImportMeta(t)
	importMetaMock.EXPECT().GetJob(mock.Anything, int64(3001)).Return(&bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 3001}})
	importMetaMock.EXPECT().HandleCommitVchannel(mock.Anything, int64(3001), "vchan-0", mock.AnythingOfType("func() error")).
		RunAndReturn(func(ctx context.Context, jobID int64, vchannel string, callback func() error) error {
			return callback()
		})

	segIDs := []int64{10, 20}
	getSegIDsMock := mockey.Mock(bulkimport.GetImportSegmentIDsByVchannel).
		Return(segIDs).Build()
	defer getSegIDsMock.UnPatch()

	segments := meta.NewSegmentsInfo()
	for _, segID := range segIDs {
		segments.SetSegment(segID, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:            segID,
			CollectionID:  100,
			PartitionID:   10,
			InsertChannel: "vchan-0",
			State:         commonpb.SegmentState_Flushed,
			IsImporting:   true,
			Binlogs: []*datapb.FieldBinlog{{
				FieldID: 100,
				Binlogs: []*datapb.Binlog{{
					LogID:       segID,
					TimestampTo: 100,
				}},
			}},
		}})
	}

	server := &Server{
		importMeta: importMetaMock,
		meta: &meta.Meta{
			Catalog:  &datacoordkv.Catalog{MetaKv: meta.NewMetaMemoryKV()},
			Segments: segments,
		},
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	resp, err := server.HandleCommitVchannel(ctx, &datapb.HandleCommitVchannelRequest{
		JobId:           3001,
		Vchannel:        "vchan-0",
		CommitTimestamp: 500,
	})
	assert.NoError(t, err)
	assert.True(t, merr.Ok(resp))
	for _, segID := range segIDs {
		seg := server.meta.GetSegment(ctx, segID)
		require.NotNil(t, seg)
		assert.EqualValues(t, 500, seg.GetCommitTimestamp())
		assert.False(t, seg.GetIsImporting())
	}
}

func TestHandleCommitVchannelRPC_RejectsCommitTimestampBelowBinlogTimestamp(t *testing.T) {
	ctx := context.Background()

	importMetaMock := bulkimport.NewMockImportMeta(t)
	importMetaMock.EXPECT().GetJob(mock.Anything, int64(3001)).Return(&bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 3001}})
	importMetaMock.EXPECT().HandleCommitVchannel(mock.Anything, int64(3001), "vchan-0", mock.AnythingOfType("func() error")).
		RunAndReturn(func(ctx context.Context, jobID int64, vchannel string, callback func() error) error {
			return callback()
		})

	segIDs := []int64{10}
	getSegIDsMock := mockey.Mock(bulkimport.GetImportSegmentIDsByVchannel).
		Return(segIDs).Build()
	defer getSegIDsMock.UnPatch()

	segments := meta.NewSegmentsInfo()
	segments.SetSegment(10, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:            10,
		CollectionID:  100,
		PartitionID:   10,
		InsertChannel: "vchan-0",
		State:         commonpb.SegmentState_Flushed,
		IsImporting:   true,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{
				LogID:       10,
				TimestampTo: 500,
			}},
		}},
	}})

	server := &Server{
		importMeta: importMetaMock,
		meta: &meta.Meta{
			Catalog:  &datacoordkv.Catalog{MetaKv: meta.NewMetaMemoryKV()},
			Segments: segments,
		},
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	resp, err := server.HandleCommitVchannel(ctx, &datapb.HandleCommitVchannelRequest{
		JobId:           3001,
		Vchannel:        "vchan-0",
		CommitTimestamp: 300,
	})
	assert.NoError(t, err)
	assert.False(t, merr.Ok(resp))
	assert.ErrorIs(t, merr.Error(resp), merr.ErrImportSysFailed)

	seg := server.meta.GetSegment(ctx, 10)
	require.NotNil(t, seg)
	assert.EqualValues(t, 0, seg.GetCommitTimestamp())
	assert.True(t, seg.GetIsImporting())
}

func TestAbortImport_FailedSourceBroadcastsRollback(t *testing.T) {
	ctx := context.Background()
	// A source whose own import failed (real reason, not user-aborted) must still be
	// abortable, so the control plane can release the peer cluster's Uncommitted job.
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{
		JobID: 2101, CollectionID: 300,
		State: internalpb.ImportJobState_Failed, Reason: "disk quota exceeded",
	}}
	im := bulkimport.NewMockImportMeta(t)
	im.EXPECT().GetJob(mock.Anything, int64(2101)).Return(job).Times(2)

	server := &Server{importMeta: im, importJobLock: lock.NewKeyLock[int64]()}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	// The broadcast is the assertion of record: a regression that short-circuits
	// AbortImport on a Failed job (returning success without running the action)
	// would skip the rollback and strand the peer, so success alone is not enough.
	rollbackCalls := 0
	var rollbackJobID int64
	bm := mockey.Mock((*Server).broadcastRollbackImportMessage).To(
		func(s *Server, ctx context.Context, job bulkimport.ImportJob) error {
			rollbackCalls++
			rollbackJobID = job.GetJobID()
			return nil
		}).Build()
	defer bm.UnPatch()

	resp, err := server.AbortImport(ctx, &datapb.AbortImportRequest{JobId: 2101})
	assert.NoError(t, err)
	assert.True(t, merr.Ok(resp))
	assert.Equal(t, 1, rollbackCalls)
	assert.Equal(t, int64(2101), rollbackJobID)
}

func TestAbortImport_CompletedRejected(t *testing.T) {
	ctx := context.Background()
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{
		JobID: 2103, State: internalpb.ImportJobState_Completed,
	}}
	im := bulkimport.NewMockImportMeta(t)
	im.EXPECT().GetJob(mock.Anything, int64(2103)).Return(job).Once()

	server := &Server{importMeta: im, importJobLock: lock.NewKeyLock[int64]()}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	resp, err := server.AbortImport(ctx, &datapb.AbortImportRequest{JobId: 2103})
	assert.NoError(t, err)
	assert.False(t, merr.Ok(resp))
}

func TestAbortImport_CommittingRejected(t *testing.T) {
	ctx := context.Background()
	// Committing is mid-commit and cannot be rolled back.
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{
		JobID: 2104, State: internalpb.ImportJobState_Committing,
	}}
	im := bulkimport.NewMockImportMeta(t)
	im.EXPECT().GetJob(mock.Anything, int64(2104)).Return(job).Once()

	server := &Server{importMeta: im, importJobLock: lock.NewKeyLock[int64]()}
	server.stateCode.Store(commonpb.StateCode_Healthy)

	resp, err := server.AbortImport(ctx, &datapb.AbortImportRequest{JobId: 2104})
	assert.NoError(t, err)
	assert.False(t, merr.Ok(resp))
}

func TestGetImportSegmentIDsByVchannel_V3OnlyAcceptedCompletedOutputs(t *testing.T) {
	ctx := context.Background()
	const jobID int64 = 3003

	completed := bulkimport.NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: jobID, TaskId: 41, State: datapb.ImportTaskStateV2_Completed,
		SegmentId: 101,
	}, nil, nil, nil)
	running := bulkimport.NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: jobID, TaskId: 42, State: datapb.ImportTaskStateV2_InProgress,
		SegmentId: 105,
	}, nil, nil, nil)
	importMetaMock := bulkimport.NewMockImportMeta(t)
	tasks := []bulkimport.ImportTask{completed, running}
	importMetaMock.EXPECT().GetTaskByJob(mock.Anything, jobID, mock.Anything).
		RunAndReturn(func(_ context.Context, _ int64, filters ...bulkimport.ImportTaskFilter) []bulkimport.ImportTask {
			return lo.Filter(tasks, func(task bulkimport.ImportTask, _ int) bool {
				for _, filter := range filters {
					if !filter(task) {
						return false
					}
				}
				return true
			})
		})

	segments := meta.NewSegmentsInfo()
	for _, seg := range []*datapb.SegmentInfo{
		{ID: 101, InsertChannel: "vchan-0", State: commonpb.SegmentState_Flushed, NumOfRows: 10, IsImporting: true},
		{ID: 102, InsertChannel: "vchan-0", State: commonpb.SegmentState_Importing, NumOfRows: 0, IsImporting: true},
		{ID: 103, InsertChannel: "vchan-1", State: commonpb.SegmentState_Flushed, NumOfRows: 10, IsImporting: true},
		{ID: 104, InsertChannel: "vchan-0", State: commonpb.SegmentState_Flushed, NumOfRows: 10, IsImporting: false},
		{ID: 105, InsertChannel: "vchan-0", State: commonpb.SegmentState_Flushed, NumOfRows: 10, IsImporting: true},
	} {
		segments.SetSegment(seg.GetID(), &meta.SegmentInfo{SegmentInfo: seg})
	}

	server := &Server{importMeta: importMetaMock, meta: &meta.Meta{Segments: segments}}
	segIDs := bulkimport.GetImportSegmentIDsByVchannel(ctx, server.importMeta, server.meta, jobID, "vchan-0")
	assert.Equal(t, []int64{101}, segIDs)
}

func TestServer_CreateSnapshot_PreparationFailures(t *testing.T) {
	for _, scenario := range []string{"collection_error", "collection_missing", "restoring_before_lock", "lock_error", "restoring_after_lock", "duplicate_after_lock", "broadcast_error"} {
		t.Run(scenario, func(t *testing.T) {
			calls := 0
			lookup := mockey.Mock((*snapshot.Manager).GetSnapshot).To(func(_ *snapshot.Manager, _ context.Context, _ int64, _ string) (*datapb.SnapshotInfo, error) {
				calls++
				if scenario == "duplicate_after_lock" && calls == 2 {
					return &datapb.SnapshotInfo{Name: "backup"}, nil
				}
				return nil, merr.WrapErrSnapshotNotFound("backup", "not found")
			}).Build()
			defer lookup.UnPatch()
			collection := mockey.Mock((*embeddedHandler).GetCollection).To(func(_ *embeddedHandler, _ context.Context, _ int64) (*meta.CollectionInfo, error) {
				if scenario == "collection_error" {
					return nil, merr.ErrServiceNotReady
				}
				if scenario == "collection_missing" {
					return nil, nil
				}
				return &meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "books"}, VChannelNames: []string{"p1_100v0"}}, nil
			}).Build()
			defer collection.UnPatch()
			start := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				if scenario == "lock_error" {
					return nil, merr.ErrServiceNotReady
				}
				return &embeddedBroadcastAPI{}, nil
			}).Build()
			defer start.UnPatch()
			close := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
			defer close.UnPatch()
			exists := mockey.Mock((*meta.EmbeddedBroker).HasCollection).Return(true, nil).Build()
			defer exists.UnPatch()
			broadcastCalled := false
			publish := mockey.Mock((*embeddedBroadcastAPI).Broadcast).To(func(_ *embeddedBroadcastAPI, _ context.Context, _ message.BroadcastMutableMessage) (*types2.BroadcastAppendResult, error) {
				broadcastCalled = true
				return nil, merr.ErrServiceNotReady
			}).Build()
			defer publish.UnPatch()
			restoringChecks := 0
			mt := &meta.Meta{
				Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
				HasActiveCopySegmentJob: func(id int64) bool {
					restoringChecks++
					if id != 100 {
						return false
					}
					return scenario == "restoring_before_lock" || (scenario == "restoring_after_lock" && restoringChecks >= 2)
				},
			}
			server := &Server{meta: mt, snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil), handler: &embeddedHandler{}, broker: &meta.EmbeddedBroker{}}
			server.stateCode.Store(commonpb.StateCode_Healthy)
			status, err := server.CreateSnapshot(context.Background(), &datapb.CreateSnapshotRequest{Name: "backup", CollectionId: 100, Description: "daily"})
			require.NoError(t, err)
			switch scenario {
			case "collection_missing":
				require.ErrorIs(t, merr.Error(status), merr.ErrCollectionNotFound)
			case "duplicate_after_lock":
				require.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
			case "restoring_before_lock", "restoring_after_lock":
				require.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
				require.False(t, broadcastCalled, "CreateSnapshot must reject before broadcasting during an active restore")
			default:
				require.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
			}
		})
	}
}

// Named helper types for mockey interface-method patching. Using named types
// instead of anonymous struct{ Iface } avoids a go1.26 `go vet` printf-pass
// panic in x/tools refactor/satisfy on method expressions of *struct{...}.
type (
	embeddedHandler      struct{ meta.Handler }
	embeddedBroadcastAPI struct{ broadcaster.BroadcastAPI }
)

func TestSnapshotCreateDurationMetrics(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name                string
		collectionID        int64
		state               commonpb.StateCode
		collectionMissing   bool
		hasCollection       bool
		startBroadcastErr   error
		duplicateAfterLock  bool
		broadcastErr        error
		dropDuringBroadcast bool
		dropOnClose         bool
		dropDuringObserve   bool
		wantSuccess         bool
		wantStatus          string
	}{
		{name: "success", collectionID: 47097, state: commonpb.StateCode_Healthy, hasCollection: true, wantSuccess: true, wantStatus: metrics.SuccessLabel},
		{name: "broadcast_failure", collectionID: 47098, state: commonpb.StateCode_Healthy, hasCollection: true, broadcastErr: merr.ErrServiceNotReady, wantStatus: metrics.FailLabel},
		{name: "lock_start_failure", collectionID: 47105, state: commonpb.StateCode_Healthy, hasCollection: true, startBroadcastErr: merr.ErrServiceNotReady, wantStatus: metrics.FailLabel},
		{name: "duplicate_after_lock", collectionID: 47106, state: commonpb.StateCode_Healthy, hasCollection: true, duplicateAfterLock: true},
		{name: "unhealthy", collectionID: 47099, state: commonpb.StateCode_Abnormal},
		{name: "unknown_collection", collectionID: 47100, state: commonpb.StateCode_Healthy, collectionMissing: true},
		{name: "zero_collection", collectionID: 0, state: commonpb.StateCode_Healthy, collectionMissing: true},
		{name: "dropped_before_lock", collectionID: 47101, state: commonpb.StateCode_Healthy, hasCollection: false},
		{name: "drop_before_success_returns", collectionID: 47102, state: commonpb.StateCode_Healthy, hasCollection: true, dropDuringBroadcast: true, wantSuccess: true},
		{name: "drop_before_failure_returns", collectionID: 47103, state: commonpb.StateCode_Healthy, hasCollection: true, dropDuringBroadcast: true, broadcastErr: merr.ErrServiceNotReady},
		{name: "drop_on_close", collectionID: 47104, state: commonpb.StateCode_Healthy, hasCollection: true, dropOnClose: true, wantSuccess: true},
		{name: "drop_during_observe_race", collectionID: 47109, state: commonpb.StateCode_Healthy, hasCollection: true, dropDuringObserve: true, wantSuccess: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metrics.DataCoordSnapshotCreateDuration.Reset()
			t.Cleanup(metrics.DataCoordSnapshotCreateDuration.Reset)
			lookupCalls := 0
			lookup := mockey.Mock((*snapshot.Manager).GetSnapshot).To(func(_ *snapshot.Manager, _ context.Context, _ int64, _ string) (*datapb.SnapshotInfo, error) {
				lookupCalls++
				if tc.duplicateAfterLock && lookupCalls == 2 {
					return &datapb.SnapshotInfo{Name: "backup"}, nil
				}
				return nil, merr.WrapErrSnapshotNotFound("backup", "not found")
			}).Build()
			defer lookup.UnPatch()
			var coll *meta.CollectionInfo
			if !tc.collectionMissing {
				coll = &meta.CollectionInfo{
					ID: tc.collectionID, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "books"}, VChannelNames: []string{"p1_47097v0"},
				}
			}
			collection := mockey.Mock((*embeddedHandler).GetCollection).Return(coll, nil).Build()
			defer collection.UnPatch()
			mt := &meta.Meta{Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()}
			if coll != nil {
				mt.AddCollection(coll)
			}
			server := &Server{
				snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
				handler:         &embeddedHandler{},
				broker:          &meta.EmbeddedBroker{},
				meta:            mt,
			}
			server.stateCode.Store(tc.state)
			exists := mockey.Mock((*meta.EmbeddedBroker).HasCollection).Return(tc.hasCollection, nil).Build()
			defer exists.UnPatch()
			start := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				if tc.startBroadcastErr != nil {
					return nil, tc.startBroadcastErr
				}
				return &embeddedBroadcastAPI{}, nil
			}).Build()
			defer start.UnPatch()
			close := mockey.Mock((*embeddedBroadcastAPI).Close).To(func(_ *embeddedBroadcastAPI) {
				if tc.dropOnClose {
					server.meta.DropCollection(tc.collectionID)
				}
			}).Build()
			defer close.UnPatch()
			publish := mockey.Mock((*embeddedBroadcastAPI).Broadcast).To(func(_ *embeddedBroadcastAPI, _ context.Context, _ message.BroadcastMutableMessage) (*types2.BroadcastAppendResult, error) {
				// Broadcast transfers the resource locks to its task, which can
				// release them and allow collection removal before the RPC returns.
				if tc.dropDuringBroadcast {
					server.meta.DropCollection(tc.collectionID)
				}
				return nil, tc.broadcastErr
			}).Build()
			defer publish.UnPatch()
			if tc.dropDuringObserve {
				// Simulate DropCollection completing after the pre-Observe
				// collectionExists() check passes but before Observe() returns.
				metaLookups := 0
				getColl := mockey.Mock((*meta.Meta).GetCollection).To(func(_ *meta.Meta, id int64) *meta.CollectionInfo {
					metaLookups++
					if metaLookups >= 2 {
						return nil
					}
					return &meta.CollectionInfo{ID: id}
				}).Build()
				defer getColl.UnPatch()
			}
			before := time.Now()
			status, err := server.CreateSnapshot(context.Background(), &datapb.CreateSnapshotRequest{Name: "backup", CollectionId: tc.collectionID})
			elapsed := time.Since(before).Seconds()
			require.NoError(t, err)
			require.Equal(t, tc.wantSuccess, merr.Ok(status))
			registry := prometheus.NewRegistry()
			registry.MustRegister(metrics.DataCoordSnapshotCreateDuration)
			families, err := registry.Gather()
			require.NoError(t, err)
			if tc.wantStatus == "" {
				require.Empty(t, families, "invalid, duplicate, or removed collections must not leave metric series")
				return
			}
			require.Len(t, families, 1)
			require.Len(t, families[0].GetMetric(), 1, "must emit only the actual outcome series without zero-count phantom series")
			sample := families[0].GetMetric()[0]
			labels := make(map[string]string)
			for _, label := range sample.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			require.Equal(t, strconv.FormatInt(tc.collectionID, 10), labels["collection_id"])
			require.Equal(t, tc.wantStatus, labels["status"])
			require.EqualValues(t, 1, sample.GetHistogram().GetSampleCount())
			require.Positive(t, sample.GetHistogram().GetSampleSum())
			require.LessOrEqual(t, sample.GetHistogram().GetSampleSum(), elapsed)
		})
	}
}
