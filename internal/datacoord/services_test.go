package datacoord

import (
	"context"
	"fmt"
	"math/rand"
	"path"
	"strconv"
	"strings"
	"sync"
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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/externalrefresh"
	"github.com/milvus-io/milvus/internal/datacoord/gc"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	mocks2 "github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/mocks/mock_storage"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_balancer"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/rootcoord"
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
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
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
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type ServerSuite struct {
	suite.Suite

	testServer   *Server
	mockMixCoord *mocks2.MixCoord
}

func TestPackQueryViewCollectionIndexInfosUsesDeterministicOrder(t *testing.T) {
	indexes := []*model.Index{
		{CollectionID: 1, FieldID: 103, IndexID: 30, IndexName: "third"},
		{CollectionID: 1, FieldID: 101, IndexID: 10, IndexName: "first"},
		{CollectionID: 1, FieldID: 102, IndexID: 20, IndexName: "second"},
	}

	infos := packQueryViewCollectionIndexInfos(indexes)

	require.Equal(t, []int64{10, 20, 30}, lo.Map(infos, func(info *indexpb.IndexInfo, _ int) int64 {
		return info.GetIndexID()
	}))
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
	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 0, VChannelNames: []string{"ch1"}})
	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 1})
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
	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 0, VChannelNames: []string{"missing-cp-channel"}})

	resp, err := s.testServer.GetFlushState(context.TODO(), &datapb.GetFlushStateRequest{FlushTs: 13})
	s.NoError(err)
	s.EqualValues(&milvuspb.GetFlushStateResponse{
		Status:  merr.Success(),
		Flushed: false,
	}, resp)
}

func (s *ServerSuite) TestGetFlushState_BySegment() {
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
	s.ErrorIs(merr.Error(resp), merr.ErrChannelMisrouted)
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

func (s *ServerSuite) TestSaveBinlogPathRetriesDataViewPublication() {
	ctx := context.Background()
	seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             10,
		CollectionID:   100,
		PartitionID:    10,
		InsertChannel:  "ch1",
		State:          commonpb.SegmentState_Growing,
		Level:          datapb.SegmentLevel_L1,
		NumOfRows:      50,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath("files/insert_log/100/10/10", 1),
		DmlPosition:    &msgpb.MsgPosition{ChannelName: "ch1", Timestamp: 2},
	})
	require.NoError(s.T(), s.testServer.meta.AddSegment(ctx, seg))

	// Flush always takes the atomic-publish path (no sort-compaction gating
	// since the M1 fix): with the default EnableSortCompaction=true the same
	// txn also marks the segment invisible, yet the DataView snapshot must
	// still be published (streaming_version advances unconditionally). This
	// test therefore runs under the default config.
	catalog := datacoordkv.NewCatalog(meta.NewMetaMemoryKV(), "")
	manager := dataview.NewManager(catalog, nil)
	_, err := manager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 100,
		VChannels:    []string{"ch1"},
	})
	require.NoError(s.T(), err)
	s.testServer.dataViewManager = manager

	// The composite flush publish writes the DataView key through
	// catalog.Update (its DataViewEntry branch), not Catalog.SaveDataView, so
	// inject the failure at the catalog txn layer the flush actually uses.
	// The failure is retried inside UpdateSegmentsInfoAndDataView: the
	// composite write is an idempotent KV overwrite, so a transient catalog
	// error converges within the same SaveBinlogPaths call instead of
	// surfacing to the caller (caller-side retry of SaveBinlogPaths would not
	// be idempotent).
	publishErr := merr.WrapErrServiceUnavailable("injected DataView publication failure")
	updateMock := mockey.Mock((*datacoordkv.Catalog).Update).
		Return(mockey.Sequence(publishErr).Then(nil)).Build()
	defer updateMock.UnPatch()

	req := &datapb.SaveBinlogPathsRequest{
		Base:            &commonpb.MsgBase{Timestamp: uint64(time.Now().Unix())},
		SegmentID:       10,
		CollectionID:    999,
		PartitionID:     999,
		Channel:         "ch1",
		Flushed:         true,
		SegLevel:        datapb.SegmentLevel_L1,
		WithFullBinlogs: true,
		StorageVersion:  storage.StorageV3,
		ManifestPath:    packed.MarshalManifestPath("files/insert_log/100/10/10", 2),
		Stats: &datapb.Statistics{FieldLogicalSizes: &datapb.FieldLogicalSizes{
			Version: 1, RowCount: 100,
			Fields: map[int64]*datapb.FieldLogicalSize{101: {}},
		}},
		Field2BinlogPaths: []*datapb.FieldBinlog{{
			FieldID: 1,
			Binlogs: []*datapb.Binlog{{LogID: 1}},
		}},
		CheckPoints: []*datapb.CheckPoint{{SegmentID: 10, NumOfRows: 100, Position: &msgpb.MsgPosition{
			ChannelName: "ch1",
			MsgID:       []byte{1, 2, 3},
			Timestamp:   3,
		}}},
	}
	stale := proto.CloneOf(req)
	stale.CheckPoints[0].Position.Timestamp = 1
	staleResp, err := s.testServer.SaveBinlogPaths(ctx, stale)
	require.NoError(s.T(), err)
	require.ErrorIs(s.T(), merr.Error(staleResp), merr.ErrServiceUnavailable)
	require.Equal(s.T(), commonpb.SegmentState_Growing, s.testServer.meta.GetSegment(ctx, 10).GetState())
	before, err := manager.Latest(ctx, 100)
	require.NoError(s.T(), err)
	_, present := before.Stats(10)
	require.False(s.T(), present)
	before.Deref()
	// The first catalog.Update attempt fails (injected) and the in-function
	// retry converges on the second attempt, all within this single call:
	// the caller sees success, the segment is Flushed (and, under the
	// default sort-compaction config, marked invisible) and the DataView
	// snapshot is published atomically - flush advances streaming_version
	// regardless of the invisible marker.
	resp, err := s.testServer.SaveBinlogPaths(ctx, req)
	require.NoError(s.T(), err)
	require.True(s.T(), merr.Ok(resp))
	flushed := s.testServer.meta.GetSegment(ctx, 10)
	require.Equal(s.T(), commonpb.SegmentState_Flushed, flushed.GetState())
	require.True(s.T(), flushed.GetIsInvisible())
	ref, err := manager.Latest(ctx, 100)
	require.NoError(s.T(), err)
	require.NotNil(s.T(), ref)
	defer ref.Deref()
	partition := ref.DataView().GetShards()[0].GetPartitions()[0]
	require.Equal(s.T(), int64(10), partition.GetPartitionId())
	require.Equal(s.T(), []int64{10}, partition.GetSegmentIds())
	// The DataView stats RowNum must match the meta.SegmentInfo row count this txn
	// commits: the meta value was 50 (stale growing-side count), the
	// checkpoint commits 100, so Stats must surface 100 - not the stale
	// pre-txn meta value.
	stat, ok := ref.Stats(10)
	require.True(s.T(), ok)
	require.Equal(s.T(), int64(100), stat.RowNum)
	require.Equal(s.T(), int64(100), flushed.GetNumOfRows())
	updateMock.UnPatch()

	// A second identical flush (idempotent replay of an already-flushed
	// segment): SegmentMeta short-circuits (updatePack == nil), but the
	// DataView snapshot must still be persisted so the flush path never
	// depends on an unrelated recompute for convergence.
	resp, err = s.testServer.SaveBinlogPaths(ctx, req)
	require.NoError(s.T(), err)
	require.True(s.T(), merr.Ok(resp))
	ref, err = manager.Latest(ctx, 100)
	require.NoError(s.T(), err)
	require.NotNil(s.T(), ref)
	partition = ref.DataView().GetShards()[0].GetPartitions()[0]
	require.Equal(s.T(), []int64{10}, partition.GetSegmentIds())
	require.Nil(s.T(), flushed.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
	req.Stats.FieldLogicalSizes.Fields[101].PayloadBytes = 1      //nolint:staticcheck
	resp, err = s.testServer.SaveBinlogPaths(ctx, req)
	require.NoError(s.T(), err)
	require.True(s.T(), merr.Ok(resp))
	require.Nil(s.T(), s.testServer.meta.GetSegment(ctx, 10).GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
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
	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 0, VChannelNames: []string{"ch1"}})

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
			TransformStartAfterTimetick: 10,
			ID:                          segID,
			InsertChannel:               "ch1",
			State:                       state,
			Level:                       datapb.SegmentLevel_L1,
			NumOfRows:                   numOfRows,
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
				GrowingTransformStartAfterTimetick: 10,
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
		ID:            0,
		VChannelNames: []string{"ch1"},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, DataType: schemapb.DataType_Text},
			},
		},
	})

	addSegment := func(segmentID int64, state commonpb.SegmentState, storageVersion int64) {
		err := s.testServer.meta.AddSegment(context.TODO(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			TransformStartAfterTimetick: 10,
			ID:                          segmentID,
			CollectionID:                0,
			PartitionID:                 1,
			InsertChannel:               "ch1",
			State:                       state,
			Level:                       datapb.SegmentLevel_L1,
			NumOfRows:                   1,
			StorageVersion:              storageVersion,
		}))
		s.Require().NoError(err)
	}

	saveBinlog := func(segmentID int64, flushed bool, storageVersion int64, binlogs []*datapb.FieldBinlog) *commonpb.Status {
		resp, err := s.testServer.SaveBinlogPaths(context.Background(), &datapb.SaveBinlogPathsRequest{
			GrowingTransformStartAfterTimetick: 10,
			Base:                               &commonpb.MsgBase{Timestamp: uint64(time.Now().Unix())},
			SegmentID:                          segmentID,
			CollectionID:                       0,
			PartitionID:                        1,
			Channel:                            "ch1",
			SegLevel:                           datapb.SegmentLevel_L1,
			Flushed:                            flushed,
			StorageVersion:                     storageVersion,
			Field2BinlogPaths:                  binlogs,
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

func (s *ServerSuite) TestSaveBinlogPath_EmptyTextSegmentRetirement() {
	ctx := context.Background()
	s.testServer.meta.AddCollection(&meta.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, DataType: schemapb.DataType_Text},
		}},
	})
	s.Require().NoError(s.testServer.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 10, CollectionID: 100, PartitionID: 1, InsertChannel: "ch1",
		State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
	})))
	manager := dataview.NewManager(datacoordkv.NewCatalog(meta.NewMetaMemoryKV(), ""), nil)
	_, err := manager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 100, VChannels: []string{"ch1"},
	})
	s.Require().NoError(err)
	s.testServer.dataViewManager = manager
	before, err := manager.Latest(ctx, 100)
	s.Require().NoError(err)
	defer before.Deref()
	req := &datapb.SaveBinlogPathsRequest{
		Base: &commonpb.MsgBase{}, SegmentID: 10, CollectionID: 100, PartitionID: 1, Channel: "ch1",
		SegLevel: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		Flushed: true, Dropped: true, WithFullBinlogs: true,
	}
	for range 2 {
		// Replaying a lost response must return the same explicit retirement.
		resp, err := s.testServer.SaveBinlogPaths(ctx, req)
		s.Require().NoError(err)
		s.Require().NoError(merr.Error(resp))
		version, err := dataview.ParseFlushResult(resp)
		s.Require().NoError(err)
		s.Nil(version)
	}
	retired := s.testServer.meta.GetSegment(ctx, 10)
	s.Equal(commonpb.SegmentState_Dropped, retired.GetState())
	s.Empty(retired.GetManifestPath())
	s.Empty(retired.GetBinlogs())
	s.Nil(retired.GetSealedAtDataVersion())
	after, err := manager.Latest(ctx, 100)
	s.Require().NoError(err)
	defer after.Deref()
	s.Equal(before.DataView(), after.DataView(), "empty retirement must not publish DataView")
}

func (s *ServerSuite) TestSaveBinlogPath_L0Segment() {
	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 0})

	seg := s.testServer.meta.GetHealthySegment(context.TODO(), 1)
	s.Require().Nil(seg)
	ctx := context.Background()
	startPosition := &msgpb.MsgPosition{ChannelName: "ch1", Timestamp: 100}
	resp, err := s.testServer.SaveBinlogPaths(ctx, &datapb.SaveBinlogPathsRequest{
		Base: &commonpb.MsgBase{
			Timestamp: uint64(time.Now().Unix()),
		},
		SegmentID:    1,
		PartitionID:  1,
		CollectionID: 0,
		SegLevel:     datapb.SegmentLevel_L0,
		Channel:      "ch1",
		StartPositions: []*datapb.SegmentStartPosition{
			{SegmentID: 1, StartPosition: startPosition},
		},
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
	s.True(proto.Equal(startPosition, seg.GetStartPosition()))

	// Check the catalog too: keeping the boundary only in memory would lose
	// the L0 delete retention boundary after coordinator recovery.
	persisted, err := metastore.ListSegments(ctx, s.testServer.meta.Catalog, 0, "")
	s.Require().NoError(err)
	s.Require().Len(persisted, 1)
	s.True(proto.Equal(startPosition, persisted[0].GetStartPosition()))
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

func (s *ServerSuite) TestSaveBinlogPath_FlushedSegmentStaysInvisibleBeforeSortCompaction() {
	paramtable.Get().Save(Params.DataCoordCfg.EnableSortCompaction.Key, "true")
	s.T().Cleanup(func() {
		paramtable.Get().Reset(Params.DataCoordCfg.EnableSortCompaction.Key)
	})

	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 100, VChannelNames: []string{"ch-1"}})
	seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		TransformStartAfterTimetick: 10,
		ID:                          10,
		CollectionID:                100,
		PartitionID:                 20,
		InsertChannel:               "ch-1",
		State:                       commonpb.SegmentState_Growing,
		Level:                       datapb.SegmentLevel_L1,
	})
	s.Require().NoError(s.testServer.meta.AddSegment(context.Background(), seg))

	status, err := s.testServer.SaveBinlogPaths(context.Background(), &datapb.SaveBinlogPathsRequest{
		GrowingTransformStartAfterTimetick: 10,
		SegmentID:                          10,
		CollectionID:                       100,
		PartitionID:                        20,
		Channel:                            "ch-1",
		SegLevel:                           datapb.SegmentLevel_L1,
		Field2BinlogPaths: []*datapb.FieldBinlog{{
			FieldID: 1,
			Binlogs: []*datapb.Binlog{{
				LogPath:    "/by-dev/insert_log/100/20/10/1/1",
				EntriesNum: 1,
			}},
		}},
		Field2StatslogPaths: []*datapb.FieldBinlog{{
			FieldID: 1,
			Binlogs: []*datapb.Binlog{{
				LogPath:    "/by-dev/stats_log/100/20/10/1/2",
				EntriesNum: 1,
			}},
		}},
		CheckPoints: []*datapb.CheckPoint{{
			SegmentID: 10,
			NumOfRows: 1,
		}},
		Flushed: true,
	})
	s.Require().NoError(err)
	s.Require().NoError(merr.Error(status))

	flushed := s.testServer.meta.GetSegment(context.Background(), 10)
	s.Require().NotNil(flushed)
	s.Equal(commonpb.SegmentState_Flushed, flushed.GetState())
	// SegmentMeta keeps its original persistence semantics: with sort
	// compaction enabled the flushed Segment stays invisible until its sorted
	// output replaces it, even though OnFlush has already published it into
	// the DataView (see data_view.md TODO).
	s.True(flushed.GetIsInvisible())
}

func (s *ServerSuite) TestBootstrapDataViews() {
	ctx := context.Background()
	// a Collection that predates DataView management: no persisted snapshot,
	// the bootstrap seeds the initial (1,0,0) from SegmentMeta
	s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 100, VChannelNames: []string{"ch-1"}})
	s.Require().NoError(s.testServer.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            1,
		CollectionID:  100,
		PartitionID:   10,
		InsertChannel: "ch-1",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
	})))
	// a growing Segment and a Flushed L0 Segment are not loadable seeds
	s.Require().NoError(s.testServer.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            2,
		CollectionID:  100,
		PartitionID:   10,
		InsertChannel: "ch-1",
		State:         commonpb.SegmentState_Growing,
		Level:         datapb.SegmentLevel_L1,
	})))
	s.Require().NoError(s.testServer.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            3,
		CollectionID:  100,
		PartitionID:   10,
		InsertChannel: "ch-1",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L0,
	})))

	// RecoverManager performs the whole recovery pass at construction:
	// persisted snapshots (none here) plus a reconciliation of every
	// recoverable live Collection against the loadable SegmentMeta projection.
	// The declared vchannel skeleton (collectionVChannels) seeds empty shards
	// for channels without loadable segments.
	recoverDataViews := func() {
		catalog := datacoordkv.NewCatalog(meta.NewMetaMemoryKV(), "")
		collectionIDs := lo.Map(s.testServer.meta.GetCollections(), func(c *meta.CollectionInfo, _ int) int64 { return c.ID })
		collectionVChannels := lo.SliceToMap(s.testServer.meta.GetCollections(), func(c *meta.CollectionInfo) (int64, []string) {
			return c.ID, c.VChannelNames
		})
		var err error
		s.testServer.dataViewManager, err = dataview.RecoverManager(ctx, catalog,
			func(_ context.Context, _ int64) (bool, error) { return true, nil },
			s.testServer.meta.LoadableProjection, collectionIDs, collectionVChannels)
		s.Require().NoError(err)
		s.testServer.meta.DataViewManager = s.testServer.dataViewManager
	}
	recoverDataViews()

	ref, err := s.testServer.dataViewManager.Latest(ctx, 100)
	s.Require().NoError(err)
	defer ref.Deref()
	s.Equal(int64(1), ref.Version().GetStreamingVersion())
	s.Equal(int64(0), ref.Version().GetCompactVersion())
	s.Require().Len(ref.DataView().GetShards(), 1)
	shard := ref.DataView().GetShards()[0]
	s.Equal("ch-1", shard.GetVchannel())
	s.Require().Len(shard.GetPartitions(), 1)
	s.Equal([]int64{1}, shard.GetPartitions()[0].GetSegmentIds())

	// idempotent on re-run (the initMeta retry re-executes the recovery pass)
	recoverDataViews()
	ref2, err := s.testServer.dataViewManager.Latest(ctx, 100)
	s.Require().NoError(err)
	defer ref2.Deref()
	s.Equal(ref.Version().String(), ref2.Version().String())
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

	// Flush always goes through the local flush broadcast; the collection
	// lookup happens after the broadcaster is acquired.
	bc := &embeddedBroadcastAPI{}
	patchLock := mockey.Mock((*ddl.Callbacks).StartLocalFlushBroadcast).Return(bc, nil).Build()
	defer patchLock.UnPatch()
	patchClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
	defer patchClose.UnPatch()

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

func (s *ServerSuite) TestFlush_StartBroadcastFailed() {
	patchLock := mockey.Mock((*ddl.Callbacks).StartLocalFlushBroadcast).
		Return(nil, merr.WrapErrServiceUnavailable("mock")).Build()
	defer patchLock.UnPatch()

	resp, err := s.testServer.Flush(context.TODO(), &datapb.FlushRequest{CollectionID: 0})
	s.NoError(err)
	s.ErrorIs(merr.Error(resp.GetStatus()), merr.ErrServiceUnavailable)
}

// AssignSegmentID belonged to the pre-streaming write path. The RPC is still
// registered, and reports that it is no longer implemented.
func (s *ServerSuite) TestAssignSegmentID() {
	req := &datapb.AssignSegmentIDRequest{
		SegmentIDRequests: []*datapb.SegmentIDRequest{{
			Count:        1000,
			ChannelName:  "channel0",
			CollectionID: 100,
			PartitionID:  0,
		}},
	}

	s.Run("unimplemented", func() {
		s.testServer.meta.AddCollection(&meta.CollectionInfo{ID: 100, Schema: meta.NewTestSchema()})

		resp, err := s.testServer.AssignSegmentID(context.TODO(), req)
		s.NoError(err)
		s.ErrorIs(merr.Error(resp.GetStatus()), merr.ErrServiceUnimplemented)
		s.Empty(resp.GetSegIDAssignments())
		// No segment is allocated for the request.
		s.Empty(s.testServer.meta.GetSegmentsOfCollection(context.TODO(), 100))
	})

	s.Run("with closed server", func() {
		s.TearDownTest()

		resp, err := s.testServer.AssignSegmentID(context.Background(), req)
		s.NoError(err)
		s.ErrorIs(merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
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

	// Collections are read from RootCoord's meta, so the RPC has nothing to
	// refresh and must not write the collection it names.
	t.Run("does not touch collections", func(t *testing.T) {
		ms := metacache.NewMetaStore(nil)
		existing := &meta.CollectionInfo{ID: 1, Partitions: []int64{10}}
		ms.PutCollection(existing)
		s := &Server{meta: &meta.Meta{MetaStore: ms}}
		s.stateCode.Store(commonpb.StateCode_Healthy)

		for _, id := range []int64{1, 2} {
			resp, err := s.BroadcastAlteredCollection(context.Background(), &datapb.AlterCollectionRequest{
				CollectionID: id,
				PartitionIDs: []int64{10, 11},
				Properties:   []*commonpb.KeyValuePair{{Key: "k", Value: "v"}},
			})
			assert.NoError(t, merr.CheckRPCCall(resp, err))
		}
		assert.Same(t, existing, s.meta.GetCollection(1))
		assert.Nil(t, s.meta.GetCollection(2))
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
		catalog := mocks.NewGenericCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		m.Catalog = catalog
		m.MetaStore = metacache.NewMetaStore(catalog)

		// The partition still has a segment.
		m.MetaStore.PutSegment(&datapb.SegmentInfo{ID: 1, CollectionID: 100, PartitionID: 10000})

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
		svr.meta.AddCollection(&meta.CollectionInfo{
			ID:            0,
			Schema:        meta.NewTestSchema(),
			VChannelNames: []string{"vchan1"},
		})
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
			Schema:        meta.NewTestSchema(),
			VChannelNames: []string{"vchan1"},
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
			ID:            0,
			Schema:        meta.NewTestSchema(),
			VChannelNames: []string{"vchan1"},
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
			Schema:        meta.NewTestSchema(),
			VChannelNames: []string{"vchan1"},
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
		// Native Flush carries the WAL-proven frontier.
		seg.TransformStartAfterTimetick = 10
		binlogReq.GrowingTransformStartAfterTimetick = 10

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
			Schema:        meta.NewTestSchema(),
			VChannelNames: []string{"vchan1"},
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
		seg.TransformStartAfterTimetick = 10
		binlogReq.GrowingTransformStartAfterTimetick = 10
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
			ID:            0,
			Schema:        meta.NewTestSchema(),
			VChannelNames: []string{"vchan1"},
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
			ID:            0,
			Schema:        meta.NewTestSchema(),
			VChannelNames: []string{"vchan1"},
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
			ID:            0,
			Schema:        meta.NewTestSchema(),
			VChannelNames: []string{"vchan1"},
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
			ID:            0,
			Schema:        meta.NewTestSchema(),
			VChannelNames: []string{"vchan1"},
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
			store := metacache.NewMetaStore(nil)
			svr := &Server{
				ctx: ctx,
				meta: &meta.Meta{
					Segments:    meta.NewSegmentsInfo(store),
					MetaStore:   store,
					ChannelSync: meta.NewChannelSync(),
				},
				domainMetas: domainMetas{partitionStatsMeta: &partitionstats.PartitionStatsMeta{}},
			}
			store.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{channelName: checkpoint})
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
		catalog := mocks.NewGenericCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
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
		catalog := mocks.NewGenericCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)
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
		assert.Equal(t, int64(0), resp.GetLogicalWriteBytes())

		// Read the job once per request, including the per-task progress projection.
		store := metacache.NewMetaStore(nil)
		s.meta = &meta.Meta{Ctx: ctx, Segments: meta.NewSegmentsInfo(store), MetaStore: store}
		for _, version := range []internalpb.ImportVersion{internalpb.ImportVersion_ImportVersionV2, internalpb.ImportVersion_ImportVersionV3} {
			states := []internalpb.ImportJobState{
				internalpb.ImportJobState_Pending, internalpb.ImportJobState_PreImporting,
				internalpb.ImportJobState_AssigningIDRange, internalpb.ImportJobState_Importing,
				internalpb.ImportJobState_IndexBuilding, internalpb.ImportJobState_Uncommitted,
				internalpb.ImportJobState_Committing, internalpb.ImportJobState_Failed, internalpb.ImportJobState_Completed,
			}
			if version == internalpb.ImportVersion_ImportVersionV3 {
				states = append(states, internalpb.ImportJobState_Resharding, internalpb.ImportJobState_Planning)
			} else {
				states = append(states, internalpb.ImportJobState_Sorting)
			}
			for _, state := range states {
				t.Run(version.String()+"/"+state.String(), func(t *testing.T) {
					job := &bulkimport.Job{ImportJob: &datapb.ImportJob{
						JobID: 100, CollectionID: 42, Version: version, State: state, LogicalWriteBytes: 54321,
					}}
					imports := bulkimport.NewMockImportMeta(t)
					imports.EXPECT().GetJob(mock.Anything, int64(100)).Return(job).Once()
					imports.EXPECT().GetTaskByJob(mock.Anything, int64(100), mock.Anything).Return(nil).Maybe()
					s.importMeta = imports
					resp, err := s.GetImportProgress(ctx, &internalpb.GetImportProgressRequest{JobID: "100"})
					require.NoError(t, err)
					require.Zero(t, resp.GetStatus().GetCode())
					if state == internalpb.ImportJobState_Completed {
						require.Equal(t, state, resp.GetState())
						require.Equal(t, int64(54321), resp.GetLogicalWriteBytes())
					} else {
						require.Zero(t, resp.GetLogicalWriteBytes())
					}
				})
			}
		}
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
		catalog := mocks.NewGenericCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.PreImportTaskType)).Return(nil)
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
	store := metacache.NewMetaStore(nil)
	s.meta = &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
	}
	s.meta.Segments.SetSegment(1, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                   1,
		CollectionID:         0,
		PartitionID:          0,
		State:                commonpb.SegmentState_Growing,
		IsCreatedByStreaming: false,
	}))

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
	ms := metacache.NewMetaStore(nil)
	// Create a mock allocator that will be replaced by mockey
	mockAlloc := &allocator.MockAllocator{}
	mockBroker := &broker.MockBroker{}

	server := &Server{
		allocator: mockAlloc,
		broker:    mockBroker,
		meta: &meta.Meta{
			MetaStore: ms,
			Segments:  meta.NewSegmentsInfo(ms),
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
			require.Equal(t, message.BroadcastAckModeSyncUp, msg.BroadcastHeader().AckMode, "FlushAll must wait for consuming-side completion")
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
		t.Cleanup(broadcast.ResetBroadcaster)

		// Register mock balancer for balance.GetWithContext in StartUnreplicableBroadcastWithResourceKeys
		b := mock_balancer.NewMockBalancer(t)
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

func TestServer_GetFlushAllState(t *testing.T) {
	t.Run("server not healthy", func(t *testing.T) {
		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)
		resp, err := server.GetFlushAllState(context.Background(), &milvuspb.GetFlushAllStateRequest{})
		require.NoError(t, err)
		require.Error(t, merr.Error(resp.GetStatus()))
		require.False(t, resp.GetFlushed())
	})

	for _, tc := range []struct {
		name string
		req  *milvuspb.GetFlushAllStateRequest
	}{
		{"legacy maximum timestamp", &milvuspb.GetFlushAllStateRequest{FlushAllTs: 101}},
		{"per-channel timestamps", &milvuspb.GetFlushAllStateRequest{FlushAllTss: map[string]uint64{"p0": 100, "p1": 101}}},
		{"empty request", &milvuspb.GetFlushAllStateRequest{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// No broker or metadata: completion must not depend on enumerating
			// collections or on the independently reported channel checkpoints.
			server := &Server{}
			server.stateCode.Store(commonpb.StateCode_Healthy)
			resp, err := server.GetFlushAllState(context.Background(), tc.req)
			require.NoError(t, merr.CheckRPCCall(resp, err))
			require.True(t, resp.GetFlushed())
		})
	}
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

	for _, checkpoint := range []struct {
		name string
		ts   uint64
	}{
		{name: "missing checkpoint"},
		{name: "lagging checkpoint", ts: flushTs - 1},
		{name: "caught up checkpoint", ts: flushTs},
	} {
		t.Run(checkpoint.name, func(t *testing.T) {
			s := &Server{}
			s.stateCode.Store(commonpb.StateCode_Healthy)
			mt, err := meta.NewMemoryMeta(t)
			require.NoError(t, err)
			s.meta = mt

			if checkpoint.ts != 0 {
				require.NoError(t, mt.UpdateChannelCheckpoint(ctx, channelName, &msgpb.MsgPosition{
					ChannelName: channelName,
					MsgID:       []byte{1},
					Timestamp:   checkpoint.ts,
				}))
			}

			segments := []struct {
				channel string
				ts      uint64
				state   commonpb.SegmentState
			}{
				{channelName, flushTs - 1, commonpb.SegmentState_Dropped},
				{channelName, flushTs, commonpb.SegmentState_Dropped},
				{channelName, flushTs + 1, commonpb.SegmentState_Flushed},
				{"other-channel", flushTs - 1, commonpb.SegmentState_Flushed},
			}
			for i, seg := range segments {
				require.NoError(t, mt.AddSegment(ctx, &meta.SegmentInfo{
					SegmentInfo: &datapb.SegmentInfo{
						ID:            int64(i + 1),
						CollectionID:  collectionID,
						InsertChannel: seg.channel,
						State:         commonpb.SegmentState_Flushed,
						DmlPosition:   &msgpb.MsgPosition{Timestamp: seg.ts},
					},
				}))
			}

			// The broadcast Acks already guarantee persistence; a missing or
			// lagging recovery checkpoint must not delay the metadata mutation.
			ctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			require.NoError(t, s.DropSegmentsByTime(ctx, collectionID, map[string]uint64{channelName: flushTs}))
			for i, seg := range segments {
				actual := mt.GetSegment(ctx, int64(i+1))
				require.NotNil(t, actual)
				assert.Equal(t, seg.state, actual.GetState())
			}
		})
	}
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

// --- Test rollbackRestoreSnapshot ---
// Note: The actual DropCollection RPC is tested in internal/datacoord/broker/coordinator_broker_test.go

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

// --- Test DropSnapshot ---

func TestServer_DropSnapshotUsesLockedGeneration(t *testing.T) {
	for _, scenario := range []string{"recreated", "lookup_error", "collection_error", "missing_collection", "lock_error", "broadcast_error"} {
		t.Run(scenario, func(t *testing.T) {
			locked := false
			defer mockey.Mock((*snapshot.Manager).GetSnapshot).To(func(_ *snapshot.Manager, _ context.Context, id int64, name string) (*datapb.SnapshotInfo, error) {
				if !locked {
					return &datapb.SnapshotInfo{Id: 10, CollectionId: id, Name: name}, nil
				}
				if scenario == "lookup_error" {
					return nil, merr.ErrServiceNotReady
				}
				return &datapb.SnapshotInfo{Id: 11, CollectionId: id, Name: name}, nil
			}).Build().UnPatch()
			defer mockey.Mock((*embeddedHandler).GetCollection).To(func(_ *embeddedHandler, _ context.Context, id int64) (*meta.CollectionInfo, error) {
				switch scenario {
				case "collection_error":
					return nil, merr.ErrServiceNotReady
				case "missing_collection":
					return nil, nil
				}
				return &meta.CollectionInfo{ID: id, DatabaseName: "db", Schema: &schemapb.CollectionSchema{Name: "books"}}, nil
			}).Build().UnPatch()
			defer mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				require.ElementsMatch(t, []message.ResourceKey{
					message.NewSharedDBNameResourceKey("db"),
					message.NewExclusiveCollectionNameResourceKey("db", "books"),
					message.NewExclusiveSnapshotNameResourceKey(100, "cut"),
				}, keys)
				if scenario == "lock_error" {
					return nil, merr.ErrServiceNotReady
				}
				locked = true
				return &embeddedBroadcastAPI{}, nil
			}).Build().UnPatch()
			defer mockey.Mock((*embeddedBroadcastAPI).Close).To(func(_ *embeddedBroadcastAPI) { locked = false }).Build().UnPatch()
			pins := mockey.Mock((*snapshot.Manager).HasActivePins).To(func(_ *snapshot.Manager, _ context.Context, _ int64, _ string) (bool, error) {
				require.True(t, locked)
				return false, nil
			}).Build()
			defer pins.UnPatch()
			send := mockey.Mock((*embeddedBroadcastAPI).Broadcast).To(func(_ *embeddedBroadcastAPI, _ context.Context, msg message.BroadcastMutableMessage) (*types2.BroadcastAppendResult, error) {
				require.True(t, locked)
				require.Equal(t, 1, pins.Times())
				require.False(t, msg.IsUnreplicable())
				header := message.MustAsBroadcastDropSnapshotMessageV2(msg).Header()
				require.EqualValues(t, 11, header.GetSnapshotId())
				require.EqualValues(t, 100, header.GetCollectionId())
				require.Equal(t, "cut", header.GetName())
				if scenario == "broadcast_error" {
					return nil, merr.ErrServiceNotReady
				}
				return &types2.BroadcastAppendResult{}, nil
			}).Build()
			defer send.UnPatch()
			server := &Server{handler: &embeddedHandler{}, snapshotManager: &snapshot.Manager{}}
			server.stateCode.Store(commonpb.StateCode_Healthy)
			status, err := server.DropSnapshot(t.Context(), &datapb.DropSnapshotRequest{CollectionId: 100, Name: "cut"})
			require.NoError(t, err)
			require.False(t, locked)
			require.Equal(t, scenario == "recreated" || scenario == "broadcast_error", send.Times() == 1)
			switch scenario {
			case "recreated":
				require.NoError(t, merr.Error(status))
			case "missing_collection":
				require.ErrorIs(t, merr.Error(status), merr.ErrCollectionNotFound)
			default:
				require.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
			}
		})
	}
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

// --- Test DescribeSnapshot ---

func TestServerDescribeSnapshotInfoOnlyDoesNotReadPayload(t *testing.T) {
	paramtable.Init()
	const objectKey = "files/snapshots/100/metadata/1.json"
	info := &datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "small", S3Location: objectKey}
	get := mockey.Mock((*snapshot.Manager).GetSnapshot).Return(info, nil).Build()
	defer get.UnPatch()
	read := mockey.Mock((*snapshot.Manager).DescribeSnapshot).
		Return(nil, merr.WrapErrServiceInternalMsg("snapshot payload read is unavailable")).Build()
	defer read.UnPatch()
	uri := mockey.Mock(snapshotstorage.BuildInstanceSnapshotURI).Return("https://example.test/"+objectKey, nil).Build()
	defer uri.UnPatch()
	server := &Server{snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil)}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	response, err := server.DescribeSnapshot(context.Background(), &datapb.DescribeSnapshotRequest{
		CollectionId: 100, Name: "small", IncludeCollectionInfo: false,
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(response.GetStatus()))
	require.Equal(t, int64(1), response.GetSnapshotInfo().GetId())
	require.Nil(t, response.GetCollectionInfo())
	require.Empty(t, response.GetIndexInfos())
	require.Equal(t, objectKey, info.GetS3Location(), "API URI formatting must not mutate cached info")
}

func TestServerDescribeMetaKVDoesNotExposeFrozenLocation(t *testing.T) {
	paramtable.Init()
	flag := &paramtable.Get().DataCoordCfg.SnapshotMaterializeOnDescribe
	require.NoError(t, paramtable.Get().Save(flag.Key, "false"))
	t.Cleanup(func() { _ = paramtable.Get().Reset(flag.Key) })
	for _, includeCollection := range []bool{false, true} {
		t.Run(fmt.Sprintf("include_collection_%v", includeCollection), func(t *testing.T) {
			info := &datapb.SnapshotInfo{
				Id: 1, CollectionId: 100, Name: "small",
				StorageMode: datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV,
			}
			defer mockey.Mock((*snapshot.Manager).GetSnapshot).Return(info, nil).Build().UnPatch()
			frozen := proto.Clone(info).(*datapb.SnapshotInfo)
			frozen.StorageMode = datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage
			frozen.S3Location = "files/snapshots/100/metadata/1.json"
			data := &snapshotstorage.SnapshotData{SnapshotInfo: frozen, Collection: &datapb.CollectionDescription{}}
			defer mockey.Mock((*snapshot.Manager).DescribeSnapshot).Return(data, nil).Build().UnPatch()
			formatCalls := 0
			defer mockey.Mock(snapshotstorage.BuildInstanceSnapshotURI).To(func(*objectstorage.Config, string) (string, error) {
				formatCalls++
				return "unpublished", nil
			}).Build().UnPatch()
			server := &Server{snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil)}
			server.stateCode.Store(commonpb.StateCode_Healthy)
			response, err := server.DescribeSnapshot(t.Context(), &datapb.DescribeSnapshotRequest{
				CollectionId: 100, Name: "small", IncludeCollectionInfo: includeCollection,
			})
			require.NoError(t, err)
			require.NoError(t, merr.Error(response.GetStatus()))
			require.Empty(t, response.GetSnapshotInfo().GetS3Location())
			require.Zero(t, formatCalls, "an internal frozen key is not a published object URI")
			require.Equal(t, "files/snapshots/100/metadata/1.json", frozen.GetS3Location())
		})
	}
}

func TestServer_DescribeSnapshot(t *testing.T) {
	catalogInfo := mockey.Mock((*snapshot.Manager).GetSnapshot).To(func(_ *snapshot.Manager, _ context.Context, _ int64, name string) (*datapb.SnapshotInfo, error) {
		if name == "non_existent_snapshot" {
			return nil, merr.WrapErrSnapshotNotFound(name)
		}
		if name == "invalid_snapshot" {
			return nil, nil
		}
		return &datapb.SnapshotInfo{Name: name, CollectionId: 100, S3Location: "files/snapshots/100/metadata/1.json"}, nil
	}).Build()
	defer catalogInfo.UnPatch()

	t.Run("server_not_healthy", func(t *testing.T) {
		ctx := context.Background()

		server := &Server{}
		server.stateCode.Store(commonpb.StateCode_Abnormal)

		resp, err := server.DescribeSnapshot(ctx, &datapb.DescribeSnapshotRequest{
			Name: "test_snapshot", IncludeCollectionInfo: true,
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
			Name: "non_existent_snapshot", IncludeCollectionInfo: true,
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
			Name: "test_snapshot", IncludeCollectionInfo: true,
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

		resp, err := server.DescribeSnapshot(ctx, &datapb.DescribeSnapshotRequest{Name: "invalid_snapshot", IncludeCollectionInfo: true})

		require.NoError(t, err)
		assert.Error(t, merr.Error(resp.GetStatus()))
	})
}

// --- Test ListSnapshots ---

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

// --- Test RestoreSnapshot ---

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

		m := meta.NewMetaWithCollections(&meta.CollectionInfo{
			ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "source"},
		})
		server := &Server{meta: m, snapshotManager: &snapshot.Manager{CollectionRestorer: &rootcoord.Core{}}}
		defer mockey.Mock((*rootcoord.Core).CheckRestoreTargetAbsent).Return(nil).Build().UnPatch()
		defer mockey.Mock((*snapshot.SnapshotMeta).GetSnapshot).Return(nil, merr.WrapErrSnapshotNotFound("non_existent_snapshot")).Build().UnPatch()
		defer mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(&meta.CaptureBroadcastAPI{}, nil).Build().UnPatch()
		server.stateCode.Store(commonpb.StateCode_Healthy)
		server.ddl = newDDLCallbacks(server)

		resp, err := server.RestoreSnapshot(ctx, &datapb.RestoreSnapshotRequest{
			Name:                 "non_existent_snapshot",
			SourceCollectionId:   100,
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

// --- Test CreateSnapshot additional cases ---

func snapshotTestAllocator(t *testing.T) allocator.Allocator {
	t.Helper()
	type snapshotAllocator struct{ allocator.Allocator }
	alloc := mockey.Mock((*snapshotAllocator).AllocID).Return(int64(7001), nil).Build()
	t.Cleanup(func() { alloc.UnPatch() })
	return &snapshotAllocator{}
}

func TestServer_CreateSnapshotBarrierBroadcast(t *testing.T) {
	ctx := context.Background()
	patch := mockey.Mock((*snapshot.Manager).GetSnapshot).
		Return(nil, merr.WrapErrSnapshotNotFound("snap", "not found")).Build()
	defer patch.UnPatch()
	patchCollection := mockey.Mock((*embeddedHandler).GetCollection).Return(&meta.CollectionInfo{
		ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "collection"},
		VChannelNames: []string{"p1_100v0", "p2_100v1"},
	}, nil).Build()
	defer patchCollection.UnPatch()
	patchStart := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		require.ElementsMatch(t, []message.ResourceKey{
			message.NewSharedDBNameResourceKey("default"),
			message.NewExclusiveCollectionNameResourceKey("default", "collection"),
			message.NewExclusiveSnapshotNameResourceKey(100, "snap"),
		}, keys)
		return &embeddedBroadcastAPI{}, nil
	}).Build()
	defer patchStart.UnPatch()
	patchClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
	defer patchClose.UnPatch()
	called := false
	patchBroadcast := mockey.Mock((*embeddedBroadcastAPI).Broadcast).To(
		func(_ *embeddedBroadcastAPI, _ context.Context, msg message.BroadcastMutableMessage) (*types2.BroadcastAppendResult, error) {
			called = true
			require.Equal(t, message.MessageTypeCreateSnapshot, msg.MessageType())
			require.Equal(t, message.BroadcastAckModeBarrier, msg.BroadcastHeader().AckMode)
			require.False(t, msg.IsUnreplicable())
			require.EqualValues(t, 7001, message.MustAsBroadcastCreateSnapshotMessageV2(msg).Header().GetSnapshotId())
			// Broadcaster adds CChannel after receiving the caller's data channels.
			require.ElementsMatch(t, []string{"p1_100v0", "p2_100v1"}, msg.BroadcastHeader().VChannels)
			return &types2.BroadcastAppendResult{}, nil
		}).Build()
	defer patchBroadcast.UnPatch()
	server := &Server{
		allocator:       snapshotTestAllocator(t),
		snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
		handler:         &embeddedHandler{},
		meta:            meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "collection"}}),
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	resp, err := server.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{Name: "snap", CollectionId: 100})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp))
	require.True(t, called)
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

		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
			handler:         fakeHandler,
			meta:            meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "test_collection"}}),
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

		// The handler still resolved the collection before the lock; the view
		// now shows it Dropping.
		server := &Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil),
			handler:         fakeHandler,
			meta: meta.NewMetaWithCollections(&meta.CollectionInfo{
				ID: 100, State: etcdpb.CollectionState_CollectionDropping,
			}),
		}
		server.stateCode.Store(commonpb.StateCode_Healthy)

		resp, err := server.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{
			Name:         "race_snapshot",
			CollectionId: 100,
		})

		assert.NoError(t, err)
		assert.Error(t, merr.Error(resp))
		assert.True(t, errors.Is(merr.Error(resp), merr.ErrCollectionNotFound))
		assert.False(t, broadcastCalled, "CreateSnapshot must not broadcast after DropCollection wins the lock race")
	})
}

// --- Test PinSnapshotData ---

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

// --- Test CommitBackfillResult ---

func TestServer_CommitBackfillResult(t *testing.T) {
	// Small helper to build a minimal Server with a healthy state and a
	// chunk manager that always returns the supplied JSON bytes.
	newServerForCommit := func(t *testing.T, m *meta.Meta, b broker.Broker, jsonBytes []byte) *Server {
		cm := mock_storage.NewMockChunkManager(t)
		cm.EXPECT().Size(mock.Anything, mock.Anything).Return(int64(len(jsonBytes)), nil).Maybe()
		cm.EXPECT().Read(mock.Anything, mock.Anything).Return(jsonBytes, nil).Maybe()
		m.ChunkManager = cm
		if m.GetCollection(100) == nil {
			// CommitBackfillResult reads the collection before classification;
			// tests that do not set up the view get collection 100 without a
			// schema, which skips field validation.
			m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default"})
		}
		s := &Server{
			meta:   m,
			broker: b,
		}
		s.stateCode.Store(commonpb.StateCode_Healthy)
		return s
	}

	// onCollectionRead runs fn with the 1-based count of each collection read
	// CommitBackfillResult makes (the fast-fail read, then the re-check before
	// each commit batch), so a test can interleave a change between them.
	onCollectionRead := func(fn func(call int)) func() {
		calls := 0
		patch := mockey.Mock((*meta.Meta).GetCollectionOrNotFound).To(
			func(m *meta.Meta, collectionID UniqueID) (*meta.CollectionInfo, error) {
				calls++
				fn(calls)
				return m.GetCollection(collectionID), nil
			}).Build()
		return func() { patch.UnPatch() }
	}

	// captureManifestCommits intercepts meta.CommitSegmentManifests so tests can
	// assert the exact commit units the backfill handler builds, instead of
	// inspecting broadcast payloads.
	captureManifestCommits := func(t *testing.T) (*[]meta.SegmentManifestCommit, func()) {
		var captured []meta.SegmentManifestCommit
		patch := mockey.Mock((*meta.Meta).CommitSegmentManifests).To(
			func(_ *meta.Meta, _ context.Context, commits []meta.SegmentManifestCommit, _ ...meta.UpdateOperator) error {
				captured = append(captured, commits...)
				return nil
			}).Build()
		return &captured, func() { patch.UnPatch() }
	}

	// captureSingleManifestCommit intercepts meta.CommitSegmentManifest (the
	// per-segment commit) for replace-of-indexed-field entries, which the
	// handler routes through the single-commit path because it can retract
	// SegmentIndex records atomically with the manifest pointer.
	captureSingleManifestCommit := func(t *testing.T) (*[]meta.SegmentManifestCommit, func()) {
		var captured []meta.SegmentManifestCommit
		patch := mockey.Mock((*meta.Meta).CommitSegmentManifest).To(
			func(_ *meta.Meta, _ context.Context, commit meta.SegmentManifestCommit) error {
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
		m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "test_collection"}})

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
			assert.Equal(t, meta.ManifestMutationNoop, c.Mutation.Type)
			assert.Equal(t, "", c.ExpectedManifest)
			_, ver, err := packed.UnmarshalManifestPath(c.Mutation.ManifestPath)
			require.NoError(t, err)
			assert.Greater(t, ver, int64(0))
		}
	})

	t.Run("v3_prepared_revision_does_not_read_manifests", func(t *testing.T) {
		ctx := t.Context()
		mt, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		const summarizedBase = "/seg/1001"
		const markerOnlyBase = "/seg/1002"
		summary := &datapb.SegmentIndexSummary{IndexId: 1, FieldId: 2, BuildId: 3, HasArtifact: true}
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1001, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(summarizedBase, 1),
			ManifestHasIndex: true, IndexSummaries: []*datapb.SegmentIndexSummary{summary},
		})))
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1002, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(markerOnlyBase, 1),
			ManifestHasIndex: true,
		})))

		var reads atomic.Int32
		defer mockey.Mock(packed.GetManifestIndexInfosAsync).To(
			func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
				reads.Add(1)
				return nil, merr.ErrStorage
			}).Build().UnPatch()
		defer mockey.Mock(packed.ReadManifestColumnGroups).To(
			func(string, *indexpb.StorageConfig) ([]packed.ColumnGroupEntry, error) {
				reads.Add(1)
				return nil, merr.ErrStorage
			}).Build().UnPatch()

		// One result carries a source fence. The other uses the original unfenced form.
		const resultJSON = `{"success":true,"collectionId":100,"segments":{
			"1001":{"sourceVersion":1,"version":2,"outputPath":"x"},
			"1002":{"version":3,"outputPath":"x"}
		}}`
		server := newServerForCommit(t, mt, broker.NewMockBroker(t), []byte(resultJSON))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{ResultPath: "s3a://bkt/result.json"})
		require.NoError(t, err)
		require.Zero(t, reads.Load())
		require.NoError(t, merr.Error(resp.GetStatus()))
		require.EqualValues(t, 2, resp.GetCommittedSegments())
		require.Zero(t, resp.GetFailedSegments())
		summarized := mt.GetSegment(ctx, 1001)
		require.Equal(t, packed.MarshalManifestPath(summarizedBase, 2), summarized.GetManifestPath())
		require.True(t, summarized.GetManifestHasIndex())
		require.Len(t, summarized.GetIndexSummaries(), 1)
		require.True(t, proto.Equal(summary, summarized.GetIndexSummaries()[0]))
		markerOnly := mt.GetSegment(ctx, 1002)
		require.Equal(t, packed.MarshalManifestPath(markerOnlyBase, 3), markerOnly.GetManifestPath())
		require.True(t, markerOnly.GetManifestHasIndex())
		require.Empty(t, markerOnly.GetIndexSummaries())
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

	// Successful commits notify reconciliation through the metadata primitives.
	// The handler must not add a second notification after a V3 commit.
	t.Run("v3_commit_recomputes_data_view", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 903, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3, NumOfRows: 1,
			ManifestPath: packed.MarshalManifestPath("/seg/903", 1), FieldLogicalSizesManifest: packed.MarshalManifestPath("/seg/903", 1),
			Stats: &datapb.Statistics{FieldLogicalSizes: &datapb.FieldLogicalSizes{Version: 1, RowCount: 1, Fields: map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 9}}}},
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "903": {"version": 12, "sourceVersion": 1, "rowCount": 1, "outputPath": "x", "manifestPaths": []}
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		var recomputeCalls int
		patch := mockey.Mock((*meta.Meta).RecomputeDataView).To(
			func(_ *meta.Meta, _ context.Context, _ int64) {
				recomputeCalls++
			}).Build()
		defer patch.UnPatch()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())
		assert.Equal(t, 1, recomputeCalls, "a V3 commit must recompute the DataView")
		assert.Nil(t, m.GetSegment(ctx, 903).GetStats().GetFieldLogicalSizes())
	})

	// V2 metadata updates use the same notification path. Reconciliation of an
	// unchanged membership/manifest projection does not publish a new DataVersion.
	t.Run("v2_commit_notifies_data_view_reconciliation", func(t *testing.T) {
		ctx := context.Background()
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 202, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV2,
		}})
		jsonStr := `{
          "success": true,
          "collectionId": 100,
          "segments": {
            "202": {
              "version": -1,
              "rowCount": 100,
              "outputPath": "s3a://bkt/seg/202",
              "manifestPaths": ["s3a://bkt/seg/202/100/7"],
              "storage_version": 2,
              "column_groups": [
                {"field_ids":[100], "binlog_files":["s3a://bkt/seg/202/100/7"], "row_count": 100}
              ]
            }
          }
        }`
		mockBroker := broker.NewMockBroker(t)
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		var recomputeCalls int
		patch := mockey.Mock((*meta.Meta).RecomputeDataView).To(
			func(_ *meta.Meta, _ context.Context, _ int64) {
				recomputeCalls++
			}).Build()
		defer patch.UnPatch()

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bucket/result.json",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())
		assert.Equal(t, 1, recomputeCalls, "a V2 metadata commit must notify reconciliation")
	})

	t.Run("schema_unavailable_is_retriable", func(t *testing.T) {
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default"})
		result := `{"success":true,"collectionId":100,"schemaVersion":0,"segments":{"501":{"version":10}}}`
		server := newServerForCommit(t, m, broker.NewMockBroker(t), []byte(result))

		resp, err := server.CommitBackfillResult(context.Background(), &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/result.json",
		})
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnavailable)
		assert.True(t, resp.GetStatus().GetRetriable())
		assert.Zero(t, resp.GetCommittedSegments())
		assert.Equal(t, int32(1), resp.GetFailedSegments())
	})

	// Schema-version fence: a result computed against a schema version that no
	// longer matches the collection's current schema version must be rejected
	// as a whole (no broadcast), with every segment reported failed.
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
		m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "c", Version: 5}})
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
		m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "c", Version: 5}})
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
		assert.Equal(t, meta.ManifestMutationNoop, (*captured)[0].Mutation.Type)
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
		m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "c", Version: 0}})
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		unpatchRead := onCollectionRead(func(call int) {
			if call == 2 {
				m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "c", Version: 1}})
			}
		})
		defer unpatchRead()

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
		m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "c", Version: 9}})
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
	// (each holding the writer locks of at most maxBackfillCommitBatch
	// segments) instead of one unbounded call, so a big result cannot block
	// flush/compaction meta writes for the whole commit.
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

	t.Run("v3_measured_replace_replays_after_null_count_pruning", func(t *testing.T) {
		ctx := t.Context()
		root := t.TempDir()
		setSegmentChangeTestParam(t, &Params.CommonCfg.StorageType, "local")
		setSegmentChangeTestParam(t, &Params.LocalStorageCfg.Path, root)
		base := path.Join(root, "seg804")
		original, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), meta.CreateStorageConfig(), &packed.ManifestUpdates{ColumnGroups: []packed.ColumnGroupEntry{{
			Columns: []string{"105"}, Format: "parquet", Files: []packed.ColumnGroupFileEntry{{Path: path.Join(base, "_data", "old.parquet"), EndIndex: 10}},
		}}})
		require.NoError(t, err)
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddCollection(&meta.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{Version: 7, Fields: []*schemapb.FieldSchema{
			{FieldID: 105, Name: "v", DataType: schemapb.DataType_FloatVector},
		}}})
		require.NoError(t, m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 804, CollectionID: 100, State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3, NumOfRows: 10, ManifestPath: original,
			Stats: &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 400, LoadResource: &datapb.LoadResourceStatistics{
				ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 7, FieldIds: []int64{105}, MemorySize: 400}},
			}},
		}}))
		result := fmt.Sprintf(`{"success":true,"collectionId":100,"schemaVersion":7,"statsContractVersion":1,"segments":{"804":{"rowCount":10,
            "ops":[{"type":"replace","columns":["105"],"format":"parquet","files":[{"path":%[1]q,"endIndex":10}]}],
            "writeStats":{"baseVersion":1,"groups":[{"fieldIds":[105],"format":"parquet","files":[{"path":%[1]q,"endIndex":10,"memorySize":800,"fields":{"105":{"nullCount":0}}}]}]}}}}`, path.Join(base, "_data", "new.parquet"))
		server := newServerForCommit(t, m, nil, []byte(result))
		req := &datapb.CommitBackfillResultRequest{ResultPath: "result.json"}
		resp, err := server.CommitBackfillResult(ctx, req)
		require.NoError(t, err)
		require.EqualValues(t, 1, resp.GetCommittedSegments(), "%v", resp.GetSegmentStatuses())
		seg := m.GetSegment(ctx, 804)
		published := seg.GetManifestPath()
		require.NotEqual(t, original, published)
		require.NotContains(t, seg.GetStats().GetNullCounts(), int64(105))
		resp, err = server.CommitBackfillResult(ctx, req)
		require.NoError(t, err)
		require.EqualValues(t, 1, resp.GetCommittedSegments(), "%v", resp.GetSegmentStatuses())
		seg = m.GetSegment(ctx, 804)
		require.Equal(t, published, seg.GetManifestPath())
		require.EqualValues(t, 800, seg.GetStats().GetInsertBinlogSize())
		require.Equal(t, []string{"parquet"}, seg.GetStats().GetFormats())

		invalid := strings.Replace(result, `"nullCount":0`, `"nullCount":1`, 1)
		resp, err = newServerForCommit(t, m, nil, []byte(invalid)).CommitBackfillResult(ctx, req)
		require.NoError(t, err)
		require.EqualValues(t, 1, resp.GetFailedSegments())
		require.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "non-nullable backfill field 105 reports null rows")
	})

	t.Run("v3_replace_without_write_stats_invalidates_only_replaced_counts", func(t *testing.T) {
		ctx := t.Context()
		root := t.TempDir()
		setSegmentChangeTestParam(t, &Params.CommonCfg.StorageType, "local")
		setSegmentChangeTestParam(t, &Params.LocalStorageCfg.Path, root)
		base := path.Join(root, "seg805")
		data := path.Join(base, "_data")
		seed := &packed.ManifestUpdates{}
		for _, col := range []string{"103", "104", "105"} {
			seed.ColumnGroups = append(seed.ColumnGroups, packed.ColumnGroupEntry{
				Columns: []string{col}, Format: "parquet",
				Files: []packed.ColumnGroupFileEntry{{Path: path.Join(data, col+".parquet"), EndIndex: 250000}},
			})
		}
		manifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), meta.CreateStorageConfig(), seed)
		require.NoError(t, err)
		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		schema := &schemapb.CollectionSchema{Version: 7, Fields: []*schemapb.FieldSchema{
			{FieldID: 103, DataType: schemapb.DataType_FloatVector, Nullable: true},
			{FieldID: 104, DataType: schemapb.DataType_ArrayOfVector, ElementNullable: true},
			{FieldID: 105, DataType: schemapb.DataType_ArrayOfVector, ElementNullable: true},
		}}
		m.AddCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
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
			server := newServerForCommit(t, m, nil, []byte(result))
			resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{ResultPath: "result.json"})
			require.NoError(t, err)
			require.EqualValues(t, 1, resp.GetCommittedSegments(), "%v", resp.GetSegmentStatuses())
			seg := m.GetSegment(ctx, 805)
			persisted, err := metastore.ListSegments(ctx, m.Catalog, 100, "")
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
		setSegmentChangeTestParam(t, &Params.CommonCfg.StorageType, "local")
		setSegmentChangeTestParam(t, &Params.LocalStorageCfg.Path, localRoot)
		base := path.Join(localRoot, "seg803")
		manifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), meta.CreateStorageConfig(), &packed.ManifestUpdates{ColumnGroups: []packed.ColumnGroupEntry{{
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
		m.AddCollection(&meta.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{Version: 0, Fields: []*schemapb.FieldSchema{{FieldID: 105, Name: "v", DataType: schemapb.DataType_FloatVector, Nullable: true}}}})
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
		server := newServerForCommit(t, m, nil, []byte(result))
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
				require.Empty(t, dm.IndexMeta.GetSegmentIndexSummaries(100, 803))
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
				require.Len(t, dm.IndexMeta.GetSegmentIndexSummaries(100, 803), 1)
			}
		}
		persisted, err := metastore.ListSegments(ctx, m.Catalog, 100, "")
		require.NoError(t, err)
		require.Len(t, persisted, 1)
		require.Equal(t, published, persisted[0].GetManifestPath())
		require.Equal(t, map[int64]int64{105: 0}, persisted[0].GetStats().GetNullCounts())
		require.EqualValues(t, 55200000, persisted[0].GetStats().GetInsertBinlogSize())
		require.Len(t, persisted[0].GetStats().GetLoadResource().GetColumnGroups(), 2)

		conflicting := strings.Replace(result, `"nullCount":0`, `"nullCount":1`, 1)
		server = newServerForCommit(t, m, nil, []byte(conflicting))
		resp, err := server.CommitBackfillResult(ctx, req)
		require.NoError(t, err)
		require.EqualValues(t, 1, resp.GetFailedSegments())
		require.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "replayed backfill statistics")
		require.Equal(t, published, m.GetSegment(ctx, 803).GetManifestPath())
		require.Equal(t, map[int64]int64{105: 0}, m.GetSegment(ctx, 803).GetStats().GetNullCounts())
		// A replace based on revision 1 cannot overwrite a concurrently added target.
		stale := strings.NewReplacer(`"type":"add"`, `"type":"replace"`, "vec.parquet", "stale.parquet").Replace(result)
		server = newServerForCommit(t, m, nil, []byte(stale))
		resp, err = server.CommitBackfillResult(ctx, req)
		require.NoError(t, err)
		require.EqualValues(t, 1, resp.GetFailedSegments())
		require.Contains(t, resp.GetSegmentStatuses()[0].GetReason(), "stale segment manifest")
		require.Equal(t, published, m.GetSegment(ctx, 803).GetManifestPath())
		require.Empty(t, notifications)
	})

	t.Run("v3_legacy_delta_backfill_without_write_stats_triggers_format_compaction_and_converges", func(t *testing.T) {
		ctx := t.Context()
		root := t.TempDir()
		setSegmentChangeTestParam(t, &Params.CommonCfg.StorageType, "local")
		setSegmentChangeTestParam(t, &Params.LocalStorageCfg.Path, root)
		setSegmentChangeTestParam(t, &Params.DataCoordCfg.StorageVersionCompactionEnabled, "false")
		setSegmentChangeTestParam(t, &Params.DataCoordCfg.StorageFormatCompactionEnabled, "true")
		setSegmentChangeTestParam(t, &Params.CommonCfg.UseLoonFFI, "true")
		setSegmentChangeTestParam(t, &Params.DataNodeCfg.StorageFormat, "vortex")

		base := path.Join(root, "seg806")
		data := path.Join(base, "_data")
		manifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), meta.CreateStorageConfig(), &packed.ManifestUpdates{
			ColumnGroups: []packed.ColumnGroupEntry{{
				Columns: []string{"101"}, Format: "vortex",
				Files: []packed.ColumnGroupFileEntry{{Path: path.Join(data, "base.vortex"), EndIndex: 1000}},
			}},
		})
		require.NoError(t, err)

		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		coll := &meta.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{Version: 7, Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 105, Name: "v", DataType: schemapb.DataType_FloatVector, Nullable: true},
		}}}
		m.AddCollection(coll)
		require.NoError(t, m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 806, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1",
			Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3, NumOfRows: 1000, ManifestPath: manifest,
			Stats: &datapb.Statistics{
				InsertBinlogCount: 1,
				InsertBinlogSize:  4096,
				Formats:           []string{"vortex"},
			},
		}}))

		// StatsContractVersion == 0 add-column backfill without WriteStats adds a parquet group.
		result := fmt.Sprintf(`{"success":true,"collectionId":100,"schemaVersion":7,"segments":{"806":{"rowCount":1000,"ops":[
			{"type":"add","columns":["105"],"format":"parquet","files":[{"path":%q,"endIndex":1000}]}
		]}}}`, path.Join(data, "col105.parquet"))
		server := newServerForCommit(t, m, nil, []byte(result))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{ResultPath: "result.json"})
		require.NoError(t, err)
		require.EqualValues(t, 1, resp.GetCommittedSegments(), "%v", resp.GetSegmentStatuses())

		persisted, err := metastore.ListSegments(ctx, m.Catalog, 100, "")
		require.NoError(t, err)
		require.Len(t, persisted, 1)
		require.NotEqual(t, manifest, persisted[0].GetManifestPath())
		require.Empty(t, persisted[0].GetBinlogs())
		require.Equal(t, []string{storage.FormatUnknown, "vortex"}, persisted[0].GetStats().GetFormats())

		// Reload persisted segment into a fresh MetaStore (Binlogs == nil) and run policy Round 1.
		reloadedStore := metacache.NewMetaStore(nil)
		reloadedStore.PutCollection(coll)
		reloadedSegs := meta.NewSegmentsInfo(reloadedStore)
		reloadedSegs.SetSegment(806, meta.NewSegmentInfo(persisted[0]))
		require.Empty(t, reloadedSegs.GetSegment(806).GetBinlogs())

		reloadedMeta := &meta.Meta{Segments: reloadedSegs, MetaStore: reloadedStore}
		mockAlloc := allocator.NewMockAllocator(t)
		mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(9001), nil).Once()
		mockHandler := meta.NewNMockHandler(t)
		mockHandler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(coll, nil)
		mockVersionMgr := index.NewMockVersionManager(t)
		upgradePolicy := policy.NewStorageVersionUpgradePolicy(reloadedMeta, mockAlloc, mockHandler, mockVersionMgr)

		views, err := upgradePolicy.TriggerOneCollection(ctx, 100, 10)
		require.NoError(t, err)
		require.Len(t, views, 1)
		mixView, ok := views[0].(*policy.MixSegmentView)
		require.True(t, ok)
		require.Equal(t, int64(806), mixView.GetSegmentsView()[0].ID)

		// Round 2: format compaction replaces 806 with pure-vortex segment 807 whose Binlogs are cleared by metacache.
		reloadedSegs.DropSegment(806)
		reloadedSegs.SetSegment(807, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 807, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1",
			Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3, NumOfRows: 1000,
			ManifestPath: packed.MarshalManifestPath(path.Join(root, "seg807"), 1),
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{101}, Format: "vortex", Binlogs: []*datapb.Binlog{{MemorySize: 4096, EntriesNum: 1000}}},
				{FieldID: 105, ChildFields: []int64{105}, Format: "vortex", Binlogs: []*datapb.Binlog{{MemorySize: 8192, EntriesNum: 1000}}},
			},
		}))
		require.Empty(t, reloadedSegs.GetSegment(807).GetBinlogs())
		require.Equal(t, []string{"vortex"}, reloadedSegs.GetSegment(807).GetStats().GetFormats())

		views, err = upgradePolicy.TriggerOneCollection(ctx, 100, 10)
		require.NoError(t, err)
		require.Empty(t, views)
	})

	t.Run("v3_unmeasured_pure_replace_backfill_triggers_format_compaction_and_converges", func(t *testing.T) {
		ctx := t.Context()
		root := t.TempDir()
		setSegmentChangeTestParam(t, &Params.CommonCfg.StorageType, "local")
		setSegmentChangeTestParam(t, &Params.LocalStorageCfg.Path, root)
		setSegmentChangeTestParam(t, &Params.DataCoordCfg.StorageVersionCompactionEnabled, "false")
		setSegmentChangeTestParam(t, &Params.DataCoordCfg.StorageFormatCompactionEnabled, "true")
		setSegmentChangeTestParam(t, &Params.CommonCfg.UseLoonFFI, "true")
		setSegmentChangeTestParam(t, &Params.DataNodeCfg.StorageFormat, "vortex")

		base := path.Join(root, "seg810")
		data := path.Join(base, "_data")
		manifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), meta.CreateStorageConfig(), &packed.ManifestUpdates{
			ColumnGroups: []packed.ColumnGroupEntry{
				{
					Columns: []string{"101"}, Format: "vortex",
					Files: []packed.ColumnGroupFileEntry{{Path: path.Join(data, "pk.vortex"), EndIndex: 1000}},
				},
				{
					Columns: []string{"105"}, Format: "vortex",
					Files: []packed.ColumnGroupFileEntry{{Path: path.Join(data, "old105.vortex"), EndIndex: 1000}},
				},
			},
		})
		require.NoError(t, err)

		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		coll := &meta.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{Version: 7, Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 105, Name: "v", DataType: schemapb.DataType_FloatVector, Nullable: true},
		}}}
		m.AddCollection(coll)
		require.NoError(t, m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 810, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1",
			Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3, NumOfRows: 1000, ManifestPath: manifest,
			Stats: &datapb.Statistics{
				InsertBinlogCount: 2,
				InsertBinlogSize:  8192,
				Formats:           []string{"vortex"},
			},
		}}))

		// Pure column replace without added columns or WriteStats routes through single-segment CommitSegmentManifest.
		result := fmt.Sprintf(`{"success":true,"collectionId":100,"schemaVersion":7,"segments":{"810":{"rowCount":1000,"ops":[
			{"type":"replace","columns":["105"],"format":"parquet","files":[{"path":%q,"endIndex":1000}]}
		]}}}`, path.Join(data, "new105.parquet"))
		server := newServerForCommit(t, m, nil, []byte(result))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{ResultPath: "result.json"})
		require.NoError(t, err)
		require.EqualValues(t, 1, resp.GetCommittedSegments(), "%v", resp.GetSegmentStatuses())

		// Reload through real meta.NewMeta + MetaStore.LoadFromCatalog (Binlogs == nil).
		recovered, err := meta.NewMeta(ctx, m.Catalog, nil, meta.NewMetaStoreWithCollections(m.Catalog, 100), nil, meta.NoDomainMetas)
		require.NoError(t, err)
		t.Cleanup(recovered.CloseManifestCommitExecutor)
		recovered.AddCollection(coll)
		reloaded := recovered.GetSegment(ctx, 810)
		require.NotNil(t, reloaded)
		require.NotEqual(t, manifest, reloaded.GetManifestPath())
		require.Empty(t, reloaded.GetBinlogs())
		require.Equal(t, []string{storage.FormatUnknown, "vortex"}, reloaded.GetStats().GetFormats())

		mockAlloc := allocator.NewMockAllocator(t)
		mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(9003), nil).Once()
		mockHandler := meta.NewNMockHandler(t)
		mockHandler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(coll, nil)
		mockVersionMgr := index.NewMockVersionManager(t)
		upgradePolicy := policy.NewStorageVersionUpgradePolicy(recovered, mockAlloc, mockHandler, mockVersionMgr)

		// Round 1: policy selects 810 for format compaction.
		views, err := upgradePolicy.TriggerOneCollection(ctx, 100, 10)
		require.NoError(t, err)
		require.Len(t, views, 1)
		mixView, ok := views[0].(*policy.MixSegmentView)
		require.True(t, ok)
		require.Equal(t, int64(810), mixView.GetSegmentsView()[0].ID)

		// Round 2: real CompleteCompactionMutation publishes pure-vortex output 811 through MetaStore.
		_, err = recovered.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
			PlanID:        9003,
			Type:          datapb.CompactionType_MixCompaction,
			CollectionID:  100,
			PartitionID:   10,
			Channel:       "ch-1",
			InputSegments: []int64{810},
			Schema:        coll.Schema,
		}, &datapb.CompactionPlanResult{
			PlanID: 9003,
			Type:   datapb.CompactionType_MixCompaction,
			Segments: []*datapb.CompactionSegment{{
				SegmentID:      811,
				NumOfRows:      1000,
				StorageVersion: storage.StorageV3,
				Manifest:       packed.MarshalManifestPath(path.Join(root, "seg811"), 1),
				InsertLogs: []*datapb.FieldBinlog{
					{FieldID: 0, ChildFields: []int64{101}, Format: "vortex", Binlogs: []*datapb.Binlog{{LogID: 1, MemorySize: 4096, EntriesNum: 1000}}},
					{FieldID: 105, ChildFields: []int64{105}, Format: "vortex", Binlogs: []*datapb.Binlog{{LogID: 2, MemorySize: 8192, EntriesNum: 1000}}},
				},
			}},
		})
		require.NoError(t, err)
		require.Empty(t, recovered.GetSegment(ctx, 811).GetBinlogs())
		require.Equal(t, []string{"vortex"}, recovered.GetSegment(ctx, 811).GetStats().GetFormats())

		views, err = upgradePolicy.TriggerOneCollection(ctx, 100, 10)
		require.NoError(t, err)
		require.Empty(t, views)
	})

	t.Run("v3_prebuilt_manifest_backfill_triggers_format_compaction_and_converges", func(t *testing.T) {
		ctx := t.Context()
		setSegmentChangeTestParam(t, &Params.DataCoordCfg.StorageVersionCompactionEnabled, "false")
		setSegmentChangeTestParam(t, &Params.DataCoordCfg.StorageFormatCompactionEnabled, "true")
		setSegmentChangeTestParam(t, &Params.CommonCfg.UseLoonFFI, "true")
		setSegmentChangeTestParam(t, &Params.DataNodeCfg.StorageFormat, "vortex")

		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		coll := &meta.CollectionInfo{ID: 100, Schema: meta.NewTestSchema()}
		m.AddCollection(coll)
		origManifest := packed.MarshalManifestPath("/seg/808", 1)
		require.NoError(t, m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 808, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1",
			Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3, NumOfRows: 1000, ManifestPath: origManifest,
			Stats: &datapb.Statistics{
				InsertBinlogCount: 1,
				InsertBinlogSize:  4096,
				Formats:           []string{"vortex"},
			},
		}}))

		// Legacy prebuilt-manifest replacement (without sourceVersion or added ops) switches 808 to revision 2.
		result := `{
			"success": true,
			"collectionId": 100,
			"segments": {
				"808": {"version": 2, "rowCount": 1000, "outputPath": "x", "manifestPaths": []}
			}
		}`
		server := newServerForCommit(t, m, nil, []byte(result))
		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{ResultPath: "result.json"})
		require.NoError(t, err)
		require.EqualValues(t, 1, resp.GetCommittedSegments(), "%v", resp.GetSegmentStatuses())

		// Reload through real meta.NewMeta + MetaStore.LoadFromCatalog (Binlogs == nil).
		recovered, err := meta.NewMeta(ctx, m.Catalog, nil, meta.NewMetaStoreWithCollections(m.Catalog, 100), nil, meta.NoDomainMetas)
		require.NoError(t, err)
		t.Cleanup(recovered.CloseManifestCommitExecutor)
		recovered.AddCollection(coll)
		reloaded := recovered.GetSegment(ctx, 808)
		require.NotNil(t, reloaded)
		require.Equal(t, packed.MarshalManifestPath("/seg/808", 2), reloaded.GetManifestPath())
		require.Empty(t, reloaded.GetBinlogs())
		require.Equal(t, []string{storage.FormatUnknown, "vortex"}, reloaded.GetStats().GetFormats())

		mockAlloc := allocator.NewMockAllocator(t)
		mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(9002), nil).Once()
		mockHandler := meta.NewNMockHandler(t)
		mockHandler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(coll, nil)
		mockVersionMgr := index.NewMockVersionManager(t)
		upgradePolicy := policy.NewStorageVersionUpgradePolicy(recovered, mockAlloc, mockHandler, mockVersionMgr)

		views, err := upgradePolicy.TriggerOneCollection(ctx, 100, 10)
		require.NoError(t, err)
		require.Len(t, views, 1)
		mixView, ok := views[0].(*policy.MixSegmentView)
		require.True(t, ok)
		require.Equal(t, int64(808), mixView.GetSegmentsView()[0].ID)

		// Round 2: real CompleteCompactionMutation replaces 808 with pure-vortex segment 809.
		_, err = recovered.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
			PlanID:        9002,
			Type:          datapb.CompactionType_MixCompaction,
			CollectionID:  100,
			PartitionID:   10,
			Channel:       "ch-1",
			InputSegments: []int64{808},
			Schema:        coll.Schema,
		}, &datapb.CompactionPlanResult{
			PlanID: 9002,
			Type:   datapb.CompactionType_MixCompaction,
			Segments: []*datapb.CompactionSegment{{
				SegmentID:      809,
				NumOfRows:      1000,
				StorageVersion: storage.StorageV3,
				Manifest:       packed.MarshalManifestPath("/seg/809", 1),
				InsertLogs: []*datapb.FieldBinlog{
					{FieldID: 0, ChildFields: []int64{100}, Format: "vortex", Binlogs: []*datapb.Binlog{{LogID: 1, MemorySize: 4096, EntriesNum: 1000}}},
				},
			}},
		})
		require.NoError(t, err)
		require.Empty(t, recovered.GetSegment(ctx, 809).GetBinlogs())
		require.Equal(t, []string{"vortex"}, recovered.GetSegment(ctx, 809).GetStats().GetFormats())

		views, err = upgradePolicy.TriggerOneCollection(ctx, 100, 10)
		require.NoError(t, err)
		require.Empty(t, views)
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
	testDeltaAdd := func(t *testing.T, summaries bool) {
		setSegmentChangeTestParam(t, &Params.DataCoordCfg.WriteSegmentIndexToManifest, strconv.FormatBool(summaries))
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
		assert.Equal(t, meta.ManifestMutationCommitUpdates, commit.Mutation.Type)
		assert.Equal(t, "", commit.ExpectedManifest)
		require.NotNil(t, commit.Mutation.Updates)
		assert.Len(t, commit.Mutation.Updates.ColumnGroups, 1)
		cg := commit.Mutation.Updates.ColumnGroups[0]
		assert.Equal(t, []string{"100"}, cg.Columns)
		require.Len(t, cg.Files, 1)
		assert.Equal(t, "/seg/601/_data/100_abc.parquet", cg.Files[0].Path)
		assert.Equal(t, int64(5), cg.Files[0].EndIndex)
	}
	t.Run("v3_delta_add_legacy", func(t *testing.T) { testDeltaAdd(t, false) })
	t.Run("v3_delta_add_summary", func(t *testing.T) { testDeltaAdd(t, true) })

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
		assert.Equal(t, meta.ManifestMutationCommitUpdates, commit.Mutation.Type)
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
		// Seed two columns and an index on the column that Spark will replace.
		seedManifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(basePath, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{
			ColumnGroups: []packed.ColumnGroupEntry{{
				Columns: []string{"100"},
				Format:  "parquet",
				Files:   []packed.ColumnGroupFileEntry{{Path: oldPath, StartIndex: 0, EndIndex: 5}},
			}, {
				Columns: []string{"101"}, Format: "parquet",
				Files: []packed.ColumnGroupFileEntry{{Path: path.Join(basePath, "_data", "101.parquet"), EndIndex: 5}},
			}},
			Indexes: []packed.ManifestIndexInfo{{
				ColumnName: "100", IndexName: "idx_100", IndexType: "HNSW",
				Path: "_index/idx_100.idx", FieldID: 100, IndexID: 10, BuildID: 500,
				IndexVersion: 1, NumRows: 5, SerializedSize: 2048, MemSize: 4096,
				CurrentIndexVersion: 5, CurrentScalarIndexVersion: 6,
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
				IndexFileKeys:         []string{"0"},
			}},
		})
		require.NoError(t, err)
		_, _, err = packed.UnmarshalManifestPath(seedManifest)
		require.NoError(t, err)

		m, dm, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 810, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3, NumOfRows: 5, ManifestPath: seedManifest,
			FieldLogicalSizesManifest: packed.ManifestPathKey(seedManifest),
			Stats:                     &datapb.Statistics{FieldLogicalSizes: &datapb.FieldLogicalSizes{Version: 1, RowCount: 5, Fields: map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 44}, 101: {}}}},
		}})
		require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{
			CollectionID: 100, FieldID: 100, IndexID: 10, IndexName: "idx_100",
		}))
		require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{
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
		require.Empty(t, dm.IndexMeta.GetSegmentIndexSummaries(100, 810))
		// The manifest dropped the column's index entries and re-registered
		// the field with the new files.
		updated := m.GetSegment(ctx, 810)
		require.Nil(t, updated.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
		manifestPath := updated.GetManifestPath()
		indexes, err := packed.GetManifestIndexInfos(manifestPath, cfg)
		require.NoError(t, err)
		require.Empty(t, indexes)
		groups, err := packed.ReadManifestColumnGroups(manifestPath, cfg)
		require.NoError(t, err)
		require.Len(t, groups, 2)
		files := make(map[string]string)
		for _, group := range groups {
			require.Len(t, group.Columns, 1)
			require.Len(t, group.Files, 1)
			files[group.Columns[0]] = group.Files[0].Path
		}
		require.Equal(t, newPath, files["100"])
		require.Contains(t, files, "101")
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
		seedManifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(basePath, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{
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
		seedManifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(basePath, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{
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
		var delta, legacy *meta.SegmentManifestCommit
		for i := range *captured {
			switch (*captured)[i].Mutation.Type {
			case meta.ManifestMutationCommitUpdates:
				delta = &(*captured)[i]
			case meta.ManifestMutationNoop:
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
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		// The framework's own stale error, as produced when the pointer moved
		// past the pinned source version between pre-check and lock.
		patch := mockey.Mock((*meta.Meta).CommitSegmentManifests).To(
			func(_ *meta.Meta, _ context.Context, _ []meta.SegmentManifestCommit, _ ...meta.UpdateOperator) error {
				return meta.StaleSegmentManifestError(701,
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

		server := newServerForCommit(t, m, mockBroker, []byte(b.String()))

		var commitCalls int
		var committed []meta.SegmentManifestCommit
		patch := mockey.Mock((*meta.Meta).CommitSegmentManifests).To(
			func(_ *meta.Meta, _ context.Context, cs []meta.SegmentManifestCommit, _ ...meta.UpdateOperator) error {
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
		assert.Equal(t, 2, commitCalls)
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
	// under the manifest lock, so the late Finished record does not survive with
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
		_, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(basePath, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{
			ColumnGroups: []packed.ColumnGroupEntry{{
				Columns: []string{"100"},
				Format:  "parquet",
				Files:   []packed.ColumnGroupFileEntry{{Path: oldPath, StartIndex: 0, EndIndex: 5}},
			}},
		})
		require.NoError(t, err)

		m, dm, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 812, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 1),
		}})
		// The field has an index definition but NO build record at classification:
		// a build created afterwards must still be retracted by the commit.
		require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{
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

		// The collection read runs before classification, which reads no index
		// state: interleave the late build (create + finish build 500 against
		// the still-current old column) there, so the commit's under-lock
		// re-enumeration must retract a record that classification could never
		// have snapshotted.
		mockBroker := broker.NewMockBroker(t)
		unpatchRead := onCollectionRead(func(call int) {
			if call == 1 {
				require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{
					CollectionID: 100, SegmentID: 812, IndexID: 10, BuildID: 500,
					IndexState: commonpb.IndexState_Finished, IndexVersion: 1,
				}))
			}
		})
		defer unpatchRead()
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
		require.Empty(t, dm.IndexMeta.GetSegmentIndexSummaries(100, 812))
	})

	// A backfill replace whose field has NO index definition at classification
	// must still retract a Finished build created during the commit window:
	// the replace routes through the single-segment commit because it drops
	// columns, and the removal set is resolved from the CURRENT index
	// definitions under the manifest lock, so a CreateIndex issued after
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
		_, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(basePath, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{
			ColumnGroups: []packed.ColumnGroupEntry{{
				Columns: []string{"100"},
				Format:  "parquet",
				Files:   []packed.ColumnGroupFileEntry{{Path: oldPath, StartIndex: 0, EndIndex: 5}},
			}},
		})
		require.NoError(t, err)

		m, dm, err := index.NewMemoryMetaWithIndex(t)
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

		// The collection read runs before classification, which reads no index
		// state: create the index definition AND finish a build against the
		// still-current old column there, so the commit resolves the removal
		// set under the manifest lock against a definition that did not exist
		// when the result was classified.
		mockBroker := broker.NewMockBroker(t)
		unpatchRead := onCollectionRead(func(call int) {
			if call == 1 {
				require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{
					CollectionID: 100, FieldID: 100, IndexID: 10, IndexName: "idx_100",
				}))
				require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{
					CollectionID: 100, SegmentID: 814, IndexID: 10, BuildID: 500,
					IndexState: commonpb.IndexState_Finished, IndexVersion: 1,
				}))
			}
		})
		defer unpatchRead()
		server := newServerForCommit(t, m, mockBroker, []byte(jsonStr))

		resp, err := server.CommitBackfillResult(ctx, &datapb.CommitBackfillResultRequest{
			ResultPath: "s3a://bkt/foo",
		})
		assert.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
		assert.Equal(t, int32(1), resp.GetCommittedSegments())

		// The record created against the index definition that appeared during
		// the window is retracted atomically with the new pointer.
		require.Empty(t, dm.IndexMeta.GetSegmentIndexSummaries(100, 814))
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
		m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "f100", DataType: schemapb.DataType_VarChar},
				{FieldID: 101, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 102, Name: "fn_out", IsFunctionOutput: true, DataType: schemapb.DataType_FloatVector},
				{FieldID: 103, Name: "pkey", IsPartitionKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 104, Name: "$meta", IsDynamic: true, DataType: schemapb.DataType_JSON},
			},
		}})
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
		m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "f100", DataType: schemapb.DataType_Int64},
				{FieldID: 103, Name: "pkey", IsPartitionKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 104, Name: "$meta", IsDynamic: true, DataType: schemapb.DataType_JSON},
			},
		}})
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
		_, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(basePath, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{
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
		_, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(basePath, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{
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

		// The collection is read twice: the first read runs before
		// classification (it supplies the schema the op-column validation
		// reads); the schema re-check immediately before the batch commit is
		// the second. Replace field 100 with a different group on that second
		// read, so classification still reads manifest v1 (where add(100->a)
		// is an already-applied replay and is omitted), then the commit sees an
		// inspected pointer that has moved and must abort as stale instead of
		// silently dropping the omitted add(100->a) and committing add(101->b)
		// against the replacement.
		m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{
			Version: 1,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "f100", DataType: schemapb.DataType_VarChar},
				{FieldID: 101, Name: "f101", DataType: schemapb.DataType_VarChar},
			},
		}})
		mockBroker := broker.NewMockBroker(t)
		unpatchRead := onCollectionRead(func(call int) {
			if call > 1 {
				replace := &meta.SegmentManifestCommit{
					SegmentID:     813,
					StorageConfig: cfg,
					Mutation: meta.ManifestMutation{
						Type: meta.ManifestMutationCommitUpdates,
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
				require.NoError(t, m.CommitSegmentManifest(ctx, *replace))
			}
		})
		defer unpatchRead()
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

// --- Test BatchUpdateManifest ---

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

		server := seedCollections(&Server{
			broker: mockBroker,
		})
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

		mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return nil, broadcast.ErrNotPrimary
			}).Build()
		defer mockBroadcast.UnPatch()

		m, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "test_collection"}})
		m.AddCollection(&meta.CollectionInfo{ID: 200, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "other_collection"}})
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            2,
			CollectionID:  200,
			PartitionID:   1,
			InsertChannel: "ch",
			State:         commonpb.SegmentState_Flushed,
		})))
		server := &Server{ctx: ctx, meta: m}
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

		server := newBatchUpdateManifestServer(t, mockBroker, &datapb.SegmentInfo{ID: 1, CollectionID: 100})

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
			server := newBatchUpdateManifestServer(t, broker.NewMockBroker(t),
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

		server := newBatchUpdateManifestServer(t, mockBroker,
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

// newBatchUpdateManifestServer returns a healthy server whose meta holds
// collections 100 and 200 and the given segments.
func newBatchUpdateManifestServer(t *testing.T, b broker.Broker, segments ...*datapb.SegmentInfo) *Server {
	server := seedCollections(&Server{broker: b},
		&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "test_collection"}},
		&meta.CollectionInfo{ID: 200, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "other_collection"}},
	)
	server.meta.Segments = meta.NewSegmentsInfo(server.meta.MetaStore)
	for _, segment := range segments {
		segment.State = commonpb.SegmentState_Flushed
		server.meta.Segments.SetSegment(segment.GetID(), meta.NewSegmentInfo(segment))
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	return server
}

func TestServer_BatchUpdateManifest_Callback(t *testing.T) {
	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{ID: 100})
	// Segments 1 and 2 belong to collection 100, segment 3 to collection 200.
	// Every subtest builds its SegmentsInfo over this store.
	seeded := meta.NewSegmentsInfo(ms)
	for _, segment := range []*datapb.SegmentInfo{
		{ID: 1, CollectionID: 100, State: commonpb.SegmentState_Flushed},
		{ID: 2, CollectionID: 100, State: commonpb.SegmentState_Flushed},
		{ID: 3, CollectionID: 200, State: commonpb.SegmentState_Flushed},
	} {
		seeded.SetSegment(segment.GetID(), meta.NewSegmentInfo(segment))
	}

	t.Run("success", func(t *testing.T) {
		ctx := context.Background()

		registry.ResetRegistration()
		meta.DrainBuildIndexChForTest()
		defer meta.DrainBuildIndexChForTest()

		mockUpdateSegmentsInfo := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(
			func(m *meta.Meta, ctx context.Context, operators ...meta.UpdateOperator) error {
				return nil
			}).Build()
		defer mockUpdateSegmentsInfo.UnPatch()

		// V3 items advance SegmentMeta manifest versions; the callback must
		// request an asynchronous DataView reconciliation for the Collection.
		recomputeManager := &recordingDataViewManager{}
		server := &Server{
			ctx:  ctx,
			meta: &meta.Meta{MetaStore: ms, Segments: meta.NewSegmentsInfo(ms), DataViewManager: recomputeManager},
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
		meta.AssertBuildIndexEvents(t, 1, 2)

		recomputeManager.mu.Lock()
		defer recomputeManager.mu.Unlock()
		assert.Equal(t, []int64{100}, recomputeManager.calls, "V3 batch update manifest must request a DataView recompute")
	})

	t.Run("empty_items", func(t *testing.T) {
		ctx := context.Background()

		registry.ResetRegistration()

		server := &Server{
			ctx:  ctx,
			meta: &meta.Meta{MetaStore: ms, Segments: meta.NewSegmentsInfo(ms)},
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
		meta.DrainBuildIndexChForTest()
		defer meta.DrainBuildIndexChForTest()

		mockUpdateSegmentsInfo := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(
			func(m *meta.Meta, ctx context.Context, operators ...meta.UpdateOperator) error {
				return errors.New("update segments info failed")
			}).Build()
		defer mockUpdateSegmentsInfo.UnPatch()

		server := &Server{
			ctx:  ctx,
			meta: &meta.Meta{MetaStore: ms, Segments: meta.NewSegmentsInfo(ms)},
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
		meta.AssertNoBuildIndexEvent(t)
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
			meta: &meta.Meta{MetaStore: ms, Segments: meta.NewSegmentsInfo(ms)},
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
		// Two operators dispatched: one V3 meta.UpdateManifestVersion, one V2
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
			meta: &meta.Meta{MetaStore: ms, Segments: meta.NewSegmentsInfo(ms)},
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

	t.Run("real_callback_marks_formats_unknown_and_converges_after_compaction", func(t *testing.T) {
		ctx := t.Context()
		setSegmentChangeTestParam(t, &Params.DataCoordCfg.StorageVersionCompactionEnabled, "false")
		setSegmentChangeTestParam(t, &Params.DataCoordCfg.StorageFormatCompactionEnabled, "true")
		setSegmentChangeTestParam(t, &Params.CommonCfg.UseLoonFFI, "true")
		setSegmentChangeTestParam(t, &Params.DataNodeCfg.StorageFormat, "vortex")

		registry.ResetRegistration()
		meta.DrainBuildIndexChForTest()
		defer meta.DrainBuildIndexChForTest()

		m, _, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		coll := &meta.CollectionInfo{ID: 100, Schema: meta.NewTestSchema()}
		m.AddCollection(coll)
		require.NoError(t, m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 901, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1",
			Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3, NumOfRows: 1000,
			ManifestPath: packed.MarshalManifestPath("/seg/901", 1),
			Stats:        &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 4096, Formats: []string{"vortex"}},
		}}))
		require.NoError(t, m.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 902, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1",
			Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3, NumOfRows: 1000,
			ManifestPath: packed.MarshalManifestPath("/seg/902", 5),
			Stats:        &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 4096, Formats: []string{"vortex"}},
		}}))

		server := &Server{ctx: ctx, meta: m}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		RegisterDDLCallbacks(server)

		sendAck := func(items ...*messagespb.BatchUpdateManifestItem) error {
			msg := message.NewBatchUpdateManifestMessageBuilderV2().
				WithHeader(&message.BatchUpdateManifestMessageHeader{CollectionId: 100}).
				WithBody(&message.BatchUpdateManifestMessageBody{Items: items}).
				WithBroadcast([]string{"control_channel"}).
				MustBuildBroadcast()
			return registry.CallMessageAckCallback(ctx, msg, map[string]*message.AppendResult{
				"control_channel": {
					MessageID:              rmq.NewRmqID(1),
					LastConfirmedMessageID: rmq.NewRmqID(1),
					TimeTick:               1,
				},
			})
		}

		// Equal and older manifest versions are strict no-ops and leave Formats untouched.
		require.NoError(t, sendAck(
			&messagespb.BatchUpdateManifestItem{SegmentId: 902, ManifestVersion: 5},
			&messagespb.BatchUpdateManifestItem{SegmentId: 902, ManifestVersion: 3},
		))
		require.Equal(t, packed.MarshalManifestPath("/seg/902", 5), m.GetSegment(ctx, 902).GetManifestPath())
		require.Equal(t, []string{"vortex"}, m.GetSegment(ctx, 902).GetStats().GetFormats())

		// Failed catalog commit must not corrupt cached Formats or ManifestPath, and retry must succeed.
		failPatch := mockey.Mock((*datacoordkv.Catalog).Update).Return(merr.ErrServiceUnavailable).Build()
		err = sendAck(&messagespb.BatchUpdateManifestItem{SegmentId: 901, ManifestVersion: 2})
		failPatch.UnPatch()
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.Equal(t, packed.MarshalManifestPath("/seg/901", 1), m.GetSegment(ctx, 901).GetManifestPath())
		require.Equal(t, []string{"vortex"}, m.GetSegment(ctx, 901).GetStats().GetFormats())

		// Retry forward advance succeeds and persists FormatUnknown atomically with version 2.
		require.NoError(t, sendAck(&messagespb.BatchUpdateManifestItem{SegmentId: 901, ManifestVersion: 2}))
		require.Equal(t, packed.MarshalManifestPath("/seg/901", 2), m.GetSegment(ctx, 901).GetManifestPath())
		require.Equal(t, []string{storage.FormatUnknown, "vortex"}, m.GetSegment(ctx, 901).GetStats().GetFormats())

		// Reload through real meta.NewMeta + MetaStore.LoadFromCatalog (Binlogs == nil).
		recovered, err := meta.NewMeta(ctx, m.Catalog, nil, meta.NewMetaStoreWithCollections(m.Catalog, 100), nil, meta.NoDomainMetas)
		require.NoError(t, err)
		t.Cleanup(recovered.CloseManifestCommitExecutor)
		recovered.AddCollection(coll)
		require.Empty(t, recovered.GetSegment(ctx, 901).GetBinlogs())
		require.Equal(t, []string{storage.FormatUnknown, "vortex"}, recovered.GetSegment(ctx, 901).GetStats().GetFormats())
		require.Equal(t, []string{"vortex"}, recovered.GetSegment(ctx, 902).GetStats().GetFormats())

		mockAlloc := allocator.NewMockAllocator(t)
		mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(9004), nil).Once()
		mockHandler := meta.NewNMockHandler(t)
		mockHandler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(coll, nil)
		mockVersionMgr := index.NewMockVersionManager(t)
		upgradePolicy := policy.NewStorageVersionUpgradePolicy(recovered, mockAlloc, mockHandler, mockVersionMgr)

		// Round 1: policy selects 901 (and skips untouched 902).
		views, err := upgradePolicy.TriggerOneCollection(ctx, 100, 10)
		require.NoError(t, err)
		require.Len(t, views, 1)
		mixView, ok := views[0].(*policy.MixSegmentView)
		require.True(t, ok)
		require.Equal(t, int64(901), mixView.GetSegmentsView()[0].ID)

		// Round 2: real CompleteCompactionMutation replaces 901 with pure-vortex segment 903.
		_, err = recovered.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
			PlanID:        9004,
			Type:          datapb.CompactionType_MixCompaction,
			CollectionID:  100,
			PartitionID:   10,
			Channel:       "ch-1",
			InputSegments: []int64{901},
			Schema:        coll.Schema,
		}, &datapb.CompactionPlanResult{
			PlanID: 9004,
			Type:   datapb.CompactionType_MixCompaction,
			Segments: []*datapb.CompactionSegment{{
				SegmentID:      903,
				NumOfRows:      1000,
				StorageVersion: storage.StorageV3,
				Manifest:       packed.MarshalManifestPath("/seg/903", 1),
				InsertLogs: []*datapb.FieldBinlog{
					{FieldID: 0, ChildFields: []int64{100}, Format: "vortex", Binlogs: []*datapb.Binlog{{LogID: 1, MemorySize: 4096, EntriesNum: 1000}}},
				},
			}},
		})
		require.NoError(t, err)
		require.Empty(t, recovered.GetSegment(ctx, 903).GetBinlogs())
		require.Equal(t, []string{"vortex"}, recovered.GetSegment(ctx, 903).GetStats().GetFormats())

		views, err = upgradePolicy.TriggerOneCollection(ctx, 100, 10)
		require.NoError(t, err)
		require.Empty(t, views)
	})

	t.Run("items_outside_message_collection_are_skipped", func(t *testing.T) {
		ctx := context.Background()

		registry.ResetRegistration()
		meta.DrainBuildIndexChForTest()
		defer meta.DrainBuildIndexChForTest()

		var capturedOps int
		mockUpdate := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(
			func(m *meta.Meta, ctx context.Context, operators ...meta.UpdateOperator) error {
				capturedOps = len(operators)
				return nil
			}).Build()
		defer mockUpdate.UnPatch()

		server := &Server{
			ctx:  ctx,
			meta: &meta.Meta{MetaStore: ms, Segments: meta.NewSegmentsInfo(ms)},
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
		meta.AssertBuildIndexEvents(t, 1)
	})
}

// TestServer_BatchUpdateManifest_SegmentOwnership drives the RPC entry and the
// ack callback against a real in-memory meta: a request may only advance the
// manifest of segments of its own collection.
func TestServer_BatchUpdateManifest_SegmentOwnership(t *testing.T) {
	ctx := context.Background()

	registry.ResetRegistration()
	meta.DrainBuildIndexChForTest()
	defer meta.DrainBuildIndexChForTest()

	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "owner_collection"}})
	m.AddCollection(&meta.CollectionInfo{ID: 200, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "other_collection"}})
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

	server := &Server{ctx: ctx, meta: m}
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

// --- Test RefreshExternalCollection ---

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

// --- Test GetRefreshExternalCollectionProgress ---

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

// --- Test ListRefreshExternalCollectionJobs ---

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

// --- Test PinSnapshotData ---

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

// --- Test UnpinSnapshotData ---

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

func TestHandleCommitVchannelRPCIsNoOpForCoordinatorOwnedJob(t *testing.T) {
	server, _, _ := newImportCommitCallbackTest(t)
	server.stateCode.Store(commonpb.StateCode_Healthy)
	for _, ts := range []uint64{0, 300, 500} {
		resp, err := server.HandleCommitVchannel(context.Background(), &datapb.HandleCommitVchannelRequest{
			JobId: 1, Vchannel: "vchan-0", CommitTimestamp: ts,
		})
		require.NoError(t, merr.CheckRPCCall(resp, err), "old nodes must not commit coordinator-owned jobs")
	}
	server.stateCode.Store(commonpb.StateCode_Abnormal)
	resp, err := server.HandleCommitVchannel(context.Background(), &datapb.HandleCommitVchannelRequest{})
	require.Error(t, merr.CheckRPCCall(resp, err))
}

func TestHandleCommitVchannelRPC_MissingJob_PrimaryIsNoOp(t *testing.T) {
	importMeta, _ := newTestImportMeta(t)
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
	importMeta, _ := newTestImportMeta(t)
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

func TestLoadableProjectionUsesFinalSegments(t *testing.T) {
	ctx := context.Background()
	store := metacache.NewMetaStore(nil)
	segments := meta.NewSegmentsInfo(store)
	addSegment := func(id int64, channel string, state commonpb.SegmentState, invisible bool) {
		segments.SetSegment(id, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:            id,
			CollectionID:  100,
			PartitionID:   10,
			InsertChannel: channel,
			State:         state,
			IsInvisible:   invisible,
			Stats:         &datapb.Statistics{InsertBinlogSize: 2048, StatsBinlogSize: 1024, DeltaBinlogSize: 512},
			Binlogs: []*datapb.FieldBinlog{{
				FieldID: 100,
				Binlogs: []*datapb.Binlog{{LogID: id, MemorySize: 999999}},
			}},
		}})
	}
	addSegment(10, "vchan-0", commonpb.SegmentState_Dropped, false)
	addSegment(20, "vchan-0", commonpb.SegmentState_Flushed, true)
	addSegment(110, "vchan-0", commonpb.SegmentState_Flushed, false)
	addSegment(120, "vchan-0", commonpb.SegmentState_Flushed, false)

	mt := &meta.Meta{Ctx: ctx, MetaStore: store, Segments: segments}
	actual, err := mt.LoadableProjection(ctx, 100, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []dataview.LoadableSegment{
		{SegmentID: 110, VChannel: "vchan-0", PartitionID: 10, Size: 2048},
		{SegmentID: 120, VChannel: "vchan-0", PartitionID: 10, Size: 2048},
	}, actual)
}

// recordingDataViewManager records async Recompute requests so tests can
// assert that a mutation owner requested a reconciliation. All other Manager
// methods panic through the embedded nil interface.
type recordingDataViewManager struct {
	dataview.Manager
	mu    sync.Mutex
	calls []int64
}

func (r *recordingDataViewManager) Recompute(_ context.Context, collectionID int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, collectionID)
	return nil
}

// Named helper types for mockey interface-method patching. Using named types
// instead of anonymous struct{ Iface } avoids a go1.26 `go vet` printf-pass
// panic in x/tools refactor/satisfy on method expressions of *struct{...}.
type (
	embeddedHandler      struct{ meta.Handler }
	embeddedBroadcastAPI struct{ broadcaster.BroadcastAPI }
)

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

func TestAbortImport_StartedBroadcastRejected(t *testing.T) {
	ctx := context.Background()
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{
		JobID: 2105, State: internalpb.ImportJobState_Uncommitted, CommitBroadcastStarted: true,
	}}
	im := bulkimport.NewMockImportMeta(t)
	im.EXPECT().GetJob(mock.Anything, int64(2105)).Return(job).Once()
	server := &Server{importMeta: im, importJobLock: lock.NewKeyLock[int64]()}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	resp, err := server.AbortImport(ctx, &datapb.AbortImportRequest{JobId: 2105})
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

	store := metacache.NewMetaStore(nil)
	segments := meta.NewSegmentsInfo(store)
	for _, seg := range []*datapb.SegmentInfo{
		{ID: 101, InsertChannel: "vchan-0", State: commonpb.SegmentState_Flushed, NumOfRows: 10, IsImporting: true},
		{ID: 102, InsertChannel: "vchan-0", State: commonpb.SegmentState_Importing, NumOfRows: 0, IsImporting: true},
		{ID: 103, InsertChannel: "vchan-1", State: commonpb.SegmentState_Flushed, NumOfRows: 10, IsImporting: true},
		{ID: 104, InsertChannel: "vchan-0", State: commonpb.SegmentState_Flushed, NumOfRows: 10, IsImporting: false},
		{ID: 105, InsertChannel: "vchan-0", State: commonpb.SegmentState_Flushed, NumOfRows: 10, IsImporting: true},
	} {
		segments.SetSegment(seg.GetID(), &meta.SegmentInfo{SegmentInfo: seg})
	}

	server := &Server{importMeta: importMetaMock, meta: &meta.Meta{Segments: segments, MetaStore: store}}
	segIDs := bulkimport.GetImportSegmentIDsByVchannel(ctx, server.importMeta, server.meta, jobID, "vchan-0")
	assert.Equal(t, []int64{101}, segIDs)
}

func TestServer_CreateSnapshot_PreparationFailures(t *testing.T) {
	for _, scenario := range []string{"collection_error", "collection_missing", "lock_error", "rename", "move", "duplicate_after_lock", "unsupported_base", "allocation_error", "broadcast_error"} {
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
			var server *Server
			start := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				if scenario == "lock_error" {
					return nil, merr.ErrServiceNotReady
				}
				if scenario == "rename" || scenario == "move" {
					current := &meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "books"}}
					if scenario == "rename" {
						current.Schema.Name = "new"
					} else {
						current.DatabaseName = "other"
					}
					server.meta.AddCollection(current)
				}
				return &embeddedBroadcastAPI{}, nil
			}).Build()
			defer start.UnPatch()
			close := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
			defer close.UnPatch()
			publish := mockey.Mock((*embeddedBroadcastAPI).Broadcast).Return((*types2.BroadcastAppendResult)(nil), merr.ErrServiceNotReady).Build()
			defer publish.UnPatch()
			type testAllocator struct{ allocator.Allocator }
			alloc := mockey.Mock((*testAllocator).AllocID).To(func(_ *testAllocator, _ context.Context) (int64, error) {
				require.Equal(t, 1, start.Times())
				require.Zero(t, close.Times())
				if scenario == "allocation_error" {
					return 0, merr.ErrServiceNotReady
				}
				return 7001, nil
			}).Build()
			defer alloc.UnPatch()
			server = &Server{allocator: &testAllocator{}, snapshotManager: &snapshot.Manager{}, handler: &embeddedHandler{}, meta: meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "books"}})}
			if scenario == "unsupported_base" {
				seg := admissionSegment(5)
				seg.CollectionID = 100
				server.meta.MetaStore.PutSegment(seg.SegmentInfo)
			}
			server.stateCode.Store(commonpb.StateCode_Healthy)
			status, err := server.CreateSnapshot(context.Background(), &datapb.CreateSnapshotRequest{Name: "backup", CollectionId: 100, Description: "daily"})
			require.NoError(t, err)
			require.Equal(t, scenario == "allocation_error" || scenario == "broadcast_error", alloc.Times() == 1)
			require.Equal(t, scenario == "broadcast_error", publish.Times() == 1)
			switch scenario {
			case "rename", "move":
				require.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
				require.Equal(t, 1, calls)
				require.Equal(t, 1, close.Times())
			case "collection_missing":
				require.ErrorIs(t, merr.Error(status), merr.ErrCollectionNotFound)
			case "duplicate_after_lock":
				require.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
			case "unsupported_base":
				require.ErrorIs(t, merr.Error(status), merr.ErrOperationNotSupported)
			default:
				require.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
			}
		})
	}
}

func TestSnapshotCreateDurationMetrics(t *testing.T) {
	paramtable.Init()
	previousMode := metrics.CollectionLevelMetricsMode()
	t.Cleanup(func() { metrics.SetCollectionLevelMetricsMode(previousMode) })
	for _, tc := range []struct {
		name                string
		mode                string
		collectionID        int64
		state               commonpb.StateCode
		collectionMissing   bool
		collectionState     etcdpb.CollectionState
		startBroadcastErr   error
		duplicateAfterLock  bool
		broadcastErr        error
		dropDuringBroadcast bool
		dropOnClose         bool
		dropDuringObserve   bool
		wantSuccess         bool
		wantCollectionLabel string
		wantStatus          string
	}{
		{name: "success", collectionID: 47097, state: commonpb.StateCode_Healthy, wantSuccess: true, wantCollectionLabel: "47097", wantStatus: metrics.SuccessLabel},
		{name: "broadcast_failure", collectionID: 47098, state: commonpb.StateCode_Healthy, broadcastErr: merr.ErrServiceNotReady, wantCollectionLabel: "47098", wantStatus: metrics.FailLabel},
		{name: "lock_start_failure", collectionID: 47105, state: commonpb.StateCode_Healthy, startBroadcastErr: merr.ErrServiceNotReady, wantCollectionLabel: "47105", wantStatus: metrics.FailLabel},
		{name: "lock_start_failure_dropping_aggregate", mode: metrics.CollectionLevelMetricsModeAggregate, collectionID: 47110, state: commonpb.StateCode_Healthy, collectionState: etcdpb.CollectionState_CollectionDropping, startBroadcastErr: merr.ErrServiceNotReady},
		{name: "duplicate_after_lock", collectionID: 47106, state: commonpb.StateCode_Healthy, duplicateAfterLock: true},
		{name: "unhealthy", collectionID: 47099, state: commonpb.StateCode_Abnormal},
		{name: "unknown_collection", collectionID: 47100, state: commonpb.StateCode_Healthy, collectionMissing: true},
		{name: "zero_collection", collectionID: 0, state: commonpb.StateCode_Healthy, collectionMissing: true},
		{name: "dropped_before_lock", collectionID: 47101, state: commonpb.StateCode_Healthy, collectionState: etcdpb.CollectionState_CollectionDropping},
		{name: "dropped_before_lock_aggregate", mode: metrics.CollectionLevelMetricsModeAggregate, collectionID: 47107, state: commonpb.StateCode_Healthy, collectionState: etcdpb.CollectionState_CollectionDropping},
		{name: "drop_before_success_returns", collectionID: 47102, state: commonpb.StateCode_Healthy, dropDuringBroadcast: true, wantSuccess: true},
		{name: "drop_before_failure_returns", collectionID: 47103, state: commonpb.StateCode_Healthy, dropDuringBroadcast: true, broadcastErr: merr.ErrServiceNotReady},
		{name: "drop_on_close", collectionID: 47104, state: commonpb.StateCode_Healthy, dropOnClose: true, wantSuccess: true},
		{name: "drop_during_observe_race", collectionID: 47109, state: commonpb.StateCode_Healthy, dropDuringObserve: true, wantSuccess: true},
		{name: "drop_before_success_returns_aggregate", mode: metrics.CollectionLevelMetricsModeAggregate, collectionID: 47108, state: commonpb.StateCode_Healthy, dropDuringBroadcast: true, wantSuccess: true, wantCollectionLabel: metrics.AllLabel, wantStatus: metrics.SuccessLabel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mode := tc.mode
			if mode == "" {
				mode = metrics.CollectionLevelMetricsModeFull
			}
			metrics.SetCollectionLevelMetricsMode(mode)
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
			server := seedCollections(&Server{allocator: snapshotTestAllocator(t), snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil), handler: &embeddedHandler{}},
				&meta.CollectionInfo{ID: tc.collectionID, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "books"}, State: tc.collectionState})
			server.stateCode.Store(tc.state)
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
					metrics.CleanupDataCoordWithCollectionID(tc.collectionID)
				}
			}).Build()
			defer close.UnPatch()
			publish := mockey.Mock((*embeddedBroadcastAPI).Broadcast).To(func(_ *embeddedBroadcastAPI, _ context.Context, _ message.BroadcastMutableMessage) (*types2.BroadcastAppendResult, error) {
				// Broadcast transfers the resource locks to its task, which can
				// release them and allow collection removal before the RPC returns.
				if tc.dropDuringBroadcast {
					server.meta.DropCollection(tc.collectionID)
					metrics.CleanupDataCoordWithCollectionID(tc.collectionID)
				}
				return nil, tc.broadcastErr
			}).Build()
			defer publish.UnPatch()
			if tc.dropDuringObserve {
				// Simulate DropCollection completing after the pre-Observe
				// IsCreated() check passes but before Observe() returns.
				metaLookups := 0
				getColl := mockey.Mock((*meta.Meta).GetCollection).To(func(_ *meta.Meta, id int64) *meta.CollectionInfo {
					metaLookups++
					if metaLookups >= 3 {
						return nil
					}
					return coll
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
			require.Equal(t, tc.wantCollectionLabel, labels["collection_id"])
			require.Equal(t, tc.wantStatus, labels["status"])
			require.EqualValues(t, 1, sample.GetHistogram().GetSampleCount())
			require.Positive(t, sample.GetHistogram().GetSampleSum())
			require.LessOrEqual(t, sample.GetHistogram().GetSampleSum(), elapsed)
		})
	}
}

func TestNotifyDropPartitionIsShardLocal(t *testing.T) {
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	server := &Server{meta: m}
	server.UpdateStateCode(commonpb.StateCode_Healthy)
	for id, ch := range map[int64]string{1: "v1", 2: "v2"} {
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: 100, PartitionID: 7, InsertChannel: ch, State: commonpb.SegmentState_Flushed})))
	}
	t.Run("retirement failure leaves the shard retryable", func(t *testing.T) {
		defer mockey.Mock((*meta.Meta).DropPartitionSegmentsInChannel).Return(merr.ErrServiceNotReady).Build().UnPatch()
		require.ErrorIs(t, server.NotifyDropPartition(t.Context(), "v1", 100, []int64{7}), merr.ErrServiceNotReady)
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 1).GetState())
	})
	require.NoError(t, server.NotifyDropPartition(t.Context(), "v1", 100, []int64{7}))
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(t.Context(), 1).GetState())
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 2).GetState(), "AckAll notifies each shard separately")
	require.NoError(t, server.NotifyDropPartition(t.Context(), "v1", 100, []int64{7}))
	require.NoError(t, server.NotifyDropPartition(t.Context(), "v2", 100, []int64{7}))
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(t.Context(), 2).GetState())
	server.UpdateStateCode(commonpb.StateCode_Abnormal)
	require.Error(t, server.NotifyDropPartition(t.Context(), "v1", 100, []int64{7}))
}

type createAllSnapshotsService interface {
	CreateAllSnapshots(context.Context, *datapb.CreateAllSnapshotsRequest) (*datapb.CreateAllSnapshotsResponse, error)
}

func TestServer_CreateAllSnapshots_Admission(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name    string
		state   commonpb.StateCode
		request *datapb.CreateAllSnapshotsRequest
		want    error
	}{
		{"unhealthy", commonpb.StateCode_Abnormal, &datapb.CreateAllSnapshotsRequest{Name: "batch"}, merr.ErrServiceNotReady},
		{"empty name", commonpb.StateCode_Healthy, &datapb.CreateAllSnapshotsRequest{}, merr.ErrParameterInvalid},
		{"negative protection", commonpb.StateCode_Healthy, &datapb.CreateAllSnapshotsRequest{Name: "batch", CompactionProtectionSeconds: -1}, merr.ErrParameterInvalid},
		{"excess protection", commonpb.StateCode_Healthy, &datapb.CreateAllSnapshotsRequest{Name: "batch", CompactionProtectionSeconds: paramtable.Get().DataCoordCfg.SnapshotMaxCompactionProtectionSeconds.GetAsInt64() + 1}, merr.ErrParameterInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oldEnabled := paramtable.Get().DataCoordCfg.SnapshotBatchCreateEnabled.SwapTempValue("true")
			defer paramtable.Get().DataCoordCfg.SnapshotBatchCreateEnabled.SwapTempValue(oldEnabled)
			s := &Server{}
			s.stateCode.Store(tc.state)
			api, ok := any(s).(createAllSnapshotsService)
			require.True(t, ok)
			status, err := api.CreateAllSnapshots(t.Context(), tc.request)
			require.NoError(t, err)
			require.ErrorIs(t, merr.Error(status.GetStatus()), tc.want)
		})
	}
	t.Run("disabled by default config", func(t *testing.T) {
		oldEnabled := paramtable.Get().DataCoordCfg.SnapshotBatchCreateEnabled.SwapTempValue("false")
		defer paramtable.Get().DataCoordCfg.SnapshotBatchCreateEnabled.SwapTempValue(oldEnabled)
		s := &Server{}
		s.stateCode.Store(commonpb.StateCode_Healthy)
		resp, err := s.CreateAllSnapshots(t.Context(), &datapb.CreateAllSnapshotsRequest{Name: "batch"})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrOperationNotSupported)
	})
}

func TestServer_CreateAllSnapshots_Broadcast(t *testing.T) {
	paramtable.Init()
	ffi := &paramtable.Get().CommonCfg.UseLoonFFI
	original := ffi.SwapTempValue("true")
	defer ffi.SwapTempValue(original)
	oldEnabled := paramtable.Get().DataCoordCfg.SnapshotBatchCreateEnabled.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotBatchCreateEnabled.SwapTempValue(oldEnabled)
	for _, tc := range []struct {
		name            string
		collections     []*meta.CollectionInfo
		reserved        bool
		full            bool
		duplicate       bool
		replicating     bool
		secondary       bool
		disableV3       bool
		replicationErr  error
		allocationError error
		timestampError  error
		exclusionCount  int
		startError      error
		broadcastError  error
		want            error
		wantBroadcast   bool
	}{
		{name: "empty"},
		{name: "allocation unavailable", allocationError: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "multiple databases", collections: []*meta.CollectionInfo{{ID: 20, DatabaseName: "db2"}, {ID: 10, DatabaseName: "db1"}}, wantBroadcast: true},
		{name: "replicating cluster", collections: []*meta.CollectionInfo{{ID: 10}, {ID: 20, State: etcdpb.CollectionState_CollectionRestoring}}, replicating: true, wantBroadcast: true},
		{name: "replicated empty cluster", replicating: true, wantBroadcast: true},
		{name: "CDC cut timestamp unavailable", replicating: true, timestampError: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "too many private targets", replicating: true, exclusionCount: maxBatchRestoreExclusions + 1, want: merr.ErrServiceResourceInsufficient},
		{name: "secondary", replicating: true, secondary: true, want: merr.Error(merr.Status(broadcast.ErrNotPrimary))},
		{name: "replication requires V3", replicating: true, disableV3: true, want: merr.ErrOperationNotSupported},
		{name: "ambiguous CDC send", replicating: true, wantBroadcast: true, broadcastError: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "CDC task not created", replicating: true, wantBroadcast: true, broadcastError: broadcaster.ErrBroadcastTaskNotCreated, want: merr.ErrServiceInternal},
		{name: "replication role error", collections: []*meta.CollectionInfo{{ID: 10}}, replicationErr: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "duplicate", collections: []*meta.CollectionInfo{{ID: 10}}, duplicate: true, want: merr.ErrParameterInvalid},
		{name: "active same name", reserved: true, want: merr.ErrParameterInvalid},
		{name: "active other name", full: true, want: merr.ErrServiceResourceInsufficient},
		{name: "admission failure", startError: broadcast.ErrNotPrimary, want: merr.Error(merr.Status(broadcast.ErrNotPrimary))},
		{name: "broadcast failure", collections: []*meta.CollectionInfo{{ID: 10}}, broadcastError: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable, wantBroadcast: true},
		{name: "broadcast not created releases reservation", collections: []*meta.CollectionInfo{{ID: 10}}, broadcastError: broadcaster.ErrBroadcastTaskNotCreated, want: merr.ErrServiceInternal, wantBroadcast: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			jobs, err := snapshot.NewBatchSnapshotMeta(ctx, &testBatchCatalog{})
			require.NoError(t, err)
			a := &batchSnapshotAllocator{}
			defer mockey.Mock((*batchSnapshotAllocator).AllocID).Return(int64(42), tc.allocationError).Build().UnPatch()
			defer mockey.Mock((*batchSnapshotAllocator).AllocTimestamp).Return(uint64(1234), tc.timestampError).Build().UnPatch()
			if tc.exclusionCount != 0 {
				defer mockey.Mock((*metacache.Collections).UnpublishedRestoreIDs).Return(make([]int64, tc.exclusionCount)).Build().UnPatch()
			}
			s := &Server{meta: meta.NewMetaWithCollections(tc.collections...), domainMetas: domainMetas{snapshotMeta: &snapshot.SnapshotMeta{}}, allocator: a}
			s.batchSnapshotManager = snapshot.NewBatchSnapshotManager(ctx, jobs, s.meta, nil)
			if tc.reserved || tc.full {
				name := "other"
				if tc.reserved {
					name = "batch"
				}
				require.NoError(t, s.batchSnapshotManager.SubmitJob(ctx, &datapb.BatchSnapshotJob{
					JobId:        1,
					SnapshotName: name,
					State:        datapb.BatchSnapshotJobState_BatchSnapshotJobPending,
				}))
			}
			s.stateCode.Store(commonpb.StateCode_Healthy)
			api, ok := any(s).(createAllSnapshotsService)
			require.True(t, ok)
			defer mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				require.Equal(t, []message.ResourceKey{message.NewExclusiveClusterResourceKey()}, keys)
				return &embeddedBroadcastAPI{}, tc.startError
			}).Build().UnPatch()
			defer mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build().UnPatch()
			role := replicateutil.RolePrimary
			if tc.secondary {
				role = replicateutil.RoleSecondary
			}
			if tc.disableV3 {
				old := ffi.SwapTempValue("false")
				defer ffi.SwapTempValue(old)
			}
			defer mockey.Mock(ddl.GetReplicationRole).Return(role, tc.replicating, tc.replicationErr).Build().UnPatch()
			defer mockey.Mock((*snapshot.SnapshotMeta).HasSnapshotName).Return(tc.duplicate).Build().UnPatch()
			defer mockey.Mock(channel.GetClusterChannels).Return(message.ClusterChannels{Channels: []string{"p0", "p1"}, ControlChannel: funcutil.GetControlChannel("p0")}).Build().UnPatch()
			called := false
			defer mockey.Mock((*embeddedBroadcastAPI).Broadcast).To(func(_ *embeddedBroadcastAPI, _ context.Context, msg message.BroadcastMutableMessage) (*types2.BroadcastAppendResult, error) {
				called = true
				require.Equal(t, message.MessageTypeCreateAllSnapshots, msg.MessageType())
				require.Equal(t, uint64(1234), msg.BarrierTimeTick())
				require.True(t, msg.IsPChannelLevel())
				require.ElementsMatch(t, []string{funcutil.GetControlChannel("p0"), "p1"}, msg.BroadcastHeader().VChannels)
				if tc.replicating {
					require.False(t, msg.IsUnreplicable())
					require.True(t, message.IsAckBarrier(msg))
					require.Nil(t, s.batchSnapshotManager.GetJob(42))
					body := message.MustAsBroadcastCreateAllSnapshotsMessageV2(msg).MustBody()
					require.Equal(t, "batch", body.Name)
					require.Equal(t, "daily", body.Description)
					require.EqualValues(t, 60, body.CompactionProtectionSeconds)
					require.NotZero(t, body.DeadlineTime)
					require.Nil(t, body.Chunk)
					if len(tc.collections) > 0 {
						require.EqualValues(t, 1, body.TotalCollections)
						require.Equal(t, []int64{20}, body.ExcludedRestoreIds)
					} else {
						require.Zero(t, body.TotalCollections)
					}
					return &types2.BroadcastAppendResult{}, tc.broadcastError
				}
				require.True(t, msg.IsUnreplicable())
				require.Equal(t, message.BroadcastAckModeNone, msg.BroadcastHeader().AckMode)
				// Pre-broadcast reservation must already be durable with a short lease
				// and blocking compaction before any PChannel fence is appended.
				pre := s.batchSnapshotManager.GetJob(42)
				require.NotNil(t, pre)
				require.Empty(t, pre.PchannelFences)
				require.LessOrEqual(t, pre.DeadlineTime-pre.StartTime, uint64(snapshot.PreBroadcastLeaseTimeout.Milliseconds()))
				require.True(t, s.batchSnapshotManager.IsCollectionProtected(999, 5000))
				body := &messagespb.CreateAllSnapshotsMessageBody{}
				require.NoError(t, proto.Unmarshal(msg.Payload(), body))
				require.Empty(t, msg.Payload())
				return &types2.BroadcastAppendResult{}, tc.broadcastError
			}).Build().UnPatch()
			status, err := api.CreateAllSnapshots(t.Context(), &datapb.CreateAllSnapshotsRequest{Name: "batch", Description: "daily", CompactionProtectionSeconds: 60})
			require.NoError(t, err)
			if tc.want != nil {
				if broadcaster.IsBroadcastTaskNotCreated(tc.broadcastError) {
					require.Error(t, merr.Error(status.GetStatus()))
					require.Zero(t, status.JobId, "non-created broadcast must not expose active job_id")
					if tc.replicating {
						require.Nil(t, s.batchSnapshotManager.GetJob(42))
					} else {
						require.Equal(t, datapb.BatchSnapshotJobState_BatchSnapshotJobFailed, s.batchSnapshotManager.GetJob(42).GetState(), "non-created broadcast must immediately fail pre-broadcast reservation")
					}
					require.False(t, s.batchSnapshotManager.IsCollectionProtected(999, 5000), "failed pre-broadcast reservation must immediately release protection")
					require.Zero(t, s.batchSnapshotManager.ActiveCount())
				} else {
					require.ErrorIs(t, merr.Error(status.GetStatus()), tc.want)
					if tc.reserved {
						require.EqualValues(t, 1, status.JobId, "duplicate batch name must expose existing job_id for timeout recovery")
					}
					if tc.broadcastError != nil {
						require.EqualValues(t, 42, status.JobId, "ambiguous broadcast error must expose allocated job_id")
					}
				}
			} else {
				require.NoError(t, merr.Error(status.GetStatus()))
				require.EqualValues(t, 42, status.JobId)
				if len(tc.collections) == 0 && !tc.replicating {
					resp, err := s.GetCreateAllSnapshotsState(ctx, &datapb.GetCreateAllSnapshotsStateRequest{JobId: 42})
					require.NoError(t, err)
					require.EqualValues(t, 100, resp.GetInfo().GetProgress())
					require.Equal(t, datapb.BatchSnapshotJobState_BatchSnapshotJobCompleted, resp.GetInfo().GetState())
				}
			}
			require.Equal(t, tc.wantBroadcast, called)
		})
	}
}

func TestServerDescribeMaterializationBoundaries(t *testing.T) {
	paramtable.Init()
	flag := &paramtable.Get().DataCoordCfg.SnapshotMaterializeOnDescribe
	old := flag.SwapTempValue("true")
	defer flag.SwapTempValue(old)
	for _, tc := range []struct {
		name                                              string
		nilInfo, include, nilData, nilIdentity, changedID bool
		describeErr, materializeErr, formatErr, want      error
	}{
		{name: "materialized"},
		{name: "with collection", include: true},
		{name: "payload read failed", include: true, describeErr: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "missing info", nilInfo: true, want: merr.ErrDataIntegrity},
		{name: "missing content", include: true, nilData: true, want: merr.ErrDataIntegrity},
		{name: "missing content identity", include: true, nilIdentity: true, want: merr.ErrDataIntegrity},
		{name: "name reused", include: true, changedID: true, want: merr.ErrServiceUnavailable},
		{name: "publication failed", materializeErr: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "URI formatting failed", formatErr: merr.ErrServiceNotReady, want: merr.ErrServiceNotReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "small", StorageMode: datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV, MetakvPayloadBytes: 128}
			catalogInfo := info
			if tc.nilInfo {
				catalogInfo = nil
			}
			defer mockey.Mock((*snapshot.Manager).GetSnapshot).Return(catalogInfo, nil).Build().UnPatch()
			data := &snapshotstorage.SnapshotData{SnapshotInfo: proto.Clone(info).(*datapb.SnapshotInfo), Collection: &datapb.CollectionDescription{}}
			if tc.nilData {
				data = nil
			} else if tc.nilIdentity {
				data.SnapshotInfo = nil
			} else if tc.changedID {
				data.SnapshotInfo.Id = 2
			}
			defer mockey.Mock((*snapshot.Manager).DescribeSnapshot).Return(data, tc.describeErr).Build().UnPatch()
			defer mockey.Mock((*snapshot.Manager).MaterializeSnapshot).To(func(_ context.Context, source *datapb.SnapshotInfo) (string, error) {
				require.Same(t, info, source)
				return "files/snapshots/100/metadata/1.json", tc.materializeErr
			}).Build().UnPatch()
			defer mockey.Mock(snapshotstorage.BuildInstanceSnapshotURI).To(func(_ *objectstorage.Config, key string) (string, error) {
				require.Equal(t, "files/snapshots/100/metadata/1.json", key)
				return "https://example.test/published.json", tc.formatErr
			}).Build().UnPatch()
			manager := snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil)
			server := &Server{snapshotManager: manager}
			server.stateCode.Store(commonpb.StateCode_Healthy)
			response, err := server.DescribeSnapshot(t.Context(), &datapb.DescribeSnapshotRequest{CollectionId: 100, Name: "small", IncludeCollectionInfo: tc.include})
			require.NoError(t, err)
			if tc.want != nil {
				require.ErrorIs(t, merr.Error(response.GetStatus()), tc.want)
				return
			}
			require.NoError(t, merr.Error(response.GetStatus()))
			require.Equal(t, "https://example.test/published.json", response.GetSnapshotInfo().GetS3Location())
			require.True(t, response.GetSnapshotInfo().GetS3Materialized())
			require.Equal(t, datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV, response.GetSnapshotInfo().GetStorageMode())
			require.Equal(t, int64(128), response.GetSnapshotInfo().GetMetakvPayloadBytes())
			require.Empty(t, info.GetS3Location(), "API projection must not mutate catalog state")
			require.False(t, info.GetS3Materialized(), "API projection must not mutate catalog state")
			require.Equal(t, datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV, info.GetStorageMode())
		})
	}
}

func TestServer_GetCreateAllSnapshotsState(t *testing.T) {
	ctx := t.Context()
	s := &Server{}
	s.stateCode.Store(commonpb.StateCode_Abnormal)
	req := &datapb.GetCreateAllSnapshotsStateRequest{JobId: 42}
	result, err := s.GetCreateAllSnapshotsState(ctx, req)
	require.NoError(t, err)
	require.Error(t, merr.Error(result.GetStatus()))
	jobs, err := snapshot.NewBatchSnapshotMeta(ctx, &testBatchCatalog{})
	require.NoError(t, err)
	s.batchSnapshotManager = snapshot.NewBatchSnapshotManager(ctx, jobs, nil, nil)
	defer s.batchSnapshotManager.Close()
	s.stateCode.Store(commonpb.StateCode_Healthy)
	result, err = s.GetCreateAllSnapshotsState(ctx, req)
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(result.Status), merr.ErrParameterInvalid)
	start := uint64(time.Now().Add(-time.Second).UnixMilli())
	require.NoError(t, s.batchSnapshotManager.SubmitJob(ctx, &datapb.BatchSnapshotJob{JobId: 42, SnapshotName: "daily", StartTime: start, State: datapb.BatchSnapshotJobState_BatchSnapshotJobExecuting, TotalCollections: 10, SucceededCollections: 3, SkippedCollections: 1, FailedCollections: 2, Reason: "collection failed", Progress: 60}))
	result, err = s.GetCreateAllSnapshotsState(ctx, req)
	require.NoError(t, err)
	require.NoError(t, merr.Error(result.Status))
	info := result.Info
	require.GreaterOrEqual(t, info.TimeCost, uint64(1000))
	require.Equal(t, start, info.StartTime)
	require.EqualValues(t, 10, info.TotalCollections)
	require.EqualValues(t, 3, info.SucceededCollections)
	require.EqualValues(t, 1, info.SkippedCollections)
	require.EqualValues(t, 2, info.FailedCollections)
	require.EqualValues(t, 60, info.Progress)
	require.Equal(t, "collection failed", info.Reason)
}

func TestServer_BatchSnapshotDDLBeforeSegmentRetirement(t *testing.T) {
	for _, tc := range []struct {
		operation string
		run       func(context.Context, *Server) error
	}{
		{"TruncateCollection", func(ctx context.Context, s *Server) error {
			return s.DropSegmentsByTime(ctx, 42, map[string]uint64{"p_42v0": 200})
		}},
		{"DropPartition", func(ctx context.Context, s *Server) error {
			return s.NotifyDropPartition(ctx, "p_42v0", 42, []int64{2})
		}},
	} {
		t.Run(tc.operation, func(t *testing.T) {
			ctx := t.Context()
			collections, err := meta.NewMemoryMeta(t)
			require.NoError(t, err)
			collections.MetaStore.PutCollection(&meta.CollectionInfo{ID: 42, CreatedAt: 1})
			seg := meta.BuildSegment(42, 2, 3, "p_42v0")
			seg.State = commonpb.SegmentState_Flushed
			require.NoError(t, collections.AddSegment(ctx, seg))
			jobs, err := snapshot.NewBatchSnapshotMeta(ctx, collections.Catalog)
			require.NoError(t, err)
			s := &Server{meta: collections, batchSnapshotManager: snapshot.NewBatchSnapshotManager(ctx, jobs, collections, nil)}
			defer s.batchSnapshotManager.Close()
			s.stateCode.Store(commonpb.StateCode_Healthy)
			require.NoError(t, s.batchSnapshotManager.SubmitJob(ctx, &datapb.BatchSnapshotJob{JobId: 1, State: datapb.BatchSnapshotJobState_BatchSnapshotJobPending, CchannelFreezeTs: 100}))
			t.Run("marker unavailable", func(t *testing.T) {
				defer mockey.Mock((*datacoordkv.Catalog).Update).Return(merr.ErrServiceUnavailable).Build().UnPatch()
				require.ErrorIs(t, tc.run(ctx, s), merr.ErrServiceUnavailable)
				require.Equal(t, commonpb.SegmentState_Flushed, collections.Segments.GetSegment(3).GetState())
			})
			require.NoError(t, tc.run(ctx, s))
			require.Equal(t, commonpb.SegmentState_Dropped, collections.Segments.GetSegment(3).GetState())
			markers, err := metastore.ListBatchSnapshotInvalidations(ctx, collections.Catalog, 1)
			require.NoError(t, err)
			require.Equal(t, map[int64]string{42: tc.operation}, markers)
		})
	}
}

func TestBatchSnapshotRecoveryInstallsBarrierBeforeWorkers(t *testing.T) {
	ctx := t.Context()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.MetaStore.PutCollection(&meta.CollectionInfo{ID: 25, CreatedAt: 10, State: etcdpb.CollectionState_CollectionRestoring})
	mt.MetaStore.PutCollection(&meta.CollectionInfo{ID: 26, CreatedAt: 10, State: etcdpb.CollectionState_CollectionDropping})
	mt.MetaStore.PutCollection(&meta.CollectionInfo{ID: 42, CreatedAt: 150})
	require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveBatchSnapshotJob(&datapb.BatchSnapshotJob{JobId: 2, State: datapb.BatchSnapshotJobState_BatchSnapshotJobExecuting, CursorCollectionId: 10, CchannelFreezeTs: 100})))
	sm := snapshot.CreateTestSnapshotMetaLoaded(t)
	s := &Server{ctx: ctx, meta: mt, catalog: mt.Catalog, metaStore: mt.MetaStore, domainMetas: domainMetas{snapshotMeta: sm}}
	t.Run("catalog failure", func(t *testing.T) {
		defer mockey.Mock((*datacoordkv.Catalog).List).Return(metastore.ListResult{}, merr.ErrServiceUnavailable).Build().UnPatch()
		require.ErrorIs(t, s.initMeta(nil), merr.ErrServiceUnavailable)
		require.Nil(t, sm.BatchJobs)
	})
	require.NoError(t, s.initMeta(nil))
	require.True(t, sm.IsCollectionL0CompactionBlocked(11))
	require.False(t, sm.IsCollectionL0CompactionBlocked(25), "restoring collections must not be blocked by active batch snapshot barriers")
	require.True(t, sm.IsCollectionL0CompactionBlocked(26), "dropping collections created before freeze stay covered by the barrier")
	require.False(t, sm.IsCollectionL0CompactionBlocked(42))
	require.False(t, sm.IsCollectionL0CompactionBlocked(9))
	require.True(t, sm.IsSegmentGCBlocked(-1, 12))

	// invalidateBatchSnapshotCollection must share the same effective createdAt rule
	// so rolling back a CollectionRestoring collection does not write spurious markers.
	s.batchSnapshotManager = snapshot.NewBatchSnapshotManager(ctx, sm.BatchJobs, mt, nil)
	defer s.batchSnapshotManager.Close()
	require.NoError(t, s.invalidateBatchSnapshotCollection(ctx, 25, snapshot.DropCollectionOperation))
	markers, err := metastore.ListBatchSnapshotInvalidations(ctx, mt.Catalog, 2)
	require.NoError(t, err)
	require.Empty(t, markers)
}

func TestBatchSnapshotRPCsServiceNotReady(t *testing.T) {
	ctx := t.Context()
	paramtable.Init()
	oldEnabled := paramtable.Get().DataCoordCfg.SnapshotBatchCreateEnabled.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotBatchCreateEnabled.SwapTempValue(oldEnabled)
	s := &Server{}
	s.stateCode.Store(commonpb.StateCode_Healthy)

	createResp, err := s.CreateAllSnapshots(ctx, &datapb.CreateAllSnapshotsRequest{Name: "daily"})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(createResp.GetStatus()), merr.ErrServiceNotReady)

	stateResp, err := s.GetCreateAllSnapshotsState(ctx, &datapb.GetCreateAllSnapshotsStateRequest{JobId: 1})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(stateResp.GetStatus()), merr.ErrServiceNotReady)
}

func TestServerHandler_GenSnapshotRejectsTornSchemaAndIndex(t *testing.T) {
	ctx := t.Context()
	coll := &meta.CollectionInfo{
		ID: 10,
		Schema: &schemapb.CollectionSchema{
			Name:    "c1",
			Version: 2,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		},
		VChannelNames: []string{"ch0"},
	}
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.AddCollection(coll)
	idxMeta := &index.IndexMeta{}
	defer mockey.Mock((*index.IndexMeta).GetIndexesForCollection).Return([]*model.Index{
		{CollectionID: 10, IndexID: 1, FieldID: 999, IndexName: "orphan_json_idx"},
	}).Build().UnPatch()

	h := &ServerHandler{s: &Server{meta: mt, domainMetas: domainMetas{indexMeta: idxMeta}}}
	_, err = h.GenSnapshot(ctx, 10, []*msgpb.MsgPosition{{ChannelName: "ch0", Timestamp: 100}})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}
