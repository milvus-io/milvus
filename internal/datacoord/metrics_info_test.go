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

package datacoord

import (
	"context"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGetConnectedDataNodeMetrics(t *testing.T) {
	const nodeID int64 = 100
	nodeInfos := metricsinfo.DataNodeInfos{
		BaseComponentInfos: metricsinfo.BaseComponentInfos{
			Name: metricsinfo.ConstructComponentName(typeutil.DataNodeRole, nodeID),
			ID:   nodeID,
		},
	}
	response, err := metricsinfo.MarshalComponentInfos(nodeInfos)
	assert.NoError(t, err)

	dn := mocks.NewMockDataNodeClient(t)
	dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(&milvuspb.GetMetricsResponse{
		Status:        merr.Success(),
		Response:      response,
		ComponentName: nodeInfos.Name,
	}, nil).Once()

	nodeManager := session.NewMockNodeManager(t)
	nodeManager.EXPECT().GetClientIDs().Return([]int64{nodeID}).Once()
	nodeManager.EXPECT().GetClient(nodeID).Return(dn, nil).Once()

	svr := &Server{nodeManager: nodeManager}
	metrics := svr.getConnectedDataNodeMetrics(context.Background(), &milvuspb.GetMetricsRequest{})
	assert.Len(t, metrics, 1)
	assert.Equal(t, nodeInfos.Name, metrics[0].Name)
	assert.Equal(t, nodeID, metrics[0].ID)
}

func TestGetDataNodeMetrics(t *testing.T) {
	ctx := context.Background()

	mockNodeManager := session.NewMockNodeManager(t)
	creator := func(ctx context.Context, addr string, nodeID int64) (types.DataNodeClient, error) {
		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.GetMetricsRequest, option ...grpc.CallOption) (*milvuspb.GetMetricsResponse, error) {
			const nodeID = 100
			nodeInfos := metricsinfo.DataNodeInfos{
				BaseComponentInfos: metricsinfo.BaseComponentInfos{
					Name: metricsinfo.ConstructComponentName(typeutil.DataNodeRole, nodeID),
					ID:   nodeID,
				},
			}
			resp, err := metricsinfo.MarshalComponentInfos(nodeInfos)
			if err != nil {
				return &milvuspb.GetMetricsResponse{
					Status: &commonpb.Status{
						ErrorCode: commonpb.ErrorCode_UnexpectedError,
						Reason:    err.Error(),
					},
					Response:      "",
					ComponentName: metricsinfo.ConstructComponentName(typeutil.DataNodeRole, nodeID),
				}, nil
			}
			return &milvuspb.GetMetricsResponse{
				Status:        merr.Success(),
				Response:      resp,
				ComponentName: metricsinfo.ConstructComponentName(typeutil.DataNodeRole, nodeID),
			}, nil
		})
		return dn, nil
	}

	mockNodeManager.EXPECT().Startup(mock.Anything, mock.Anything).Return(nil)
	mockNodeManager.EXPECT().GetClient(mock.Anything).RunAndReturn(func(nodeID int64) (types.DataNodeClient, error) {
		switch nodeID {
		case 100:
			return creator(ctx, "127.0.0.1:10086", nodeID)
		case 101:
			dn := mocks.NewMockDataNodeClient(t)
			dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(nil, errors.New("mocked fail"))
			return dn, nil
		case 102:
			dn := mocks.NewMockDataNodeClient(t)
			dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(&milvuspb.GetMetricsResponse{
				Status: merr.Status(errors.New("mocked error")),
			}, nil)
			return dn, nil
		case 103:
			dn := mocks.NewMockDataNodeClient(t)
			dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(&milvuspb.GetMetricsResponse{
				Status:   merr.Success(),
				Response: `{"error_reason": 1}`,
			}, nil)
			return dn, nil

		default:
			return nil, errors.New("node not found")
		}
	})

	svr := newTestServer(t, func(svr *Server) {
		svr.nodeManager = mockNodeManager
	})
	defer closeTestServer(t, svr)
	// nil node
	req := &milvuspb.GetMetricsRequest{}
	_, err := svr.getDataNodeMetrics(ctx, req, 0)
	assert.Error(t, err)

	// mock datanode client
	info, err := svr.getDataNodeMetrics(ctx, req, 100)
	assert.NoError(t, err)
	assert.False(t, info.HasError)
	assert.Equal(t, metricsinfo.ConstructComponentName(typeutil.DataNodeRole, 100), info.Name)

	info, err = svr.getDataNodeMetrics(ctx, req, 101)
	assert.NoError(t, err)
	assert.True(t, info.HasError)

	info, err = svr.getDataNodeMetrics(ctx, req, 102)
	assert.NoError(t, err)
	assert.True(t, info.HasError)
	assert.Equal(t, "mocked error", info.ErrorReason)

	info, err = svr.getDataNodeMetrics(ctx, req, 103)
	assert.NoError(t, err)
	assert.True(t, info.HasError)
}

func TestGetSyncTaskMetrics(t *testing.T) {
	svr := Server{}
	t.Run("ReturnsCorrectJSON", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		tasks := []metricsinfo.SyncTask{
			{
				SegmentID:     1,
				BatchRows:     100,
				SegmentLevel:  "L0",
				TSFrom:        "t1",
				TSTo:          "t2",
				DeltaRowCount: 10,
				FlushSize:     1024,
				RunningTime:   "2h",
			},
		}
		tasksBytes, err := json.Marshal(tasks)
		assert.NoError(t, err)
		expectedJSON := string(tasksBytes)

		mockResp := &milvuspb.GetMetricsResponse{
			Status:   merr.Success(),
			Response: expectedJSON,
		}

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(mockResp, nil)

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		svr.nodeManager = nodeManager

		actualJSON, err := svr.getSyncTaskJSON(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, expectedJSON, actualJSON)
	})

	t.Run("ReturnsErrorOnRequestFailure", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(nil, errors.New("request failed"))

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		svr.nodeManager = nodeManager

		actualJSON, err := svr.getSyncTaskJSON(ctx, req)
		assert.Error(t, err)
		assert.Equal(t, "", actualJSON)
	})

	t.Run("ReturnsErrorOnUnmarshalFailure", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		mockResp := &milvuspb.GetMetricsResponse{
			Status:   merr.Success(),
			Response: `invalid json`,
		}

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(mockResp, nil)

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		svr.nodeManager = nodeManager

		actualJSON, err := svr.getSyncTaskJSON(ctx, req)
		assert.Error(t, err)
		assert.Equal(t, "", actualJSON)
	})

	t.Run("ReturnsEmptyJSONWhenNoTasks", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		mockResp := &milvuspb.GetMetricsResponse{
			Status:   merr.Success(),
			Response: "",
		}

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(mockResp, nil)

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		svr.nodeManager = nodeManager

		expectedJSON := "null"
		actualJSON, err := svr.getSyncTaskJSON(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, expectedJSON, actualJSON)
	})
}

func TestGetSegmentsJSON(t *testing.T) {
	svr := Server{}
	t.Run("ReturnsCorrectJSON", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		segments := []*metricsinfo.Segment{
			{
				SegmentID:    1,
				CollectionID: 100,
				PartitionID:  10,
				NumOfRows:    1000,
				State:        "Flushed",
			},
		}
		segmentsBytes, err := json.Marshal(segments)
		assert.NoError(t, err)
		expectedJSON := string(segmentsBytes)

		mockResp := &milvuspb.GetMetricsResponse{
			Status:   merr.Success(),
			Response: expectedJSON,
		}

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(mockResp, nil)

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		svr.nodeManager = nodeManager

		actualJSON, err := svr.getDataNodeSegmentsJSON(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, expectedJSON, actualJSON)
	})

	t.Run("ReturnsErrorOnRequestFailure", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(nil, errors.New("request failed"))

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		svr.nodeManager = nodeManager

		actualJSON, err := svr.getDataNodeSegmentsJSON(ctx, req)
		assert.Error(t, err)
		assert.Equal(t, "", actualJSON)
	})

	t.Run("ReturnsErrorOnUnmarshalFailure", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		mockResp := &milvuspb.GetMetricsResponse{
			Status:   merr.Success(),
			Response: `invalid json`,
		}

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(mockResp, nil)

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		svr.nodeManager = nodeManager

		actualJSON, err := svr.getDataNodeSegmentsJSON(ctx, req)
		assert.Error(t, err)
		assert.Equal(t, "", actualJSON)
	})

	t.Run("ReturnsEmptyJSONWhenNoSegments", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		mockResp := &milvuspb.GetMetricsResponse{
			Status:   merr.Success(),
			Response: "",
		}

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(mockResp, nil)

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		svr.nodeManager = nodeManager

		expectedJSON := "null"
		actualJSON, err := svr.getDataNodeSegmentsJSON(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, expectedJSON, actualJSON)
	})
}

func TestGetChannelsJSON(t *testing.T) {
	svr := Server{}
	t.Run("ReturnsCorrectJSON", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}

		channels := []*metricsinfo.Channel{
			{
				Name:         "channel1",
				CollectionID: 100,
				NodeID:       1,
			},
		}
		channelsBytes, err := json.Marshal(channels)
		assert.NoError(t, err)
		channelJSON := string(channelsBytes)

		mockResp := &milvuspb.GetMetricsResponse{
			Status:   merr.Success(),
			Response: channelJSON,
		}

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(mockResp, nil)

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		svr.nodeManager = nodeManager

		store := metacache.NewMetaStore(nil)
		store.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{"channel1": {Timestamp: 1000}})
		svr.meta = &meta.Meta{MetaStore: store}

		actualJSON, err := svr.getChannelsJSON(context.TODO(), req)
		assert.NoError(t, err)

		channels = []*metricsinfo.Channel{
			{
				Name:         "channel1",
				CollectionID: 100,
				NodeID:       1,
				CheckpointTS: tsoutil.PhysicalTimeFormat(1000),
			},
		}
		channelsBytes, err = json.Marshal(channels)
		assert.NoError(t, err)
		expectedJSON := string(channelsBytes)

		assert.Equal(t, expectedJSON, actualJSON)
	})

	t.Run("ReturnsErrorOnRequestFailure", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(nil, errors.New("request failed"))

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		svr.nodeManager = nodeManager

		svr.meta = meta.NewEmptyTestMeta()

		actualJSON, err := svr.getChannelsJSON(ctx, req)
		assert.Error(t, err)
		assert.Equal(t, "", actualJSON)
	})

	t.Run("ReturnsErrorOnUnmarshalFailure", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		mockResp := &milvuspb.GetMetricsResponse{
			Status:   merr.Success(),
			Response: `invalid json`,
		}

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(mockResp, nil)

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		svr.nodeManager = nodeManager

		svr.meta = meta.NewEmptyTestMeta()

		actualJSON, err := svr.getChannelsJSON(ctx, req)
		assert.Error(t, err)
		assert.Equal(t, "", actualJSON)
	})

	t.Run("ReturnsEmptyJSONWhenNoChannels", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		mockResp := &milvuspb.GetMetricsResponse{
			Status:   merr.Success(),
			Response: "",
		}

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(mockResp, nil)

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		svr.nodeManager = nodeManager

		svr.meta = meta.NewEmptyTestMeta()

		expectedJSON := "null"
		actualJSON, err := svr.getChannelsJSON(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, expectedJSON, actualJSON)
	})
}

func TestGetDistJSON(t *testing.T) {
	svr := Server{}
	nodeID := paramtable.GetNodeID()
	paramtable.SetNodeID(1)
	defer paramtable.SetNodeID(nodeID)

	t.Run("ReturnsCorrectJSON", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		svr.meta = &meta.Meta{
			Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
				1: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:            1,
						CollectionID:  1,
						PartitionID:   1,
						InsertChannel: "channel1",
						Level:         datapb.SegmentLevel_L1,
						State:         commonpb.SegmentState_Flushed,
					},
				},
			}),
		}

		segments := []*metricsinfo.Segment{
			{
				SegmentID:    1,
				State:        commonpb.SegmentState_Flushed.String(),
				CollectionID: 1,
				PartitionID:  1,
				Channel:      "channel1",
				Level:        datapb.SegmentLevel_L1.String(),
				NodeID:       1,
			},
		}
		dist := &metricsinfo.DataCoordDist{
			Segments: segments,
		}
		distBytes, err := json.Marshal(dist)
		assert.NoError(t, err)
		expectedJSON := string(distBytes)

		actualJSON := svr.getDistJSON(ctx, req)
		assert.Equal(t, expectedJSON, actualJSON)
	})

	t.Run("ReturnsEmptyJSONWhenNoDist", func(t *testing.T) {
		req := &milvuspb.GetMetricsRequest{}
		ctx := context.Background()

		metricsStore := metacache.NewMetaStore(nil)
		svr.meta = &meta.Meta{Segments: meta.NewSegmentsInfo(metricsStore), MetaStore: metricsStore}
		expectedJSON := "{}"
		actualJSON := svr.getDistJSON(ctx, req)
		assert.Equal(t, expectedJSON, actualJSON)
	})
}

func TestServer_getSegmentsJSON_PKLookup(t *testing.T) {
	coll := readinessCollection(readinessCollID, readinessVectorSchema())
	im := newReadinessIndexMeta(readinessCollID, map[int64]*model.Index{}, map[int64][]*model.SegmentIndex{
		1: {segmentIndex(1, -1, commonpb.IndexState_InProgress), segmentIndex(1, 100, commonpb.IndexState_Finished)},
		2: {segmentIndex(2, -1, commonpb.IndexState_Finished)},
	})
	mt := readinessMeta(coll, im)
	for id := int64(1); id <= 3; id++ {
		seg := readyFlushedSegment(id)
		seg.Level = datapb.SegmentLevel_L1
		seg.IsSorted = id == 3
		seg.IsInvisible = id == 2
		mt.Segments.SetSegment(id, seg)
	}
	s := &Server{meta: mt, domainMetas: domainMetas{indexMeta: im}}
	result, err := s.getSegmentsJSON(context.Background(), &milvuspb.GetMetricsRequest{}, gjson.Parse(`{"in":"dc"}`))
	require.NoError(t, err)
	segments := gjson.Parse(result).Array()
	require.Len(t, segments, 3)
	for _, seg := range segments {
		id := seg.Get("segment_id").Int()
		require.True(t, seg.Get("pk_lookup_ready").Exists())
		assert.Equal(t, id != 1, seg.Get("pk_lookup_ready").Bool())
		assert.Equal(t, id == 3, seg.Get("is_sorted").Bool())
		assert.Equal(t, id == 2, seg.Get("is_invisible").Bool())
	}
}

func TestServer_getSegmentsJSON(t *testing.T) {
	segIndexes := typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]()
	segIdx0 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx0.Insert(10, &model.SegmentIndex{
		SegmentID:           1000,
		CollectionID:        1,
		PartitionID:         2,
		NumRows:             10250,
		IndexID:             10,
		BuildID:             10000,
		NodeID:              1,
		IndexVersion:        0,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      12,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
	})
	segIndexes.Insert(1000, segIdx0)
	s := &Server{
		meta: &meta.Meta{
			Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
				1: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:            1,
						CollectionID:  1,
						PartitionID:   2,
						InsertChannel: "channel1",
					},
				},
			}),
		},
		domainMetas: domainMetas{
			indexMeta: &index.IndexMeta{
				SegmentIndexes: segIndexes,
				Indexes: map[UniqueID]map[UniqueID]*model.Index{
					1: {
						10: &model.Index{
							CollectionID: 1,
							FieldID:      100,
							IndexID:      10,
							IndexName:    "test_index",
							IsDeleted:    false,
						},
					},
				},
			},
		},
	}

	ctx := context.TODO()
	req := &milvuspb.GetMetricsRequest{}
	t.Run("valid request in dc", func(t *testing.T) {
		jsonReq := gjson.Parse(`{"in": "dc", "collection_id": 1}`)
		result, err := s.getSegmentsJSON(ctx, req, jsonReq)
		assert.NoError(t, err)
		assert.NotEmpty(t, result)
	})

	t.Run("invalid request", func(t *testing.T) {
		jsonReq := gjson.Parse(`{"in": "invalid"}`)
		result, err := s.getSegmentsJSON(ctx, req, jsonReq)
		assert.Error(t, err)
		assert.Empty(t, result)
	})

	t.Run("vaild request in dn", func(t *testing.T) {
		segments := []*metricsinfo.Segment{
			{
				SegmentID:    1,
				CollectionID: 100,
				PartitionID:  10,
				NumOfRows:    1000,
				State:        "Flushed",
			},
		}
		segmentsBytes, err := json.Marshal(segments)
		assert.NoError(t, err)
		expectedJSON := string(segmentsBytes)

		mockResp := &milvuspb.GetMetricsResponse{
			Status:   merr.Success(),
			Response: expectedJSON,
		}

		dn := mocks.NewMockDataNodeClient(t)
		dn.EXPECT().GetMetrics(mock.Anything, mock.Anything).Return(mockResp, nil)

		nodeManager := session.NewMockNodeManager(t)
		nodeManager.EXPECT().GetClient(mock.Anything).Return(dn, nil)
		nodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		s.nodeManager = nodeManager

		jsonReq := gjson.Parse(`{"in": "dn"}`)
		result, err := s.getSegmentsJSON(ctx, req, jsonReq)
		assert.NoError(t, err)
		assert.NotEmpty(t, result)

		jsonReq = gjson.Parse(`{}`)
		result, err = s.getSegmentsJSON(ctx, req, jsonReq)
		assert.NoError(t, err)
		assert.NotEmpty(t, result)
	})
}

func TestServer_ReportsIndexedRows(t *testing.T) {
	const (
		indexedCollID   = int64(1)
		growingCollID   = int64(2)
		unindexedCollID = int64(3)

		vectorIndexID  = int64(10)
		scalarIndexID  = int64(11)
		jsonIndexID    = int64(12)
		droppedIndexID = int64(13)
		structIndexID  = int64(14)
	)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "vector", DataType: schemapb.DataType_FloatVector},
		{FieldID: 101, Name: "scalar", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "json", DataType: schemapb.DataType_JSON},
	}, StructArrayFields: []*schemapb.StructArrayFieldSchema{{
		FieldID: 103, Name: "clips", Fields: []*schemapb.FieldSchema{
			{FieldID: 104, Name: "clip_vector", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector},
		},
	}}}
	jsonFlat := []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "INVERTED"},
		{Key: common.JSONCastTypeKey, Value: "JSON"},
	}
	build := func(segmentID, indexID int64, state commonpb.IndexState) *model.SegmentIndex {
		return &model.SegmentIndex{
			CollectionID: indexedCollID, SegmentID: segmentID, IndexID: indexID,
			BuildID: segmentID*100 + indexID, IndexState: state,
		}
	}

	im := newReadinessIndexMeta(indexedCollID, map[int64]*model.Index{
		vectorIndexID:  {CollectionID: indexedCollID, FieldID: 100, IndexID: vectorIndexID, IndexName: "vector_idx"},
		scalarIndexID:  {CollectionID: indexedCollID, FieldID: 101, IndexID: scalarIndexID, IndexName: "scalar_idx"},
		jsonIndexID:    {CollectionID: indexedCollID, FieldID: 102, IndexID: jsonIndexID, IndexName: "json_idx", IndexParams: jsonFlat},
		droppedIndexID: {CollectionID: indexedCollID, FieldID: 101, IndexID: droppedIndexID, IndexName: "dropped_idx", IsDeleted: true},
		structIndexID:  {CollectionID: indexedCollID, FieldID: 104, IndexID: structIndexID, IndexName: "clip_idx"},
	}, map[int64][]*model.SegmentIndex{
		1: {
			build(1, vectorIndexID, commonpb.IndexState_Finished),
			build(1, scalarIndexID, commonpb.IndexState_Finished),
			build(1, droppedIndexID, commonpb.IndexState_Finished),
			build(1, structIndexID, commonpb.IndexState_Finished),
		},
		2: {
			build(2, vectorIndexID, commonpb.IndexState_Finished),
			build(2, scalarIndexID, commonpb.IndexState_InProgress),
		},
		// Compacted away, but its index records stay until garbage collection.
		5: {build(5, vectorIndexID, commonpb.IndexState_Finished)},
	})
	im.Indexes[growingCollID] = map[int64]*model.Index{
		vectorIndexID: {CollectionID: growingCollID, FieldID: 100, IndexID: vectorIndexID, IndexName: "vector_idx"},
	}
	mt := readinessMeta(&meta.CollectionInfo{ID: indexedCollID, Schema: schema}, im)
	mt.AddCollection(&meta.CollectionInfo{ID: growingCollID, Schema: schema})
	mt.AddCollection(&meta.CollectionInfo{ID: unindexedCollID, Schema: schema})
	im.SetCollectionSchemaGetter(func(id int64) *schemapb.CollectionSchema { return mt.GetCollection(id).Schema })
	for _, seg := range []*datapb.SegmentInfo{
		{ID: 1, CollectionID: indexedCollID, NumOfRows: 100, State: commonpb.SegmentState_Flushed},
		{ID: 2, CollectionID: indexedCollID, NumOfRows: 200, State: commonpb.SegmentState_Flushing},
		{ID: 3, CollectionID: indexedCollID, NumOfRows: 400, State: commonpb.SegmentState_Flushed},
		{ID: 4, CollectionID: indexedCollID, NumOfRows: 1000, State: commonpb.SegmentState_Growing},
		{ID: 5, CollectionID: indexedCollID, NumOfRows: 5000, State: commonpb.SegmentState_Dropped},
		{ID: 8, CollectionID: indexedCollID, NumOfRows: 50, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0},
		{ID: 6, CollectionID: growingCollID, NumOfRows: 10, State: commonpb.SegmentState_Growing},
		{ID: 7, CollectionID: unindexedCollID, NumOfRows: 20, State: commonpb.SegmentState_Flushed},
	} {
		mt.Segments.SetSegment(seg.GetID(), &meta.SegmentInfo{SegmentInfo: seg})
	}
	s := &Server{meta: mt, domainMetas: domainMetas{indexMeta: im}}
	s.stateCode.Store(commonpb.StateCode_Healthy)

	ctx := context.Background()
	collections := s.getCollectionMetrics(ctx).Collections
	require.Len(t, collections, 3)
	assert.EqualValues(t, 1750, collections[indexedCollID].NumEntitiesTotal)
	assert.ElementsMatch(t, []*metricsinfo.DataCoordIndexInfo{
		{IndexName: "vector_idx", FieldID: 100, IsVectorIndex: true, NumEntitiesIndexed: 300},
		{IndexName: "scalar_idx", FieldID: 101, NumEntitiesIndexed: 100},
		// Served from the raw JSON of every flushed segment without a build, as DescribeIndex reports.
		{IndexName: "json_idx", FieldID: 102, NumEntitiesIndexed: 700},
		{IndexName: "clip_idx", FieldID: 104, IsVectorIndex: true, NumEntitiesIndexed: 100},
	}, collections[indexedCollID].IndexInfo)
	assert.Equal(t, []*metricsinfo.DataCoordIndexInfo{
		{IndexName: "vector_idx", FieldID: 100, IsVectorIndex: true},
	}, collections[growingCollID].IndexInfo)
	assert.EqualValues(t, 20, collections[unindexedCollID].NumEntitiesTotal)
	assert.Empty(t, collections[unindexedCollID].IndexInfo)

	// The in-process snapshot of the local quota path hands over the same counts.
	snapshot, err := s.ReadQuotaSnapshot(ctx, false)
	require.NoError(t, err)
	assert.ElementsMatch(t, collections[indexedCollID].IndexInfo, snapshot.IndexInfo[indexedCollID])

	// Indexed rows are recounted once the refresh interval has passed.
	builds, _ := im.SegmentIndexes.Get(2)
	builds.Insert(scalarIndexID, build(2, scalarIndexID, commonpb.IndexState_Finished))
	scalarRows := func() int64 {
		for _, info := range s.getCollectionMetrics(ctx).Collections[indexedCollID].IndexInfo {
			if info.IndexName == "scalar_idx" {
				return info.NumEntitiesIndexed
			}
		}
		return -1
	}
	assert.EqualValues(t, 100, scalarRows())
	s.indexInfo.refreshedAt = time.Now().Add(-indexInfoRefreshInterval)
	assert.EqualValues(t, 300, scalarRows())
}
