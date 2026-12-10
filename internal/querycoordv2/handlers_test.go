// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package querycoordv2

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGetChannelsFromQueryNode(t *testing.T) {
	mockCluster := session.NewMockCluster(t)
	nodeManager := session.NewNodeManager()
	nodeManager.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 1}))
	server := &Server{cluster: mockCluster, nodeMgr: nodeManager}
	req := &milvuspb.GetMetricsRequest{}
	expectedChannels := []*metricsinfo.Channel{
		{
			Name:           "channel1",
			WatchState:     "Healthy",
			LatestTimeTick: "1",
			NodeID:         int64(1),
			CollectionID:   int64(100),
		},
		{
			Name:           "channel2",
			WatchState:     "Healthy",
			LatestTimeTick: "2",
			NodeID:         int64(2),
			CollectionID:   int64(200),
		},
	}
	resp := &milvuspb.GetMetricsResponse{
		Response: func() string {
			data, _ := json.Marshal(expectedChannels)
			return string(data)
		}(),
	}
	mockCluster.EXPECT().GetMetrics(mock.Anything, mock.Anything, req).Return(resp, nil)
	result, err := server.getChannelsFromQueryNode(context.Background(), req)
	assert.NoError(t, err)

	var actualChannels []*metricsinfo.Channel
	err = json.Unmarshal([]byte(result), &actualChannels)
	assert.NoError(t, err)
	assert.Equal(t, expectedChannels, actualChannels)
}

func TestGetSegmentsFromQueryNode(t *testing.T) {
	mockCluster := session.NewMockCluster(t)
	nodeManager := session.NewNodeManager()
	nodeManager.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 1}))
	server := &Server{cluster: mockCluster, nodeMgr: nodeManager}
	expectedSegments := []*metricsinfo.Segment{
		{
			SegmentID:            1,
			PartitionID:          1,
			Channel:              "channel1",
			ResourceGroup:        "default",
			MemSize:              int64(1024),
			LoadedInsertRowCount: 100,
		},
		{
			SegmentID:            2,
			PartitionID:          1,
			Channel:              "channel2",
			ResourceGroup:        "default",
			MemSize:              int64(1024),
			LoadedInsertRowCount: 200,
		},
	}
	resp := &milvuspb.GetMetricsResponse{
		Response: func() string {
			data, _ := json.Marshal(expectedSegments)
			return string(data)
		}(),
	}
	req := &milvuspb.GetMetricsRequest{}
	mockCluster.EXPECT().GetMetrics(mock.Anything, mock.Anything, req).Return(resp, nil)

	result, err := server.getSegmentsFromQueryNode(context.Background(), req)
	assert.NoError(t, err)

	var actualSegments []*metricsinfo.Segment
	err = json.Unmarshal([]byte(result), &actualSegments)
	assert.NoError(t, err)
	assert.Equal(t, expectedSegments, actualSegments)
}

func TestServer_getSegmentsJSON(t *testing.T) {
	mockCluster := session.NewMockCluster(t)
	nodeManager := session.NewNodeManager()
	nodeManager.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 1}))
	server := &Server{cluster: mockCluster, nodeMgr: nodeManager}
	expectedSegments := []*metricsinfo.Segment{
		{
			SegmentID:            1,
			PartitionID:          1,
			Channel:              "channel1",
			ResourceGroup:        "default",
			MemSize:              int64(1024),
			LoadedInsertRowCount: 100,
		},
		{
			SegmentID:            2,
			PartitionID:          1,
			Channel:              "channel2",
			ResourceGroup:        "default",
			MemSize:              int64(1024),
			LoadedInsertRowCount: 200,
		},
	}
	resp := &milvuspb.GetMetricsResponse{
		Response: func() string {
			data, _ := json.Marshal(expectedSegments)
			return string(data)
		}(),
	}
	req := &milvuspb.GetMetricsRequest{}
	mockCluster.EXPECT().GetMetrics(mock.Anything, mock.Anything, req).Return(resp, nil)

	server.dist = meta.NewDistributionManager(nodeManager)
	server.dist.SegmentDistManager.Update(1, meta.SegmentFromInfo(&datapb.SegmentInfo{
		ID:            1,
		CollectionID:  1,
		PartitionID:   1,
		InsertChannel: "dmc0",
	}))

	ctx := context.TODO()

	t.Run("valid request in dc", func(t *testing.T) {
		jsonReq := gjson.Parse(`{"in": "qc", "collection_id": 1}`)
		result, err := server.getSegmentsJSON(ctx, req, jsonReq)
		assert.NoError(t, err)
		assert.NotEmpty(t, result)
	})

	t.Run("invalid request", func(t *testing.T) {
		jsonReq := gjson.Parse(`{"in": "invalid"}`)
		result, err := server.getSegmentsJSON(ctx, req, jsonReq)
		assert.Error(t, err)
		assert.Empty(t, result)
	})

	t.Run("valid request in qn", func(t *testing.T) {
		jsonReq := gjson.Parse(`{"in": "qn"}`)
		result, err := server.getSegmentsJSON(ctx, req, jsonReq)
		assert.NoError(t, err)
		assert.NotEmpty(t, result)
	})

	t.Run("valid request in qc", func(t *testing.T) {
		jsonReq := gjson.Parse(`{"in": "qc", "collection_id": 1}`)
		result, err := server.getSegmentsJSON(ctx, req, jsonReq)
		assert.NoError(t, err)
		assert.NotEmpty(t, result)
	})
}

func TestFillMetricsWithNodes_StreamingNodeRelabel(t *testing.T) {
	makeMetricResp := func(nodeID int64, nodeType string) *metricResp {
		infos := metricsinfo.QueryNodeInfos{
			BaseComponentInfos: metricsinfo.BaseComponentInfos{
				Name: metricsinfo.ConstructComponentName(nodeType, nodeID),
				Type: nodeType,
				ID:   nodeID,
			},
		}
		resp, _ := metricsinfo.MarshalComponentInfos(infos)
		return &metricResp{
			resp: &milvuspb.GetMetricsResponse{
				Status:   &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
				Response: resp,
			},
		}
	}

	t.Run("regular query node keeps querynode type", func(t *testing.T) {
		nodeManager := session.NewNodeManager()
		nodeManager.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID: 1,
			Labels: map[string]string{},
		}))
		server := &Server{nodeMgr: nodeManager}

		topo := &metricsinfo.QueryClusterTopology{
			ConnectedNodes: make([]metricsinfo.QueryNodeInfos, 0),
		}
		server.fillMetricsWithNodes(topo, []*metricResp{makeMetricResp(1, typeutil.QueryNodeRole)})

		assert.Len(t, topo.ConnectedNodes, 1)
		assert.Equal(t, typeutil.QueryNodeRole, topo.ConnectedNodes[0].Type)
		assert.Equal(t, metricsinfo.ConstructComponentName(typeutil.QueryNodeRole, 1), topo.ConnectedNodes[0].Name)
	})

	t.Run("embedded streaming node relabeled to streamingnode", func(t *testing.T) {
		nodeManager := session.NewNodeManager()
		nodeManager.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID: 2,
			Labels: map[string]string{
				sessionutil.LabelStreamingNodeEmbeddedQueryNode: "1",
			},
		}))
		server := &Server{nodeMgr: nodeManager}

		topo := &metricsinfo.QueryClusterTopology{
			ConnectedNodes: make([]metricsinfo.QueryNodeInfos, 0),
		}
		server.fillMetricsWithNodes(topo, []*metricResp{makeMetricResp(2, typeutil.QueryNodeRole)})

		assert.Len(t, topo.ConnectedNodes, 1)
		assert.Equal(t, typeutil.StreamingNodeRole, topo.ConnectedNodes[0].Type)
		assert.Equal(t, metricsinfo.ConstructComponentName(typeutil.StreamingNodeRole, 2), topo.ConnectedNodes[0].Name)
	})

	t.Run("legacy label also relabeled", func(t *testing.T) {
		nodeManager := session.NewNodeManager()
		nodeManager.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID: 3,
			Labels: map[string]string{
				sessionutil.LegacyLabelStreamingNodeEmbeddedQueryNode: "1",
			},
		}))
		server := &Server{nodeMgr: nodeManager}

		topo := &metricsinfo.QueryClusterTopology{
			ConnectedNodes: make([]metricsinfo.QueryNodeInfos, 0),
		}
		server.fillMetricsWithNodes(topo, []*metricResp{makeMetricResp(3, typeutil.QueryNodeRole)})

		assert.Len(t, topo.ConnectedNodes, 1)
		assert.Equal(t, typeutil.StreamingNodeRole, topo.ConnectedNodes[0].Type)
	})

	t.Run("mixed nodes correctly separated", func(t *testing.T) {
		nodeManager := session.NewNodeManager()
		// Node 10: regular query node
		nodeManager.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID: 10,
			Labels: map[string]string{},
		}))
		// Node 11: streaming node
		nodeManager.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID: 11,
			Labels: map[string]string{
				sessionutil.LabelStreamingNodeEmbeddedQueryNode: "1",
			},
		}))
		// Node 12: regular query node
		nodeManager.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID: 12,
			Labels: map[string]string{},
		}))
		server := &Server{nodeMgr: nodeManager}

		topo := &metricsinfo.QueryClusterTopology{
			ConnectedNodes: make([]metricsinfo.QueryNodeInfos, 0),
		}
		server.fillMetricsWithNodes(topo, []*metricResp{
			makeMetricResp(10, typeutil.QueryNodeRole),
			makeMetricResp(11, typeutil.QueryNodeRole),
			makeMetricResp(12, typeutil.QueryNodeRole),
		})

		assert.Len(t, topo.ConnectedNodes, 3)
		// Build a map for easy lookup
		typeByID := make(map[int64]string)
		for _, node := range topo.ConnectedNodes {
			typeByID[node.ID] = node.Type
		}
		assert.Equal(t, typeutil.QueryNodeRole, typeByID[10])
		assert.Equal(t, typeutil.StreamingNodeRole, typeByID[11])
		assert.Equal(t, typeutil.QueryNodeRole, typeByID[12])
	})

	t.Run("node not in nodeMgr keeps original type", func(t *testing.T) {
		nodeManager := session.NewNodeManager()
		// Don't add node 99 to the manager
		server := &Server{nodeMgr: nodeManager}

		topo := &metricsinfo.QueryClusterTopology{
			ConnectedNodes: make([]metricsinfo.QueryNodeInfos, 0),
		}
		server.fillMetricsWithNodes(topo, []*metricResp{makeMetricResp(99, typeutil.QueryNodeRole)})

		assert.Len(t, topo.ConnectedNodes, 1)
		assert.Equal(t, typeutil.QueryNodeRole, topo.ConnectedNodes[0].Type)
	})
}

func TestQueryNodeMetricsRetainFailedNodeIDs(t *testing.T) {
	cluster := session.NewMockCluster(t)
	nodes := session.NewNodeManager()
	server := &Server{cluster: cluster, nodeMgr: nodes}
	req := &milvuspb.GetMetricsRequest{}
	for id := int64(10); id < 14; id++ {
		nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: id}))
	}
	cluster.EXPECT().GetMetrics(mock.Anything, int64(10), req).Return(nil, context.DeadlineExceeded)
	cluster.EXPECT().GetMetrics(mock.Anything, int64(11), req).Return(&milvuspb.GetMetricsResponse{
		Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_UnexpectedError, Reason: "unavailable"},
	}, nil)
	cluster.EXPECT().GetMetrics(mock.Anything, int64(12), req).Return(&milvuspb.GetMetricsResponse{Response: "invalid JSON"}, nil)
	healthy := metricsinfo.QueryNodeInfos{BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 13}}
	payload, err := json.Marshal(healthy)
	require.NoError(t, err)
	cluster.EXPECT().GetMetrics(mock.Anything, int64(13), req).Return(&milvuspb.GetMetricsResponse{Response: string(payload)}, nil)

	topo := &metricsinfo.QueryClusterTopology{}
	server.fillMetricsWithNodes(topo, server.tryGetNodesMetrics(context.Background(), req, nodes.GetAll()...))
	failed := make(map[int64]bool)
	for _, node := range topo.ConnectedNodes {
		failed[node.ID] = node.HasError
		if node.HasError {
			require.NotEmpty(t, node.ErrorReason)
		}
	}
	require.Equal(t, map[int64]bool{10: true, 11: true, 12: true, 13: false}, failed)
}
