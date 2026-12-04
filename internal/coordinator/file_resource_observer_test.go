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

package coordinator

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	dcsession "github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/mocks"
	qcsession "github.com/milvus-io/milvus/internal/querycoordv2/session"
	mockrootcoord "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func healthyFileResourceCoord() commonpb.StateCode { return commonpb.StateCode_Healthy }

var healthyFileResourceCoords = fileResourceCoordStates{
	root: healthyFileResourceCoord, query: healthyFileResourceCoord, data: healthyFileResourceCoord,
}

type FileResourceObserverSuite struct {
	suite.Suite

	ctx      context.Context
	observer *FileResourceObserver
}

func (s *FileResourceObserverSuite) SetupSuite() {
	paramtable.Init()
}

func (s *FileResourceObserverSuite) SetupTest() {
	s.ctx = context.Background()
	s.observer = NewFileResourceObserver(s.ctx, healthyFileResourceCoord, healthyFileResourceCoord, healthyFileResourceCoord)
}

func (s *FileResourceObserverSuite) TearDownTest() {
	if s.observer != nil {
		s.observer.Stop()
	}
}

func (s *FileResourceObserverSuite) TestNewFileResourceObserver() {
	observer := NewFileResourceObserver(s.ctx, healthyFileResourceCoord, healthyFileResourceCoord, healthyFileResourceCoord)
	s.NotNil(observer)
	s.NotNil(observer.distribution)
	s.NotNil(observer.notifyCh)
	s.NotNil(observer.closeCh)
	s.Equal(fileresource.CloseMode, observer.proxyMode)
}

func (s *FileResourceObserverSuite) TestStartStop() {
	s.Run("start_with_sync_mode_and_no_resources", func() {
		qnManager := qcsession.NewNodeManager()
		qnManager.Add(qcsession.NewNodeInfo(qcsession.ImmutableNodeInfo{NodeID: 1}))
		mockCluster := qcsession.NewMockCluster(s.T())
		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			notifyCh:     make(chan struct{}, 1),
			closeCh:      make(chan struct{}),
			qnMode:       fileresource.SyncMode,
			dnMode:       fileresource.CloseMode,
			qnManager:    qnManager,
			cluster:      mockCluster,
		}

		// A non-zero version with no current resources represents a restart after
		// all resources were removed. Startup should not issue an empty sync RPC.
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().HasFileResource(mock.Anything).Return(false).Twice()
		observer.meta = mockMeta

		// Simulate a node registration notification during coordinator startup.
		if !observer.IsEmpty() {
			observer.Notify()
		}
		observer.Start()
		// Start should be idempotent
		observer.Start()
		s.Empty(observer.notifyCh)

		observer.Stop()
		// Stop should be idempotent
		observer.Stop()
	})

	s.Run("start_preserves_pending_mutation_retry", func() {
		qnManager := qcsession.NewNodeManager()
		qnManager.Add(qcsession.NewNodeInfo(qcsession.ImmutableNodeInfo{NodeID: 1}))
		mockCluster := qcsession.NewMockCluster(s.T())
		mockCluster.EXPECT().SyncFileResource(mock.Anything, int64(1), mock.MatchedBy(func(req *internalpb.SyncFileResourceRequest) bool {
			return len(req.GetResources()) == 0 && req.GetVersion() == 2
		})).Return(merr.Success(), nil).Once()
		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			notifyCh:     make(chan struct{}, 1),
			closeCh:      make(chan struct{}),
			qnMode:       fileresource.SyncMode,
			dnMode:       fileresource.CloseMode,
			qnManager:    qnManager,
			cluster:      mockCluster,
		}

		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().HasFileResource(mock.Anything).Return(false).Once()
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(nil, uint64(2)).Twice()
		observer.meta = mockMeta

		// Mutation retries use the unconditional notification path and must not be
		// discarded just because the observer starts with an empty resource list.
		observer.Notify()
		observer.Start()
		s.Eventually(func() bool {
			info, ok := observer.distribution.Get(1)
			return ok && info.Version == 2
		}, time.Second, 10*time.Millisecond)
		observer.Stop()
	})

	s.Run("start_with_sync_mode_and_resources", func() {
		qnManager := qcsession.NewNodeManager()
		qnManager.Add(qcsession.NewNodeInfo(qcsession.ImmutableNodeInfo{NodeID: 1}))
		mockCluster := qcsession.NewMockCluster(s.T())
		mockCluster.EXPECT().SyncFileResource(mock.Anything, int64(1), mock.Anything).Return(merr.Success(), nil).Once()
		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			notifyCh:     make(chan struct{}, 1),
			closeCh:      make(chan struct{}),
			qnMode:       fileresource.SyncMode,
			dnMode:       fileresource.CloseMode,
			qnManager:    qnManager,
			cluster:      mockCluster,
		}

		resources := []*internalpb.FileResourceInfo{{Name: "test"}}
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().HasFileResource(mock.Anything).Return(true).Once()
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(resources, uint64(1)).Twice()
		observer.meta = mockMeta

		observer.Start()
		s.Eventually(func() bool {
			info, ok := observer.distribution.Get(1)
			return ok && info.Version == 1
		}, time.Second, 10*time.Millisecond)
		observer.Stop()
	})

	s.Run("start_with_download_mode", func() {
		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			notifyCh:     make(chan struct{}, 1),
			closeCh:      make(chan struct{}),
			qnMode:       fileresource.CloseMode,
			dnMode:       fileresource.RefMode,
		}

		observer.Start()
		observer.Stop()
	})

	s.Run("start_with_proxy_sync_mode", func() {
		resources := []*internalpb.FileResourceInfo{{Name: "test"}}
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().HasFileResource(mock.Anything).Return(true).Once()
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(resources, uint64(2)).Twice()

		proxyManager := proxyutil.NewProxyClientManager(nil)
		proxyClient := mocks.NewMockProxyClient(s.T())
		proxyClient.EXPECT().SyncFileResource(mock.Anything, mock.Anything).
			Run(func(_ context.Context, req *internalpb.SyncFileResourceRequest, _ ...grpc.CallOption) {
				s.Equal(uint64(2), req.GetVersion())
				s.Equal(resources, req.GetResources())
			}).
			Return(merr.Success(), nil).Once()
		proxyManager.GetProxyClients().Insert(200, proxyClient)

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			notifyCh:     make(chan struct{}, 1),
			closeCh:      make(chan struct{}),
			qnMode:       fileresource.CloseMode,
			dnMode:       fileresource.CloseMode,
			proxyMode:    fileresource.SyncMode,
			proxyManager: proxyManager,
			meta:         mockMeta,
		}
		s.T().Cleanup(observer.Stop)

		observer.Start()
		observer.Start()
		// The distribution is updated after the sync RPC returns.
		s.Require().Eventually(func() bool {
			info, ok := observer.distribution.Get(200)
			return ok && info.NodeType == Proxy && info.Version == 2
		}, time.Second, 10*time.Millisecond)

		observer.Stop()
		observer.Stop()
	})
}

func (s *FileResourceObserverSuite) TestNotify() {
	observer := &FileResourceObserver{
		ctx:          s.ctx,
		distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
		notifyCh:     make(chan struct{}, 1),
		closeCh:      make(chan struct{}),
	}

	// First notify should succeed
	observer.Notify()
	s.Len(observer.notifyCh, 1)

	// Second notify should not block (channel already has a message)
	observer.Notify()
	s.Len(observer.notifyCh, 1)
}

func (s *FileResourceObserverSuite) TestIsEmpty() {
	observer := &FileResourceObserver{ctx: s.ctx, states: healthyFileResourceCoords}
	s.True(observer.IsEmpty())

	mockMeta := mockrootcoord.NewIMetaTable(s.T())
	mockMeta.EXPECT().HasFileResource(mock.Anything).Return(false).Once()
	mockMeta.EXPECT().HasFileResource(mock.Anything).Return(true).Once()
	observer.meta = mockMeta
	s.True(observer.IsEmpty())
	s.False(observer.IsEmpty())
}

func (s *FileResourceObserverSuite) TestCheckNodeSynced() {
	s.Run("meta_not_ready", func() {
		observer := &FileResourceObserver{
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         nil,
		}
		s.False(observer.CheckNodeSynced(1))
	})

	s.Run("no_resource_ever_added", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(nil, uint64(0))

		observer := &FileResourceObserver{
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
		}
		s.True(observer.CheckNodeSynced(1))
	})

	s.Run("empty_resources_after_removal", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(nil, uint64(2))

		observer := &FileResourceObserver{
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
		}
		s.True(observer.CheckNodeSynced(1))
	})

	s.Run("has_resources_node_not_synced", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return([]*internalpb.FileResourceInfo{
			{Name: "test"},
		}, uint64(1))

		observer := &FileResourceObserver{
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
		}
		s.False(observer.CheckNodeSynced(1))
	})

	s.Run("has_resources_node_synced", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return([]*internalpb.FileResourceInfo{
			{Name: "test"},
		}, uint64(1))

		observer := &FileResourceObserver{
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
		}
		observer.distribution.Insert(1, &NodeInfo{NodeID: 1, NodeType: QueryNode, Version: 1})
		s.True(observer.CheckNodeSynced(1))
	})
}

func (s *FileResourceObserverSuite) TestCheckAllQnReady() {
	s.Run("meta_not_ready", func() {
		observer := &FileResourceObserver{
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         nil,
		}
		err := observer.CheckAllQnReady()
		s.Error(err)
	})

	s.Run("no_resource_ever_added", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(nil, uint64(0))

		observer := &FileResourceObserver{
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
		}
		err := observer.CheckAllQnReady()
		s.NoError(err)
	})

	s.Run("empty_resources_after_removal", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(nil, uint64(2))

		observer := &FileResourceObserver{
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
		}
		err := observer.CheckAllQnReady()
		s.NoError(err)
	})

	s.Run("all_query_nodes_synced", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return([]*internalpb.FileResourceInfo{
			{Name: "test"},
		}, uint64(2))

		observer := &FileResourceObserver{
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
		}
		observer.distribution.Insert(1, &NodeInfo{NodeID: 1, NodeType: QueryNode, Version: 2})
		observer.distribution.Insert(2, &NodeInfo{NodeID: 2, NodeType: QueryNode, Version: 3})

		err := observer.CheckAllQnReady()
		s.NoError(err)
	})

	s.Run("some_query_nodes_not_synced", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return([]*internalpb.FileResourceInfo{
			{Name: "test"},
		}, uint64(5))

		observer := &FileResourceObserver{
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
		}
		observer.distribution.Insert(1, &NodeInfo{NodeID: 1, NodeType: QueryNode, Version: 5})
		observer.distribution.Insert(2, &NodeInfo{NodeID: 2, NodeType: QueryNode, Version: 3}) // not synced

		err := observer.CheckAllQnReady()
		s.Error(err)
	})

	s.Run("data_nodes_not_checked", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return([]*internalpb.FileResourceInfo{
			{Name: "test"},
		}, uint64(5))

		observer := &FileResourceObserver{
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
		}
		// DataNode with old version should not cause error
		observer.distribution.Insert(1, &NodeInfo{NodeID: 1, NodeType: DataNode, Version: 1})

		err := observer.CheckAllQnReady()
		s.NoError(err)
	})
}

func (s *FileResourceObserverSuite) TestSync() {
	s.Run("skip_initial_sync_before_any_resource_is_added", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(nil, uint64(0))

		mockCluster := qcsession.NewMockCluster(s.T())
		qnManager := qcsession.NewNodeManager()
		qnManager.Add(qcsession.NewNodeInfo(qcsession.ImmutableNodeInfo{NodeID: 1}))
		mockDNManager := dcsession.NewMockNodeManager(s.T())
		proxyManager := proxyutil.NewProxyClientManager(nil)
		proxyManager.GetProxyClients().Insert(200, mocks.NewMockProxyClient(s.T()))

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnManager:    qnManager,
			dnManager:    mockDNManager,
			cluster:      mockCluster,
			proxyManager: proxyManager,
			qnMode:       fileresource.SyncMode,
			dnMode:       fileresource.SyncMode,
			proxyMode:    fileresource.SyncMode,
		}

		err := observer.Sync()
		s.NoError(err)
		s.Equal(0, observer.distribution.Len())
	})

	s.Run("sync_empty_resources_after_last_resource_is_removed", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(nil, uint64(2))

		mockCluster := qcsession.NewMockCluster(s.T())
		mockCluster.EXPECT().SyncFileResource(mock.Anything, int64(1), mock.MatchedBy(func(req *internalpb.SyncFileResourceRequest) bool {
			return req.GetVersion() == 2 && len(req.GetResources()) == 0
		})).Return(merr.Success(), nil)

		qnManager := qcsession.NewNodeManager()
		qnManager.Add(qcsession.NewNodeInfo(qcsession.ImmutableNodeInfo{NodeID: 1}))

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnManager:    qnManager,
			cluster:      mockCluster,
			qnMode:       fileresource.SyncMode,
			dnMode:       fileresource.CloseMode,
		}
		err := observer.Sync()
		s.NoError(err)
	})

	s.Run("sync_empty_resources_failure", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(nil, uint64(2))

		mockCluster := qcsession.NewMockCluster(s.T())
		mockCluster.EXPECT().SyncFileResource(mock.Anything, int64(1), mock.Anything).Return(nil, errors.New("rpc error"))

		qnManager := qcsession.NewNodeManager()
		qnManager.Add(qcsession.NewNodeInfo(qcsession.ImmutableNodeInfo{NodeID: 1}))

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnManager:    qnManager,
			cluster:      mockCluster,
			qnMode:       fileresource.SyncMode,
			dnMode:       fileresource.CloseMode,
		}

		err := observer.Sync()
		s.Error(err)
	})

	s.Run("sync_query_nodes_success", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		resources := []*internalpb.FileResourceInfo{{Name: "test"}}
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(resources, uint64(1))

		mockCluster := qcsession.NewMockCluster(s.T())
		mockCluster.EXPECT().SyncFileResource(mock.Anything, int64(1), mock.Anything).Return(merr.Success(), nil)

		qnManager := qcsession.NewNodeManager()
		qnManager.Add(qcsession.NewNodeInfo(qcsession.ImmutableNodeInfo{NodeID: 1}))

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnManager:    qnManager,
			cluster:      mockCluster,
			qnMode:       fileresource.SyncMode,
			dnMode:       fileresource.CloseMode,
		}

		err := observer.Sync()
		s.NoError(err)

		// Verify node was added to distribution
		info, ok := observer.distribution.Get(1)
		s.True(ok)
		s.Equal(int64(1), info.NodeID)
		s.Equal(QueryNode, info.NodeType)
		s.Equal(uint64(1), info.Version)
	})

	s.Run("sync_query_nodes_already_synced", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		resources := []*internalpb.FileResourceInfo{{Name: "test"}}
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(resources, uint64(1))

		mockCluster := qcsession.NewMockCluster(s.T())
		// SyncFileResource should NOT be called since node already synced

		qnManager := qcsession.NewNodeManager()
		qnManager.Add(qcsession.NewNodeInfo(qcsession.ImmutableNodeInfo{NodeID: 1}))

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnManager:    qnManager,
			cluster:      mockCluster,
			qnMode:       fileresource.SyncMode,
			dnMode:       fileresource.CloseMode,
		}
		// Pre-populate distribution with same version
		observer.distribution.Insert(1, &NodeInfo{NodeID: 1, NodeType: QueryNode, Version: 1})

		err := observer.Sync()
		s.NoError(err)
	})

	s.Run("sync_query_nodes_rpc_error", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		resources := []*internalpb.FileResourceInfo{{Name: "test"}}
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(resources, uint64(1))

		mockCluster := qcsession.NewMockCluster(s.T())
		mockCluster.EXPECT().SyncFileResource(mock.Anything, int64(1), mock.Anything).Return(nil, errors.New("rpc error"))

		qnManager := qcsession.NewNodeManager()
		qnManager.Add(qcsession.NewNodeInfo(qcsession.ImmutableNodeInfo{NodeID: 1}))

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnManager:    qnManager,
			cluster:      mockCluster,
			qnMode:       fileresource.SyncMode,
			dnMode:       fileresource.CloseMode,
		}

		err := observer.Sync()
		s.Error(err)
	})

	s.Run("sync_query_nodes_status_error", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		resources := []*internalpb.FileResourceInfo{{Name: "test"}}
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(resources, uint64(1))

		mockCluster := qcsession.NewMockCluster(s.T())
		mockCluster.EXPECT().SyncFileResource(mock.Anything, int64(1), mock.Anything).Return(&commonpb.Status{
			ErrorCode: commonpb.ErrorCode_UnexpectedError,
			Reason:    "sync failed",
		}, nil)

		qnManager := qcsession.NewNodeManager()
		qnManager.Add(qcsession.NewNodeInfo(qcsession.ImmutableNodeInfo{NodeID: 1}))

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnManager:    qnManager,
			cluster:      mockCluster,
			qnMode:       fileresource.SyncMode,
			dnMode:       fileresource.CloseMode,
		}

		err := observer.Sync()
		s.Error(err)
	})

	s.Run("sync_data_nodes_success", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		resources := []*internalpb.FileResourceInfo{{Name: "test"}}
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(resources, uint64(1))

		mockDNClient := mocks.NewMockDataNodeClient(s.T())
		mockDNClient.EXPECT().SyncFileResource(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		mockDNManager := dcsession.NewMockNodeManager(s.T())
		mockDNManager.EXPECT().GetClientIDs().Return([]int64{100})
		mockDNManager.EXPECT().GetClient(int64(100)).Return(mockDNClient, nil)

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			dnManager:    mockDNManager,
			qnMode:       fileresource.CloseMode,
			dnMode:       fileresource.SyncMode,
		}

		err := observer.Sync()
		s.NoError(err)

		// Verify node was added to distribution
		info, ok := observer.distribution.Get(100)
		s.True(ok)
		s.Equal(int64(100), info.NodeID)
		s.Equal(DataNode, info.NodeType)
		s.Equal(uint64(1), info.Version)
	})

	s.Run("sync_data_nodes_get_client_error", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		resources := []*internalpb.FileResourceInfo{{Name: "test"}}
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(resources, uint64(1))

		mockDNManager := dcsession.NewMockNodeManager(s.T())
		mockDNManager.EXPECT().GetClientIDs().Return([]int64{100})
		mockDNManager.EXPECT().GetClient(int64(100)).Return(nil, errors.New("client not found"))

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			dnManager:    mockDNManager,
			qnMode:       fileresource.CloseMode,
			dnMode:       fileresource.SyncMode,
		}

		err := observer.Sync()
		s.Error(err)
	})

	s.Run("sync_proxy_success", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		resources := []*internalpb.FileResourceInfo{{Name: "test"}}
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(resources, uint64(2))

		proxyManager := proxyutil.NewProxyClientManager(nil)
		proxyClient := mocks.NewMockProxyClient(s.T())
		proxyClient.EXPECT().SyncFileResource(mock.Anything, mock.Anything).Return(merr.Success(), nil)
		proxyManager.GetProxyClients().Insert(200, proxyClient)

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnMode:       fileresource.CloseMode,
			dnMode:       fileresource.CloseMode,
			proxyMode:    fileresource.SyncMode,
			proxyManager: proxyManager,
		}

		s.NoError(observer.Sync())
		info, ok := observer.distribution.Get(200)
		s.True(ok)
		s.Equal(Proxy, info.NodeType)
		s.Equal(uint64(2), info.Version)
	})

	s.Run("sync_proxy_failure", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return([]*internalpb.FileResourceInfo{{Name: "test"}}, uint64(2))

		proxyManager := proxyutil.NewProxyClientManager(nil)
		proxyClient := mocks.NewMockProxyClient(s.T())
		proxyClient.EXPECT().SyncFileResource(mock.Anything, mock.Anything).Return(merr.Status(merr.ErrServiceUnavailable), nil)
		proxyManager.GetProxyClients().Insert(200, proxyClient)

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnMode:       fileresource.CloseMode,
			dnMode:       fileresource.CloseMode,
			proxyMode:    fileresource.SyncMode,
			proxyManager: proxyManager,
		}

		s.ErrorIs(observer.Sync(), merr.ErrServiceUnavailable)
		_, ok := observer.distribution.Get(200)
		s.False(ok)
	})

	s.Run("sync_proxy_rpc_error", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return([]*internalpb.FileResourceInfo{{Name: "test"}}, uint64(2))

		expectedErr := errors.New("proxy rpc error")
		proxyManager := proxyutil.NewProxyClientManager(nil)
		proxyClient := mocks.NewMockProxyClient(s.T())
		proxyClient.EXPECT().SyncFileResource(mock.Anything, mock.Anything).Return(nil, expectedErr)
		proxyManager.GetProxyClients().Insert(200, proxyClient)

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnMode:       fileresource.CloseMode,
			dnMode:       fileresource.CloseMode,
			proxyMode:    fileresource.SyncMode,
			proxyManager: proxyManager,
		}

		s.ErrorIs(observer.Sync(), expectedErr)
		_, ok := observer.distribution.Get(200)
		s.False(ok)
	})

	s.Run("sync_proxy_unimplemented_is_compatible", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return([]*internalpb.FileResourceInfo{{Name: "test"}}, uint64(2))

		proxyManager := proxyutil.NewProxyClientManager(nil)
		proxyClient := mocks.NewMockProxyClient(s.T())
		proxyClient.EXPECT().SyncFileResource(mock.Anything, mock.Anything).
			Return(nil, merr.WrapErrServiceUnimplemented(errors.New("SyncFileResource is not implemented")))
		proxyManager.GetProxyClients().Insert(200, proxyClient)

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnMode:       fileresource.CloseMode,
			dnMode:       fileresource.CloseMode,
			proxyMode:    fileresource.SyncMode,
			proxyManager: proxyManager,
		}

		s.NoError(observer.Sync())
		info, ok := observer.distribution.Get(200)
		s.True(ok)
		s.Equal(int64(200), info.NodeID)
		s.Equal(Proxy, info.NodeType)
		s.Equal(uint64(2), info.Version)
	})

	s.Run("skip_synced_proxy", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return([]*internalpb.FileResourceInfo{{Name: "test"}}, uint64(2))

		proxyManager := proxyutil.NewProxyClientManager(nil)
		proxyClient := mocks.NewMockProxyClient(s.T())
		proxyManager.GetProxyClients().Insert(200, proxyClient)

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnMode:       fileresource.CloseMode,
			dnMode:       fileresource.CloseMode,
			proxyMode:    fileresource.SyncMode,
			proxyManager: proxyManager,
		}
		observer.distribution.Insert(200, &NodeInfo{NodeID: 200, NodeType: Proxy, Version: 2})

		s.NoError(observer.Sync())
		info, ok := observer.distribution.Get(200)
		s.True(ok)
		s.Equal(uint64(2), info.Version)
	})

	s.Run("sync_only_outdated_proxy", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return([]*internalpb.FileResourceInfo{{Name: "test"}}, uint64(2))

		proxyManager := proxyutil.NewProxyClientManager(nil)
		syncedClient := mocks.NewMockProxyClient(s.T())
		outdatedClient := mocks.NewMockProxyClient(s.T())
		outdatedClient.EXPECT().SyncFileResource(mock.Anything, mock.Anything).Return(merr.Success(), nil)
		proxyManager.GetProxyClients().Insert(200, syncedClient)
		proxyManager.GetProxyClients().Insert(201, outdatedClient)

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnMode:       fileresource.CloseMode,
			dnMode:       fileresource.CloseMode,
			proxyMode:    fileresource.SyncMode,
			proxyManager: proxyManager,
		}
		observer.distribution.Insert(200, &NodeInfo{NodeID: 200, NodeType: Proxy, Version: 2})
		observer.distribution.Insert(201, &NodeInfo{NodeID: 201, NodeType: Proxy, Version: 1})

		s.NoError(observer.Sync())
		info, ok := observer.distribution.Get(201)
		s.True(ok)
		s.Equal(uint64(2), info.Version)
	})

	s.Run("cleanup_removed_nodes", func() {
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		resources := []*internalpb.FileResourceInfo{{Name: "test"}}
		mockMeta.EXPECT().ListFileResource(mock.Anything).Return(resources, uint64(1))

		mockCluster := qcsession.NewMockCluster(s.T())

		qnManager := qcsession.NewNodeManager()
		// Node 1 exists, Node 2 was removed

		observer := &FileResourceObserver{
			states:       healthyFileResourceCoords,
			ctx:          s.ctx,
			distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
			meta:         mockMeta,
			qnManager:    qnManager,
			cluster:      mockCluster,
			qnMode:       fileresource.SyncMode,
			dnMode:       fileresource.CloseMode,
		}
		// Pre-populate with a node that no longer exists
		observer.distribution.Insert(2, &NodeInfo{NodeID: 2, Version: 1, NodeType: QueryNode})

		err := observer.Sync()
		s.NoError(err)

		// Node 2 should be removed from distribution
		_, ok := observer.distribution.Get(2)
		s.False(ok)
	})
}

func (s *FileResourceObserverSuite) TestInit() {
	s.Run("init_meta", func() {
		observer := &FileResourceObserver{ctx: s.ctx}
		mockMeta := mockrootcoord.NewIMetaTable(s.T())
		observer.InitMeta(mockMeta)
		s.Equal(mockMeta, observer.meta)
	})

	s.Run("init_query_coord", func() {
		observer := &FileResourceObserver{ctx: s.ctx}
		qnManager := qcsession.NewNodeManager()
		mockCluster := qcsession.NewMockCluster(s.T())
		observer.InitQueryCoord(qnManager, mockCluster)
		s.Equal(qnManager, observer.qnManager)
		s.Equal(mockCluster, observer.cluster)
	})

	s.Run("init_data_coord", func() {
		observer := &FileResourceObserver{ctx: s.ctx}
		mockDNManager := dcsession.NewMockNodeManager(s.T())
		observer.InitDataCoord(mockDNManager)
		s.Equal(mockDNManager, observer.dnManager)
	})
}

func (s *FileResourceObserverSuite) TestRetryNotify() {
	observer := &FileResourceObserver{
		ctx:          s.ctx,
		distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
		notifyCh:     make(chan struct{}, 1),
		closeCh:      make(chan struct{}),
	}
	// Clear channel first
	select {
	case <-observer.notifyCh:
	default:
	}

	// RetryNotify should eventually notify
	observer.RetryNotify()

	// Wait for the retry (3 seconds delay in RetryNotify)
	select {
	case <-observer.notifyCh:
		// Success
	case <-time.After(5 * time.Second):
		s.Fail("RetryNotify did not send notification")
	}
}

func TestFileResourceObserverCoordReadiness(t *testing.T) {
	paramtable.Init()
	root, query, data := commonpb.StateCode_Initializing, commonpb.StateCode_Initializing, commonpb.StateCode_Initializing
	observer := NewFileResourceObserver(t.Context(),
		func() commonpb.StateCode { return root },
		func() commonpb.StateCode { return query },
		func() commonpb.StateCode { return data },
	)
	observer.qnMode, observer.dnMode, observer.proxyMode = fileresource.SyncMode, fileresource.SyncMode, fileresource.CloseMode
	meta := mockrootcoord.NewIMetaTable(t)
	observer.InitMeta(meta)
	observer.InitQueryCoord(qcsession.NewNodeManager(), qcsession.NewMockCluster(t))
	observer.InitDataCoord(dcsession.NewMockNodeManager(t))

	require.True(t, observer.IsEmpty())
	require.ErrorIs(t, observer.Sync(), merr.ErrServiceNotReady)

	root = commonpb.StateCode_Healthy
	meta.EXPECT().ListFileResource(mock.Anything).Return(nil, uint64(0)).Once()
	require.NoError(t, observer.Sync()) // No version to push to either coordinator.
	meta.EXPECT().ListFileResource(mock.Anything).Return(nil, uint64(1))
	checkNotReady := func(role string) {
		t.Helper()
		err := observer.Sync()
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		require.ErrorContains(t, err, role)
	}
	checkNotReady(typeutil.QueryCoordRole)
	query = commonpb.StateCode_Healthy
	checkNotReady(typeutil.DataCoordRole)
	observer.dnMode = fileresource.RefMode
	require.NoError(t, observer.Sync()) // Only QueryCoord participates in this push.
}

func TestFileResourceObserverSuite(t *testing.T) {
	suite.Run(t, new(FileResourceObserverSuite))
}

func TestFileResourceObserverSharesSyncAttempts(t *testing.T) {
	paramtable.Init()
	firstFailure := errors.New("first node timeout")
	nextFailure := errors.New("next node timeout")
	type syncRPC struct {
		nodeID  int64
		version uint64
	}
	for _, tc := range []struct {
		name         string
		change       string
		firstErr     error
		nextErr      error
		followerErr  error
		retry        bool
		expectedRPCs []syncRPC
	}{
		{name: "share failure and allow later retry", firstErr: firstFailure, followerErr: firstFailure, retry: true, expectedRPCs: []syncRPC{{1, 1}, {1, 1}}},
		{name: "new version needs a fresh attempt", change: "version", firstErr: firstFailure, nextErr: nextFailure, followerErr: nextFailure, expectedRPCs: []syncRPC{{1, 1}, {1, 2}}},
		{name: "new node cannot reuse stale success", change: "add node", nextErr: nextFailure, followerErr: nextFailure, expectedRPCs: []syncRPC{{1, 1}, {2, 1}}},
		{name: "removed node cannot reuse stale failure", change: "remove node", firstErr: firstFailure, expectedRPCs: []syncRPC{{1, 1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var version atomic.Uint64
				version.Store(1)
				meta := mockrootcoord.NewIMetaTable(t)
				meta.EXPECT().ListFileResource(mock.Anything).
					RunAndReturn(func(context.Context) ([]*internalpb.FileResourceInfo, uint64) {
						return nil, version.Load()
					})
				nodes := qcsession.NewNodeManager()
				nodes.Add(qcsession.NewNodeInfo(qcsession.ImmutableNodeInfo{NodeID: 1}))
				cluster := qcsession.NewMockCluster(t)
				release := make(chan struct{})
				requests := make(chan syncRPC, len(tc.expectedRPCs))
				var calls atomic.Int32
				cluster.EXPECT().SyncFileResource(mock.Anything, mock.Anything, mock.Anything).
					RunAndReturn(func(_ context.Context, nodeID int64, req *internalpb.SyncFileResourceRequest) (*commonpb.Status, error) {
						requests <- syncRPC{nodeID, req.GetVersion()}
						err := tc.nextErr
						if calls.Add(1) == 1 {
							<-release
							err = tc.firstErr
						}
						if err != nil {
							return nil, err
						}
						return merr.Success(), nil
					}).Times(len(tc.expectedRPCs))
				observer := &FileResourceObserver{
					states:       healthyFileResourceCoords,
					ctx:          context.Background(),
					meta:         meta,
					distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),
					qnManager:    nodes,
					cluster:      cluster,
					qnMode:       fileresource.SyncMode,
					dnMode:       fileresource.CloseMode,
					proxyMode:    fileresource.CloseMode,
				}
				first := make(chan error, 1)
				go func() { first <- observer.Sync() }()
				synctest.Wait()
				require.Equal(t, int32(1), calls.Load())
				switch tc.change {
				case "version":
					version.Store(2)
				case "add node":
					nodes.Add(qcsession.NewNodeInfo(qcsession.ImmutableNodeInfo{NodeID: 2}))
				case "remove node":
					nodes.Remove(1)
				}
				follower := make(chan error, 1)
				go func() { follower <- observer.Sync() }()
				synctest.Wait()
				close(release)
				synctest.Wait()
				require.ErrorIs(t, <-first, tc.firstErr)
				require.ErrorIs(t, <-follower, tc.followerErr)
				if tc.retry {
					require.Equal(t, int32(1), calls.Load())
					require.NoError(t, observer.Sync())
				}
				require.Equal(t, int32(len(tc.expectedRPCs)), calls.Load())
				for _, expected := range tc.expectedRPCs {
					require.Equal(t, expected, <-requests)
				}
			})
		})
	}
}
