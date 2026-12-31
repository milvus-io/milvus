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

package querycoordv2

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/tikv/client-go/v2/txnkv"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/rgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	metastoreMocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	coordMocks "github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/querycoordv2/checkers"
	"github.com/milvus-io/milvus/internal/querycoordv2/dist"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/mocks"
	"github.com/milvus-io/milvus/internal/querycoordv2/observers"
	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/querycoordv2/task"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tikv"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMain(m *testing.M) {
	paramtable.Init()

	rand.Seed(time.Now().UnixNano())
	os.Exit(m.Run())
}

type ServerSuite struct {
	suite.Suite

	// Data
	collections   []int64
	partitions    map[int64][]int64
	channels      map[int64][]string
	segments      map[int64]map[int64][]int64 // CollectionID, PartitionID -> Segments
	loadTypes     map[int64]querypb.LoadType
	replicaNumber map[int64]int32

	// Mocks
	broker *meta.MockBroker

	tikvCli *txnkv.Client
	server  *Server
	nodes   []*mocks.MockQueryNode
	ctx     context.Context
}

func (suite *ServerSuite) SetupSuite() {
	paramtable.Init()
	params.GenerateEtcdConfig()

	suite.collections = []int64{1000, 1001}
	suite.partitions = map[int64][]int64{
		1000: {100, 101},
		1001: {102, 103},
	}
	suite.channels = map[int64][]string{
		1000: {"1000-dmc0", "1000-dmc1"},
		1001: {"1001-dmc0", "1001-dmc1"},
	}
	suite.segments = map[int64]map[int64][]int64{
		1000: {
			100: {1, 2},
			101: {3, 4},
		},
		1001: {
			102: {5, 6},
			103: {7, 8},
		},
	}
	suite.loadTypes = map[int64]querypb.LoadType{
		1000: querypb.LoadType_LoadCollection,
		1001: querypb.LoadType_LoadPartition,
	}
	suite.replicaNumber = map[int64]int32{
		1000: 1,
		1001: 3,
	}
	suite.nodes = make([]*mocks.MockQueryNode, 3)
	suite.ctx = context.Background()
}

func (suite *ServerSuite) SetupTest() {
	initStreamingSystem()

	var err error
	suite.tikvCli = tikv.SetupLocalTxn()
	suite.server, err = suite.newQueryCoord()

	suite.Require().NoError(err)
	suite.hackServer()
	err = suite.server.Start()
	suite.NoError(err)

	for i := range suite.nodes {
		suite.nodes[i] = mocks.NewMockQueryNode(suite.T(), suite.server.etcdCli, int64(i))
		err := suite.nodes[i].Start()
		suite.Require().NoError(err)
		ok := suite.waitNodeUp(suite.nodes[i], 5*time.Second)
		suite.Require().True(ok)
		suite.Require().NoError(suite.server.meta.SetNodeSuspended(suite.ctx, suite.nodes[i].ID, false))
		suite.expectLoadAndReleasePartitions(suite.nodes[i])
	}

	suite.loadAll()
	for _, collection := range suite.collections {
		suite.True(suite.server.meta.Exist(suite.ctx, collection))
		suite.updateCollectionStatus(collection, querypb.LoadStatus_Loaded)
	}
}

func (suite *ServerSuite) TearDownTest() {
	err := suite.server.Stop()
	suite.Require().NoError(err)
	for _, node := range suite.nodes {
		if node != nil {
			node.Stop()
		}
	}
	paramtable.Get().Reset(paramtable.Get().MetaStoreCfg.MetaStoreType.Key)
}

func (suite *ServerSuite) TestRecover() {
	err := suite.server.Stop()
	suite.NoError(err)

	//  stopping querynode
	downNode := suite.nodes[0]
	downNode.Stopping()

	suite.server, err = suite.newQueryCoord()
	suite.NoError(err)
	suite.hackServer()
	err = suite.server.Start()
	suite.NoError(err)

	for _, collection := range suite.collections {
		suite.True(suite.server.meta.Exist(suite.ctx, collection))
	}

	suite.True(suite.server.nodeMgr.IsStoppingNode(suite.nodes[0].ID))
}

func (suite *ServerSuite) TestNodeUp() {
	node1 := mocks.NewMockQueryNode(suite.T(), suite.server.etcdCli, 100)
	node1.EXPECT().GetDataDistribution(mock.Anything, mock.Anything).Return(&querypb.GetDataDistributionResponse{Status: merr.Success()}, nil)
	err := node1.Start()
	suite.NoError(err)
	defer node1.Stop()

	suite.Eventually(func() bool {
		node := suite.server.nodeMgr.Get(node1.ID)
		if node == nil {
			return false
		}
		for _, collection := range suite.collections {
			replica := suite.server.meta.GetByCollectionAndNode(suite.ctx, collection, node1.ID)
			if replica == nil {
				return false
			}
		}
		return true
	}, 5*time.Second, time.Second)
}

func (suite *ServerSuite) TestNodeUpdate() {
	downNode := suite.nodes[0]
	downNode.Stopping()

	suite.Eventually(func() bool {
		node := suite.server.nodeMgr.Get(downNode.ID)
		return node.IsStoppingState()
	}, 5*time.Second, time.Second)
}

func (suite *ServerSuite) TestNodeDown() {
	downNode := suite.nodes[0]
	downNode.Stop()
	suite.nodes[0] = nil

	suite.Eventually(func() bool {
		node := suite.server.nodeMgr.Get(downNode.ID)
		if node != nil {
			return false
		}
		for _, collection := range suite.collections {
			replica := suite.server.meta.GetByCollectionAndNode(suite.ctx, collection, downNode.ID)
			if replica != nil {
				return false
			}
		}
		return true
	}, 5*time.Second, time.Second)
}

// func (suite *ServerSuite) TestDisableActiveStandby() {
// 	paramtable.Get().Save(Params.QueryCoordCfg.EnableActiveStandby.Key, "false")

// 	err := suite.server.Stop()
// 	suite.NoError(err)

// 	suite.server, err = suite.newQueryCoord()
// 	suite.NoError(err)
// 	suite.Equal(commonpb.StateCode_Initializing, suite.server.State())
// 	suite.hackServer()
// 	err = suite.server.Start()
// 	suite.NoError(err)
// 	err = suite.server.Register()
// 	suite.NoError(err)
// 	suite.Equal(commonpb.StateCode_Healthy, suite.server.State())

// 	states, err := suite.server.GetComponentStates(context.Background(), nil)
// 	suite.NoError(err)
// 	suite.Equal(commonpb.StateCode_Healthy, states.GetState().GetStateCode())
// }

// func (suite *ServerSuite) TestEnableActiveStandby() {
// 	paramtable.Get().Save(Params.QueryCoordCfg.EnableActiveStandby.Key, "true")
// 	defer paramtable.Get().Reset(Params.QueryCoordCfg.EnableActiveStandby.Key)

// 	err := suite.server.Stop()
// 	suite.NoError(err)

// 	suite.server, err = suite.newQueryCoord()
// 	suite.NoError(err)
// 	mockRootCoord := coordMocks.NewMockRootCoordClient(suite.T())
// 	mockRootCoord.EXPECT().GetComponentStates(mock.Anything, mock.Anything).Return(&milvuspb.ComponentStates{
// 		State: &milvuspb.ComponentInfo{
// 			StateCode: commonpb.StateCode_Healthy,
// 		},
// 		Status: merr.Success(),
// 	}, nil).Maybe()
// 	mockDataCoord := coordMocks.NewMockDataCoordClient(suite.T())
// 	mockDataCoord.EXPECT().GetComponentStates(mock.Anything, mock.Anything).Return(&milvuspb.ComponentStates{
// 		State: &milvuspb.ComponentInfo{
// 			StateCode: commonpb.StateCode_Healthy,
// 		},
// 		Status: merr.Success(),
// 	}, nil).Maybe()

// 	mockRootCoord.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
// 		Status: merr.Success(),
// 		Schema: &schemapb.CollectionSchema{},
// 	}, nil).Maybe()
// 	for _, collection := range suite.collections {
// 		req := &milvuspb.ShowPartitionsRequest{
// 			Base: commonpbutil.NewMsgBase(
// 				commonpbutil.WithMsgType(commonpb.MsgType_ShowPartitions),
// 			),
// 			CollectionID: collection,
// 		}
// 		mockRootCoord.EXPECT().ShowPartitions(mock.Anything, req).Return(&milvuspb.ShowPartitionsResponse{
// 			Status:       merr.Success(),
// 			PartitionIDs: suite.partitions[collection],
// 		}, nil).Maybe()
// 		suite.expectGetRecoverInfoByMockDataCoord(collection, mockDataCoord)
// 	}
// 	err = suite.server.SetRootCoordClient(mockRootCoord)
// 	suite.NoError(err)
// 	err = suite.server.SetDataCoordClient(mockDataCoord)
// 	suite.NoError(err)
// 	// suite.hackServer()
// 	states1, err := suite.server.GetComponentStates(context.Background(), nil)
// 	suite.NoError(err)
// 	suite.Equal(commonpb.StateCode_StandBy, states1.GetState().GetStateCode())
// 	err = suite.server.Register()
// 	suite.NoError(err)

// 	suite.Eventually(func() bool {
// 		state, err := suite.server.GetComponentStates(context.Background(), nil)
// 		return err == nil && state.GetState().GetStateCode() == commonpb.StateCode_Healthy
// 	}, time.Second*5, time.Millisecond*200)
// }

func TestSaveCurrentTargetTimeout(t *testing.T) {
	paramtable.Init()
	timeout := &paramtable.Get().RootCoordCfg.GracefulStopTimeout
	for _, tc := range []struct {
		seconds string
		want    time.Duration
	}{
		{"5", 2 * time.Second},
		{"2", time.Second},
		{"30", 2 * time.Second},
		{"0", 2 * time.Second},
		{"-1", 2 * time.Second},
	} {
		t.Run(tc.seconds+"s", func(t *testing.T) {
			previous := timeout.SwapTempValue(tc.seconds)
			defer timeout.SwapTempValue(previous)

			assert.Equal(t, tc.want, saveCurrentTargetTimeout())
		})
	}
}

func TestServer_StopBoundsCurrentTargetSave(t *testing.T) {
	paramtable.Init()
	timeout := &paramtable.Get().RootCoordCfg.GracefulStopTimeout
	previous := timeout.SwapTempValue("2")
	defer timeout.SwapTempValue(previous)

	synctest.Test(t, func(t *testing.T) {
		// Keep the parent alive to verify the save context is canceled independently.
		server := &Server{ctx: t.Context(), cancel: func() {}, targetMgr: &meta.TargetManager{}}
		var savedCtx context.Context
		save := mockey.Mock((*meta.TargetManager).SaveCurrentTarget).To(
			func(_ *meta.TargetManager, saveCtx context.Context, _ metastore.QueryCoordCatalog) {
				savedCtx = saveCtx
				assert.NoError(t, saveCtx.Err())
				deadline, ok := saveCtx.Deadline()
				assert.True(t, ok)
				assert.Equal(t, time.Second, time.Until(deadline))
			}).Build()
		defer save.UnPatch()

		assert.NoError(t, server.Stop())
		if assert.NotNil(t, savedCtx) {
			assert.ErrorIs(t, savedCtx.Err(), context.Canceled)
		}
	})
}

func (suite *ServerSuite) TestStop() {
	suite.server.Stop()
	// Stop has to be idempotent
	suite.server.Stop()
}

func (suite *ServerSuite) TestUpdateAutoBalanceConfigLoop() {
	suite.server.Stop()

	Params.Save(Params.QueryCoordCfg.CheckAutoBalanceConfigInterval.Key, "1")
	defer Params.Reset(Params.QueryCoordCfg.CheckAutoBalanceConfigInterval.Key)

	suite.Run("test old node exist", func() {
		Params.Save(Params.QueryCoordCfg.AutoBalance.Key, "false")
		defer Params.Reset(Params.QueryCoordCfg.AutoBalance.Key)
		server := &Server{}
		mockSession := sessionutil.NewMockSession(suite.T())
		server.session = mockSession

		oldSessions := make(map[string]*sessionutil.Session)
		oldSessions["s1"] = sessionutil.NewSession(context.Background())
		mockSession.EXPECT().GetSessionsWithVersionRange(mock.Anything, mock.Anything).Return(oldSessions, 0, nil).Maybe()

		ctx, cancel := context.WithCancel(context.Background())
		wg := &sync.WaitGroup{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(1500 * time.Millisecond)
			server.updateBalanceConfigLoop(ctx)
		}()
		// old query node exist, disable auto balance
		suite.Eventually(func() bool {
			return !Params.QueryCoordCfg.AutoBalance.GetAsBool()
		}, 5*time.Second, 1*time.Second)

		cancel()
		wg.Wait()
	})

	suite.Run("all old node down", func() {
		Params.Save(Params.QueryCoordCfg.AutoBalance.Key, "false")
		defer Params.Reset(Params.QueryCoordCfg.AutoBalance.Key)
		server := &Server{}
		mockSession := sessionutil.NewMockSession(suite.T())
		server.session = mockSession
		mockSession.EXPECT().GetSessionsWithVersionRange(mock.Anything, mock.Anything).Return(nil, 0, nil).Maybe()

		ctx, cancel := context.WithCancel(context.Background())
		wg := &sync.WaitGroup{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(1500 * time.Millisecond)
			server.updateBalanceConfigLoop(ctx)
		}()
		// all old query node down, enable auto balance
		suite.Eventually(func() bool {
			return Params.QueryCoordCfg.AutoBalance.GetAsBool()
		}, 5*time.Second, 1*time.Second)

		cancel()
		wg.Wait()
	})
}

func TestApplyLoadConfigChanges(t *testing.T) {
	mockey.PatchConvey("TestApplyLoadConfigChanges", t, func() {
		ctx := context.Background()

		// Create mock server
		testServer := &Server{}
		testServer.meta = &meta.Meta{}
		testServer.ctx = ctx

		// Create mock collection with IsUserSpecifiedReplicaMode = false
		mockCollection1 := &meta.Collection{
			CollectionLoadInfo: &querypb.CollectionLoadInfo{
				CollectionID:             1001,
				UserSpecifiedReplicaMode: false,
			},
		}

		// Create mock collection with IsUserSpecifiedReplicaMode = true
		mockCollection2 := &meta.Collection{
			CollectionLoadInfo: &querypb.CollectionLoadInfo{
				CollectionID:             1002,
				UserSpecifiedReplicaMode: true,
			},
		}

		// Mock meta.CollectionManager.GetAll to return collection IDs
		mockey.Mock((*meta.CollectionManager).GetAll).Return([]int64{1001, 1002}).Build()

		// Mock meta.CollectionManager.GetCollection to return different collections
		mockey.Mock((*meta.CollectionManager).GetCollection).To(func(m *meta.CollectionManager, ctx context.Context, collectionID int64) *meta.Collection {
			switch collectionID {
			case 1001:
				return mockCollection1
			case 1002:
				return mockCollection2
			}
			return nil
		}).Build()

		// Mock paramtable.ParamItem.GetAsUint32() for ClusterLevelLoadReplicaNumber
		mockey.Mock((*paramtable.ParamItem).GetAsInt32).Return(int32(2)).Build()

		// Mock paramtable.ParamItem.GetAsStrings() for ClusterLevelLoadResourceGroups
		mockey.Mock((*paramtable.ParamItem).GetAsStrings).Return([]string{"default", "rg1"}).Build()

		// Mock force override config disabled by default.
		mockey.Mock((*paramtable.ParamItem).GetAsBool).Return(false).Build()

		// Mock UpdateLoadConfig to capture the call
		var updateLoadConfigCalled bool
		var capturedCollectionIDs []int64
		var capturedReplicaNum int32
		var capturedRGs []string
		mockey.Mock((*Server).updateLoadConfig).To(func(s *Server, ctx context.Context, collectionIDs []int64, newReplicaNum int32, newRGs []string, needWaitRGReady ...bool) error {
			updateLoadConfigCalled = true
			capturedCollectionIDs = collectionIDs
			capturedReplicaNum = newReplicaNum
			capturedRGs = newRGs
			return nil
		}).Build()

		// Call applyLoadConfigChanges
		watcher := &LoadConfigWatcher{
			s:         testServer,
			notifier:  syncutil.NewAsyncTaskNotifier[struct{}](),
			triggerCh: make(chan struct{}, 10),
		}
		watcher.applyLoadConfigChanges()

		// Verify UpdateLoadConfig was called
		assert.True(t, updateLoadConfigCalled, "UpdateLoadConfig should be called")

		// Verify that only collections with IsUserSpecifiedReplicaMode = false are included
		assert.Equal(t, []int64{1001}, capturedCollectionIDs, "Only collections with IsUserSpecifiedReplicaMode = false should be included")
		assert.Equal(t, int32(2), capturedReplicaNum, "ReplicaNumber should match cluster level config")
		assert.Equal(t, []string{"default", "rg1"}, capturedRGs, "ResourceGroups should match cluster level config")

		watcher = NewLoadConfigWatcher(testServer)
		watcher.Trigger()
		time.Sleep(1 * time.Second)
		watcher.Close()
	})
}

func TestApplyLoadConfigChangesForceOverrideUserSpecifiedReplicaMode(t *testing.T) {
	mockey.PatchConvey("TestApplyLoadConfigChangesForceOverrideUserSpecifiedReplicaMode", t, func() {
		ctx := context.Background()

		testServer := &Server{}
		testServer.meta = &meta.Meta{}
		testServer.ctx = ctx

		mockCollection1 := &meta.Collection{
			CollectionLoadInfo: &querypb.CollectionLoadInfo{
				CollectionID:             1001,
				UserSpecifiedReplicaMode: false,
			},
		}
		mockCollection2 := &meta.Collection{
			CollectionLoadInfo: &querypb.CollectionLoadInfo{
				CollectionID:             1002,
				UserSpecifiedReplicaMode: true,
			},
		}

		mockey.Mock((*meta.CollectionManager).GetAll).Return([]int64{1001, 1002}).Build()
		mockey.Mock((*meta.CollectionManager).GetCollection).To(func(m *meta.CollectionManager, ctx context.Context, collectionID int64) *meta.Collection {
			switch collectionID {
			case 1001:
				return mockCollection1
			case 1002:
				return mockCollection2
			}
			return nil
		}).Build()
		mockey.Mock((*paramtable.ParamItem).GetAsInt32).Return(int32(2)).Build()
		mockey.Mock((*paramtable.ParamItem).GetAsStrings).Return([]string{"default", "rg1"}).Build()
		mockey.Mock((*paramtable.ParamItem).GetAsBool).Return(true).Build()

		var capturedCollectionIDs []int64
		mockey.Mock((*Server).updateLoadConfig).To(func(s *Server, ctx context.Context, collectionIDs []int64, newReplicaNum int32, newRGs []string, needWaitRGReady ...bool) error {
			capturedCollectionIDs = collectionIDs
			return nil
		}).Build()

		watcher := &LoadConfigWatcher{
			s:         testServer,
			notifier:  syncutil.NewAsyncTaskNotifier[struct{}](),
			triggerCh: make(chan struct{}, 10),
		}
		watcher.applyLoadConfigChanges()

		assert.Equal(t, []int64{1001, 1002}, capturedCollectionIDs, "Force override should include user-specified replica mode collections")
	})
}

func TestApplyLoadConfigChangesSkipsReleasedCollection(t *testing.T) {
	mockey.PatchConvey("TestApplyLoadConfigChangesSkipsReleasedCollection", t, func() {
		ctx := context.Background()

		testServer := &Server{}
		testServer.meta = &meta.Meta{}
		testServer.ctx = ctx

		mockCollection := &meta.Collection{
			CollectionLoadInfo: &querypb.CollectionLoadInfo{
				CollectionID:             1001,
				UserSpecifiedReplicaMode: false,
			},
		}

		mockey.Mock((*meta.CollectionManager).GetAll).Return([]int64{1001, 1002}).Build()
		mockey.Mock((*meta.CollectionManager).GetCollection).To(func(m *meta.CollectionManager, ctx context.Context, collectionID int64) *meta.Collection {
			if collectionID == 1001 {
				return mockCollection
			}
			return nil
		}).Build()
		mockey.Mock((*paramtable.ParamItem).GetAsInt32).Return(int32(2)).Build()
		mockey.Mock((*paramtable.ParamItem).GetAsStrings).Return([]string{"default", "rg1"}).Build()
		mockey.Mock((*paramtable.ParamItem).GetAsBool).Return(false).Build()

		var capturedCollectionIDs []int64
		mockey.Mock((*Server).updateLoadConfig).To(func(s *Server, ctx context.Context, collectionIDs []int64, newReplicaNum int32, newRGs []string, needWaitRGReady ...bool) error {
			capturedCollectionIDs = collectionIDs
			return nil
		}).Build()

		watcher := &LoadConfigWatcher{
			s:         testServer,
			notifier:  syncutil.NewAsyncTaskNotifier[struct{}](),
			triggerCh: make(chan struct{}, 10),
		}
		watcher.applyLoadConfigChanges()

		assert.Equal(t, []int64{1001}, capturedCollectionIDs)
	})
}

func TestApplyLoadConfigChangesWhenForceOverrideConfigChanges(t *testing.T) {
	mockey.PatchConvey("TestApplyLoadConfigChangesWhenForceOverrideConfigChanges", t, func() {
		ctx := context.Background()

		testServer := &Server{}
		testServer.meta = &meta.Meta{}
		testServer.ctx = ctx

		mockCollection := &meta.Collection{
			CollectionLoadInfo: &querypb.CollectionLoadInfo{
				CollectionID:             1002,
				UserSpecifiedReplicaMode: true,
			},
		}

		mockey.Mock((*meta.CollectionManager).GetAll).Return([]int64{1002}).Build()
		mockey.Mock((*meta.CollectionManager).GetCollection).Return(mockCollection).Build()
		mockey.Mock((*paramtable.ParamItem).GetAsInt32).Return(int32(2)).Build()
		mockey.Mock((*paramtable.ParamItem).GetAsStrings).Return([]string{"default", "rg1"}).Build()
		mockey.Mock((*paramtable.ParamItem).GetAsBool).Return(true).Build()

		var updateLoadConfigCalled bool
		mockey.Mock((*Server).updateLoadConfig).To(func(s *Server, ctx context.Context, collectionIDs []int64, newReplicaNum int32, newRGs []string, needWaitRGReady ...bool) error {
			updateLoadConfigCalled = true
			assert.Equal(t, []int64{1002}, collectionIDs)
			return nil
		}).Build()

		watcher := &LoadConfigWatcher{
			s:                                    testServer,
			notifier:                             syncutil.NewAsyncTaskNotifier[struct{}](),
			triggerCh:                            make(chan struct{}, 10),
			previousReplicaNum:                   2,
			previousRGs:                          []string{"default", "rg1"},
			previousForceOverrideUserReplicaMode: false,
		}
		watcher.applyLoadConfigChanges()

		assert.True(t, updateLoadConfigCalled, "force override config change should trigger load config update even when replica/RG config is unchanged")
	})
}

func (suite *ServerSuite) waitNodeUp(node *mocks.MockQueryNode, timeout time.Duration) bool {
	start := time.Now()
	for time.Since(start) < timeout {
		if suite.server.nodeMgr.Get(node.ID) != nil {
			return true
		}
		time.Sleep(500 * time.Millisecond)
	}
	return false
}

func (suite *ServerSuite) loadAll() {
	ctx := context.Background()
	for _, collection := range suite.collections {
		if suite.loadTypes[collection] == querypb.LoadType_LoadCollection {
			req := &querypb.LoadCollectionRequest{
				CollectionID:   collection,
				ReplicaNumber:  suite.replicaNumber[collection],
				ResourceGroups: []string{meta.DefaultResourceGroupName},
				LoadFields:     []int64{100, 101},
			}
			resp, err := suite.server.LoadCollection(ctx, req)
			suite.NoError(err)
			suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
		} else {
			req := &querypb.LoadPartitionsRequest{
				CollectionID:   collection,
				PartitionIDs:   suite.partitions[collection],
				ReplicaNumber:  suite.replicaNumber[collection],
				ResourceGroups: []string{meta.DefaultResourceGroupName},
				LoadFields:     []int64{100, 101},
			}
			resp, err := suite.server.LoadPartitions(ctx, req)
			suite.NoError(err)
			suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
		}
	}
}

func (suite *ServerSuite) expectGetRecoverInfo(collection int64) {
	vChannels := []*datapb.VchannelInfo{}
	for _, channel := range suite.channels[collection] {
		vChannels = append(vChannels, &datapb.VchannelInfo{
			CollectionID: collection,
			ChannelName:  channel,
		})
	}

	segmentInfos := []*datapb.SegmentInfo{}
	for _, segments := range suite.segments[collection] {
		for _, segment := range segments {
			segmentInfos = append(segmentInfos, &datapb.SegmentInfo{
				ID:            segment,
				PartitionID:   suite.partitions[collection][0],
				InsertChannel: suite.channels[collection][segment%2],
			})
		}
	}
	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collection, mock.Anything).Maybe().Return(vChannels, segmentInfos, nil)
	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collection, mock.Anything, mock.Anything).Maybe().Return(vChannels, segmentInfos, nil)
	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collection).Maybe().Return(vChannels, segmentInfos, nil)
	suite.broker.EXPECT().GetIndexInfo(mock.Anything, collection, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Maybe().Return(map[int64][]*querypb.FieldIndexInfo{}, nil)
}

func (suite *ServerSuite) expectLoadAndReleasePartitions(querynode *mocks.MockQueryNode) {
	querynode.EXPECT().LoadPartitions(mock.Anything, mock.Anything).Return(merr.Success(), nil).Maybe()
	querynode.EXPECT().ReleasePartitions(mock.Anything, mock.Anything).Return(merr.Success(), nil).Maybe()
}

func (suite *ServerSuite) expectGetRecoverInfoByMockDataCoord(collection int64, dataCoord *coordMocks.MockDataCoordClient) {
	var (
		vChannels    []*datapb.VchannelInfo
		segmentInfos []*datapb.SegmentInfo
	)

	getRecoveryInfoRequest := &datapb.GetRecoveryInfoRequestV2{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_GetRecoveryInfo),
		),
		CollectionID: collection,
	}

	vChannels = []*datapb.VchannelInfo{}
	for _, channel := range suite.channels[collection] {
		vChannels = append(vChannels, &datapb.VchannelInfo{
			CollectionID: collection,
			ChannelName:  channel,
		})
	}

	segmentInfos = []*datapb.SegmentInfo{}
	for _, segments := range suite.segments[collection] {
		for _, segment := range segments {
			segmentInfos = append(segmentInfos, &datapb.SegmentInfo{
				ID:            segment,
				InsertChannel: suite.channels[collection][segment%2],
			})
		}
	}
	dataCoord.EXPECT().GetRecoveryInfoV2(mock.Anything, getRecoveryInfoRequest).Return(&datapb.GetRecoveryInfoResponseV2{
		Status:   merr.Success(),
		Channels: vChannels,
		Segments: segmentInfos,
	}, nil).Maybe()
}

func (suite *ServerSuite) updateCollectionStatus(collectionID int64, status querypb.LoadStatus) {
	collection := suite.server.meta.GetCollection(suite.ctx, collectionID)
	if collection != nil {
		collection := collection.Clone()
		collection.LoadPercentage = 0
		if status == querypb.LoadStatus_Loaded {
			collection.LoadPercentage = 100
		}
		collection.Status = status
		suite.server.meta.PutCollection(suite.ctx, collection)

		partitions := suite.server.meta.GetPartitionsByCollection(suite.ctx, collectionID)
		for _, partition := range partitions {
			partition := partition.Clone()
			partition.LoadPercentage = 0
			if status == querypb.LoadStatus_Loaded {
				partition.LoadPercentage = 100
			}
			partition.Status = status
			suite.server.meta.PutPartition(suite.ctx, partition)
		}
	}
}

func (suite *ServerSuite) hackServer() {
	suite.broker = meta.NewMockBroker(suite.T())
	suite.server.broker = suite.broker
	suite.server.targetMgr = meta.NewTargetManager(suite.broker, suite.server.meta)
	suite.server.taskScheduler = task.NewScheduler(
		suite.server.ctx,
		suite.server.meta,
		suite.server.dist,
		suite.server.targetMgr,
		suite.broker,
		suite.server.cluster,
		suite.server.nodeMgr,
	)

	suite.server.distController = dist.NewDistController(
		suite.server.cluster,
		suite.server.nodeMgr,
		suite.server.dist,
		suite.server.targetMgr,
		suite.server.broker,
		suite.server.taskScheduler,
		suite.server.leaderCacheObserver.RegisterEvent,
		// Read the observer when triggered: it is replaced below.
		func(collectionID int64) { suite.server.targetObserver.TriggerUpdateCurrentTarget(collectionID) },
	)
	suite.server.checkerController = checkers.NewCheckerController(
		suite.server.meta,
		suite.server.dist,
		suite.server.targetMgr,
		suite.server.nodeMgr,
		suite.server.taskScheduler,
		suite.server.broker,
	)
	suite.server.targetObserver = observers.NewTargetObserver(
		suite.server.meta,
		suite.server.targetMgr,
		suite.server.dist,
		suite.server.broker,
		suite.server.cluster,
		suite.server.nodeMgr,
	)
	suite.server.collectionObserver = observers.NewCollectionObserver(
		suite.server.dist,
		suite.server.meta,
		suite.server.targetMgr,
		suite.server.targetObserver,
		suite.server.checkerController,
		suite.server.proxyClientManager,
	)

	suite.broker.EXPECT().ListIndexesWithVersion(mock.Anything, mock.Anything).Return(nil, 1, nil).Maybe()
	suite.broker.EXPECT().DescribeDatabase(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeDatabaseResponse{}, nil).Maybe()
	for _, collection := range suite.collections {
		suite.broker.EXPECT().GetPartitions(mock.Anything, collection).Return(suite.partitions[collection], nil).Maybe()
		suite.broker.EXPECT().DescribeCollection(mock.Anything, collection).Return(&milvuspb.DescribeCollectionResponse{
			DbName:         util.DefaultDBName,
			DbId:           1,
			CollectionID:   collection,
			CollectionName: "collection_" + strconv.FormatInt(collection, 10),
			Schema:         &schemapb.CollectionSchema{},
		}, nil).Maybe()
		suite.expectGetRecoverInfo(collection)
	}
	mlog.Debug(suite.ctx, "server hacked")
}

func (suite *ServerSuite) hackBroker(server *Server) {
	mockRootCoord := coordMocks.NewMixCoord(suite.T())
	mockRootCoord.EXPECT().GetComponentStates(mock.Anything, mock.Anything).Return(&milvuspb.ComponentStates{
		State: &milvuspb.ComponentInfo{
			StateCode: commonpb.StateCode_Healthy,
		},
		Status: merr.Success(),
	}, nil).Maybe()

	for _, collection := range suite.collections {
		mockRootCoord.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			Status: merr.Success(),
			Schema: &schemapb.CollectionSchema{},
		}, nil).Maybe()
		req := &milvuspb.ShowPartitionsRequest{
			Base: commonpbutil.NewMsgBase(
				commonpbutil.WithMsgType(commonpb.MsgType_ShowPartitions),
			),
			CollectionID: collection,
		}
		mockRootCoord.EXPECT().ShowPartitions(mock.Anything, req).Return(&milvuspb.ShowPartitionsResponse{
			Status:       merr.Success(),
			PartitionIDs: suite.partitions[collection],
		}, nil).Maybe()
	}
	server.SetMixCoord(mockRootCoord)
}

func (suite *ServerSuite) newQueryCoord() (*Server, error) {
	server, err := NewQueryCoord(context.Background())
	if err != nil {
		return nil, err
	}
	etcdCli, _ := kvfactory.GetEtcdAndPath()
	server.SetEtcdClient(etcdCli)
	server.SetTiKVClient(suite.tikvCli)

	server.SetQueryNodeCreator(session.DefaultQueryNodeCreator)
	suite.hackBroker(server)
	registry.ResetRegistration()
	err = server.Init()
	return server, err
}

// TestRewatchNodes tests the rewatchNodes function behavior
func TestRewatchNodes(t *testing.T) {
	// Arrange: Create simple server instance
	server := createSimpleTestServer()

	// Create test sessions
	sessions := map[string]*sessionutil.Session{
		"querynode-1001": createTestSession(1001, "localhost:19530", false),
		"querynode-1002": createTestSession(1002, "localhost:19531", false),
		"querynode-1003": createTestSession(1003, "localhost:19532", true), // stopping
	}

	// Pre-add some nodes to node manager to test removal logic
	server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1001,
		Address:  "localhost:19530",
		Hostname: "localhost",
	}))
	server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1004, // This node will be removed as it's not in sessions
		Address:  "localhost:19533",
		Hostname: "localhost",
	}))

	// Mock external calls
	mockHandleNodeUp := mockey.Mock((*Server).handleNodeUp).Return().Build()
	defer mockHandleNodeUp.UnPatch()

	mockHandleNodeDown := mockey.Mock((*Server).handleNodeDown).Return().Build()
	defer mockHandleNodeDown.UnPatch()

	// Act: Call rewatchNodes
	err := server.rewatchNodes(sessions)

	// Assert: Verify no error occurred
	assert.NoError(t, err)

	// Verify node 1004 was removed
	assert.Nil(t, server.nodeMgr.Get(1004), "Offline node should be removed")

	// Verify nodes 1001, 1002 exist
	assert.NotNil(t, server.nodeMgr.Get(1001), "Online node should exist")
	assert.NotNil(t, server.nodeMgr.Get(1002), "Online node should exist")
	require.NotNil(t, server.nodeMgr.Get(1003), "Stopping node should exist")
	assert.True(t, server.nodeMgr.Get(1003).IsStoppingState())
}

// TestRewatchNodesWithEmptySessions tests rewatchNodes with empty sessions
func TestRewatchNodesWithEmptySessions(t *testing.T) {
	// Arrange: Create server with existing nodes
	server := createSimpleTestServer()

	// Add some existing nodes
	server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1001,
		Address:  "localhost:19530",
		Hostname: "localhost",
	}))
	server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1002,
		Address:  "localhost:19531",
		Hostname: "localhost",
	}))

	// Mock external calls
	mockHandleNodeDown := mockey.Mock((*Server).handleNodeDown).Return().Build()
	defer mockHandleNodeDown.UnPatch()

	// Act: Call rewatchNodes with empty sessions
	err := server.rewatchNodes(nil)

	// Assert: All nodes should be removed
	assert.NoError(t, err)
	assert.Nil(t, server.nodeMgr.Get(1001), "All nodes should be removed when no sessions exist")
	assert.Nil(t, server.nodeMgr.Get(1002), "All nodes should be removed when no sessions exist")
}

// TestHandleNodeUpWithMissingNode tests handleNodeUp when node doesn't exist
func TestHandleNodeUpWithMissingNode(t *testing.T) {
	// Arrange: Create server without adding the node
	server := createSimpleTestServer()

	nodeID := int64(1001)

	// Act: Handle node up for non-existent node
	server.handleNodeUp(nodeID)

	// Assert: Should handle gracefully (no panic, early return)
	// The function should return early when node is not found
}

// TestHandleNodeDownMetricsCleanup tests that handleNodeDown cleans up metrics properly
func TestHandleNodeDownMetricsCleanup(t *testing.T) {
	// Arrange: Set up metrics with test value
	nodeID := int64(1001)

	// Setup metrics with test value
	registry := prometheus.NewRegistry()
	metrics.RegisterQueryCoord(registry)

	// Set a test metric value
	metrics.QueryCoordLastHeartbeatTimeStamp.WithLabelValues(fmt.Sprint(nodeID)).Set(1640995200.0)

	// Verify metric exists before deletion
	metricFamilies, err := registry.Gather()
	assert.NoError(t, err)

	found := false
	for _, mf := range metricFamilies {
		if mf.GetName() == "milvus_querycoord_last_heartbeat_timestamp" {
			for _, metric := range mf.GetMetric() {
				for _, label := range metric.GetLabel() {
					if label.GetName() == "node_id" && label.GetValue() == fmt.Sprint(nodeID) {
						found = true
						break
					}
				}
			}
		}
	}
	assert.True(t, found, "Metric should exist before cleanup")

	// Create a minimal server
	ctx := context.Background()
	server := &Server{
		ctx:                 ctx,
		taskScheduler:       task.NewScheduler(ctx, nil, nil, nil, nil, nil, nil),
		dist:                meta.NewDistributionManager(session.NewNodeManager()),
		distController:      dist.NewDistController(nil, nil, nil, nil, nil, nil, nil, nil),
		metricsCacheManager: metricsinfo.NewMetricsCacheManager(),
		meta: &meta.Meta{
			ResourceManager: meta.NewResourceManager(nil, nil),
		},
	}

	mockRemoveExecutor := mockey.Mock((task.Scheduler).RemoveExecutor).Return().Build()
	defer mockRemoveExecutor.UnPatch()
	mockRemoveByNode := mockey.Mock((task.Scheduler).RemoveByNode).Return().Build()
	defer mockRemoveByNode.UnPatch()
	mockDistControllerRemove := mockey.Mock((*dist.ControllerImpl).Remove).Return().Build()
	defer mockDistControllerRemove.UnPatch()
	mockRemoveFromManager := mockey.Mock(server.dist.ChannelDistManager.Update).Return().Build()
	defer mockRemoveFromManager.UnPatch()
	mockRemoveFromManager = mockey.Mock(server.dist.SegmentDistManager.Update).Return().Build()
	defer mockRemoveFromManager.UnPatch()
	mockInvalidateSystemInfoMetrics := mockey.Mock((*metricsinfo.MetricsCacheManager).InvalidateSystemInfoMetrics).Return().Build()
	defer mockInvalidateSystemInfoMetrics.UnPatch()

	// Act: Call handleNodeDown which should clean up metrics
	server.handleNodeDown(nodeID)

	metricFamilies, err = registry.Gather()
	assert.NoError(t, err)

	// Check that the heartbeat metric for this node was deleted
	found = false
	for _, mf := range metricFamilies {
		if mf.GetName() == "milvus_querycoord_last_heartbeat_timestamp" {
			for _, metric := range mf.GetMetric() {
				for _, label := range metric.GetLabel() {
					if label.GetName() == "node_id" && label.GetValue() == fmt.Sprint(nodeID) {
						found = true
						break
					}
				}
			}
		}
	}
	assert.False(t, found, "Metric should be cleaned up after handleNodeDown")
}

// TestNodeManagerStopping tests the node manager stopping functionality
func TestNodeManagerStopping(t *testing.T) {
	// Arrange: Create node manager and add a node
	nodeID := int64(1001)
	nodeMgr := session.NewNodeManager()

	nodeInfo := session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   nodeID,
		Address:  "localhost:19530",
		Hostname: "localhost",
	})
	nodeMgr.Add(nodeInfo)

	// Verify node exists and is not stopping initially
	node := nodeMgr.Get(nodeID)
	assert.NotNil(t, node)
	assert.False(t, node.IsStoppingState(), "Node should not be stopping initially")

	// Act: Mark node as stopping
	nodeMgr.Stopping(nodeID)

	// Assert: Node should be in stopping state
	node = nodeMgr.Get(nodeID)
	assert.NotNil(t, node)
	assert.True(t, node.IsStoppingState(), "Node should be in stopping state after calling Stopping()")
}

// Helper function to create a simple test server
func createSimpleTestServer() *Server {
	nodes := session.NewNodeManager()
	return &Server{
		ctx:               context.Background(),
		nodeMgr:           nodes,
		meta:              &meta.Meta{ResourceManager: meta.NewResourceManager(nil, nodes)},
		checkerController: &checkers.CheckerController{},
	}
}

// Helper function to create a test session
func createTestSession(nodeID int64, address string, stopping bool) *sessionutil.Session {
	session := &sessionutil.Session{
		SessionRaw: sessionutil.SessionRaw{
			ServerID: nodeID,
			Address:  address,
			Stopping: stopping,
			HostName: "localhost",
		},
	}
	return session
}

func TestServer(t *testing.T) {
	suite.Run(t, new(ServerSuite))
}

func TestGetLeakedResourcesByCollection(t *testing.T) {
	const collectionID int64 = 100

	// Replica in meta holds nodes {10, 11}. Any segment/channel on a different node is leaked.
	replica := meta.NewReplica(&querypb.Replica{
		ID:           1,
		CollectionID: collectionID,
		Nodes:        []int64{10, 11},
	}, typeutil.NewUniqueSet(10, 11))

	idAllocator := func() func() (int64, error) {
		var id int64
		return func() (int64, error) {
			id++
			return id, nil
		}
	}
	newServer := func() *Server {
		return &Server{
			meta: meta.NewMeta(idAllocator(), nil, session.NewNodeManager()),
			dist: meta.NewDistributionManager(session.NewNodeManager()),
		}
	}

	t.Run("no segments or channels returns 0", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()

		leakedSeg, leakedCh := s.GetLeakedResourcesByCollection(context.Background(), collectionID)
		assert.Equal(t, 0, leakedSeg)
		assert.Equal(t, 0, leakedCh)
	})

	t.Run("segments only on replica nodes are not leaked", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()

		s.dist.SegmentDistManager.Update(10, meta.SegmentFromInfo(&datapb.SegmentInfo{ID: 1, CollectionID: collectionID}))
		s.dist.SegmentDistManager.Update(11, meta.SegmentFromInfo(&datapb.SegmentInfo{ID: 2, CollectionID: collectionID}))

		leakedSeg, leakedCh := s.GetLeakedResourcesByCollection(context.Background(), collectionID)
		assert.Equal(t, 0, leakedSeg)
		assert.Equal(t, 0, leakedCh)
	})

	t.Run("segments on non-replica nodes are leaked", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()

		// Node 10 is in replica → not leaked
		s.dist.SegmentDistManager.Update(10, meta.SegmentFromInfo(&datapb.SegmentInfo{ID: 1, CollectionID: collectionID}))
		// Nodes 99, 98 are NOT in replica → leaked (these are querynodes pending release during scale-down)
		s.dist.SegmentDistManager.Update(99, meta.SegmentFromInfo(&datapb.SegmentInfo{ID: 2, CollectionID: collectionID}),
			meta.SegmentFromInfo(&datapb.SegmentInfo{ID: 3, CollectionID: collectionID}))
		s.dist.SegmentDistManager.Update(98, meta.SegmentFromInfo(&datapb.SegmentInfo{ID: 4, CollectionID: collectionID}))

		leakedSeg, leakedCh := s.GetLeakedResourcesByCollection(context.Background(), collectionID)
		assert.Equal(t, 3, leakedSeg)
		assert.Equal(t, 0, leakedCh)
	})

	t.Run("channels on non-replica nodes are leaked", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()

		s.dist.ChannelDistManager.Update(10, meta.DmChannelFromVChannel(&datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "c1"}))
		s.dist.ChannelDistManager.Update(99, meta.DmChannelFromVChannel(&datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "c2"}))

		leakedSeg, leakedCh := s.GetLeakedResourcesByCollection(context.Background(), collectionID)
		assert.Equal(t, 0, leakedSeg)
		assert.Equal(t, 1, leakedCh)
	})

	t.Run("segments for other collections are ignored", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()

		// Segment on non-replica node 99 but belongs to different collection
		s.dist.SegmentDistManager.Update(99, meta.SegmentFromInfo(&datapb.SegmentInfo{ID: 1, CollectionID: 200}))

		leakedSeg, leakedCh := s.GetLeakedResourcesByCollection(context.Background(), collectionID)
		assert.Equal(t, 0, leakedSeg)
		assert.Equal(t, 0, leakedCh)
	})
}

func TestCheckAllReplicasServiceable(t *testing.T) {
	const collectionID int64 = 100
	const channelName = "test-channel-1"

	replica := meta.NewReplica(&querypb.Replica{
		ID:           1,
		CollectionID: collectionID,
		Nodes:        []int64{10, 11},
	}, typeutil.NewUniqueSet(10, 11))

	idAllocator := func() func() (int64, error) {
		var id int64
		return func() (int64, error) {
			id++
			return id, nil
		}
	}
	newServer := func() *Server {
		nodeMgr := session.NewNodeManager()
		targetMgr := meta.NewMockTargetManager(t)
		return &Server{
			meta:      meta.NewMeta(idAllocator(), nil, nodeMgr),
			dist:      meta.NewDistributionManager(nodeMgr),
			nodeMgr:   nodeMgr,
			targetMgr: targetMgr,
		}
	}

	t.Run("no replicas returns error", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{}).Build()
		defer mocker.UnPatch()

		err := s.CheckAllReplicasServiceable(context.Background(), collectionID)
		assert.ErrorContains(t, err, "no replica")
	})

	t.Run("no channels in target returns error", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.CurrentTarget).Return(map[string]*meta.DmChannel{})

		err := s.CheckAllReplicasServiceable(context.Background(), collectionID)
		assert.ErrorContains(t, err, "no channels")
	})

	t.Run("missing shard leader returns error", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.CurrentTarget).Return(map[string]*meta.DmChannel{
			channelName: {VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName}},
		})

		err := s.CheckAllReplicasServiceable(context.Background(), collectionID)
		assert.ErrorContains(t, err, "no leader for channel")
	})

	t.Run("leader not serviceable returns error", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()
		s.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10, Address: "localhost:10", Hostname: "localhost"}))
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.CurrentTarget).Return(map[string]*meta.DmChannel{
			channelName: {VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName}},
		})
		// Segment exists in target but not in leader's view -> CheckDelegatorDataReady fails
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetSealedSegmentsByChannel(mock.Anything, collectionID, channelName, meta.CurrentTarget).Return(map[int64]*datapb.SegmentInfo{
			42: {ID: 42, CollectionID: collectionID},
		})

		s.dist.ChannelDistManager.Update(10, &meta.DmChannel{
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName},
			Node:         10,
			Version:      1,
			View: &meta.LeaderView{
				ID: 10, CollectionID: collectionID, Channel: channelName,
				Status:   &querypb.LeaderViewStatus{Serviceable: true},
				Segments: map[int64]*querypb.SegmentDist{}, // empty → lacks segment 42
			},
		})

		err := s.CheckAllReplicasServiceable(context.Background(), collectionID)
		assert.ErrorContains(t, err, "not serviceable")
	})

	t.Run("leader reported non-serviceable returns error even when data ready", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()
		s.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10, Address: "localhost:10", Hostname: "localhost"}))
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.CurrentTarget).Return(map[string]*meta.DmChannel{
			channelName: {VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName}},
		})
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetSealedSegmentsByChannel(mock.Anything, collectionID, channelName, meta.CurrentTarget).Return(map[int64]*datapb.SegmentInfo{
			42: {ID: 42, CollectionID: collectionID},
		})

		s.dist.ChannelDistManager.Update(10, &meta.DmChannel{
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName},
			Node:         10,
			Version:      1,
			View: &meta.LeaderView{
				ID: 10, CollectionID: collectionID, Channel: channelName,
				Status:   &querypb.LeaderViewStatus{Serviceable: false},
				Segments: map[int64]*querypb.SegmentDist{42: {NodeID: 10}},
			},
		})

		err := s.CheckAllReplicasServiceable(context.Background(), collectionID)
		assert.ErrorContains(t, err, "reported not serviceable")
	})

	t.Run("nil leader status returns error even when data ready", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()
		s.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10, Address: "localhost:10", Hostname: "localhost"}))
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.CurrentTarget).Return(map[string]*meta.DmChannel{
			channelName: {VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName}},
		})
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetSealedSegmentsByChannel(mock.Anything, collectionID, channelName, meta.CurrentTarget).Return(map[int64]*datapb.SegmentInfo{
			42: {ID: 42, CollectionID: collectionID},
		})

		s.dist.ChannelDistManager.Update(10, &meta.DmChannel{
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName},
			Node:         10,
			Version:      1,
			View: &meta.LeaderView{
				ID: 10, CollectionID: collectionID, Channel: channelName,
				Segments: map[int64]*querypb.SegmentDist{42: {NodeID: 10}},
			},
		})

		err := s.CheckAllReplicasServiceable(context.Background(), collectionID)
		assert.ErrorContains(t, err, "reported not serviceable")
	})

	t.Run("all serviceable returns nil", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()
		s.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10, Address: "localhost:10", Hostname: "localhost"}))
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.CurrentTarget).Return(map[string]*meta.DmChannel{
			channelName: {VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName}},
		})
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetSealedSegmentsByChannel(mock.Anything, collectionID, channelName, meta.CurrentTarget).Return(map[int64]*datapb.SegmentInfo{})

		s.dist.ChannelDistManager.Update(10, &meta.DmChannel{
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName},
			Node:         10,
			Version:      1,
			View: &meta.LeaderView{
				ID: 10, CollectionID: collectionID, Channel: channelName,
				Status:   &querypb.LeaderViewStatus{Serviceable: true},
				Segments: map[int64]*querypb.SegmentDist{},
			},
		})

		err := s.CheckAllReplicasServiceable(context.Background(), collectionID)
		assert.NoError(t, err)
	})
}

func TestGetLeakedResourcesByCollectionPerRG(t *testing.T) {
	const collectionID int64 = 100

	// Replica in meta holds nodes {10, 11}. Any segment/channel on a different node is leaked.
	replica := meta.NewReplica(&querypb.Replica{
		ID:           1,
		CollectionID: collectionID,
		Nodes:        []int64{10, 11},
	}, typeutil.NewUniqueSet(10, 11))

	idAllocator := func() func() (int64, error) {
		var id int64
		return func() (int64, error) {
			id++
			return id, nil
		}
	}
	newServer := func() *Server {
		nodeMgr := session.NewNodeManager()
		return &Server{
			meta:    meta.NewMeta(idAllocator(), nil, nodeMgr),
			dist:    meta.NewDistributionManager(nodeMgr),
			nodeMgr: nodeMgr,
		}
	}

	t.Run("no leaked resources returns empty map", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()

		leaked := s.GetLeakedResourcesByCollectionPerRG(context.Background(), collectionID, nil)
		assert.Empty(t, leaked)
	})

	t.Run("leaked resources attributed to the resource group of the holding node", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()
		// Authoritative mapping: leaked node 99 belongs to rg2, node 98 belongs to rg3.
		mockerRG := mockey.Mock((*meta.ResourceManager).GetResourceGroupByNodeID).To(func(_ *meta.ResourceManager, nodeID int64) string {
			switch nodeID {
			case 99:
				return "rg2"
			case 98:
				return "rg3"
			}
			return ""
		}).Build()
		defer mockerRG.UnPatch()

		// Node 10 is in replica -> not leaked. Nodes 99 (rg2, 2 segments) and 98 (rg3, 1 channel) are leaked.
		s.dist.SegmentDistManager.Update(10, meta.SegmentFromInfo(&datapb.SegmentInfo{ID: 1, CollectionID: collectionID}))
		s.dist.SegmentDistManager.Update(99, meta.SegmentFromInfo(&datapb.SegmentInfo{ID: 2, CollectionID: collectionID}),
			meta.SegmentFromInfo(&datapb.SegmentInfo{ID: 3, CollectionID: collectionID}))
		s.dist.ChannelDistManager.Update(98, meta.DmChannelFromVChannel(&datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "c1"}))

		// ResourceManager remains authoritative when both mappings contain a node.
		leaked := s.GetLeakedResourcesByCollectionPerRG(context.Background(), collectionID, map[int64]string{99: "other", 98: "other"})
		assert.Equal(t, map[string]int{"rg2": 2, "rg3": 1}, leaked)
	})

	t.Run("leaked node in no resource group attributed to empty group", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()
		mockerRG := mockey.Mock((*meta.ResourceManager).GetResourceGroupByNodeID).Return("").Build()
		defer mockerRG.UnPatch()

		s.dist.SegmentDistManager.Update(99, meta.SegmentFromInfo(&datapb.SegmentInfo{ID: 1, CollectionID: collectionID}))

		leaked := s.GetLeakedResourcesByCollectionPerRG(context.Background(), collectionID, nil)
		assert.Equal(t, map[string]int{"": 1}, leaked)
	})

	t.Run("embedded query node residual uses streaming node RG until released", func(t *testing.T) {
		ctx := context.Background()
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()
		// Use the real ResourceManager: embedded QueryNodes never enter its RG map.
		// Role-specific QueryNode labels need not match the StreamingNode's RG.
		s.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID: 98,
			Labels: map[string]string{
				sessionutil.LabelStreamingNodeEmbeddedQueryNode: "1",
				sessionutil.LabelResourceGroup:                  "querynode-label",
			},
		}))
		require.NoError(t, s.meta.ReconcileNodes(ctx))
		assert.Empty(t, s.meta.GetResourceGroupByNodeID(98))
		s.dist.ChannelDistManager.Update(98, meta.DmChannelFromVChannel(&datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "c1"}))

		assert.Equal(t, map[string]int{"B": 1}, s.GetLeakedResourcesByCollectionPerRG(ctx, collectionID, map[int64]string{98: "B"}))
		assert.Equal(t, map[string]int{meta.DefaultResourceGroupName: 1}, s.GetLeakedResourcesByCollectionPerRG(ctx, collectionID, map[int64]string{98: meta.DefaultResourceGroupName}))
		assert.Equal(t, map[string]int{"": 1}, s.GetLeakedResourcesByCollectionPerRG(ctx, collectionID, nil))

		s.dist.ChannelDistManager.Update(98)
		assert.Empty(t, s.GetLeakedResourcesByCollectionPerRG(ctx, collectionID, map[int64]string{98: "B"}))
	})
}

func TestCheckReplicasServiceable(t *testing.T) {
	const collectionID int64 = 100
	const channelName = "test-channel-1"

	idAllocator := func() func() (int64, error) {
		var id int64
		return func() (int64, error) {
			id++
			return id, nil
		}
	}
	newServer := func() *Server {
		nodeMgr := session.NewNodeManager()
		targetMgr := meta.NewMockTargetManager(t)
		return &Server{
			meta:      meta.NewMeta(idAllocator(), nil, nodeMgr),
			dist:      meta.NewDistributionManager(nodeMgr),
			nodeMgr:   nodeMgr,
			targetMgr: targetMgr,
		}
	}

	t.Run("no replicas returns empty map", func(t *testing.T) {
		s := newServer()
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{}).Build()
		defer mocker.UnPatch()

		errs := s.CheckReplicasServiceable(context.Background(), collectionID)
		assert.Empty(t, errs)
	})

	t.Run("collects errors for every unserviceable replica without failing fast", func(t *testing.T) {
		s := newServer()
		// Two replicas, each missing a shard leader for the channel -> both unserviceable.
		replicas := []*meta.Replica{
			meta.NewReplica(&querypb.Replica{ID: 1, CollectionID: collectionID, ResourceGroup: "rg1", Nodes: []int64{10, 11}}, typeutil.NewUniqueSet(10, 11)),
			meta.NewReplica(&querypb.Replica{ID: 2, CollectionID: collectionID, ResourceGroup: "rg2", Nodes: []int64{20, 21}}, typeutil.NewUniqueSet(20, 21)),
		}
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return(replicas).Build()
		defer mocker.UnPatch()
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.CurrentTarget).Return(map[string]*meta.DmChannel{
			channelName: {VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName}},
		})

		errs := s.CheckReplicasServiceable(context.Background(), collectionID)
		// Both replicas reported, keyed by replica ID (not just the first failure).
		assert.Len(t, errs, 2)
		assert.ErrorContains(t, errs[1], "no leader for channel")
		assert.ErrorContains(t, errs[2], "no leader for channel")
	})

	t.Run("serviceable replica is absent from the map", func(t *testing.T) {
		s := newServer()
		replica := meta.NewReplica(&querypb.Replica{ID: 1, CollectionID: collectionID, ResourceGroup: "rg1", Nodes: []int64{10, 11}}, typeutil.NewUniqueSet(10, 11))
		mocker := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		defer mocker.UnPatch()
		s.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10, Address: "localhost:10", Hostname: "localhost"}))
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.CurrentTarget).Return(map[string]*meta.DmChannel{
			channelName: {VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName}},
		})
		s.targetMgr.(*meta.MockTargetManager).EXPECT().GetSealedSegmentsByChannel(mock.Anything, collectionID, channelName, meta.CurrentTarget).Return(map[int64]*datapb.SegmentInfo{})
		s.dist.ChannelDistManager.Update(10, &meta.DmChannel{
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName},
			Node:         10,
			Version:      1,
			View: &meta.LeaderView{
				ID: 10, CollectionID: collectionID, Channel: channelName,
				Status:   &querypb.LeaderViewStatus{Serviceable: true},
				Segments: map[int64]*querypb.SegmentDist{},
			},
		})

		errs := s.CheckReplicasServiceable(context.Background(), collectionID)
		assert.Empty(t, errs)
	})
}

type fakeSessionWatcher struct {
	ch chan *sessionutil.SessionEvent
}

func (f *fakeSessionWatcher) EventChannel() <-chan *sessionutil.SessionEvent {
	return f.ch
}

func (f *fakeSessionWatcher) Stop() {}

func TestWatchNodesEvictStaleSameAddress(t *testing.T) {
	t.Run("SessionAddEvent evicts older same-address node before adding newer node", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		server := createSimpleTestServer()
		server.ctx, server.cancel = ctx, cancel
		server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   10,
			Address:  "10.0.0.1:21123",
			Hostname: "pod-0",
		}))
		server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   11,
			Address:  "10.0.0.2:21123",
			Hostname: "pod-1",
		}))

		var mu sync.Mutex
		var events []string
		up20 := make(chan struct{}, 1)
		down11 := make(chan struct{}, 1)
		mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, node int64) {
			mu.Lock()
			events = append(events, fmt.Sprintf("down:%d", node))
			mu.Unlock()
			if node == 11 {
				select {
				case down11 <- struct{}{}:
				default:
				}
			}
		}).Build()
		defer mockDown.UnPatch()
		mockUp := mockey.Mock((*Server).handleNodeUp).To(func(_ *Server, node int64) {
			mu.Lock()
			events = append(events, fmt.Sprintf("up:%d", node))
			mu.Unlock()
			if node == 20 {
				select {
				case up20 <- struct{}{}:
				default:
				}
			}
		}).Build()
		defer mockUp.UnPatch()

		watcher := &fakeSessionWatcher{ch: make(chan *sessionutil.SessionEvent, 4)}
		mockSession := sessionutil.NewMockSession(t)
		mockSession.EXPECT().WatchServices(typeutil.QueryNodeRole, int64(2), mock.Anything).Return(watcher)
		server.session = mockSession

		server.wg.Add(1)
		go server.watchNodes(1)

		watcher.ch <- &sessionutil.SessionEvent{
			EventType: sessionutil.SessionAddEvent,
			Session:   createTestSession(20, "10.0.0.1:21123", false),
		}
		<-up20

		assert.Nil(t, server.nodeMgr.Get(10), "stale same-address node should be evicted immediately")
		assert.NotNil(t, server.nodeMgr.Get(20), "new node should be added")
		assert.NotNil(t, server.nodeMgr.Get(11), "different-address node should remain untouched")

		mu.Lock()
		assert.Equal(t, []string{"down:10", "up:20"}, events)
		mu.Unlock()

		// Delayed SessionDelEvent for already-evicted node 10 must be a no-op.
		watcher.ch <- &sessionutil.SessionEvent{
			EventType: sessionutil.SessionDelEvent,
			Session:   createTestSession(10, "10.0.0.1:21123", false),
		}
		// Send a follow-up event for node 11 to synchronize the watcher loop.
		watcher.ch <- &sessionutil.SessionEvent{
			EventType: sessionutil.SessionDelEvent,
			Session:   createTestSession(11, "10.0.0.2:21123", false),
		}
		<-down11

		cancel()
		server.wg.Wait()

		mu.Lock()
		assert.Equal(t, []string{"down:10", "up:20", "down:11"}, events, "delayed SessionDelEvent for evicted node 10 should not call handleNodeDown")
		mu.Unlock()
		assert.NotNil(t, server.nodeMgr.Get(20))
		assert.Nil(t, server.nodeMgr.Get(11))
	})

	t.Run("out-of-order SessionAddEvent with older ServerID does not evict newer node", func(t *testing.T) {
		server := createSimpleTestServer()
		server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   20,
			Address:  "10.0.0.1:21123",
			Hostname: "pod-0",
		}))

		var downCalled, upCalled []int64
		mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, node int64) {
			downCalled = append(downCalled, node)
		}).Build()
		defer mockDown.UnPatch()
		mockUp := mockey.Mock((*Server).handleNodeUp).To(func(_ *Server, node int64) {
			upCalled = append(upCalled, node)
		}).Build()
		defer mockUp.UnPatch()

		server.handleSessionEvent(&sessionutil.SessionEvent{
			EventType: sessionutil.SessionAddEvent,
			Session:   createTestSession(10, "10.0.0.1:21123", false),
		})

		assert.NotNil(t, server.nodeMgr.Get(20), "newer node must not be evicted")
		assert.Nil(t, server.nodeMgr.Get(10), "stale out-of-order node must not be added")
		assert.Empty(t, downCalled)
		assert.Empty(t, upCalled)
	})

	t.Run("duplicate SessionAddEvent with same ServerID does not self-evict", func(t *testing.T) {
		server := createSimpleTestServer()
		server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   20,
			Address:  "10.0.0.1:21123",
			Hostname: "pod-0",
		}))

		var downCalled, upCalled []int64
		mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, node int64) {
			downCalled = append(downCalled, node)
		}).Build()
		defer mockDown.UnPatch()
		mockUp := mockey.Mock((*Server).handleNodeUp).To(func(_ *Server, node int64) {
			upCalled = append(upCalled, node)
		}).Build()
		defer mockUp.UnPatch()

		server.handleSessionEvent(&sessionutil.SessionEvent{
			EventType: sessionutil.SessionAddEvent,
			Session:   createTestSession(20, "10.0.0.1:21123", false),
		})

		assert.NotNil(t, server.nodeMgr.Get(20))
		assert.Empty(t, downCalled)
		assert.Equal(t, []int64{20}, upCalled)
	})

	t.Run("empty address nodes are never evicted", func(t *testing.T) {
		server := createSimpleTestServer()
		server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   10,
			Address:  "",
			Hostname: "standalone",
		}))

		var downCalled []int64
		mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, node int64) {
			downCalled = append(downCalled, node)
		}).Build()
		defer mockDown.UnPatch()
		mockUp := mockey.Mock((*Server).handleNodeUp).Return().Build()
		defer mockUp.UnPatch()

		server.handleSessionEvent(&sessionutil.SessionEvent{
			EventType: sessionutil.SessionAddEvent,
			Session:   createTestSession(20, "", false),
		})

		assert.NotNil(t, server.nodeMgr.Get(10))
		assert.NotNil(t, server.nodeMgr.Get(20))
		assert.Empty(t, downCalled)
	})

	t.Run("delayed SessionUpdateEvent and SessionDelEvent for already-evicted node are no-ops", func(t *testing.T) {
		server := createSimpleTestServer()
		server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   20,
			Address:  "10.0.0.1:21123",
			Hostname: "pod-0",
		}))

		var downCalled []int64
		mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, node int64) {
			downCalled = append(downCalled, node)
		}).Build()
		defer mockDown.UnPatch()
		listener := server.meta.ListenResourceGroupChanged(server.ctx)
		listener.Sync()

		server.handleSessionEvent(&sessionutil.SessionEvent{
			EventType: sessionutil.SessionUpdateEvent,
			Session:   createTestSession(10, "10.0.0.1:21123", true),
		})
		server.handleSessionEvent(&sessionutil.SessionEvent{
			EventType: sessionutil.SessionDelEvent,
			Session:   createTestSession(10, "10.0.0.1:21123", false),
		})

		select {
		case <-listener.WaitChan():
			t.Fatal("delayed events for an evicted node triggered reconciliation")
		default:
		}
		assert.Empty(t, downCalled)
		assert.NotNil(t, server.nodeMgr.Get(20))
		assert.False(t, server.nodeMgr.Get(20).IsStoppingState())
	})

	t.Run("embedded QueryNode in StreamingNode sharing same address is evicted", func(t *testing.T) {
		server := createSimpleTestServer()
		embeddedLabels := map[string]string{
			sessionutil.LabelStreamingNodeEmbeddedQueryNode: "1",
		}
		server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   10,
			Address:  "10.0.0.5:22222",
			Hostname: "sn-0",
			Labels:   embeddedLabels,
		}))

		var events []string
		mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, node int64) {
			events = append(events, fmt.Sprintf("down:%d", node))
		}).Build()
		defer mockDown.UnPatch()
		mockUp := mockey.Mock((*Server).handleNodeUp).To(func(_ *Server, node int64) {
			events = append(events, fmt.Sprintf("up:%d", node))
		}).Build()
		defer mockUp.UnPatch()

		newSess := createTestSession(20, "10.0.0.5:22222", false)
		newSess.ServerLabels = embeddedLabels
		server.handleSessionEvent(&sessionutil.SessionEvent{
			EventType: sessionutil.SessionAddEvent,
			Session:   newSess,
		})

		assert.Nil(t, server.nodeMgr.Get(10))
		assert.NotNil(t, server.nodeMgr.Get(20))
		assert.True(t, server.nodeMgr.Get(20).IsEmbeddedQueryNodeInStreamingNode())
		assert.Equal(t, []string{"down:10", "up:20"}, events)
	})
}

func TestRewatchNodesDedupSameAddress(t *testing.T) {
	t.Run("removes existing older same-address node and adds only highest ServerID", func(t *testing.T) {
		for iter := 0; iter < 10; iter++ {
			server := createSimpleTestServer()
			server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
				NodeID:   10,
				Address:  "10.0.0.1:21123",
				Hostname: "pod-0",
			}))
			var events []string
			mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, node int64) {
				events = append(events, fmt.Sprintf("down:%d", node))
			}).Build()
			mockUp := mockey.Mock((*Server).handleNodeUp).To(func(_ *Server, node int64) {
				events = append(events, fmt.Sprintf("up:%d", node))
			}).Build()

			sessions := map[string]*sessionutil.Session{
				"querynode-10": createTestSession(10, "10.0.0.1:21123", false),
				"querynode-20": createTestSession(20, "10.0.0.1:21123", false),
				"querynode-30": createTestSession(30, "10.0.0.1:21123", false),
				"querynode-40": createTestSession(40, "10.0.0.2:21123", false),
			}

			err := server.rewatchNodes(sessions)
			mockDown.UnPatch()
			mockUp.UnPatch()

			assert.NoError(t, err)
			assert.Nil(t, server.nodeMgr.Get(10))
			assert.Nil(t, server.nodeMgr.Get(20))
			assert.NotNil(t, server.nodeMgr.Get(30))
			assert.NotNil(t, server.nodeMgr.Get(40))
			assert.GreaterOrEqual(t, len(events), 3)
			assert.Equal(t, "down:10", events[0], "stale node 10 must be evicted before adding online nodes")
			assert.ElementsMatch(t, []string{"up:30", "up:40"}, events[1:])
		}
	})

	t.Run("cold start with two same-address sessions adds only highest ServerID", func(t *testing.T) {
		server := createSimpleTestServer()
		var downCalled, upCalled []int64
		mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, node int64) {
			downCalled = append(downCalled, node)
		}).Build()
		defer mockDown.UnPatch()
		mockUp := mockey.Mock((*Server).handleNodeUp).To(func(_ *Server, node int64) {
			upCalled = append(upCalled, node)
		}).Build()
		defer mockUp.UnPatch()

		sessions := map[string]*sessionutil.Session{
			"querynode-10": createTestSession(10, "10.0.0.1:21123", false),
			"querynode-20": createTestSession(20, "10.0.0.1:21123", false),
		}

		err := server.rewatchNodes(sessions)
		assert.NoError(t, err)
		assert.Nil(t, server.nodeMgr.Get(10))
		assert.NotNil(t, server.nodeMgr.Get(20))
		assert.Empty(t, downCalled)
		assert.Equal(t, []int64{20}, upCalled)
	})

	t.Run("empty addresses are not deduplicated", func(t *testing.T) {
		server := createSimpleTestServer()
		mockUp := mockey.Mock((*Server).handleNodeUp).Return().Build()
		defer mockUp.UnPatch()

		sessions := map[string]*sessionutil.Session{
			"querynode-10": createTestSession(10, "", false),
			"querynode-20": createTestSession(20, "", false),
		}

		err := server.rewatchNodes(sessions)
		assert.NoError(t, err)
		assert.NotNil(t, server.nodeMgr.Get(10))
		assert.NotNil(t, server.nodeMgr.Get(20))
	})
}

func newTestServerForRG(t *testing.T, ctx context.Context, nodeMgr *session.NodeManager, rm *meta.ResourceManager) *Server {
	t.Helper()
	scheduler := task.NewMockScheduler(t)
	scheduler.EXPECT().AddExecutor(mock.Anything).Maybe()
	scheduler.EXPECT().RemoveExecutor(mock.Anything).Maybe()
	scheduler.EXPECT().RemoveByNode(mock.Anything).Maybe()
	distCtrl := dist.NewMockController(t)
	distCtrl.EXPECT().StartDistInstance(mock.Anything, mock.Anything).Maybe()
	distCtrl.EXPECT().Remove(mock.Anything).Maybe()
	return &Server{
		ctx:                 ctx,
		nodeMgr:             nodeMgr,
		meta:                &meta.Meta{ResourceManager: rm},
		dist:                meta.NewDistributionManager(nodeMgr),
		taskScheduler:       scheduler,
		distController:      distCtrl,
		checkerController:   &checkers.CheckerController{},
		metricsCacheManager: metricsinfo.NewMetricsCacheManager(),
	}
}

func TestReplacementKeepsSpareInDefaultGroup(t *testing.T) {
	for _, event := range []string{"add", "rewatch"} {
		t.Run(event, func(t *testing.T) {
			ctx := t.Context()
			catalog := metastoreMocks.NewQueryCoordCatalog(t)
			catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil)
			catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			nodes := session.NewNodeManager()
			rm := meta.NewResourceManager(catalog, nodes)
			_, err := rm.AddResourceGroup(ctx, "rg1", &rgpb.ResourceGroupConfig{
				Requests: &rgpb.ResourceGroupLimit{NodeNum: 1},
				Limits:   &rgpb.ResourceGroupLimit{NodeNum: 1},
			})
			require.NoError(t, err)
			server := newTestServerForRG(t, ctx, nodes, rm)
			const address = "10.0.0.1:21123"
			nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10, Address: address}))
			require.NoError(t, rm.ReconcileNodes(ctx))
			spare := createTestSession(30, "10.0.0.2:21123", false)
			nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 30, Address: spare.Address}))
			require.NoError(t, rm.ReconcileNodes(ctx))
			require.Equal(t, "rg1", rm.GetResourceGroupByNodeID(10))
			require.Equal(t, meta.DefaultResourceGroupName, rm.GetResourceGroupByNodeID(30))

			// Run recovery at the first possible notification, before the watch can continue.
			notifications := 0
			defer mockey.Mock((*meta.ResourceManager).NotifyNodeChange).To(func(manager *meta.ResourceManager) {
				notifications++
				require.NoError(t, manager.ReconcileNodes(ctx))
				require.NoError(t, manager.AutoRecoverResourceGroup(ctx, "rg1"))
			}).Build().UnPatch()
			replacement := createTestSession(20, address, false)
			if event == "add" {
				server.handleSessionEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: replacement})
			} else {
				require.NoError(t, server.rewatchNodes(map[string]*sessionutil.Session{"querynode-20": replacement, "querynode-30": spare}))
			}
			require.Equal(t, "rg1", rm.GetResourceGroupByNodeID(20))
			require.Equal(t, meta.DefaultResourceGroupName, rm.GetResourceGroupByNodeID(30))
			require.Equal(t, 1, notifications)
		})
	}
}

func TestSessionAddEventReplacesNodeInResourceGroup(t *testing.T) {
	ctx := context.Background()
	catalog := metastoreMocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

	nodeMgr := session.NewNodeManager()
	rm := meta.NewResourceManager(catalog, nodeMgr)
	_, err := rm.AddResourceGroup(ctx, "rg1", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 1},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 1},
	})
	assert.NoError(t, err)

	server := newTestServerForRG(t, ctx, nodeMgr, rm)

	observer := observers.NewResourceObserver(rm)
	observer.Start()
	t.Cleanup(observer.Stop)

	// Register initial node 10 into rg1.
	server.handleSessionEvent(&sessionutil.SessionEvent{
		EventType: sessionutil.SessionAddEvent,
		Session:   createTestSession(10, "10.0.0.1:21123", false),
	})
	require.Eventually(t, func() bool { return rm.GetResourceGroupByNodeID(10) == "rg1" }, 5*time.Second, 10*time.Millisecond)

	// Restarted node 20 comes up at the exact same address before node 10's lease expires.
	server.handleSessionEvent(&sessionutil.SessionEvent{
		EventType: sessionutil.SessionAddEvent,
		Session:   createTestSession(20, "10.0.0.1:21123", false),
	})
	assert.Nil(t, nodeMgr.Get(10))
	assert.NotNil(t, nodeMgr.Get(20))
	require.Eventually(t, func() bool { return rm.GetResourceGroupByNodeID(20) == "rg1" }, 5*time.Second, 10*time.Millisecond)
	assert.Empty(t, rm.GetResourceGroupByNodeID(10))

	// Delayed SessionDelEvent for node 10 must not trigger HandleNodeDown again.
	downCalls := 0
	mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, _ int64) {
		downCalls++
	}).Build()
	defer mockDown.UnPatch()

	server.handleSessionEvent(&sessionutil.SessionEvent{
		EventType: sessionutil.SessionDelEvent,
		Session:   createTestSession(10, "10.0.0.1:21123", false),
	})
	assert.Equal(t, 0, downCalls)
	assert.Equal(t, "rg1", rm.GetResourceGroupByNodeID(20))
}

func TestRewatchNodesColdStartWithNodeFilter(t *testing.T) {
	ctx := context.Background()
	catalog := metastoreMocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().GetResourceGroups(mock.Anything).Return([]*querypb.ResourceGroup{
		{
			Name: meta.DefaultResourceGroupName,
			Config: &rgpb.ResourceGroupConfig{
				Requests: &rgpb.ResourceGroupLimit{NodeNum: 0},
				Limits:   &rgpb.ResourceGroupLimit{NodeNum: 10000},
			},
		},
		{
			Name:  "rg_filtered",
			Nodes: []int64{10},
			Config: &rgpb.ResourceGroupConfig{
				Requests: &rgpb.ResourceGroupLimit{NodeNum: 1},
				Limits:   &rgpb.ResourceGroupLimit{NodeNum: 1},
				NodeFilter: &rgpb.ResourceGroupNodeFilter{
					NodeLabels: []*commonpb.KeyValuePair{
						{Key: "role", Value: "search"},
					},
				},
			},
		},
	}, nil)
	catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

	// Simulate QueryCoord cold start: nodeMgr is initially empty while rg_filtered still has node 10 persisted.
	nodeMgr := session.NewNodeManager()
	rm := meta.NewResourceManager(catalog, nodeMgr)
	assert.NoError(t, rm.Recover(ctx))
	assert.Equal(t, "rg_filtered", rm.GetResourceGroupByNodeID(10))

	server := newTestServerForRG(t, ctx, nodeMgr, rm)

	oldSess := createTestSession(10, "10.0.0.1:21123", false)
	oldSess.ServerLabels = map[string]string{"role": "search"}
	newSess := createTestSession(20, "10.0.0.1:21123", false)
	newSess.ServerLabels = map[string]string{"role": "search"}

	err := server.rewatchNodes(map[string]*sessionutil.Session{
		"querynode-10": oldSess,
		"querynode-20": newSess,
	})
	assert.NoError(t, err)

	assert.Nil(t, nodeMgr.Get(10), "stale node 10 should not enter nodeMgr")
	assert.NotNil(t, nodeMgr.Get(20), "newer node 20 should be added to nodeMgr")

	require.NoError(t, rm.ReconcileNodes(ctx)) // Start-up pass after the session snapshot.
	rg := rm.GetResourceGroup(ctx, "rg_filtered")
	assert.NotContains(t, rg.GetAllNodes(), int64(10), "stale node 10 must be evicted from rg_filtered physical nodes")
	assert.Empty(t, rm.GetResourceGroupByNodeID(10))
	assert.ElementsMatch(t, []int64{20}, rg.GetAllNodes())
	assert.Equal(t, "rg_filtered", rm.GetResourceGroupByNodeID(20), "new node 20 should take the slot in rg_filtered")

	// Delayed SessionDelEvent for node 10 must be a clean no-op.
	downCalls := 0
	mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, _ int64) {
		downCalls++
	}).Build()
	defer mockDown.UnPatch()

	server.handleSessionEvent(&sessionutil.SessionEvent{
		EventType: sessionutil.SessionDelEvent,
		Session:   oldSess,
	})
	assert.Equal(t, 0, downCalls)
	assert.Equal(t, "rg_filtered", rm.GetResourceGroupByNodeID(20))
}
