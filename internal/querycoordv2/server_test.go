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
	"slices"
	"strconv"
	"sync"
	"testing"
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
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metacache/metacachetest"
	metastoreMocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	coordMocks "github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/mocks"
	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	balancercache "github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/nodeview"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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
	// Node lifecycle tests do not start StreamingCoord's ChannelManager.
	channels := mockey.Mock(channel.GetClusterChannels).Return(message.ClusterChannels{}).Build()
	suite.T().Cleanup(func() { channels.UnPatch() })
	suite.T().Cleanup(withStreamingQueryNodes(map[string]typeutil.UniqueSet{
		meta.DefaultResourceGroupName: typeutil.NewUniqueSet(10001, 10002, 10003),
	}))
	// These node lifecycle tests have no pending schema ALTER.
	schemaTarget := mockey.Mock(broadcast.GetPendingSchemaTarget).Return(nil, nil).Build()
	suite.T().Cleanup(func() { schemaTarget.UnPatch() })
	provider := newRuntimeDataViewProvider(suite.T())
	// Keep one allocator across runtime restarts, just as the coordinator's
	// persisted allocator does. Node lifecycle tests do not run RootCoord RPCs.
	allocateVersion := params.RandomIncrementIDAllocator()
	var createRuntime func(context.Context, qviewsRuntimeDependencies) (*qviewsRuntime, error)
	patch := mockey.Mock(newQViewsRuntime).Origin(&createRuntime).To(func(ctx context.Context, deps qviewsRuntimeDependencies) (*qviewsRuntime, error) {
		deps.dataViewProvider = provider
		deps.loadConfigDependencies.AllocateVersion = func(context.Context) (uint64, error) {
			id, err := allocateVersion()
			return uint64(id), err
		}
		return createRuntime(ctx, deps)
	}).Build()
	suite.T().Cleanup(func() { patch.UnPatch() })

	var err error
	suite.tikvCli = tikv.SetupLocalTxn()
	suite.server, err = suite.newQueryCoord()

	suite.Require().NoError(err)
	suite.hackServer()
	err = suite.server.Start()
	suite.NoError(err)

	// DDL callbacks are registered by mixCoord.enableExternalAccess in
	// production, which the unit test ServerSuite bypasses; register them here
	// so LoadCollection/alter-load-config broadcasts can find their ack
	// callbacks (same as ServiceSuite.SetupTest).
	registry.ResetRegistration()
	RegisterDDLCallbacks(suite.server)

	for i := range suite.nodes {
		suite.nodes[i] = mocks.NewMockQueryNode(suite.T(), suite.server.etcdCli, int64(i))
		err := suite.nodes[i].Start()
		suite.Require().NoError(err)
		ok := suite.waitNodeUp(suite.nodes[i], 5*time.Second)
		suite.Require().True(ok)
		suite.server.meta.HandleNodeUp(suite.ctx, suite.nodes[i].ID)
		suite.expectLoadAndReleasePartitions(suite.nodes[i])
	}

	suite.loadAll()
	for _, collection := range suite.collections {
		suite.True(suite.server.qviewsRuntime.loadConfigStore.Contains(collection))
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

func TestQueryCoordInitRejectsUnknownMetaStore(t *testing.T) {
	storeType := &Params.MetaStoreCfg.MetaStoreType
	previous := storeType.SwapTempValue("unknown")
	defer storeType.SwapTempValue(previous)

	server := &Server{ctx: t.Context()}
	assert.ErrorContains(t, server.initQueryCoord(), "unsupported meta store: unknown")
	assert.Equal(t, commonpb.StateCode_Initializing, server.State())
}

func TestQueryCoordStartPropagatesSessionError(t *testing.T) {
	defer mockey.Mock((*sessionutil.Session).GetSessions).Return(nil, int64(0), context.Canceled).Build().UnPatch()
	server := &Server{ctx: t.Context(), session: &sessionutil.Session{}}
	server.UpdateStateCode(commonpb.StateCode_Initializing)

	assert.ErrorIs(t, server.Start(), context.Canceled)
	assert.Equal(t, commonpb.StateCode_Initializing, server.State())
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
		suite.True(suite.server.qviewsRuntime.loadConfigStore.Contains(collection))
	}

	suite.True(suite.server.nodeMgr.Get(suite.nodes[0].ID).IsStoppingState())
}

func (suite *ServerSuite) TestNodeUp() {
	node1 := mocks.NewMockQueryNode(suite.T(), suite.server.etcdCli, 100)
	node1.EXPECT().GetDataDistribution(mock.Anything, mock.Anything).Return(&querypb.GetDataDistributionResponse{Status: merr.Success()}, nil).Maybe()
	err := node1.Start()
	suite.NoError(err)
	defer node1.Stop()

	suite.Eventually(func() bool {
		node := suite.server.nodeMgr.Get(node1.ID)
		if node == nil {
			return false
		}
		// QueryView placement uses the published node cache, not legacy
		// per-collection replica membership.
		return suite.server.qviewsRuntime.balanceCache.GetNode(node1.ID) != nil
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
		return suite.server.qviewsRuntime.balanceCache.GetNode(downNode.ID) == nil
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

func (suite *ServerSuite) TestStop() {
	suite.server.Stop()
	// Stop has to be idempotent
	suite.server.Stop()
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

func (suite *ServerSuite) hackServer() {
	suite.broker = meta.NewMockBroker(suite.T())
	suite.server.broker = suite.broker

	for _, collection := range suite.collections {
		suite.broker.EXPECT().DescribeCollection(mock.Anything, collection).Return(&milvuspb.DescribeCollectionResponse{
			DbName:         util.DefaultDBName,
			DbId:           1,
			CollectionID:   collection,
			CollectionName: "collection_" + strconv.FormatInt(collection, 10),
			Schema:         &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100}, {FieldID: 101}, {FieldID: 102}}},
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
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100}, {FieldID: 101}, {FieldID: 102}}},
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

// newMetaView returns a MetaStore whose collection view holds the suite's
// collections, as RootCoord would publish them.
func (suite *ServerSuite) newMetaView() metacache.MetaStore {
	store := metacache.NewMetaStore(nil)
	metacachetest.Collections(store).PutDatabase(&metacache.DatabaseInfo{ID: 1, Name: util.DefaultDBName})
	for _, collection := range suite.collections {
		store.PutCollection(&metacache.CollectionInfo{
			ID:           collection,
			DatabaseName: util.DefaultDBName,
			DatabaseID:   1,
			Partitions:   suite.partitions[collection],
			Schema: &schemapb.CollectionSchema{
				Name:   "collection_" + strconv.FormatInt(collection, 10),
				Fields: []*schemapb.FieldSchema{{FieldID: 100}, {FieldID: 101}, {FieldID: 102}},
			},
		})
	}
	return store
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
	server.SetMetaView(suite.newMetaView())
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

	mockHandleNodeStopping := mockey.Mock((*Server).handleNodeStopping).Return().Build()
	defer mockHandleNodeStopping.UnPatch()

	server.meta = &meta.Meta{
		ResourceManager: meta.NewResourceManager(nil, nil),
	}
	mockCheckNodesInResourceGroup := mockey.Mock((*meta.ResourceManager).CheckNodesInResourceGroup).Return().Build()
	defer mockCheckNodesInResourceGroup.UnPatch()

	// Act: Call rewatchNodes
	err := server.rewatchNodes(sessions)

	// Assert: Verify no error occurred
	assert.NoError(t, err)

	// Verify node 1004 was removed
	assert.Nil(t, server.nodeMgr.Get(1004), "Offline node should be removed")

	// Verify nodes 1001, 1002 exist
	assert.NotNil(t, server.nodeMgr.Get(1001), "Online node should exist")
	assert.NotNil(t, server.nodeMgr.Get(1002), "Online node should exist")
	assert.NotNil(t, server.nodeMgr.Get(1003), "Stopping node should exist")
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

	server.meta = &meta.Meta{
		ResourceManager: meta.NewResourceManager(nil, nil),
	}
	mockCheckNodesInResourceGroup := mockey.Mock((*meta.ResourceManager).CheckNodesInResourceGroup).Return().Build()
	defer mockCheckNodesInResourceGroup.UnPatch()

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
		metricsCacheManager: metricsinfo.NewMetricsCacheManager(),
		meta: &meta.Meta{
			ResourceManager: meta.NewResourceManager(nil, nil),
		},
	}

	mockInvalidateSystemInfoMetrics := mockey.Mock((*metricsinfo.MetricsCacheManager).InvalidateSystemInfoMetrics).Return().Build()
	defer mockInvalidateSystemInfoMetrics.UnPatch()

	mockResourceManagerHandleNodeDown := mockey.Mock((*meta.ResourceManager).HandleNodeDown).Return().Build()
	defer mockResourceManagerHandleNodeDown.UnPatch()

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
	ctx := context.Background()
	server := &Server{
		ctx:     ctx,
		nodeMgr: session.NewNodeManager(),
	}
	return server
}

func TestInitMetaRequiresMetaView(t *testing.T) {
	server := createSimpleTestServer()
	err := server.initMeta()
	assert.ErrorIs(t, err, merr.ErrServiceInternal)
	assert.Nil(t, server.meta)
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

func TestGetLeakedResourcesByCollectionPerRG(t *testing.T) {
	got := (&Server{}).GetLeakedResourcesByCollectionPerRG(t.Context(), 1, map[int64]string{99: "rg"})
	require.Equal(t, map[string]int{}, got)
}

type fileResourceObserverForTest struct{ FileResourceObserver }

func (*fileResourceObserverForTest) InitQueryCoord(*session.NodeManager, session.Cluster) {
	panic("patch with mockey")
}

func TestInitObserverRetainsFileResource(t *testing.T) {
	nodes := session.NewNodeManager()
	cluster := session.NewCluster(nodes, nil)
	defer cluster.Stop()
	observer := &fileResourceObserverForTest{}
	called := false
	patch := mockey.Mock((*fileResourceObserverForTest).InitQueryCoord).To(func(actual *fileResourceObserverForTest, manager *session.NodeManager, client session.Cluster) {
		assert.Same(t, observer, actual)
		assert.Same(t, nodes, manager)
		assert.Same(t, cluster, client)
		called = true
	}).Build()
	defer patch.UnPatch()
	server := &Server{ctx: t.Context(), nodeMgr: nodes, cluster: cluster, fileResourceObserver: observer}
	server.initObserver()
	assert.True(t, called)
	assert.NotNil(t, server.resourceObserver)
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
		server := &Server{
			ctx:     ctx,
			cancel:  cancel,
			nodeMgr: session.NewNodeManager(),
		}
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

		var downCalled, stoppingCalled []int64
		mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, node int64) {
			downCalled = append(downCalled, node)
		}).Build()
		defer mockDown.UnPatch()
		mockStopping := mockey.Mock((*Server).handleNodeStopping).To(func(_ *Server, node int64) {
			stoppingCalled = append(stoppingCalled, node)
		}).Build()
		defer mockStopping.UnPatch()

		server.handleSessionEvent(&sessionutil.SessionEvent{
			EventType: sessionutil.SessionUpdateEvent,
			Session:   createTestSession(10, "10.0.0.1:21123", true),
		})
		server.handleSessionEvent(&sessionutil.SessionEvent{
			EventType: sessionutil.SessionDelEvent,
			Session:   createTestSession(10, "10.0.0.1:21123", false),
		})

		assert.Empty(t, stoppingCalled)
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
			server.meta = &meta.Meta{
				ResourceManager: meta.NewResourceManager(nil, nil),
			}

			var events []string
			mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, node int64) {
				events = append(events, fmt.Sprintf("down:%d", node))
			}).Build()
			mockUp := mockey.Mock((*Server).handleNodeUp).To(func(_ *Server, node int64) {
				events = append(events, fmt.Sprintf("up:%d", node))
			}).Build()
			mockCheckRG := mockey.Mock((*meta.ResourceManager).CheckNodesInResourceGroup).Return().Build()

			sessions := map[string]*sessionutil.Session{
				"querynode-10": createTestSession(10, "10.0.0.1:21123", false),
				"querynode-20": createTestSession(20, "10.0.0.1:21123", false),
				"querynode-30": createTestSession(30, "10.0.0.1:21123", false),
				"querynode-40": createTestSession(40, "10.0.0.2:21123", false),
			}

			err := server.rewatchNodes(sessions)
			mockDown.UnPatch()
			mockUp.UnPatch()
			mockCheckRG.UnPatch()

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
		server.meta = &meta.Meta{
			ResourceManager: meta.NewResourceManager(nil, nil),
		}

		var downCalled, upCalled []int64
		mockDown := mockey.Mock((*Server).handleNodeDown).To(func(_ *Server, node int64) {
			downCalled = append(downCalled, node)
		}).Build()
		defer mockDown.UnPatch()
		mockUp := mockey.Mock((*Server).handleNodeUp).To(func(_ *Server, node int64) {
			upCalled = append(upCalled, node)
		}).Build()
		defer mockUp.UnPatch()
		mockCheckRG := mockey.Mock((*meta.ResourceManager).CheckNodesInResourceGroup).Return().Build()
		defer mockCheckRG.UnPatch()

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
		server.meta = &meta.Meta{
			ResourceManager: meta.NewResourceManager(nil, nil),
		}

		mockUp := mockey.Mock((*Server).handleNodeUp).Return().Build()
		defer mockUp.UnPatch()
		mockCheckRG := mockey.Mock((*meta.ResourceManager).CheckNodesInResourceGroup).Return().Build()
		defer mockCheckRG.UnPatch()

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

	server := &Server{
		ctx:                 ctx,
		nodeMgr:             nodeMgr,
		meta:                &meta.Meta{ResourceManager: rm},
		metricsCacheManager: metricsinfo.NewMetricsCacheManager(),
		qviewsRuntime:       &qviewsRuntime{},
	}

	// Register initial node 10 into rg1.
	server.handleSessionEvent(&sessionutil.SessionEvent{
		EventType: sessionutil.SessionAddEvent,
		Session:   createTestSession(10, "10.0.0.1:21123", false),
	})
	assert.Equal(t, "rg1", rm.GetResourceGroupByNodeID(10))

	// Restarted node 20 comes up at the exact same address before node 10's lease expires.
	server.handleSessionEvent(&sessionutil.SessionEvent{
		EventType: sessionutil.SessionAddEvent,
		Session:   createTestSession(20, "10.0.0.1:21123", false),
	})
	assert.Nil(t, nodeMgr.Get(10))
	assert.NotNil(t, nodeMgr.Get(20))
	assert.Empty(t, rm.GetResourceGroupByNodeID(10), "stale node 10 should be unassigned from rg1 immediately")
	assert.Equal(t, "rg1", rm.GetResourceGroupByNodeID(20), "restarted node 20 should take node 10's slot in rg1 immediately")

	// Delayed SessionDelEvent for node 10 must not trigger HandleNodeDown again.
	downCalls := 0
	mockRMDown := mockey.Mock((*meta.ResourceManager).HandleNodeDown).To(func(_ *meta.ResourceManager, _ context.Context, _ int64) {
		downCalls++
	}).Build()
	defer mockRMDown.UnPatch()

	server.handleSessionEvent(&sessionutil.SessionEvent{
		EventType: sessionutil.SessionDelEvent,
		Session:   createTestSession(10, "10.0.0.1:21123", false),
	})
	assert.Equal(t, 0, downCalls)
	assert.Equal(t, "rg1", rm.GetResourceGroupByNodeID(20))
}

func TestQueryViewPublishesWorkerDownBeforeResourceGroupRemoval(t *testing.T) {
	const address = "10.0.0.1:21123"
	oldSession := createTestSession(10, address, false)
	newSession := createTestSession(20, address, false)
	for _, tc := range []struct {
		name      string
		coldStart bool
		depart    func(*Server) error
	}{
		{
			name: "session deletion",
			depart: func(s *Server) error {
				s.handleSessionEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionDelEvent, Session: oldSession})
				return nil
			},
		},
		{
			name: "relist misses the old session before a buffered add",
			depart: func(s *Server) error {
				if err := s.rewatchNodes(map[string]*sessionutil.Session{}); err != nil {
					return err
				}
				s.handleSessionEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: oldSession})
				return nil
			},
		},
		{
			name: "new session replaces the old address",
			depart: func(s *Server) error {
				s.handleSessionEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: newSession})
				return nil
			},
		},
		{
			name:      "cold relist deduplicates the old address",
			coldStart: true,
			depart: func(s *Server) error {
				return s.rewatchNodes(map[string]*sessionutil.Session{"querynode-10": oldSession, "querynode-20": newSession})
			},
		},
		{
			name:      "cold relist only finds the old node in resource group metadata",
			coldStart: true,
			depart: func(s *Server) error {
				return s.rewatchNodes(map[string]*sessionutil.Session{"querynode-20": newSession})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			catalog := metastoreMocks.NewQueryCoordCatalog(t)
			catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil).Maybe()
			server := createSimpleTestServer()
			server.metricsCacheManager = metricsinfo.NewMetricsCacheManager()
			rm := meta.NewResourceManager(catalog, server.nodeMgr)
			server.meta = &meta.Meta{ResourceManager: rm}
			if tc.coldStart {
				catalog.EXPECT().GetResourceGroups(mock.Anything).Return([]*querypb.ResourceGroup{{
					Name:   meta.DefaultResourceGroupName,
					Nodes:  []int64{10},
					Config: rm.GetResourceGroup(ctx, meta.DefaultResourceGroupName).GetConfig(),
				}}, nil)
				require.NoError(t, rm.Recover(ctx))
			}
			var onNodes func(*qnmanager.NodeSnapshot)
			replay := mockey.Mock((*fakeRuntimeQueryNodeClient).RegisterQueryNodeListener).To(
				func(_ *fakeRuntimeQueryNodeClient, _ context.Context, listener func(*qnmanager.NodeSnapshot)) (func(), error) {
					onNodes = listener
					listener(&qnmanager.NodeSnapshot{Nodes: map[int64]*qnmanager.NodeInfo{10: {ServerID: 10}}})
					return func() {}, nil
				},
			).Build()
			t.Cleanup(func() { replay.UnPatch() })
			publisher, err := nodeview.NewQueryNodePublisher(ctx, &fakeRuntimeQueryNodeClient{}, rm)
			require.NoError(t, err)
			t.Cleanup(publisher.Close)
			server.qviewsRuntime = &qviewsRuntime{nodePublisher: publisher}
			var live map[int64]*api.NodeInfo
			t.Cleanup(publisher.RegisterNodeListener(func(_, curr *api.NodeSnapshot) { live = curr.Nodes }))
			if !tc.coldStart {
				server.handleSessionEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: oldSession})
			}
			require.Equal(t, meta.DefaultResourceGroupName, rm.GetResourceGroupByNodeID(10))
			require.True(t, live[10].Alive)
			var hadOld bool
			observedRemoval := false
			t.Cleanup(rm.RegisterResourceGroupListener(func(groups map[string][]int64) {
				containsOld := slices.Contains(groups[meta.DefaultResourceGroupName], int64(10))
				if hadOld && !containsOld {
					require.Nil(t, live[10])
					observedRemoval = true
				}
				hadOld = containsOld
			}))
			require.NoError(t, tc.depart(server))
			require.Nil(t, live[10])
			require.Nil(t, live[20], "placement must wait for resolver discovery")
			require.True(t, observedRemoval)
			onNodes(&qnmanager.NodeSnapshot{Nodes: map[int64]*qnmanager.NodeInfo{10: {ServerID: 10, ServerLabels: map[string]string{sessionutil.LabelResourceGroup: meta.DefaultResourceGroupName}}}})
			require.Nil(t, live[10], "an older resolver update must not reactivate the old node")
			onNodes(&qnmanager.NodeSnapshot{Nodes: map[int64]*qnmanager.NodeInfo{10: {ServerID: 10}, 20: {ServerID: 20}}})
			require.Nil(t, live[10])
			require.True(t, live[20].Alive)
			onNodes(&qnmanager.NodeSnapshot{Nodes: map[int64]*qnmanager.NodeInfo{20: {ServerID: 20}}})
			require.Nil(t, live[10])
		})
	}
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

	server := &Server{
		ctx:                 ctx,
		nodeMgr:             nodeMgr,
		meta:                &meta.Meta{ResourceManager: rm},
		metricsCacheManager: metricsinfo.NewMetricsCacheManager(),
		qviewsRuntime:       &qviewsRuntime{},
	}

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

	rg := rm.GetResourceGroup(ctx, "rg_filtered")
	assert.NotContains(t, rg.GetAllNodes(), int64(10), "stale node 10 must be evicted from rg_filtered physical nodes")
	assert.Empty(t, rm.GetResourceGroupByNodeID(10))
	assert.ElementsMatch(t, []int64{20}, rg.GetAllNodes())
	assert.Equal(t, "rg_filtered", rm.GetResourceGroupByNodeID(20), "new node 20 should take the slot in rg_filtered")

	// Delayed SessionDelEvent for node 10 must be a clean no-op.
	downCalls := 0
	mockRMDown := mockey.Mock((*meta.ResourceManager).HandleNodeDown).To(func(_ *meta.ResourceManager, _ context.Context, _ int64) {
		downCalls++
	}).Build()
	defer mockRMDown.UnPatch()

	server.handleSessionEvent(&sessionutil.SessionEvent{
		EventType: sessionutil.SessionDelEvent,
		Session:   oldSess,
	})
	assert.Equal(t, 0, downCalls)
	assert.Equal(t, "rg_filtered", rm.GetResourceGroupByNodeID(20))
}

func TestRewatchNodesColdStartWithNodeFilterRepublishesSnapshot(t *testing.T) {
	ctx := t.Context()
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

	// Cold start: Recover runs with an empty nodeMgr, then nodeview registers before rewatchNodes.
	nodeMgr := session.NewNodeManager()
	rm := meta.NewResourceManager(catalog, nodeMgr)
	require.NoError(t, rm.Recover(ctx))

	replay := mockey.Mock((*fakeRuntimeQueryNodeClient).RegisterQueryNodeListener).To(
		func(_ *fakeRuntimeQueryNodeClient, _ context.Context, listener func(*qnmanager.NodeSnapshot)) (func(), error) {
			listener(&qnmanager.NodeSnapshot{
				Version: typeutil.VersionInt64(1),
				Nodes: map[int64]*qnmanager.NodeInfo{
					10: {ServerID: 10, ServerLabels: map[string]string{"role": "search"}},
				},
			})
			return func() {}, nil
		},
	).Build()
	t.Cleanup(func() { replay.UnPatch() })

	publisher, err := nodeview.NewQueryNodePublisher(ctx, &fakeRuntimeQueryNodeClient{}, rm)
	require.NoError(t, err)
	t.Cleanup(publisher.Close)

	cache := balancercache.New(nil)
	t.Cleanup(publisher.RegisterNodeListener(cache.PublishNodeSnapshot))

	// Before rewatchNodes populates nodeMgr, NodeFilter excludes node 10 from the RG snapshot.
	require.Empty(t, publisher.Snapshot().Nodes[10].ResourceGroup)
	require.Nil(t, cache.GetResourceGroup("rg_filtered"))

	server := &Server{
		ctx:                 ctx,
		nodeMgr:             nodeMgr,
		meta:                &meta.Meta{ResourceManager: rm},
		metricsCacheManager: metricsinfo.NewMetricsCacheManager(),
		qviewsRuntime:       &qviewsRuntime{nodePublisher: publisher},
	}

	sess := createTestSession(10, "10.0.0.1:21123", false)
	sess.ServerLabels = map[string]string{"role": "search"}
	require.NoError(t, server.rewatchNodes(map[string]*sessionutil.Session{
		"querynode-10": sess,
	}))

	// Even with no RG mutation, CheckNodesInResourceGroup republishes filtered membership.
	require.Equal(t, "rg_filtered", publisher.Snapshot().Nodes[10].ResourceGroup)
	require.Equal(t, "rg_filtered", cache.GetNode(10).Info().ResourceGroup)
	require.NotNil(t, cache.GetResourceGroup("rg_filtered"))
	require.Equal(t, []int64{10}, slices.Collect(cache.GetResourceGroup("rg_filtered").RangeNodes))
}

func TestNodeDownInvalidatesBeforeNodeManagerRemoval(t *testing.T) {
	oldSession := createTestSession(10, "10.0.0.1:21123", false)
	oldSession.ServerLabels = map[string]string{"role": "search"}
	newSession := createTestSession(20, "10.0.0.1:21123", false)
	newSession.ServerLabels = map[string]string{"role": "search"}

	for _, tc := range []struct {
		name   string
		depart func(*Server) error
	}{
		{
			name: "session delete",
			depart: func(s *Server) error {
				s.handleSessionEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionDelEvent, Session: oldSession})
				return nil
			},
		},
		{
			name: "same-address eviction on session add",
			depart: func(s *Server) error {
				s.handleSessionEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: newSession})
				return nil
			},
		},
		{
			name: "rewatch offline removal",
			depart: func(s *Server) error {
				return s.rewatchNodes(map[string]*sessionutil.Session{})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			catalog := metastoreMocks.NewQueryCoordCatalog(t)
			catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil).Maybe()
			catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			server := createSimpleTestServer()
			server.metricsCacheManager = metricsinfo.NewMetricsCacheManager()
			rm := meta.NewResourceManager(catalog, server.nodeMgr)
			server.meta = &meta.Meta{ResourceManager: rm}

			replay := mockey.Mock((*fakeRuntimeQueryNodeClient).RegisterQueryNodeListener).To(
				func(_ *fakeRuntimeQueryNodeClient, _ context.Context, listener func(*qnmanager.NodeSnapshot)) (func(), error) {
					listener(&qnmanager.NodeSnapshot{
						Version: typeutil.VersionInt64(1),
						Nodes:   map[int64]*qnmanager.NodeInfo{10: {ServerID: 10}},
					})
					return func() {}, nil
				},
			).Build()
			t.Cleanup(func() { replay.UnPatch() })

			publisher, err := nodeview.NewQueryNodePublisher(ctx, &fakeRuntimeQueryNodeClient{}, rm)
			require.NoError(t, err)
			t.Cleanup(publisher.Close)
			server.qviewsRuntime = &qviewsRuntime{nodePublisher: publisher}

			server.handleSessionEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: oldSession})
			require.NotNil(t, publisher.Snapshot().Nodes[10])

			var originRemove func(*session.NodeManager, int64)
			removedChecked := false
			patchRemove := mockey.Mock((*session.NodeManager).Remove).Origin(&originRemove).To(func(m *session.NodeManager, nodeID int64) {
				if nodeID == 10 {
					require.Nil(t, publisher.Snapshot().Nodes[10], "session must be invalidated before nodeMgr.Remove")
					removedChecked = true
				}
				originRemove(m, nodeID)
			}).Build()
			t.Cleanup(func() { patchRemove.UnPatch() })

			require.NoError(t, tc.depart(server))
			require.True(t, removedChecked)
		})
	}
}
