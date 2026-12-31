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
	"sort"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/rgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/json"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_balancer"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/querycoordv2/assign"
	"github.com/milvus-io/milvus/internal/querycoordv2/balance"
	"github.com/milvus-io/milvus/internal/querycoordv2/checkers"
	"github.com/milvus-io/milvus/internal/querycoordv2/dist"
	"github.com/milvus-io/milvus/internal/querycoordv2/job"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/observers"
	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/querycoordv2/task"
	"github.com/milvus-io/milvus/internal/querycoordv2/utils"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	sbalance "github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/proxypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type ServiceSuite struct {
	suite.Suite

	// Data
	collections   []int64
	partitions    map[int64][]int64
	channels      map[int64][]string
	segments      map[int64]map[int64][]int64 // CollectionID, PartitionID -> Segments
	loadTypes     map[int64]querypb.LoadType
	replicaNumber map[int64]int32
	nodes         []int64

	// Dependencies
	kv                 kv.MetaKv
	store              metastore.QueryCoordCatalog
	dist               *meta.DistributionManager
	meta               *meta.Meta
	targetMgr          *meta.TargetManager
	broker             *meta.MockBroker
	targetObserver     *observers.TargetObserver
	collectionObserver *observers.CollectionObserver
	cluster            *session.MockCluster
	nodeMgr            *session.NodeManager
	jobScheduler       *job.Scheduler
	taskScheduler      *task.MockScheduler
	balancer           balance.Balance

	distMgr        *meta.DistributionManager
	distController *dist.MockController

	proxyManager *proxyutil.MockProxyClientManager

	// Test object
	server *Server
}

func initStreamingSystem() {
	t := common.NewEmptyMockT()
	wal := mock_streaming.NewMockWALAccesser(t)
	wal.EXPECT().ControlChannel().Return(funcutil.GetControlChannel("by-dev-rootcoord-dml_0"))
	streaming.SetWALForTest(wal)

	snmanager.ResetStreamingNodeManager()
	b := mock_balancer.NewMockBalancer(t)
	b.EXPECT().WaitUntilWALbasedDDLReady(mock.Anything).Return(nil).Maybe()
	b.EXPECT().WatchChannelAssignments(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, cb balancer.WatchChannelAssignmentsCallback) error {
		<-ctx.Done()
		return ctx.Err()
	}).Maybe()
	b.EXPECT().Close().Return().Maybe()
	sbalance.Register(b)

	bapi := mock_broadcaster.NewMockBroadcastAPI(t)
	bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		results := make(map[string]*message.AppendResult)
		for _, vchannel := range msg.BroadcastHeader().VChannels {
			results[vchannel] = &message.AppendResult{
				MessageID:              walimplstest.NewTestMessageID(1),
				TimeTick:               tsoutil.ComposeTSByTime(time.Now()),
				LastConfirmedMessageID: walimplstest.NewTestMessageID(1),
			}
		}
		retry.Do(context.Background(), func() error {
			return registry.CallMessageAckCallback(context.Background(), msg, results)
		}, retry.AttemptAlways())
		return &types.BroadcastAppendResult{}, nil
	})
	bapi.EXPECT().Close().Return()

	mb := mock_broadcaster.NewMockBroadcaster(t)
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().WithUnreplicableResourceKeys(mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().Close().Return().Maybe()
	broadcast.ResetBroadcaster()
	broadcast.Register(mb)
}

func (suite *ServiceSuite) SetupSuite() {
	paramtable.Init()

	initStreamingSystem()

	suite.collections = []int64{1000, 1001}
	suite.partitions = map[int64][]int64{
		1000: {100, 101, 102},
		1001: {103, 104, 105},
	}
	suite.channels = map[int64][]string{
		1000: {"1000-dmc0", "1000-dmc1"},
		1001: {"1001-dmc0", "1001-dmc1"},
	}
	suite.segments = map[int64]map[int64][]int64{
		1000: {
			100: {1, 2},
			101: {3, 4},
			102: {5, 6},
		},
		1001: {
			103: {7, 8},
			104: {9, 10},
			105: {11, 12},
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
	suite.nodes = []int64{
		1, 2, 3, 4, 5,
		101, 102, 103, 104, 105,
	}

	suite.proxyManager = proxyutil.NewMockProxyClientManager(suite.T())
	suite.proxyManager.EXPECT().InvalidateCollectionMetaCache(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	suite.proxyManager.EXPECT().InvalidateShardLeaderCache(mock.Anything, mock.Anything).Return(nil).Maybe()
}

func (suite *ServiceSuite) SetupTest() {
	config := params.GenerateEtcdConfig()
	cli, err := etcd.GetEtcdClient(
		config.UseEmbedEtcd.GetAsBool(),
		config.EtcdUseSSL.GetAsBool(),
		config.Endpoints.GetAsStrings(),
		config.EtcdTLSCert.GetValue(),
		config.EtcdTLSKey.GetValue(),
		config.EtcdTLSCACert.GetValue(),
		config.EtcdTLSMinVersion.GetValue())
	suite.Require().NoError(err)
	suite.kv = etcdkv.NewEtcdKV(cli, config.MetaRootPath.GetValue())

	suite.store = querycoord.NewCatalog(suite.kv)
	suite.nodeMgr = session.NewNodeManager()
	suite.dist = meta.NewDistributionManager(suite.nodeMgr)
	suite.meta = meta.NewMeta(params.RandomIncrementIDAllocator(), suite.store, suite.nodeMgr)
	suite.broker = meta.NewMockBroker(suite.T())
	suite.targetMgr = meta.NewTargetManager(suite.broker, suite.meta)
	suite.cluster = session.NewMockCluster(suite.T())
	suite.cluster.EXPECT().SyncDistribution(mock.Anything, mock.Anything, mock.Anything).Return(merr.Success(), nil).Maybe()
	suite.targetObserver = observers.NewTargetObserver(
		suite.meta,
		suite.targetMgr,
		suite.dist,
		suite.broker,
		suite.cluster,
		suite.nodeMgr,
	)
	suite.targetObserver.Start()
	for _, node := range suite.nodes {
		suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   node,
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.meta.HandleNodeUp(context.TODO(), node)
	}
	suite.jobScheduler = job.NewScheduler()
	suite.taskScheduler = task.NewMockScheduler(suite.T())
	suite.taskScheduler.EXPECT().GetSegmentTaskDeltaSnapshot(mock.Anything, mock.Anything).Return(task.NewSegmentTaskDeltaSnapshot(nil, nil)).Maybe()
	suite.taskScheduler.EXPECT().GetChannelTaskDelta(mock.Anything, mock.Anything).Return(0).Maybe()
	suite.jobScheduler.Start()
	assign.ResetGlobalAssignPolicyFactoryForTest()
	assign.InitGlobalAssignPolicyFactory(suite.taskScheduler, suite.nodeMgr, suite.dist, suite.meta, suite.targetMgr)
	suite.balancer = balance.NewRowCountBasedBalancer(
		suite.taskScheduler,
		suite.nodeMgr,
		suite.dist,
		suite.targetMgr,
	)
	meta.GlobalFailedLoadCache = meta.NewFailedLoadCache()
	suite.distMgr = meta.NewDistributionManager(suite.nodeMgr)
	suite.distController = dist.NewMockController(suite.T())

	suite.collectionObserver = observers.NewCollectionObserver(
		suite.dist,
		suite.meta,
		suite.targetMgr,
		suite.targetObserver,
		&checkers.CheckerController{},
		suite.proxyManager,
	)
	suite.collectionObserver.Start()

	suite.server = &Server{
		kv:                  suite.kv,
		store:               suite.store,
		session:             sessionutil.NewSessionWithEtcd(context.Background(), Params.EtcdCfg.MetaRootPath.GetValue(), cli),
		metricsCacheManager: metricsinfo.NewMetricsCacheManager(),
		dist:                suite.dist,
		meta:                suite.meta,
		targetMgr:           suite.targetMgr,
		broker:              suite.broker,
		targetObserver:      suite.targetObserver,
		collectionObserver:  suite.collectionObserver,
		nodeMgr:             suite.nodeMgr,
		cluster:             suite.cluster,
		jobScheduler:        suite.jobScheduler,
		taskScheduler:       suite.taskScheduler,
		distController:      suite.distController,
		ctx:                 context.Background(),
		metricsRequest:      metricsinfo.NewMetricsRequest(),
		proxyClientManager:  suite.proxyManager,
	}

	// Initialize checkerController to prevent nil pointer dereference in handleNodeUp
	suite.server.checkerController = checkers.NewCheckerController(
		suite.meta,
		suite.dist,
		suite.targetMgr,
		suite.nodeMgr,
		suite.taskScheduler,
		suite.broker,
	)

	suite.server.registerMetricsRequest()
	suite.server.UpdateStateCode(commonpb.StateCode_Healthy)

	suite.broker.EXPECT().GetCollectionLoadInfo(mock.Anything, mock.Anything).Return([]string{meta.DefaultResourceGroupName}, 1, nil).Maybe()
	suite.broker.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, collectionID int64) (*milvuspb.DescribeCollectionResponse, error) {
		for _, collection := range suite.collections {
			if collection == collectionID {
				return &milvuspb.DescribeCollectionResponse{
					DbName:              util.DefaultDBName,
					DbId:                1,
					CollectionID:        collectionID,
					CollectionName:      fmt.Sprintf("collection_%d", collectionID),
					VirtualChannelNames: suite.channels[collectionID],
					Schema: &schemapb.CollectionSchema{
						Fields: []*schemapb.FieldSchema{
							{FieldID: 100},
							{FieldID: 101},
							{FieldID: 102},
						},
					},
				}, nil
			}
		}
		return &milvuspb.DescribeCollectionResponse{
			Status: merr.Status(merr.ErrCollectionNotFound),
		}, nil
	}).Maybe()
	suite.broker.EXPECT().GetPartitions(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, collectionID int64) ([]int64, error) {
		partitionIDs, ok := suite.partitions[collectionID]
		if !ok {
			return nil, merr.WrapErrCollectionNotFound(collectionID)
		}
		return partitionIDs, nil
	}).Maybe()
	registry.ResetRegistration()
	RegisterDDLCallbacks(suite.server)
}

func (suite *ServiceSuite) TestShowCollections() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server
	collectionNum := len(suite.collections)

	// Test get all collections
	req := &querypb.ShowCollectionsRequest{}
	resp, err := server.ShowLoadCollections(ctx, req)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	suite.Len(resp.CollectionIDs, collectionNum)
	for _, collection := range suite.collections {
		suite.Contains(resp.CollectionIDs, collection)
	}

	// Test get 1 collection
	collection := suite.collections[0]
	req.CollectionIDs = []int64{collection}
	resp, err = server.ShowLoadCollections(ctx, req)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	suite.Len(resp.CollectionIDs, 1)
	suite.Equal(collection, resp.CollectionIDs[0])

	// Test insufficient memory
	colBak := suite.meta.GetCollection(ctx, collection)
	err = suite.meta.CollectionManager.RemoveCollection(ctx, collection)
	suite.NoError(err)
	meta.GlobalFailedLoadCache.Put(collection, merr.WrapErrServiceMemoryLimitExceeded(100, 10))
	resp, err = server.ShowLoadCollections(ctx, req)
	suite.NoError(err)
	suite.Equal(merr.Code(merr.ErrCollectionNotLoaded), resp.GetStatus().GetCode())
	suite.Equal(commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())
	suite.ErrorIs(merr.Error(resp.GetStatus()), merr.ErrCollectionNotLoaded)
	suite.Contains(resp.GetStatus().GetReason(), merr.ErrServiceMemoryLimitExceeded.Error())
	meta.GlobalFailedLoadCache.Remove(collection)
	err = suite.meta.PutCollection(ctx, colBak)
	suite.NoError(err)

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	resp, err = server.ShowLoadCollections(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetStatus().GetCode(), merr.Code(merr.ErrServiceNotReady))
}

// A caller that asks about a collection or partition without load meta gets
// 101/201 in every case. The error is an input error only if no load failure
// is recorded: with a recorded failure QueryCoord dropped the load itself.
func (suite *ServiceSuite) TestNotLoadedErrorType() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	check := func(status *commonpb.Status, sentinel error, expected merr.ErrorType) {
		err := merr.Error(status)
		suite.ErrorIs(err, sentinel)
		suite.Equal(merr.Code(sentinel), status.GetCode())
		suite.Equal(expected, merr.GetErrorType(err))
	}

	for _, collection := range suite.collections {
		partition := suite.partitions[collection][0]
		showCollections := func() *commonpb.Status {
			resp, err := server.ShowLoadCollections(ctx, &querypb.ShowCollectionsRequest{CollectionIDs: []int64{collection}})
			suite.NoError(err)
			return resp.GetStatus()
		}
		showPartitions := func() *commonpb.Status {
			resp, err := server.ShowLoadPartitions(ctx, &querypb.ShowPartitionsRequest{CollectionID: collection, PartitionIDs: []int64{partition}})
			suite.NoError(err)
			return resp.GetStatus()
		}
		shardLeaders := func() *commonpb.Status {
			resp, err := server.GetShardLeaders(ctx, &querypb.GetShardLeadersRequest{CollectionID: collection})
			suite.NoError(err)
			return resp.GetStatus()
		}

		// a partition whose load is in progress is not "not loaded"
		suite.updateCollectionStatus(ctx, collection, querypb.LoadStatus_Loading)
		suite.True(merr.Ok(showPartitions()))

		suite.NoError(suite.meta.CollectionManager.RemoveCollection(ctx, collection))

		check(showCollections(), merr.ErrCollectionNotLoaded, merr.InputError)
		check(showPartitions(), merr.ErrPartitionNotLoaded, merr.InputError)
		check(shardLeaders(), merr.ErrCollectionNotLoaded, merr.InputError)
		// scoped to a resource group the answer without a recorded failure is -1
		scoped := func() *querypb.ShowCollectionsResponse {
			resp, err := server.ShowLoadCollections(ctx, &querypb.ShowCollectionsRequest{
				CollectionIDs: []int64{collection},
				ResourceGroup: meta.DefaultResourceGroupName,
			})
			suite.NoError(err)
			return resp
		}
		suite.True(merr.Ok(scoped().GetStatus()))
		suite.Equal([]int64{-1}, scoped().GetInMemoryPercentages())

		meta.GlobalFailedLoadCache.Put(collection, merr.WrapErrServiceMemoryLimitExceeded(100, 10))
		for _, status := range []*commonpb.Status{showCollections(), shardLeaders()} {
			check(status, merr.ErrCollectionNotLoaded, merr.SystemError)
			suite.Contains(status.GetReason(), merr.ErrServiceMemoryLimitExceeded.Error())
		}
		check(showPartitions(), merr.ErrPartitionNotLoaded, merr.SystemError)
		check(scoped().GetStatus(), merr.ErrCollectionNotLoaded, merr.SystemError)
		meta.GlobalFailedLoadCache.Remove(collection)
	}

	// not ready: the state is unknown, so nothing is blamed on the request
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	resp, err := server.GetShardLeaders(ctx, &querypb.GetShardLeadersRequest{CollectionID: suite.collections[0]})
	suite.NoError(err)
	check(resp.GetStatus(), merr.ErrServiceNotReady, merr.SystemError)
}

func (suite *ServiceSuite) TestShowPartitions() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	for _, collection := range suite.collections {
		partitions := suite.partitions[collection]
		partitionNum := len(partitions)

		// Test get all partitions
		req := &querypb.ShowPartitionsRequest{
			CollectionID: collection,
		}
		resp, err := server.ShowLoadPartitions(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		suite.Len(resp.PartitionIDs, partitionNum)
		for _, partition := range partitions {
			suite.Contains(resp.PartitionIDs, partition)
		}

		// Test get 1 partition
		req = &querypb.ShowPartitionsRequest{
			CollectionID: collection,
			PartitionIDs: partitions[0:1],
		}
		resp, err = server.ShowLoadPartitions(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		suite.Len(resp.PartitionIDs, 1)
		for _, partition := range partitions[0:1] {
			suite.Contains(resp.PartitionIDs, partition)
		}

		// Test insufficient memory
		if suite.loadTypes[collection] == querypb.LoadType_LoadCollection {
			colBak := suite.meta.GetCollection(ctx, collection)
			err = suite.meta.CollectionManager.RemoveCollection(ctx, collection)
			suite.NoError(err)
			meta.GlobalFailedLoadCache.Put(collection, merr.WrapErrServiceMemoryLimitExceeded(100, 10))
			resp, err = server.ShowLoadPartitions(ctx, req)
			suite.NoError(err)
			err := merr.CheckRPCCall(resp, err)
			assert.True(suite.T(), errors.Is(err, merr.ErrPartitionNotLoaded))
			meta.GlobalFailedLoadCache.Remove(collection)
			err = suite.meta.PutCollection(ctx, colBak)
			suite.NoError(err)
		} else {
			partitionID := partitions[0]
			parBak := suite.meta.GetPartition(ctx, partitionID)
			err = suite.meta.RemovePartition(ctx, collection, partitionID)
			suite.NoError(err)
			meta.GlobalFailedLoadCache.Put(collection, merr.WrapErrServiceMemoryLimitExceeded(100, 10))
			resp, err = server.ShowLoadPartitions(ctx, req)
			suite.NoError(err)
			err := merr.CheckRPCCall(resp, err)
			assert.True(suite.T(), errors.Is(err, merr.ErrPartitionNotLoaded))
			meta.GlobalFailedLoadCache.Remove(collection)
			err = suite.meta.PutPartition(ctx, parBak)
			suite.NoError(err)
		}
	}

	// Test when server is not healthy
	req := &querypb.ShowPartitionsRequest{
		CollectionID: suite.collections[0],
	}
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	resp, err := server.ShowLoadPartitions(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetStatus().GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestLoadCollection() {
	ctx := context.Background()
	server := suite.server

	// Test load all collections
	for _, collection := range suite.collections {
		suite.expectGetRecoverInfo(collection)

		req := &querypb.LoadCollectionRequest{
			CollectionID: collection,
		}
		resp, err := server.LoadCollection(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
		suite.assertLoaded(ctx, collection)
	}

	// Test load again
	for _, collection := range suite.collections {
		req := &querypb.LoadCollectionRequest{
			CollectionID: collection,
		}
		resp, err := server.LoadCollection(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
	}

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	req := &querypb.LoadCollectionRequest{
		CollectionID: suite.collections[0],
	}
	resp, err := server.LoadCollection(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestLoadCollectionWithUserSpecifiedReplicaMode() {
	mockey.PatchConvey("TestLoadCollectionWithUserSpecifiedReplicaMode", suite.T(), func() {
		ctx := context.Background()
		server := suite.server
		collectionID := suite.collections[0]

		// Mock broker methods using mockey
		suite.expectGetRecoverInfo(collectionID)

		// Test when user specifies replica number - should set IsUserSpecifiedReplicaMode to true
		req := &querypb.LoadCollectionRequest{
			CollectionID:  collectionID,
			ReplicaNumber: 2, // User specified replica number
		}
		resp, err := server.LoadCollection(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)

		// Verify that IsUserSpecifiedReplicaMode is set to true
		collection := suite.meta.GetCollection(ctx, collectionID)
		suite.NotNil(collection)
		suite.True(collection.UserSpecifiedReplicaMode)
	})
}

func (suite *ServiceSuite) TestLoadCollectionWithoutUserSpecifiedReplicaMode() {
	mockey.PatchConvey("TestLoadCollectionWithoutUserSpecifiedReplicaMode", suite.T(), func() {
		ctx := context.Background()
		server := suite.server
		collectionID := suite.collections[0]

		// Mock broker methods using mockey
		suite.expectGetRecoverInfo(collectionID)

		// Test when user doesn't specify replica number - should not set IsUserSpecifiedReplicaMode
		req := &querypb.LoadCollectionRequest{
			CollectionID:  collectionID,
			ReplicaNumber: 0, // No user specified replica number
		}
		resp, err := server.LoadCollection(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)

		// Verify that IsUserSpecifiedReplicaMode is not set to true
		collection := suite.meta.GetCollection(ctx, collectionID)
		suite.NotNil(collection)
		suite.False(collection.UserSpecifiedReplicaMode)
	})
}

func (suite *ServiceSuite) TestResourceGroup() {
	ctx := context.Background()
	server := suite.server

	createRG := &milvuspb.CreateResourceGroupRequest{
		ResourceGroup: "rg1",
	}

	resp, err := server.CreateResourceGroup(ctx, createRG)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)

	// duplicate create a same resource group with same config is ok.
	resp, err = server.CreateResourceGroup(ctx, createRG)
	suite.NoError(err)
	suite.True(merr.Ok(resp))

	resp, err = server.CreateResourceGroup(ctx, &milvuspb.CreateResourceGroupRequest{
		ResourceGroup: "rg1",
		Config: &rgpb.ResourceGroupConfig{
			Requests: &rgpb.ResourceGroupLimit{NodeNum: 10000},
			Limits:   &rgpb.ResourceGroupLimit{NodeNum: 10000},
		},
	})
	suite.NoError(err)
	suite.False(merr.Ok(resp))

	listRG := &milvuspb.ListResourceGroupsRequest{}
	resp1, err := server.ListResourceGroups(ctx, listRG)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, resp1.GetStatus().GetErrorCode())
	suite.Len(resp1.ResourceGroups, 2)

	server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1011,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1012,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1013,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1014,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	server.meta.AddResourceGroup(ctx, "rg11", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 2},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 2},
	})
	server.meta.HandleNodeUp(ctx, 1011)
	server.meta.HandleNodeUp(ctx, 1012)
	server.meta.AddResourceGroup(ctx, "rg12", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 2},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 2},
	})
	server.meta.HandleNodeUp(ctx, 1013)
	server.meta.HandleNodeUp(ctx, 1014)
	server.meta.PutCollection(ctx, utils.CreateTestCollection(1, 1))
	server.meta.PutCollection(ctx, utils.CreateTestCollection(2, 1))
	server.meta.Put(ctx, meta.NewReplica(&querypb.Replica{
		ID:            1,
		CollectionID:  1,
		Nodes:         []int64{1011},
		RoNodes:       []int64{1013},
		ResourceGroup: "rg11",
	},
		typeutil.NewUniqueSet(1011, 1013)),
	)
	server.meta.Put(ctx, meta.NewReplica(&querypb.Replica{
		ID:            2,
		CollectionID:  2,
		Nodes:         []int64{1014},
		RoNodes:       []int64{1012},
		ResourceGroup: "rg12",
	},
		typeutil.NewUniqueSet(1012, 1014)),
	)

	describeRG := &querypb.DescribeResourceGroupRequest{
		ResourceGroup: "rg11",
	}
	resp2, err := server.DescribeResourceGroup(ctx, describeRG)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, resp2.GetStatus().GetErrorCode())
	suite.Equal("rg11", resp2.GetResourceGroup().GetName())
	suite.Equal(int32(2), resp2.GetResourceGroup().GetCapacity())
	suite.Equal(int32(2), resp2.GetResourceGroup().GetNumAvailableNode())
	suite.Equal(map[int64]int32{1: 1}, resp2.GetResourceGroup().GetNumLoadedReplica())
	suite.Equal(map[int64]int32{2: 1}, resp2.GetResourceGroup().GetNumIncomingNode())
	suite.Equal(map[int64]int32{1: 1}, resp2.GetResourceGroup().GetNumOutgoingNode())

	dropRG := &milvuspb.DropResourceGroupRequest{
		ResourceGroup: "rg1",
	}

	resp3, err := server.DropResourceGroup(ctx, dropRG)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, resp3.ErrorCode)

	resp4, err := server.ListResourceGroups(ctx, listRG)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, resp4.GetStatus().GetErrorCode())
	suite.Len(resp4.GetResourceGroups(), 3)
}

func (suite *ServiceSuite) TestResourceGroupFailed() {
	ctx := context.Background()
	server := suite.server

	// illegal argument
	describeRG := &querypb.DescribeResourceGroupRequest{
		ResourceGroup: "rfffff",
	}
	resp, err := server.DescribeResourceGroup(ctx, describeRG)
	suite.NoError(err)
	suite.ErrorIs(merr.Error(resp.GetStatus()), merr.ErrResourceGroupNotFound)

	// server unhealthy
	server.UpdateStateCode(commonpb.StateCode_Abnormal)

	createRG := &milvuspb.CreateResourceGroupRequest{
		ResourceGroup: "rg1",
	}

	resp1, err := server.CreateResourceGroup(ctx, createRG)
	suite.NoError(err)
	suite.ErrorIs(merr.Error(resp1), merr.ErrServiceNotReady)

	listRG := &milvuspb.ListResourceGroupsRequest{}
	resp2, err := server.ListResourceGroups(ctx, listRG)
	suite.NoError(err)
	suite.ErrorIs(merr.Error(resp2.GetStatus()), merr.ErrServiceNotReady)

	describeRG = &querypb.DescribeResourceGroupRequest{
		ResourceGroup: "rg1",
	}
	resp3, err := server.DescribeResourceGroup(ctx, describeRG)
	suite.NoError(err)
	suite.ErrorIs(merr.Error(resp3.GetStatus()), merr.ErrServiceNotReady)

	dropRG := &milvuspb.DropResourceGroupRequest{
		ResourceGroup: "rg1",
	}
	resp4, err := server.DropResourceGroup(ctx, dropRG)
	suite.NoError(err)
	suite.ErrorIs(merr.Error(resp4), merr.ErrServiceNotReady)

	resp5, err := server.ListResourceGroups(ctx, listRG)
	suite.NoError(err)
	suite.ErrorIs(merr.Error(resp5.GetStatus()), merr.ErrServiceNotReady)
}

func (suite *ServiceSuite) TestTransferNode() {
	ctx := context.Background()
	server := suite.server

	server.resourceObserver = observers.NewResourceObserver(server.meta)
	server.resourceObserver.Start()
	server.replicaObserver = observers.NewReplicaObserver(server.meta, server.dist, server.targetMgr)
	server.replicaObserver.Start()
	defer server.resourceObserver.Stop()
	defer server.replicaObserver.Stop()

	_, err := server.meta.AddResourceGroup(ctx, "rg1", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 0},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 0},
	})
	suite.NoError(err)
	_, err = server.meta.AddResourceGroup(ctx, "rg2", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 0},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 0},
	})
	suite.NoError(err)
	suite.meta.PutCollection(ctx, utils.CreateTestCollection(1, 2))
	suite.meta.Put(ctx, meta.NewReplica(
		&querypb.Replica{
			ID:            1,
			CollectionID:  1,
			Nodes:         []int64{},
			ResourceGroup: "rg1",
		},
		typeutil.NewUniqueSet(),
	))
	// test transfer node
	resp, err := server.TransferNode(ctx, &milvuspb.TransferNodeRequest{
		SourceResourceGroup: meta.DefaultResourceGroupName,
		TargetResourceGroup: "rg1",
		NumNode:             1,
	})
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)

	suite.Eventually(func() bool {
		nodes, err := server.meta.GetNodes(ctx, "rg1")
		if err != nil || len(nodes) != 1 {
			return false
		}
		nodesInReplica := server.meta.ReplicaManager.Get(ctx, 1).GetNodes()
		return len(nodesInReplica) == 1
	}, 5*time.Second, 100*time.Millisecond)

	suite.meta.Put(ctx, meta.NewReplica(
		&querypb.Replica{
			ID:            2,
			CollectionID:  1,
			Nodes:         []int64{},
			ResourceGroup: "rg2",
		},
		typeutil.NewUniqueSet(),
	))

	// test transfer node meet non-exist source rg
	resp, err = server.TransferNode(ctx, &milvuspb.TransferNodeRequest{
		SourceResourceGroup: "rgggg",
		TargetResourceGroup: meta.DefaultResourceGroupName,
	})
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_IllegalArgument, resp.ErrorCode)

	// test transfer node meet non-exist target rg
	resp, err = server.TransferNode(ctx, &milvuspb.TransferNodeRequest{
		SourceResourceGroup: meta.DefaultResourceGroupName,
		TargetResourceGroup: "rgggg",
	})
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_IllegalArgument, resp.ErrorCode)

	_, err = server.meta.AddResourceGroup(ctx, "rg3", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 4},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 4},
	})
	suite.NoError(err)
	_, err = server.meta.AddResourceGroup(ctx, "rg4", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 0},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 0},
	})
	suite.NoError(err)
	suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   11,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   12,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   13,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   14,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.meta.HandleNodeUp(ctx, 11)
	suite.meta.HandleNodeUp(ctx, 12)
	suite.meta.HandleNodeUp(ctx, 13)
	suite.meta.HandleNodeUp(ctx, 14)

	resp, err = server.TransferNode(ctx, &milvuspb.TransferNodeRequest{
		SourceResourceGroup: "rg3",
		TargetResourceGroup: "rg4",
		NumNode:             3,
	})
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)

	suite.Eventually(func() bool {
		nodes, err := server.meta.GetNodes(ctx, "rg3")
		if err != nil || len(nodes) != 1 {
			return false
		}
		nodes, err = server.meta.GetNodes(ctx, "rg4")
		return err == nil && len(nodes) == 3
	}, 5*time.Second, 100*time.Millisecond)

	resp, err = server.TransferNode(ctx, &milvuspb.TransferNodeRequest{
		SourceResourceGroup: "rg3",
		TargetResourceGroup: "rg4",
		NumNode:             3,
	})
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_UnexpectedError, resp.ErrorCode)

	resp, err = server.TransferNode(ctx, &milvuspb.TransferNodeRequest{
		SourceResourceGroup: meta.DefaultResourceGroupName,
		TargetResourceGroup: "rg1",
		NumNode:             -1,
	})
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_IllegalArgument, resp.ErrorCode)

	// server unhealthy
	server.UpdateStateCode(commonpb.StateCode_Abnormal)
	resp, err = server.TransferNode(ctx, &milvuspb.TransferNodeRequest{
		SourceResourceGroup: meta.DefaultResourceGroupName,
		TargetResourceGroup: "rg1",
		NumNode:             3,
	})
	suite.NoError(err)
	suite.ErrorIs(merr.Error(resp), merr.ErrServiceNotReady)
}

func (suite *ServiceSuite) TestTransferReplica() {
	ctx := context.Background()
	suite.loadAll()
	server := suite.server

	_, err := server.meta.AddResourceGroup(ctx, "rg1", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 1},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 1},
	})
	suite.NoError(err)
	_, err = server.meta.AddResourceGroup(ctx, "rg2", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 1},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 1},
	})
	suite.NoError(err)
	_, err = server.meta.AddResourceGroup(ctx, "rg3", &rgpb.ResourceGroupConfig{
		Requests: &rgpb.ResourceGroupLimit{NodeNum: 3},
		Limits:   &rgpb.ResourceGroupLimit{NodeNum: 3},
	})
	suite.NoError(err)

	resp, err := suite.server.TransferReplica(ctx, &querypb.TransferReplicaRequest{
		SourceResourceGroup: "rg2",
		TargetResourceGroup: "rg1",
		CollectionID:        1,
		NumReplica:          2,
	})
	suite.NoError(err)
	suite.ErrorIs(merr.Error(resp), merr.ErrCollectionNotLoaded)

	resp, err = suite.server.TransferReplica(ctx, &querypb.TransferReplicaRequest{
		SourceResourceGroup: "rgg",
		TargetResourceGroup: meta.DefaultResourceGroupName,
		CollectionID:        1,
		NumReplica:          2,
	})
	suite.NoError(err)
	suite.ErrorIs(merr.Error(resp), merr.ErrResourceGroupNotFound)

	resp, err = suite.server.TransferReplica(ctx, &querypb.TransferReplicaRequest{
		SourceResourceGroup: meta.DefaultResourceGroupName,
		TargetResourceGroup: "rgg",
		CollectionID:        1,
		NumReplica:          2,
	})
	suite.NoError(err)
	suite.ErrorIs(merr.Error(resp), merr.ErrResourceGroupNotFound)

	resp, err = suite.server.TransferReplica(ctx, &querypb.TransferReplicaRequest{
		SourceResourceGroup: meta.DefaultResourceGroupName,
		TargetResourceGroup: "rg1",
		CollectionID:        1,
		NumReplica:          0,
	})
	suite.NoError(err)
	suite.ErrorIs(merr.Error(resp), merr.ErrParameterInvalid)

	suite.server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1001,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1002,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1003,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1004,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.server.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1005,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.server.meta.HandleNodeUp(ctx, 1001)
	suite.server.meta.HandleNodeUp(ctx, 1002)
	suite.server.meta.HandleNodeUp(ctx, 1003)
	suite.server.meta.HandleNodeUp(ctx, 1004)
	suite.server.meta.HandleNodeUp(ctx, 1005)

	resp, err = suite.server.TransferReplica(ctx, &querypb.TransferReplicaRequest{
		SourceResourceGroup: meta.DefaultResourceGroupName,
		TargetResourceGroup: "rg2",
		CollectionID:        1001,
		NumReplica:          1,
	})
	suite.NoError(merr.CheckRPCCall(resp, err))

	resp, err = suite.server.TransferReplica(ctx, &querypb.TransferReplicaRequest{
		SourceResourceGroup: meta.DefaultResourceGroupName,
		TargetResourceGroup: "rg1",
		CollectionID:        1001,
		NumReplica:          1,
	})
	suite.NoError(merr.CheckRPCCall(resp, err))

	replicaNum := len(suite.server.meta.GetByCollection(ctx, 1001))
	suite.Equal(3, replicaNum)
	resp, err = suite.server.TransferReplica(ctx, &querypb.TransferReplicaRequest{
		SourceResourceGroup: meta.DefaultResourceGroupName,
		TargetResourceGroup: "rg3",
		CollectionID:        1001,
		NumReplica:          1,
	})
	suite.NoError(merr.CheckRPCCall(resp, err))
	resp, err = suite.server.TransferReplica(ctx, &querypb.TransferReplicaRequest{
		SourceResourceGroup: "rg1",
		TargetResourceGroup: "rg3",
		CollectionID:        1001,
		NumReplica:          1,
	})
	suite.NoError(merr.CheckRPCCall(resp, err))

	// server unhealthy
	server.UpdateStateCode(commonpb.StateCode_Abnormal)
	resp, err = suite.server.TransferReplica(ctx, &querypb.TransferReplicaRequest{
		SourceResourceGroup: meta.DefaultResourceGroupName,
		TargetResourceGroup: "rg3",
		CollectionID:        1001,
		NumReplica:          2,
	})
	suite.NoError(err)
	suite.ErrorIs(merr.Error(resp), merr.ErrServiceNotReady)
}

func (suite *ServiceSuite) TestLoadPartition() {
	ctx := context.Background()
	server := suite.server

	// Test load all partitions
	for _, collection := range suite.collections {
		suite.expectGetRecoverInfo(collection)

		req := &querypb.LoadPartitionsRequest{
			CollectionID: collection,
			PartitionIDs: suite.partitions[collection],
		}
		resp, err := server.LoadPartitions(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
		suite.assertLoaded(ctx, collection)
	}

	// Test load again
	for _, collection := range suite.collections {
		req := &querypb.LoadPartitionsRequest{
			CollectionID: collection,
			PartitionIDs: suite.partitions[collection],
		}
		resp, err := server.LoadPartitions(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
	}

	req := &querypb.LoadPartitionsRequest{
		CollectionID:   suite.collections[0],
		PartitionIDs:   suite.partitions[suite.collections[0]],
		ResourceGroups: []string{meta.DefaultResourceGroupName, "rg"},
	}
	resp, err := server.LoadPartitions(ctx, req)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_IllegalArgument, resp.ErrorCode)

	// Test load with collection loaded
	for _, collection := range suite.collections {
		if suite.loadTypes[collection] != querypb.LoadType_LoadCollection {
			continue
		}
		req := &querypb.LoadPartitionsRequest{
			CollectionID: collection,
			PartitionIDs: suite.partitions[collection],
		}
		resp, err := server.LoadPartitions(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
	}

	// Test load with more partitions
	for _, collection := range suite.collections {
		if suite.loadTypes[collection] != querypb.LoadType_LoadPartition {
			continue
		}
		req := &querypb.LoadPartitionsRequest{
			CollectionID: collection,
			PartitionIDs: append(suite.partitions[collection], 999),
		}
		resp, err := server.LoadPartitions(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
	}

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	req = &querypb.LoadPartitionsRequest{
		CollectionID: suite.collections[0],
		PartitionIDs: suite.partitions[suite.collections[0]],
	}
	resp, err = server.LoadPartitions(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestLoadPartitionFailed() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	// Test load with different replica number
	for _, collection := range suite.collections {
		req := &querypb.LoadPartitionsRequest{
			CollectionID:  collection,
			PartitionIDs:  suite.partitions[collection],
			ReplicaNumber: suite.replicaNumber[collection] + 1,
		}
		resp, err := server.LoadPartitions(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_IllegalArgument, resp.ErrorCode)
	}
}

func (suite *ServiceSuite) TestLoadPartitionsWithUserSpecifiedReplicaMode() {
	mockey.PatchConvey("TestLoadPartitionsWithUserSpecifiedReplicaMode", suite.T(), func() {
		ctx := context.Background()
		server := suite.server
		collectionID := suite.collections[0]
		partitionIDs := suite.partitions[collectionID]

		// Mock broker methods using mockey
		suite.expectGetRecoverInfo(collectionID)

		// Test when user specifies replica number - should set IsUserSpecifiedReplicaMode to true
		req := &querypb.LoadPartitionsRequest{
			CollectionID:  collectionID,
			PartitionIDs:  partitionIDs,
			ReplicaNumber: 3, // User specified replica number
		}
		resp, err := server.LoadPartitions(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)

		// Verify that IsUserSpecifiedReplicaMode is set to true
		collection := suite.meta.GetCollection(ctx, collectionID)
		suite.NotNil(collection)
		suite.True(collection.UserSpecifiedReplicaMode)
	})
}

func (suite *ServiceSuite) TestLoadPartitionsWithoutUserSpecifiedReplicaMode() {
	mockey.PatchConvey("TestLoadPartitionsWithoutUserSpecifiedReplicaMode", suite.T(), func() {
		ctx := context.Background()
		server := suite.server
		collectionID := suite.collections[0]
		partitionIDs := suite.partitions[collectionID]

		// Mock broker methods using mockey
		suite.expectGetRecoverInfo(collectionID)

		// Test when user doesn't specify replica number - should not set IsUserSpecifiedReplicaMode
		req := &querypb.LoadPartitionsRequest{
			CollectionID:  collectionID,
			PartitionIDs:  partitionIDs,
			ReplicaNumber: 0, // No user specified replica number
		}
		resp, err := server.LoadPartitions(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)

		// Verify that IsUserSpecifiedReplicaMode is not set to true
		collection := suite.meta.GetCollection(ctx, collectionID)
		suite.NotNil(collection)
		suite.False(collection.UserSpecifiedReplicaMode)
	})
}

func (suite *ServiceSuite) TestReleaseCollection() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	// Test release all collections
	for _, collection := range suite.collections {
		req := &querypb.ReleaseCollectionRequest{
			CollectionID: collection,
		}
		resp, err := server.ReleaseCollection(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
		suite.assertReleased(ctx, collection)
	}

	// Test release again. QueryCoord may have dropped the load meta itself and
	// recorded why, for example on a load timeout: the user's release of the
	// collection that is no longer loaded removes that record, after which the
	// collection is not loaded because the user said so.
	for _, collection := range suite.collections {
		meta.GlobalFailedLoadCache.RecordRelease(collection, "load collection timeout")
		suite.Equal(merr.SystemError, merr.GetErrorType(collectionNotLoadedError(collection)))
		req := &querypb.ReleaseCollectionRequest{
			CollectionID: collection,
		}
		resp, err := server.ReleaseCollection(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
		suite.NoError(meta.GlobalFailedLoadCache.Get(collection))
		suite.Equal(merr.InputError, merr.GetErrorType(collectionNotLoadedError(collection)))
	}

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	req := &querypb.ReleaseCollectionRequest{
		CollectionID: suite.collections[0],
	}
	resp, err := server.ReleaseCollection(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestReleasePartition() {
	ctx := context.Background()
	suite.loadAll()
	for _, collection := range suite.collections {
		suite.updateChannelDist(ctx, collection)
		suite.updateSegmentDist(collection, suite.nodes[0])
	}

	server := suite.server

	// Test release all partitions
	for _, collection := range suite.collections {
		req := &querypb.ReleasePartitionsRequest{
			CollectionID: collection,
			PartitionIDs: suite.partitions[collection][0:1],
		}
		suite.updateChannelDist(ctx, collection)
		suite.updateSegmentDist(collection, suite.nodes[0], suite.partitions[collection][1:]...)
		resp, err := server.ReleasePartitions(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
		suite.assertPartitionLoaded(ctx, collection, suite.partitions[collection][1:]...)
	}

	// Test release again
	for _, collection := range suite.collections {
		req := &querypb.ReleasePartitionsRequest{
			CollectionID: collection,
			PartitionIDs: suite.partitions[collection][0:1],
		}
		resp, err := server.ReleasePartitions(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
		suite.assertPartitionLoaded(ctx, collection, suite.partitions[collection][1:]...)
	}

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	req := &querypb.ReleasePartitionsRequest{
		CollectionID: suite.collections[0],
		PartitionIDs: suite.partitions[suite.collections[0]][0:1],
	}
	resp, err := server.ReleasePartitions(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestRefreshCollection() {
	ctx := context.Background()
	server := suite.server

	// Test refresh all collections.
	for _, collection := range suite.collections {
		err := server.refreshCollection(ctx, collection)
		// Collection not loaded error.
		suite.ErrorIs(err, merr.ErrCollectionNotLoaded)
	}

	// Test load all collections
	suite.loadAll()

	// Test refresh all collections again when collections are loaded. This time should fail with collection not 100% loaded.
	for _, collection := range suite.collections {
		suite.updateCollectionStatus(ctx, collection, querypb.LoadStatus_Loading)
		err := server.refreshCollection(ctx, collection)
		suite.ErrorIs(err, merr.ErrCollectionNotLoaded)
	}

	// Report both channels even for replicas with only one assigned node.
	report := func(id int64) {
		version := suite.targetMgr.GetCollectionTargetVersion(ctx, id, meta.CurrentTarget)
		for _, replica := range suite.meta.GetByCollection(ctx, id) {
			node := suite.sortInt64(replica.GetNodes())[0]
			suite.updateSegmentDist(id, node)
			var channels []*meta.DmChannel
			for _, name := range suite.channels[id] {
				routes := make(map[int64]int64)
				for segment := range suite.targetMgr.GetSealedSegmentsByChannel(ctx, id, name, meta.CurrentTarget) {
					routes[segment] = node
				}
				ch := utils.CreateTestChannel(id, node, 1, name)
				ch.View = utils.CreateTestLeaderView(node, id, name, routes, nil)
				ch.View.TargetVersion = version
				ch.View.Status = &querypb.LeaderViewStatus{Serviceable: true}
				channels = append(channels, ch)
			}
			suite.dist.ChannelDistManager.Update(node, channels...)
		}
	}
	for _, id := range suite.collections {
		report(id)
		suite.updateCollectionStatus(ctx, id, querypb.LoadStatus_Loaded)
		suite.Require().NoError(server.refreshCollection(ctx, id))
		readyCh, err := server.targetObserver.UpdateNextTarget(id)
		suite.Require().NoError(err)
		server.targetObserver.TriggerUpdateCurrentTarget(id)
		select {
		case <-readyCh:
		case <-time.After(10 * time.Second):
			suite.FailNow("target promotion timed out")
		}

		collection := server.meta.GetCollection(ctx, id)
		suite.False(collection.IsRefreshed())
		report(id)
		suite.Eventually(func() bool {
			server.targetObserver.TriggerUpdateCurrentTarget(id)
			return collection.IsRefreshed()
		}, 10*time.Second, 50*time.Millisecond)
	}

	// Test refresh not ready
	for _, id := range suite.collections {
		suite.updateChannelDistWithoutSegment(ctx, id)
		err := server.refreshCollection(ctx, id)
		suite.NoError(err)

		// Now the refresh must be not done
		collection := server.meta.GetCollection(ctx, id)
		suite.False(collection.IsRefreshed())
	}
}

func (suite *ServiceSuite) TestGetPartitionStates() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	// Test get partitions' state
	for _, collection := range suite.collections {
		req := &querypb.GetPartitionStatesRequest{
			CollectionID: collection,
			PartitionIDs: suite.partitions[collection],
		}
		resp, err := server.GetPartitionStates(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		suite.Len(resp.PartitionDescriptions, len(suite.partitions[collection]))
	}

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	req := &querypb.GetPartitionStatesRequest{
		CollectionID: suite.collections[0],
	}
	resp, err := server.GetPartitionStates(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetStatus().GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestGetSegmentInfo() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	// Test get all segments
	for i, collection := range suite.collections {
		suite.updateSegmentDist(collection, int64(i))
		req := &querypb.GetSegmentInfoRequest{
			CollectionID: collection,
		}
		resp, err := server.GetLoadSegmentInfo(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		suite.assertSegments(collection, resp.GetInfos())
	}

	// Test get given segments
	for _, collection := range suite.collections {
		req := &querypb.GetSegmentInfoRequest{
			CollectionID: collection,
			SegmentIDs:   suite.getAllSegments(collection),
		}
		resp, err := server.GetLoadSegmentInfo(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		suite.assertSegments(collection, resp.GetInfos())
	}

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	req := &querypb.GetSegmentInfoRequest{
		CollectionID: suite.collections[0],
	}
	resp, err := server.GetLoadSegmentInfo(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetStatus().GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestLoadBalance() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	// Test get balance first segment
	for _, collection := range suite.collections {
		replicas := suite.meta.GetByCollection(ctx, collection)
		nodes := replicas[0].GetNodes()
		srcNode := nodes[0]
		dstNode := nodes[1]
		suite.updateCollectionStatus(ctx, collection, querypb.LoadStatus_Loaded)
		suite.updateSegmentDist(collection, srcNode)
		segments := suite.getAllSegments(collection)
		req := &querypb.LoadBalanceRequest{
			CollectionID:     collection,
			SourceNodeIDs:    []int64{srcNode},
			DstNodeIDs:       []int64{dstNode},
			SealedSegmentIDs: segments,
		}
		suite.taskScheduler.ExpectedCalls = nil
		suite.taskScheduler.EXPECT().GetSegmentTaskDeltaSnapshot(mock.Anything, mock.Anything).Return(task.NewSegmentTaskDeltaSnapshot(nil, nil)).Maybe()
		suite.taskScheduler.EXPECT().GetChannelTaskDelta(mock.Anything, mock.Anything).Return(0).Maybe()
		suite.taskScheduler.EXPECT().Add(mock.Anything).Run(func(task task.Task) {
			actions := task.Actions()
			suite.Len(actions, 2)
			growAction, reduceAction := actions[0], actions[1]
			suite.Equal(dstNode, growAction.Node())
			suite.Equal(srcNode, reduceAction.Node())
			task.Cancel(nil)
		}).Return(nil)
		resp, err := server.LoadBalance(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
		suite.taskScheduler.AssertExpectations(suite.T())
	}

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	req := &querypb.LoadBalanceRequest{
		CollectionID:  suite.collections[0],
		SourceNodeIDs: []int64{1},
		DstNodeIDs:    []int64{100 + 1},
	}
	resp, err := server.LoadBalance(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestLoadBalanceRejectsRODestination() {
	suite.loadAll()
	ctx := context.Background()
	collectionID := suite.collections[0]
	replica := suite.meta.GetByCollection(ctx, collectionID)[0]
	nodes := replica.GetRWNodes()
	suite.Require().GreaterOrEqual(len(nodes), 2)
	srcNode, dstNode := nodes[0], nodes[1]
	suite.updateCollectionStatus(ctx, collectionID, querypb.LoadStatus_Loaded)
	suite.updateSegmentDist(collectionID, srcNode)
	segmentID := suite.getAllSegments(collectionID)[0]
	suite.Require().NotNil(suite.targetMgr.GetSealedSegment(ctx, collectionID, segmentID, meta.CurrentTarget))

	mutable := replica.CopyForWrite()
	mutable.AddRONode(dstNode)
	suite.Require().NoError(suite.meta.Put(ctx, mutable.IntoReplica()))
	replica = suite.meta.Get(ctx, replica.GetID())
	suite.Require().True(replica.ContainRONode(dstNode))
	suite.Require().True(replica.ContainRWNode(srcNode))
	suite.Require().NoError(suite.server.isStoppingNode(ctx, dstNode))

	// Use the real scheduler so its admission rejection cannot be hidden by a mock.
	scheduler := task.NewScheduler(ctx, suite.meta, suite.dist, suite.targetMgr, suite.broker, suite.cluster, suite.nodeMgr)
	defer scheduler.Stop()
	suite.server.taskScheduler = scheduler
	assign.ResetGlobalAssignPolicyFactoryForTest()
	assign.InitGlobalAssignPolicyFactory(scheduler, suite.nodeMgr, suite.dist, suite.meta, suite.targetMgr)
	factory := balance.NewBalancerFactory(scheduler, suite.nodeMgr, suite.dist, suite.targetMgr)
	factoryMock := mockey.Mock(balance.GetGlobalBalancerFactory).Return(factory).Build()
	defer factoryMock.UnPatch()

	resp, err := suite.server.LoadBalance(ctx, &querypb.LoadBalanceRequest{
		CollectionID:     collectionID,
		SourceNodeIDs:    []int64{srcNode},
		DstNodeIDs:       []int64{dstNode},
		SealedSegmentIDs: []int64{segmentID},
	})
	suite.Require().NoError(err)
	suite.ErrorIs(merr.Error(resp), merr.ErrNodeNotFound)
	suite.Contains(resp.GetReason(), "read-write")
	suite.Equal(0, scheduler.GetSegmentTaskNum())
}

func (suite *ServiceSuite) TestLoadBalanceRejectsPenalizedDestination() {
	suite.loadAll()
	ctx := context.Background()
	collectionID := suite.collections[0]
	replica := suite.meta.GetByCollection(ctx, collectionID)[0]
	nodes := replica.GetRWNodes()
	suite.Require().GreaterOrEqual(len(nodes), 2)
	srcNode, dstNode := nodes[0], nodes[1]
	suite.updateCollectionStatus(ctx, collectionID, querypb.LoadStatus_Loaded)
	suite.updateSegmentDist(collectionID, srcNode)
	segmentID := suite.getAllSegments(collectionID)[0]
	suite.Require().NotNil(suite.targetMgr.GetSealedSegment(ctx, collectionID, segmentID, meta.CurrentTarget))

	for _, node := range nodes[1:] {
		suite.nodeMgr.MarkResourceExhaustion(node, time.Minute)
	}
	policyFactory := assign.NewAssignPolicyFactory(suite.taskScheduler, suite.nodeMgr, suite.dist, suite.meta, suite.targetMgr)
	policyFactoryMock := mockey.Mock(assign.GetGlobalAssignPolicyFactory).Return(policyFactory).Build()
	defer policyFactoryMock.UnPatch()
	balancerFactory := balance.NewBalancerFactory(suite.taskScheduler, suite.nodeMgr, suite.dist, suite.targetMgr)
	balancerFactoryMock := mockey.Mock(balance.GetGlobalBalancerFactory).Return(balancerFactory).Build()
	defer balancerFactoryMock.UnPatch()

	resp, err := suite.server.LoadBalance(ctx, &querypb.LoadBalanceRequest{
		CollectionID:     collectionID,
		SourceNodeIDs:    []int64{srcNode},
		DstNodeIDs:       []int64{dstNode},
		SealedSegmentIDs: []int64{segmentID},
	})
	suite.Require().NoError(err)
	suite.ErrorIs(merr.Error(resp), merr.ErrServiceUnavailable)
	suite.taskScheduler.AssertNotCalled(suite.T(), "Add", mock.Anything)

	resp, err = suite.server.LoadBalance(ctx, &querypb.LoadBalanceRequest{
		CollectionID:     collectionID,
		SourceNodeIDs:    []int64{srcNode},
		SealedSegmentIDs: []int64{segmentID},
	})
	suite.Require().NoError(err)
	suite.ErrorIs(merr.Error(resp), merr.ErrServiceUnavailable)
	suite.taskScheduler.AssertNotCalled(suite.T(), "Add", mock.Anything)

	resp, err = suite.server.LoadBalance(ctx, &querypb.LoadBalanceRequest{
		CollectionID:     collectionID,
		SourceNodeIDs:    []int64{srcNode},
		DstNodeIDs:       []int64{srcNode},
		SealedSegmentIDs: []int64{segmentID},
	})
	suite.Require().NoError(err)
	suite.ErrorIs(merr.Error(resp), merr.ErrServiceUnavailable)
	suite.taskScheduler.AssertNotCalled(suite.T(), "Add", mock.Anything)

	suite.dist.SegmentDistManager.Update(srcNode)
	resp, err = suite.server.LoadBalance(ctx, &querypb.LoadBalanceRequest{
		CollectionID:  collectionID,
		SourceNodeIDs: []int64{srcNode},
		DstNodeIDs:    []int64{dstNode},
	})
	suite.Require().NoError(err)
	suite.True(merr.Ok(resp))
	suite.taskScheduler.AssertNotCalled(suite.T(), "Add", mock.Anything)
}

func (suite *ServiceSuite) TestLoadBalanceWithNoDstNode() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	// Test get balance first segment
	for _, collection := range suite.collections {
		replicas := suite.meta.GetByCollection(ctx, collection)
		nodes := replicas[0].GetNodes()
		srcNode := nodes[0]
		suite.updateCollectionStatus(ctx, collection, querypb.LoadStatus_Loaded)
		suite.updateSegmentDist(collection, srcNode)
		segments := suite.getAllSegments(collection)
		req := &querypb.LoadBalanceRequest{
			CollectionID:     collection,
			SourceNodeIDs:    []int64{srcNode},
			SealedSegmentIDs: segments,
		}
		suite.taskScheduler.ExpectedCalls = nil
		suite.taskScheduler.EXPECT().GetSegmentTaskDeltaSnapshot(mock.Anything, mock.Anything).Return(task.NewSegmentTaskDeltaSnapshot(nil, nil)).Maybe()
		suite.taskScheduler.EXPECT().GetChannelTaskDelta(mock.Anything, mock.Anything).Return(0).Maybe()
		suite.taskScheduler.EXPECT().Add(mock.Anything).Run(func(task task.Task) {
			actions := task.Actions()
			suite.Len(actions, 2)
			growAction, reduceAction := actions[0], actions[1]
			suite.Contains(nodes, growAction.Node())
			suite.NotEqual(srcNode, growAction.Node())
			suite.Equal(srcNode, reduceAction.Node())
			task.Cancel(nil)
		}).Return(nil)
		resp, err := server.LoadBalance(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
		suite.taskScheduler.AssertExpectations(suite.T())
	}

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	req := &querypb.LoadBalanceRequest{
		CollectionID:  suite.collections[0],
		SourceNodeIDs: []int64{1},
		DstNodeIDs:    []int64{100 + 1},
	}
	resp, err := server.LoadBalance(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestLoadBalanceWithEmptySegmentList() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	srcNode := int64(1001)
	dstNode := int64(1002)
	metaSegments := make([]*meta.Segment, 0)
	segmentOnCollection := make(map[int64][]int64)

	// update two collection's dist
	for _, collection := range suite.collections {
		replicas := suite.meta.GetByCollection(ctx, collection)
		replicas[0].AddRWNode(srcNode)
		replicas[0].AddRWNode(dstNode)
		suite.updateCollectionStatus(ctx, collection, querypb.LoadStatus_Loaded)

		for partition, segments := range suite.segments[collection] {
			for _, segment := range segments {
				metaSegments = append(metaSegments,
					utils.CreateTestSegment(collection, partition, segment, srcNode, 1, "test-channel"))

				segmentOnCollection[collection] = append(segmentOnCollection[collection], segment)
			}
		}
	}
	suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1001,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1002,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	defer func() {
		for _, collection := range suite.collections {
			replicas := suite.meta.GetByCollection(ctx, collection)
			suite.meta.RemoveNode(ctx, collection, replicas[0].GetID(), srcNode)
			suite.meta.RemoveNode(ctx, collection, replicas[0].GetID(), dstNode)
		}
		suite.nodeMgr.Remove(1001)
		suite.nodeMgr.Remove(1002)
	}()
	suite.dist.SegmentDistManager.Update(srcNode, metaSegments...)

	// expect each collection can only trigger its own segment's balance
	for _, collection := range suite.collections {
		req := &querypb.LoadBalanceRequest{
			CollectionID:  collection,
			SourceNodeIDs: []int64{srcNode},
			DstNodeIDs:    []int64{dstNode},
		}
		suite.taskScheduler.ExpectedCalls = nil
		suite.taskScheduler.EXPECT().GetSegmentTaskDeltaSnapshot(mock.Anything, mock.Anything).Return(task.NewSegmentTaskDeltaSnapshot(nil, nil)).Maybe()
		suite.taskScheduler.EXPECT().GetChannelTaskDelta(mock.Anything, mock.Anything).Return(0).Maybe()
		suite.taskScheduler.EXPECT().Add(mock.Anything).Run(func(t task.Task) {
			actions := t.Actions()
			suite.Len(actions, 2)
			growAction := actions[0].(*task.SegmentAction)
			reduceAction := actions[1].(*task.SegmentAction)
			suite.True(lo.Contains(segmentOnCollection[collection], growAction.GetSegmentID()))
			suite.True(lo.Contains(segmentOnCollection[collection], reduceAction.GetSegmentID()))
			suite.Equal(dstNode, growAction.Node())
			suite.Equal(srcNode, reduceAction.Node())
			t.Cancel(nil)
		}).Return(nil)
		resp, err := server.LoadBalance(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.ErrorCode)
		suite.taskScheduler.AssertExpectations(suite.T())
	}
}

func (suite *ServiceSuite) TestLoadBalanceFailed() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	// Test load balance without source node
	for _, collection := range suite.collections {
		replicas := suite.meta.GetByCollection(ctx, collection)
		dstNode := replicas[0].GetNodes()[1]
		segments := suite.getAllSegments(collection)
		req := &querypb.LoadBalanceRequest{
			CollectionID:     collection,
			DstNodeIDs:       []int64{dstNode},
			SealedSegmentIDs: segments,
		}
		resp, err := server.LoadBalance(ctx, req)
		suite.NoError(err)
		suite.ErrorIs(merr.Error(resp), merr.ErrParameterInvalid)
	}

	// Test load balance with not fully loaded
	for _, collection := range suite.collections {
		replicas := suite.meta.GetByCollection(ctx, collection)
		nodes := replicas[0].GetNodes()
		srcNode := nodes[0]
		dstNode := nodes[1]
		suite.updateCollectionStatus(ctx, collection, querypb.LoadStatus_Loading)
		segments := suite.getAllSegments(collection)
		req := &querypb.LoadBalanceRequest{
			CollectionID:     collection,
			SourceNodeIDs:    []int64{srcNode},
			DstNodeIDs:       []int64{dstNode},
			SealedSegmentIDs: segments,
		}
		resp, err := server.LoadBalance(ctx, req)
		suite.NoError(err)
		suite.ErrorIs(merr.Error(resp), merr.ErrCollectionNotFullyLoaded)
	}

	// Test load balance with source node and dest node not in the same replica
	for _, collection := range suite.collections {
		if suite.replicaNumber[collection] <= 1 {
			continue
		}

		replicas := suite.meta.GetByCollection(ctx, collection)
		srcNode := replicas[0].GetNodes()[0]
		dstNode := replicas[1].GetNodes()[0]
		suite.updateCollectionStatus(ctx, collection, querypb.LoadStatus_Loaded)
		suite.updateSegmentDist(collection, srcNode)
		segments := suite.getAllSegments(collection)
		req := &querypb.LoadBalanceRequest{
			CollectionID:     collection,
			SourceNodeIDs:    []int64{srcNode},
			DstNodeIDs:       []int64{dstNode},
			SealedSegmentIDs: segments,
		}
		resp, err := server.LoadBalance(ctx, req)
		suite.NoError(err)
		suite.ErrorIs(merr.Error(resp), merr.ErrNodeNotFound)
	}

	// Test balance task failed
	for _, collection := range suite.collections {
		replicas := suite.meta.GetByCollection(ctx, collection)
		nodes := replicas[0].GetNodes()
		srcNode := nodes[0]
		dstNode := nodes[1]
		suite.updateCollectionStatus(ctx, collection, querypb.LoadStatus_Loaded)
		suite.updateSegmentDist(collection, srcNode)
		segments := suite.getAllSegments(collection)
		req := &querypb.LoadBalanceRequest{
			CollectionID:     collection,
			SourceNodeIDs:    []int64{srcNode},
			DstNodeIDs:       []int64{dstNode},
			SealedSegmentIDs: segments,
		}
		suite.taskScheduler.EXPECT().Add(mock.Anything).Run(func(balanceTask task.Task) {
			balanceTask.Cancel(errors.New("mock error"))
		}).Return(nil)
		resp, err := server.LoadBalance(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_UnexpectedError, resp.ErrorCode)
		suite.Contains(resp.Reason, "mock error")

		rgs, _ := suite.meta.GetResourceGroups(ctx, []string{meta.DefaultResourceGroupName})
		suite.meta.RecoverNodesInCollection(ctx, collection, rgs)
		req.SourceNodeIDs = []int64{10}
		resp, err = server.LoadBalance(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_UnexpectedError, resp.ErrorCode)

		req.SourceNodeIDs = []int64{srcNode}
		req.DstNodeIDs = []int64{10}
		resp, err = server.LoadBalance(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_UnexpectedError, resp.ErrorCode)

		suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   10,
			Address:  "localhost",
			Hostname: "localhost",
		}))
		suite.nodeMgr.Stopping(10)
		resp, err = server.LoadBalance(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_UnexpectedError, resp.ErrorCode)
		suite.nodeMgr.Remove(10)
		suite.meta.RemoveNode(ctx, collection, replicas[0].GetID(), 10)
	}
}

func (suite *ServiceSuite) TestShowConfigurations() {
	ctx := context.Background()
	server := suite.server

	req := &internalpb.ShowConfigurationsRequest{
		Pattern: "querycoord.Port",
	}
	resp, err := server.ShowConfigurations(ctx, req)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	suite.Len(resp.Configuations, 1)
	suite.Equal("querycoord.port", resp.Configuations[0].Key)

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	req = &internalpb.ShowConfigurationsRequest{
		Pattern: "querycoord.Port",
	}
	resp, err = server.ShowConfigurations(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetStatus().GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestGetMetrics() {
	ctx := context.Background()
	server := suite.server

	for _, node := range suite.nodes {
		suite.cluster.EXPECT().GetMetrics(ctx, node, mock.Anything).Return(&milvuspb.GetMetricsResponse{
			Status:        merr.Success(),
			ComponentName: "QueryNode",
		}, nil).Maybe()
	}

	metricReq := make(map[string]string)
	metricReq[metricsinfo.MetricTypeKey] = "system_info"
	req, err := json.Marshal(metricReq)
	suite.NoError(err)
	resp, err := server.GetMetrics(ctx, &milvuspb.GetMetricsRequest{
		Base:    &commonpb.MsgBase{},
		Request: string(req),
	})
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	resp, err = server.GetMetrics(ctx, &milvuspb.GetMetricsRequest{
		Base:    &commonpb.MsgBase{},
		Request: string(req),
	})
	suite.NoError(err)
	suite.Equal(resp.GetStatus().GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestGetReplicas() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	for _, collection := range suite.collections {
		suite.updateChannelDist(ctx, collection)
		req := &milvuspb.GetReplicasRequest{
			CollectionID: collection,
		}
		resp, err := server.GetReplicas(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		suite.EqualValues(suite.replicaNumber[collection], len(resp.Replicas))
	}

	// Test get with shard nodes
	for _, collection := range suite.collections {
		replicas := suite.meta.GetByCollection(ctx, collection)
		for _, replica := range replicas {
			suite.updateSegmentDist(collection, replica.GetNodes()[0])
		}
		suite.updateChannelDist(ctx, collection)
		req := &milvuspb.GetReplicasRequest{
			CollectionID:   collection,
			WithShardNodes: true,
		}
		resp, err := server.GetReplicas(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		suite.EqualValues(suite.replicaNumber[collection], len(resp.Replicas))

		// Test no dup nodeIDs in shardReplica
		for _, replica := range resp.GetReplicas() {
			suite.Equal(collection, replica.CollectionID)
			for _, shardReplica := range replica.GetShardReplicas() {
				gotNodeIDsSet := typeutil.NewUniqueSet(shardReplica.GetNodeIds()...)
				suite.Equal(len(shardReplica.GetNodeIds()), gotNodeIDsSet.Len())
				if len(resp.GetReplicas()) > 0 {
					suite.True(gotNodeIDsSet.Len() < len(replica.GetNodeIds()))
				}
			}

			suite.Equal(len(replica.GetNodeIds()), len(suite.meta.ReplicaManager.Get(ctx, replica.ReplicaID).GetNodes()))
		}
	}

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	req := &milvuspb.GetReplicasRequest{
		CollectionID: suite.collections[0],
	}
	resp, err := server.GetReplicas(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetStatus().GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestGetReplicasWhenNoAvailableNodes() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	replicas := suite.meta.GetByCollection(ctx, suite.collections[0])
	for _, replica := range replicas {
		suite.updateSegmentDist(suite.collections[0], replica.GetNodes()[0])
	}
	suite.updateChannelDist(ctx, suite.collections[0])

	suite.meta.Put(ctx, utils.CreateTestReplica(100001, suite.collections[0], []int64{}))

	req := &milvuspb.GetReplicasRequest{
		CollectionID:   suite.collections[0],
		WithShardNodes: true,
	}
	resp, err := server.GetReplicas(ctx, req)
	suite.NoError(err)
	suite.True(merr.Ok(resp.GetStatus()))
}

func (suite *ServiceSuite) TestCheckHealth() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	assertCheckHealthResult := func(isHealthy bool) {
		resp, err := server.CheckHealth(ctx, &milvuspb.CheckHealthRequest{})
		suite.NoError(err)
		suite.Equal(resp.IsHealthy, isHealthy)
		if !isHealthy {
			suite.NotEmpty(resp.Reasons)
		} else {
			suite.Empty(resp.Reasons)
		}
	}

	setNodeSate := func(state commonpb.StateCode) {
		// Test for components state fail
		suite.cluster.EXPECT().GetComponentStates(mock.Anything, mock.Anything).Unset()
		suite.cluster.EXPECT().GetComponentStates(mock.Anything, mock.Anything).Return(
			&milvuspb.ComponentStates{
				State:  &milvuspb.ComponentInfo{StateCode: state},
				Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
			},
			nil).Maybe()
	}

	// Test for server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	assertCheckHealthResult(false)

	// Test for components state fail
	setNodeSate(commonpb.StateCode_Abnormal)
	server.UpdateStateCode(commonpb.StateCode_Healthy)
	assertCheckHealthResult(false)

	// Test for check load percentage fail
	setNodeSate(commonpb.StateCode_Healthy)
	assertCheckHealthResult(true)

	// Test for check channel ok
	for _, collection := range suite.collections {
		suite.updateCollectionStatus(ctx, collection, querypb.LoadStatus_Loaded)
		suite.updateChannelDist(ctx, collection)
	}
	assertCheckHealthResult(true)

	// Test for check channel fail
	tm := meta.NewMockTargetManager(suite.T())
	tm.EXPECT().GetDmChannelsByCollection(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	otm := server.targetMgr
	server.targetMgr = tm
	assertCheckHealthResult(true)

	// Test for get shard leader fail
	server.targetMgr = otm
	for _, node := range suite.nodes {
		suite.nodeMgr.Stopping(node)
	}
	assertCheckHealthResult(true)
}

func (suite *ServiceSuite) TestGetShardLeaders() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	for _, collection := range suite.collections {
		suite.updateCollectionStatus(ctx, collection, querypb.LoadStatus_Loaded)
		suite.updateChannelDist(ctx, collection)
		req := &querypb.GetShardLeadersRequest{
			CollectionID: collection,
		}

		suite.fetchHeartbeats(time.Now())
		resp, err := server.GetShardLeaders(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		suite.Len(resp.Shards, len(suite.channels[collection]))
		for _, shard := range resp.Shards {
			suite.Len(shard.NodeIds, int(suite.replicaNumber[collection]))
		}
	}

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	req := &querypb.GetShardLeadersRequest{
		CollectionID: suite.collections[0],
	}
	resp, err := server.GetShardLeaders(ctx, req)
	suite.NoError(err)
	suite.Equal(resp.GetStatus().GetCode(), merr.Code(merr.ErrServiceNotReady))
}

func (suite *ServiceSuite) TestPromoteLoadConfigReplicasByResourceGroup() {
	ctx := context.Background()
	const nodeA, nodeB int64 = 1, 2

	// Drive target and distribution updates explicitly between promotion checks.
	suite.targetObserver.Stop()

	for _, collection := range suite.collections {
		partitions := lo.Map(suite.partitions[collection], func(id int64, _ int) *meta.Partition {
			return utils.CreateTestPartition(collection, id)
		})
		suite.Require().NoError(suite.meta.PutCollection(ctx, utils.CreateTestCollection(collection, 2), partitions...))
		suite.expectGetRecoverInfo(collection)
		suite.Require().NoError(suite.targetMgr.UpdateCollectionNextTarget(ctx, collection))
		suite.Require().True(suite.targetMgr.UpdateCollectionCurrentTarget(ctx, collection))

		for node, group := range map[int64]string{nodeA: "A", nodeB: "B"} {
			replica := meta.NewReplica(&querypb.Replica{
				ID:            collection*10 + node,
				CollectionID:  collection,
				Nodes:         []int64{node},
				ResourceGroup: group,
			}).CopyForWrite()
			replica.SetQueryInvisible(true)
			suite.Require().NoError(suite.meta.Put(ctx, replica.IntoReplica()))
		}
	}

	reportDistribution := func(node, missingSegment int64) {
		var channels []*meta.DmChannel
		var copies []*meta.Segment
		for _, collection := range suite.collections {
			for _, name := range suite.channels[collection] {
				segments := make(map[int64]int64)
				for id := range suite.targetMgr.GetSealedSegmentsByChannel(ctx, collection, name, meta.CurrentTarget) {
					segments[id] = node
					copies = append(copies, utils.CreateTestSegment(collection, 0, id, node, 1, name))
				}
				delete(segments, missingSegment)
				channel := utils.CreateTestChannel(collection, node, 1, name)
				channel.View = utils.CreateTestLeaderView(node, collection, name, segments, nil)
				channel.View.TargetVersion = suite.targetMgr.GetCollectionTargetVersion(ctx, collection, meta.CurrentTarget)
				channel.View.Status = &querypb.LeaderViewStatus{Serviceable: true}
				channels = append(channels, channel)
			}
		}
		suite.dist.SegmentDistManager.Update(node, copies...)
		suite.dist.ChannelDistManager.Update(node, channels...)
	}
	assertLeaders := func(nodes ...int64) {
		for _, collection := range suite.collections {
			resp, err := suite.server.GetShardLeaders(ctx, &querypb.GetShardLeadersRequest{
				CollectionID: collection, WithUnserviceableShards: true,
			})
			suite.Require().NoError(merr.CheckRPCCall(resp, err))
			var channels []string
			for _, shard := range resp.GetShards() {
				channels = append(channels, shard.GetChannelName())
				suite.ElementsMatch(nodes, shard.GetNodeIds(), shard.GetChannelName())
			}
			suite.ElementsMatch(suite.channels[collection], channels)
		}
	}

	var invalidations [][]int64
	suite.server.proxyClientManager = proxyutil.NewProxyClientManager(nil)
	invalidate := mockey.Mock((*proxyutil.ProxyClientManager).InvalidateShardLeaderCache).To(
		func(_ *proxyutil.ProxyClientManager, _ context.Context, req *proxypb.InvalidateShardLeaderCacheRequest) error {
			invalidations = append(invalidations, append([]int64(nil), req.GetCollectionIDs()...))
			return nil
		}).Build()
	defer invalidate.UnPatch()

	// A is ready for both collections. B lacks one segment in the second collection.
	secondCollection := suite.collections[1]
	missingSegment := suite.segments[secondCollection][suite.partitions[secondCollection][0]][0]
	pending := suite.meta.GetQueryInvisibleReplicas(ctx)
	reportDistribution(nodeA, 0)
	reportDistribution(nodeB, missingSegment)
	assertLeaders()
	suite.server.tryPromoteReadyLoadConfigReplicas(ctx)
	assertLeaders(nodeA)
	suite.Require().Len(invalidations, 1)
	suite.ElementsMatch(suite.collections, invalidations[0])

	suite.server.tryPromoteReadyLoadConfigReplicas(ctx)
	suite.Len(invalidations, 1)

	reportDistribution(nodeB, 0)
	suite.server.tryPromoteReadyLoadConfigReplicas(ctx)
	assertLeaders(nodeA, nodeB)
	suite.Require().Len(invalidations, 2)
	suite.ElementsMatch(suite.collections, invalidations[1])

	suite.server.tryPromoteReadyLoadConfigReplicas(ctx)
	assertLeaders(nodeA, nodeB)
	suite.Len(invalidations, 2)

	// A check with an older snapshot must only invalidate collections it changed.
	stale := mockey.Mock((*meta.ReplicaManager).GetQueryInvisibleReplicas).Return(pending).Build()
	defer stale.UnPatch()
	suite.server.tryPromoteReadyLoadConfigReplicas(ctx)
	suite.Len(invalidations, 2)
}

func (suite *ServiceSuite) TestGetShardLeadersFailed() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	for _, collection := range suite.collections {
		suite.updateCollectionStatus(ctx, collection, querypb.LoadStatus_Loaded)
		suite.updateChannelDist(ctx, collection)
		req := &querypb.GetShardLeadersRequest{
			CollectionID: collection,
		}

		// Node offline
		suite.fetchHeartbeats(time.Now())
		for _, node := range suite.nodes {
			suite.nodeMgr.Remove(node)
		}
		resp, err := server.GetShardLeaders(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_NoReplicaAvailable, resp.GetStatus().GetErrorCode())
		for _, node := range suite.nodes {
			suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
				NodeID:   node,
				Address:  "localhost",
				Hostname: "localhost",
			}))
		}

		// Segment not fully loaded
		for _, node := range suite.nodes {
			suite.dist.SegmentDistManager.Update(node)
			suite.dist.ChannelDistManager.Update(node)
		}
		suite.updateChannelDistWithoutSegment(ctx, collection)
		suite.fetchHeartbeats(time.Now())
		resp, err = server.GetShardLeaders(ctx, req)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_NoReplicaAvailable, resp.GetStatus().GetErrorCode())
	}

	// channel not subscribed
	for _, node := range suite.nodes {
		suite.dist.ChannelDistManager.Update(node)
	}
	for _, collection := range suite.collections {
		req := &querypb.GetShardLeadersRequest{
			CollectionID: collection,
		}
		resp, err := server.GetShardLeaders(ctx, req)
		suite.NoError(err)
		suite.ErrorIs(merr.Error(resp.GetStatus()), merr.ErrChannelNotAvailable)
	}

	// collection not loaded
	req := &querypb.GetShardLeadersRequest{
		CollectionID: -1,
	}
	resp, err := server.GetShardLeaders(ctx, req)
	suite.NoError(err)
	suite.Equal(commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())
	suite.True(errors.Is(merr.Error(resp.GetStatus()), merr.ErrCollectionNotLoaded))
}

func (suite *ServiceSuite) TestGetShardLeadersWithUnserviceableShards() {
	suite.loadAll()
	ctx := context.Background()
	server := suite.server

	for _, collection := range suite.collections {
		// Mirror the state PutCollection writes during a replica-count change:
		// Status=Loading, LoadPercentage=0, even though existing replicas still hold data.
		suite.updateCollectionStatus(ctx, collection, querypb.LoadStatus_Loading)
		suite.updateChannelDist(ctx, collection)
		suite.fetchHeartbeats(time.Now())

		// Strict path (WithUnserviceableShards=false) still rejects as before.
		strictReq := &querypb.GetShardLeadersRequest{CollectionID: collection}
		strictResp, err := server.GetShardLeaders(ctx, strictReq)
		suite.NoError(err)
		suite.True(errors.Is(merr.Error(strictResp.GetStatus()), merr.ErrCollectionNotFullyLoaded))

		// Relaxed path (WithUnserviceableShards=true) now skips checkLoadStatus
		// and returns the current shard leaders so the proxy can route by Serviceable.
		relaxedReq := &querypb.GetShardLeadersRequest{
			CollectionID:            collection,
			WithUnserviceableShards: true,
		}
		relaxedResp, err := server.GetShardLeaders(ctx, relaxedReq)
		suite.NoError(err)
		suite.Equal(commonpb.ErrorCode_Success, relaxedResp.GetStatus().GetErrorCode())
		suite.Len(relaxedResp.GetShards(), len(suite.channels[collection]))
		for _, shard := range relaxedResp.GetShards() {
			suite.Len(shard.GetServiceable(), len(shard.GetNodeIds()))
		}
	}

	// Existence check still fires even when WithUnserviceableShards=true.
	ghostReq := &querypb.GetShardLeadersRequest{
		CollectionID:            -1,
		WithUnserviceableShards: true,
	}
	ghostResp, err := server.GetShardLeaders(ctx, ghostReq)
	suite.NoError(err)
	suite.True(errors.Is(merr.Error(ghostResp.GetStatus()), merr.ErrCollectionNotLoaded))
}

func (suite *ServiceSuite) TestHandleNodeUp() {
	suite.server.replicaObserver = observers.NewReplicaObserver(
		suite.server.meta,
		suite.server.dist,
		suite.server.targetMgr,
	)
	suite.server.resourceObserver = observers.NewResourceObserver(
		suite.server.meta,
	)
	suite.server.replicaObserver.Start()
	defer suite.server.replicaObserver.Stop()
	suite.server.resourceObserver.Start()
	defer suite.server.resourceObserver.Stop()

	ctx := context.Background()
	server := suite.server
	suite.server.meta.PutCollection(ctx, utils.CreateTestCollection(1, 1))
	suite.server.meta.Put(ctx, meta.NewReplica(
		&querypb.Replica{
			ID:            1,
			CollectionID:  1,
			Nodes:         []int64{},
			ResourceGroup: meta.DefaultResourceGroupName,
		},
		typeutil.NewUniqueSet(),
	))

	suite.taskScheduler.EXPECT().AddExecutor(mock.Anything)
	suite.distController.EXPECT().StartDistInstance(mock.Anything, mock.Anything)

	suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   111,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	server.handleNodeUp(111)
	// wait for async update by observer
	suite.Eventually(func() bool {
		nodes := suite.server.meta.ReplicaManager.Get(ctx, 1).GetNodes()
		nodesInRG, _ := suite.server.meta.GetNodes(ctx, meta.DefaultResourceGroupName)
		return len(nodes) == len(nodesInRG)
	}, 5*time.Second, 100*time.Millisecond)
	nodes := suite.server.meta.ReplicaManager.Get(ctx, 1).GetNodes()
	nodesInRG, _ := suite.server.meta.GetNodes(ctx, meta.DefaultResourceGroupName)
	suite.ElementsMatch(nodes, nodesInRG)
}

func (suite *ServiceSuite) loadAll() {
	ctx := context.Background()
	for _, collection := range suite.collections {
		suite.expectLoadMetaRPCs()
		suite.expectGetRecoverInfo(collection)
		if suite.loadTypes[collection] == querypb.LoadType_LoadCollection {
			req := &querypb.LoadCollectionRequest{
				CollectionID:  collection,
				ReplicaNumber: suite.replicaNumber[collection],
			}
			resp, err := suite.server.LoadCollection(ctx, req)
			suite.Require().NoError(merr.CheckRPCCall(resp, err))
			suite.EqualValues(suite.replicaNumber[collection], suite.meta.GetReplicaNumber(ctx, collection))
			suite.True(suite.meta.Exist(ctx, collection))
			suite.NotNil(suite.meta.GetCollection(ctx, collection))
			suite.targetMgr.UpdateCollectionCurrentTarget(ctx, collection)
		} else {
			req := &querypb.LoadPartitionsRequest{
				CollectionID:  collection,
				PartitionIDs:  suite.partitions[collection],
				ReplicaNumber: suite.replicaNumber[collection],
			}
			resp, err := suite.server.LoadPartitions(ctx, req)
			suite.Require().NoError(merr.CheckRPCCall(resp, err))
			suite.EqualValues(suite.replicaNumber[collection], suite.meta.GetReplicaNumber(ctx, collection))
			suite.True(suite.meta.Exist(ctx, collection))
			suite.NotNil(suite.meta.GetPartitionsByCollection(ctx, collection))
			suite.targetMgr.UpdateCollectionCurrentTarget(ctx, collection)
		}
	}
}

func (suite *ServiceSuite) assertLoaded(ctx context.Context, collection int64) {
	suite.True(suite.meta.Exist(ctx, collection))
	for _, channel := range suite.channels[collection] {
		suite.NotNil(suite.targetMgr.GetDmChannel(ctx, collection, channel, meta.NextTarget))
	}
	for _, partitions := range suite.segments[collection] {
		for _, segment := range partitions {
			suite.NotNil(suite.targetMgr.GetSealedSegment(ctx, collection, segment, meta.NextTarget))
		}
	}
}

func (suite *ServiceSuite) assertPartitionLoaded(ctx context.Context, collection int64, partitions ...int64) {
	suite.True(suite.meta.Exist(ctx, collection))
	for _, channel := range suite.channels[collection] {
		suite.NotNil(suite.targetMgr.GetDmChannel(ctx, collection, channel, meta.CurrentTarget))
	}
	partitionSet := typeutil.NewUniqueSet(partitions...)
	for partition, segments := range suite.segments[collection] {
		if !partitionSet.Contain(partition) {
			continue
		}
		for _, segment := range segments {
			suite.NotNil(suite.targetMgr.GetSealedSegment(ctx, collection, segment, meta.CurrentTarget))
		}
	}
}

func (suite *ServiceSuite) assertReleased(ctx context.Context, collection int64) {
	suite.False(suite.meta.Exist(ctx, collection))
	for _, channel := range suite.channels[collection] {
		suite.Nil(suite.targetMgr.GetDmChannel(ctx, collection, channel, meta.CurrentTarget))
	}
	for _, partitions := range suite.segments[collection] {
		for _, segment := range partitions {
			suite.Nil(suite.targetMgr.GetSealedSegment(ctx, collection, segment, meta.CurrentTarget))
			suite.Nil(suite.targetMgr.GetSealedSegment(ctx, collection, segment, meta.NextTarget))
		}
	}
}

func (suite *ServiceSuite) assertSegments(collection int64, segments []*querypb.SegmentInfo) bool {
	segmentSet := typeutil.NewUniqueSet(
		suite.getAllSegments(collection)...)
	if !suite.Len(segments, segmentSet.Len()) {
		return false
	}
	for _, segment := range segments {
		if !suite.Contains(segmentSet, segment.GetSegmentID()) {
			return false
		}
	}

	return true
}

func (suite *ServiceSuite) expectGetRecoverInfoForAllCollections() {
	for _, collection := range suite.collections {
		suite.expectGetRecoverInfo(collection)
	}
}

func (suite *ServiceSuite) expectGetRecoverInfo(collection int64) {
	suite.broker.EXPECT().GetPartitions(mock.Anything, collection).Return(suite.partitions[collection], nil).Maybe()
	vChannels := []*datapb.VchannelInfo{}
	for _, channel := range suite.channels[collection] {
		vChannels = append(vChannels, &datapb.VchannelInfo{
			CollectionID: collection,
			ChannelName:  channel,
		})
	}

	segmentBinlogs := []*datapb.SegmentInfo{}
	for partition, segments := range suite.segments[collection] {
		for _, segment := range segments {
			segmentBinlogs = append(segmentBinlogs, &datapb.SegmentInfo{
				ID:            segment,
				InsertChannel: suite.channels[collection][segment%2],
				PartitionID:   partition,
				CollectionID:  collection,
			})
		}
	}
	getRecoveryInfo := func(_ context.Context, _ int64, partitionIDs ...int64) ([]*datapb.VchannelInfo, []*datapb.SegmentInfo, error) {
		if len(partitionIDs) == 0 {
			return vChannels, segmentBinlogs, nil
		}
		partitionSet := typeutil.NewSet(partitionIDs...)
		filteredSegments := lo.Filter(segmentBinlogs, func(segment *datapb.SegmentInfo, _ int) bool {
			return partitionSet.Contain(segment.GetPartitionID())
		})
		return vChannels, filteredSegments, nil
	}
	for partitionNum := 0; partitionNum <= len(suite.partitions[collection])+1; partitionNum++ {
		partitionArgs := make([]interface{}, 0, partitionNum)
		for i := 0; i < partitionNum; i++ {
			partitionArgs = append(partitionArgs, mock.Anything)
		}
		suite.broker.EXPECT().
			GetRecoveryInfoV2(mock.Anything, collection, partitionArgs...).
			RunAndReturn(getRecoveryInfo).
			Maybe()
	}

	for segmentNum := 0; segmentNum <= len(segmentBinlogs); segmentNum++ {
		indexArgs := make([]interface{}, 0, segmentNum)
		for i := 0; i < segmentNum; i++ {
			indexArgs = append(indexArgs, mock.Anything)
		}
		suite.broker.EXPECT().
			GetIndexInfo(mock.Anything, collection, indexArgs...).
			Return(nil, nil).
			Maybe()
	}
}

func (suite *ServiceSuite) expectLoadMetaRPCs() {
	suite.broker.EXPECT().ListIndexesWithVersion(mock.Anything, mock.Anything).
		Return(nil, 1, nil).Maybe()
}

func (suite *ServiceSuite) getAllSegments(collection int64) []int64 {
	allSegments := make([]int64, 0)
	for _, segments := range suite.segments[collection] {
		allSegments = append(allSegments, segments...)
	}
	return allSegments
}

func (suite *ServiceSuite) updateSegmentDist(collection, node int64, partitions ...int64) {
	partitionSet := typeutil.NewSet(partitions...)
	metaSegments := make([]*meta.Segment, 0)
	for partition, segments := range suite.segments[collection] {
		if partitionSet.Len() > 0 && !partitionSet.Contain(partition) {
			continue
		}
		for _, segment := range segments {
			metaSegments = append(metaSegments,
				utils.CreateTestSegment(collection, partition, segment, node, 1, "test-channel"))
		}
	}
	suite.dist.SegmentDistManager.Update(node, metaSegments...)
}

func (suite *ServiceSuite) updateChannelDist(ctx context.Context, collection int64) {
	channels := suite.channels[collection]
	segments := lo.Flatten(lo.Values(suite.segments[collection]))

	replicas := suite.meta.GetByCollection(ctx, collection)
	targetVersion := suite.targetMgr.GetCollectionTargetVersion(ctx, collection, meta.CurrentTargetFirst)
	for _, replica := range replicas {
		i := 0
		for _, node := range suite.sortInt64(replica.GetNodes()) {
			suite.dist.ChannelDistManager.Update(node, &meta.DmChannel{
				VchannelInfo: &datapb.VchannelInfo{
					CollectionID: collection,
					ChannelName:  channels[i],
				},
				Node: node,
				View: &meta.LeaderView{
					ID:           node,
					CollectionID: collection,
					Channel:      channels[i],
					Segments: lo.SliceToMap(segments, func(segment int64) (int64, *querypb.SegmentDist) {
						return segment, &querypb.SegmentDist{
							NodeID:  node,
							Version: time.Now().Unix(),
						}
					}),
					TargetVersion: targetVersion,
					Status: &querypb.LeaderViewStatus{
						Serviceable: true,
					},
				},
			})
			i++
			if i >= len(channels) {
				break
			}
		}
	}
}

func (suite *ServiceSuite) releaseSegmentDist(nodeID int64) {
	suite.dist.SegmentDistManager.Update(nodeID)
}

func (suite *ServiceSuite) releaseAllChannelDist() {
	for _, node := range suite.nodes {
		suite.dist.ChannelDistManager.Update(node)
	}
}

func (suite *ServiceSuite) sortInt64(ints []int64) []int64 {
	sort.Slice(ints, func(i int, j int) bool {
		return ints[i] < ints[j]
	})
	return ints
}

func (suite *ServiceSuite) updateChannelDistWithoutSegment(ctx context.Context, collection int64) {
	channels := suite.channels[collection]

	replicas := suite.meta.GetByCollection(ctx, collection)
	for _, replica := range replicas {
		i := 0
		for _, node := range suite.sortInt64(replica.GetNodes()) {
			suite.dist.ChannelDistManager.Update(node, &meta.DmChannel{
				VchannelInfo: &datapb.VchannelInfo{
					CollectionID: collection,
					ChannelName:  channels[i],
				},
				Node: node,
				View: &meta.LeaderView{
					ID:           node,
					CollectionID: collection,
					Channel:      channels[i],
				},
			})
			i++
			if i >= len(channels) {
				break
			}
		}
	}
}

func (suite *ServiceSuite) updateCollectionStatus(ctx context.Context, collectionID int64, status querypb.LoadStatus) {
	collection := suite.meta.GetCollection(ctx, collectionID)
	if collection != nil {
		collection := collection.Clone()
		collection.LoadPercentage = 0
		if status == querypb.LoadStatus_Loaded {
			collection.LoadPercentage = 100
		}
		collection.Status = status
		suite.meta.PutCollection(ctx, collection)

		partitions := suite.meta.GetPartitionsByCollection(ctx, collectionID)
		for _, partition := range partitions {
			partition := partition.Clone()
			partition.LoadPercentage = 0
			if status == querypb.LoadStatus_Loaded {
				partition.LoadPercentage = 100
			}
			partition.Status = status
			suite.meta.PutPartition(ctx, partition)
		}
	}
}

func (suite *ServiceSuite) fetchHeartbeats(time time.Time) {
	for _, node := range suite.nodes {
		node := suite.nodeMgr.Get(node)
		node.SetLastHeartbeat(time)
	}
}

func (suite *ServiceSuite) TestManualUpdateCurrentTarget() {
	ctx := context.Background()
	server := suite.server
	collectionID := suite.collections[0]

	// Test when server is not healthy
	server.UpdateStateCode(commonpb.StateCode_Initializing)
	err := server.ManualUpdateCurrentTarget(ctx, collectionID)
	suite.ErrorIs(err, merr.ErrServiceNotReady)

	// Restore healthy state
	server.UpdateStateCode(commonpb.StateCode_Healthy)

	// Test collection not loaded case
	err = server.ManualUpdateCurrentTarget(ctx, collectionID)
	suite.NoError(err)

	// Load collection for success test cases
	suite.loadAll()

	// Test success case
	mockey.PatchConvey("TestManualUpdateCurrentTarget success", suite.T(), func() {
		m := mockey.Mock(job.WaitCurrentTargetUpdated).Return(nil).Build()
		defer m.UnPatch()

		err := server.ManualUpdateCurrentTarget(ctx, collectionID)
		suite.NoError(err)
	})

	// Test WaitCurrentTargetUpdated error case
	mockey.PatchConvey("TestManualUpdateCurrentTarget error", suite.T(), func() {
		m := mockey.Mock(job.WaitCurrentTargetUpdated).Return(errors.New("mock error")).Build()
		defer m.UnPatch()

		err := server.ManualUpdateCurrentTarget(ctx, collectionID)
		suite.Error(err)
	})
}

func (suite *ServiceSuite) TearDownTest() {
	suite.targetObserver.Stop()
	suite.collectionObserver.Stop()
	suite.jobScheduler.Stop()
	assign.ResetGlobalAssignPolicyFactoryForTest()
}

func TestService(t *testing.T) {
	suite.Run(t, new(ServiceSuite))
}

func (suite *ServiceSuite) TestIndependentLoadConfigReadiness() {
	ctx := context.Background()
	const collection, partition, name = 1000, 100, "ch"
	suite.targetObserver.Stop()
	suite.collectionObserver.Stop()
	suite.expectLoadMetaRPCs()
	suite.Require().NoError(suite.meta.PutCollection(ctx,
		utils.CreateTestCollectionWithStatus(collection, 3, querypb.LoadStatus_Loaded),
		utils.CreateTestPartition(collection, partition)))
	for node, rg := range map[int64]string{1: "blue", 2: "green-1", 3: "green-2"} {
		replica := meta.NewReplica(&querypb.Replica{
			ID: node, CollectionID: collection, ResourceGroup: rg, Nodes: []int64{node},
		}).CopyForWrite()
		replica.SetQueryInvisible(node != 1)
		suite.Require().NoError(suite.meta.Put(ctx, replica.IntoReplica()))
	}

	channels := []*datapb.VchannelInfo{{CollectionID: collection, ChannelName: name}}
	old := utils.CreateTestSegmentInfo(collection, partition, 10, name)
	old.DataVersion = 1
	compacted := utils.CreateTestSegmentInfo(collection, partition, 11, name)
	previous := mockey.Mock((*meta.MockBroker).GetRecoveryInfoV2).Return(channels, []*datapb.SegmentInfo{old, compacted}, nil).Build()
	err := suite.targetMgr.UpdateCollectionNextTarget(ctx, collection)
	previous.UnPatch()
	suite.Require().NoError(err)
	suite.Require().True(suite.targetMgr.UpdateCollectionCurrentTarget(ctx, collection))
	oldVersion := suite.targetMgr.GetCollectionTargetVersion(ctx, collection, meta.CurrentTarget)
	next := utils.CreateTestSegmentInfo(collection, partition, 10, name)
	next.DataVersion = 2
	defer mockey.Mock((*meta.MockBroker).GetRecoveryInfoV2).Return(channels, []*datapb.SegmentInfo{next}, nil).Build().UnPatch()

	report := func(node, version int64, dataVersion int32) {
		ch := utils.CreateTestChannel(collection, node, 1, name)
		ch.View = utils.CreateTestLeaderView(node, collection, name, map[int64]int64{10: node}, nil)
		ch.View.Status = &querypb.LeaderViewStatus{Serviceable: true}
		ch.View.TargetVersion = version
		suite.dist.SegmentDistManager.Update(node, &meta.Segment{SegmentInfo: next, DataVersion: &dataVersion})
		suite.dist.ChannelDistManager.Update(node, ch)
	}
	report(1, oldVersion, 1)
	report(2, oldVersion, 2)
	suite.ErrorIs(suite.server.CheckReplicasServiceable(ctx, collection)[2], merr.ErrSegmentLack)

	observer := observers.NewTargetObserver(suite.meta, suite.targetMgr, suite.dist, suite.broker, suite.cluster, suite.nodeMgr)
	suite.server.targetObserver = observer
	suite.Require().NoError(suite.server.refreshCollection(ctx, collection))
	observer.Start()
	defer observer.Stop()
	suite.Require().Eventually(func() bool {
		return suite.targetMgr.GetCollectionTargetVersion(ctx, collection, meta.CurrentTarget) > oldVersion
	}, 5*time.Second, 20*time.Millisecond)
	version := suite.targetMgr.GetCollectionTargetVersion(ctx, collection, meta.CurrentTarget)
	suite.ErrorIs(suite.server.CheckReplicasServiceable(ctx, collection)[2], merr.ErrChannelNotAvailable)
	report(2, version, 2)
	errs := suite.server.CheckReplicasServiceable(ctx, collection)
	suite.ErrorIs(errs[1], merr.ErrSegmentNotLoaded)
	suite.NoError(errs[2])
	suite.Error(errs[3])
	// Green is ready but invisible. Keep the old serving route available while
	// withholding refresh completion from proxies that may still cache it.
	leaders, err := suite.server.GetShardLeaders(ctx, &querypb.GetShardLeadersRequest{
		CollectionID: collection, WithUnserviceableShards: true,
	})
	suite.Require().NoError(merr.CheckRPCCall(leaders, err))
	suite.Require().Len(leaders.GetShards(), 1)
	suite.Equal([]int64{1}, leaders.GetShards()[0].GetNodeIds())
	suite.server.tryPromoteReadyLoadConfigReplicas(ctx)
	suite.True(suite.meta.GetByCollectionAndNode(ctx, collection, 2).IsQueryVisible())
	suite.False(suite.meta.GetByCollectionAndNode(ctx, collection, 3).IsQueryVisible())

	// No-op pulls can move CurrentTarget ahead of the latest distribution report.
	ready, err := observer.UpdateNextTarget(collection)
	suite.Require().NoError(err)
	observer.TriggerUpdateCurrentTarget(collection)
	select {
	case <-ready:
	case <-time.After(10 * time.Second):
		suite.FailNow("no-op promotion timed out")
	}
	suite.Greater(suite.targetMgr.GetCollectionTargetVersion(ctx, collection, meta.CurrentTarget), version)
	suite.NoError(suite.server.CheckReplicasServiceable(ctx, collection)[2])
	suite.False(suite.meta.GetCollection(ctx, collection).IsRefreshed())
	report(1, version, 2)
	suite.Eventually(func() bool {
		observer.TriggerUpdateCurrentTarget(collection)
		return suite.meta.GetCollection(ctx, collection).IsRefreshed()
	}, 5*time.Second, 50*time.Millisecond)
}

func (suite *ServiceSuite) TestRefreshCollectionConcurrentRelease() {
	ctx := context.Background()
	id := suite.collections[0]
	suite.targetObserver.Stop()
	suite.collectionObserver.Stop()
	suite.Require().NoError(suite.meta.PutCollection(ctx,
		utils.CreateTestCollectionWithStatus(id, 1, querypb.LoadStatus_Loaded)))
	defer mockey.Mock((*meta.CollectionManager).UpdateCollection).Return(merr.ErrCollectionNotFound).Build().UnPatch()
	suite.NoError(suite.server.refreshCollection(ctx, id))
}

func (suite *ServiceSuite) TestRecoveredTargetWaitsForSegmentVersions() {
	ctx := context.Background()
	suite.targetObserver.Stop()
	suite.collectionObserver.Stop()
	id := suite.collections[0]
	partition := suite.partitions[id][0]
	suite.Require().NoError(suite.meta.PutCollection(ctx, utils.CreateTestCollection(id, 1), utils.CreateTestPartition(id, partition)))
	suite.Require().NoError(suite.meta.Put(ctx, utils.CreateTestReplica(1, id, []int64{1})))
	suite.expectGetRecoverInfo(id)
	suite.Require().NoError(suite.targetMgr.UpdateCollectionNextTarget(ctx, id))
	suite.Require().True(suite.targetMgr.UpdateCollectionCurrentTarget(ctx, id))
	suite.targetMgr.SaveCurrentTarget(ctx, suite.store)
	suite.targetMgr.RemoveCollection(ctx, id)
	suite.Require().NoError(suite.targetMgr.Recover(ctx, suite.store))
	report := func() {
		var channels []*meta.DmChannel
		for name := range suite.targetMgr.GetDmChannelsByCollection(ctx, id, meta.CurrentTarget) {
			ch := utils.CreateTestChannel(id, 1, 1, name)
			ch.View = utils.CreateTestLeaderView(1, id, name, map[int64]int64{1: 1, 2: 1}, nil)
			ch.View.TargetVersion = suite.targetMgr.GetCollectionTargetVersion(ctx, id, meta.CurrentTarget)
			ch.View.Status = &querypb.LeaderViewStatus{Serviceable: true}
			channels = append(channels, ch)
		}
		suite.dist.ChannelDistManager.Update(1, channels...)
	}
	suite.updateSegmentDist(id, 1, partition)
	report()
	suite.ErrorIs(suite.server.CheckAllReplicasServiceable(ctx, id), merr.ErrCollectionOnRecovering)
	suite.Require().NoError(suite.targetMgr.UpdateCollectionNextTarget(ctx, id))
	suite.Require().True(suite.targetMgr.UpdateCollectionCurrentTarget(ctx, id))
	suite.ErrorIs(suite.server.CheckAllReplicasServiceable(ctx, id), merr.ErrChannelNotAvailable)
	report()
	suite.NoError(suite.server.CheckAllReplicasServiceable(ctx, id))
}
