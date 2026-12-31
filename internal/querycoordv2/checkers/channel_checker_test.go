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

package checkers

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_balancer"
	"github.com/milvus-io/milvus/internal/querycoordv2/assign"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	. "github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/querycoordv2/task"
	"github.com/milvus-io/milvus/internal/querycoordv2/utils"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/util/streamingutil"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type ChannelCheckerTestSuite struct {
	suite.Suite
	kv      kv.MetaKv
	checker *ChannelChecker
	meta    *meta.Meta
	broker  *meta.MockBroker

	nodeMgr *session.NodeManager
}

func (suite *ChannelCheckerTestSuite) SetupSuite() {
	paramtable.Init()
}

func (suite *ChannelCheckerTestSuite) SetupTest() {
	// Reset factory first to ensure clean state for each test
	assign.ResetGlobalAssignPolicyFactoryForTest()

	snmanager.ResetDoNothingStreamingNodeManager(suite.T())

	var err error
	config := GenerateEtcdConfig()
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

	// meta
	store := querycoord.NewCatalog(suite.kv)
	idAllocator := RandomIncrementIDAllocator()
	suite.nodeMgr = session.NewNodeManager()
	suite.meta = meta.NewMeta(idAllocator, store, suite.nodeMgr)
	suite.broker = meta.NewMockBroker(suite.T())
	targetManager := meta.NewTargetManager(suite.broker, suite.meta)

	distManager := meta.NewDistributionManager(suite.nodeMgr)

	scheduler := task.NewMockScheduler(suite.T())

	// Initialize global assign policy factory before creating checker
	assign.InitGlobalAssignPolicyFactory(scheduler, suite.nodeMgr, distManager, suite.meta, targetManager)

	suite.checker = NewChannelChecker(suite.meta, distManager, targetManager, suite.nodeMgr, scheduler)

	suite.broker.EXPECT().GetPartitions(mock.Anything, int64(1)).Return([]int64{1}, nil).Maybe()
}

func (suite *ChannelCheckerTestSuite) TearDownTest() {
	assign.ResetGlobalAssignPolicyFactoryForTest()
	suite.kv.Close()
}

func (suite *ChannelCheckerTestSuite) setNodeAvailable(nodes ...int64) {
	for _, node := range nodes {
		nodeInfo := session.NewNodeInfo(session.ImmutableNodeInfo{
			NodeID:   node,
			Address:  "",
			Hostname: "localhost",
		})
		nodeInfo.SetLastHeartbeat(time.Now())
		suite.nodeMgr.Add(nodeInfo)
	}
}

func (suite *ChannelCheckerTestSuite) TestLoadChannel() {
	ctx := context.Background()
	checker := suite.checker
	checker.meta.PutCollection(ctx, utils.CreateTestCollection(1, 1))
	suite.meta.PutPartition(ctx, utils.CreateTestPartition(1, 1))
	checker.meta.Put(ctx, utils.CreateTestReplica(1, 1, []int64{1}))
	suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.Require().NoError(checker.meta.ReconcileNodes(ctx))

	channels := []*datapb.VchannelInfo{
		{
			CollectionID: 1,
			ChannelName:  "test-insert-channel",
		},
	}

	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, int64(1)).Return(
		channels, nil, nil)
	checker.targetMgr.UpdateCollectionNextTarget(ctx, int64(1))

	suite.nodeMgr.MarkResourceExhaustion(1, time.Hour)
	suite.Empty(checker.Check(ctx))
	suite.NotContains(checker.versionCache, int64(1))
	suite.nodeMgr.MarkResourceExhaustion(1, 0)

	tasks := checker.Check(context.TODO())
	suite.Len(tasks, 1)
	suite.EqualValues(1, tasks[0].ReplicaID())
	suite.Len(tasks[0].Actions(), 1)
	suite.IsType((*task.ChannelAction)(nil), tasks[0].Actions()[0])
	action := tasks[0].Actions()[0].(*task.ChannelAction)
	suite.Equal(task.ActionTypeGrow, action.Type())
	suite.EqualValues(1, action.Node())
	suite.EqualValues("test-insert-channel", action.ChannelName())
}

func (suite *ChannelCheckerTestSuite) TestReduceChannel() {
	ctx := context.Background()
	checker := suite.checker
	checker.meta.PutCollection(ctx, utils.CreateTestCollection(1, 1))
	checker.meta.PutPartition(ctx, utils.CreateTestPartition(1, 1))
	checker.meta.Put(ctx, utils.CreateTestReplica(1, 1, []int64{1}))

	channels := []*datapb.VchannelInfo{
		{
			CollectionID: 1,
			ChannelName:  "test-insert-channel1",
		},
	}
	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, int64(1)).Return(
		channels, nil, nil)
	checker.targetMgr.UpdateCollectionNextTarget(ctx, int64(1))
	checker.targetMgr.UpdateCollectionCurrentTarget(ctx, int64(1))

	checker.dist.ChannelDistManager.Update(1, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: 1,
			ChannelName:  "test-insert-channel1",
		},
		Node:    1,
		Version: 1,
		View: &meta.LeaderView{
			ID:      1,
			Channel: "test-insert-channel1",
			Version: 1,
			Status: &querypb.LeaderViewStatus{
				Serviceable: true,
			},
		},
	}, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: 1,
			ChannelName:  "test-insert-channel2",
		},
		Node:    1,
		Version: 1,
		View: &meta.LeaderView{
			ID:      1,
			Channel: "test-insert-channel2",
			Version: 1,
			Status: &querypb.LeaderViewStatus{
				Serviceable: true,
			},
		},
	})

	suite.setNodeAvailable(1)
	tasks := checker.Check(context.TODO())
	suite.Len(tasks, 1)
	suite.EqualValues(1, tasks[0].ReplicaID())
	suite.Len(tasks[0].Actions(), 1)
	suite.IsType((*task.ChannelAction)(nil), tasks[0].Actions()[0])
	action := tasks[0].Actions()[0].(*task.ChannelAction)
	suite.Equal(task.ActionTypeReduce, action.Type())
	suite.EqualValues(1, action.Node())
	suite.EqualValues("test-insert-channel2", action.ChannelName())
}

func (suite *ChannelCheckerTestSuite) TestRepeatedChannels() {
	ctx := context.Background()
	checker := suite.checker
	err := checker.meta.PutCollection(ctx, utils.CreateTestCollection(1, 1))
	suite.meta.PutPartition(ctx, utils.CreateTestPartition(1, 1))
	suite.NoError(err)
	err = checker.meta.Put(ctx, utils.CreateTestReplica(1, 1, []int64{1, 2}))
	suite.NoError(err)

	segments := []*datapb.SegmentInfo{
		{
			ID:            1,
			InsertChannel: "test-insert-channel",
		},
	}

	channels := []*datapb.VchannelInfo{
		{
			CollectionID: 1,
			ChannelName:  "test-insert-channel",
		},
	}
	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, int64(1)).Return(
		channels, segments, nil)
	checker.targetMgr.UpdateCollectionNextTarget(ctx, int64(1))
	checker.dist.ChannelDistManager.Update(1, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: 1,
			ChannelName:  "test-insert-channel",
		},
		Node:    1,
		Version: 1,
		View: &meta.LeaderView{
			ID:      1,
			Channel: "test-insert-channel",
			Version: 1,
			Status:  &querypb.LeaderViewStatus{Serviceable: true},
		},
	})
	checker.dist.ChannelDistManager.Update(2, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: 1,
			ChannelName:  "test-insert-channel",
		},
		Node:    2,
		Version: 2,
		View: &meta.LeaderView{
			ID:      2,
			Channel: "test-insert-channel",
			Version: 2,
			Status: &querypb.LeaderViewStatus{
				Serviceable: false,
			},
		},
	})

	// While a channel move task is still active, keep the non-serviceable
	// target delegator so it can finish syncing.
	checker.scheduler.(*task.MockScheduler).EXPECT().GetChannelTaskNum(mock.Anything).Return(1).Once()
	tasks := checker.Check(context.TODO())
	suite.Len(tasks, 0)
	suite.NotContains(checker.versionCache, int64(1))

	suite.setNodeAvailable(1, 2)

	checker.dist.ChannelDistManager.Update(2, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: 1,
			ChannelName:  "test-insert-channel",
		},
		Node:    2,
		Version: 2,
		View: &meta.LeaderView{
			ID:      2,
			Channel: "test-insert-channel",
			Version: 2,
			Status: &querypb.LeaderViewStatus{
				Serviceable: true,
			},
		},
	})

	tasks = checker.Check(context.TODO())
	suite.Len(tasks, 1)
	suite.EqualValues(1, tasks[0].ReplicaID())
	suite.Len(tasks[0].Actions(), 1)
	suite.IsType((*task.ChannelAction)(nil), tasks[0].Actions()[0])
	action := tasks[0].Actions()[0].(*task.ChannelAction)
	suite.Equal(task.ActionTypeReduce, action.Type())
	suite.EqualValues(1, action.Node())
	suite.EqualValues("test-insert-channel", action.ChannelName())
}

func (suite *ChannelCheckerTestSuite) TestReleaseDirtyChannels() {
	ctx := context.Background()
	checker := suite.checker
	err := checker.meta.PutCollection(ctx, utils.CreateTestCollection(1, 1))
	suite.meta.PutPartition(ctx, utils.CreateTestPartition(1, 1))
	suite.NoError(err)
	err = checker.meta.Put(ctx, utils.CreateTestReplica(1, 1, []int64{1}))
	suite.NoError(err)

	suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	suite.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   2,
		Address:  "localhost",
		Hostname: "localhost",
	}))

	checker.dist.ChannelDistManager.Update(1, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: 1,
			ChannelName:  "test-insert-channel",
		},
		Node:    1,
		Version: 1,
		View: &meta.LeaderView{
			ID:      1,
			Channel: "test-insert-channel",
			Version: 1,
			Status: &querypb.LeaderViewStatus{
				Serviceable: true,
			},
		},
	})
	checker.dist.ChannelDistManager.Update(2, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: 1,
			ChannelName:  "test-insert-channel",
		},
		Node:    2,
		Version: 2,
		View: &meta.LeaderView{
			ID:      2,
			Channel: "test-insert-channel",
			Version: 2,
			Status: &querypb.LeaderViewStatus{
				Serviceable: true,
			},
		},
	})

	tasks := checker.Check(context.TODO())
	suite.Len(tasks, 1)
	suite.EqualValues(-1, tasks[0].ReplicaID())
	suite.Len(tasks[0].Actions(), 1)
	suite.IsType((*task.ChannelAction)(nil), tasks[0].Actions()[0])
	action := tasks[0].Actions()[0].(*task.ChannelAction)
	suite.Equal(task.ActionTypeReduce, action.Type())
	suite.EqualValues(int64(2), action.Node())
	suite.EqualValues("test-insert-channel", action.ChannelName())
}

func TestChannelCheckerSuite(t *testing.T) {
	suite.Run(t, new(ChannelCheckerTestSuite))
}

// TestLoadChannelsSpreadAcrossSQNodes reproduces the case that a new replica gets
// all its channels at once while none of the candidate streaming query nodes
// hosts the channels' WAL (e.g. the replica lives in a resource group whose
// streaming nodes own no pchannel). Every channel task generated in one check
// round must not target the same node.
func (suite *ChannelCheckerTestSuite) TestLoadChannelsSpreadAcrossSQNodes() {
	streamingutil.SetStreamingServiceEnabled()
	defer os.Unsetenv(streamingutil.MilvusStreamingServiceEnabled)

	const channelNum = 12
	sqNodes := []int64{1051, 1053, 1054, 1056, 1057, 1058}
	walNode := int64(1007) // WAL owner, not a candidate of the replica

	// feed pchannel -> WAL node assignments, otherwise GetWALLocated blocks forever
	snmanager.ResetStreamingNodeManager()
	b := mock_balancer.NewMockBalancer(suite.T())
	b.EXPECT().WatchChannelAssignments(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, cb balancer.WatchChannelAssignmentsCallback) error {
		relations := make([]types.PChannelInfoAssigned, 0, channelNum)
		for i := 0; i < channelNum; i++ {
			relations = append(relations, types.PChannelInfoAssigned{
				Channel: types.PChannelInfo{Name: fmt.Sprintf("pchannel%d", i), Term: 1},
				Node:    types.StreamingNodeInfo{ServerID: walNode, Address: "localhost:1"},
			})
		}
		cb(balancer.WatchChannelAssignmentsCallbackParam{
			Version:            typeutil.VersionInt64Pair{Global: 1, Local: 1},
			CChannelAssignment: &streamingpb.CChannelAssignment{Meta: &streamingpb.CChannelMeta{Pchannel: "pchannel0"}},
			Relations:          relations,
		})
		<-ctx.Done()
		return context.Cause(ctx)
	}).Maybe()
	// register the candidates (and the WAL owner) as streaming query nodes
	streamingNodes := make(map[int64]*types.StreamingNodeInfoWithResourceGroup)
	for _, node := range append([]int64{walNode}, sqNodes...) {
		streamingNodes[node] = &types.StreamingNodeInfoWithResourceGroup{
			StreamingNodeInfo: types.StreamingNodeInfo{ServerID: node, Address: "localhost:1"},
		}
	}
	b.EXPECT().GetAllStreamingNodes(mock.Anything).Return(streamingNodes, nil).Maybe()
	b.EXPECT().GetAvailableStreamingNodes(mock.Anything).Return(streamingNodes, nil).Maybe()
	b.EXPECT().Close().Return().Maybe()
	balance.Register(b)

	ctx := context.Background()
	checker := suite.checker
	checker.scheduler.(*task.MockScheduler).EXPECT().GetChannelTaskDelta(mock.Anything, mock.Anything).Return(0).Maybe()
	checker.meta.PutCollection(ctx, utils.CreateTestCollection(1, 1))
	suite.meta.PutPartition(ctx, utils.CreateTestPartition(1, 1))
	checker.meta.Put(ctx, meta.NewReplica(&querypb.Replica{
		ID:            1,
		CollectionID:  1,
		ResourceGroup: meta.DefaultResourceGroupName,
		RwSqNodes:     sqNodes,
	}))
	suite.setNodeAvailable(sqNodes...)

	channels := make([]*datapb.VchannelInfo, 0, channelNum)
	for i := 0; i < channelNum; i++ {
		channels = append(channels, &datapb.VchannelInfo{
			CollectionID: 1,
			ChannelName:  fmt.Sprintf("pchannel%d_1v0", i),
		})
	}
	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, int64(1)).Return(channels, nil, nil)
	checker.targetMgr.UpdateCollectionNextTarget(ctx, int64(1))

	tasks := checker.Check(ctx)
	suite.Len(tasks, channelNum)
	perNode := make(map[int64]int)
	for _, t := range tasks {
		suite.Len(t.Actions(), 1)
		action := t.Actions()[0].(*task.ChannelAction)
		suite.Equal(task.ActionTypeGrow, action.Type())
		perNode[action.Node()]++
	}
	suite.Len(perNode, len(sqNodes), "channels should be spread over all sq nodes, got %v", perNode)
	for node, cnt := range perNode {
		suite.Equal(channelNum/len(sqNodes), cnt, "node %d got %d channels, distribution %v", node, cnt, perNode)
	}
}

func TestChannelChecker_CleanStuckUnserviceableRedundantChannel(t *testing.T) {
	paramtable.Init()

	type fakeChannelScheduler struct{ task.Scheduler }

	const (
		collectionID = int64(1)
		replicaID    = int64(101)
		channelName  = "test-insert-channel"
	)

	makeChannel := func(node, version int64, serviceable bool) *meta.DmChannel {
		return &meta.DmChannel{
			VchannelInfo: &datapb.VchannelInfo{
				CollectionID: collectionID,
				ChannelName:  channelName,
			},
			Node:    node,
			Version: version,
			View: &meta.LeaderView{
				ID:           node,
				CollectionID: collectionID,
				Channel:      channelName,
				Version:      version,
				Status:       &querypb.LeaderViewStatus{Serviceable: serviceable},
			},
		}
	}

	newCheckerFixture := func(sched task.Scheduler) (*ChannelChecker, *meta.Replica, func()) {
		metaInstance := &meta.Meta{
			CollectionManager: meta.NewCollectionManager(nil),
			ReplicaManager:    meta.NewReplicaManager(nil, nil),
		}
		targetMgr := meta.NewTargetManager(nil, nil)
		nodeMgr := session.NewNodeManager()
		for _, nodeID := range []int64{1, 2} {
			nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
				NodeID:   nodeID,
				Address:  "localhost",
				Hostname: "localhost",
			}))
		}
		dist := meta.NewDistributionManager(nodeMgr)

		assign.ResetGlobalAssignPolicyFactoryForTest()
		assign.InitGlobalAssignPolicyFactory(sched, nodeMgr, dist, metaInstance, targetMgr)

		checker := NewChannelChecker(metaInstance, dist, targetMgr, nodeMgr, sched)
		replica := meta.NewReplica(&querypb.Replica{
			ID:           replicaID,
			CollectionID: collectionID,
			Nodes:        []int64{1, 2},
		})
		targetChannels := map[string]*meta.DmChannel{
			channelName: makeChannel(0, 0, true),
		}

		mockGetAll := mockey.Mock((*meta.CollectionManager).GetAll).Return([]int64{collectionID}).Build()
		mockGetCollection := mockey.Mock((*meta.CollectionManager).GetCollection).Return(&meta.Collection{
			CollectionLoadInfo: &querypb.CollectionLoadInfo{
				CollectionID: collectionID,
				Status:       querypb.LoadStatus_Loaded,
			},
		}).Build()
		mockGetByCollection := mockey.Mock((*meta.ReplicaManager).GetByCollection).Return([]*meta.Replica{replica}).Build()
		mockGetReplica := mockey.Mock((*meta.ReplicaManager).Get).Return(replica).Build()
		mockGetByCollAndNode := mockey.Mock((*meta.ReplicaManager).GetByCollectionAndNode).Return(replica).Build()
		mockNextTargetExist := mockey.Mock((*meta.TargetManager).IsNextTargetExist).Return(true).Build()
		mockTargetVersion := mockey.Mock((*meta.TargetManager).GetCollectionTargetVersion).Return(int64(1)).Build()
		mockGetDmChannels := mockey.Mock((*meta.TargetManager).GetDmChannelsByCollection).Return(targetChannels).Build()

		cleanup := func() {
			mockGetDmChannels.UnPatch()
			mockTargetVersion.UnPatch()
			mockNextTargetExist.UnPatch()
			mockGetByCollAndNode.UnPatch()
			mockGetReplica.UnPatch()
			mockGetByCollection.UnPatch()
			mockGetCollection.UnPatch()
			mockGetAll.UnPatch()
		}
		return checker, replica, cleanup
	}

	t.Run("DeferredWhileTaskActiveThenCleanedAfterTaskExits", func(t *testing.T) {
		ctx := context.Background()
		sched := &fakeChannelScheduler{}
		checker, replica, cleanup := newCheckerFixture(sched)
		defer cleanup()

		// Node 1 holds the healthy serviceable leader; node 2 holds a higher-version
		// non-serviceable redundant delegator from a channel move.
		checker.dist.ChannelDistManager.Update(1, makeChannel(1, 1, true))
		checker.dist.ChannelDistManager.Update(2, makeChannel(2, 2, false))

		matchingTask, err := task.NewChannelTask(
			ctx, time.Minute, utils.BalanceChecker, collectionID, replica,
			task.NewChannelAction(2, task.ActionTypeGrow, channelName),
			task.NewChannelAction(1, task.ActionTypeReduce, channelName),
		)
		assert.NoError(t, err)
		otherReplica := meta.NewReplica(&querypb.Replica{ID: replicaID + 1, CollectionID: collectionID, Nodes: []int64{1, 2}})
		otherTask, err := task.NewChannelTask(
			ctx, time.Minute, utils.BalanceChecker, collectionID, otherReplica,
			task.NewChannelAction(2, task.ActionTypeGrow, channelName),
		)
		assert.NoError(t, err)

		activeTasks := []task.Task{matchingTask, otherTask}
		mockGetChannelTaskNum := mockey.Mock((*fakeChannelScheduler).GetChannelTaskNum).To(
			func(_ *fakeChannelScheduler, filters ...task.TaskFilter) int {
				count := 0
				for _, tk := range activeTasks {
					matched := true
					for _, f := range filters {
						if !f(tk) {
							matched = false
							break
						}
					}
					if matched {
						count++
					}
				}
				return count
			}).Build()
		defer mockGetChannelTaskNum.UnPatch()

		// Step 1: while the move task is active, do not clean node 2 and do not
		// populate versionCache so subsequent ticks re-check after timeout.
		tasks := checker.Check(ctx)
		assert.Empty(t, tasks)
		assert.NotContains(t, checker.versionCache, collectionID)

		// Step 2: once the move task times out and exits the scheduler (leaving only
		// an unrelated replica's task), the very next Check emits a high-priority
		// Reduce task for node 2 even without any ChannelDistManager version change.
		activeTasks = []task.Task{otherTask}
		tasks = checker.Check(ctx)
		assert.Len(t, tasks, 1)
		assert.Equal(t, replicaID, tasks[0].ReplicaID())
		assert.Equal(t, task.TaskPriorityHigh, tasks[0].Priority())
		assert.Equal(t, "redundancies of channel", tasks[0].GetReason())
		assert.Len(t, tasks[0].Actions(), 1)
		action := tasks[0].Actions()[0].(*task.ChannelAction)
		assert.Equal(t, task.ActionTypeReduce, action.Type())
		assert.Equal(t, int64(2), action.Node())
		assert.Equal(t, channelName, action.ChannelName())
	})

	t.Run("NeverReducesWhenNoServiceableLeaderExists", func(t *testing.T) {
		ctx := context.Background()
		sched := &fakeChannelScheduler{}
		checker, _, cleanup := newCheckerFixture(sched)
		defer cleanup()

		// Both copies are non-serviceable: node 2 (v2) is selected as leader,
		// so only older node 1 (v1 < v2) is reduced and node 2 is preserved.
		checker.dist.ChannelDistManager.Update(1, makeChannel(1, 1, false))
		checker.dist.ChannelDistManager.Update(2, makeChannel(2, 2, false))

		getChannelTaskNumCalled := false
		mockGetChannelTaskNum := mockey.Mock((*fakeChannelScheduler).GetChannelTaskNum).To(
			func(_ *fakeChannelScheduler, _ ...task.TaskFilter) int {
				getChannelTaskNumCalled = true
				return 0
			}).Build()
		defer mockGetChannelTaskNum.UnPatch()

		tasks := checker.Check(ctx)
		assert.False(t, getChannelTaskNumCalled)
		assert.Len(t, tasks, 1)
		action := tasks[0].Actions()[0].(*task.ChannelAction)
		assert.Equal(t, task.ActionTypeReduce, action.Type())
		assert.Equal(t, int64(1), action.Node())
	})

	t.Run("NilSchedulerDefersCleanupSafely", func(t *testing.T) {
		ctx := context.Background()
		checker, _, cleanup := newCheckerFixture(nil)
		defer cleanup()

		checker.dist.ChannelDistManager.Update(1, makeChannel(1, 1, true))
		checker.dist.ChannelDistManager.Update(2, makeChannel(2, 2, false))

		tasks := checker.Check(ctx)
		assert.Empty(t, tasks)
		assert.NotContains(t, checker.versionCache, collectionID)
	})
}
