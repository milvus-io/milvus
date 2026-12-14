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

package observers

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	io_prometheus_client "github.com/prometheus/client_model/go"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	. "github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/querycoordv2/utils"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type TargetObserverSuite struct {
	suite.Suite

	kv kv.MetaKv
	// dependency
	meta      *meta.Meta
	targetMgr *meta.TargetManager
	distMgr   *meta.DistributionManager
	broker    *meta.MockBroker
	cluster   *session.MockCluster

	observer *TargetObserver

	collectionID       int64
	partitionID        int64
	nextTargetSegments []*datapb.SegmentInfo
	nextTargetChannels []*datapb.VchannelInfo
	ctx                context.Context
}

func (suite *TargetObserverSuite) SetupSuite() {
	paramtable.Init()
	paramtable.Get().Save(Params.QueryCoordCfg.UpdateNextTargetInterval.Key, "3")
}

func (suite *TargetObserverSuite) SetupTest() {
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
	suite.ctx = context.Background()

	// meta
	nodeMgr := session.NewNodeManager()
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID: 1,
	}))
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID: 2,
	}))
	store := querycoord.NewCatalog(suite.kv)
	idAllocator := RandomIncrementIDAllocator()
	suite.meta = meta.NewMeta(idAllocator, store, nodeMgr)

	suite.broker = meta.NewMockBroker(suite.T())
	suite.targetMgr = meta.NewTargetManager(suite.broker, suite.meta)
	suite.distMgr = meta.NewDistributionManager(nodeMgr)
	suite.cluster = session.NewMockCluster(suite.T())
	suite.observer = NewTargetObserver(suite.meta, suite.targetMgr, suite.distMgr, suite.broker, suite.cluster, nodeMgr)
	suite.collectionID = int64(1000)
	suite.partitionID = int64(100)

	testCollection := utils.CreateTestCollection(suite.collectionID, 1)
	testCollection.Status = querypb.LoadStatus_Loaded
	err = suite.meta.PutCollection(suite.ctx, testCollection)
	suite.NoError(err)
	err = suite.meta.PutPartition(suite.ctx, utils.CreateTestPartition(suite.collectionID, suite.partitionID))
	suite.NoError(err)
	replicas, err := suite.meta.Spawn(suite.ctx, suite.collectionID, map[string]int{meta.DefaultResourceGroupName: 1}, nil, commonpb.LoadPriority_LOW)
	suite.NoError(err)
	replicas[0].AddRWNode(2)
	err = suite.meta.Put(suite.ctx, replicas...)
	suite.NoError(err)

	suite.nextTargetChannels = []*datapb.VchannelInfo{
		{
			CollectionID: suite.collectionID,
			ChannelName:  "channel-1",
			DeleteCheckpoint: &msgpb.MsgPosition{
				Timestamp: 200,
			},
		},
		{
			CollectionID: suite.collectionID,
			ChannelName:  "channel-2",
			DeleteCheckpoint: &msgpb.MsgPosition{
				Timestamp: 200,
			},
		},
	}

	suite.nextTargetSegments = []*datapb.SegmentInfo{
		{
			ID:            11,
			PartitionID:   suite.partitionID,
			InsertChannel: "channel-1",
		},
		{
			ID:            12,
			PartitionID:   suite.partitionID,
			InsertChannel: "channel-2",
		},
	}

	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, mock.Anything).Return(suite.nextTargetChannels, suite.nextTargetSegments, nil)
	suite.broker.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	suite.broker.EXPECT().ListIndexesWithVersion(mock.Anything, mock.Anything).Return(nil, 1, nil).Maybe()
	suite.cluster.EXPECT().SyncDistribution(mock.Anything, mock.Anything, mock.Anything).Return(merr.Success(), nil).Maybe()
	suite.observer.Start()
}

// TestInitialLoad_ShouldNotUpdateCurrentTarget verifies that when CurrentTarget is empty,
// it should NOT be updated even when NextTarget is ready and all nodes have loaded the data.
// This is a critical safety mechanism to ensure the system doesn't expose incomplete data.
func (suite *TargetObserverSuite) TestInitialLoad_ShouldNotUpdateCurrentTarget() {
	ctx := suite.ctx

	// Wait for observer to automatically update NextTarget with initial 2 segments
	suite.Eventually(func() bool {
		return len(suite.targetMgr.GetSealedSegmentsByCollection(ctx, suite.collectionID, meta.NextTarget)) == 2 &&
			len(suite.targetMgr.GetDmChannelsByCollection(ctx, suite.collectionID, meta.NextTarget)) == 2
	}, 5*time.Second, 1*time.Second)

	// Simulate distributed environment: Node 2 has loaded all channels and segments
	suite.distMgr.ChannelDistManager.Update(2, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: suite.collectionID,
			ChannelName:  "channel-1",
		},
		Node: 2,
		View: &meta.LeaderView{
			ID:           2,
			CollectionID: suite.collectionID,
			Channel:      "channel-1",
			Segments: map[int64]*querypb.SegmentDist{
				11: {NodeID: 2},
			},
		},
	}, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: suite.collectionID,
			ChannelName:  "channel-2",
		},
		Node: 2,
		View: &meta.LeaderView{
			ID:           2,
			CollectionID: suite.collectionID,
			Channel:      "channel-2",
			Segments: map[int64]*querypb.SegmentDist{
				12: {NodeID: 2},
			},
		},
	})

	// Key verification: CurrentTarget should remain empty even though NextTarget is ready
	// This ensures we don't expose data before explicitly updating CurrentTarget
	suite.Eventually(func() bool {
		return len(suite.targetMgr.GetDmChannelsByCollection(ctx, suite.collectionID, meta.CurrentTarget)) == 0
	}, 3*time.Second, 1*time.Second)

	// Verify all expected broker calls were made
	suite.broker.AssertExpectations(suite.T())
}

// TestIncrementalUpdate_WithNewSegment verifies that when CurrentTarget is not empty,
// the observer can automatically detect and update to include new segments.
// This simulates a real-world scenario where data is continuously ingested.
func (suite *TargetObserverSuite) TestIncrementalUpdate_WithNewSegment() {
	ctx := suite.ctx

	// Wait for initial load: 2 segments in NextTarget
	suite.Eventually(func() bool {
		return len(suite.targetMgr.GetSealedSegmentsByCollection(ctx, suite.collectionID, meta.NextTarget)) == 2 &&
			len(suite.targetMgr.GetDmChannelsByCollection(ctx, suite.collectionID, meta.NextTarget)) == 2
	}, 5*time.Second, 1*time.Second)

	// Add initial segment distribution for CheckSegmentDataReady
	suite.distMgr.SegmentDistManager.Update(2,
		&meta.Segment{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            11,
				CollectionID:  suite.collectionID,
				PartitionID:   suite.partitionID,
				InsertChannel: "channel-1",
			},
			Node: 2,
		},
		&meta.Segment{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            12,
				CollectionID:  suite.collectionID,
				PartitionID:   suite.partitionID,
				InsertChannel: "channel-2",
			},
			Node: 2,
		},
	)

	// Manually set CurrentTarget to non-empty (simulating previous successful load)
	// This is the precondition for incremental updates to work
	suite.targetMgr.UpdateCollectionCurrentTarget(ctx, suite.collectionID)

	// Clear previous mock expectations and prepare for new segment
	suite.broker.AssertExpectations(suite.T())
	suite.broker.ExpectedCalls = suite.broker.ExpectedCalls[:0]

	// Simulate new data arrival: Add segment 13 to the segment list
	suite.nextTargetSegments = append(suite.nextTargetSegments, &datapb.SegmentInfo{
		ID:            13,
		PartitionID:   suite.partitionID,
		InsertChannel: "channel-1",
	})

	// Setup mocks for the new segment discovery phase
	// These mocks will be used by the background goroutine when it polls for updates
	suite.broker.EXPECT().
		GetRecoveryInfoV2(mock.Anything, mock.Anything).
		Return(suite.nextTargetChannels, suite.nextTargetSegments, nil)
	suite.broker.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	suite.broker.EXPECT().ListIndexesWithVersion(mock.Anything, mock.Anything).Return(nil, 1, nil).Maybe()

	// Manually trigger update so the observer discovers the new segment immediately
	// instead of waiting for the background ticker (default interval 10s, which would
	// make Eventually flaky when timeout < ticker interval).
	ready, err := suite.observer.UpdateNextTarget(suite.collectionID)
	suite.NoError(err)

	// Verify the observer picked up segment 13 in NextTarget
	suite.Eventually(func() bool {
		return len(suite.targetMgr.GetSealedSegmentsByCollection(ctx, suite.collectionID, meta.NextTarget)) == 3 &&
			len(suite.targetMgr.GetDmChannelsByCollection(ctx, suite.collectionID, meta.NextTarget)) == 2
	}, 7*time.Second, 1*time.Second)
	suite.broker.AssertExpectations(suite.T())

	// Simulate nodes loading the new segment 13
	suite.distMgr.ChannelDistManager.Update(2, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: suite.collectionID,
			ChannelName:  "channel-1",
		},
		Node: 2,
		View: &meta.LeaderView{
			ID:           2,
			CollectionID: suite.collectionID,
			Channel:      "channel-1",
			Segments: map[int64]*querypb.SegmentDist{
				11: {NodeID: 2},
				13: {NodeID: 2}, // New segment loaded
			},
		},
	}, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: suite.collectionID,
			ChannelName:  "channel-2",
		},
		Node: 2,
		View: &meta.LeaderView{
			ID:           2,
			CollectionID: suite.collectionID,
			Channel:      "channel-2",
			Segments: map[int64]*querypb.SegmentDist{
				12: {NodeID: 2},
			},
		},
	})
	// Add segments to SegmentDistManager for CheckSegmentDataReady
	suite.distMgr.SegmentDistManager.Update(2,
		&meta.Segment{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            11,
				CollectionID:  suite.collectionID,
				PartitionID:   suite.partitionID,
				InsertChannel: "channel-1",
			},
			Node: 2,
		},
		&meta.Segment{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            12,
				CollectionID:  suite.collectionID,
				PartitionID:   suite.partitionID,
				InsertChannel: "channel-2",
			},
			Node: 2,
		},
		&meta.Segment{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            13,
				CollectionID:  suite.collectionID,
				PartitionID:   suite.partitionID,
				InsertChannel: "channel-1",
			},
			Node: 2,
		},
	)

	suite.cluster.EXPECT().SyncDistribution(mock.Anything, mock.Anything, mock.Anything).Return(merr.Success(), nil).Maybe()

	// Verify that CurrentTarget is updated to include all 3 segments
	// Since CurrentTarget is not empty, the update should proceed successfully
	suite.Eventually(func() bool {
		isReady := false
		select {
		case <-ready:
			isReady = true
		default:
		}
		return isReady &&
			len(suite.targetMgr.GetSealedSegmentsByCollection(ctx, suite.collectionID, meta.CurrentTarget)) == 3 &&
			len(suite.targetMgr.GetDmChannelsByCollection(ctx, suite.collectionID, meta.CurrentTarget)) == 2
	}, 7*time.Second, 1*time.Second)

	// Verify sync action contains correct checkpoint information
	ch1View := suite.distMgr.ChannelDistManager.GetByFilter(meta.WithChannelName2Channel("channel-1"))[0].View
	action := suite.observer.genSyncAction(ctx, ch1View, 100)
	suite.Equal(action.GetDeleteCP().Timestamp, uint64(200))
}

func (suite *TargetObserverSuite) TestTriggerRelease() {
	ctx := suite.ctx
	// Manually update next target
	_, err := suite.observer.UpdateNextTarget(suite.collectionID)
	suite.NoError(err)

	// manually release partition
	partitions := suite.meta.GetPartitionsByCollection(ctx, suite.collectionID)
	partitionIDs := lo.Map(partitions, func(partition *meta.Partition, _ int) int64 { return partition.PartitionID })
	suite.observer.ReleasePartition(suite.collectionID, partitionIDs[0])

	// manually release collection
	suite.observer.ReleaseCollection(suite.collectionID)
}

func (suite *TargetObserverSuite) TearDownTest() {
	suite.kv.Close()
	suite.observer.Stop()
}

type TargetObserverCheckSuite struct {
	suite.Suite

	kv kv.MetaKv
	// dependency
	meta      *meta.Meta
	targetMgr *meta.TargetManager
	distMgr   *meta.DistributionManager
	broker    *meta.MockBroker
	cluster   *session.MockCluster

	observer *TargetObserver

	collectionID int64
	partitionID  int64
	ctx          context.Context
}

func (suite *TargetObserverCheckSuite) SetupSuite() {
	paramtable.Init()
}

func (suite *TargetObserverCheckSuite) SetupTest() {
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
	suite.ctx = context.Background()

	// meta
	store := querycoord.NewCatalog(suite.kv)
	idAllocator := RandomIncrementIDAllocator()
	nodeMgr := session.NewNodeManager()
	suite.meta = meta.NewMeta(idAllocator, store, nodeMgr)

	suite.broker = meta.NewMockBroker(suite.T())
	suite.targetMgr = meta.NewTargetManager(suite.broker, suite.meta)
	suite.distMgr = meta.NewDistributionManager(nodeMgr)
	suite.cluster = session.NewMockCluster(suite.T())
	suite.observer = NewTargetObserver(
		suite.meta,
		suite.targetMgr,
		suite.distMgr,
		suite.broker,
		suite.cluster,
		nodeMgr,
	)
	suite.collectionID = int64(1000)
	suite.partitionID = int64(100)

	err = suite.meta.PutCollection(suite.ctx, utils.CreateTestCollection(suite.collectionID, 1))
	suite.NoError(err)
	err = suite.meta.PutPartition(suite.ctx, utils.CreateTestPartition(suite.collectionID, suite.partitionID))
	suite.NoError(err)
	replicas, err := suite.meta.Spawn(suite.ctx, suite.collectionID, map[string]int{meta.DefaultResourceGroupName: 1}, nil, commonpb.LoadPriority_LOW)
	suite.NoError(err)
	replicas[0].AddRWNode(2)
	err = suite.meta.Put(suite.ctx, replicas...)
	suite.NoError(err)
}

func (s *TargetObserverCheckSuite) TestCheck() {
	r := s.observer.Check(context.Background(), s.collectionID, common.AllPartitionsID)
	s.False(r)
	s.False(s.observer.loadedDispatcher.tasks.Contain(s.collectionID))
	s.True(s.observer.loadingDispatcher.tasks.Contain(s.collectionID))
}

// TestShouldUpdateCurrentTarget_EmptyNextTarget tests when next target is empty
func TestShouldUpdateCurrentTarget_EmptyNextTarget(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	collectionID := int64(1000)

	nodeMgr := session.NewNodeManager()
	targetMgr := meta.NewMockTargetManager(t)
	distMgr := meta.NewDistributionManager(nodeMgr)
	broker := meta.NewMockBroker(t)
	cluster := session.NewMockCluster(t)

	// Use a minimal meta without CollectionManager since we only test targetMgr behavior
	metaInstance := &meta.Meta{
		CollectionManager: meta.NewCollectionManager(nil),
	}

	observer := NewTargetObserver(metaInstance, targetMgr, distMgr, broker, cluster, nodeMgr)

	// Return empty channels to simulate empty next target
	targetMgr.EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.NextTarget).Return(map[string]*meta.DmChannel{}).Maybe()
	targetMgr.EXPECT().GetSealedSegmentsByCollection(mock.Anything, collectionID, meta.NextTarget).Return(map[int64]*datapb.SegmentInfo{}).Maybe()

	result := observer.shouldUpdateCurrentTarget(ctx, collectionID, utils.NewSegmentDataChecker(observer.distMgr))
	assert.False(t, result)
}

func TestInitWaitsForCollectionLock(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	collectionID := int64(1000)

	nodeMgr := session.NewNodeManager()
	targetMgr := meta.NewMockTargetManager(t)
	metaInstance := &meta.Meta{
		CollectionManager: meta.NewCollectionManager(nil),
	}
	observer := NewTargetObserver(metaInstance, targetMgr, meta.NewDistributionManager(nodeMgr),
		meta.NewMockBroker(t), session.NewMockCluster(t), nodeMgr)
	defer observer.Stop()

	// init() starts by looking at the next target. The collection is not in meta, so the check()
	// that follows returns right away.
	started := make(chan struct{}, 1)
	targetMgr.EXPECT().IsNextTargetExist(mock.Anything, collectionID).RunAndReturn(func(context.Context, int64) bool {
		select {
		case started <- struct{}{}:
		default:
		}
		return true
	})

	// A check() of the collection holds the lock: init() must not touch the targets meanwhile.
	observer.keylocks.Lock(collectionID)
	done := make(chan struct{})
	go func() {
		observer.init(ctx, collectionID)
		close(done)
	}()
	select {
	case <-started:
		t.Fatal("init() updated the targets while the collection lock was held")
	case <-time.After(200 * time.Millisecond):
	}

	observer.keylocks.Unlock(collectionID)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("init() did not finish after the lock was released")
	}
	assert.Len(t, started, 1)
}

func TestPublishIndexDefinitionsWithoutTargetChange(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	const collectionID int64 = 1000
	nodeMgr := session.NewNodeManager()
	dist := meta.NewDistributionManager(nodeMgr)
	catalog := mocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().SaveReplica(mock.Anything, mock.Anything).Return(nil)
	replicas := meta.NewReplicaManager(nil, catalog)
	replica := meta.NewReplica(&querypb.Replica{ID: 10, CollectionID: collectionID, Nodes: []int64{1, 2}})
	if !assert.NoError(t, replicas.Put(ctx, replica)) {
		return
	}
	broker := meta.NewMockBroker(t)
	cluster := session.NewMockCluster(t)
	ob := NewTargetObserver(&meta.Meta{CollectionManager: meta.NewCollectionManager(nil), ReplicaManager: replicas},
		meta.NewMockTargetManager(t), dist, broker, cluster, nodeMgr)
	assert.False(t, ob.publishIndexDefinitions(ctx, collectionID))

	infos := []*indexpb.IndexInfo{{CollectionID: collectionID, IndexID: 101}}
	broker.EXPECT().ListIndexesWithVersion(mock.Anything, collectionID).Return(infos, 20, nil).Twice()
	for _, nodeID := range []int64{1, 2} {
		nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: nodeID}))
		dist.ChannelDistManager.Update(nodeID, &meta.DmChannel{
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "ch"},
			Node:         nodeID, View: &meta.LeaderView{ID: nodeID, CollectionID: collectionID, Channel: "ch"},
		})
	}
	match := mock.MatchedBy(func(req *querypb.SyncDistributionRequest) bool {
		return len(req.GetActions()) == 1 && req.GetActions()[0].GetType() == querypb.SyncType_UpdateIndexMeta &&
			req.GetLoadMeta().GetIndexInfoVersion() == 20 && len(req.GetIndexInfoList()) == 1 &&
			req.GetIndexInfoList()[0].GetIndexID() == 101
	})
	cluster.EXPECT().SyncDistribution(mock.Anything, int64(1), match).Return(merr.Success(), nil).Twice()
	cluster.EXPECT().SyncDistribution(mock.Anything, int64(2), match).Return(nil, context.DeadlineExceeded).Once()
	assert.False(t, ob.publishIndexDefinitions(ctx, collectionID))
	cluster.EXPECT().SyncDistribution(mock.Anything, int64(2), match).Return(merr.Success(), nil).Once()
	assert.True(t, ob.publishIndexDefinitions(ctx, collectionID))
}

// TestShouldUpdateCurrentTarget_ReplicaReadiness tests the replica-based readiness check
func TestShouldUpdateCurrentTarget_ReplicaReadiness(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	collectionID := int64(1000)

	nodeMgr := session.NewNodeManager()
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 1}))
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 2}))

	targetMgr := meta.NewMockTargetManager(t)
	distMgr := meta.NewDistributionManager(nodeMgr)
	broker := meta.NewMockBroker(t)
	cluster := session.NewMockCluster(t)

	// Create mock replicas
	replica1 := meta.NewMockReplica(t)
	replica1.EXPECT().GetID().Return(int64(1)).Maybe()
	replica1.EXPECT().GetCollectionID().Return(collectionID).Maybe()
	replica1.EXPECT().GetNodes().Return([]int64{1}).Maybe()
	replica1.EXPECT().Contains(int64(1)).Return(true).Maybe()
	replica1.EXPECT().Contains(int64(2)).Return(false).Maybe()

	replica2 := meta.NewMockReplica(t)
	replica2.EXPECT().GetID().Return(int64(2)).Maybe()
	replica2.EXPECT().GetCollectionID().Return(collectionID).Maybe()
	replica2.EXPECT().GetNodes().Return([]int64{2}).Maybe()
	replica2.EXPECT().Contains(int64(1)).Return(false).Maybe()
	replica2.EXPECT().Contains(int64(2)).Return(true).Maybe()

	// Create mock ReplicaManager
	replicaMgr := meta.NewReplicaManager(nil, nil)

	metaInstance := &meta.Meta{
		CollectionManager: meta.NewCollectionManager(nil),
		ReplicaManager:    replicaMgr,
	}

	observer := NewTargetObserver(metaInstance, targetMgr, distMgr, broker, cluster, nodeMgr)

	// Setup mock expectations
	channelNames := map[string]*meta.DmChannel{
		"channel-1": {
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "channel-1"},
		},
		"channel-2": {
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "channel-2"},
		},
	}
	newVersion := int64(100)

	targetMgr.EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.NextTarget).Return(channelNames).Maybe()
	targetMgr.EXPECT().GetCollectionTargetVersion(mock.Anything, collectionID, meta.NextTarget).Return(newVersion).Maybe()
	targetMgr.EXPECT().GetSealedSegmentsByCollection(mock.Anything, collectionID, meta.NextTarget).Return(map[int64]*datapb.SegmentInfo{}).Maybe()
	broker.EXPECT().DescribeCollection(mock.Anything, collectionID).Return(&milvuspb.DescribeCollectionResponse{}, nil).Maybe()
	broker.EXPECT().ListIndexesWithVersion(mock.Anything, mock.Anything).Return(nil, 1, nil).Maybe()
	cluster.EXPECT().SyncDistribution(mock.Anything, mock.Anything, mock.Anything).Return(merr.Success(), nil).Maybe()

	// Test case: replica1 (node1) has both channels ready
	distMgr.ChannelDistManager.Update(1, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  "channel-1",
		},
		Node: 1,
		View: &meta.LeaderView{
			ID:            1,
			CollectionID:  collectionID,
			Channel:       "channel-1",
			TargetVersion: newVersion,
			Segments: map[int64]*querypb.SegmentDist{
				11: {NodeID: 1},
			},
		},
	}, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  "channel-2",
		},
		Node: 1,
		View: &meta.LeaderView{
			ID:            1,
			CollectionID:  collectionID,
			Channel:       "channel-2",
			TargetVersion: newVersion,
			Segments: map[int64]*querypb.SegmentDist{
				12: {NodeID: 1},
			},
		},
	})

	// replica2 (node2) only has channel-1, missing channel-2
	// This simulates the "replica lack of nodes" scenario
	distMgr.ChannelDistManager.Update(2, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  "channel-1",
		},
		Node: 2,
		View: &meta.LeaderView{
			ID:            2,
			CollectionID:  collectionID,
			Channel:       "channel-1",
			TargetVersion: newVersion,
			Segments: map[int64]*querypb.SegmentDist{
				11: {NodeID: 2},
			},
		},
	})

	// With new implementation:
	// - replica1 is ready (has both channels)
	// - replica2 is NOT ready (missing channel-2)
	// Since ReplicaManager.GetByCollection returns empty (no replicas in the mock manager),
	// readyDelegatorsInCollection will be empty, and shouldUpdateCurrentTarget returns false.
	result := observer.shouldUpdateCurrentTarget(ctx, collectionID, utils.NewSegmentDataChecker(observer.distMgr))
	assert.False(t, result)
}

// TestShouldUpdateCurrentTarget_OnlyReadyDelegatorsSynced verifies that only ready delegators
// are included in the sync operation. This test specifically validates the fix for the bug where
// all delegators (including non-ready ones) were being added to readyDelegatorsInReplica.
func TestShouldUpdateCurrentTarget_OnlyReadyDelegatorsSynced(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	collectionID := int64(1000)
	newVersion := int64(100)
	schemaBarrierTs := uint64(200)
	schema := &schemapb.CollectionSchema{Version: 1}

	nodeMgr := session.NewNodeManager()
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 1}))
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 2}))

	targetMgr := meta.NewMockTargetManager(t)
	distMgr := meta.NewDistributionManager(nodeMgr)
	broker := meta.NewMockBroker(t)
	cluster := session.NewMockCluster(t)

	// Create a real replica with node 1 and node 2
	replica := meta.NewReplica(&querypb.Replica{
		ID:            1,
		CollectionID:  collectionID,
		ResourceGroup: meta.DefaultResourceGroupName,
		Nodes:         []int64{1, 2},
	})

	// Create mock catalog for ReplicaManager
	mockCatalog := mocks.NewQueryCoordCatalog(t)
	mockCatalog.EXPECT().SaveReplica(mock.Anything, mock.Anything).Return(nil).Maybe()

	// Create real ReplicaManager with mock catalog and put the replica into it
	replicaMgr := meta.NewReplicaManager(nil, mockCatalog)
	err := replicaMgr.Put(ctx, replica)
	assert.NoError(t, err)

	metaInstance := &meta.Meta{
		CollectionManager: meta.NewCollectionManager(nil),
		ReplicaManager:    replicaMgr,
	}

	observer := NewTargetObserver(metaInstance, targetMgr, distMgr, broker, cluster, nodeMgr)

	// Setup target manager expectations
	channelNames := map[string]*meta.DmChannel{
		"channel-1": {
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "channel-1"},
		},
	}

	// Define a segment that exists in target but only node 1 has it loaded
	segmentID := int64(100)
	targetSegments := map[int64]*datapb.SegmentInfo{
		segmentID: {ID: segmentID, CollectionID: collectionID, InsertChannel: "channel-1"},
	}

	targetMgr.EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.NextTarget).Return(channelNames).Maybe()
	targetMgr.EXPECT().GetCollectionTargetVersion(mock.Anything, collectionID, meta.NextTarget).Return(newVersion).Maybe()
	// Return a segment in target - this will be checked by CheckDelegatorDataReady
	targetMgr.EXPECT().GetSealedSegmentsByChannel(mock.Anything, collectionID, "channel-1", mock.Anything).Return(targetSegments).Maybe()
	targetMgr.EXPECT().GetGrowingSegmentsByChannel(mock.Anything, collectionID, "channel-1", mock.Anything).Return(nil).Maybe()
	targetMgr.EXPECT().GetDroppedSegmentsByChannel(mock.Anything, collectionID, "channel-1", mock.Anything).Return(nil).Maybe()
	targetMgr.EXPECT().GetDmChannel(mock.Anything, collectionID, "channel-1", mock.Anything).Return(nil).Maybe()
	targetMgr.EXPECT().GetPartitions(mock.Anything, collectionID, mock.Anything).Return([]int64{}, nil).Maybe()
	// Return segments for CheckSegmentDataReady
	targetMgr.EXPECT().GetSealedSegmentsByCollection(mock.Anything, collectionID, meta.NextTarget).Return(targetSegments).Maybe()

	broker.EXPECT().ListIndexesWithVersion(mock.Anything, mock.Anything).Return(nil, 1, nil).Maybe()
	broker.EXPECT().DescribeCollection(mock.Anything, collectionID).Return(&milvuspb.DescribeCollectionResponse{
		Schema:          schema,
		UpdateTimestamp: schemaBarrierTs,
	}, nil).Once()

	// Track which nodes receive SyncDistribution calls
	syncedNodes := make([]int64, 0)
	cluster.EXPECT().SyncDistribution(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, nodeID int64, req *querypb.SyncDistributionRequest) (*commonpb.Status, error) {
			syncedNodes = append(syncedNodes, nodeID)
			assert.Same(t, schema, req.GetSchema())
			assert.Equal(t, schemaBarrierTs, req.GetLoadMeta().GetSchemaBarrierTs())
			assert.Positive(t, req.GetLoadMeta().GetIndexInfoVersion())
			return merr.Success(), nil
		}).Maybe()

	// Node 1: READY delegator
	// - Has the target segment loaded (segment 100)
	// - CheckDelegatorDataReady will return nil (ready)
	distMgr.ChannelDistManager.Update(1, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  "channel-1",
		},
		Node: 1,
		View: &meta.LeaderView{
			ID:           1,
			CollectionID: collectionID,
			Channel:      "channel-1",
			Segments: map[int64]*querypb.SegmentDist{
				segmentID: {NodeID: 1}, // Has the required segment
			},
			Status: &querypb.LeaderViewStatus{Serviceable: true},
		},
	})
	// Add segment to SegmentDistManager for CheckSegmentDataReady
	distMgr.SegmentDistManager.Update(1, &meta.Segment{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            segmentID,
			CollectionID:  collectionID,
			InsertChannel: "channel-1",
		},
		Node: 1,
	})

	// Node 2: NOT READY delegator
	// - Does NOT have the target segment loaded (missing segment 100)
	// - CheckDelegatorDataReady will return error (not ready)
	distMgr.ChannelDistManager.Update(2, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  "channel-1",
		},
		Node: 2,
		View: &meta.LeaderView{
			ID:           2,
			CollectionID: collectionID,
			Channel:      "channel-1",
			Segments:     map[int64]*querypb.SegmentDist{}, // Missing the required segment!
			Status:       &querypb.LeaderViewStatus{Serviceable: false},
		},
	})

	// Execute the function under test
	result := observer.shouldUpdateCurrentTarget(ctx, collectionID, utils.NewSegmentDataChecker(observer.distMgr))

	// Verify the result is true (at least one ready delegator exists)
	assert.True(t, result)

	// Verify that ONLY node 1 received SyncDistribution call
	// This is the key assertion: if the bug existed (using delegatorList instead of readyDelegatorsInChannel),
	// node 2 would also receive a SyncDistribution call
	assert.Equal(t, 1, len(syncedNodes), "Expected only 1 SyncDistribution call for the ready delegator")
	assert.Contains(t, syncedNodes, int64(1), "Expected node 1 (ready delegator) to receive SyncDistribution")
	assert.NotContains(t, syncedNodes, int64(2), "Node 2 (not ready delegator) should NOT receive SyncDistribution")
}

// TestShouldUpdateCurrentTarget_AllChannelsSynced tests that shouldUpdateCurrentTarget returns true
// only when ALL channels are synced successfully. This validates the fix where we check:
// syncSuccess && lo.Every(syncedChannelNames, lo.Keys(channelNames))
func TestShouldUpdateCurrentTarget_AllChannelsSynced(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	collectionID := int64(1000)
	newVersion := int64(100)

	nodeMgr := session.NewNodeManager()
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 1}))

	targetMgr := meta.NewMockTargetManager(t)
	distMgr := meta.NewDistributionManager(nodeMgr)
	broker := meta.NewMockBroker(t)
	cluster := session.NewMockCluster(t)

	// Create a real replica with node 1
	replica := meta.NewReplica(&querypb.Replica{
		ID:            1,
		CollectionID:  collectionID,
		ResourceGroup: meta.DefaultResourceGroupName,
		Nodes:         []int64{1},
	})

	// Create mock catalog for ReplicaManager
	mockCatalog := mocks.NewQueryCoordCatalog(t)
	mockCatalog.EXPECT().SaveReplica(mock.Anything, mock.Anything).Return(nil).Maybe()

	// Create real ReplicaManager with mock catalog and put the replica into it
	replicaMgr := meta.NewReplicaManager(nil, mockCatalog)
	err := replicaMgr.Put(ctx, replica)
	assert.NoError(t, err)

	metaInstance := &meta.Meta{
		CollectionManager: meta.NewCollectionManager(nil),
		ReplicaManager:    replicaMgr,
	}

	observer := NewTargetObserver(metaInstance, targetMgr, distMgr, broker, cluster, nodeMgr)

	// Setup target manager expectations - TWO channels
	channelNames := map[string]*meta.DmChannel{
		"channel-1": {
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "channel-1"},
		},
		"channel-2": {
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "channel-2"},
		},
	}

	// Define segments for both channels
	segmentID1 := int64(100)
	segmentID2 := int64(101)
	targetSegments1 := map[int64]*datapb.SegmentInfo{
		segmentID1: {ID: segmentID1, CollectionID: collectionID, InsertChannel: "channel-1"},
	}
	targetSegments2 := map[int64]*datapb.SegmentInfo{
		segmentID2: {ID: segmentID2, CollectionID: collectionID, InsertChannel: "channel-2"},
	}

	// All segments for CheckSegmentDataReady
	allSegments := map[int64]*datapb.SegmentInfo{
		segmentID1: {ID: segmentID1, CollectionID: collectionID, InsertChannel: "channel-1"},
		segmentID2: {ID: segmentID2, CollectionID: collectionID, InsertChannel: "channel-2"},
	}

	targetMgr.EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.NextTarget).Return(channelNames).Maybe()
	targetMgr.EXPECT().GetCollectionTargetVersion(mock.Anything, collectionID, meta.NextTarget).Return(newVersion).Maybe()
	targetMgr.EXPECT().GetSealedSegmentsByChannel(mock.Anything, collectionID, "channel-1", mock.Anything).Return(targetSegments1).Maybe()
	targetMgr.EXPECT().GetSealedSegmentsByChannel(mock.Anything, collectionID, "channel-2", mock.Anything).Return(targetSegments2).Maybe()
	targetMgr.EXPECT().GetGrowingSegmentsByChannel(mock.Anything, collectionID, mock.Anything, mock.Anything).Return(nil).Maybe()
	targetMgr.EXPECT().GetDroppedSegmentsByChannel(mock.Anything, collectionID, mock.Anything, mock.Anything).Return(nil).Maybe()
	targetMgr.EXPECT().GetDmChannel(mock.Anything, collectionID, mock.Anything, mock.Anything).Return(nil).Maybe()
	targetMgr.EXPECT().GetPartitions(mock.Anything, collectionID, mock.Anything).Return([]int64{}, nil).Maybe()
	// Return segments for CheckSegmentDataReady
	targetMgr.EXPECT().GetSealedSegmentsByCollection(mock.Anything, collectionID, meta.NextTarget).Return(allSegments).Maybe()

	broker.EXPECT().DescribeCollection(mock.Anything, collectionID).Return(&milvuspb.DescribeCollectionResponse{}, nil).Maybe()
	broker.EXPECT().ListIndexesWithVersion(mock.Anything, mock.Anything).Return(nil, 1, nil).Maybe()
	cluster.EXPECT().SyncDistribution(mock.Anything, mock.Anything, mock.Anything).Return(merr.Success(), nil).Maybe()

	// Node 1 has BOTH channels ready
	distMgr.ChannelDistManager.Update(1, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  "channel-1",
		},
		Node: 1,
		View: &meta.LeaderView{
			ID:           1,
			CollectionID: collectionID,
			Channel:      "channel-1",
			Segments: map[int64]*querypb.SegmentDist{
				segmentID1: {NodeID: 1},
			},
			Status: &querypb.LeaderViewStatus{Serviceable: true},
		},
	}, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  "channel-2",
		},
		Node: 1,
		View: &meta.LeaderView{
			ID:           1,
			CollectionID: collectionID,
			Channel:      "channel-2",
			Segments: map[int64]*querypb.SegmentDist{
				segmentID2: {NodeID: 1},
			},
			Status: &querypb.LeaderViewStatus{Serviceable: true},
		},
	})
	// Add segments to SegmentDistManager for CheckSegmentDataReady
	distMgr.SegmentDistManager.Update(1,
		&meta.Segment{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            segmentID1,
				CollectionID:  collectionID,
				InsertChannel: "channel-1",
			},
			Node: 1,
		},
		&meta.Segment{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            segmentID2,
				CollectionID:  collectionID,
				InsertChannel: "channel-2",
			},
			Node: 1,
		},
	)

	// Execute the function under test
	result := observer.shouldUpdateCurrentTarget(ctx, collectionID, utils.NewSegmentDataChecker(observer.distMgr))

	// When all channels are synced, should return true
	assert.True(t, result, "Expected true when ALL channels are synced successfully")
}

// TestShouldUpdateCurrentTarget_PartialChannelsSynced tests that shouldUpdateCurrentTarget returns false
// when only some channels have ready delegators. This is the core behavior of the fix.
func TestShouldUpdateCurrentTarget_PartialChannelsSynced(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	collectionID := int64(1000)
	newVersion := int64(100)

	nodeMgr := session.NewNodeManager()
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 1}))

	targetMgr := meta.NewMockTargetManager(t)
	distMgr := meta.NewDistributionManager(nodeMgr)
	broker := meta.NewMockBroker(t)
	cluster := session.NewMockCluster(t)

	// Create a real replica with node 1
	replica := meta.NewReplica(&querypb.Replica{
		ID:            1,
		CollectionID:  collectionID,
		ResourceGroup: meta.DefaultResourceGroupName,
		Nodes:         []int64{1},
	})

	// Create mock catalog for ReplicaManager
	mockCatalog := mocks.NewQueryCoordCatalog(t)
	mockCatalog.EXPECT().SaveReplica(mock.Anything, mock.Anything).Return(nil).Maybe()

	// Create real ReplicaManager with mock catalog and put the replica into it
	replicaMgr := meta.NewReplicaManager(nil, mockCatalog)
	err := replicaMgr.Put(ctx, replica)
	assert.NoError(t, err)

	metaInstance := &meta.Meta{
		CollectionManager: meta.NewCollectionManager(nil),
		ReplicaManager:    replicaMgr,
	}

	observer := NewTargetObserver(metaInstance, targetMgr, distMgr, broker, cluster, nodeMgr)

	// Setup target manager expectations - TWO channels in target
	channelNames := map[string]*meta.DmChannel{
		"channel-1": {
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "channel-1"},
		},
		"channel-2": {
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "channel-2"},
		},
	}

	// Define segments
	segmentID1 := int64(100)
	segmentID2 := int64(101)
	targetSegments1 := map[int64]*datapb.SegmentInfo{
		segmentID1: {ID: segmentID1, CollectionID: collectionID, InsertChannel: "channel-1"},
	}
	targetSegments2 := map[int64]*datapb.SegmentInfo{
		segmentID2: {ID: segmentID2, CollectionID: collectionID, InsertChannel: "channel-2"},
	}

	// All segments for CheckSegmentDataReady
	allSegments := map[int64]*datapb.SegmentInfo{
		segmentID1: {ID: segmentID1, CollectionID: collectionID, InsertChannel: "channel-1"},
		segmentID2: {ID: segmentID2, CollectionID: collectionID, InsertChannel: "channel-2"},
	}

	targetMgr.EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.NextTarget).Return(channelNames).Maybe()
	targetMgr.EXPECT().GetCollectionTargetVersion(mock.Anything, collectionID, meta.NextTarget).Return(newVersion).Maybe()
	targetMgr.EXPECT().GetSealedSegmentsByChannel(mock.Anything, collectionID, "channel-1", mock.Anything).Return(targetSegments1).Maybe()
	targetMgr.EXPECT().GetSealedSegmentsByChannel(mock.Anything, collectionID, "channel-2", mock.Anything).Return(targetSegments2).Maybe()
	targetMgr.EXPECT().GetGrowingSegmentsByChannel(mock.Anything, collectionID, mock.Anything, mock.Anything).Return(nil).Maybe()
	targetMgr.EXPECT().GetDroppedSegmentsByChannel(mock.Anything, collectionID, mock.Anything, mock.Anything).Return(nil).Maybe()
	targetMgr.EXPECT().GetDmChannel(mock.Anything, collectionID, mock.Anything, mock.Anything).Return(nil).Maybe()
	targetMgr.EXPECT().GetPartitions(mock.Anything, collectionID, mock.Anything).Return([]int64{}, nil).Maybe()
	// Return segments for CheckSegmentDataReady - this will fail since segment distribution is incomplete
	targetMgr.EXPECT().GetSealedSegmentsByCollection(mock.Anything, collectionID, meta.NextTarget).Return(allSegments).Maybe()

	broker.EXPECT().DescribeCollection(mock.Anything, collectionID).Return(&milvuspb.DescribeCollectionResponse{}, nil).Maybe()
	broker.EXPECT().ListIndexesWithVersion(mock.Anything, mock.Anything).Return(nil, 1, nil).Maybe()
	cluster.EXPECT().SyncDistribution(mock.Anything, mock.Anything, mock.Anything).Return(merr.Success(), nil).Maybe()

	// Node 1 has ONLY channel-1 ready, channel-2 is NOT ready (missing segment)
	distMgr.ChannelDistManager.Update(1, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  "channel-1",
		},
		Node: 1,
		View: &meta.LeaderView{
			ID:           1,
			CollectionID: collectionID,
			Channel:      "channel-1",
			Segments: map[int64]*querypb.SegmentDist{
				segmentID1: {NodeID: 1}, // Has the required segment for channel-1
			},
			Status: &querypb.LeaderViewStatus{Serviceable: true},
		},
	}, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  "channel-2",
		},
		Node: 1,
		View: &meta.LeaderView{
			ID:           1,
			CollectionID: collectionID,
			Channel:      "channel-2",
			Segments:     map[int64]*querypb.SegmentDist{}, // Missing the required segment for channel-2!
			Status:       &querypb.LeaderViewStatus{Serviceable: false},
		},
	})

	distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(collectionID, 1, segmentID1, 1, 1, "channel-1"))

	// Execute the function under test
	result := observer.shouldUpdateCurrentTarget(ctx, collectionID, utils.NewSegmentDataChecker(observer.distMgr))

	// When only partial channels are synced, should return false
	// This is the key behavior being tested - with the new fix:
	// syncedChannelNames = ["channel-1"] (only channel-1 has ready delegator)
	// channelNames keys = ["channel-1", "channel-2"]
	// lo.Every(["channel-1"], ["channel-1", "channel-2"]) = false
	assert.False(t, result, "Expected false when only PARTIAL channels are synced")
}

// TestShouldUpdateCurrentTarget_NoReadyDelegators tests that shouldUpdateCurrentTarget returns false
// when there are no ready delegators at all.
func TestShouldUpdateCurrentTarget_NoReadyDelegators(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	collectionID := int64(1000)
	newVersion := int64(100)

	nodeMgr := session.NewNodeManager()
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 1}))

	targetMgr := meta.NewMockTargetManager(t)
	distMgr := meta.NewDistributionManager(nodeMgr)
	broker := meta.NewMockBroker(t)
	cluster := session.NewMockCluster(t)

	// Create a real replica with node 1
	replica := meta.NewReplica(&querypb.Replica{
		ID:            1,
		CollectionID:  collectionID,
		ResourceGroup: meta.DefaultResourceGroupName,
		Nodes:         []int64{1},
	})

	// Create mock catalog for ReplicaManager
	mockCatalog := mocks.NewQueryCoordCatalog(t)
	mockCatalog.EXPECT().SaveReplica(mock.Anything, mock.Anything).Return(nil).Maybe()

	// Create real ReplicaManager with mock catalog and put the replica into it
	replicaMgr := meta.NewReplicaManager(nil, mockCatalog)
	err := replicaMgr.Put(ctx, replica)
	assert.NoError(t, err)

	metaInstance := &meta.Meta{
		CollectionManager: meta.NewCollectionManager(nil),
		ReplicaManager:    replicaMgr,
	}

	observer := NewTargetObserver(metaInstance, targetMgr, distMgr, broker, cluster, nodeMgr)

	// Setup target manager expectations
	channelNames := map[string]*meta.DmChannel{
		"channel-1": {
			VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: "channel-1"},
		},
	}

	// Define segment that no delegator has
	segmentID := int64(100)
	targetSegments := map[int64]*datapb.SegmentInfo{
		segmentID: {ID: segmentID, CollectionID: collectionID, InsertChannel: "channel-1"},
	}

	targetMgr.EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.NextTarget).Return(channelNames).Maybe()
	targetMgr.EXPECT().GetCollectionTargetVersion(mock.Anything, collectionID, meta.NextTarget).Return(newVersion).Maybe()
	targetMgr.EXPECT().GetSealedSegmentsByChannel(mock.Anything, collectionID, "channel-1", mock.Anything).Return(targetSegments).Maybe()
	targetMgr.EXPECT().GetGrowingSegmentsByChannel(mock.Anything, collectionID, mock.Anything, mock.Anything).Return(nil).Maybe()
	targetMgr.EXPECT().GetDroppedSegmentsByChannel(mock.Anything, collectionID, mock.Anything, mock.Anything).Return(nil).Maybe()
	targetMgr.EXPECT().GetDmChannel(mock.Anything, collectionID, mock.Anything, mock.Anything).Return(nil).Maybe()
	targetMgr.EXPECT().GetPartitions(mock.Anything, collectionID, mock.Anything).Return([]int64{}, nil).Maybe()
	// Return segments for CheckSegmentDataReady - this will fail since no segment in distribution
	targetMgr.EXPECT().GetSealedSegmentsByCollection(mock.Anything, collectionID, meta.NextTarget).Return(targetSegments).Maybe()

	broker.EXPECT().DescribeCollection(mock.Anything, collectionID).Return(&milvuspb.DescribeCollectionResponse{}, nil).Maybe()
	broker.EXPECT().ListIndexesWithVersion(mock.Anything, mock.Anything).Return(nil, 1, nil).Maybe()
	cluster.EXPECT().SyncDistribution(mock.Anything, mock.Anything, mock.Anything).Return(merr.Success(), nil).Maybe()

	// Node 1 has channel-1 but NOT ready (missing segment)
	distMgr.ChannelDistManager.Update(1, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  "channel-1",
		},
		Node: 1,
		View: &meta.LeaderView{
			ID:           1,
			CollectionID: collectionID,
			Channel:      "channel-1",
			Segments:     map[int64]*querypb.SegmentDist{}, // Missing the required segment!
			Status:       &querypb.LeaderViewStatus{Serviceable: false},
		},
	})

	// Execute the function under test
	result := observer.shouldUpdateCurrentTarget(ctx, collectionID, utils.NewSegmentDataChecker(observer.distMgr))

	// When no ready delegators exist, should return false
	// syncedChannelNames = [] (no ready delegators)
	// channelNames keys = ["channel-1"]
	// lo.Every([], ["channel-1"]) = false (empty does not contain all)
	assert.False(t, result, "Expected false when NO ready delegators exist")
}

// TestUpdateAllReplicasCheckpointMetric tests the all-replicas checkpoint metric behavior
func TestUpdateAllReplicasCheckpointMetric(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	collectionID := int64(1000)
	currentVersion := int64(100)

	nodeMgr := session.NewNodeManager()
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 1}))
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 2}))

	targetMgr := meta.NewMockTargetManager(t)
	distMgr := meta.NewDistributionManager(nodeMgr)
	broker := meta.NewMockBroker(t)
	cluster := session.NewMockCluster(t)

	// Create two replicas: replica1 on node1, replica2 on node2
	replica1 := meta.NewReplica(&querypb.Replica{
		ID:            1,
		CollectionID:  collectionID,
		ResourceGroup: meta.DefaultResourceGroupName,
		Nodes:         []int64{1},
	})
	replica2 := meta.NewReplica(&querypb.Replica{
		ID:            2,
		CollectionID:  collectionID,
		ResourceGroup: meta.DefaultResourceGroupName,
		Nodes:         []int64{2},
	})

	mockCatalog := mocks.NewQueryCoordCatalog(t)
	mockCatalog.EXPECT().SaveReplica(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	mockCatalog.EXPECT().SaveReplica(mock.Anything, mock.Anything).Return(nil).Maybe()
	replicaMgr := meta.NewReplicaManager(nil, mockCatalog)
	err := replicaMgr.Put(ctx, replica1, replica2)
	assert.NoError(t, err)

	metaInstance := &meta.Meta{
		CollectionManager: meta.NewCollectionManager(nil),
		ReplicaManager:    replicaMgr,
	}

	observer := NewTargetObserver(metaInstance, targetMgr, distMgr, broker, cluster, nodeMgr)

	channelName := "channel-1"
	seekTimestamp := uint64(1000 << 18) // some timestamp
	channels := map[string]*meta.DmChannel{
		channelName: {
			VchannelInfo: &datapb.VchannelInfo{
				CollectionID: collectionID,
				ChannelName:  channelName,
				SeekPosition: &msgpb.MsgPosition{
					Timestamp: seekTimestamp,
				},
			},
		},
	}

	targetMgr.EXPECT().GetDmChannelsByCollection(mock.Anything, collectionID, meta.CurrentTarget).Return(channels)
	targetMgr.EXPECT().GetCollectionTargetVersion(mock.Anything, collectionID, meta.CurrentTarget).Return(currentVersion)

	// Reset metric before test
	metrics.QueryCoordCurrentTargetAllReplicasCheckpointUnixSeconds.Reset()

	// Case 1: Only replica1 ready, replica2 not ready -> metric should NOT update
	distMgr.ChannelDistManager.Update(1, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  channelName,
		},
		Node: 1,
		View: &meta.LeaderView{
			ID:            1,
			CollectionID:  collectionID,
			Channel:       channelName,
			TargetVersion: currentVersion,
			Status:        &querypb.LeaderViewStatus{Serviceable: true},
		},
	})
	// Node 2 has no delegator for channel-1

	observer.updateAllReplicasCheckpointMetric(ctx, collectionID)

	// Metric should not have been set (no gauge value or still 0)
	gauge, err := metrics.QueryCoordCurrentTargetAllReplicasCheckpointUnixSeconds.GetMetricWithLabelValues(
		paramtable.GetStringNodeID(), channelName,
	)
	assert.NoError(t, err)
	dto := &io_prometheus_client.Metric{}
	gauge.Write(dto)
	assert.Equal(t, float64(0), dto.GetGauge().GetValue(),
		"metric should not update when not all replicas are ready")

	// Case 2: Both replicas ready -> metric should update
	distMgr.ChannelDistManager.Update(2, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  channelName,
		},
		Node: 2,
		View: &meta.LeaderView{
			ID:            2,
			CollectionID:  collectionID,
			Channel:       channelName,
			TargetVersion: currentVersion,
			Status:        &querypb.LeaderViewStatus{Serviceable: true},
		},
	})

	observer.updateAllReplicasCheckpointMetric(ctx, collectionID)

	gauge, err = metrics.QueryCoordCurrentTargetAllReplicasCheckpointUnixSeconds.GetMetricWithLabelValues(
		paramtable.GetStringNodeID(), channelName,
	)
	assert.NoError(t, err)
	dto = &io_prometheus_client.Metric{}
	gauge.Write(dto)
	assert.Greater(t, dto.GetGauge().GetValue(), float64(0),
		"metric should update when all replicas are ready")
}

func TestTargetObserver(t *testing.T) {
	suite.Run(t, new(TargetObserverSuite))
	suite.Run(t, new(TargetObserverCheckSuite))
}

func TestUpdatePartitionReturnsOnContextDone(t *testing.T) {
	t.Run("loop never takes the request", func(t *testing.T) {
		ob := &TargetObserver{updateChan: make(chan targetUpdateRequest)}
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := ob.UpdatePartition(ctx, 1, 2)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	})

	t.Run("loop takes the request but never replies", func(t *testing.T) {
		ob := &TargetObserver{updateChan: make(chan targetUpdateRequest, 1)}
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := ob.UpdatePartition(ctx, 1, 2)
		assert.ErrorIs(t, err, context.DeadlineExceeded)

		// A reply that arrives after the caller left must not block the loop.
		req := <-ob.updateChan
		replied := make(chan struct{})
		go func() {
			req.Notifier <- nil
			close(replied)
		}()
		select {
		case <-replied:
		case <-time.After(time.Second):
			t.Fatal("late reply blocked the schedule loop")
		}
	})
}

// Use the real target and distribution managers, advancing reports explicitly.
func (s *TargetObserverCheckSuite) setupRoutedTargets(channels ...string) ([]*datapb.SegmentInfo, *[]int64) {
	s.T().Cleanup(s.kv.Close)
	patch := func(m *mockey.Mocker) {
		s.T().Cleanup(func() { m.UnPatch() })
	}
	var infos []*datapb.VchannelInfo
	var segments []*datapb.SegmentInfo
	for i, name := range channels {
		infos = append(infos, &datapb.VchannelInfo{CollectionID: s.collectionID, ChannelName: name})
		segment := utils.CreateTestSegmentInfo(s.collectionID, s.partitionID, int64(i+1), name)
		segment.DataVersion = 2
		segments = append(segments, segment)
	}
	patch(mockey.Mock((*meta.MockBroker).GetRecoveryInfoV2).Return(infos, segments, nil).Build())
	patch(mockey.Mock((*meta.MockBroker).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{}, nil).Build())
	patch(mockey.Mock((*meta.MockBroker).ListIndexesWithVersion).Return(nil, int64(1), nil).Build())
	var calls []int64
	patch(mockey.Mock((*session.MockCluster).SyncDistribution).To(
		func(_ *session.MockCluster, _ context.Context, node int64, req *querypb.SyncDistributionRequest) (*commonpb.Status, error) {
			s.Equal(querypb.SyncType_UpdateVersion, req.GetActions()[0].GetType())
			calls = append(calls, node)
			if node == 4 {
				return nil, context.DeadlineExceeded
			}
			return merr.Success(), nil
		}).Build())
	for _, node := range []int64{2, 3, 4, 5} {
		s.observer.nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: node}))
	}
	return segments, &calls
}

func (s *TargetObserverCheckSuite) reportRoute(node int64, segment *datapb.SegmentInfo, dataVersion int32, targetVersion int64) *meta.DmChannel {
	channel := utils.CreateTestChannel(s.collectionID, node, 1, segment.GetInsertChannel())
	channel.View = utils.CreateTestLeaderView(node, s.collectionID, channel.GetChannelName(), map[int64]int64{segment.ID: node}, nil)
	channel.View.Status = &querypb.LeaderViewStatus{Serviceable: true}
	channel.View.TargetVersion = targetVersion
	s.distMgr.ChannelDistManager.Update(node, channel)
	s.distMgr.SegmentDistManager.Update(node, &meta.Segment{SegmentInfo: segment, DataVersion: &dataVersion})
	return channel
}

func (s *TargetObserverCheckSuite) TestRoutedVersionBeforeSync() {
	segments, calls := s.setupRoutedTargets("ch")
	ctx, id := s.ctx, s.collectionID
	s.Require().NoError(s.observer.updateNextTarget(ctx, id))
	version := s.targetMgr.GetCollectionTargetVersion(ctx, id, meta.NextTarget)
	// Even an already serviceable view with a matching target version needs the routed copy.
	s.reportRoute(2, segments[0], 1, version)
	s.observer.check(ctx, id)
	s.Empty(*calls)
	s.False(s.targetMgr.IsCurrentTargetExist(ctx, id, -1))

	key := Params.QueryCoordCfg.UpdateTargetNeedSegmentDataReady.Key
	s.Require().NoError(paramtable.Get().Save(key, "false"))
	defer paramtable.Get().Reset(key)
	s.Require().NoError(s.observer.RefreshCollection(ctx, id))
	s.observer.check(ctx, id)
	s.Equal([]int64{2}, *calls)
	s.True(s.targetMgr.IsCurrentTargetExist(ctx, id, -1))
	s.True(s.meta.GetCollection(ctx, id).IsRefreshed())
}

func (s *TargetObserverCheckSuite) TestPartialSyncValidatesExistingRoutes() {
	segments, calls := s.setupRoutedTargets("ch")
	ctx, id := s.ctx, s.collectionID
	partial := s.reportRoute(2, segments[0], 1, 0)
	s.observer.check(ctx, id)
	s.Empty(*calls)
	s.False(s.targetMgr.IsCurrentTargetExist(ctx, id, -1))

	// Force the partial-search path again. A missing worker report is unsafe.
	s.distMgr.SegmentDistManager.Update(2)
	s.observer.nextTargetLastUpdate.Remove(id)
	s.observer.check(ctx, id)
	s.Empty(*calls)

	partial.View.Segments = nil
	s.observer.nextTargetLastUpdate.Remove(id)
	s.observer.check(ctx, id)
	s.Equal([]int64{2}, *calls)
	s.False(s.targetMgr.IsCurrentTargetExist(ctx, id, -1))
}

func (s *TargetObserverCheckSuite) TestOnlySuccessfulChannelsPromote() {
	segments, calls := s.setupRoutedTargets("a", "b")
	ctx, id := s.ctx, s.collectionID
	for _, node := range []int64{3, 4} {
		s.Require().NoError(s.meta.Put(ctx, meta.NewReplica(&querypb.Replica{
			ID: node, CollectionID: id, Nodes: []int64{node}, ResourceGroup: "green",
		})))
	}
	s.Require().NoError(s.observer.updateNextTarget(ctx, id))
	version := s.targetMgr.GetCollectionTargetVersion(ctx, id, meta.NextTarget)
	a := s.reportRoute(2, segments[0], 2, 0)
	b := s.reportRoute(4, segments[1], 2, 0)
	orphan := utils.CreateTestChannel(id, 99, 1, "a")
	s.Equal([]*meta.DmChannel{a}, s.observer.syncNextTargetToDelegator(ctx, id, []*meta.DmChannel{orphan, b, a}, version))
	s.Equal([]int64{4, 2}, *calls)
	*calls = nil
	s.observer.check(ctx, id)
	s.ElementsMatch([]int64{2, 4}, *calls)
	s.False(s.targetMgr.IsCurrentTargetExist(ctx, id, -1))

	*calls = nil
	s.reportRoute(3, segments[1], 2, 0)
	s.observer.check(ctx, id)
	s.ElementsMatch([]int64{2, 3, 4}, *calls)
	s.Equal(version, s.targetMgr.GetCollectionTargetVersion(ctx, id, meta.CurrentTarget))
}

func (s *TargetObserverCheckSuite) TestRefreshWaitsForCachedRoutesOnlyAtPinnedVersion() {
	segments, calls := s.setupRoutedTargets("ch")
	ctx, id := s.ctx, s.collectionID
	replica := s.meta.GetByCollection(ctx, id)[0].CopyForWrite()
	replica.AddRWNode(3)
	s.Require().NoError(s.meta.Put(ctx, replica.IntoReplica()))
	collection := s.meta.GetCollection(ctx, id)
	s.Require().NoError(s.observer.RefreshCollection(ctx, id))
	s.Require().NoError(s.observer.RefreshCollection(ctx, id))
	s.False(collection.IsRefreshed())
	s.reportRoute(2, segments[0], 1, 0)
	s.reportRoute(3, segments[0], 2, 0)
	s.observer.check(ctx, id)
	s.Equal([]int64{3}, *calls)
	version := s.targetMgr.GetCollectionTargetVersion(ctx, id, meta.CurrentTarget)
	s.Require().Positive(version)
	s.reportRoute(3, segments[0], 2, version)
	s.observer.check(ctx, id)
	s.False(collection.IsRefreshed(), "old serviceable leader may still be cached")
	// The proxy can also fall back to the old leader if the preferred one fails.
	old := s.reportRoute(2, segments[0], 1, version)
	old.View.Status.Serviceable = false
	s.observer.check(ctx, id)
	s.False(collection.IsRefreshed())
	old.View.Status.Serviceable = true
	s.observer.check(ctx, id)
	s.False(collection.IsRefreshed(), "loaded copy still lags despite target acknowledgement")
	s.Greater(s.targetMgr.GetCollectionTargetVersion(ctx, id, meta.CurrentTarget), version)
	newer := s.reportRoute(2, segments[0], 2, s.targetMgr.GetCollectionTargetVersion(ctx, id, meta.CurrentTarget))
	newer.View.Segments = nil
	s.observer.check(ctx, id)
	s.False(collection.IsRefreshed(), "a later acknowledgement cannot replace a required route")
	s.reportRoute(2, segments[0], 2, version)
	s.observer.check(ctx, id)
	s.True(collection.IsRefreshed(), "periodic promotions must not move the refresh barrier")
}

func (s *TargetObserverCheckSuite) TestRefreshAcrossCollectionReplacement() {
	segments, _ := s.setupRoutedTargets("ch")
	ctx, id := s.ctx, s.collectionID
	original := s.meta.GetCollection(ctx, id)
	s.Require().NoError(s.observer.RefreshCollection(ctx, id))
	replacement := utils.CreateTestCollection(id, 1)
	s.Require().NoError(s.meta.PutCollection(ctx, replacement))
	s.False(replacement.IsRefreshed(), "replacement must retain the first refresh")

	// A retry must also bind the waiter if the current object lost its notifier.
	s.Require().NoError(s.meta.UpdateCollection(ctx, id, meta.SetNotifierCollectionOp(nil)))
	s.Require().NoError(s.observer.RefreshCollection(ctx, id))
	s.False(replacement.IsRefreshed())
	s.reportRoute(2, segments[0], 2, 0)
	s.observer.check(ctx, id)
	version := s.targetMgr.GetCollectionTargetVersion(ctx, id, meta.CurrentTarget)
	s.Require().Positive(version)
	s.False(replacement.IsRefreshed())
	s.reportRoute(2, segments[0], 2, version)
	s.observer.check(ctx, id)
	s.True(original.IsRefreshed())
	s.True(replacement.IsRefreshed())
}

func (s *TargetObserverCheckSuite) TestReleaseClosesPendingRefreshAndPartition() {
	s.setupRoutedTargets("ch")
	ctx, id := s.ctx, s.collectionID
	s.observer.Start()
	defer s.observer.Stop()
	s.Require().NoError(s.observer.RefreshCollection(ctx, id))
	ready, err := s.observer.UpdatePartition(ctx, id, s.partitionID)
	s.Require().NoError(err)
	collection := s.meta.GetCollection(ctx, id)
	s.False(collection.IsRefreshed())
	s.observer.ReleaseCollection(id)
	s.True(collection.IsRefreshed())
	select {
	case <-ready:
	default:
		s.Fail("partition notifier left pending on release")
	}
}

func (s *TargetObserverCheckSuite) TestRefreshFailureAndRelease() {
	s.setupRoutedTargets("ch")
	ctx, id := s.ctx, s.collectionID
	collection := s.meta.GetCollection(ctx, id)
	failPull := func() {
		defer mockey.Mock((*meta.TargetManager).UpdateCollectionNextTarget).Return(context.Canceled).Build().UnPatch()
		s.ErrorIs(s.observer.RefreshCollection(ctx, id), context.Canceled)
	}
	failPull()
	s.True(collection.IsRefreshed())
	s.Require().NoError(s.observer.RefreshCollection(ctx, id))
	replacement := utils.CreateTestCollection(id, 1)
	s.Require().NoError(s.meta.PutCollection(ctx, replacement))
	failPull()
	s.False(replacement.IsRefreshed())
	s.False(collection.IsRefreshed(), "failed retry must not complete a pending refresh")
	s.Require().NoError(s.meta.CollectionManager.RemoveCollection(ctx, id))
	s.ErrorIs(s.observer.RefreshCollection(ctx, id), merr.ErrCollectionNotLoaded)
	s.False(replacement.IsRefreshed(), "failed rebind must not close the waiter")
	s.observer.clean()
	s.True(replacement.IsRefreshed())
	s.True(collection.IsRefreshed())
	s.ErrorIs(s.observer.RefreshCollection(ctx, id), merr.ErrCollectionNotLoaded)
}

func (s *TargetObserverCheckSuite) TestRefreshChecksVisibleAndRetiringDelegators() {
	segments, _ := s.setupRoutedTargets("ch")
	ctx, id := s.ctx, s.collectionID
	pending := meta.NewReplica(&querypb.Replica{ID: 3, CollectionID: id, Nodes: []int64{3}}).CopyForWrite()
	pending.SetQueryInvisible(true)
	s.Require().NoError(s.meta.Put(ctx, pending.IntoReplica()))
	s.reportRoute(3, segments[0], 1, 0)
	refresh := refreshWaiter{version: 10, segments: map[string]map[int64]*datapb.SegmentInfo{"ch": {1: segments[0]}}}
	ready := func() bool {
		return s.observer.refreshReady(ctx, id, refresh, utils.NewSegmentDataChecker(s.distMgr))
	}
	s.False(ready(), "no report for the visible replica")
	s.reportRoute(2, segments[0], 2, 10)
	s.True(ready(), "an invisible replica cannot receive queries")
	s.reportRoute(5, segments[0], 1, 1)
	s.False(ready(), "a former leader can still serve cached requests")
	s.distMgr.ChannelDistManager.Update(5)
	s.True(ready())

	s.Require().NoError(s.observer.updateNextTarget(ctx, id))
	s.Require().True(s.targetMgr.UpdateCollectionCurrentTarget(ctx, id))
	// Segment 9 in the pinned snapshot has since been compacted into segment 1.
	refresh.segments["ch"][9] = utils.CreateTestSegmentInfo(id, s.partitionID, 9, "ch")
	s.False(ready())
	s.reportRoute(2, segments[0], 2, s.targetMgr.GetCollectionTargetVersion(ctx, id, meta.CurrentTarget))
	s.True(ready())
}

func (s *TargetObserverCheckSuite) TestSyncMetadataFailures() {
	defer s.kv.Close()
	channels := []*meta.DmChannel{utils.CreateTestChannel(s.collectionID, 2, 1, "ch")}
	syncTarget := func() {
		s.Empty(s.observer.syncNextTargetToDelegator(s.ctx, s.collectionID, channels, 10))
	}
	describe := mockey.Mock((*meta.MockBroker).DescribeCollection).Return(nil, context.DeadlineExceeded).Build()
	syncTarget()
	describe.UnPatch()
	defer mockey.Mock((*meta.MockBroker).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{}, nil).Build().UnPatch()
	syncTarget() // no target partitions
	defer mockey.Mock((*meta.TargetManager).GetPartitions).Return([]int64{s.partitionID}, nil).Build().UnPatch()
	defer mockey.Mock((*meta.MockBroker).ListIndexesWithVersion).Return(nil, int64(0), context.DeadlineExceeded).Build().UnPatch()
	syncTarget()
}
