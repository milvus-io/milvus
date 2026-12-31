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

package meta

import (
	"context"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/json"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	. "github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type TargetManagerSuite struct {
	suite.Suite

	// Data
	collections    []int64
	partitions     map[int64][]int64
	channels       map[int64][]string
	segments       map[int64]map[int64][]int64 // CollectionID, PartitionID -> Segments
	level0Segments []int64
	// Derived data
	allChannels []string
	allSegments []int64

	kv      kv.MetaKv
	catalog metastore.QueryCoordCatalog
	meta    *Meta
	broker  *MockBroker
	// Test object
	mgr *TargetManager

	ctx context.Context
}

func (suite *TargetManagerSuite) SetupSuite() {
	paramtable.Init()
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
	suite.level0Segments = []int64{10000, 10001}

	suite.allChannels = make([]string, 0)
	suite.allSegments = make([]int64, 0)
	for _, channels := range suite.channels {
		suite.allChannels = append(suite.allChannels, channels...)
	}
	for _, partitions := range suite.segments {
		for _, segments := range partitions {
			suite.allSegments = append(suite.allSegments, segments...)
		}
	}
}

func (suite *TargetManagerSuite) SetupTest() {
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
	suite.catalog = querycoord.NewCatalog(suite.kv)
	idAllocator := RandomIncrementIDAllocator()
	suite.meta = NewMeta(idAllocator, suite.catalog, session.NewNodeManager())
	suite.broker = NewMockBroker(suite.T())
	suite.mgr = NewTargetManager(suite.broker, suite.meta)

	for _, collection := range suite.collections {
		dmChannels := make([]*datapb.VchannelInfo, 0)
		for _, channel := range suite.channels[collection] {
			dmChannels = append(dmChannels, &datapb.VchannelInfo{
				CollectionID:        collection,
				ChannelName:         channel,
				LevelZeroSegmentIds: suite.level0Segments,
			})
		}

		allSegments := make([]*datapb.SegmentInfo, 0)
		for partitionID, segments := range suite.segments[collection] {
			for _, segment := range segments {
				allSegments = append(allSegments, &datapb.SegmentInfo{
					ID:            segment,
					InsertChannel: suite.channels[collection][0],
					CollectionID:  collection,
					PartitionID:   partitionID,
				})
			}
		}
		suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collection).Return(dmChannels, allSegments, nil)

		suite.meta.PutCollection(suite.ctx, &Collection{
			CollectionLoadInfo: &querypb.CollectionLoadInfo{
				CollectionID:  collection,
				ReplicaNumber: 1,
			},
		})
		for _, partition := range suite.partitions[collection] {
			suite.meta.PutPartition(suite.ctx, &Partition{
				PartitionLoadInfo: &querypb.PartitionLoadInfo{
					CollectionID: collection,
					PartitionID:  partition,
				},
			})
		}

		suite.mgr.UpdateCollectionNextTarget(suite.ctx, collection)
	}
}

func (suite *TargetManagerSuite) TearDownSuite() {
	suite.kv.Close()
}

func (suite *TargetManagerSuite) TestUpdateCurrentTarget() {
	ctx := suite.ctx
	collectionID := int64(1000)
	suite.assertSegments(suite.getAllSegment(collectionID, suite.partitions[collectionID]),
		suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels(suite.channels[collectionID], suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))

	suite.mgr.UpdateCollectionCurrentTarget(ctx, collectionID)
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments(suite.getAllSegment(collectionID, suite.partitions[collectionID]),
		suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels(suite.channels[collectionID], suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))
}

func (suite *TargetManagerSuite) TestUpdateNextTarget() {
	ctx := suite.ctx
	collectionID := int64(1003)
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))

	suite.meta.PutCollection(ctx, &Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{
			CollectionID:  collectionID,
			ReplicaNumber: 1,
		},
	})
	suite.meta.PutPartition(ctx, &Partition{
		PartitionLoadInfo: &querypb.PartitionLoadInfo{
			CollectionID: collectionID,
			PartitionID:  1,
		},
	})

	nextTargetChannels := []*datapb.VchannelInfo{
		{
			CollectionID: collectionID,
			ChannelName:  "channel-1",
		},
		{
			CollectionID: collectionID,
			ChannelName:  "channel-2",
		},
	}

	nextTargetSegments := []*datapb.SegmentInfo{
		{
			ID:            11,
			PartitionID:   1,
			InsertChannel: "channel-1",
		},
		{
			ID:            12,
			PartitionID:   1,
			InsertChannel: "channel-2",
		},
	}

	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collectionID).Return(nextTargetChannels, nextTargetSegments, nil)
	suite.mgr.UpdateCollectionNextTarget(ctx, collectionID)
	suite.assertSegments([]int64{11, 12}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels([]string{"channel-1", "channel-2"}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))

	suite.broker.ExpectedCalls = nil
	// test getRecoveryInfoV2 failed , then retry getRecoveryInfoV2 succeed
	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collectionID).Return(nil, nil, errors.New("fake error")).Times(1)
	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collectionID).Return(nextTargetChannels, nextTargetSegments, nil)
	err := suite.mgr.UpdateCollectionNextTarget(ctx, collectionID)
	suite.NoError(err)
}

func (suite *TargetManagerSuite) TestRemovePartition() {
	ctx := suite.ctx
	collectionID := int64(1000)
	suite.assertSegments(suite.getAllSegment(collectionID, suite.partitions[collectionID]), suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels(suite.channels[collectionID], suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))

	suite.mgr.RemovePartition(ctx, collectionID, 100)
	suite.assertSegments([]int64{3, 4}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels(suite.channels[collectionID], suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))
}

func (suite *TargetManagerSuite) TestRemovePartitionFromNextTarget() {
	ctx := suite.ctx
	collectionID := int64(1000)
	ret := suite.mgr.UpdateCollectionCurrentTarget(ctx, collectionID)
	suite.True(ret)

	err := suite.mgr.UpdateCollectionNextTarget(ctx, collectionID)
	suite.NoError(err)

	suite.assertSegments(suite.getAllSegment(collectionID, suite.partitions[collectionID]), suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels(suite.channels[collectionID], suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments(suite.getAllSegment(collectionID, suite.partitions[collectionID]), suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels(suite.channels[collectionID], suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))

	current := suite.mgr.current.getCollectionTarget(collectionID)
	before := suite.mgr.next.getCollectionTarget(collectionID)
	suite.mgr.RemovePartitionFromNextTarget(ctx, collectionID, 100)
	after := suite.mgr.next.getCollectionTarget(collectionID)
	for name, channel := range after.dmChannels {
		suite.NotSame(before.dmChannels[name], channel)
		suite.Equal(after.version, channel.RequiredTargetVersion)
		suite.Equal(current.version, before.dmChannels[name].RequiredTargetVersion)
		suite.Equal(current.version, current.dmChannels[name].RequiredTargetVersion)
	}
	suite.True(before.partitions.Contain(100))
	suite.False(after.partitions.Contain(100))
	suite.assertSegments([]int64{3, 4}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels(suite.channels[collectionID], suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments(suite.getAllSegment(collectionID, suite.partitions[collectionID]), suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels(suite.channels[collectionID], suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))
}

func (suite *TargetManagerSuite) TestRemoveCollection() {
	ctx := suite.ctx
	collectionID := int64(1000)
	suite.assertSegments(suite.getAllSegment(collectionID, suite.partitions[collectionID]), suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels(suite.channels[collectionID], suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))

	suite.mgr.RemoveCollection(ctx, collectionID)
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))

	collectionID = int64(1001)
	suite.mgr.UpdateCollectionCurrentTarget(ctx, collectionID)
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments(suite.getAllSegment(collectionID, suite.partitions[collectionID]), suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels(suite.channels[collectionID], suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))

	suite.mgr.RemoveCollection(ctx, collectionID)
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))
}

func (suite *TargetManagerSuite) getAllSegment(collectionID int64, partitionIDs []int64) []int64 {
	allSegments := make([]int64, 0)
	for collection, partitions := range suite.segments {
		if collectionID == collection {
			for partition, segments := range partitions {
				if lo.Contains(partitionIDs, partition) {
					allSegments = append(allSegments, segments...)
				}
			}
		}
	}

	return allSegments
}

func (suite *TargetManagerSuite) assertChannels(expected []string, actual map[string]*DmChannel) bool {
	if !suite.Equal(len(expected), len(actual)) {
		return false
	}

	set := typeutil.NewSet(expected...)
	for _, channel := range actual {
		set.Remove(channel.ChannelName)
	}

	return suite.Len(set, 0)
}

func (suite *TargetManagerSuite) assertSegments(expected []int64, actual map[int64]*datapb.SegmentInfo) bool {
	if !suite.Equal(len(expected), len(actual)) {
		return false
	}

	set := typeutil.NewUniqueSet(expected...)
	for _, segment := range actual {
		set.Remove(segment.ID)
	}

	return suite.Len(set, 0)
}

func (suite *TargetManagerSuite) TestGetCollectionTargetVersion() {
	ctx := suite.ctx
	t1 := time.Now().UnixNano()
	target := NewCollectionTarget(nil, nil, nil)
	t2 := time.Now().UnixNano()

	version := target.GetTargetVersion()
	suite.True(t1 <= version)
	suite.True(t2 >= version)

	collectionID := suite.collections[0]
	t3 := time.Now().UnixNano()
	suite.mgr.UpdateCollectionNextTarget(ctx, collectionID)
	t4 := time.Now().UnixNano()

	collectionVersion := suite.mgr.GetCollectionTargetVersion(ctx, collectionID, NextTarget)
	suite.True(t3 <= collectionVersion)
	suite.True(t4 >= collectionVersion)
}

func (suite *TargetManagerSuite) TestGetSegmentByChannel() {
	ctx := suite.ctx
	collectionID := int64(1003)
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))

	suite.meta.PutCollection(ctx, &Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{
			CollectionID:  collectionID,
			ReplicaNumber: 1,
		},
	})
	suite.meta.PutPartition(ctx, &Partition{
		PartitionLoadInfo: &querypb.PartitionLoadInfo{
			CollectionID: collectionID,
			PartitionID:  1,
		},
	})

	nextTargetChannels := []*datapb.VchannelInfo{
		{
			CollectionID:        collectionID,
			ChannelName:         "channel-1",
			UnflushedSegmentIds: []int64{1, 2, 3, 4},
			DroppedSegmentIds:   []int64{11, 22, 33},
		},
		{
			CollectionID:        collectionID,
			ChannelName:         "channel-2",
			UnflushedSegmentIds: []int64{5},
		},
	}

	nextTargetSegments := []*datapb.SegmentInfo{
		{
			ID:            11,
			PartitionID:   1,
			InsertChannel: "channel-1",
		},
		{
			ID:            12,
			PartitionID:   1,
			InsertChannel: "channel-2",
		},
	}

	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collectionID).Return(nextTargetChannels, nextTargetSegments, nil)
	suite.mgr.UpdateCollectionNextTarget(ctx, collectionID)
	suite.Len(suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget), 2)
	suite.Len(suite.mgr.GetSealedSegmentsByChannel(ctx, collectionID, "channel-1", NextTarget), 1)
	suite.Len(suite.mgr.GetSealedSegmentsByChannel(ctx, collectionID, "channel-2", NextTarget), 1)
	suite.Len(suite.mgr.GetGrowingSegmentsByChannel(ctx, collectionID, "channel-1", NextTarget), 4)
	suite.Len(suite.mgr.GetGrowingSegmentsByChannel(ctx, collectionID, "channel-2", NextTarget), 1)
	suite.Len(suite.mgr.GetDroppedSegmentsByChannel(ctx, collectionID, "channel-1", NextTarget), 3)
	suite.Len(suite.mgr.GetGrowingSegmentsByCollection(ctx, collectionID, NextTarget), 5)
	suite.Len(suite.mgr.GetSealedSegmentsByPartition(ctx, collectionID, 1, NextTarget), 2)
	suite.NotNil(suite.mgr.GetSealedSegment(ctx, collectionID, 11, NextTarget))
	suite.NotNil(suite.mgr.GetDmChannel(ctx, collectionID, "channel-1", NextTarget))
}

func (suite *TargetManagerSuite) TestGetTarget() {
	type testCase struct {
		tag          string
		mgr          *TargetManager
		scope        TargetScope
		expectTarget int
	}

	current := &CollectionTarget{}
	next := &CollectionTarget{}

	t1 := typeutil.NewConcurrentMap[int64, *CollectionTarget]()
	t2 := typeutil.NewConcurrentMap[int64, *CollectionTarget]()
	t3 := typeutil.NewConcurrentMap[int64, *CollectionTarget]()
	t4 := typeutil.NewConcurrentMap[int64, *CollectionTarget]()
	t1.Insert(1000, current)
	t2.Insert(1000, next)
	t3.Insert(1000, current)
	t4.Insert(1000, current)

	bothMgr := &TargetManager{
		current: &target{
			collectionTargetMap: t1,
		},
		next: &target{
			collectionTargetMap: t2,
		},
	}
	currentMgr := &TargetManager{
		current: &target{
			collectionTargetMap: t3,
		},
		next: &target{
			collectionTargetMap: typeutil.NewConcurrentMap[int64, *CollectionTarget](),
		},
	}
	nextMgr := &TargetManager{
		next: &target{
			collectionTargetMap: t4,
		},
		current: &target{
			collectionTargetMap: typeutil.NewConcurrentMap[int64, *CollectionTarget](),
		},
	}

	cases := []testCase{
		{
			tag:   "both_scope_unknown",
			mgr:   bothMgr,
			scope: -1,

			expectTarget: 0,
		},
		{
			tag:          "both_scope_current",
			mgr:          bothMgr,
			scope:        CurrentTarget,
			expectTarget: 1,
		},
		{
			tag:          "both_scope_next",
			mgr:          bothMgr,
			scope:        NextTarget,
			expectTarget: 1,
		},
		{
			tag:          "both_scope_current_first",
			mgr:          bothMgr,
			scope:        CurrentTargetFirst,
			expectTarget: 2,
		},
		{
			tag:          "both_scope_next_first",
			mgr:          bothMgr,
			scope:        NextTargetFirst,
			expectTarget: 2,
		},
		{
			tag:          "next_scope_current",
			mgr:          nextMgr,
			scope:        CurrentTarget,
			expectTarget: 0,
		},
		{
			tag:          "next_scope_next",
			mgr:          nextMgr,
			scope:        NextTarget,
			expectTarget: 1,
		},
		{
			tag:          "next_scope_current_first",
			mgr:          nextMgr,
			scope:        CurrentTargetFirst,
			expectTarget: 1,
		},
		{
			tag:          "next_scope_next_first",
			mgr:          nextMgr,
			scope:        NextTargetFirst,
			expectTarget: 1,
		},
		{
			tag:          "current_scope_current",
			mgr:          currentMgr,
			scope:        CurrentTarget,
			expectTarget: 1,
		},
		{
			tag:          "current_scope_next",
			mgr:          currentMgr,
			scope:        NextTarget,
			expectTarget: 0,
		},
		{
			tag:          "current_scope_current_first",
			mgr:          currentMgr,
			scope:        CurrentTargetFirst,
			expectTarget: 1,
		},
		{
			tag:          "current_scope_next_first",
			mgr:          currentMgr,
			scope:        NextTargetFirst,
			expectTarget: 1,
		},
	}

	for _, tc := range cases {
		suite.Run(tc.tag, func() {
			targets := tc.mgr.getCollectionTarget(tc.scope, 1000)
			suite.Equal(tc.expectTarget, len(targets))
		})
	}
}

func (suite *TargetManagerSuite) TestRecover() {
	ctx := suite.ctx
	collectionID := int64(1003)
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, NextTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
	suite.assertSegments([]int64{}, suite.mgr.GetSealedSegmentsByCollection(ctx, collectionID, CurrentTarget))
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, CurrentTarget))

	suite.meta.PutCollection(ctx, &Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{
			CollectionID:  collectionID,
			ReplicaNumber: 1,
		},
	})
	suite.meta.PutPartition(ctx, &Partition{
		PartitionLoadInfo: &querypb.PartitionLoadInfo{
			CollectionID: collectionID,
			PartitionID:  1,
		},
	})

	nextTargetChannels := []*datapb.VchannelInfo{
		{
			CollectionID:        collectionID,
			ChannelName:         "channel-1",
			UnflushedSegmentIds: []int64{1, 2, 3, 4},
			DroppedSegmentIds:   []int64{11, 22, 33},
		},
		{
			CollectionID:        collectionID,
			ChannelName:         "channel-2",
			UnflushedSegmentIds: []int64{5},
		},
	}

	nextTargetSegments := []*datapb.SegmentInfo{
		{
			ID:            11,
			PartitionID:   1,
			InsertChannel: "channel-1",
			NumOfRows:     100,
		},
		{
			ID:            12,
			PartitionID:   1,
			InsertChannel: "channel-2",
			NumOfRows:     100,
		},
	}

	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collectionID).Return(nextTargetChannels, nextTargetSegments, nil)
	suite.mgr.UpdateCollectionNextTarget(ctx, collectionID)
	suite.mgr.UpdateCollectionCurrentTarget(ctx, collectionID)

	suite.mgr.SaveCurrentTarget(ctx, suite.catalog)

	// clear target in memory
	version := suite.mgr.current.getCollectionTarget(collectionID).GetTargetVersion()
	suite.mgr.current.removeCollectionTarget(collectionID)
	// try to recover
	suite.mgr.Recover(ctx, suite.catalog)

	target := suite.mgr.current.getCollectionTarget(collectionID)
	suite.NotNil(target)
	suite.Len(target.GetAllDmChannelNames(), 2)
	suite.Len(target.GetAllSegmentIDs(), 2)
	suite.Equal(target.GetTargetVersion(), version)
	for _, segment := range target.GetAllSegments() {
		suite.Equal(int64(100), segment.GetNumOfRows())
	}
	suite.True(target.Ready())
	suite.Equal(int64(200), target.GetRowCount())

	// after recover, target info should be cleaned up
	targets, err := suite.catalog.GetCollectionTargets(ctx)
	suite.NoError(err)
	suite.Len(targets, 0)
}

type (
	fakeSaveTargetCatalog struct{ metastore.QueryCoordCatalog }
	fakeSaveTargetContext struct{ context.Context }
)

func newManagerWithCurrentTargets(count int) *TargetManager {
	mgr := NewTargetManager(nil, nil)
	for id := int64(1); id <= int64(count); id++ {
		mgr.current.updateCollectionTarget(id, FromPbCollectionTarget(&querypb.CollectionTarget{
			CollectionID:   id,
			ChannelTargets: []*querypb.ChannelTarget{{ChannelName: "channel"}},
		}))
	}
	return mgr
}

func TestTargetManager_SaveCurrentTarget_PreCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	mgr := newManagerWithCurrentTargets(1)
	save := mockey.Mock((*fakeSaveTargetCatalog).SaveCollectionTargets).Return(nil).Build()
	defer save.UnPatch()

	mgr.SaveCurrentTarget(ctx, &fakeSaveTargetCatalog{})

	assert.Zero(t, save.MockTimes())
}

func TestTargetManager_SaveCurrentTarget_CancelDuringConversion(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mgr := newManagerWithCurrentTargets(17)
	convert := mockey.Mock((*CollectionTarget).toPbMsg).To(func(*CollectionTarget) *querypb.CollectionTarget {
		cancel()
		return &querypb.CollectionTarget{}
	}).Build()
	defer convert.UnPatch()
	save := mockey.Mock((*fakeSaveTargetCatalog).SaveCollectionTargets).Return(nil).Build()
	defer save.UnPatch()

	mgr.SaveCurrentTarget(ctx, &fakeSaveTargetCatalog{})

	assert.Equal(t, 1, convert.MockTimes())
	assert.Zero(t, save.MockTimes())
}

func TestTargetManager_SaveCurrentTarget_CancelAfterAcquiringSlot(t *testing.T) {
	for _, tc := range []struct {
		name          string
		cancelAtCheck int
	}{
		{"before launching the writer", 1},
		{"inside the writer", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx := &fakeSaveTargetContext{base}
			// A single partial batch has no further producer work after submission.
			// Count only checks after the semaphore select reads Done.
			done := mockey.Mock((*fakeSaveTargetContext).Done).Return(base.Done()).Build()
			defer done.UnPatch()
			checks := 0
			check := mockey.Mock((*fakeSaveTargetContext).Err).To(func(*fakeSaveTargetContext) error {
				if done.MockTimes() > 0 {
					checks++
					if checks == tc.cancelAtCheck {
						cancel()
					}
				}
				return base.Err()
			}).Build()
			defer check.UnPatch()
			save := mockey.Mock((*fakeSaveTargetCatalog).SaveCollectionTargets).Return(nil).Build()
			defer save.UnPatch()

			newManagerWithCurrentTargets(1).SaveCurrentTarget(ctx, &fakeSaveTargetCatalog{})

			assert.ErrorIs(t, base.Err(), context.Canceled)
			assert.Zero(t, save.MockTimes())
		})
	}
}

func TestTargetManager_SaveCurrentTarget_CancelWhileWritersBusy(t *testing.T) {
	// Exercise the cap even when the test runner has few CPUs.
	previous := runtime.GOMAXPROCS(24)
	defer runtime.GOMAXPROCS(previous)
	synctest.Test(t, func(t *testing.T) {
		base, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctx := &fakeSaveTargetContext{base}
		check := mockey.Mock((*fakeSaveTargetContext).Err).To(func(*fakeSaveTargetContext) error {
			return base.Err()
		}).Build()
		defer check.UnPatch()
		const writers = 32
		mgr := newManagerWithCurrentTargets((writers+2)*16 + 1)
		release := make(chan struct{})
		save := mockey.Mock((*fakeSaveTargetCatalog).SaveCollectionTargets).To(
			func(_ *fakeSaveTargetCatalog, ctx context.Context, _ ...*querypb.CollectionTarget) error {
				<-release
				return ctx.Err()
			}).Build()
		defer save.UnPatch()

		returned := false
		go func() {
			mgr.SaveCurrentTarget(ctx, &fakeSaveTargetCatalog{})
			returned = true
		}()
		// All writer slots are occupied and the next full batch is waiting.
		synctest.Wait()
		assert.Equal(t, writers, save.MockTimes())
		checks := check.MockTimes()
		cancel()
		synctest.Wait()
		assert.Greater(t, check.MockTimes(), checks, "the producer must resume before any writer releases its slot")
		assert.False(t, returned, "in-flight writes must finish before shutdown")

		close(release)
		synctest.Wait()
		assert.True(t, returned)
		assert.Equal(t, writers, save.MockTimes(), "no pending batches should start after cancellation")
	})
}

func TestTargetManager_SaveCurrentTarget_MultipleBatches(t *testing.T) {
	mgr := newManagerWithCurrentTargets(33)
	batches := make(chan []*querypb.CollectionTarget, 33)
	save := mockey.Mock((*fakeSaveTargetCatalog).SaveCollectionTargets).To(
		func(_ *fakeSaveTargetCatalog, _ context.Context, targets ...*querypb.CollectionTarget) error {
			batches <- targets
			return nil
		}).Build()
	defer save.UnPatch()

	mgr.SaveCurrentTarget(t.Context(), &fakeSaveTargetCatalog{})
	close(batches)

	var sizes []int
	var ids []int64
	for batch := range batches {
		sizes = append(sizes, len(batch))
		for _, target := range batch {
			ids = append(ids, target.GetCollectionID())
		}
	}
	assert.ElementsMatch(t, []int{16, 16, 1}, sizes)
	assert.ElementsMatch(t, lo.RangeFrom(int64(1), 33), ids)
}

func TestRecoverGetTargetsFail(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	broker := NewMockBroker(t)
	meta := NewMeta(RandomIncrementIDAllocator(), nil, session.NewNodeManager())
	mgr := NewTargetManager(broker, meta)

	mockCatalog := catalogmocks.NewQueryCoordCatalog(t)
	mockCatalog.EXPECT().GetCollectionTargets(mock.Anything).Return(nil, errors.New("mock error"))

	err := mgr.Recover(ctx, mockCatalog)
	assert.Error(t, err)
}

func TestRecoverRemoveTargetsFail(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	broker := NewMockBroker(t)
	meta := NewMeta(RandomIncrementIDAllocator(), nil, session.NewNodeManager())
	mgr := NewTargetManager(broker, meta)

	collectionID := int64(2001)
	mockCatalog := catalogmocks.NewQueryCoordCatalog(t)
	mockCatalog.EXPECT().GetCollectionTargets(mock.Anything).Return(map[int64]*querypb.CollectionTarget{
		collectionID: {
			CollectionID: collectionID,
			Version:      1,
			ChannelTargets: []*querypb.ChannelTarget{
				{
					ChannelName: "channel-1",
				},
			},
		},
	}, nil)
	mockCatalog.EXPECT().RemoveCollectionTargets(mock.Anything).Return(errors.New("mock error"))

	// Recover should succeed even if RemoveCollectionTargets fails (it only logs a warning)
	err := mgr.Recover(ctx, mockCatalog)
	assert.NoError(t, err)

	// Target should still be recovered in memory
	target := mgr.current.getCollectionTarget(collectionID)
	assert.NotNil(t, target)
	assert.Len(t, target.GetAllDmChannelNames(), 1)
}

func TestRecoverEmptyTargets(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	broker := NewMockBroker(t)
	meta := NewMeta(RandomIncrementIDAllocator(), nil, session.NewNodeManager())
	mgr := NewTargetManager(broker, meta)

	mockCatalog := catalogmocks.NewQueryCoordCatalog(t)
	mockCatalog.EXPECT().GetCollectionTargets(mock.Anything).Return(map[int64]*querypb.CollectionTarget{}, nil)
	// RemoveCollectionTargets should NOT be called when targets are empty

	err := mgr.Recover(ctx, mockCatalog)
	assert.NoError(t, err)
	mockCatalog.AssertNotCalled(t, "RemoveCollectionTargets", mock.Anything)
}

func (suite *TargetManagerSuite) TestGetTargetJSON() {
	ctx := suite.ctx
	collectionID := int64(1003)
	suite.meta.PutCollection(ctx, &Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{
			CollectionID:  collectionID,
			ReplicaNumber: 1,
		},
	})
	suite.meta.PutPartition(ctx, &Partition{
		PartitionLoadInfo: &querypb.PartitionLoadInfo{
			CollectionID: collectionID,
			PartitionID:  1,
		},
	})

	nextTargetChannels := []*datapb.VchannelInfo{
		{
			CollectionID:        collectionID,
			ChannelName:         "channel-1",
			UnflushedSegmentIds: []int64{1, 2, 3, 4},
			DroppedSegmentIds:   []int64{11, 22, 33},
		},
		{
			CollectionID:        collectionID,
			ChannelName:         "channel-2",
			UnflushedSegmentIds: []int64{5},
		},
	}

	nextTargetSegments := []*datapb.SegmentInfo{
		{
			ID:            11,
			PartitionID:   1,
			InsertChannel: "channel-1",
		},
		{
			ID:            12,
			PartitionID:   1,
			InsertChannel: "channel-2",
		},
	}

	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collectionID).Return(nextTargetChannels, nextTargetSegments, nil)
	suite.NoError(suite.mgr.UpdateCollectionNextTarget(ctx, collectionID))
	suite.True(suite.mgr.UpdateCollectionCurrentTarget(ctx, collectionID))

	jsonStr := suite.mgr.GetTargetJSON(ctx, CurrentTarget, 0)
	assert.NotEmpty(suite.T(), jsonStr)

	var currentTarget []*metricsinfo.QueryCoordTarget
	err := json.Unmarshal([]byte(jsonStr), &currentTarget)
	suite.NoError(err)
	assert.Len(suite.T(), currentTarget, 1)
	assert.Equal(suite.T(), collectionID, currentTarget[0].CollectionID)
	assert.Len(suite.T(), currentTarget[0].DMChannels, 2)
	assert.Len(suite.T(), currentTarget[0].Segments, 2)

	jsonStr = suite.mgr.GetTargetJSON(ctx, CurrentTarget, 1)
	assert.NotEmpty(suite.T(), jsonStr)

	var currentTarget2 []*metricsinfo.QueryCoordTarget
	err = json.Unmarshal([]byte(jsonStr), &currentTarget)
	suite.NoError(err)
	assert.Len(suite.T(), currentTarget2, 0)
}

func (suite *TargetManagerSuite) TestUpdateNextTarget_DroppedSentinelRejected() {
	ctx := suite.ctx
	collectionID := int64(2001)

	suite.meta.PutCollection(ctx, &Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{
			CollectionID:  collectionID,
			ReplicaNumber: 1,
		},
	})
	suite.meta.PutPartition(ctx, &Partition{
		PartitionLoadInfo: &querypb.PartitionLoadInfo{
			CollectionID: collectionID,
			PartitionID:  1,
		},
	})

	sentinelChannels := []*datapb.VchannelInfo{
		{
			CollectionID: collectionID,
			ChannelName:  "sentinel-channel",
			SeekPosition: &msgpb.MsgPosition{
				ChannelName: "sentinel-channel",
				Timestamp:   funcutil.DroppedChannelCheckpointTimestamp,
			},
		},
	}
	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collectionID).
		Return(sentinelChannels, nil, nil).Once()

	err := suite.mgr.UpdateCollectionNextTarget(ctx, collectionID)
	suite.Require().Error(err)
	suite.True(errors.Is(err, merr.ErrChannelDroppedSentinel),
		"error should wrap ErrChannelDroppedSentinel, got: %v", err)
	suite.Contains(err.Error(), "sentinel-channel")

	// Next target must NOT be advanced.
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
}

func (suite *TargetManagerSuite) TestUpdateNextTarget_SentinelAmongMultiple() {
	ctx := suite.ctx
	collectionID := int64(2002)

	suite.meta.PutCollection(ctx, &Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{
			CollectionID:  collectionID,
			ReplicaNumber: 1,
		},
	})
	suite.meta.PutPartition(ctx, &Partition{
		PartitionLoadInfo: &querypb.PartitionLoadInfo{
			CollectionID: collectionID,
			PartitionID:  1,
		},
	})

	mixedChannels := []*datapb.VchannelInfo{
		{
			CollectionID: collectionID,
			ChannelName:  "normal-channel",
			SeekPosition: &msgpb.MsgPosition{
				ChannelName: "normal-channel",
				Timestamp:   450000000000000000,
			},
		},
		{
			CollectionID: collectionID,
			ChannelName:  "poisoned-channel",
			SeekPosition: &msgpb.MsgPosition{
				ChannelName: "poisoned-channel",
				Timestamp:   funcutil.DroppedChannelCheckpointTimestamp,
			},
		},
	}
	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collectionID).
		Return(mixedChannels, nil, nil).Once()

	err := suite.mgr.UpdateCollectionNextTarget(ctx, collectionID)
	suite.Require().Error(err)
	suite.True(errors.Is(err, merr.ErrChannelDroppedSentinel))
	suite.Contains(err.Error(), "poisoned-channel")

	// Next target must remain empty — no partial build.
	suite.assertChannels([]string{}, suite.mgr.GetDmChannelsByCollection(ctx, collectionID, NextTarget))
}

func (suite *TargetManagerSuite) TestUpdateNextTarget_SentinelDoesNotBurnRetries() {
	ctx := suite.ctx
	collectionID := int64(2003)

	suite.meta.PutCollection(ctx, &Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{
			CollectionID:  collectionID,
			ReplicaNumber: 1,
		},
	})
	suite.meta.PutPartition(ctx, &Partition{
		PartitionLoadInfo: &querypb.PartitionLoadInfo{
			CollectionID: collectionID,
			PartitionID:  1,
		},
	})

	sentinelChannels := []*datapb.VchannelInfo{
		{
			CollectionID: collectionID,
			ChannelName:  "sentinel-once",
			SeekPosition: &msgpb.MsgPosition{
				ChannelName: "sentinel-once",
				Timestamp:   funcutil.DroppedChannelCheckpointTimestamp,
			},
		},
	}

	// .Once() asserts that GetRecoveryInfoV2 is called exactly once: the
	// sentinel must not re-enter the retry.Handle loop.
	suite.broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collectionID).
		Return(sentinelChannels, nil, nil).Once()

	err := suite.mgr.UpdateCollectionNextTarget(ctx, collectionID)
	suite.Require().Error(err)
	suite.broker.AssertExpectations(suite.T())
}

func BenchmarkTargetManager(b *testing.B) {
	paramtable.Init()
	config := GenerateEtcdConfig()
	cli, _ := etcd.GetEtcdClient(
		config.UseEmbedEtcd.GetAsBool(),
		config.EtcdUseSSL.GetAsBool(),
		config.Endpoints.GetAsStrings(),
		config.EtcdTLSCert.GetValue(),
		config.EtcdTLSKey.GetValue(),
		config.EtcdTLSCACert.GetValue(),
		config.EtcdTLSMinVersion.GetValue())

	kv := etcdkv.NewEtcdKV(cli, config.MetaRootPath.GetValue())

	catalog := querycoord.NewCatalog(kv)
	idAllocator := RandomIncrementIDAllocator()
	meta := NewMeta(idAllocator, catalog, session.NewNodeManager())
	mgr := NewTargetManager(nil, meta)

	segmentNum := 1000
	segments := make(map[int64]*datapb.SegmentInfo)
	for i := 0; i < segmentNum; i++ {
		segments[int64(i)] = &datapb.SegmentInfo{
			ID:            int64(i),
			InsertChannel: "channel-1",
		}
	}

	channels := map[string]*DmChannel{
		"channel-1": {
			VchannelInfo: &datapb.VchannelInfo{
				CollectionID: int64(1),
				ChannelName:  "channel-1",
			},
		},
	}

	collectionNum := 10000
	for i := 0; i < collectionNum; i++ {
		mgr.current.collectionTargetMap.Insert(int64(i), NewCollectionTarget(segments, channels, nil))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		mgr.SaveCurrentTarget(context.TODO(), catalog)
	}
}

func TestTargetManager(t *testing.T) {
	suite.Run(t, new(TargetManagerSuite))
}

func TestRequiredTargetVersions(t *testing.T) {
	newTarget := func(version int64, segments ...*datapb.SegmentInfo) *CollectionTarget {
		target := NewCollectionTarget(lo.KeyBy(segments, (*datapb.SegmentInfo).GetID), map[string]*DmChannel{
			"a": DmChannelFromVChannel(&datapb.VchannelInfo{ChannelName: "a", CollectionID: 1}),
			"b": DmChannelFromVChannel(&datapb.VchannelInfo{ChannelName: "b", CollectionID: 1}),
		}, []int64{1})
		target.version = version
		return target
	}
	segment := &datapb.SegmentInfo{ID: 1, PartitionID: 1, InsertChannel: "a", NumOfRows: 5, DataVersion: 2}
	first := newTarget(10, segment)
	first.setRequiredTargetVersions(nil)
	same := newTarget(20, segment)
	same.setRequiredTargetVersions(first)
	assert.EqualValues(t, 10, same.dmChannels["a"].RequiredTargetVersion)
	for _, next := range []*CollectionTarget{
		newTarget(30),
		newTarget(30, &datapb.SegmentInfo{ID: 1, InsertChannel: "a", NumOfRows: 5, DataVersion: 3}),
		newTarget(30, &datapb.SegmentInfo{ID: 1, InsertChannel: "a", NumOfRows: 5, DataVersion: 2, ManifestPath: "new"}),
		newTarget(30, &datapb.SegmentInfo{ID: 2, InsertChannel: "a", NumOfRows: 5, DataVersion: 2}),
	} {
		next.setRequiredTargetVersions(same)
		assert.EqualValues(t, 30, next.dmChannels["a"].RequiredTargetVersion)
		assert.EqualValues(t, 10, next.dmChannels["b"].RequiredTargetVersion)
	}
	recovered := FromPbCollectionTarget(same.toPbMsg())
	assert.True(t, recovered.dmChannels["a"].LacksSegmentVersions)
	assert.False(t, recovered.dmChannels["b"].LacksSegmentVersions)
	assert.EqualValues(t, 20, recovered.dmChannels["b"].RequiredTargetVersion)
	fresh := newTarget(40, segment)
	fresh.setRequiredTargetVersions(recovered)
	assert.False(t, fresh.dmChannels["a"].LacksSegmentVersions)
	assert.EqualValues(t, 40, fresh.dmChannels["a"].RequiredTargetVersion)
	assert.EqualValues(t, 20, fresh.dmChannels["b"].RequiredTargetVersion)
	repeated := newTarget(50, segment)
	repeated.setRequiredTargetVersions(fresh)
	assert.EqualValues(t, 20, repeated.dmChannels["b"].RequiredTargetVersion)
}

func TestRequiredTargetVersionsForPartitionsAndDrops(t *testing.T) {
	pull := func(current *CollectionTarget, version int64, partitions, dropped []int64) *CollectionTarget {
		target := NewCollectionTarget(nil, map[string]*DmChannel{
			"a": DmChannelFromVChannel(&datapb.VchannelInfo{ChannelName: "a", DroppedSegmentIds: dropped}),
			"b": DmChannelFromVChannel(&datapb.VchannelInfo{ChannelName: "b"}),
		}, partitions)
		target.version = version
		target.setRequiredTargetVersions(current)
		return target
	}
	current := pull(nil, 10, []int64{1, 2}, []int64{3, 4})
	for _, partitions := range [][]int64{{1}, {1, 2, 3}, {1, 3}} {
		next := pull(current, 20, partitions, []int64{3, 4})
		assert.EqualValues(t, 20, next.dmChannels["a"].RequiredTargetVersion)
		assert.EqualValues(t, 20, next.dmChannels["b"].RequiredTargetVersion)
	}
	for _, dropped := range [][]int64{{4, 3}, {3}, nil} {
		next := pull(current, 20, []int64{2, 1}, dropped)
		assert.EqualValues(t, 10, next.dmChannels["a"].RequiredTargetVersion)
	}
	changed := pull(current, 30, []int64{1, 2}, []int64{3, 4, 5})
	repeated := pull(changed, 40, []int64{1, 2}, []int64{5, 4, 3})
	for _, target := range []*CollectionTarget{changed, repeated} {
		assert.EqualValues(t, 30, target.dmChannels["a"].RequiredTargetVersion)
		assert.EqualValues(t, 10, target.dmChannels["b"].RequiredTargetVersion)
	}

	// Releasing a partition only present in NextTarget restores the current scope.
	mgr := NewTargetManager(nil, nil)
	mgr.current.updateCollectionTarget(1, current)
	next := pull(current, 50, []int64{1, 2, 3}, []int64{3, 4})
	mgr.next.updateCollectionTarget(1, next)
	mgr.RemovePartitionFromNextTarget(context.Background(), 1, 3)
	assert.EqualValues(t, 10, mgr.next.getCollectionTarget(1).dmChannels["a"].RequiredTargetVersion)
	assert.EqualValues(t, 50, next.dmChannels["a"].RequiredTargetVersion)

	mgr.RemovePartition(context.Background(), 1, 2)
	updated := mgr.current.getCollectionTarget(1)
	assert.Equal(t, updated.version, updated.dmChannels["a"].RequiredTargetVersion)
	assert.Equal(t, updated.version, mgr.next.getCollectionTarget(1).dmChannels["a"].RequiredTargetVersion)
	assert.EqualValues(t, 10, current.dmChannels["a"].RequiredTargetVersion)
}
