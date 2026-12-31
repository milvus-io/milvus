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

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/pkg/v2/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

// TestObservePartitionLoadStatusPersistsLowerPercentage checks that a
// recomputed percentage which is lower than the persisted one is written
// back. That happens when the next target grows (for example, because a
// retried segment load keeps flushing new sealed segments) while the loaded
// count stays the same. Skipping the update on a non-increasing loaded count
// leaves the stored percentage stale.
func TestObservePartitionLoadStatusPersistsLowerPercentage(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	const (
		collectionID = int64(100)
		partitionID  = int64(10)
		nodeID       = int64(1)
		channelName  = "100-dmc0"
	)

	catalog := mocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().SaveReplica(mock.Anything, mock.Anything).Return(nil).Maybe()

	nodeMgr := session.NewNodeManager()
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: nodeID}))
	m := meta.NewMeta(params.RandomIncrementIDAllocator(), catalog, nodeMgr)
	broker := meta.NewMockBroker(t)
	targetMgr := meta.NewTargetManager(broker, m)
	dist := meta.NewDistributionManager(nodeMgr)

	require.NoError(t, m.PutCollectionWithoutSave(ctx, &meta.Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{CollectionID: collectionID, ReplicaNumber: 1},
	}))
	require.NoError(t, m.PutPartitionWithoutSave(ctx, &meta.Partition{
		PartitionLoadInfo: &querypb.PartitionLoadInfo{CollectionID: collectionID, PartitionID: partitionID, ReplicaNumber: 1},
	}))
	require.NoError(t, m.Put(ctx, meta.NewReplica(&querypb.Replica{
		ID: 1, CollectionID: collectionID, Nodes: []int64{nodeID},
	})))

	dist.ChannelDistManager.Update(nodeID, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{CollectionID: collectionID, ChannelName: channelName},
		Node:         nodeID,
		View: &meta.LeaderView{
			ID: nodeID, CollectionID: collectionID, Channel: channelName,
			Segments: map[int64]*querypb.SegmentDist{},
		},
	})

	ob := &CollectionObserver{
		dist:      dist,
		meta:      m,
		targetMgr: targetMgr,
	}

	putTarget := func(segmentCount int) {
		segmentInfos := make([]*datapb.SegmentInfo, 0, segmentCount)
		for i := 1; i <= segmentCount; i++ {
			segmentInfos = append(segmentInfos, &datapb.SegmentInfo{
				ID: int64(i), CollectionID: collectionID, PartitionID: partitionID, InsertChannel: channelName,
			})
		}
		broker.EXPECT().GetRecoveryInfoV2(mock.Anything, collectionID).Return(
			[]*datapb.VchannelInfo{{CollectionID: collectionID, ChannelName: channelName}},
			segmentInfos, nil,
		).Once()
		require.NoError(t, targetMgr.UpdateCollectionNextTarget(ctx, collectionID))
	}

	observe := func() bool {
		return ob.observePartitionLoadStatus(ctx, m.GetPartition(ctx, partitionID), 1, 1, 1)
	}

	// 100 targets, only the channel is loaded: 1%.
	putTarget(99)
	require.True(t, observe())
	require.EqualValues(t, 1, m.GetPartitionLoadPercentage(ctx, partitionID))

	// The segment load keeps failing on memory admission while the target
	// grows to 101 entries. The loaded count is unchanged, so the observed
	// percentage becomes 0 and must replace the stale 1.
	putTarget(100)
	require.True(t, observe(), "a lower recomputed percentage is still an update")
	require.EqualValues(t, 0, m.GetPartitionLoadPercentage(ctx, partitionID))

	// Repeating the observation without any progress must stay quiet.
	require.False(t, observe())
	require.EqualValues(t, 0, m.GetPartitionLoadPercentage(ctx, partitionID))
}
