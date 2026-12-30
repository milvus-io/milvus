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
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	metastoremocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestLoadCollectionBroadcastsLoadConfigToControlChannel(t *testing.T) {
	ctx := context.Background()
	server, catalog, _ := newLoadConfigQViewsServer(t)
	collectionID := int64(100)
	vchannels := []string{"v0", "v1"}
	putTestCollection(server, testDescribeCollection(collectionID, vchannels), 10, 20)

	var captured message.BroadcastMutableMessage
	registerCaptureBroadcast(t, func(msg message.BroadcastMutableMessage) {
		captured = msg
	})

	_, err := server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(ctx, false, &querypb.LoadCollectionRequest{
		CollectionID: collectionID,
	})
	require.NoError(t, err)
	require.NotNil(t, captured)
	// The broadcaster resolves an empty target list to the control channel.
	assert.Empty(t, captured.BroadcastHeader().VChannels)
	assert.Equal(t, message.BroadcastAckModeNone, captured.BroadcastHeader().AckMode)
	catalog.AssertNotCalled(t, "SaveCollection", mock.Anything, mock.Anything)
}

func TestLoadCollectionReturnsAdmittedVersionAfterConcurrentReload(t *testing.T) {
	server, _, _ := newLoadConfigQViewsServer(t)
	putTestCollection(server, testDescribeCollection(100, []string{"v0"}), 10)
	server.UpdateStateCode(commonpb.StateCode_Healthy)
	var admitted uint64
	registerCaptureBroadcast(t, func(msg message.BroadcastMutableMessage) {
		header := message.MustAsMutableAlterLoadConfigMessageV2(msg).Header()
		require.NoError(t, server.qviewsRuntime.loadManager.ApplyLoadConfig(t.Context(), header))
		store := server.qviewsRuntime.loadConfigStore
		admitted = store.GetConfigVersion(100)
		// Broadcast releases the resource key in the callback before returning.
		// A later request may already have replaced the config at that point.
		store.StopPlanning(100)
		require.NoError(t, store.Remove(t.Context(), 100))
		require.NoError(t, server.qviewsRuntime.loadManager.ApplyLoadConfig(t.Context(), header))
		require.Greater(t, store.GetConfigVersion(100), admitted)
	})
	status, err := server.LoadCollection(t.Context(), &querypb.LoadCollectionRequest{CollectionID: 100})
	require.NoError(t, err)
	require.True(t, merr.Ok(status), status.GetReason())
	require.NotZero(t, admitted)
	require.Equal(t, strconv.FormatUint(admitted, 10), status.GetExtraInfo()[common.LoadInfoVersionKey])
}

func TestLoadCollectionUnchangedAdmissionKeepsItsVersion(t *testing.T) {
	server, _, _ := newLoadConfigQViewsServer(t)
	putTestCollection(server, testDescribeCollection(100, []string{"v0"}), 10)
	registerCaptureBroadcast(t, func(msg message.BroadcastMutableMessage) {
		require.NoError(t, server.qviewsRuntime.loadManager.ApplyLoadConfig(t.Context(), message.MustAsMutableAlterLoadConfigMessageV2(msg).Header()))
	})
	req := &querypb.LoadCollectionRequest{CollectionID: 100}
	version, err := server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(t.Context(), false, req)
	require.NoError(t, err)
	require.NotZero(t, version)

	// An identical load should capture the existing version under its entrance
	// lock without waiting for a commit or creating another broadcast.
	bapi := mock_broadcaster.NewMockBroadcastAPI(t)
	bapi.EXPECT().Close().Return().Once()
	mb := mock_broadcaster.NewMockBroadcaster(t)
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything, mock.Anything).Return(bapi, nil).Once()
	mb.EXPECT().Close().Return().Maybe()
	broadcast.ResetBroadcaster()
	broadcast.Register(mb)
	unchanged, err := server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(t.Context(), false, req)
	require.NoError(t, err)
	require.Equal(t, version, unchanged)
	require.Equal(t, version, server.qviewsRuntime.loadConfigStore.GetConfigVersion(100))
}

func TestLoadPartitionsBroadcastsLoadConfigToControlChannel(t *testing.T) {
	ctx := context.Background()
	server, _, _ := newLoadConfigQViewsServer(t)
	collectionID := int64(100)
	vchannels := []string{"v0", "v1"}
	putTestCollection(server, testDescribeCollection(collectionID, vchannels), 10, 20)

	var captured message.BroadcastMutableMessage
	registerCaptureBroadcast(t, func(msg message.BroadcastMutableMessage) {
		captured = msg
	})

	require.NoError(t, server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(ctx, &querypb.LoadPartitionsRequest{
		CollectionID: collectionID,
		PartitionIDs: []int64{10},
	}))
	require.NotNil(t, captured)
	// The broadcaster resolves an empty target list to the control channel.
	assert.Empty(t, captured.BroadcastHeader().VChannels)
	assert.Equal(t, message.BroadcastAckModeNone, captured.BroadcastHeader().AckMode)
}

func TestReleaseCollectionUsesQViewsLoadConfigAsLoadedSource(t *testing.T) {
	ctx := context.Background()
	server, _, _ := newLoadConfigQViewsServer(t)
	collectionID := int64(100)
	vchannels := []string{"v0", "v1"}
	require.NoError(t, server.qviewsRuntime.loadConfigStore.Put(ctx, &loadmgr.LoadConfig{
		DbID:         1,
		CollectionID: collectionID,
		PartitionIDs: []int64{10, 20},
		Replicas: []*loadmgr.ReplicaAssignment{
			{ReplicaID: 1000, ResourceGroup: meta.DefaultResourceGroupName, Priority: commonpb.LoadPriority_HIGH},
		},
	}))

	putTestCollection(server, testDescribeCollection(collectionID, vchannels), 10, 20)
	var captured message.BroadcastMutableMessage
	registerCaptureBroadcast(t, func(msg message.BroadcastMutableMessage) {
		captured = msg
	})

	released, err := server.broadcastDropLoadConfigCollectionV2ForReleaseCollection(ctx, &querypb.ReleaseCollectionRequest{
		CollectionID: collectionID,
	}, false)
	require.NoError(t, err)
	require.True(t, released)
	require.NotNil(t, captured)
	// The broadcaster resolves an empty target list to the control channel.
	assert.Empty(t, captured.BroadcastHeader().VChannels)
	assert.Equal(t, message.BroadcastAckModeNone, captured.BroadcastHeader().AckMode)
}

func TestReleasePartitionsDropLoadConfigBroadcastsToControlChannel(t *testing.T) {
	ctx := context.Background()
	server, _, _ := newLoadConfigQViewsServer(t)
	collectionID := int64(100)
	vchannels := []string{"v0", "v1"}
	require.NoError(t, server.qviewsRuntime.loadConfigStore.Put(ctx, &loadmgr.LoadConfig{
		CollectionID: collectionID,
		PartitionIDs: []int64{10},
	}))

	putTestCollection(server, testDescribeCollection(collectionID, vchannels), 10, 20)
	var captured message.BroadcastMutableMessage
	registerCaptureBroadcast(t, func(msg message.BroadcastMutableMessage) {
		captured = msg
	})

	collectionReleased, err := server.broadcastAlterLoadConfigCollectionV2ForReleasePartitions(ctx, &querypb.ReleasePartitionsRequest{
		CollectionID: collectionID,
		PartitionIDs: []int64{10},
	})
	require.NoError(t, err)
	require.True(t, collectionReleased)
	require.NotNil(t, captured)
	// The broadcaster resolves an empty target list to the control channel.
	assert.Empty(t, captured.BroadcastHeader().VChannels)
	assert.Equal(t, message.BroadcastAckModeNone, captured.BroadcastHeader().AckMode)
}

func newLoadConfigQViewsServer(t *testing.T, configure ...func(*loadmgr.LoadConfigStoreDependencies)) (*Server, *metastoremocks.QueryCoordCatalog, *meta.MockBroker) {
	t.Helper()
	paramtable.Init()
	initStreamingSystem()
	t.Cleanup(withStreamingQueryNodes(map[string]typeutil.UniqueSet{
		meta.DefaultResourceGroupName: typeutil.NewUniqueSet(10001),
	}))

	catalog := metastoremocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().GetCollections(mock.Anything).Return(nil, nil).Once()
	catalog.EXPECT().GetPartitions(mock.Anything, mock.Anything).
		Return(map[int64][]*querypb.PartitionLoadInfo{}, nil).Once()
	catalog.EXPECT().GetReplicas(mock.Anything).Return(nil, nil).Once()
	loadDependencies := loadmgrtest.FromLegacyCatalog(t, catalog)
	for _, configureDependencies := range configure {
		configureDependencies(&loadDependencies)
	}
	fakeBalancer := &fakeRuntimeBalancer{}
	runtime, err := newQViewsRuntime(context.Background(), qviewsRuntimeDependencies{
		loadConfigDependencies: loadDependencies,
		queryViewCatalog:       &fakeQueryViewCatalog{},
		viewSyncClient:         &fakeRuntimeViewSyncClient{},
		queryNodeClient:        &fakeRuntimeQueryNodeClient{},
		resourceGroupManager:   &fakeRuntimeResourceGroupManager{},
		dataViewProvider:       newRuntimeDataViewProvider(t),
		balancerFactory: func(*cache.Cache) qviewsBalancer {
			return fakeBalancer
		},
	})
	require.NoError(t, err)

	nodeMgr := session.NewNodeManager()
	var nextID atomic.Int64
	nextID.Store(999)
	allocateID := func() (int64, error) { return nextID.Add(1), nil }
	store := metacache.NewMetaStore(nil)
	m := meta.NewMeta(catalog, nodeMgr, store)
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:  1,
		Address: "localhost",
	}))
	catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil).Once()
	m.HandleNodeUp(context.Background(), 1)

	broker := meta.NewMockBroker(t)
	s := &Server{
		meta:          m,
		metaView:      store,
		idAllocator:   allocateID,
		broker:        broker,
		qviewsRuntime: runtime,
	}
	s.collectionUsage = newCollectionUsageManager(s)
	t.Cleanup(s.collectionUsage.close)
	return s, catalog, broker
}

func registerCaptureBroadcast(t *testing.T, capture func(message.BroadcastMutableMessage)) {
	t.Helper()
	bapi := mock_broadcaster.NewMockBroadcastAPI(t)
	bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			capture(msg)
			return &types.BroadcastAppendResult{}, nil
		},
	).Once()
	bapi.EXPECT().Close().Return().Once()
	mb := mock_broadcaster.NewMockBroadcaster(t)
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything, mock.Anything).Return(bapi, nil).Once()
	mb.EXPECT().Close().Return().Maybe()
	broadcast.ResetBroadcaster()
	broadcast.Register(mb)
	t.Cleanup(broadcast.ResetBroadcaster)
}

// putTestCollection publishes coll and its partitions to the server's
// collection view, as RootCoord would.
func putTestCollection(s *Server, coll *milvuspb.DescribeCollectionResponse, partitions ...int64) {
	s.metaView.(metacache.MetaStore).PutCollection(&metacache.CollectionInfo{
		ID:            coll.GetCollectionID(),
		Schema:        coll.GetSchema(),
		Partitions:    partitions,
		VChannelNames: coll.GetVirtualChannelNames(),
		DatabaseName:  coll.GetDbName(),
		DatabaseID:    coll.GetDbId(),
	})
}

func testDescribeCollection(collectionID int64, vchannels []string) *milvuspb.DescribeCollectionResponse {
	return &milvuspb.DescribeCollectionResponse{
		Status:              merr.Success(),
		DbName:              "default",
		DbId:                1,
		CollectionID:        collectionID,
		CollectionName:      "test_collection",
		VirtualChannelNames: append([]string{}, vchannels...),
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100},
			},
		},
	}
}
