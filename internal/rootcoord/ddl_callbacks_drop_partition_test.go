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

package rootcoord

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_balancer"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	rootcoordmocks "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/internal/views/qviews"
	pb "github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func registerRootCoordTestBroadcaster(t *testing.T, b broadcaster.Broadcaster) {
	t.Helper()
	bal := mock_balancer.NewMockBalancer(t)
	bal.EXPECT().Close().Return().Maybe()
	balance.ResetBalancer()
	balance.Register(bal)
	broadcast.ResetBroadcaster()
	broadcast.Register(b)
	t.Cleanup(func() {
		broadcast.ResetBroadcaster()
		balance.ResetBalancer()
	})
}

func TestBroadcastDropPartitionLoadStateCheck(t *testing.T) {
	paramtable.Init()

	const (
		dbID          int64 = 1
		collID        int64 = 100
		defaultPartID int64 = 1000
		p1ID          int64 = 1001
		p2ID          int64 = 1002
		dbName              = "default"
		collName            = "test_coll"
	)

	newTestCollection := func() *model.Collection {
		return &model.Collection{
			DBID:                dbID,
			DBName:              dbName,
			CollectionID:        collID,
			Name:                collName,
			ShardsNum:           1,
			VirtualChannelNames: []string{"by-dev-rootcoord-dml_0_100v0"},
			Partitions: []*model.Partition{
				{PartitionID: defaultPartID, PartitionName: "_default", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
				{PartitionID: p1ID, PartitionName: "p1", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
				{PartitionID: p2ID, PartitionName: "p2", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
			},
		}
	}

	setupCore := func(t *testing.T, reqDB string, expectBroadcast bool) (*Core, *loadmgr.LoadConfigStore, *mock_broadcaster.MockBroadcastAPI, *message.BroadcastMutableMessage) {
		t.Helper()
		store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
		require.NoError(t, err)
		previous := qvresource.Resource()
		qvresource.Init(&qvresource.Resources{LoadConfigs: store, ShardViews: &coordview.ShardViewRegistry{}})
		t.Cleanup(func() { qvresource.Init(previous) })

		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, mock.Anything).
			Return(&model.Database{ID: dbID, Name: dbName}, nil).Maybe()
		metaMock.EXPECT().GetCollectionByName(mock.Anything, reqDB, collName, mock.Anything, mock.Anything).
			Return(newTestCollection(), nil).Maybe()

		var captured message.BroadcastMutableMessage
		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Maybe()
		if expectBroadcast {
			bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
				func(_ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
					captured = msg
					return &types.BroadcastAppendResult{}, nil
				},
			)
		}

		mb := mock_broadcaster.NewMockBroadcaster(t)
		mb.EXPECT().WithResourceKeys(
			mock.Anything,
			message.NewSharedDBNameResourceKey(dbName),
			message.NewExclusiveCollectionNameResourceKey(dbName, collName),
		).Return(bapi, nil).Maybe()
		mb.EXPECT().Close().Return().Maybe()
		registerRootCoordTestBroadcaster(t, mb)

		return &Core{meta: metaMock}, store, bapi, &captured
	}

	dropReq := func(reqDB, partName string) *milvuspb.DropPartitionRequest {
		return &milvuspb.DropPartitionRequest{
			DbName:         reqDB,
			CollectionName: collName,
			PartitionName:  partName,
		}
	}

	t.Run("rejected_when_loaded_via_load_partitions", func(t *testing.T) {
		core, store, bapi, _ := setupCore(t, dbName, false)
		require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
			DbID:         dbID,
			CollectionID: collID,
			PartitionIDs: []int64{p1ID},
		}))

		err := core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
		require.ErrorContains(t, err, "partition cannot be dropped, partition is loaded, please release it first")
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("rejected_when_loaded_via_load_collection", func(t *testing.T) {
		core, store, bapi, _ := setupCore(t, dbName, false)
		// LoadCollection populates LoadConfig.PartitionIDs with all active partitions.
		require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
			DbID:         dbID,
			CollectionID: collID,
			PartitionIDs: []int64{defaultPartID, p1ID, p2ID},
		}))

		err := core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "partition cannot be dropped, partition is loaded, please release it first")
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("succeeds_when_only_other_partition_loaded", func(t *testing.T) {
		core, store, bapi, captured := setupCore(t, "", true)
		require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
			DbID:         dbID,
			CollectionID: collID,
			PartitionIDs: []int64{p2ID},
		}))

		// Empty DbName normalizes to "default" in both lock keys and broadcast message body.
		err := core.broadcastDropPartition(context.Background(), dropReq("", "p1"))
		require.NoError(t, err)
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
		require.NotNil(t, *captured)
		dropMsg := message.MustAsBroadcastDropPartitionMessageV1(*captured)
		require.Equal(t, dbName, dropMsg.MustBody().GetDbName())
		require.Equal(t, collName, dropMsg.MustBody().GetCollectionName())
	})

	t.Run("succeeds_after_full_release", func(t *testing.T) {
		core, store, bapi, _ := setupCore(t, dbName, true)
		require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
			DbID:         dbID,
			CollectionID: collID,
			PartitionIDs: []int64{p1ID},
		}))

		// Rejected while loaded.
		err := core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)

		// Release collection: StopPlanning + Remove removes LoadConfig.
		store.StopPlanning(collID)
		require.NoError(t, store.Remove(t.Context(), collID))

		err = core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.NoError(t, err)
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
	})

	t.Run("succeeds_after_partial_release_removes_partition", func(t *testing.T) {
		core, store, bapi, _ := setupCore(t, dbName, true)
		require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
			DbID:         dbID,
			CollectionID: collID,
			PartitionIDs: []int64{p1ID, p2ID},
		}))

		// Rejected while p1 is still in LoadConfig.
		err := core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)

		// Partial release updates LoadConfig to keep only p2.
		require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
			DbID:         dbID,
			CollectionID: collID,
			PartitionIDs: []int64{p2ID},
		}))

		err = core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.NoError(t, err)
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
	})

	t.Run("fails_closed_when_qvresource_nil_before_target_resolution", func(t *testing.T) {
		metaMock := rootcoordmocks.NewIMetaTable(t)
		mb := mock_broadcaster.NewMockBroadcaster(t)
		mb.EXPECT().Close().Return().Maybe()
		registerRootCoordTestBroadcaster(t, mb)
		previous := qvresource.Resource()
		qvresource.Init(nil)
		t.Cleanup(func() { qvresource.Init(previous) })

		core := &Core{meta: metaMock}
		err := core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		metaMock.AssertNotCalled(t, "GetCollectionByName", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		mb.AssertNotCalled(t, "WithResourceKeys", mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("fails_closed_when_load_configs_nil_before_target_resolution", func(t *testing.T) {
		metaMock := rootcoordmocks.NewIMetaTable(t)
		mb := mock_broadcaster.NewMockBroadcaster(t)
		mb.EXPECT().Close().Return().Maybe()
		registerRootCoordTestBroadcaster(t, mb)
		previous := qvresource.Resource()
		qvresource.Init(&qvresource.Resources{ShardViews: &coordview.ShardViewRegistry{}})
		t.Cleanup(func() { qvresource.Init(previous) })

		core := &Core{meta: metaMock}
		err := core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		metaMock.AssertNotCalled(t, "GetCollectionByName", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		mb.AssertNotCalled(t, "WithResourceKeys", mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("fails_closed_when_shard_views_nil_before_target_resolution", func(t *testing.T) {
		store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
		require.NoError(t, err)
		metaMock := rootcoordmocks.NewIMetaTable(t)
		mb := mock_broadcaster.NewMockBroadcaster(t)
		mb.EXPECT().Close().Return().Maybe()
		registerRootCoordTestBroadcaster(t, mb)
		previous := qvresource.Resource()
		qvresource.Init(&qvresource.Resources{LoadConfigs: store})
		t.Cleanup(func() { qvresource.Init(previous) })

		core := &Core{meta: metaMock}
		err = core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		metaMock.AssertNotCalled(t, "GetCollectionByName", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		mb.AssertNotCalled(t, "WithResourceKeys", mock.Anything, mock.Anything, mock.Anything)
	})
}

func TestBroadcastDropPartitionAliasAndRenameRaces(t *testing.T) {
	paramtable.Init()

	const (
		dbID          int64 = 1
		collAID       int64 = 100
		collBID       int64 = 200
		defaultPartID int64 = 1000
		p1ID          int64 = 1001
		dbName              = "default"
		aliasName           = "my_alias"
	)

	makeColl := func(id int64, name string) *model.Collection {
		return &model.Collection{
			DBID:                dbID,
			DBName:              dbName,
			CollectionID:        id,
			Name:                name,
			ShardsNum:           1,
			VirtualChannelNames: []string{fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", id)},
			Partitions: []*model.Partition{
				{PartitionID: defaultPartID, PartitionName: "_default", CollectionID: id, State: pb.PartitionState_PartitionCreated},
				{PartitionID: p1ID, PartitionName: "p1", CollectionID: id, State: pb.PartitionState_PartitionCreated},
			},
		}
	}

	initStore := func(t *testing.T) {
		t.Helper()
		store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
		require.NoError(t, err)
		previous := qvresource.Resource()
		qvresource.Init(&qvresource.Resources{LoadConfigs: store, ShardViews: &coordview.ShardViewRegistry{}})
		t.Cleanup(func() { qvresource.Init(previous) })
	}

	hasPartition := func(coll *model.Collection, partName string) bool {
		for _, p := range coll.Partitions {
			if p.PartitionName == partName {
				return true
			}
		}
		return false
	}

	// Mirror Core.DropPartition -> mixcoord/client.DropPartition -> grpcclient.ReCall
	// (internal/util/grpcclient/client.go:666-674): retry only when the wire status
	// or decoded merr error is retriable.
	runWithGrpcRetry := func(maxAttempts int, call func() error) (int, *commonpb.Status, error) {
		var (
			attempts int
			status   *commonpb.Status
			wireErr  error
		)
		for attempts = 1; attempts <= maxAttempts; attempts++ {
			status = merr.Status(call())
			wireErr = merr.Error(status)
			if wireErr != nil && (status.GetRetriable() || merr.IsRetryableErr(wireErr)) {
				continue
			}
			return attempts, status, wireErr
		}
		return attempts - 1, status, wireErr
	}

	t.Run("alter_alias_changes_collection_id_aborts_without_touching_new_target", func(t *testing.T) {
		initStore(t)
		var mu sync.Mutex
		currentTarget := makeColl(collAID, "coll_a")

		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, mock.Anything).
			Return(&model.Database{ID: dbID, Name: dbName}, nil).Maybe()
		metaMock.EXPECT().GetCollectionByName(mock.Anything, "", aliasName, mock.Anything, mock.Anything).
			RunAndReturn(func(context.Context, string, string, uint64, bool) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return currentTarget, nil
			})

		staleBapi := mock_broadcaster.NewMockBroadcastAPI(t)
		staleBapi.EXPECT().Close().Return().Once()

		mb := mock_broadcaster.NewMockBroadcaster(t)
		mb.EXPECT().WithResourceKeys(
			mock.Anything,
			message.NewSharedDBNameResourceKey(dbName),
			message.NewExclusiveCollectionNameResourceKey(dbName, "coll_a"),
		).RunAndReturn(func(context.Context, ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			// Simulate concurrent AlterAlias switching alias from coll_a (100) to coll_b (200),
			// where both coll_a and coll_b have an unloaded p1.
			mu.Lock()
			currentTarget = makeColl(collBID, "coll_b")
			mu.Unlock()
			return staleBapi, nil
		}).Once()
		mb.EXPECT().Close().Return().Maybe()
		registerRootCoordTestBroadcaster(t, mb)

		core := &Core{meta: metaMock}
		attempts, status, err := runWithGrpcRetry(3, func() error {
			return core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
				DbName:         "",
				CollectionName: aliasName,
				PartitionName:  "p1",
			})
		})
		require.Equal(t, 1, attempts)
		require.False(t, status.GetRetriable())
		require.False(t, merr.IsRetryableErr(merr.Error(status)))
		require.ErrorIs(t, err, merr.ErrCollectionDDLConflict)
		require.NotErrorIs(t, err, merr.ErrServiceInternal)
		require.Equal(t, merr.Code(merr.ErrCollectionDDLConflict), status.GetCode())
		staleBapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		staleBapi.AssertNumberOfCalls(t, "Close", 1)
		mb.AssertNumberOfCalls(t, "WithResourceKeys", 1)
		mb.AssertNotCalled(t, "WithResourceKeys", mock.Anything,
			message.NewSharedDBNameResourceKey(dbName),
			message.NewExclusiveCollectionNameResourceKey(dbName, "coll_b"),
		)
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, collBID, currentTarget.CollectionID)
		require.True(t, hasPartition(currentTarget, "p1"))
	})

	t.Run("drop_and_recreate_same_collection_name_aborts_without_touching_recreated", func(t *testing.T) {
		initStore(t)
		var mu sync.Mutex
		currentTarget := makeColl(collAID, "coll_a")

		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, mock.Anything).
			Return(&model.Database{ID: dbID, Name: dbName}, nil).Maybe()
		metaMock.EXPECT().GetCollectionByName(mock.Anything, dbName, "coll_a", mock.Anything, mock.Anything).
			RunAndReturn(func(context.Context, string, string, uint64, bool) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return currentTarget, nil
			})

		staleBapi := mock_broadcaster.NewMockBroadcastAPI(t)
		staleBapi.EXPECT().Close().Return().Once()

		mb := mock_broadcaster.NewMockBroadcaster(t)
		mb.EXPECT().WithResourceKeys(
			mock.Anything,
			message.NewSharedDBNameResourceKey(dbName),
			message.NewExclusiveCollectionNameResourceKey(dbName, "coll_a"),
		).RunAndReturn(func(context.Context, ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			// Simulate concurrent DropCollection("coll_a") + CreateCollection("coll_a")
			// replacing coll_a (100) with recreated coll_a (200), both having unloaded p1.
			mu.Lock()
			currentTarget = makeColl(collBID, "coll_a")
			mu.Unlock()
			return staleBapi, nil
		}).Once()
		mb.EXPECT().Close().Return().Maybe()
		registerRootCoordTestBroadcaster(t, mb)

		core := &Core{meta: metaMock}
		attempts, status, err := runWithGrpcRetry(3, func() error {
			return core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
				DbName:         dbName,
				CollectionName: "coll_a",
				PartitionName:  "p1",
			})
		})
		require.Equal(t, 1, attempts)
		require.False(t, status.GetRetriable())
		require.False(t, merr.IsRetryableErr(merr.Error(status)))
		require.ErrorIs(t, err, merr.ErrCollectionDDLConflict)
		require.NotErrorIs(t, err, merr.ErrServiceInternal)
		require.Equal(t, merr.Code(merr.ErrCollectionDDLConflict), status.GetCode())
		staleBapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		staleBapi.AssertNumberOfCalls(t, "Close", 1)
		mb.AssertNumberOfCalls(t, "WithResourceKeys", 1)
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, collBID, currentTarget.CollectionID)
		require.True(t, hasPartition(currentTarget, "p1"))
	})

	t.Run("rename_collection_same_id_via_alias_relocks_new_name", func(t *testing.T) {
		initStore(t)
		var mu sync.Mutex
		currentTarget := makeColl(collAID, "coll_a")

		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, mock.Anything).
			Return(&model.Database{ID: dbID, Name: dbName}, nil).Maybe()
		metaMock.EXPECT().GetCollectionByName(mock.Anything, dbName, aliasName, mock.Anything, mock.Anything).
			RunAndReturn(func(context.Context, string, string, uint64, bool) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return currentTarget, nil
			})

		staleBapi := mock_broadcaster.NewMockBroadcastAPI(t)
		staleBapi.EXPECT().Close().Return().Once()

		var captured message.BroadcastMutableMessage
		freshBapi := mock_broadcaster.NewMockBroadcastAPI(t)
		freshBapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
				captured = msg
				return &types.BroadcastAppendResult{}, nil
			},
		).Once()
		freshBapi.EXPECT().Close().Return().Once()

		mb := mock_broadcaster.NewMockBroadcaster(t)
		mb.EXPECT().WithResourceKeys(
			mock.Anything,
			message.NewSharedDBNameResourceKey(dbName),
			message.NewExclusiveCollectionNameResourceKey(dbName, "coll_a"),
		).RunAndReturn(func(context.Context, ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			// Simulate concurrent RenameCollection(coll_a -> coll_c, same collectionID=100).
			mu.Lock()
			currentTarget = makeColl(collAID, "coll_c")
			mu.Unlock()
			return staleBapi, nil
		}).Once()
		mb.EXPECT().WithResourceKeys(
			mock.Anything,
			message.NewSharedDBNameResourceKey(dbName),
			message.NewExclusiveCollectionNameResourceKey(dbName, "coll_c"),
		).Return(freshBapi, nil).Once()
		mb.EXPECT().Close().Return().Maybe()
		registerRootCoordTestBroadcaster(t, mb)

		core := &Core{meta: metaMock}
		err := core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
			DbName:         dbName,
			CollectionName: aliasName,
			PartitionName:  "p1",
		})
		require.NoError(t, err)
		staleBapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		staleBapi.AssertNumberOfCalls(t, "Close", 1)
		freshBapi.AssertNumberOfCalls(t, "Broadcast", 1)
		require.NotNil(t, captured)
		dropMsg := message.MustAsBroadcastDropPartitionMessageV1(captured)
		require.Equal(t, dbName, dropMsg.MustBody().GetDbName())
		require.Equal(t, "coll_c", dropMsg.MustBody().GetCollectionName())
		require.Equal(t, collAID, dropMsg.Header().GetCollectionId())
		require.Equal(t, p1ID, dropMsg.Header().GetPartitionId())
	})

	t.Run("rename_collection_retry_exhaustion_aborts_cleanly", func(t *testing.T) {
		initStore(t)
		var mu sync.Mutex
		gen := 0
		currentTarget := makeColl(collAID, "coll_0")

		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, mock.Anything).
			Return(&model.Database{ID: dbID, Name: dbName}, nil).Maybe()
		metaMock.EXPECT().GetCollectionByName(mock.Anything, dbName, aliasName, mock.Anything, mock.Anything).
			RunAndReturn(func(context.Context, string, string, uint64, bool) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return currentTarget, nil
			})

		mb := mock_broadcaster.NewMockBroadcaster(t)
		staleAPIs := make([]*mock_broadcaster.MockBroadcastAPI, maxCollectionLockRetries)
		for i := 0; i < maxCollectionLockRetries; i++ {
			bapi := mock_broadcaster.NewMockBroadcastAPI(t)
			bapi.EXPECT().Close().Return().Once()
			staleAPIs[i] = bapi
			expectedName := fmt.Sprintf("coll_%d", i)
			mb.EXPECT().WithResourceKeys(
				mock.Anything,
				message.NewSharedDBNameResourceKey(dbName),
				message.NewExclusiveCollectionNameResourceKey(dbName, expectedName),
			).RunAndReturn(func(context.Context, ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				mu.Lock()
				gen++
				currentTarget = makeColl(collAID, fmt.Sprintf("coll_%d", gen))
				mu.Unlock()
				return bapi, nil
			}).Once()
		}
		mb.EXPECT().Close().Return().Maybe()
		registerRootCoordTestBroadcaster(t, mb)

		core := &Core{meta: metaMock}
		attempts, status, err := runWithGrpcRetry(3, func() error {
			return core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
				DbName:         dbName,
				CollectionName: aliasName,
				PartitionName:  "p1",
			})
		})
		require.Equal(t, 1, attempts)
		require.False(t, status.GetRetriable())
		require.False(t, merr.IsRetryableErr(merr.Error(status)))
		require.ErrorIs(t, err, merr.ErrCollectionDDLConflict)
		require.NotErrorIs(t, err, merr.ErrServiceInternal)
		require.Equal(t, merr.Code(merr.ErrCollectionDDLConflict), status.GetCode())
		for _, bapi := range staleAPIs {
			bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
			bapi.AssertNumberOfCalls(t, "Close", 1)
		}
	})
}

// serializedTestBroadcaster enforces real per-ResourceKey RWMutex exclusion across
// Broadcast and async ACK completion, matching StreamingCoord's broadcaster contract.
type serializedTestBroadcaster struct {
	broadcaster.Broadcaster
	mu              sync.Mutex
	locks           map[string]*sync.RWMutex
	onBroadcast     func(ctx context.Context, msg message.BroadcastMutableMessage)
	onLockContended func(rk message.ResourceKey)
}

func newSerializedTestBroadcaster(
	onBroadcast func(ctx context.Context, msg message.BroadcastMutableMessage),
	onLockContended func(rk message.ResourceKey),
) *serializedTestBroadcaster {
	return &serializedTestBroadcaster{
		locks:           make(map[string]*sync.RWMutex),
		onBroadcast:     onBroadcast,
		onLockContended: onLockContended,
	}
}

func (b *serializedTestBroadcaster) getLock(key string) *sync.RWMutex {
	b.mu.Lock()
	defer b.mu.Unlock()
	l, ok := b.locks[key]
	if !ok {
		l = &sync.RWMutex{}
		b.locks[key] = l
	}
	return l
}

func (b *serializedTestBroadcaster) WithResourceKeys(_ context.Context, resourceKeys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
	sorted := append([]message.ResourceKey(nil), resourceKeys...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Domain != sorted[j].Domain {
			return sorted[i].Domain < sorted[j].Domain
		}
		return sorted[i].Key < sorted[j].Key
	})
	acquired := make([]struct {
		mu     *sync.RWMutex
		shared bool
	}, 0, len(sorted))
	for _, rk := range sorted {
		lockKey := fmt.Sprintf("%d:%s", rk.Domain, rk.Key)
		mu := b.getLock(lockKey)
		if rk.Shared {
			if !mu.TryRLock() {
				if b.onLockContended != nil {
					b.onLockContended(rk)
				}
				mu.RLock()
			}
		} else {
			if !mu.TryLock() {
				if b.onLockContended != nil {
					b.onLockContended(rk)
				}
				mu.Lock()
			}
		}
		acquired = append(acquired, struct {
			mu     *sync.RWMutex
			shared bool
		}{mu: mu, shared: rk.Shared})
	}
	return &serializedTestBroadcastAPI{
		owner:    b,
		acquired: acquired,
	}, nil
}

func (b *serializedTestBroadcaster) Close() {}

type serializedTestBroadcastAPI struct {
	owner    *serializedTestBroadcaster
	mu       sync.Mutex
	taken    bool
	acquired []struct {
		mu     *sync.RWMutex
		shared bool
	}
}

func (a *serializedTestBroadcastAPI) unlock() {
	for i := len(a.acquired) - 1; i >= 0; i-- {
		if a.acquired[i].shared {
			a.acquired[i].mu.RUnlock()
		} else {
			a.acquired[i].mu.Unlock()
		}
	}
}

func (a *serializedTestBroadcastAPI) Broadcast(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
	a.mu.Lock()
	a.taken = true
	a.mu.Unlock()
	// Mirror real broadcaster: ACK runs holding the resource keys and unlocks only when done.
	go func() {
		defer a.unlock()
		if a.owner.onBroadcast != nil {
			a.owner.onBroadcast(ctx, msg)
		}
	}()
	return &types.BroadcastAppendResult{}, nil
}

func (a *serializedTestBroadcastAPI) Close() {
	a.mu.Lock()
	alreadyTaken := a.taken
	a.taken = true
	a.mu.Unlock()
	if !alreadyTaken {
		a.unlock()
	}
}

func TestConcurrentLoadAndDropPartitionOrderASerialized(t *testing.T) {
	paramtable.Init()

	const (
		dbID          int64 = 1
		collID        int64 = 100
		defaultPartID int64 = 1000
		p1ID          int64 = 1001
		p2ID          int64 = 1002
		dbName              = "default"
		collName            = "test_coll"
		waitTimeout         = 5 * time.Second
	)

	cases := []struct {
		name           string
		loadPartitions []int64
	}{
		{name: "order_a_load_partitions_then_drop_partition", loadPartitions: []int64{p1ID}},
		{name: "order_a_load_collection_then_drop_partition", loadPartitions: []int64{defaultPartID, p1ID, p2ID}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
			require.NoError(t, err)
			loadManager := loadmgr.NewCollectionLoadManager(store, nil, nil)
			previous := qvresource.Resource()
			qvresource.Init(&qvresource.Resources{LoadConfigs: store, LoadManager: loadManager, ShardViews: &coordview.ShardViewRegistry{}})
			t.Cleanup(func() { qvresource.Init(previous) })

			ackPaused := make(chan struct{})
			releaseAck := make(chan struct{})
			ackExited := make(chan struct{})
			var ackStarted atomic.Bool
			var releaseAckOnce sync.Once
			unblockAck := func() {
				releaseAckOnce.Do(func() { close(releaseAck) })
			}

			ackDone := make(chan error, 1)
			waitingOnLock := make(chan message.ResourceKey, 1)
			var notifyWaitOnce sync.Once
			var dropBroadcasts atomic.Int32

			sb := newSerializedTestBroadcaster(
				func(ctx context.Context, msg message.BroadcastMutableMessage) {
					if msg.MessageType() == message.MessageTypeDropPartition {
						dropBroadcasts.Add(1)
						return
					}
					ackStarted.Store(true)
					defer close(ackExited)
					close(ackPaused)
					<-releaseAck
					alterMsg := message.MustAsBroadcastAlterLoadConfigMessageV2(msg)
					ackDone <- loadManager.ApplyLoadConfig(ctx, alterMsg.Header())
				},
				func(rk message.ResourceKey) {
					notifyWaitOnce.Do(func() {
						waitingOnLock <- rk
					})
				},
			)
			registerRootCoordTestBroadcaster(t, sb)
			// Register cleanup after broadcaster/qvresource cleanups so LIFO unblocks
			// and drains the ACK goroutine before restoring shared test state.
			t.Cleanup(func() {
				unblockAck()
				if ackStarted.Load() {
					select {
					case <-ackExited:
					case <-time.After(waitTimeout):
					}
				}
			})

			metaMock := rootcoordmocks.NewIMetaTable(t)
			metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, mock.Anything).
				Return(&model.Database{ID: dbID, Name: dbName}, nil).Maybe()
			metaMock.EXPECT().GetCollectionByName(mock.Anything, dbName, collName, mock.Anything, mock.Anything).
				Return(&model.Collection{
					DBID:                dbID,
					DBName:              dbName,
					CollectionID:        collID,
					Name:                collName,
					ShardsNum:           1,
					VirtualChannelNames: []string{"by-dev-rootcoord-dml_0_100v0"},
					Partitions: []*model.Partition{
						{PartitionID: defaultPartID, PartitionName: "_default", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
						{PartitionID: p1ID, PartitionName: "p1", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
						{PartitionID: p2ID, PartitionName: "p2", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
					},
				}, nil)
			core := &Core{meta: metaMock}

			// Step 1: LoadPartitions / LoadCollection acquires the shared ExclusiveCollectionName lock and pauses mid-ACK.
			loadBapi, err := broadcast.StartBroadcastWithResourceKeys(context.Background(),
				message.NewSharedDBNameResourceKey(dbName),
				message.NewExclusiveCollectionNameResourceKey(dbName, collName),
			)
			require.NoError(t, err)
			alterMsg := message.NewAlterLoadConfigMessageBuilderV2().
				WithHeader(&messagespb.AlterLoadConfigMessageHeader{
					DbId:         dbID,
					CollectionId: collID,
					PartitionIds: tc.loadPartitions,
					Replicas: []*messagespb.LoadReplicaConfig{
						{ReplicaId: 1000, ResourceGroupName: "__default_resource_group", Priority: commonpb.LoadPriority_HIGH},
					},
				}).
				WithBody(&messagespb.AlterLoadConfigMessageBody{}).
				WithControlChannelBroadcast().
				MustBuildBroadcast()
			_, err = loadBapi.Broadcast(context.Background(), alterMsg)
			require.NoError(t, err)
			loadBapi.Close() // no-op after Broadcast; ACK holds the lock.
			select {
			case <-ackPaused:
			case <-time.After(waitTimeout):
				t.Fatalf("timed out waiting for Load ACK to pause while holding ExclusiveCollectionName")
			}

			// Step 2: Launch concurrent DropPartition("p1"); wait deterministically until it blocks on ExclusiveCollectionName.
			dropDone := make(chan error, 1)
			go func() {
				dropDone <- core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
					DbName:         dbName,
					CollectionName: collName,
					PartitionName:  "p1",
				})
			}()

			select {
			case err := <-dropDone:
				t.Fatalf("DropPartition must block while Load ACK holds ExclusiveCollectionName, returned early: %v", err)
			case rk := <-waitingOnLock:
				require.Equal(t, message.NewExclusiveCollectionNameResourceKey(dbName, collName), rk)
			case <-time.After(waitTimeout):
				t.Fatalf("timed out waiting for DropPartition to contend on ExclusiveCollectionName")
			}
			select {
			case err := <-dropDone:
				t.Fatalf("DropPartition must remain blocked until Load ACK releases ExclusiveCollectionName, returned early: %v", err)
			default:
			}

			// Step 3: Release Load ACK -> commits LoadConfigStore -> releases ExclusiveCollectionName.
			unblockAck()
			select {
			case ackErr := <-ackDone:
				require.NoError(t, ackErr)
			case <-time.After(waitTimeout):
				t.Fatalf("timed out waiting for Load ACK to complete")
			}

			// Step 4: DropPartition unblocks and observes committed LoadConfig -> rejected with code=1100.
			var dropErr error
			select {
			case dropErr = <-dropDone:
			case <-time.After(waitTimeout):
				t.Fatalf("timed out waiting for DropPartition to finish after Load ACK released lock")
			}
			require.ErrorIs(t, dropErr, merr.ErrParameterInvalid)
			require.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(dropErr))
			require.ErrorContains(t, dropErr, "partition cannot be dropped, partition is loaded, please release it first")
			require.Zero(t, dropBroadcasts.Load())
		})
	}
}

type dropPartitionTestQVCatalog struct {
	listed []*viewpb.QueryViewOfShard
}

func (c *dropPartitionTestQVCatalog) ListQueryViews(context.Context) ([]*viewpb.QueryViewOfShard, error) {
	return c.listed, nil
}

func (c *dropPartitionTestQVCatalog) SaveQueryViews(context.Context, []*viewpb.QueryViewOfShard) error {
	return nil
}

type dropPartitionTestSyncer struct {
	mu    sync.Mutex
	views map[qviews.WorkNodeKey][]syncer.SyncView
}

func newDropPartitionTestSyncer() *dropPartitionTestSyncer {
	return &dropPartitionTestSyncer{views: make(map[qviews.WorkNodeKey][]syncer.SyncView)}
}

func (s *dropPartitionTestSyncer) SyncViews(_ context.Context, group syncer.SyncGroup) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for node, views := range group.ViewsByNode {
		s.views[node] = append(s.views[node], views...)
	}
	return nil
}

func (s *dropPartitionTestSyncer) Close() error { return nil }

func (s *dropPartitionTestSyncer) hasPushedState(node qviews.WorkNode, version qviews.QueryViewVersion, state qviews.QueryViewState) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sv := range s.views[node.Key()] {
		if sv.View.Version() == version && sv.View.State() == state {
			return true
		}
	}
	return false
}

func (s *dropPartitionTestSyncer) report(collID int64, node qviews.WorkNode, version qviews.QueryViewVersion, state qviews.QueryViewState) {
	s.mu.Lock()
	items := append([]syncer.SyncView(nil), s.views[node.Key()]...)
	s.mu.Unlock()
	for _, sv := range items {
		if sv.View.Version() != version {
			continue
		}
		meta := &viewpb.QueryViewMeta{
			CollectionId: collID,
			ReplicaId:    sv.View.ShardID().ReplicaID,
			Vchannel:     sv.View.ShardID().VChannel,
			Version:      version.IntoProto(),
			State:        viewpb.QueryViewState(state),
		}
		var resp qviews.QueryViewAtWorkNode
		switch n := node.(type) {
		case qviews.StreamingNode:
			resp = qviews.NewQueryViewAtStreamingNode(meta, &viewpb.QueryViewOfStreamingNode{})
		case qviews.QueryNode:
			resp = qviews.NewQueryViewAtQueryNode(meta, &viewpb.QueryViewOfQueryNode{NodeId: n.ID})
		}
		sv.OnSyncResponse(resp)
	}
}

func TestBroadcastDropPartitionAuthoritativeDBName(t *testing.T) {
	paramtable.Init()

	const (
		collID        int64 = 100
		defaultPartID int64 = 1000
		p1ID          int64 = 1001
		collName            = "test_coll"
	)

	cases := []struct {
		name            string
		collDBID        int64
		staleCollDBName string
		reqDBName       string
		lookupDBID      int64
		authoritativeDB string
	}{
		{
			name:            "stale_model_dbname_overridden_by_dbid_lookup",
			collDBID:        10,
			staleCollDBName: "stale_db",
			reqDBName:       "stale_db",
			lookupDBID:      10,
			authoritativeDB: "authoritative_db",
		},
		{
			name:            "legacy_non_dbid_resolves_to_default_db",
			collDBID:        util.NonDBID,
			staleCollDBName: "legacy_stale_db",
			reqDBName:       "",
			lookupDBID:      util.DefaultDBID,
			authoritativeDB: util.DefaultDBName,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
			require.NoError(t, err)
			previous := qvresource.Resource()
			qvresource.Init(&qvresource.Resources{LoadConfigs: store, ShardViews: &coordview.ShardViewRegistry{}})
			t.Cleanup(func() { qvresource.Init(previous) })

			coll := &model.Collection{
				DBID:                tc.collDBID,
				DBName:              tc.staleCollDBName,
				CollectionID:        collID,
				Name:                collName,
				ShardsNum:           1,
				VirtualChannelNames: []string{"by-dev-rootcoord-dml_0_100v0"},
				Partitions: []*model.Partition{
					{PartitionID: defaultPartID, PartitionName: "_default", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
					{PartitionID: p1ID, PartitionName: "p1", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
				},
			}

			metaMock := rootcoordmocks.NewIMetaTable(t)
			metaMock.EXPECT().GetCollectionByName(mock.Anything, tc.reqDBName, collName, mock.Anything, mock.Anything).
				Return(coll, nil)
			metaMock.EXPECT().GetDatabaseByID(mock.Anything, tc.lookupDBID, uint64(0)).
				Return(&model.Database{ID: tc.lookupDBID, Name: tc.authoritativeDB}, nil)

			var captured message.BroadcastMutableMessage
			bapi := mock_broadcaster.NewMockBroadcastAPI(t)
			bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
				func(_ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
					captured = msg
					return &types.BroadcastAppendResult{}, nil
				},
			).Once()
			bapi.EXPECT().Close().Return().Once()

			mb := mock_broadcaster.NewMockBroadcaster(t)
			mb.EXPECT().WithResourceKeys(
				mock.Anything,
				message.NewSharedDBNameResourceKey(tc.authoritativeDB),
				message.NewExclusiveCollectionNameResourceKey(tc.authoritativeDB, collName),
			).Return(bapi, nil).Once()
			mb.EXPECT().Close().Return().Maybe()
			registerRootCoordTestBroadcaster(t, mb)

			core := &Core{meta: metaMock}
			err = core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
				DbName:         tc.reqDBName,
				CollectionName: collName,
				PartitionName:  "p1",
			})
			require.NoError(t, err)
			require.NotNil(t, captured)
			dropMsg := message.MustAsBroadcastDropPartitionMessageV1(captured)
			require.Equal(t, tc.authoritativeDB, dropMsg.MustBody().GetDbName())
			require.Equal(t, collName, dropMsg.MustBody().GetCollectionName())
			mb.AssertExpectations(t)
		})
	}
}

func TestBroadcastDropPartitionPendingReleaseHandoff(t *testing.T) {
	paramtable.Init()

	const (
		dbID          int64 = 1
		collID        int64 = 100
		defaultPartID int64 = 1000
		p1ID          int64 = 1001
		p2ID          int64 = 1002
		p3ID          int64 = 1003
		dbName              = "default"
		collName            = "test_coll"
		vchannel            = "by-dev-rootcoord-dml_0_100v0"
	)

	store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	// V1 loads [p1, p2].
	require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
		DbID:         dbID,
		CollectionID: collID,
		PartitionIDs: []int64{p1ID, p2ID},
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
	}))
	v1 := store.GetConfigVersion(collID)

	// Partial ReleasePartitions updates LoadConfigStore to V2 ([p2] only),
	// while an older serving QueryView at V1 is still Up (handoff pending / timed out).
	require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
		DbID:         dbID,
		CollectionID: collID,
		PartitionIDs: []int64{p2ID},
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
	}))
	v2 := store.GetConfigVersion(collID)
	require.Greater(t, v2, v1)

	qn := qviews.QueryNode{ID: 11}
	sn := qviews.StreamingNode{PChannel: "by-dev-rootcoord-dml_0"}
	v1View := qviews.NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
		CollectionId: collID,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 1},
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: vchannel,
			Partitions: []*viewpb.DataViewOfPartition{
				{PartitionId: p1ID, SegmentIds: []int64{5001}},
				{PartitionId: p2ID, SegmentIds: []int64{5002}},
			},
		}},
	}, vchannel).
		SetQueryVersion(1).
		SetAssignments(map[int64]map[int64][]int64{qn.ID: {p1ID: {5001}, p2ID: {5002}}}).
		SetLoadInfoVersion(v1).
		Build()
	v1View.Meta.State = viewpb.QueryViewState_QueryViewStateUp

	testSyncer := newDropPartitionTestSyncer()
	registry, err := coordview.RecoverShardViewRegistry(t.Context(), &dropPartitionTestQVCatalog{listed: []*viewpb.QueryViewOfShard{v1View}}, testSyncer)
	require.NoError(t, err)
	t.Cleanup(registry.Close)

	previous := qvresource.Resource()
	qvresource.Init(&qvresource.Resources{LoadConfigs: store, ShardViews: registry})
	t.Cleanup(func() { qvresource.Init(previous) })

	coll := &model.Collection{
		DBID:                dbID,
		DBName:              dbName,
		CollectionID:        collID,
		Name:                collName,
		ShardsNum:           1,
		VirtualChannelNames: []string{vchannel},
		Partitions: []*model.Partition{
			{PartitionID: defaultPartID, PartitionName: "_default", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
			{PartitionID: p1ID, PartitionName: "p1", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
			{PartitionID: p2ID, PartitionName: "p2", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
			{PartitionID: p3ID, PartitionName: "p3", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
		},
	}

	metaMock := rootcoordmocks.NewIMetaTable(t)
	metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, mock.Anything).
		Return(&model.Database{ID: dbID, Name: dbName}, nil)
	metaMock.EXPECT().GetCollectionByName(mock.Anything, dbName, collName, mock.Anything, mock.Anything).
		Return(coll, nil)

	var broadcasts int
	bapi := mock_broadcaster.NewMockBroadcastAPI(t)
	bapi.EXPECT().Close().Return()
	bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			broadcasts++
			return &types.BroadcastAppendResult{}, nil
		},
	)
	mb := mock_broadcaster.NewMockBroadcaster(t)
	mb.EXPECT().WithResourceKeys(
		mock.Anything,
		message.NewSharedDBNameResourceKey(dbName),
		message.NewExclusiveCollectionNameResourceKey(dbName, collName),
	).Return(bapi, nil)
	mb.EXPECT().Close().Return().Maybe()
	registerRootCoordTestBroadcaster(t, mb)

	core := &Core{meta: metaMock}

	// Step 1: Desired LoadConfig already excludes p1, but V1 is still Up -> DropPartition("p1") MUST be rejected
	// with ErrCollectionDDLConflict (code 113, SystemError, non-retriable).
	err = core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
		DbName:         dbName,
		CollectionName: collName,
		PartitionName:  "p1",
	})
	require.ErrorIs(t, err, merr.ErrCollectionDDLConflict)
	require.Equal(t, int32(113), merr.Code(err))
	require.Equal(t, merr.SystemError, merr.GetErrorType(err))
	status := merr.Status(err)
	require.NotEqual(t, "true", status.GetExtraInfo()[merr.InputErrorFlagKey])
	require.False(t, status.GetRetriable())
	require.False(t, merr.IsRetryableErr(merr.Error(status)))
	require.Zero(t, broadcasts)

	// Step 2: Dropping an unrelated partition p3 (in neither V1 nor V2) is still allowed immediately.
	err = core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
		DbName:         dbName,
		CollectionName: collName,
		PartitionName:  "p3",
	})
	require.NoError(t, err)
	require.Equal(t, 1, broadcasts)

	// Step 3: Complete handoff to V2 ([p2] only) on the shard -> V2 reaches Up, V1 moves to Down
	// (SN has NOT confirmed V1 Down yet) -> DropPartition("p1") MUST STILL reject with 113!
	mgr := registry.Get(qviews.ShardID{ReplicaID: 1, VChannel: vchannel})
	require.NotNil(t, mgr)
	v1Ver := qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1}
	v2Builder := qviews.NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
		CollectionId: collID,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 2},
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel:   vchannel,
			Partitions: []*viewpb.DataViewOfPartition{{PartitionId: p2ID, SegmentIds: []int64{5002}}},
		}},
	}, vchannel).
		SetAssignments(map[int64]map[int64][]int64{qn.ID: {p2ID: {5002}}}).
		SetLoadInfoVersion(v2)
	require.NoError(t, mgr.AddPreparing(t.Context(), v2Builder))
	v2Ver := qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 2}, QueryVersion: 1}
	require.Eventually(t, func() bool {
		testSyncer.report(collID, qn, v2Ver, qviews.QueryViewStateReady)
		testSyncer.report(collID, sn, v2Ver, qviews.QueryViewStateReady)
		testSyncer.report(collID, sn, v2Ver, qviews.QueryViewStateUp)
		stat := mgr.Stats()
		return stat.UpLoadInfoVersion == v2 && testSyncer.hasPushedState(sn, v1Ver, qviews.QueryViewStateDown)
	}, 5*time.Second, 10*time.Millisecond)

	err = core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
		DbName:         dbName,
		CollectionName: collName,
		PartitionName:  "p1",
	})
	require.ErrorIs(t, err, merr.ErrCollectionDDLConflict)
	require.Equal(t, int32(113), merr.Code(err))
	require.Equal(t, 1, broadcasts)

	// Step 4: Once SN confirms V1 Down, DropPartition("p1") succeeds immediately.
	require.Eventually(t, func() bool {
		testSyncer.report(collID, sn, v1Ver, qviews.QueryViewStateDown)
		return !registry.HasActiveViewForPartition(collID, p1ID, func(version uint64) bool {
			return store.VersionContainsPartition(collID, version, p1ID)
		})
	}, 5*time.Second, 10*time.Millisecond)

	err = core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
		DbName:         dbName,
		CollectionName: collName,
		PartitionName:  "p1",
	})
	require.NoError(t, err)
	require.Equal(t, 2, broadcasts)
}

type blockingTestDataViewRef struct{}

func (blockingTestDataViewRef) DataView() *viewpb.DataViewOfCollection { return nil }
func (blockingTestDataViewRef) Version() *viewpb.DataVersion           { return nil }
func (blockingTestDataViewRef) Stats(int64) (qviews.SegmentStats, bool) {
	return qviews.SegmentStats{}, false
}
func (blockingTestDataViewRef) Deref() {}

type blockingTestDataViewRefProvider struct {
	onGet func(ctx context.Context, collectionID int64, version *viewpb.DataVersion) (qviews.DataViewRef, error)
}

func (p *blockingTestDataViewRefProvider) Get(ctx context.Context, collectionID int64, version *viewpb.DataVersion) (qviews.DataViewRef, error) {
	if p.onGet != nil {
		return p.onGet(ctx, collectionID, version)
	}
	return blockingTestDataViewRef{}, nil
}

func TestBroadcastDropPartitionStalePrepareRejectedAfterPartialRelease(t *testing.T) {
	paramtable.Init()

	const (
		dbID          int64 = 1
		collID        int64 = 100
		defaultPartID int64 = 1000
		p1ID          int64 = 1001
		p2ID          int64 = 1002
		dbName              = "default"
		collName            = "test_coll"
		vchannel            = "by-dev-rootcoord-dml_0_100v0"
	)

	store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
		DbID:         dbID,
		CollectionID: collID,
		PartitionIDs: []int64{p1ID, p2ID},
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
	}))
	v1 := store.GetConfigVersion(collID)

	preparePaused, resumePrepare := make(chan struct{}), make(chan struct{})
	resumeOnce := sync.OnceFunc(func() { close(resumePrepare) })
	t.Cleanup(resumeOnce)
	dvProvider := &blockingTestDataViewRefProvider{
		onGet: func(_ context.Context, _ int64, _ *viewpb.DataVersion) (qviews.DataViewRef, error) {
			close(preparePaused)
			<-resumePrepare
			return blockingTestDataViewRef{}, nil
		},
	}

	testSyncer := newDropPartitionTestSyncer()
	registry, err := coordview.RecoverShardViewRegistryWithDataViews(t.Context(), &dropPartitionTestQVCatalog{}, testSyncer, dvProvider, store)
	require.NoError(t, err)
	t.Cleanup(registry.Close)

	previous := qvresource.Resource()
	qvresource.Init(&qvresource.Resources{LoadConfigs: store, ShardViews: registry})
	t.Cleanup(func() { qvresource.Init(previous) })

	// Step 1: Initial V1 Prepare ({p1, p2}) passes Ensure and pauses before registration.
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: vchannel}
	mgr := registry.Ensure(shardID)
	v1Builder := qviews.NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
		CollectionId: collID,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 1},
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: vchannel,
			Partitions: []*viewpb.DataViewOfPartition{
				{PartitionId: p1ID, SegmentIds: []int64{5001}},
				{PartitionId: p2ID, SegmentIds: []int64{5002}},
			},
		}},
	}, vchannel).
		SetAssignments(map[int64]map[int64][]int64{11: {p1ID: {5001}, p2ID: {5002}}}).
		SetLoadInfoVersion(v1)
	prepareDone := make(chan error, 1)
	go func() { prepareDone <- mgr.AddPreparing(t.Context(), v1Builder) }()
	select {
	case <-preparePaused:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for V1 Prepare to pause before registration")
	}

	// Step 2: Partial ReleasePartitions publishes V2 ({p2} only), then DropPartition("p1") runs.
	require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
		DbID:         dbID,
		CollectionID: collID,
		PartitionIDs: []int64{p2ID},
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
	}))
	v2 := store.GetConfigVersion(collID)
	require.Greater(t, v2, v1)

	coll := &model.Collection{
		DBID:                dbID,
		DBName:              dbName,
		CollectionID:        collID,
		Name:                collName,
		ShardsNum:           1,
		VirtualChannelNames: []string{vchannel},
		Partitions: []*model.Partition{
			{PartitionID: defaultPartID, PartitionName: "_default", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
			{PartitionID: p1ID, PartitionName: "p1", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
			{PartitionID: p2ID, PartitionName: "p2", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
		},
	}
	metaMock := rootcoordmocks.NewIMetaTable(t)
	metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, mock.Anything).Return(&model.Database{ID: dbID, Name: dbName}, nil)
	metaMock.EXPECT().GetCollectionByName(mock.Anything, dbName, collName, mock.Anything, mock.Anything).Return(coll, nil)

	bapi := mock_broadcaster.NewMockBroadcastAPI(t)
	bapi.EXPECT().Close().Return().Once()
	bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).Return(&types.BroadcastAppendResult{}, nil).Once()
	mb := mock_broadcaster.NewMockBroadcaster(t)
	mb.EXPECT().WithResourceKeys(
		mock.Anything,
		message.NewSharedDBNameResourceKey(dbName),
		message.NewExclusiveCollectionNameResourceKey(dbName, collName),
	).Return(bapi, nil).Once()
	mb.EXPECT().Close().Return().Maybe()
	registerRootCoordTestBroadcaster(t, mb)

	core := &Core{meta: metaMock}
	require.NoError(t, core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
		DbName:         dbName,
		CollectionName: collName,
		PartitionName:  "p1",
	}))

	// Step 3: Resume paused V1 Prepare -> MUST be rejected as stale and never register V1.
	resumeOnce()
	select {
	case err = <-prepareDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for V1 Prepare to finish")
	}
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.False(t, registry.HasActiveViewForPartition(collID, p1ID, func(version uint64) bool {
		return store.VersionContainsPartition(collID, version, p1ID)
	}))
}

func TestBroadcastDropPartitionPreemptedDroppingViewStillBlocksUntilSNConfirms(t *testing.T) {
	paramtable.Init()

	const (
		dbID          int64 = 1
		collID        int64 = 100
		defaultPartID int64 = 1000
		p1ID          int64 = 1001
		p2ID          int64 = 1002
		dbName              = "default"
		collName            = "test_coll"
		vchannel            = "by-dev-rootcoord-dml_0_100v0"
	)

	store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
		DbID:         dbID,
		CollectionID: collID,
		PartitionIDs: []int64{p1ID, p2ID},
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
	}))
	v1 := store.GetConfigVersion(collID)

	qn := qviews.QueryNode{ID: 11}
	sn := qviews.StreamingNode{PChannel: "by-dev-rootcoord-dml_0"}
	testSyncer := newDropPartitionTestSyncer()
	registry, err := coordview.RecoverShardViewRegistryWithDataViews(t.Context(), &dropPartitionTestQVCatalog{}, testSyncer, &blockingTestDataViewRefProvider{}, store)
	require.NoError(t, err)
	t.Cleanup(registry.Close)

	previous := qvresource.Resource()
	qvresource.Init(&qvresource.Resources{LoadConfigs: store, ShardViews: registry})
	t.Cleanup(func() { qvresource.Init(previous) })

	// Drive V1 to Ready on Coord (SN may have persisted Up while its Up report is delayed).
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: vchannel}
	mgr := registry.Ensure(shardID)
	v1Builder := qviews.NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
		CollectionId: collID,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 1},
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: vchannel,
			Partitions: []*viewpb.DataViewOfPartition{
				{PartitionId: p1ID, SegmentIds: []int64{5001}},
				{PartitionId: p2ID, SegmentIds: []int64{5002}},
			},
		}},
	}, vchannel).
		SetAssignments(map[int64]map[int64][]int64{qn.ID: {p1ID: {5001}, p2ID: {5002}}}).
		SetLoadInfoVersion(v1)
	require.NoError(t, mgr.AddPreparing(t.Context(), v1Builder))
	v1Ver := qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1}
	require.Eventually(t, func() bool {
		testSyncer.report(collID, qn, v1Ver, qviews.QueryViewStateReady)
		testSyncer.report(collID, sn, v1Ver, qviews.QueryViewStateReady)
		return testSyncer.hasPushedState(sn, v1Ver, qviews.QueryViewStateUp)
	}, 5*time.Second, 10*time.Millisecond)

	// Partial ReleasePartitions publishes V2 ([p2] only), and V2 preempts V1:
	// V1 moves Ready -> Unrecoverable -> Dropping while Dropped ACK from SN is undelivered
	// and V2 is still Preparing (not Up yet).
	require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
		DbID:         dbID,
		CollectionID: collID,
		PartitionIDs: []int64{p2ID},
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
	}))
	v2 := store.GetConfigVersion(collID)
	v2Builder := qviews.NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
		CollectionId: collID,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 2},
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel:   vchannel,
			Partitions: []*viewpb.DataViewOfPartition{{PartitionId: p2ID, SegmentIds: []int64{5002}}},
		}},
	}, vchannel).
		SetAssignments(map[int64]map[int64][]int64{qn.ID: {p2ID: {5002}}}).
		SetLoadInfoVersion(v2)
	require.NoError(t, mgr.AddPreparing(t.Context(), v2Builder))
	require.Eventually(t, func() bool {
		return testSyncer.hasPushedState(sn, v1Ver, qviews.QueryViewStateDropped)
	}, 5*time.Second, 10*time.Millisecond)

	coll := &model.Collection{
		DBID:                dbID,
		DBName:              dbName,
		CollectionID:        collID,
		Name:                collName,
		ShardsNum:           1,
		VirtualChannelNames: []string{vchannel},
		Partitions: []*model.Partition{
			{PartitionID: defaultPartID, PartitionName: "_default", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
			{PartitionID: p1ID, PartitionName: "p1", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
			{PartitionID: p2ID, PartitionName: "p2", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
		},
	}
	metaMock := rootcoordmocks.NewIMetaTable(t)
	metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, mock.Anything).Return(&model.Database{ID: dbID, Name: dbName}, nil)
	metaMock.EXPECT().GetCollectionByName(mock.Anything, dbName, collName, mock.Anything, mock.Anything).Return(coll, nil)

	var broadcasts int
	bapi := mock_broadcaster.NewMockBroadcastAPI(t)
	bapi.EXPECT().Close().Return()
	bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			broadcasts++
			return &types.BroadcastAppendResult{}, nil
		},
	)
	mb := mock_broadcaster.NewMockBroadcaster(t)
	mb.EXPECT().WithResourceKeys(
		mock.Anything,
		message.NewSharedDBNameResourceKey(dbName),
		message.NewExclusiveCollectionNameResourceKey(dbName, collName),
	).Return(bapi, nil)
	mb.EXPECT().Close().Return().Maybe()
	registerRootCoordTestBroadcaster(t, mb)

	core := &Core{meta: metaMock}

	// V1 is Dropping without SN Dropped confirmation and V2 is not Up yet -> MUST reject with 113 SystemError non-retriable.
	err = core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
		DbName:         dbName,
		CollectionName: collName,
		PartitionName:  "p1",
	})
	require.ErrorIs(t, err, merr.ErrCollectionDDLConflict)
	require.Equal(t, int32(113), merr.Code(err))
	require.Equal(t, merr.SystemError, merr.GetErrorType(err))
	status := merr.Status(err)
	require.NotEqual(t, "true", status.GetExtraInfo()[merr.InputErrorFlagKey])
	require.False(t, status.GetRetriable())
	require.False(t, merr.IsRetryableErr(merr.Error(status)))
	require.Zero(t, broadcasts)

	// Once SN confirms Dropped for V1, DropPartition("p1") succeeds immediately even before V2 reaches Up.
	require.Eventually(t, func() bool {
		testSyncer.report(collID, sn, v1Ver, qviews.QueryViewStateDropped)
		return !registry.HasActiveViewForPartition(collID, p1ID, func(version uint64) bool {
			return store.VersionContainsPartition(collID, version, p1ID)
		})
	}, 5*time.Second, 10*time.Millisecond)

	require.NoError(t, core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
		DbName:         dbName,
		CollectionName: collName,
		PartitionName:  "p1",
	}))
	require.Equal(t, 1, broadcasts)
}
