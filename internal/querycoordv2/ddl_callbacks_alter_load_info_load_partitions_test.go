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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	metastoremocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v2/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v2/util"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

const loadPartitionsTestWaitTimeout = 5 * time.Second

func expectedCollectionResourceKeys(dbName, collName string) []message.ResourceKey {
	return []message.ResourceKey{
		message.NewSharedDBNameResourceKey(dbName),
		message.NewExclusiveCollectionNameResourceKey(dbName, collName),
	}
}

type resourceKeyRecorder struct {
	mu    sync.Mutex
	calls [][]message.ResourceKey
}

func (r *resourceKeyRecorder) record(rks []message.ResourceKey) {
	cp := append([]message.ResourceKey(nil), rks...)
	r.mu.Lock()
	r.calls = append(r.calls, cp)
	r.mu.Unlock()
}

func (r *resourceKeyRecorder) snapshot() [][]message.ResourceKey {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]message.ResourceKey, len(r.calls))
	copy(out, r.calls)
	return out
}

func waitForSignal(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(loadPartitionsTestWaitTimeout):
		require.FailNowf(t, "timed out waiting for signal", "waiting for %s", desc)
	}
}

func waitForError(t *testing.T, ch <-chan error, desc string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(loadPartitionsTestWaitTimeout):
		require.FailNowf(t, "timed out waiting for result", "waiting for %s", desc)
		return nil
	}
}

func newTestLoadServer(t *testing.T) (*Server, *meta.MockBroker) {
	t.Helper()

	origWAL := streaming.WAL()
	wal := mock_streaming.NewMockWALAccesser(t)
	wal.EXPECT().ControlChannel().Return("_ctrl_channel").Maybe()
	streaming.SetWALForTest(wal)
	t.Cleanup(func() { streaming.SetWALForTest(origWAL) })

	nodeMgr := session.NewNodeManager()
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 1}))
	catalog := metastoremocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil).Once()
	metaMgr := meta.NewMeta(params.RandomIncrementIDAllocator(), catalog, nodeMgr)
	metaMgr.HandleNodeUp(context.Background(), 1)

	broker := meta.NewMockBroker(t)
	server := &Server{
		meta:    metaMgr,
		nodeMgr: nodeMgr,
		broker:  broker,
	}
	return server, broker
}

func TestBroadcastLoadPartitionsValidatesActivePartitions(t *testing.T) {
	paramtable.Init()

	const (
		dbID          int64 = 1
		dbName              = util.DefaultDBName
		collName            = "test_load_partitions_race"
		collectionID  int64 = 100
		defaultPartID int64 = 10
		p1ID          int64 = 20
		p2ID          int64 = 30
	)

	makeCollectionResp := func() *milvuspb.DescribeCollectionResponse {
		return &milvuspb.DescribeCollectionResponse{
			DbId:                dbID,
			DbName:              dbName,
			CollectionID:        collectionID,
			CollectionName:      collName,
			VirtualChannelNames: []string{"v0", "v1"},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				},
			},
		}
	}

	setupServer := func(t *testing.T, expectBroadcast bool) (*Server, *meta.MockBroker, *mock_broadcaster.MockBroadcastAPI, *resourceKeyRecorder, *[]int64) {
		t.Helper()
		server, broker := newTestLoadServer(t)
		broker.EXPECT().DescribeCollection(mock.Anything, collectionID).Return(makeCollectionResp(), nil).Times(2)

		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Once()
		var broadcastedPartitions []int64
		if expectBroadcast {
			bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
				func(_ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
					alterMsg := message.MustAsBroadcastAlterLoadConfigMessageV2(msg)
					broadcastedPartitions = append([]int64(nil), alterMsg.Header().GetPartitionIds()...)
					return &types.BroadcastAppendResult{}, nil
				},
			).Once()
		}

		recorder := &resourceKeyRecorder{}
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				recorder.record(rks)
				return bapi, nil
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		return server, broker, bapi, recorder, &broadcastedPartitions
	}

	t.Run("rejects_dropped_or_missing_partition", func(t *testing.T) {
		server, broker, bapi, recorder, _ := setupServer(t, false)
		broker.EXPECT().GetPartitions(mock.Anything, collectionID).
			Return([]int64{defaultPartID, p2ID}, nil).Once()

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:   collectionID,
			PartitionIDs:   []int64{p1ID},
			ReplicaNumber:  1,
			ResourceGroups: []string{meta.DefaultResourceGroupName},
		})
		require.ErrorIs(t, err, merr.ErrPartitionNotFound)
		assert.Equal(t, int32(200), merr.Code(err))
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("rejects_mixed_active_and_dropped_partitions", func(t *testing.T) {
		server, broker, bapi, recorder, _ := setupServer(t, false)
		broker.EXPECT().GetPartitions(mock.Anything, collectionID).
			Return([]int64{defaultPartID, p2ID}, nil).Once()

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:   collectionID,
			PartitionIDs:   []int64{p2ID, p1ID},
			ReplicaNumber:  1,
			ResourceGroups: []string{meta.DefaultResourceGroupName},
		})
		require.ErrorIs(t, err, merr.ErrPartitionNotFound)
		assert.Equal(t, int32(200), merr.Code(err))
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("propagates_get_partitions_error", func(t *testing.T) {
		server, broker, bapi, recorder, _ := setupServer(t, false)
		brokerErr := errors.New("rootcoord show partitions failed")
		broker.EXPECT().GetPartitions(mock.Anything, collectionID).
			Return(nil, brokerErr).Once()

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:   collectionID,
			PartitionIDs:   []int64{p1ID},
			ReplicaNumber:  1,
			ResourceGroups: []string{meta.DefaultResourceGroupName},
		})
		require.ErrorIs(t, err, brokerErr)
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("succeeds_when_single_requested_partition_is_active", func(t *testing.T) {
		server, broker, bapi, recorder, broadcastedPartitions := setupServer(t, true)
		broker.EXPECT().GetPartitions(mock.Anything, collectionID).
			Return([]int64{defaultPartID, p1ID, p2ID}, nil).Once()

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:   collectionID,
			PartitionIDs:   []int64{p1ID},
			ReplicaNumber:  1,
			ResourceGroups: []string{meta.DefaultResourceGroupName},
		})
		require.NoError(t, err)
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
		assert.ElementsMatch(t, []int64{p1ID}, *broadcastedPartitions)
	})

	t.Run("succeeds_when_all_requested_partitions_are_active", func(t *testing.T) {
		server, broker, bapi, recorder, broadcastedPartitions := setupServer(t, true)
		broker.EXPECT().GetPartitions(mock.Anything, collectionID).
			Return([]int64{defaultPartID, p1ID, p2ID, 40}, nil).Once()

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:   collectionID,
			PartitionIDs:   []int64{p1ID, p2ID},
			ReplicaNumber:  1,
			ResourceGroups: []string{meta.DefaultResourceGroupName},
		})
		require.NoError(t, err)
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
		assert.ElementsMatch(t, []int64{p1ID, p2ID}, *broadcastedPartitions)
	})
}

func TestShowLoadPartitionsSemanticsForDropPartitionCheck(t *testing.T) {
	paramtable.Init()
	origFailedLoadCache := meta.GlobalFailedLoadCache
	meta.GlobalFailedLoadCache = meta.NewFailedLoadCache()
	t.Cleanup(func() { meta.GlobalFailedLoadCache = origFailedLoadCache })

	const (
		collID        int64 = 200
		defaultPartID int64 = 210
		p1ID          int64 = 220
		p2ID          int64 = 230
	)

	catalog := metastoremocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().SaveCollection(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().SaveCollection(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().SavePartition(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().ReleasePartition(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().ReleaseCollection(mock.Anything, mock.Anything).Return(nil).Maybe()

	m := &meta.Meta{
		CollectionManager: meta.NewCollectionManager(catalog),
	}
	server := &Server{meta: m}
	server.UpdateStateCode(commonpb.StateCode_Healthy)

	ctx := context.Background()
	checkPart := func(partID int64) (*querypb.ShowPartitionsResponse, error) {
		resp, err := server.ShowLoadPartitions(ctx, &querypb.ShowPartitionsRequest{
			CollectionID: collID,
			PartitionIDs: []int64{partID},
		})
		require.NoError(t, err)
		return resp, merr.CheckRPCCall(resp, err)
	}

	// (a) Collection not loaded -> ErrPartitionNotLoaded.
	_, err := checkPart(p1ID)
	require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)

	// (b) Other partition (p2) loaded while p1 is not loaded -> ErrPartitionNotLoaded for p1, Success for p2.
	require.NoError(t, m.PutCollection(ctx, &meta.Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{
			CollectionID:  collID,
			ReplicaNumber: 1,
			Status:        querypb.LoadStatus_Loading,
			LoadType:      querypb.LoadType_LoadCollection,
		},
	}, &meta.Partition{
		PartitionLoadInfo: &querypb.PartitionLoadInfo{
			CollectionID:  collID,
			PartitionID:   p2ID,
			ReplicaNumber: 1,
			Status:        querypb.LoadStatus_Loading,
		},
	}))
	_, err = checkPart(p1ID)
	require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
	resp, err := checkPart(p2ID)
	require.NoError(t, err)
	assert.Equal(t, []int64{p2ID}, resp.GetPartitionIDs())
	assert.Equal(t, []int64{0}, resp.GetInMemoryPercentages())

	// (c) p1 loaded via LoadPartitions at 0% (Loading) alongside p2 -> Success with p1ID in PartitionIDs.
	require.NoError(t, m.PutCollection(ctx, &meta.Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{
			CollectionID:  collID,
			ReplicaNumber: 1,
			Status:        querypb.LoadStatus_Loading,
			LoadType:      querypb.LoadType_LoadCollection,
		},
	}, &meta.Partition{
		PartitionLoadInfo: &querypb.PartitionLoadInfo{
			CollectionID:  collID,
			PartitionID:   p1ID,
			ReplicaNumber: 1,
			Status:        querypb.LoadStatus_Loading,
		},
	}))
	resp, err = checkPart(p1ID)
	require.NoError(t, err)
	assert.Equal(t, []int64{p1ID}, resp.GetPartitionIDs())
	assert.Equal(t, []int64{0}, resp.GetInMemoryPercentages())

	// Updated to 100% -> still Success with p1ID.
	require.NoError(t, m.UpdatePartitionLoadPercent(ctx, p1ID, 100))
	resp, err = checkPart(p1ID)
	require.NoError(t, err)
	assert.Equal(t, []int64{p1ID}, resp.GetPartitionIDs())
	assert.Equal(t, []int64{100}, resp.GetInMemoryPercentages())

	// Partial release removes p1 while p2 remains loaded -> p1 is ErrPartitionNotLoaded, p2 still Success.
	require.NoError(t, m.RemovePartition(ctx, collID, p1ID))
	_, err = checkPart(p1ID)
	require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
	resp, err = checkPart(p2ID)
	require.NoError(t, err)
	assert.Equal(t, []int64{p2ID}, resp.GetPartitionIDs())

	// Releasing the last remaining partition (p2) -> ErrPartitionNotLoaded.
	require.NoError(t, m.RemovePartition(ctx, collID, p2ID))
	_, err = checkPart(p2ID)
	require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)

	// (d) LoadCollection puts all active partitions [defaultPartID, p1ID, p2ID] at 0% -> Success with p1ID.
	require.NoError(t, m.PutCollection(ctx, &meta.Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{
			CollectionID:  collID,
			ReplicaNumber: 1,
			Status:        querypb.LoadStatus_Loading,
			LoadType:      querypb.LoadType_LoadCollection,
		},
	},
		&meta.Partition{PartitionLoadInfo: &querypb.PartitionLoadInfo{CollectionID: collID, PartitionID: defaultPartID, ReplicaNumber: 1, Status: querypb.LoadStatus_Loading}},
		&meta.Partition{PartitionLoadInfo: &querypb.PartitionLoadInfo{CollectionID: collID, PartitionID: p1ID, ReplicaNumber: 1, Status: querypb.LoadStatus_Loading}},
		&meta.Partition{PartitionLoadInfo: &querypb.PartitionLoadInfo{CollectionID: collID, PartitionID: p2ID, ReplicaNumber: 1, Status: querypb.LoadStatus_Loading}},
	))
	resp, err = checkPart(p1ID)
	require.NoError(t, err)
	assert.Equal(t, []int64{p1ID}, resp.GetPartitionIDs())
	assert.Equal(t, []int64{0}, resp.GetInMemoryPercentages())

	// Full release removes collection and all partitions -> ErrPartitionNotLoaded.
	require.NoError(t, m.CollectionManager.RemoveCollection(ctx, collID))
	_, err = checkPart(p1ID)
	require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
	_, err = checkPart(p2ID)
	require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
}

func TestBroadcastLoadRelocksOnConcurrentRenameCollection(t *testing.T) {
	paramtable.Init()

	const (
		dbID          int64 = 1
		collectionID  int64 = 300
		defaultPartID int64 = 310
		p1ID          int64 = 320
	)

	makeDesc := func(dbName, collName string) *milvuspb.DescribeCollectionResponse {
		return &milvuspb.DescribeCollectionResponse{
			DbId:                dbID,
			DbName:              dbName,
			CollectionID:        collectionID,
			CollectionName:      collName,
			VirtualChannelNames: []string{"v0"},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				},
			},
		}
	}

	type renameCase struct {
		name          string
		beforeDB      string
		beforeColl    string
		expectedLock1 []message.ResourceKey
		afterDB       string
		afterColl     string
		expectedLock2 []message.ResourceKey
	}

	renameCases := []renameCase{
		{
			name:          "relocks_after_rename_with_empty_db_normalization",
			beforeDB:      "",
			beforeColl:    "coll_a",
			expectedLock1: expectedCollectionResourceKeys(util.DefaultDBName, "coll_a"),
			afterDB:       util.DefaultDBName,
			afterColl:     "coll_b",
			expectedLock2: expectedCollectionResourceKeys(util.DefaultDBName, "coll_b"),
		},
		{
			name:          "relocks_after_pure_cross_db_rename",
			beforeDB:      "db1",
			beforeColl:    "coll_a",
			expectedLock1: expectedCollectionResourceKeys("db1", "coll_a"),
			afterDB:       "db2",
			afterColl:     "coll_a",
			expectedLock2: expectedCollectionResourceKeys("db2", "coll_a"),
		},
	}

	for _, isLoadPartitions := range []bool{true, false} {
		opName := "LoadCollection"
		if isLoadPartitions {
			opName = "LoadPartitions"
		}

		for _, rc := range renameCases {
			t.Run(opName+"/"+rc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), loadPartitionsTestWaitTimeout)
				t.Cleanup(cancel)

				server, broker := newTestLoadServer(t)

				var mu sync.Mutex
				current := makeDesc(rc.beforeDB, rc.beforeColl)

				broker.EXPECT().DescribeCollection(mock.Anything, collectionID).RunAndReturn(
					func(context.Context, int64) (*milvuspb.DescribeCollectionResponse, error) {
						mu.Lock()
						defer mu.Unlock()
						return current, nil
					},
				).Times(4)
				broker.EXPECT().GetPartitions(mock.Anything, collectionID).
					Return([]int64{defaultPartID, p1ID}, nil).Once()

				staleBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
				staleBAPI.EXPECT().Close().Return().Once()

				freshBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
				freshBAPI.EXPECT().Close().Return().Once()
				freshBAPI.EXPECT().Broadcast(mock.Anything, mock.Anything).Return(&types.BroadcastAppendResult{}, nil).Once()

				recorder := &resourceKeyRecorder{}
				var lockCalls atomic.Int32
				barrierEntered := make(chan struct{})
				barrierRelease := make(chan struct{})
				var releaseOnce sync.Once
				releaseBarrier := func() { releaseOnce.Do(func() { close(barrierRelease) }) }
				t.Cleanup(releaseBarrier)

				patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
					func(callCtx context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
						recorder.record(rks)
						switch lockCalls.Add(1) {
						case 1:
							close(barrierEntered)
							select {
							case <-barrierRelease:
							case <-callCtx.Done():
								return nil, callCtx.Err()
							}
							return staleBAPI, nil
						case 2:
							return freshBAPI, nil
						default:
							return nil, errors.New("unexpected lock acquisition attempt")
						}
					},
				).Build()
				t.Cleanup(func() { patch.UnPatch() })

				errCh := make(chan error, 1)
				go func() {
					if isLoadPartitions {
						errCh <- server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(ctx, &querypb.LoadPartitionsRequest{
							CollectionID:   collectionID,
							PartitionIDs:   []int64{p1ID},
							ReplicaNumber:  1,
							ResourceGroups: []string{meta.DefaultResourceGroupName},
						})
					} else {
						errCh <- server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(ctx, &querypb.LoadCollectionRequest{
							CollectionID:   collectionID,
							ReplicaNumber:  1,
							ResourceGroups: []string{meta.DefaultResourceGroupName},
						})
					}
				}()

				waitForSignal(t, barrierEntered, "rename barrierEntered")
				mu.Lock()
				current = makeDesc(rc.afterDB, rc.afterColl)
				mu.Unlock()
				releaseBarrier()

				require.NoError(t, waitForError(t, errCh, "load result"))
				require.Equal(t, int32(2), lockCalls.Load())
				require.Equal(t, [][]message.ResourceKey{rc.expectedLock1, rc.expectedLock2}, recorder.snapshot())
				staleBAPI.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
				freshBAPI.AssertNumberOfCalls(t, "Broadcast", 1)
			})
		}

		t.Run(opName+"/retry_exhaustion_closes_all_stale_locks_with_zero_broadcasts", func(t *testing.T) {
			server, broker := newTestLoadServer(t)

			var mu sync.Mutex
			version := 0
			broker.EXPECT().DescribeCollection(mock.Anything, collectionID).RunAndReturn(
				func(context.Context, int64) (*milvuspb.DescribeCollectionResponse, error) {
					mu.Lock()
					defer mu.Unlock()
					return makeDesc(util.DefaultDBName, fmt.Sprintf("coll_v%d", version)), nil
				},
			).Times(maxBroadcastLockRetries * 2)

			recorder := &resourceKeyRecorder{}
			var staleAPIs []*mock_broadcaster.MockBroadcastAPI
			patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
				func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
					recorder.record(rks)
					mu.Lock()
					version++
					mu.Unlock()
					bapi := mock_broadcaster.NewMockBroadcastAPI(t)
					bapi.EXPECT().Close().Return().Once()
					staleAPIs = append(staleAPIs, bapi)
					return bapi, nil
				},
			).Build()
			t.Cleanup(func() { patch.UnPatch() })

			var err error
			if isLoadPartitions {
				err = server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
					CollectionID:   collectionID,
					PartitionIDs:   []int64{p1ID},
					ReplicaNumber:  1,
					ResourceGroups: []string{meta.DefaultResourceGroupName},
				})
			} else {
				err = server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(context.Background(), &querypb.LoadCollectionRequest{
					CollectionID:   collectionID,
					ReplicaNumber:  1,
					ResourceGroups: []string{meta.DefaultResourceGroupName},
				})
			}
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			expectedKeys := make([][]message.ResourceKey, 0, maxBroadcastLockRetries)
			for i := 0; i < maxBroadcastLockRetries; i++ {
				expectedKeys = append(expectedKeys, expectedCollectionResourceKeys(util.DefaultDBName, fmt.Sprintf("coll_v%d", i)))
			}
			require.Equal(t, expectedKeys, recorder.snapshot())
			require.Len(t, staleAPIs, maxBroadcastLockRetries)
			for _, bapi := range staleAPIs {
				bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
			}
			broker.AssertNotCalled(t, "GetPartitions", mock.Anything, mock.Anything)
		})
	}
}

type perKeyExclusiveLocker struct {
	mu    sync.Mutex
	locks map[string]chan struct{}
}

func newPerKeyExclusiveLocker() *perKeyExclusiveLocker {
	return &perKeyExclusiveLocker{
		locks: make(map[string]chan struct{}),
	}
}

func (l *perKeyExclusiveLocker) lock(ctx context.Context, key string) (func(), error) {
	l.mu.Lock()
	ch, ok := l.locks[key]
	if !ok {
		ch = make(chan struct{}, 1)
		l.locks[key] = ch
	}
	l.mu.Unlock()

	select {
	case ch <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() { <-ch })
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestSerializedLoadPartitionsAfterDropConcurrencyOrderB(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithTimeout(context.Background(), loadPartitionsTestWaitTimeout)
	t.Cleanup(cancel)

	const (
		dbID          int64 = 1
		dbName              = util.DefaultDBName
		collName            = "coll_race_order_b"
		collectionID  int64 = 600
		defaultPartID int64 = 610
		p1ID          int64 = 620
		p2ID          int64 = 630
	)

	server, broker := newTestLoadServer(t)

	var partMu sync.RWMutex
	activePartitions := []int64{defaultPartID, p1ID, p2ID}

	broker.EXPECT().DescribeCollection(mock.Anything, collectionID).Return(&milvuspb.DescribeCollectionResponse{
		DbId:                dbID,
		DbName:              dbName,
		CollectionID:        collectionID,
		CollectionName:      collName,
		VirtualChannelNames: []string{"v0"},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		},
	}, nil).Times(2)
	broker.EXPECT().GetPartitions(mock.Anything, collectionID).RunAndReturn(
		func(context.Context, int64) ([]int64, error) {
			partMu.RLock()
			defer partMu.RUnlock()
			return append([]int64(nil), activePartitions...), nil
		},
	).Once()

	locker := newPerKeyExclusiveLocker()
	expectedLockKey := message.NewExclusiveCollectionNameResourceKey(dbName, collName).Key

	recorder := &resourceKeyRecorder{}
	loadBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
	loadWaitingForLock := make(chan struct{})
	var waitOnce sync.Once

	patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(callCtx context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			recorder.record(rks)
			if len(rks) < 2 {
				return nil, errors.New("expected 2 resource keys")
			}
			waitOnce.Do(func() { close(loadWaitingForLock) })
			unlock, err := locker.lock(callCtx, rks[1].Key)
			if err != nil {
				return nil, err
			}
			loadBAPI.EXPECT().Close().Run(unlock).Return().Once()
			return loadBAPI, nil
		},
	).Build()
	t.Cleanup(func() { patch.UnPatch() })

	// Step 1: DropPartition acquires ExclusiveCollectionName and pauses inside dropPartitionV1AckCallback.
	ackEntered := make(chan struct{})
	ackRelease := make(chan struct{})
	var releaseAckOnce sync.Once
	releaseAck := func() { releaseAckOnce.Do(func() { close(ackRelease) }) }
	t.Cleanup(releaseAck)

	dropDone := make(chan error, 1)
	go func() {
		unlock, err := locker.lock(ctx, expectedLockKey)
		if err != nil {
			dropDone <- err
			return
		}
		defer unlock()

		close(ackEntered)
		select {
		case <-ackRelease:
		case <-ctx.Done():
			dropDone <- ctx.Err()
			return
		}

		// dropPartitionV1AckCallback marks p1 as PartitionDropping before releasing lock,
		// so RootCoord.ShowPartitions (filterUnavailable) excludes p1.
		partMu.Lock()
		activePartitions = []int64{defaultPartID, p2ID}
		partMu.Unlock()
		dropDone <- nil
	}()

	waitForSignal(t, ackEntered, "drop ackEntered")

	// Step 2: Concurrent LoadPartitions starts and MUST block while DropPartition ACK is paused.
	loadDone := make(chan error, 1)
	go func() {
		loadDone <- server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(ctx, &querypb.LoadPartitionsRequest{
			CollectionID:   collectionID,
			PartitionIDs:   []int64{p1ID},
			ReplicaNumber:  1,
			ResourceGroups: []string{meta.DefaultResourceGroupName},
		})
	}()

	waitForSignal(t, loadWaitingForLock, "loadWaitingForLock")
	select {
	case err := <-loadDone:
		t.Fatalf("LoadPartitions finished before DropPartition ACK released ExclusiveCollectionName lock: %v", err)
	case <-time.After(50 * time.Millisecond):
		// Confirmed blocked while DropPartition ACK holds the lock.
	}

	// Step 3: Release DropPartition ACK -> marks p1 dropping and unlocks ExclusiveCollectionName.
	releaseAck()
	require.NoError(t, waitForError(t, dropDone, "dropDone"))

	// Step 4: LoadPartitions unblocks, sees p1 excluded by GetPartitions, and fails with code=200.
	loadErr := waitForError(t, loadDone, "loadDone")
	require.ErrorIs(t, loadErr, merr.ErrPartitionNotFound)
	assert.Equal(t, int32(200), merr.Code(loadErr))
	require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
	loadBAPI.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
}

func TestStartBroadcastWithCollectionIDLockEdgeCases(t *testing.T) {
	paramtable.Init()

	const collectionID int64 = 700
	makeDesc := func() *milvuspb.DescribeCollectionResponse {
		return &milvuspb.DescribeCollectionResponse{
			DbId:           1,
			DbName:         util.DefaultDBName,
			CollectionID:   collectionID,
			CollectionName: "coll_edge",
		}
	}

	t.Run("canceled_context_returns_immediately", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		server, _ := newTestLoadServer(t)
		bapi, coll, err := server.startBroadcastWithCollectionIDLock(ctx, collectionID)
		require.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, bapi)
		assert.Nil(t, coll)
	})

	t.Run("describe_collection_error_before_lock", func(t *testing.T) {
		server, broker := newTestLoadServer(t)
		broker.EXPECT().DescribeCollection(mock.Anything, collectionID).
			Return(nil, merr.WrapErrCollectionNotFound(collectionID)).Once()

		bapi, coll, err := server.startBroadcastWithCollectionIDLock(context.Background(), collectionID)
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
		assert.Nil(t, bapi)
		assert.Nil(t, coll)
	})

	t.Run("start_broadcast_lock_error", func(t *testing.T) {
		server, broker := newTestLoadServer(t)
		broker.EXPECT().DescribeCollection(mock.Anything, collectionID).
			Return(makeDesc(), nil).Once()

		lockErr := errors.New("broadcaster lock failed")
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return nil, lockErr
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		bapi, coll, err := server.startBroadcastWithCollectionIDLock(context.Background(), collectionID)
		require.ErrorIs(t, err, lockErr)
		assert.Nil(t, bapi)
		assert.Nil(t, coll)
	})

	t.Run("describe_collection_error_after_lock_closes_bapi", func(t *testing.T) {
		server, broker := newTestLoadServer(t)
		broker.EXPECT().DescribeCollection(mock.Anything, collectionID).
			Return(makeDesc(), nil).Once()
		broker.EXPECT().DescribeCollection(mock.Anything, collectionID).
			Return(nil, merr.WrapErrCollectionNotFound(collectionID)).Once()

		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Once()
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return bapi, nil
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		gotBAPI, coll, err := server.startBroadcastWithCollectionIDLock(context.Background(), collectionID)
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
		assert.Nil(t, gotBAPI)
		assert.Nil(t, coll)
	})
}
