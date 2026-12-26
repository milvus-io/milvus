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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const qcTestBarrierTimeout = 5 * time.Second

func expectedQCCollectionResourceKeys(dbName, collName string) []message.ResourceKey {
	if dbName == "" {
		dbName = util.DefaultDBName
	}
	return []message.ResourceKey{
		message.NewSharedDBNameResourceKey(dbName),
		message.NewExclusiveCollectionNameResourceKey(dbName, collName),
	}
}

func waitForQCSignal(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(qcTestBarrierTimeout):
		t.Fatalf("timed out after %v waiting for %s", qcTestBarrierTimeout, desc)
	}
}

func waitForQCKeys(t *testing.T, ch <-chan []message.ResourceKey, desc string) []message.ResourceKey {
	t.Helper()
	select {
	case keys := <-ch:
		return keys
	case <-time.After(qcTestBarrierTimeout):
		t.Fatalf("timed out after %v waiting for %s", qcTestBarrierTimeout, desc)
		return nil
	}
}

func waitForQCError(t *testing.T, ch <-chan error, desc string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(qcTestBarrierTimeout):
		t.Fatalf("timed out after %v waiting for %s", qcTestBarrierTimeout, desc)
		return nil
	}
}

func newTestLoadServer(t *testing.T) (*Server, *meta.Meta, *meta.MockBroker) {
	t.Helper()
	catalog := mocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().SaveResourceGroup(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().SaveReplica(mock.Anything, mock.Anything).Return(nil).Maybe()

	nodeMgr := session.NewNodeManager()
	m := &meta.Meta{
		CollectionManager: meta.NewCollectionManager(catalog),
		ReplicaManager:    meta.NewReplicaManager(params.RandomIncrementIDAllocator(), catalog),
		ResourceManager:   meta.NewResourceManager(catalog, nodeMgr),
	}
	nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID:   1,
		Address:  "localhost",
		Hostname: "localhost",
	}))
	m.HandleNodeUp(context.Background(), 1)

	broker := meta.NewMockBroker(t)
	server := &Server{
		meta:    m,
		broker:  broker,
		nodeMgr: nodeMgr,
	}
	return server, m, broker
}

func TestBroadcastLoadPartitionsRejectsMissingOrDroppedPartition(t *testing.T) {
	paramtable.Init()

	const (
		dbName              = "default"
		collName            = "test_coll"
		collectionID  int64 = 100
		defaultPartID int64 = 10
		p1ID          int64 = 20
		p2ID          int64 = 30
	)

	setupServer := func(t *testing.T, expectBroadcast bool) (*Server, *meta.MockBroker, *mock_broadcaster.MockBroadcastAPI, *[][]message.ResourceKey) {
		t.Helper()
		server, _, broker := newTestLoadServer(t)
		broker.EXPECT().DescribeCollection(mock.Anything, collectionID).
			Return(&milvuspb.DescribeCollectionResponse{
				DbId:           1,
				DbName:         dbName,
				CollectionID:   collectionID,
				CollectionName: collName,
			}, nil).Times(2)

		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Once()
		if expectBroadcast {
			bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).Return(&types.BroadcastAppendResult{}, nil).Once()
		}

		var recordedKeys [][]message.ResourceKey
		var keysMu sync.Mutex
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				keysMu.Lock()
				recordedKeys = append(recordedKeys, append([]message.ResourceKey(nil), rks...))
				keysMu.Unlock()
				return bapi, nil
			}).Build()
		t.Cleanup(func() { patch.UnPatch() })

		return server, broker, bapi, &recordedKeys
	}

	expectedKeys := [][]message.ResourceKey{expectedQCCollectionResourceKeys(dbName, collName)}

	t.Run("missing_or_dropped_partition_rejected", func(t *testing.T) {
		server, broker, bapi, recordedKeys := setupServer(t, false)
		broker.EXPECT().GetPartitions(mock.Anything, collectionID).
			Return([]int64{defaultPartID, p2ID}, nil).Once()

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:  collectionID,
			PartitionIDs:  []int64{p1ID},
			ReplicaNumber: 1,
		})
		require.ErrorIs(t, err, merr.ErrPartitionNotFound)
		require.Equal(t, int32(200), merr.Code(err))
		require.Equal(t, expectedKeys, *recordedKeys)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("mixed_active_and_dropped_partitions_rejected", func(t *testing.T) {
		server, broker, bapi, recordedKeys := setupServer(t, false)
		broker.EXPECT().GetPartitions(mock.Anything, collectionID).
			Return([]int64{defaultPartID, p2ID}, nil).Once()

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:  collectionID,
			PartitionIDs:  []int64{p2ID, p1ID},
			ReplicaNumber: 1,
		})
		require.ErrorIs(t, err, merr.ErrPartitionNotFound)
		require.Equal(t, int32(200), merr.Code(err))
		require.Equal(t, expectedKeys, *recordedKeys)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("get_partitions_error_propagated", func(t *testing.T) {
		server, broker, bapi, recordedKeys := setupServer(t, false)
		brokerErr := merr.WrapErrServiceUnavailable("rootcoord unavailable")
		broker.EXPECT().GetPartitions(mock.Anything, collectionID).
			Return(nil, brokerErr).Once()

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:  collectionID,
			PartitionIDs:  []int64{p1ID},
			ReplicaNumber: 1,
		})
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.Equal(t, expectedKeys, *recordedKeys)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("all_active_partitions_succeed", func(t *testing.T) {
		server, broker, bapi, recordedKeys := setupServer(t, true)
		broker.EXPECT().GetPartitions(mock.Anything, collectionID).
			Return([]int64{defaultPartID, p1ID, p2ID}, nil).Once()

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:  collectionID,
			PartitionIDs:  []int64{p1ID, p2ID},
			ReplicaNumber: 1,
		})
		require.NoError(t, err)
		require.Equal(t, expectedKeys, *recordedKeys)
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
	})
}

func TestBroadcastLoadRenameBarrierReLocksAndZeroBroadcastOnStaleKey(t *testing.T) {
	paramtable.Init()

	const (
		collectionID  int64 = 100
		defaultPartID int64 = 10
		p1ID          int64 = 20
	)

	for _, loadPartitions := range []bool{true, false} {
		opName := "LoadCollection"
		if loadPartitions {
			opName = "LoadPartitions"
		}

		t.Run(opName+"/rename_within_db_normalizes_empty_db_and_relocks", func(t *testing.T) {
			server, _, broker := newTestLoadServer(t)

			var mu sync.Mutex
			currentDB := ""
			currentName := "coll_a"

			broker.EXPECT().DescribeCollection(mock.Anything, collectionID).
				RunAndReturn(func(context.Context, int64) (*milvuspb.DescribeCollectionResponse, error) {
					mu.Lock()
					defer mu.Unlock()
					return &milvuspb.DescribeCollectionResponse{
						DbId:           1,
						DbName:         currentDB,
						CollectionID:   collectionID,
						CollectionName: currentName,
					}, nil
				})
			broker.EXPECT().GetPartitions(mock.Anything, collectionID).
				Return([]int64{defaultPartID, p1ID}, nil).Once()

			staleBapi := mock_broadcaster.NewMockBroadcastAPI(t)
			staleBapi.EXPECT().Close().Return().Once()
			freshBapi := mock_broadcaster.NewMockBroadcastAPI(t)
			freshBapi.EXPECT().Close().Return().Once()
			freshBapi.EXPECT().Broadcast(mock.Anything, mock.Anything).Return(&types.BroadcastAppendResult{}, nil).Once()

			workerCtx, cancelWorker := context.WithCancel(context.Background())
			lockEntered := make(chan struct{})
			renamed := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				select {
				case <-lockEntered:
					mu.Lock()
					currentDB = util.DefaultDBName
					currentName = "coll_b"
					mu.Unlock()
					close(renamed)
				case <-workerCtx.Done():
				}
			}()
			t.Cleanup(func() {
				cancelWorker()
				wg.Wait()
			})

			var lockCalls atomic.Int32
			var lockedKeys [][]message.ResourceKey
			var keysMu sync.Mutex
			patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
				func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
					keysMu.Lock()
					lockedKeys = append(lockedKeys, append([]message.ResourceKey(nil), rks...))
					keysMu.Unlock()
					if lockCalls.Add(1) == 1 {
						close(lockEntered)
						select {
						case <-renamed:
							return staleBapi, nil
						case <-time.After(qcTestBarrierTimeout):
							return nil, merr.WrapErrServiceInternalMsg("timed out waiting for rename barrier")
						}
					}
					return freshBapi, nil
				}).Build()
			t.Cleanup(func() { patch.UnPatch() })

			var err error
			if loadPartitions {
				err = server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
					CollectionID:  collectionID,
					PartitionIDs:  []int64{p1ID},
					ReplicaNumber: 1,
				})
			} else {
				err = server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(context.Background(), &querypb.LoadCollectionRequest{
					CollectionID:  collectionID,
					ReplicaNumber: 1,
				})
			}
			require.NoError(t, err)
			require.Equal(t, int32(2), lockCalls.Load())
			require.Equal(t, [][]message.ResourceKey{
				expectedQCCollectionResourceKeys(util.DefaultDBName, "coll_a"),
				expectedQCCollectionResourceKeys(util.DefaultDBName, "coll_b"),
			}, lockedKeys)
			staleBapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
			freshBapi.AssertNumberOfCalls(t, "Broadcast", 1)
		})

		t.Run(opName+"/rename_across_db_relocks_new_db", func(t *testing.T) {
			server, _, broker := newTestLoadServer(t)

			var mu sync.Mutex
			currentDB := "db1"
			currentName := "coll_a"

			broker.EXPECT().DescribeCollection(mock.Anything, collectionID).
				RunAndReturn(func(context.Context, int64) (*milvuspb.DescribeCollectionResponse, error) {
					mu.Lock()
					defer mu.Unlock()
					return &milvuspb.DescribeCollectionResponse{
						DbId:           1,
						DbName:         currentDB,
						CollectionID:   collectionID,
						CollectionName: currentName,
					}, nil
				})
			broker.EXPECT().GetPartitions(mock.Anything, collectionID).
				Return([]int64{defaultPartID, p1ID}, nil).Once()

			staleBapi := mock_broadcaster.NewMockBroadcastAPI(t)
			staleBapi.EXPECT().Close().Return().Once()
			freshBapi := mock_broadcaster.NewMockBroadcastAPI(t)
			freshBapi.EXPECT().Close().Return().Once()
			freshBapi.EXPECT().Broadcast(mock.Anything, mock.Anything).Return(&types.BroadcastAppendResult{}, nil).Once()

			workerCtx, cancelWorker := context.WithCancel(context.Background())
			lockEntered := make(chan struct{})
			renamed := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				select {
				case <-lockEntered:
					mu.Lock()
					currentDB = "db2"
					mu.Unlock()
					close(renamed)
				case <-workerCtx.Done():
				}
			}()
			t.Cleanup(func() {
				cancelWorker()
				wg.Wait()
			})

			var lockCalls atomic.Int32
			var lockedKeys [][]message.ResourceKey
			var keysMu sync.Mutex
			patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
				func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
					keysMu.Lock()
					lockedKeys = append(lockedKeys, append([]message.ResourceKey(nil), rks...))
					keysMu.Unlock()
					if lockCalls.Add(1) == 1 {
						close(lockEntered)
						select {
						case <-renamed:
							return staleBapi, nil
						case <-time.After(qcTestBarrierTimeout):
							return nil, merr.WrapErrServiceInternalMsg("timed out waiting for cross-db rename barrier")
						}
					}
					return freshBapi, nil
				}).Build()
			t.Cleanup(func() { patch.UnPatch() })

			var err error
			if loadPartitions {
				err = server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
					CollectionID:  collectionID,
					PartitionIDs:  []int64{p1ID},
					ReplicaNumber: 1,
				})
			} else {
				err = server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(context.Background(), &querypb.LoadCollectionRequest{
					CollectionID:  collectionID,
					ReplicaNumber: 1,
				})
			}
			require.NoError(t, err)
			require.Equal(t, [][]message.ResourceKey{
				expectedQCCollectionResourceKeys("db1", "coll_a"),
				expectedQCCollectionResourceKeys("db2", "coll_a"),
			}, lockedKeys)
			staleBapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
			freshBapi.AssertNumberOfCalls(t, "Broadcast", 1)
		})

		t.Run(opName+"/retry_exhaustion_returns_service_unavailable", func(t *testing.T) {
			server, _, broker := newTestLoadServer(t)

			var mu sync.Mutex
			version := 0
			broker.EXPECT().DescribeCollection(mock.Anything, collectionID).
				RunAndReturn(func(context.Context, int64) (*milvuspb.DescribeCollectionResponse, error) {
					mu.Lock()
					defer mu.Unlock()
					return &milvuspb.DescribeCollectionResponse{
						DbId:           1,
						DbName:         util.DefaultDBName,
						CollectionID:   collectionID,
						CollectionName: fmt.Sprintf("coll_%d", version),
					}, nil
				})

			staleAPIs := make([]*mock_broadcaster.MockBroadcastAPI, 0, maxBroadcastLockRetries)
			expectedKeySeq := make([][]message.ResourceKey, 0, maxBroadcastLockRetries)
			for i := 0; i < maxBroadcastLockRetries; i++ {
				b := mock_broadcaster.NewMockBroadcastAPI(t)
				b.EXPECT().Close().Return().Once()
				staleAPIs = append(staleAPIs, b)
				expectedKeySeq = append(expectedKeySeq, expectedQCCollectionResourceKeys(util.DefaultDBName, fmt.Sprintf("coll_%d", i)))
			}

			var lockedKeys [][]message.ResourceKey
			patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
				func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
					mu.Lock()
					idx := version
					lockedKeys = append(lockedKeys, append([]message.ResourceKey(nil), rks...))
					version++
					mu.Unlock()
					return staleAPIs[idx], nil
				}).Build()
			t.Cleanup(func() { patch.UnPatch() })

			var err error
			if loadPartitions {
				err = server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
					CollectionID:  collectionID,
					PartitionIDs:  []int64{p1ID},
					ReplicaNumber: 1,
				})
			} else {
				err = server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(context.Background(), &querypb.LoadCollectionRequest{
					CollectionID:  collectionID,
					ReplicaNumber: 1,
				})
			}
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			require.True(t, merr.IsRetryableErr(merr.Error(merr.Status(err))), "QueryCoord immutable-ID lock exhaustion should stay retriable")
			require.Equal(t, expectedKeySeq, lockedKeys)
			for _, b := range staleAPIs {
				b.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
			}
			broker.AssertNotCalled(t, "GetPartitions", mock.Anything, mock.Anything)
		})
	}
}

type qcPerKeyLockTable struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func newQCPerKeyLockTable() *qcPerKeyLockTable {
	return &qcPerKeyLockTable{locks: make(map[string]*sync.Mutex)}
}

func (l *qcPerKeyLockTable) lockFor(key string) *sync.Mutex {
	l.mu.Lock()
	defer l.mu.Unlock()
	m, ok := l.locks[key]
	if !ok {
		m = &sync.Mutex{}
		l.locks[key] = m
	}
	return m
}

type qcSerializedBroadcastAPI struct {
	lock         *sync.Mutex
	unlocked     atomic.Bool
	broadcastCnt *atomic.Int32
}

func (a *qcSerializedBroadcastAPI) Broadcast(_ context.Context, _ message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
	a.broadcastCnt.Add(1)
	if a.unlocked.CompareAndSwap(false, true) {
		a.lock.Unlock()
	}
	return &types.BroadcastAppendResult{}, nil
}

func (a *qcSerializedBroadcastAPI) Close() {
	if a.unlocked.CompareAndSwap(false, true) {
		a.lock.Unlock()
	}
}

func TestBroadcastLoadPartitionsSerializedOrderBWithDropAckBarrier(t *testing.T) {
	paramtable.Init()

	const (
		dbName              = "default"
		collName            = "test_coll"
		collectionID  int64 = 100
		defaultPartID int64 = 10
		p1ID          int64 = 20
		p2ID          int64 = 30
	)

	server, _, broker := newTestLoadServer(t)

	// Thread-safe active partition state representing RootCoord MetaTable (allowUnavailable=false).
	var partMu sync.RWMutex
	activePartitions := []int64{defaultPartID, p1ID, p2ID}

	broker.EXPECT().DescribeCollection(mock.Anything, collectionID).
		Return(&milvuspb.DescribeCollectionResponse{
			DbId:           1,
			DbName:         dbName,
			CollectionID:   collectionID,
			CollectionName: collName,
		}, nil).Times(2)
	broker.EXPECT().GetPartitions(mock.Anything, collectionID).
		RunAndReturn(func(context.Context, int64) ([]int64, error) {
			partMu.RLock()
			defer partMu.RUnlock()
			return append([]int64(nil), activePartitions...), nil
		}).Once()

	lockTable := newQCPerKeyLockTable()
	expectedKeys := expectedQCCollectionResourceKeys(dbName, collName)
	lockKey := expectedKeys[1].Key
	loadWaitingForLock := make(chan []message.ResourceKey, 1)
	var loadBroadcasts atomic.Int32

	patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			loadWaitingForLock <- append([]message.ResourceKey(nil), rks...)
			mu := lockTable.lockFor(rks[1].Key)
			mu.Lock()
			return &qcSerializedBroadcastAPI{lock: mu, broadcastCnt: &loadBroadcasts}, nil
		}).Build()
	t.Cleanup(func() { patch.UnPatch() })

	// Simulate Order B: DropPartition acquires ExclusiveCollectionName first and pauses
	// inside dropPartitionV1AckCallback before marking p1 PartitionDropping and unlocking.
	dropAckPaused := make(chan struct{})
	releaseDropAck := make(chan struct{})
	var releaseOnce sync.Once
	unblockDropAck := func() { releaseOnce.Do(func() { close(releaseDropAck) }) }
	dropDone := make(chan error, 1)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		mu := lockTable.lockFor(lockKey)
		mu.Lock()
		defer mu.Unlock()
		close(dropAckPaused)
		select {
		case <-releaseDropAck:
		case <-time.After(qcTestBarrierTimeout):
			dropDone <- merr.WrapErrServiceInternalMsg("timed out waiting to release drop ACK barrier")
			return
		}

		// Synchronous MetaTable.DropPartition inside dropPartitionV1AckCallback
		// removes p1 from active partitions before MarkAckCallbackDone unlocks ExclusiveCollectionName.
		partMu.Lock()
		activePartitions = []int64{defaultPartID, p2ID}
		partMu.Unlock()
		dropDone <- nil
	}()

	loadErrCh := make(chan error, 1)
	t.Cleanup(func() {
		unblockDropAck()
		wg.Wait()
	})

	waitForQCSignal(t, dropAckPaused, "DropPartition ACK pause")

	wg.Add(1)
	go func() {
		defer wg.Done()
		loadErrCh <- server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:  collectionID,
			PartitionIDs:  []int64{p1ID},
			ReplicaNumber: 1,
		})
	}()

	// Prove LoadPartitions entered StartBroadcastWithResourceKeys with exact keys and is blocked while DropPartition ACK is paused.
	gotKeys := waitForQCKeys(t, loadWaitingForLock, "LoadPartitions lock wait")
	require.Equal(t, expectedKeys, gotKeys)
	select {
	case err := <-loadErrCh:
		t.Fatalf("LoadPartitions finished before DropPartition ACK unlocked ExclusiveCollectionName: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	// Resume DropPartition ACK -> mark p1 dropping -> unlock -> LoadPartitions unblocks and rejects with ErrPartitionNotFound (code 200).
	unblockDropAck()
	require.NoError(t, waitForQCError(t, dropDone, "DropPartition ACK completion"))

	loadErr := waitForQCError(t, loadErrCh, "LoadPartitions completion")
	require.ErrorIs(t, loadErr, merr.ErrPartitionNotFound)
	require.Equal(t, int32(200), merr.Code(loadErr))
	require.Equal(t, int32(0), loadBroadcasts.Load())
}

func TestShowLoadPartitionsSemanticsForDropPartitionCheck(t *testing.T) {
	paramtable.Init()
	prevFailedLoadCache := meta.GlobalFailedLoadCache
	meta.GlobalFailedLoadCache = meta.NewFailedLoadCache()
	t.Cleanup(func() {
		meta.GlobalFailedLoadCache = prevFailedLoadCache
	})

	const (
		collID        int64 = 200
		defaultPartID int64 = 210
		p1ID          int64 = 220
		p2ID          int64 = 230
	)

	catalog := mocks.NewQueryCoordCatalog(t)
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
	checkP1 := func() (*querypb.ShowPartitionsResponse, error) {
		resp, err := server.ShowLoadPartitions(ctx, &querypb.ShowPartitionsRequest{
			CollectionID: collID,
			PartitionIDs: []int64{p1ID},
		})
		require.NoError(t, err)
		return resp, merr.CheckRPCCall(resp, err)
	}

	// (a) Collection not loaded -> ErrPartitionNotLoaded.
	_, err := checkP1()
	require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)

	// (b) Other partition (p2) loaded while p1 is not loaded -> ErrPartitionNotLoaded.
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
	_, err = checkP1()
	require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)

	// (c) p1 loaded via LoadPartitions at 0% (Loading) -> Success with p1ID in PartitionIDs.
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
	resp, err := checkP1()
	require.NoError(t, err)
	assert.Equal(t, []int64{p1ID}, resp.GetPartitionIDs())
	assert.Equal(t, []int64{0}, resp.GetInMemoryPercentages())

	// Updated to 100% -> still Success with p1ID.
	require.NoError(t, m.UpdatePartitionLoadPercent(ctx, p1ID, 100))
	resp, err = checkP1()
	require.NoError(t, err)
	assert.Equal(t, []int64{p1ID}, resp.GetPartitionIDs())
	assert.Equal(t, []int64{100}, resp.GetInMemoryPercentages())

	// Partial release removes p1 -> ErrPartitionNotLoaded.
	require.NoError(t, m.RemovePartition(ctx, collID, p1ID))
	_, err = checkP1()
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
	resp, err = checkP1()
	require.NoError(t, err)
	assert.Equal(t, []int64{p1ID}, resp.GetPartitionIDs())
	assert.Equal(t, []int64{0}, resp.GetInMemoryPercentages())

	// Full release removes collection and partitions -> ErrPartitionNotLoaded.
	require.NoError(t, m.CollectionManager.RemoveCollection(ctx, collID))
	_, err = checkP1()
	require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
}

func TestCheckRequestedPartitionsExist(t *testing.T) {
	t.Run("empty_request", func(t *testing.T) {
		require.NoError(t, checkRequestedPartitionsExist(nil, []int64{10, 20}))
		require.NoError(t, checkRequestedPartitionsExist([]int64{}, nil))
	})

	t.Run("single_partition_found", func(t *testing.T) {
		require.NoError(t, checkRequestedPartitionsExist([]int64{20}, []int64{10, 20, 30}))
	})

	t.Run("single_partition_missing", func(t *testing.T) {
		err := checkRequestedPartitionsExist([]int64{99}, []int64{10, 20, 30})
		require.ErrorIs(t, err, merr.ErrPartitionNotFound)
		require.ErrorContains(t, err, "99")
	})

	t.Run("multi_partition_all_found_early_exit", func(t *testing.T) {
		active := make([]int64, 1000)
		for i := range active {
			active[i] = int64(i + 1)
		}
		require.NoError(t, checkRequestedPartitionsExist([]int64{1, 2, 2}, active))
	})

	t.Run("multi_partition_missing_reports_first_missing_in_request_order", func(t *testing.T) {
		err := checkRequestedPartitionsExist([]int64{10, 88, 99}, []int64{10, 20, 30})
		require.ErrorIs(t, err, merr.ErrPartitionNotFound)
		require.ErrorContains(t, err, "88")
	})
}
