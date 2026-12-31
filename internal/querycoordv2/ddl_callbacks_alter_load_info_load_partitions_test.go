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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func mockStartBroadcastWithCollectionIDLock(bapi broadcaster.BroadcastAPI) *mockey.Mocker {
	return mockey.Mock((*Server).startBroadcastWithCollectionIDLock).To(
		func(s *Server, _ context.Context, collectionID int64) (broadcaster.BroadcastAPI, *metacache.CollectionInfo, error) {
			if s == nil || s.meta == nil {
				return bapi, nil, nil
			}
			coll, err := s.meta.GetCollectionInfo(collectionID)
			if err != nil {
				return nil, nil, err
			}
			return bapi, coll, nil
		},
	).Build()
}

func TestBroadcastLoadPartitionsRejectsMissingOrDroppedPartition(t *testing.T) {
	const (
		collectionID  int64 = 100
		defaultPartID int64 = 10
		p1ID          int64 = 20
		p2ID          int64 = 30
		dbName              = "default"
		collName            = "test_collection"
	)
	vchannels := []string{"v0", "v1"}

	registerNoBroadcastExpected := func(t *testing.T) *mock_broadcaster.MockBroadcastAPI {
		t.Helper()
		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Once()
		mb := mock_broadcaster.NewMockBroadcaster(t)
		mb.EXPECT().WithResourceKeys(
			mock.Anything,
			message.NewSharedDBNameResourceKey(dbName),
			message.NewExclusiveCollectionNameResourceKey(dbName, collName),
		).Return(bapi, nil).Once()
		mb.EXPECT().Close().Return().Maybe()
		broadcast.ResetBroadcaster()
		broadcast.Register(mb)
		t.Cleanup(broadcast.ResetBroadcaster)
		return bapi
	}

	t.Run("rejected_when_partition_absent", func(t *testing.T) {
		server, _, _ := newLoadConfigQViewsServer(t)
		putTestCollection(server, testDescribeCollection(collectionID, vchannels), defaultPartID)
		bapi := registerNoBroadcastExpected(t)

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID: collectionID,
			PartitionIDs: []int64{p1ID},
		})
		require.ErrorIs(t, err, merr.ErrPartitionNotFound)
		require.Equal(t, merr.Code(merr.ErrPartitionNotFound), merr.Code(err))
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("rejected_when_partition_dropping", func(t *testing.T) {
		server, _, _ := newLoadConfigQViewsServer(t)
		desc := testDescribeCollection(collectionID, vchannels)
		// Reflects RootCoord MetaTable.DropPartition -> buildCollectionViewLocked:
		// PartitionDropping moves p1ID from Partitions into DroppingPartitions.
		server.metaView.(metacache.MetaStore).PutCollection(&metacache.CollectionInfo{
			ID:                 desc.GetCollectionID(),
			Schema:             desc.GetSchema(),
			Partitions:         []int64{defaultPartID},
			DroppingPartitions: []int64{p1ID},
			VChannelNames:      desc.GetVirtualChannelNames(),
			DatabaseName:       desc.GetDbName(),
			DatabaseID:         desc.GetDbId(),
		})
		bapi := registerNoBroadcastExpected(t)

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID: collectionID,
			PartitionIDs: []int64{p1ID},
		})
		require.ErrorIs(t, err, merr.ErrPartitionNotFound)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("rejected_when_mixed_active_and_dropped_partitions", func(t *testing.T) {
		server, _, _ := newLoadConfigQViewsServer(t)
		desc := testDescribeCollection(collectionID, vchannels)
		server.metaView.(metacache.MetaStore).PutCollection(&metacache.CollectionInfo{
			ID:                 desc.GetCollectionID(),
			Schema:             desc.GetSchema(),
			Partitions:         []int64{defaultPartID, p2ID},
			DroppingPartitions: []int64{p1ID},
			VChannelNames:      desc.GetVirtualChannelNames(),
			DatabaseName:       desc.GetDbName(),
			DatabaseID:         desc.GetDbId(),
		})
		bapi := registerNoBroadcastExpected(t)

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID: collectionID,
			PartitionIDs: []int64{p2ID, p1ID},
		})
		require.ErrorIs(t, err, merr.ErrPartitionNotFound)
		require.ErrorContains(t, err, "20")
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("succeeds_for_active_partitions", func(t *testing.T) {
		server, _, _ := newLoadConfigQViewsServer(t)
		putTestCollection(server, testDescribeCollection(collectionID, vchannels), defaultPartID, p1ID, p2ID)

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
			message.NewSharedDBNameResourceKey(dbName),
			message.NewExclusiveCollectionNameResourceKey(dbName, collName),
		).Return(bapi, nil).Once()
		mb.EXPECT().Close().Return().Maybe()
		broadcast.ResetBroadcaster()
		broadcast.Register(mb)
		t.Cleanup(broadcast.ResetBroadcaster)

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID: collectionID,
			PartitionIDs: []int64{p1ID, p2ID},
		})
		require.NoError(t, err)
		require.NotNil(t, captured)
		alterMsg := message.MustAsBroadcastAlterLoadConfigMessageV2(captured)
		assert.Equal(t, []int64{p1ID, p2ID}, alterMsg.Header().GetPartitionIds())
	})
}

func TestBroadcastLoadRenameCollectionReacquiresLock(t *testing.T) {
	const (
		collectionID  int64 = 100
		defaultPartID int64 = 10
		p1ID          int64 = 20
	)
	vchannels := []string{"v0", "v1"}

	putColl := func(server *Server, dbName, collName string) {
		server.metaView.(metacache.MetaStore).PutCollection(&metacache.CollectionInfo{
			ID:            collectionID,
			DatabaseName:  dbName,
			DatabaseID:    1,
			Partitions:    []int64{defaultPartID, p1ID},
			VChannelNames: vchannels,
			Schema: &schemapb.CollectionSchema{
				Name:   collName,
				Fields: []*schemapb.FieldSchema{{FieldID: 100}},
			},
		})
	}

	cases := []struct {
		name           string
		loadPartitions bool
		initialDB      string
		expectedInitDB string
		initialName    string
		renamedDB      string
		expectedNewDB  string
		renamedName    string
	}{
		{name: "load_partitions_same_db_rename", loadPartitions: true, initialDB: "", expectedInitDB: "default", initialName: "coll_a", renamedDB: "default", expectedNewDB: "default", renamedName: "coll_b"},
		{name: "load_collection_same_db_rename", loadPartitions: false, initialDB: "", expectedInitDB: "default", initialName: "coll_a", renamedDB: "default", expectedNewDB: "default", renamedName: "coll_b"},
		{name: "load_partitions_pure_cross_db_rename", loadPartitions: true, initialDB: "db1", expectedInitDB: "db1", initialName: "coll_a", renamedDB: "db2", expectedNewDB: "db2", renamedName: "coll_a"},
		{name: "load_collection_pure_cross_db_rename", loadPartitions: false, initialDB: "db1", expectedInitDB: "db1", initialName: "coll_a", renamedDB: "db2", expectedNewDB: "db2", renamedName: "coll_a"},
		{name: "load_partitions_cross_db_rename", loadPartitions: true, initialDB: "default", expectedInitDB: "default", initialName: "coll_a", renamedDB: "db2", expectedNewDB: "db2", renamedName: "coll_b"},
		{name: "load_collection_cross_db_rename", loadPartitions: false, initialDB: "default", expectedInitDB: "default", initialName: "coll_a", renamedDB: "db2", expectedNewDB: "db2", renamedName: "coll_b"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, _, _ := newLoadConfigQViewsServer(t)
			putColl(server, tc.initialDB, tc.initialName)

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
				message.NewSharedDBNameResourceKey(tc.expectedInitDB),
				message.NewExclusiveCollectionNameResourceKey(tc.expectedInitDB, tc.initialName),
			).RunAndReturn(func(context.Context, ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				// Simulate concurrent RenameCollection before lock acquired.
				putColl(server, tc.renamedDB, tc.renamedName)
				return staleBapi, nil
			}).Once()
			mb.EXPECT().WithResourceKeys(
				mock.Anything,
				message.NewSharedDBNameResourceKey(tc.expectedNewDB),
				message.NewExclusiveCollectionNameResourceKey(tc.expectedNewDB, tc.renamedName),
			).Return(freshBapi, nil).Once()
			mb.EXPECT().Close().Return().Maybe()
			broadcast.ResetBroadcaster()
			broadcast.Register(mb)
			t.Cleanup(broadcast.ResetBroadcaster)

			var err error
			if tc.loadPartitions {
				err = server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
					CollectionID: collectionID,
					PartitionIDs: []int64{p1ID},
				})
			} else {
				err = server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(context.Background(), false, &querypb.LoadCollectionRequest{
					CollectionID: collectionID,
				})
			}
			require.NoError(t, err)
			staleBapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
			staleBapi.AssertNumberOfCalls(t, "Close", 1)
			freshBapi.AssertNumberOfCalls(t, "Broadcast", 1)
			require.NotNil(t, captured)
		})
	}
}

func TestBroadcastLoadRenameRetryExhaustion(t *testing.T) {
	const (
		collectionID  int64 = 100
		defaultPartID int64 = 10
		p1ID          int64 = 20
	)
	vchannels := []string{"v0", "v1"}

	for _, loadPartitions := range []bool{true, false} {
		name := "load_collection"
		if loadPartitions {
			name = "load_partitions"
		}
		t.Run(name, func(t *testing.T) {
			server, _, _ := newLoadConfigQViewsServer(t)
			putColl := func(collName string) {
				server.metaView.(metacache.MetaStore).PutCollection(&metacache.CollectionInfo{
					ID:            collectionID,
					DatabaseName:  "default",
					DatabaseID:    1,
					Partitions:    []int64{defaultPartID, p1ID},
					VChannelNames: vchannels,
					Schema: &schemapb.CollectionSchema{
						Name:   collName,
						Fields: []*schemapb.FieldSchema{{FieldID: 100}},
					},
				})
			}
			putColl("coll_0")

			mb := mock_broadcaster.NewMockBroadcaster(t)
			staleAPIs := make([]*mock_broadcaster.MockBroadcastAPI, maxCollectionLockRetries)
			for i := 0; i < maxCollectionLockRetries; i++ {
				bapi := mock_broadcaster.NewMockBroadcastAPI(t)
				bapi.EXPECT().Close().Return().Once()
				staleAPIs[i] = bapi
				curName := fmt.Sprintf("coll_%d", i)
				nextName := fmt.Sprintf("coll_%d", i+1)
				mb.EXPECT().WithResourceKeys(
					mock.Anything,
					message.NewSharedDBNameResourceKey("default"),
					message.NewExclusiveCollectionNameResourceKey("default", curName),
				).RunAndReturn(func(context.Context, ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
					putColl(nextName)
					return bapi, nil
				}).Once()
			}
			mb.EXPECT().Close().Return().Maybe()
			broadcast.ResetBroadcaster()
			broadcast.Register(mb)
			t.Cleanup(broadcast.ResetBroadcaster)

			var err error
			if loadPartitions {
				err = server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
					CollectionID: collectionID,
					PartitionIDs: []int64{p1ID},
				})
			} else {
				err = server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(context.Background(), false, &querypb.LoadCollectionRequest{
					CollectionID: collectionID,
				})
			}
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			status := merr.Status(err)
			require.True(t, status.GetRetriable())
			require.True(t, merr.IsRetryableErr(merr.Error(status)))
			for _, bapi := range staleAPIs {
				bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
				bapi.AssertNumberOfCalls(t, "Close", 1)
			}
		})
	}
}

// qcSerializedBroadcaster enforces real per-ResourceKey RWMutex exclusion across
// Broadcast and async ACK completion for Order B concurrency tests.
type qcSerializedBroadcaster struct {
	broadcaster.Broadcaster
	mu              sync.Mutex
	locks           map[string]*sync.RWMutex
	onBroadcast     func(ctx context.Context, msg message.BroadcastMutableMessage)
	onLockContended func(rk message.ResourceKey)
}

func newQCSerializedBroadcaster(
	onBroadcast func(ctx context.Context, msg message.BroadcastMutableMessage),
	onLockContended func(rk message.ResourceKey),
) *qcSerializedBroadcaster {
	return &qcSerializedBroadcaster{
		locks:           make(map[string]*sync.RWMutex),
		onBroadcast:     onBroadcast,
		onLockContended: onLockContended,
	}
}

func (b *qcSerializedBroadcaster) getLock(key string) *sync.RWMutex {
	b.mu.Lock()
	defer b.mu.Unlock()
	l, ok := b.locks[key]
	if !ok {
		l = &sync.RWMutex{}
		b.locks[key] = l
	}
	return l
}

func (b *qcSerializedBroadcaster) WithResourceKeys(_ context.Context, resourceKeys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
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
	return &qcSerializedBroadcastAPI{owner: b, acquired: acquired}, nil
}

func (b *qcSerializedBroadcaster) Close() {}

type qcSerializedBroadcastAPI struct {
	owner    *qcSerializedBroadcaster
	mu       sync.Mutex
	taken    bool
	acquired []struct {
		mu     *sync.RWMutex
		shared bool
	}
}

func (a *qcSerializedBroadcastAPI) unlock() {
	for i := len(a.acquired) - 1; i >= 0; i-- {
		if a.acquired[i].shared {
			a.acquired[i].mu.RUnlock()
		} else {
			a.acquired[i].mu.Unlock()
		}
	}
}

func (a *qcSerializedBroadcastAPI) Broadcast(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
	a.mu.Lock()
	a.taken = true
	a.mu.Unlock()
	go func() {
		defer a.unlock()
		if a.owner.onBroadcast != nil {
			a.owner.onBroadcast(ctx, msg)
		}
	}()
	return &types.BroadcastAppendResult{}, nil
}

func (a *qcSerializedBroadcastAPI) Close() {
	a.mu.Lock()
	alreadyTaken := a.taken
	a.taken = true
	a.mu.Unlock()
	if !alreadyTaken {
		a.unlock()
	}
}

func TestConcurrentDropAndLoadPartitionsOrderBSerialized(t *testing.T) {
	const (
		collectionID  int64 = 100
		defaultPartID int64 = 10
		p1ID          int64 = 20
		dbName              = "default"
		collName            = "test_collection"
		waitTimeout         = 5 * time.Second
	)
	vchannels := []string{"v0", "v1"}

	server, _, _ := newLoadConfigQViewsServer(t)
	desc := testDescribeCollection(collectionID, vchannels)
	putTestCollection(server, desc, defaultPartID, p1ID)

	ackPaused := make(chan struct{})
	releaseAck := make(chan struct{})
	ackExited := make(chan struct{})
	var ackStarted atomic.Bool
	var releaseAckOnce sync.Once
	unblockAck := func() {
		releaseAckOnce.Do(func() { close(releaseAck) })
	}

	ackDone := make(chan struct{})
	waitingOnLock := make(chan message.ResourceKey, 1)
	var notifyWaitOnce sync.Once
	var loadBroadcasts atomic.Int32

	sb := newQCSerializedBroadcaster(
		func(_ context.Context, msg message.BroadcastMutableMessage) {
			if msg.MessageType() == message.MessageTypeAlterLoadConfig {
				loadBroadcasts.Add(1)
				return
			}
			ackStarted.Store(true)
			defer close(ackExited)
			close(ackPaused)
			<-releaseAck
			// Simulate dropPartitionV1AckCallback -> MetaTable.DropPartition -> buildCollectionViewLocked:
			// p1ID moves from active Partitions to DroppingPartitions before lock release.
			server.metaView.(metacache.MetaStore).PutCollection(&metacache.CollectionInfo{
				ID:                 desc.GetCollectionID(),
				Schema:             desc.GetSchema(),
				Partitions:         []int64{defaultPartID},
				DroppingPartitions: []int64{p1ID},
				VChannelNames:      desc.GetVirtualChannelNames(),
				DatabaseName:       desc.GetDbName(),
				DatabaseID:         desc.GetDbId(),
			})
			close(ackDone)
		},
		func(rk message.ResourceKey) {
			notifyWaitOnce.Do(func() {
				waitingOnLock <- rk
			})
		},
	)
	broadcast.ResetBroadcaster()
	broadcast.Register(sb)
	t.Cleanup(broadcast.ResetBroadcaster)
	// Register cleanup after broadcaster cleanup so LIFO unblocks and drains
	// the ACK goroutine before tearing down test resources.
	t.Cleanup(func() {
		unblockAck()
		if ackStarted.Load() {
			select {
			case <-ackExited:
			case <-time.After(waitTimeout):
			}
		}
	})

	// Step 1: DropPartition acquires ExclusiveCollectionName and pauses mid-ACK.
	dropBapi, err := broadcast.StartBroadcastWithResourceKeys(context.Background(),
		message.NewSharedDBNameResourceKey(dbName),
		message.NewExclusiveCollectionNameResourceKey(dbName, collName),
	)
	require.NoError(t, err)
	dropMsg := message.NewDropPartitionMessageBuilderV1().
		WithHeader(&message.DropPartitionMessageHeader{
			CollectionId: collectionID,
			PartitionId:  p1ID,
		}).
		WithBody(&message.DropPartitionRequest{
			Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_DropPartition},
			DbName:         dbName,
			CollectionName: collName,
			PartitionName:  "p1",
			DbID:           1,
			CollectionID:   collectionID,
			PartitionID:    p1ID,
		}).
		WithBroadcast(vchannels).
		MustBuildBroadcast()
	_, err = dropBapi.Broadcast(context.Background(), dropMsg)
	require.NoError(t, err)
	dropBapi.Close() // no-op after Broadcast; ACK holds the lock.
	select {
	case <-ackPaused:
	case <-time.After(waitTimeout):
		t.Fatalf("timed out waiting for DropPartition ACK to pause while holding ExclusiveCollectionName")
	}

	// Step 2: Launch concurrent LoadPartitions([p1ID]); wait deterministically until it blocks on ExclusiveCollectionName.
	loadDone := make(chan error, 1)
	go func() {
		loadDone <- server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID: collectionID,
			PartitionIDs: []int64{p1ID},
		})
	}()

	select {
	case err := <-loadDone:
		t.Fatalf("LoadPartitions must block while DropPartition ACK holds ExclusiveCollectionName, returned early: %v", err)
	case rk := <-waitingOnLock:
		require.Equal(t, message.NewExclusiveCollectionNameResourceKey(dbName, collName), rk)
	case <-time.After(waitTimeout):
		t.Fatalf("timed out waiting for LoadPartitions to contend on ExclusiveCollectionName")
	}
	select {
	case err := <-loadDone:
		t.Fatalf("LoadPartitions must remain blocked until DropPartition ACK releases ExclusiveCollectionName, returned early: %v", err)
	default:
	}

	// Step 3: Release DropPartition ACK -> drops p1 from active Partitions -> unlocks ExclusiveCollectionName.
	unblockAck()
	select {
	case <-ackDone:
	case <-time.After(waitTimeout):
		t.Fatalf("timed out waiting for DropPartition ACK to complete")
	}

	// Step 4: LoadPartitions unblocks, observes p1 is no longer active -> rejected with code=200 (ErrPartitionNotFound).
	var loadErr error
	select {
	case loadErr = <-loadDone:
	case <-time.After(waitTimeout):
		t.Fatalf("timed out waiting for LoadPartitions to finish after DropPartition ACK released lock")
	}
	require.ErrorIs(t, loadErr, merr.ErrPartitionNotFound)
	require.Equal(t, merr.Code(merr.ErrPartitionNotFound), merr.Code(loadErr))
	require.Zero(t, loadBroadcasts.Load())
	require.Nil(t, server.qviewsRuntime.loadConfigStore.GetConfig(collectionID))
}

func TestBroadcastLoadPartitionsValidationPathsAndVerifiedCollectionReuse(t *testing.T) {
	const (
		collectionID  int64 = 100
		defaultPartID int64 = 10
		p1ID          int64 = 20
		p2ID          int64 = 30
		missing1ID    int64 = 40
		missing2ID    int64 = 50
		dbName              = "default"
		collName            = "test_collection"
	)
	vchannels := []string{"v0", "v1"}

	registerBroadcaster := func(t *testing.T, expectBroadcast bool) *mock_broadcaster.MockBroadcastAPI {
		t.Helper()
		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Once()
		if expectBroadcast {
			bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).Return(&types.BroadcastAppendResult{}, nil).Once()
		}
		mb := mock_broadcaster.NewMockBroadcaster(t)
		mb.EXPECT().WithResourceKeys(
			mock.Anything,
			message.NewSharedDBNameResourceKey(dbName),
			message.NewExclusiveCollectionNameResourceKey(dbName, collName),
		).Return(bapi, nil).Once()
		mb.EXPECT().Close().Return().Maybe()
		broadcast.ResetBroadcaster()
		broadcast.Register(mb)
		t.Cleanup(broadcast.ResetBroadcaster)
		return bapi
	}

	t.Run("multi_partition_missing_reports_first_missing_deterministically", func(t *testing.T) {
		server, _, _ := newLoadConfigQViewsServer(t)
		putTestCollection(server, testDescribeCollection(collectionID, vchannels), defaultPartID, p1ID, p2ID)
		bapi := registerBroadcaster(t, false)

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID: collectionID,
			PartitionIDs: []int64{p1ID, missing1ID, p2ID, missing2ID},
		})
		require.ErrorIs(t, err, merr.ErrPartitionNotFound)
		require.ErrorContains(t, err, fmt.Sprintf("%d", missing1ID))
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("multi_partition_all_present_exits_early_and_reuses_verified_collection", func(t *testing.T) {
		server, _, _ := newLoadConfigQViewsServer(t)
		putTestCollection(server, testDescribeCollection(collectionID, vchannels), defaultPartID, p1ID, p2ID)
		bapi := registerBroadcaster(t, true)

		var getCollCalls atomic.Int32
		var orig func(*meta.CollectionManager, int64) (*metacache.CollectionInfo, error)
		patch := mockey.Mock((*meta.CollectionManager).GetCollectionInfo).To(func(m *meta.CollectionManager, id int64) (*metacache.CollectionInfo, error) {
			getCollCalls.Add(1)
			return orig(m, id)
		}).Origin(&orig).Build()
		defer patch.UnPatch()

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:  collectionID,
			PartitionIDs:  []int64{p1ID, p2ID},
			ReplicaNumber: 1,
		})
		require.NoError(t, err)
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
		// Exactly 2 calls inside startBroadcastWithCollectionIDLock (pre-lock + under-lock recheck),
		// with zero redundant GetCollectionInfo calls in broadcastAlterLoadConfigCollectionV2ForLoadPartitions.
		require.EqualValues(t, 2, getCollCalls.Load())
	})

	t.Run("multi_partition_duplicates_and_empty_request", func(t *testing.T) {
		server, _, _ := newLoadConfigQViewsServer(t)
		putTestCollection(server, testDescribeCollection(collectionID, vchannels), defaultPartID, p1ID, p2ID)

		// Duplicates where all requested IDs exist -> succeeds.
		bapiOK := registerBroadcaster(t, true)
		err := server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:  collectionID,
			PartitionIDs:  []int64{p1ID, p1ID, p2ID, p2ID},
			ReplicaNumber: 1,
		})
		require.NoError(t, err)
		bapiOK.AssertNumberOfCalls(t, "Broadcast", 1)

		// Duplicate missing IDs -> reports first missing deterministically.
		bapiMiss := registerBroadcaster(t, false)
		err = server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID: collectionID,
			PartitionIDs: []int64{p1ID, missing1ID, missing1ID, missing2ID},
		})
		require.ErrorIs(t, err, merr.ErrPartitionNotFound)
		require.ErrorContains(t, err, fmt.Sprintf("%d", missing1ID))
		bapiMiss.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)

		// Empty partition IDs slice -> does not panic or spuriously report missing partition.
		bapiEmpty := registerBroadcaster(t, true)
		err = server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(), &querypb.LoadPartitionsRequest{
			CollectionID:  collectionID,
			PartitionIDs:  []int64{},
			ReplicaNumber: 1,
		})
		require.NoError(t, err)
		bapiEmpty.AssertNumberOfCalls(t, "Broadcast", 1)
	})

	t.Run("load_collection_reuses_verified_collection_without_extra_lookup", func(t *testing.T) {
		server, _, _ := newLoadConfigQViewsServer(t)
		putTestCollection(server, testDescribeCollection(collectionID, vchannels), defaultPartID, p1ID)
		bapi := registerBroadcaster(t, true)

		var getCollCalls atomic.Int32
		var orig func(*meta.CollectionManager, int64) (*metacache.CollectionInfo, error)
		patch := mockey.Mock((*meta.CollectionManager).GetCollectionInfo).To(func(m *meta.CollectionManager, id int64) (*metacache.CollectionInfo, error) {
			getCollCalls.Add(1)
			return orig(m, id)
		}).Origin(&orig).Build()
		defer patch.UnPatch()

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(context.Background(), false, &querypb.LoadCollectionRequest{
			CollectionID:  collectionID,
			ReplicaNumber: 1,
		})
		require.NoError(t, err)
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
		require.EqualValues(t, 2, getCollCalls.Load())
	})

	t.Run("release_partitions_reuses_verified_collection_without_extra_lookup", func(t *testing.T) {
		server, _, _ := newLoadConfigQViewsServer(t)
		putTestCollection(server, testDescribeCollection(collectionID, vchannels), defaultPartID, p1ID)
		require.NoError(t, server.qviewsRuntime.loadConfigStore.Put(t.Context(), &loadmgr.LoadConfig{
			DbID:         1,
			CollectionID: collectionID,
			PartitionIDs: []int64{p1ID},
			Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1, ResourceGroup: meta.DefaultResourceGroupName}},
		}))
		bapi := registerBroadcaster(t, true)

		var getCollCalls atomic.Int32
		var orig func(*meta.CollectionManager, int64) (*metacache.CollectionInfo, error)
		patch := mockey.Mock((*meta.CollectionManager).GetCollectionInfo).To(func(m *meta.CollectionManager, id int64) (*metacache.CollectionInfo, error) {
			getCollCalls.Add(1)
			return orig(m, id)
		}).Origin(&orig).Build()
		defer patch.UnPatch()

		released, err := server.broadcastAlterLoadConfigCollectionV2ForReleasePartitions(context.Background(), &querypb.ReleasePartitionsRequest{
			CollectionID: collectionID,
			PartitionIDs: []int64{p1ID},
		})
		require.NoError(t, err)
		require.True(t, released)
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
		require.EqualValues(t, 2, getCollCalls.Load())
	})
}
