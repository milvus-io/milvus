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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	metastoremocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	qmeta "github.com/milvus-io/milvus/internal/querycoordv2/meta"
	mockrootcoord "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	pb "github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const dropPartitionTestBarrierTimeout = 5 * time.Second

func expectedCollectionResourceKeys(dbName, collName string) []message.ResourceKey {
	if dbName == "" {
		dbName = util.DefaultDBName
	}
	return []message.ResourceKey{
		message.NewSharedDBNameResourceKey(dbName),
		message.NewExclusiveCollectionNameResourceKey(dbName, collName),
	}
}

// runWithGrpcReCallLoop mirrors grpcclient.ReCall (internal/util/grpcclient/client.go:693-701),
// retrying up to maxAttempts when the serialized commonpb.Status is marked retriable.
func runWithGrpcReCallLoop(maxAttempts int, fn func() error) (attempts int, lastErr error) {
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		attempts = attempt
		err := fn()
		if err == nil {
			return attempts, nil
		}
		lastErr = err
		status := merr.Status(err)
		if !status.GetRetriable() && !merr.IsRetryableErr(merr.Error(status)) {
			return attempts, lastErr
		}
	}
	return attempts, lastErr
}

func waitForSignal(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(dropPartitionTestBarrierTimeout):
		t.Fatalf("timed out after %v waiting for %s", dropPartitionTestBarrierTimeout, desc)
	}
}

func waitForKeys(t *testing.T, ch <-chan []message.ResourceKey, desc string) []message.ResourceKey {
	t.Helper()
	select {
	case keys := <-ch:
		return keys
	case <-time.After(dropPartitionTestBarrierTimeout):
		t.Fatalf("timed out after %v waiting for %s", dropPartitionTestBarrierTimeout, desc)
		return nil
	}
}

func waitForError(t *testing.T, ch <-chan error, desc string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(dropPartitionTestBarrierTimeout):
		t.Fatalf("timed out after %v waiting for %s", dropPartitionTestBarrierTimeout, desc)
		return nil
	}
}

func TestBroadcastDropPartitionChecksLoadedPartitionUnderLock(t *testing.T) {
	paramtable.Init()

	const (
		dbName              = "default"
		collName            = "test_coll"
		dbID          int64 = 1
		collID        int64 = 100
		defaultPartID int64 = 10
		p1ID          int64 = 20
		p2ID          int64 = 30
	)

	makeCollMeta := func() *model.Collection {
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

	setupCore := func(t *testing.T, reqDB string, expectBroadcast bool) (*Core, *mocks.MixCoord, *mock_broadcaster.MockBroadcastAPI, *[][]message.ResourceKey) {
		t.Helper()
		metaMock := mockrootcoord.NewIMetaTable(t)
		metaMock.EXPECT().
			GetCollectionByName(mock.Anything, reqDB, collName, typeutil.MaxTimestamp, true).
			Return(makeCollMeta(), nil).Once()
		metaMock.EXPECT().
			GetCollectionByName(mock.Anything, reqDB, collName, typeutil.MaxTimestamp, false).
			Return(makeCollMeta(), nil).Once()
		metaMock.EXPECT().
			GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: dbName}, nil)

		mixCoord := mocks.NewMixCoord(t)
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

		return &Core{meta: metaMock, mixCoord: mixCoord}, mixCoord, bapi, &recordedKeys
	}

	dropReq := func(reqDB, partName string) *milvuspb.DropPartitionRequest {
		return &milvuspb.DropPartitionRequest{
			DbName:         reqDB,
			CollectionName: collName,
			PartitionName:  partName,
		}
	}

	matchShowPartitionsReq := func(expectedCollID, expectedPartID int64) any {
		return mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
			return req != nil &&
				req.GetCollectionID() == expectedCollID &&
				len(req.GetPartitionIDs()) == 1 &&
				req.GetPartitionIDs()[0] == expectedPartID
		})
	}

	expectedKeys := [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}

	t.Run("rejected_when_partition_loaded_at_0_percent", func(t *testing.T) {
		core, mixCoord, bapi, recordedKeys := setupCore(t, "", false)
		mixCoord.EXPECT().
			ShowLoadPartitions(mock.Anything, matchShowPartitionsReq(collID, p1ID)).
			Return(&querypb.ShowPartitionsResponse{
				Status:              merr.Success(),
				PartitionIDs:        []int64{p1ID},
				InMemoryPercentages: []int64{0},
			}, nil).Once()

		err := core.broadcastDropPartition(context.Background(), dropReq("", "p1"))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, int32(1100), merr.Code(err))
		require.ErrorContains(t, err, "partition cannot be dropped, partition is loaded, please release it first")
		require.Equal(t, expectedKeys, *recordedKeys)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("rejected_when_partition_loaded_at_100_percent", func(t *testing.T) {
		core, mixCoord, bapi, recordedKeys := setupCore(t, dbName, false)
		mixCoord.EXPECT().
			ShowLoadPartitions(mock.Anything, matchShowPartitionsReq(collID, p1ID)).
			Return(&querypb.ShowPartitionsResponse{
				Status:              merr.Success(),
				PartitionIDs:        []int64{p1ID},
				InMemoryPercentages: []int64{100},
			}, nil).Once()

		err := core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, int32(1100), merr.Code(err))
		require.ErrorContains(t, err, "partition cannot be dropped, partition is loaded, please release it first")
		require.Equal(t, expectedKeys, *recordedKeys)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("rejected_when_collection_loaded", func(t *testing.T) {
		core, mixCoord, bapi, recordedKeys := setupCore(t, dbName, false)
		// LoadCollection populates all active partitions into QueryCoord CollectionManager;
		// ShowLoadPartitions for partID returns Success even at 0% load progress.
		mixCoord.EXPECT().
			ShowLoadPartitions(mock.Anything, matchShowPartitionsReq(collID, p1ID)).
			Return(&querypb.ShowPartitionsResponse{
				Status:              merr.Success(),
				PartitionIDs:        []int64{p1ID},
				InMemoryPercentages: []int64{0},
			}, nil).Once()

		err := core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "partition cannot be dropped, partition is loaded, please release it first")
		require.Equal(t, expectedKeys, *recordedKeys)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("succeeds_when_partition_not_loaded", func(t *testing.T) {
		core, mixCoord, bapi, recordedKeys := setupCore(t, dbName, true)
		mixCoord.EXPECT().
			ShowLoadPartitions(mock.Anything, matchShowPartitionsReq(collID, p1ID)).
			Return(&querypb.ShowPartitionsResponse{
				Status: merr.Status(merr.WrapErrPartitionNotLoaded(p1ID)),
			}, nil).Once()

		err := core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.NoError(t, err)
		require.Equal(t, expectedKeys, *recordedKeys)
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
	})

	t.Run("succeeds_when_collection_not_loaded", func(t *testing.T) {
		core, mixCoord, bapi, recordedKeys := setupCore(t, dbName, true)
		mixCoord.EXPECT().
			ShowLoadPartitions(mock.Anything, matchShowPartitionsReq(collID, p1ID)).
			Return(&querypb.ShowPartitionsResponse{
				Status: merr.Status(merr.WrapErrCollectionNotLoaded(collID)),
			}, nil).Once()

		err := core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.NoError(t, err)
		require.Equal(t, expectedKeys, *recordedKeys)
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
	})

	assertNonRetriableClientErr := func(t *testing.T, err error) {
		t.Helper()
		require.Error(t, err)
		require.ErrorIs(t, err, merr.ErrCollectionDDLConflict)
		require.Equal(t, int32(113), merr.Code(err))
		require.NotErrorIs(t, err, merr.ErrServiceInternal)
		require.NotErrorIs(t, err, merr.ErrServiceNotReady)
		require.NotErrorIs(t, err, merr.ErrServiceUnavailable)
		require.Equal(t, merr.SystemError, merr.GetErrorType(err))
		require.False(t, merr.IsRetryableErr(err), "returned error must not be retriable: %v", err)

		status := merr.Status(err)
		require.Equal(t, int32(113), status.GetCode())
		require.False(t, status.GetRetriable(), "wire status must not be retriable: %v", err)

		raw, marshalErr := proto.Marshal(status)
		require.NoError(t, marshalErr)
		var wireStatus commonpb.Status
		require.NoError(t, proto.Unmarshal(raw, &wireStatus))

		roundTrip := merr.Error(&wireStatus)
		require.ErrorIs(t, roundTrip, merr.ErrCollectionDDLConflict)
		require.Equal(t, int32(113), merr.Code(roundTrip))
		require.False(t, merr.IsRetryableErr(roundTrip), "round-tripped error must not be retriable: %v", err)
		require.NotErrorIs(t, roundTrip, merr.ErrServiceNotReady)
		require.NotErrorIs(t, roundTrip, merr.ErrServiceUnavailable)
	}

	t.Run("fails_closed_non_retriable_on_show_load_partitions_rpc_error", func(t *testing.T) {
		core, mixCoord, bapi, recordedKeys := setupCore(t, dbName, false)
		rpcErr := merr.WrapErrServiceUnavailable("querycoord unavailable")
		mixCoord.EXPECT().
			ShowLoadPartitions(mock.Anything, matchShowPartitionsReq(collID, p1ID)).
			Return(nil, rpcErr).Once()

		attempts, err := runWithGrpcReCallLoop(3, func() error {
			return core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		})
		require.Equal(t, 1, attempts, "gRPC ReCall must not retry ShowLoadPartitions failure after target resolution")
		assertNonRetriableClientErr(t, err)
		require.ErrorContains(t, err, "querycoord unavailable")
		require.Equal(t, expectedKeys, *recordedKeys)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("fails_closed_non_retriable_on_show_load_partitions_go_not_ready_error", func(t *testing.T) {
		core, mixCoord, bapi, recordedKeys := setupCore(t, dbName, false)
		notReadyErr := merr.WrapErrServiceNotReady("querycoord", 7, "starting")
		mixCoord.EXPECT().
			ShowLoadPartitions(mock.Anything, matchShowPartitionsReq(collID, p1ID)).
			Return(nil, notReadyErr).Once()

		attempts, err := runWithGrpcReCallLoop(3, func() error {
			return core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		})
		require.Equal(t, 1, attempts, "gRPC ReCall must not retry ErrServiceNotReady after target resolution")
		assertNonRetriableClientErr(t, err)
		require.ErrorContains(t, err, "starting")
		require.Equal(t, expectedKeys, *recordedKeys)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("fails_closed_non_retriable_on_show_load_partitions_status_error", func(t *testing.T) {
		core, mixCoord, bapi, recordedKeys := setupCore(t, dbName, false)
		mixCoord.EXPECT().
			ShowLoadPartitions(mock.Anything, matchShowPartitionsReq(collID, p1ID)).
			Return(&querypb.ShowPartitionsResponse{
				Status: merr.Status(merr.WrapErrServiceNotReady("querycoord", 0, "starting")),
			}, nil).Once()

		attempts, err := runWithGrpcReCallLoop(3, func() error {
			return core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		})
		require.Equal(t, 1, attempts, "gRPC ReCall must not retry ShowLoadPartitions status error after target resolution")
		assertNonRetriableClientErr(t, err)
		require.ErrorContains(t, err, "starting")
		require.Equal(t, expectedKeys, *recordedKeys)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("preserves_non_retriable_show_load_partitions_errors_unchanged", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			retErr error
			target error
		}{
			{
				name:   "context_canceled",
				retErr: context.Canceled,
				target: context.Canceled,
			},
			{
				name:   "service_quota_exceeded",
				retErr: merr.WrapErrServiceQuotaExceeded("quota exceeded"),
				target: merr.ErrServiceQuotaExceeded,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				core, mixCoord, bapi, recordedKeys := setupCore(t, dbName, false)
				mixCoord.EXPECT().
					ShowLoadPartitions(mock.Anything, matchShowPartitionsReq(collID, p1ID)).
					Return(nil, tc.retErr).Once()

				attempts, err := runWithGrpcReCallLoop(3, func() error {
					return core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
				})
				require.Equal(t, 1, attempts)
				require.ErrorIs(t, err, tc.target)
				require.NotErrorIs(t, err, merr.ErrCollectionDDLConflict)
				require.False(t, merr.IsRetryableErr(err))
				require.False(t, merr.IsRetryableErr(merr.Error(merr.Status(err))))
				require.Equal(t, expectedKeys, *recordedKeys)
				bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
			})
		}
	})

	t.Run("fails_closed_when_mixcoord_nil", func(t *testing.T) {
		metaMock := mockrootcoord.NewIMetaTable(t)
		core := &Core{meta: metaMock, mixCoord: nil}

		err := core.broadcastDropPartition(context.Background(), dropReq(dbName, "p1"))
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		metaMock.AssertNotCalled(t, "GetCollectionByName", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	})
}

func TestBroadcastDropPartitionRenameAndAlterAliasBarriers(t *testing.T) {
	paramtable.Init()

	const (
		aliasName       = "alias_x"
		p1ID      int64 = 20
		p1OtherID int64 = 200
	)

	makeColl := func(dbName, name string, collID, partID int64) *model.Collection {
		return &model.Collection{
			DBID:                1,
			DBName:              dbName,
			CollectionID:        collID,
			Name:                name,
			ShardsNum:           1,
			VirtualChannelNames: []string{fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collID)},
			Partitions: []*model.Partition{
				{PartitionID: partID, PartitionName: "p1", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
			},
		}
	}

	assertNonRetriable := func(t *testing.T, err error) {
		t.Helper()
		require.Error(t, err)
		require.ErrorIs(t, err, merr.ErrCollectionDDLConflict)
		require.Equal(t, int32(113), merr.Code(err))
		require.NotErrorIs(t, err, merr.ErrServiceInternal)
		require.Equal(t, merr.SystemError, merr.GetErrorType(err))
		require.False(t, merr.IsRetryableErr(err), "error must not be retriable: %v", err)
		status := merr.Status(err)
		require.Equal(t, int32(113), status.GetCode())
		require.False(t, status.GetRetriable(), "error status must not be retriable: %v", err)

		raw, marshalErr := proto.Marshal(status)
		require.NoError(t, marshalErr)
		var wireStatus commonpb.Status
		require.NoError(t, proto.Unmarshal(raw, &wireStatus))
		roundTrip := merr.Error(&wireStatus)
		require.ErrorIs(t, roundTrip, merr.ErrCollectionDDLConflict)
		require.False(t, merr.IsRetryableErr(roundTrip), "round-tripped merr error must not be retriable: %v", err)
	}

	t.Run("alter_alias_retarget_to_different_collection_id_refuses_and_stops_grpc_recall", func(t *testing.T) {
		var mu sync.Mutex
		collA := makeColl(util.DefaultDBName, "coll_a", 1, p1ID)
		collB := makeColl(util.DefaultDBName, "coll_b", 2, p1OtherID)
		current := collA

		metaMock := mockrootcoord.NewIMetaTable(t)
		metaMock.EXPECT().
			GetCollectionByName(mock.Anything, "", aliasName, typeutil.MaxTimestamp, mock.Anything).
			RunAndReturn(func(context.Context, string, string, uint64, bool) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return current.ShallowClone(), nil
			})
		metaMock.EXPECT().
			GetDatabaseByID(mock.Anything, int64(1), typeutil.MaxTimestamp).
			Return(&model.Database{ID: 1, Name: util.DefaultDBName}, nil)

		// Both A.p1 and B.p1 are unloaded; if ReCall replayed the RPC, DropPartition would drop B.p1.
		mixCoord := mocks.NewMixCoord(t)
		staleBapi := mock_broadcaster.NewMockBroadcastAPI(t)
		staleBapi.EXPECT().Close().Return().Once()
		otherBapi := mock_broadcaster.NewMockBroadcastAPI(t)

		workerCtx, cancelWorker := context.WithCancel(context.Background())
		lockEntered := make(chan struct{})
		aliasSwitched := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case <-lockEntered:
				mu.Lock()
				current = collB
				mu.Unlock()
				close(aliasSwitched)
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
					case <-aliasSwitched:
						return staleBapi, nil
					case <-time.After(dropPartitionTestBarrierTimeout):
						return nil, merr.WrapErrServiceInternalMsg("timed out waiting for alias switch barrier")
					}
				}
				return otherBapi, nil
			}).Build()
		t.Cleanup(func() { patch.UnPatch() })

		core := &Core{meta: metaMock, mixCoord: mixCoord}
		attempts, err := runWithGrpcReCallLoop(3, func() error {
			return core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
				DbName:         "",
				CollectionName: aliasName,
				PartitionName:  "p1",
			})
		})
		assertNonRetriable(t, err)
		require.Equal(t, 1, attempts, "gRPC ReCall must stop on attempt 1 so B.p1 is not dropped")
		require.Equal(t, int32(1), lockCalls.Load())
		require.Equal(t, [][]message.ResourceKey{
			expectedCollectionResourceKeys(util.DefaultDBName, "coll_a"),
		}, lockedKeys)
		staleBapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		otherBapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		mixCoord.AssertNotCalled(t, "ShowLoadPartitions", mock.Anything, mock.Anything)
		// Verify B.p1 remains intact.
		require.Len(t, collB.Partitions, 1)
		require.Equal(t, pb.PartitionState_PartitionCreated, collB.Partitions[0].State)
	})

	t.Run("drop_and_recreate_same_collection_name_refuses_and_stops_grpc_recall", func(t *testing.T) {
		var mu sync.Mutex
		collOld := makeColl(util.DefaultDBName, "coll_a", 100, p1ID)
		collRecreated := makeColl(util.DefaultDBName, "coll_a", 200, p1OtherID)
		current := collOld

		metaMock := mockrootcoord.NewIMetaTable(t)
		metaMock.EXPECT().
			GetCollectionByName(mock.Anything, util.DefaultDBName, "coll_a", typeutil.MaxTimestamp, mock.Anything).
			RunAndReturn(func(context.Context, string, string, uint64, bool) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return current.ShallowClone(), nil
			})
		metaMock.EXPECT().
			GetDatabaseByID(mock.Anything, int64(1), typeutil.MaxTimestamp).
			Return(&model.Database{ID: 1, Name: util.DefaultDBName}, nil)

		mixCoord := mocks.NewMixCoord(t)
		staleBapi := mock_broadcaster.NewMockBroadcastAPI(t)
		staleBapi.EXPECT().Close().Return().Once()
		otherBapi := mock_broadcaster.NewMockBroadcastAPI(t)

		workerCtx, cancelWorker := context.WithCancel(context.Background())
		lockEntered := make(chan struct{})
		recreated := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case <-lockEntered:
				mu.Lock()
				current = collRecreated
				mu.Unlock()
				close(recreated)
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
					case <-recreated:
						return staleBapi, nil
					case <-time.After(dropPartitionTestBarrierTimeout):
						return nil, merr.WrapErrServiceInternalMsg("timed out waiting for recreate barrier")
					}
				}
				return otherBapi, nil
			}).Build()
		t.Cleanup(func() { patch.UnPatch() })

		core := &Core{meta: metaMock, mixCoord: mixCoord}
		attempts, err := runWithGrpcReCallLoop(3, func() error {
			return core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
				DbName:         util.DefaultDBName,
				CollectionName: "coll_a",
				PartitionName:  "p1",
			})
		})
		assertNonRetriable(t, err)
		require.Equal(t, 1, attempts, "gRPC ReCall must stop on attempt 1 so recreated coll_a.p1 is not dropped")
		require.Equal(t, int32(1), lockCalls.Load())
		require.Equal(t, [][]message.ResourceKey{
			expectedCollectionResourceKeys(util.DefaultDBName, "coll_a"),
		}, lockedKeys)
		staleBapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		otherBapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		mixCoord.AssertNotCalled(t, "ShowLoadPartitions", mock.Anything, mock.Anything)
		// Verify recreated coll_a.p1 remains intact.
		require.Len(t, collRecreated.Partitions, 1)
		require.Equal(t, pb.PartitionState_PartitionCreated, collRecreated.Partitions[0].State)
	})

	t.Run("rename_collection_via_alias_same_id_relocks_and_succeeds", func(t *testing.T) {
		var mu sync.Mutex
		current := makeColl(util.DefaultDBName, "coll_a", 1, p1ID)

		metaMock := mockrootcoord.NewIMetaTable(t)
		metaMock.EXPECT().
			GetCollectionByName(mock.Anything, util.DefaultDBName, aliasName, typeutil.MaxTimestamp, mock.Anything).
			RunAndReturn(func(context.Context, string, string, uint64, bool) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return current.ShallowClone(), nil
			})
		metaMock.EXPECT().
			GetDatabaseByID(mock.Anything, int64(1), typeutil.MaxTimestamp).
			Return(&model.Database{ID: 1, Name: util.DefaultDBName}, nil)

		mixCoord := mocks.NewMixCoord(t)
		mixCoord.EXPECT().
			ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
				return req != nil && req.GetCollectionID() == 1 && len(req.GetPartitionIDs()) == 1 && req.GetPartitionIDs()[0] == p1ID
			})).
			Return(&querypb.ShowPartitionsResponse{
				Status: merr.Status(merr.WrapErrPartitionNotLoaded(p1ID)),
			}, nil).Once()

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
				current = makeColl(util.DefaultDBName, "coll_c", 1, p1ID)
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
					case <-time.After(dropPartitionTestBarrierTimeout):
						return nil, merr.WrapErrServiceInternalMsg("timed out waiting for rename barrier")
					}
				}
				return freshBapi, nil
			}).Build()
		t.Cleanup(func() { patch.UnPatch() })

		core := &Core{meta: metaMock, mixCoord: mixCoord}
		err := core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
			DbName:         util.DefaultDBName,
			CollectionName: aliasName,
			PartitionName:  "p1",
		})
		require.NoError(t, err)
		require.Equal(t, int32(2), lockCalls.Load())
		require.Equal(t, [][]message.ResourceKey{
			expectedCollectionResourceKeys(util.DefaultDBName, "coll_a"),
			expectedCollectionResourceKeys(util.DefaultDBName, "coll_c"),
		}, lockedKeys)
		staleBapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		freshBapi.AssertNumberOfCalls(t, "Broadcast", 1)
	})

	t.Run("rename_retry_exhaustion_non_retriable_and_stops_grpc_recall", func(t *testing.T) {
		var mu sync.Mutex
		version := 0
		current := makeColl(util.DefaultDBName, "coll_0", 1, p1ID)

		metaMock := mockrootcoord.NewIMetaTable(t)
		metaMock.EXPECT().
			GetCollectionByName(mock.Anything, util.DefaultDBName, aliasName, typeutil.MaxTimestamp, mock.Anything).
			RunAndReturn(func(context.Context, string, string, uint64, bool) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return current.ShallowClone(), nil
			})
		metaMock.EXPECT().
			GetDatabaseByID(mock.Anything, int64(1), typeutil.MaxTimestamp).
			Return(&model.Database{ID: 1, Name: util.DefaultDBName}, nil)

		mixCoord := mocks.NewMixCoord(t)
		staleAPIs := make([]*mock_broadcaster.MockBroadcastAPI, 0, maxBroadcastLockRetries)
		expectedKeySeq := make([][]message.ResourceKey, 0, maxBroadcastLockRetries)
		for i := 0; i < maxBroadcastLockRetries; i++ {
			b := mock_broadcaster.NewMockBroadcastAPI(t)
			b.EXPECT().Close().Return().Once()
			staleAPIs = append(staleAPIs, b)
			expectedKeySeq = append(expectedKeySeq, expectedCollectionResourceKeys(util.DefaultDBName, fmt.Sprintf("coll_%d", i)))
		}

		var lockedKeys [][]message.ResourceKey
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				mu.Lock()
				idx := version
				lockedKeys = append(lockedKeys, append([]message.ResourceKey(nil), rks...))
				version++
				current = makeColl(util.DefaultDBName, fmt.Sprintf("coll_%d", version), 1, p1ID)
				mu.Unlock()
				return staleAPIs[idx], nil
			}).Build()
		t.Cleanup(func() { patch.UnPatch() })

		core := &Core{meta: metaMock, mixCoord: mixCoord}
		attempts, err := runWithGrpcReCallLoop(3, func() error {
			return core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
				DbName:         util.DefaultDBName,
				CollectionName: aliasName,
				PartitionName:  "p1",
			})
		})
		assertNonRetriable(t, err)
		require.Equal(t, 1, attempts, "gRPC ReCall must stop on attempt 1 after relock exhaustion")
		require.Equal(t, expectedKeySeq, lockedKeys)
		for _, b := range staleAPIs {
			b.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		}
		mixCoord.AssertNotCalled(t, "ShowLoadPartitions", mock.Anything, mock.Anything)
	})

	t.Run("show_load_partitions_not_ready_stops_grpc_recall_when_alias_moves_to_collection_b", func(t *testing.T) {
		var mu sync.Mutex
		collA := makeColl(util.DefaultDBName, "coll_a", 1, p1ID)
		collB := makeColl(util.DefaultDBName, "coll_b", 2, p1OtherID)
		current := collA

		metaMock := mockrootcoord.NewIMetaTable(t)
		metaMock.EXPECT().
			GetCollectionByName(mock.Anything, util.DefaultDBName, aliasName, typeutil.MaxTimestamp, mock.Anything).
			RunAndReturn(func(context.Context, string, string, uint64, bool) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return current.ShallowClone(), nil
			})
		metaMock.EXPECT().
			GetDatabaseByID(mock.Anything, int64(1), typeutil.MaxTimestamp).
			Return(&model.Database{ID: 1, Name: util.DefaultDBName}, nil)

		mixCoord := mocks.NewMixCoord(t)
		mixCoord.EXPECT().
			ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
				return req != nil && req.GetCollectionID() == 1 && len(req.GetPartitionIDs()) == 1 && req.GetPartitionIDs()[0] == p1ID
			})).
			Return(&querypb.ShowPartitionsResponse{
				Status: merr.Status(merr.WrapErrServiceNotReady("querycoord", 0, "unhealthy")),
			}, nil).Once()

		bapiA := mock_broadcaster.NewMockBroadcastAPI(t)
		// Move alias from A to B as soon as attempt 1 releases A's lock.
		bapiA.EXPECT().Close().Run(func() {
			mu.Lock()
			current = collB
			mu.Unlock()
		}).Once()
		bapiB := mock_broadcaster.NewMockBroadcastAPI(t)

		var lockCalls atomic.Int32
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				if lockCalls.Add(1) == 1 {
					return bapiA, nil
				}
				return bapiB, nil
			}).Build()
		t.Cleanup(func() { patch.UnPatch() })

		core := &Core{meta: metaMock, mixCoord: mixCoord}
		attempts, err := runWithGrpcReCallLoop(3, func() error {
			return core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
				DbName:         util.DefaultDBName,
				CollectionName: aliasName,
				PartitionName:  "p1",
			})
		})
		assertNonRetriable(t, err)
		require.NotErrorIs(t, err, merr.ErrServiceNotReady)
		require.ErrorContains(t, err, "unhealthy")
		require.Equal(t, 1, attempts, "gRPC ReCall must stop on attempt 1 so B.p1 is never dropped")
		require.Equal(t, int32(1), lockCalls.Load())
		bapiA.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		bapiB.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		require.Equal(t, pb.PartitionState_PartitionCreated, collB.Partitions[0].State)
	})
}

type perKeyLockTable struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func newPerKeyLockTable() *perKeyLockTable {
	return &perKeyLockTable{locks: make(map[string]*sync.Mutex)}
}

func (l *perKeyLockTable) lockFor(key string) *sync.Mutex {
	l.mu.Lock()
	defer l.mu.Unlock()
	m, ok := l.locks[key]
	if !ok {
		m = &sync.Mutex{}
		l.locks[key] = m
	}
	return m
}

type serializedLockBroadcastAPI struct {
	lock         *sync.Mutex
	unlocked     atomic.Bool
	broadcastCnt *atomic.Int32
}

func (a *serializedLockBroadcastAPI) Broadcast(_ context.Context, _ message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
	a.broadcastCnt.Add(1)
	if a.unlocked.CompareAndSwap(false, true) {
		a.lock.Unlock()
	}
	return &types.BroadcastAppendResult{}, nil
}

func (a *serializedLockBroadcastAPI) Close() {
	if a.unlocked.CompareAndSwap(false, true) {
		a.lock.Unlock()
	}
}

func TestBroadcastDropPartitionSerializedOrderAWithLoadAckBarrier(t *testing.T) {
	paramtable.Init()

	const (
		dbName              = "default"
		collName            = "test_coll"
		dbID          int64 = 1
		collID        int64 = 100
		defaultPartID int64 = 10
		p1ID          int64 = 20
		p2ID          int64 = 30
	)

	for _, loadKind := range []string{"LoadPartitions", "LoadCollection"} {
		t.Run("order_a_"+loadKind+"_blocks_drop_until_ack_then_rejects_1100", func(t *testing.T) {
			catalog := metastoremocks.NewQueryCoordCatalog(t)
			catalog.EXPECT().SaveCollection(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			catalog.EXPECT().SaveCollection(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			collMgr := qmeta.NewCollectionManager(catalog)

			metaMock := mockrootcoord.NewIMetaTable(t)
			metaMock.EXPECT().
				GetCollectionByName(mock.Anything, dbName, collName, typeutil.MaxTimestamp, mock.Anything).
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
			metaMock.EXPECT().
				GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
				Return(&model.Database{ID: dbID, Name: dbName}, nil)

			// Wire MixCoord.ShowLoadPartitions directly to the real CollectionManager.GetPartitionLoadPercentage
			// matching QueryCoord Server.ShowLoadPartitions semantics.
			mixCoord := mocks.NewMixCoord(t)
			mixCoord.EXPECT().
				ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
					return req != nil && req.GetCollectionID() == collID && len(req.GetPartitionIDs()) == 1 && req.GetPartitionIDs()[0] == p1ID
				})).
				RunAndReturn(func(ctx context.Context, req *querypb.ShowPartitionsRequest) (*querypb.ShowPartitionsResponse, error) {
					pct := collMgr.GetPartitionLoadPercentage(ctx, req.GetPartitionIDs()[0])
					if pct < 0 {
						return &querypb.ShowPartitionsResponse{
							Status: merr.Status(merr.WrapErrPartitionNotLoaded(req.GetPartitionIDs()[0])),
						}, nil
					}
					return &querypb.ShowPartitionsResponse{
						Status:              merr.Success(),
						PartitionIDs:        req.GetPartitionIDs(),
						InMemoryPercentages: []int64{int64(pct)},
					}, nil
				}).Once()

			lockTable := newPerKeyLockTable()
			expectedKeys := expectedCollectionResourceKeys(dbName, collName)
			lockKey := expectedKeys[1].Key
			dropWaitingForLock := make(chan []message.ResourceKey, 1)
			var dropBroadcasts atomic.Int32

			patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
				func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
					dropWaitingForLock <- append([]message.ResourceKey(nil), rks...)
					mu := lockTable.lockFor(rks[1].Key)
					mu.Lock()
					return &serializedLockBroadcastAPI{lock: mu, broadcastCnt: &dropBroadcasts}, nil
				}).Build()
			t.Cleanup(func() { patch.UnPatch() })

			// Simulate Order A: LoadPartitions / LoadCollection acquires ExclusiveCollectionName first
			// and pauses inside alterLoadConfigV2AckCallback before PutCollection + unlock.
			ackPaused := make(chan struct{})
			releaseAck := make(chan struct{})
			var releaseOnce sync.Once
			unblockAck := func() { releaseOnce.Do(func() { close(releaseAck) }) }

			loadErrCh := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				mu := lockTable.lockFor(lockKey)
				mu.Lock()
				defer mu.Unlock()
				close(ackPaused)
				select {
				case <-releaseAck:
				case <-time.After(dropPartitionTestBarrierTimeout):
					loadErrCh <- merr.WrapErrServiceInternalMsg("timed out waiting to release load ACK barrier")
					return
				}

				// Synchronous CollectionManager.PutCollection inside LoadCollectionJob.Execute
				// before MarkAckCallbackDone unlocks ExclusiveCollectionName.
				parts := []*qmeta.Partition{
					{PartitionLoadInfo: &querypb.PartitionLoadInfo{CollectionID: collID, PartitionID: p1ID, ReplicaNumber: 1, Status: querypb.LoadStatus_Loading}},
				}
				if loadKind == "LoadCollection" {
					parts = []*qmeta.Partition{
						{PartitionLoadInfo: &querypb.PartitionLoadInfo{CollectionID: collID, PartitionID: defaultPartID, ReplicaNumber: 1, Status: querypb.LoadStatus_Loading}},
						{PartitionLoadInfo: &querypb.PartitionLoadInfo{CollectionID: collID, PartitionID: p1ID, ReplicaNumber: 1, Status: querypb.LoadStatus_Loading}},
						{PartitionLoadInfo: &querypb.PartitionLoadInfo{CollectionID: collID, PartitionID: p2ID, ReplicaNumber: 1, Status: querypb.LoadStatus_Loading}},
					}
				}
				loadErrCh <- collMgr.PutCollection(context.Background(), &qmeta.Collection{
					CollectionLoadInfo: &querypb.CollectionLoadInfo{
						CollectionID:  collID,
						ReplicaNumber: 1,
						Status:        querypb.LoadStatus_Loading,
						LoadType:      querypb.LoadType_LoadCollection,
					},
				}, parts...)
			}()

			core := &Core{meta: metaMock, mixCoord: mixCoord}
			dropErrCh := make(chan error, 1)
			t.Cleanup(func() {
				unblockAck()
				wg.Wait()
			})

			waitForSignal(t, ackPaused, "Load ACK pause")

			wg.Add(1)
			go func() {
				defer wg.Done()
				dropErrCh <- core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
					DbName:         dbName,
					CollectionName: collName,
					PartitionName:  "p1",
				})
			}()

			// Prove DropPartition entered StartBroadcastWithResourceKeys with exact keys and is blocked while Load ACK is paused.
			gotKeys := waitForKeys(t, dropWaitingForLock, "DropPartition lock wait")
			require.Equal(t, expectedKeys, gotKeys)
			select {
			case err := <-dropErrCh:
				t.Fatalf("DropPartition finished before Load ACK unlocked ExclusiveCollectionName: %v", err)
			case <-time.After(50 * time.Millisecond):
			}

			// Resume Load ACK -> PutCollection -> unlock -> DropPartition unblocks and observes loaded p1 at 0%.
			unblockAck()
			require.NoError(t, waitForError(t, loadErrCh, "Load ACK completion"))

			dropErr := waitForError(t, dropErrCh, "DropPartition completion")
			require.ErrorIs(t, dropErr, merr.ErrParameterInvalid)
			require.Equal(t, int32(1100), merr.Code(dropErr))
			require.ErrorContains(t, dropErr, "partition cannot be dropped, partition is loaded, please release it first")
			require.Equal(t, int32(0), dropBroadcasts.Load())
		})
	}
}

func TestBroadcastDropPartitionAuthoritativeDBNameWithStaleCollDBName(t *testing.T) {
	paramtable.Init()

	const (
		staleDBName       = "stale_db"
		realDBName        = "real_db"
		collName          = "test_coll"
		dbID        int64 = 2
		collID      int64 = 100
		p1ID        int64 = 20
	)

	coll := &model.Collection{
		DBID:                dbID,
		DBName:              staleDBName,
		CollectionID:        collID,
		Name:                collName,
		ShardsNum:           1,
		VirtualChannelNames: []string{"by-dev-rootcoord-dml_0_100v0"},
		Partitions: []*model.Partition{
			{PartitionID: p1ID, PartitionName: "p1", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
		},
	}

	metaMock := mockrootcoord.NewIMetaTable(t)
	metaMock.EXPECT().
		GetCollectionByName(mock.Anything, realDBName, collName, typeutil.MaxTimestamp, true).
		Return(coll.ShallowClone(), nil).Once()
	metaMock.EXPECT().
		GetCollectionByName(mock.Anything, realDBName, collName, typeutil.MaxTimestamp, false).
		Return(coll.ShallowClone(), nil).Once()
	metaMock.EXPECT().
		GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
		Return(&model.Database{ID: dbID, Name: realDBName}, nil)

	mixCoord := mocks.NewMixCoord(t)
	mixCoord.EXPECT().
		ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
			return req != nil && req.GetCollectionID() == collID && len(req.GetPartitionIDs()) == 1 && req.GetPartitionIDs()[0] == p1ID
		})).
		Return(&querypb.ShowPartitionsResponse{
			Status: merr.Status(merr.WrapErrPartitionNotLoaded(p1ID)),
		}, nil).Once()

	var broadcastedMsg message.BroadcastMutableMessage
	bapi := mock_broadcaster.NewMockBroadcastAPI(t)
	bapi.EXPECT().Close().Return().Once()
	bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			broadcastedMsg = msg
			return &types.BroadcastAppendResult{}, nil
		}).Once()

	var lockedKeys [][]message.ResourceKey
	patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			lockedKeys = append(lockedKeys, append([]message.ResourceKey(nil), rks...))
			return bapi, nil
		}).Build()
	t.Cleanup(func() { patch.UnPatch() })

	core := &Core{meta: metaMock, mixCoord: mixCoord}
	err := core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
		DbName:         realDBName,
		CollectionName: collName,
		PartitionName:  "p1",
	})
	require.NoError(t, err)
	require.Equal(t, [][]message.ResourceKey{
		expectedCollectionResourceKeys(realDBName, collName),
	}, lockedKeys, "lock keys must use authoritative DB name resolved via DBID, not stale coll.DBName")

	require.NotNil(t, broadcastedMsg)
	dropMsg := message.MustAsBroadcastDropPartitionMessageV1(broadcastedMsg)
	require.Equal(t, realDBName, dropMsg.MustBody().GetDbName(), "DropPartitionRequest body must use authoritative DB name")
	require.Equal(t, collName, dropMsg.MustBody().GetCollectionName())
}

func TestStartBroadcastWithAliasOrCollectionLockAvailabilityPolicy(t *testing.T) {
	paramtable.Init()

	const (
		dbName         = "default"
		collName       = "test_coll"
		dbID     int64 = 1
		collID   int64 = 100
	)

	makeColl := func() *model.Collection {
		return &model.Collection{
			DBID:         dbID,
			DBName:       dbName,
			CollectionID: collID,
			Name:         collName,
		}
	}

	t.Run("initial_lookup_allows_unavailable_locked_lookup_enforces_false", func(t *testing.T) {
		metaMock := mockrootcoord.NewIMetaTable(t)
		metaMock.EXPECT().
			GetCollectionByName(mock.Anything, dbName, collName, typeutil.MaxTimestamp, true).
			Return(makeColl(), nil).Once()
		metaMock.EXPECT().
			GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: dbName}, nil).Once()
		metaMock.EXPECT().
			GetCollectionByName(mock.Anything, dbName, collName, typeutil.MaxTimestamp, false).
			Return(nil, merr.WrapErrCollectionNotFoundWithDB(dbName, collName)).Once()

		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Once()
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return bapi, nil
			}).Build()
		t.Cleanup(func() { patch.UnPatch() })

		core := &Core{meta: metaMock}
		gotAPI, gotColl, err := core.startBroadcastWithAliasOrCollectionLock(context.Background(), dbName, collName, false)
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
		require.Nil(t, gotAPI)
		require.Nil(t, gotColl)
	})

	t.Run("locked_lookup_honors_allow_unavailable_true_and_returns_verified_collection", func(t *testing.T) {
		metaMock := mockrootcoord.NewIMetaTable(t)
		metaMock.EXPECT().
			GetCollectionByName(mock.Anything, dbName, collName, typeutil.MaxTimestamp, true).
			Return(makeColl(), nil).Times(2)
		metaMock.EXPECT().
			GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: dbName}, nil).Times(2)

		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return bapi, nil
			}).Build()
		t.Cleanup(func() { patch.UnPatch() })

		core := &Core{meta: metaMock}
		gotAPI, gotColl, err := core.startBroadcastWithAliasOrCollectionLock(context.Background(), dbName, collName, true)
		require.NoError(t, err)
		require.Same(t, bapi, gotAPI)
		require.NotNil(t, gotColl)
		require.Equal(t, collID, gotColl.CollectionID)
	})

	t.Run("resolve_db_name_fallbacks_and_db_not_found_error", func(t *testing.T) {
		metaMock := mockrootcoord.NewIMetaTable(t)
		metaMock.EXPECT().
			GetDatabaseByID(mock.Anything, int64(99), typeutil.MaxTimestamp).
			Return(nil, merr.WrapErrDatabaseNotFound(99)).Once()

		core := &Core{meta: metaMock}
		_, err := core.resolveBroadcastDBName(context.Background(), &model.Collection{DBID: 99, DBName: "stale"}, "req_db")
		require.ErrorIs(t, err, merr.ErrDatabaseNotFound)

		// Legacy NonDBID falls back to coll.DBName, then reqDBName, then DefaultDBName.
		got, err := core.resolveBroadcastDBName(context.Background(), &model.Collection{DBID: util.NonDBID, DBName: "legacy_db"}, "req_db")
		require.NoError(t, err)
		require.Equal(t, "legacy_db", got)

		got, err = core.resolveBroadcastDBName(context.Background(), &model.Collection{DBID: util.NonDBID}, "req_db")
		require.NoError(t, err)
		require.Equal(t, "req_db", got)

		got, err = core.resolveBroadcastDBName(context.Background(), &model.Collection{DBID: util.NonDBID}, "")
		require.NoError(t, err)
		require.Equal(t, util.DefaultDBName, got)
	})
}
