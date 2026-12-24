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
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/milvuspb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	metastoremocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	qcmeta "github.com/milvus-io/milvus/internal/querycoordv2/meta"
	rootcoordmocks "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	pb "github.com/milvus-io/milvus/pkg/v2/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v2/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v2/util"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

const dropPartitionTestWaitTimeout = 5 * time.Second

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
	case <-time.After(dropPartitionTestWaitTimeout):
		require.FailNowf(t, "timed out waiting for signal", "waiting for %s", desc)
	}
}

func waitForError(t *testing.T, ch <-chan error, desc string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(dropPartitionTestWaitTimeout):
		require.FailNowf(t, "timed out waiting for result", "waiting for %s", desc)
		return nil
	}
}

// runWithGrpcReCallRetry mirrors distributed MixCoord client ReCall retry behavior
// (internal/util/grpcclient/client.go:656-662): it serializes status through protobuf
// wire round-trip and retries only when the reconstructed error is marked retriable.
func runWithGrpcReCallRetry(t *testing.T, maxAttempts int, fn func() error) (int, error) {
	t.Helper()
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		lastErr = fn()
		if lastErr == nil {
			return attempt, nil
		}
		status := merr.Status(lastErr)
		raw, err := proto.Marshal(status)
		require.NoError(t, err)
		var wireStatus commonpb.Status
		require.NoError(t, proto.Unmarshal(raw, &wireStatus))
		if !wireStatus.GetRetriable() && !merr.IsRetryableErr(merr.Error(&wireStatus)) {
			return attempt, lastErr
		}
	}
	return maxAttempts, lastErr
}

func TestBroadcastDropPartitionLoadCheck(t *testing.T) {
	paramtable.Init()

	const (
		dbName        = "default"
		collName      = "test_drop_partition_race"
		dbID          = int64(1)
		collID        = int64(100)
		defaultPartID = int64(10)
		p1ID          = int64(20)
		p2ID          = int64(30)
	)

	makeCollection := func() *model.Collection {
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

	setupCore := func(t *testing.T, expectBroadcast bool) (*Core, *mocks.MixCoord, *mock_broadcaster.MockBroadcastAPI, *resourceKeyRecorder) {
		t.Helper()

		origWAL := streaming.WAL()
		wal := mock_streaming.NewMockWALAccesser(t)
		wal.EXPECT().ControlChannel().Return("by-dev-rootcoord-dml_0").Maybe()
		streaming.SetWALForTest(wal)
		t.Cleanup(func() { streaming.SetWALForTest(origWAL) })

		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetCollectionByName(mock.Anything, dbName, collName, typeutil.MaxTimestamp).
			Return(makeCollection(), nil).Times(2)
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: dbName}, nil).Times(2)

		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Once()
		if expectBroadcast {
			bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).Return(&types.BroadcastAppendResult{}, nil).Once()
		}

		recorder := &resourceKeyRecorder{}
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				recorder.record(rks)
				return bapi, nil
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		mixCoord := mocks.NewMixCoord(t)
		return &Core{meta: metaMock, mixCoord: mixCoord}, mixCoord, bapi, recorder
	}

	dropReq := func(partName string) *milvuspb.DropPartitionRequest {
		return &milvuspb.DropPartitionRequest{
			DbName:         dbName,
			CollectionName: collName,
			PartitionName:  partName,
		}
	}

	t.Run("rejected_when_partition_loading_0_percent", func(t *testing.T) {
		core, mixCoord, bapi, recorder := setupCore(t, false)
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
			return req.GetCollectionID() == collID && len(req.GetPartitionIDs()) == 1 && req.GetPartitionIDs()[0] == p1ID
		})).Return(&querypb.ShowPartitionsResponse{
			Status:              merr.Success(),
			PartitionIDs:        []int64{p1ID},
			InMemoryPercentages: []int64{0},
		}, nil).Once()

		err := core.broadcastDropPartition(context.Background(), dropReq("p1"))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, int32(1100), merr.Code(err))
		require.ErrorContains(t, err, "partition cannot be dropped, partition is loaded, please release it first")
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("rejected_when_partition_loaded_100_percent", func(t *testing.T) {
		core, mixCoord, bapi, recorder := setupCore(t, false)
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
			return req.GetCollectionID() == collID && len(req.GetPartitionIDs()) == 1 && req.GetPartitionIDs()[0] == p1ID
		})).Return(&querypb.ShowPartitionsResponse{
			Status:              merr.Success(),
			PartitionIDs:        []int64{p1ID},
			InMemoryPercentages: []int64{100},
		}, nil).Once()

		err := core.broadcastDropPartition(context.Background(), dropReq("p1"))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, int32(1100), merr.Code(err))
		require.ErrorContains(t, err, "partition cannot be dropped, partition is loaded, please release it first")
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("rejected_when_loaded_via_load_collection", func(t *testing.T) {
		core, mixCoord, bapi, recorder := setupCore(t, false)
		// LoadCollection registers all active partitions in QueryCoord's CollectionManager,
		// so ShowLoadPartitions for p1 succeeds with Status=Success.
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
			return req.GetCollectionID() == collID && len(req.GetPartitionIDs()) == 1 && req.GetPartitionIDs()[0] == p1ID
		})).Return(&querypb.ShowPartitionsResponse{
			Status:              merr.Success(),
			PartitionIDs:        []int64{p1ID},
			InMemoryPercentages: []int64{0},
		}, nil).Once()

		err := core.broadcastDropPartition(context.Background(), dropReq("p1"))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, int32(1100), merr.Code(err))
		require.ErrorContains(t, err, "partition cannot be dropped, partition is loaded, please release it first")
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("succeeds_when_partition_not_loaded", func(t *testing.T) {
		core, mixCoord, bapi, recorder := setupCore(t, true)
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
			return req.GetCollectionID() == collID && len(req.GetPartitionIDs()) == 1 && req.GetPartitionIDs()[0] == p1ID
		})).Return(&querypb.ShowPartitionsResponse{
			Status: merr.Status(merr.WrapErrPartitionNotLoaded(p1ID)),
		}, nil).Once()

		err := core.broadcastDropPartition(context.Background(), dropReq("p1"))
		require.NoError(t, err)
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
	})

	t.Run("succeeds_when_collection_not_loaded", func(t *testing.T) {
		core, mixCoord, bapi, recorder := setupCore(t, true)
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
			return req.GetCollectionID() == collID && len(req.GetPartitionIDs()) == 1 && req.GetPartitionIDs()[0] == p1ID
		})).Return(&querypb.ShowPartitionsResponse{
			Status: merr.Status(merr.WrapErrCollectionNotLoaded(collID)),
		}, nil).Once()

		err := core.broadcastDropPartition(context.Background(), dropReq("p1"))
		require.NoError(t, err)
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		bapi.AssertNumberOfCalls(t, "Broadcast", 1)
	})

	t.Run("fails_closed_on_rpc_error", func(t *testing.T) {
		core, mixCoord, bapi, recorder := setupCore(t, false)
		rpcErr := errors.New("querycoord rpc timeout")
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.Anything).Return(nil, rpcErr).Once()

		err := core.broadcastDropPartition(context.Background(), dropReq("p1"))
		require.ErrorIs(t, err, rpcErr)
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("fails_closed_on_non_retriable_status_error_unchanged", func(t *testing.T) {
		core, mixCoord, bapi, recorder := setupCore(t, false)
		nonRetriableErr := merr.WrapErrIoFailedReason("storage metadata read failed")
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.Anything).Return(&querypb.ShowPartitionsResponse{
			Status: merr.Status(nonRetriableErr),
		}, nil).Once()

		attempts, err := runWithGrpcReCallRetry(t, 3, func() error {
			return core.broadcastDropPartition(context.Background(), dropReq("p1"))
		})
		require.ErrorIs(t, err, merr.ErrIoFailed)
		assert.False(t, errors.Is(err, merr.ErrCollectionDDLConflict))
		assert.False(t, merr.IsRetryableErr(err))
		assert.False(t, merr.Status(err).GetRetriable())
		assert.Equal(t, 1, attempts)
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})

	t.Run("fails_closed_on_retryable_status_error_without_wrapping_retryable_sentinel", func(t *testing.T) {
		retryableCases := []struct {
			name        string
			err         error
			wantContain string
		}{
			{
				name:        "service_not_ready",
				err:         merr.WrapErrServiceNotReadyMsg("querycoord booting"),
				wantContain: "querycoord booting",
			},
			{
				name:        "service_unavailable",
				err:         merr.ErrServiceUnavailable,
				wantContain: merr.ErrServiceUnavailable.Error(),
			},
			{
				name:        "too_many_requests",
				err:         merr.WrapErrTooManyRequests(100),
				wantContain: "too many concurrent requests",
			},
		}

		for _, tc := range retryableCases {
			t.Run(tc.name, func(t *testing.T) {
				core, mixCoord, bapi, recorder := setupCore(t, false)
				mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.Anything).Return(&querypb.ShowPartitionsResponse{
					Status: merr.Status(tc.err),
				}, nil).Once()

				attempts, err := runWithGrpcReCallRetry(t, 3, func() error {
					return core.broadcastDropPartition(context.Background(), dropReq("p1"))
				})
				require.ErrorIs(t, err, merr.ErrCollectionDDLConflict)
				assert.False(t, errors.Is(err, merr.ErrServiceInternal))
				assert.False(t, errors.Is(err, merr.ErrParameterInvalid))
				assert.False(t, errors.Is(err, tc.err), "must not %%w-wrap retryable sentinel")
				assert.Equal(t, int32(113), merr.Code(err))
				assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
				assert.ErrorContains(t, err, tc.wantContain)
				assert.False(t, merr.IsRetryableErr(err))
				status := merr.Status(err)
				assert.Equal(t, int32(113), status.GetCode())
				assert.False(t, status.GetRetriable())
				wireErr := merr.Error(status)
				assert.ErrorIs(t, wireErr, merr.ErrCollectionDDLConflict)
				assert.False(t, merr.IsRetryableErr(wireErr))
				assert.Equal(t, 1, attempts)
				require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
				bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
			})
		}
	})

	t.Run("fails_fast_before_lock_when_mixcoord_nil", func(t *testing.T) {
		metaMock := rootcoordmocks.NewIMetaTable(t)
		recorder := &resourceKeyRecorder{}
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				recorder.record(rks)
				return nil, errors.New("lock must not be acquired when mixCoord is nil")
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		core := &Core{meta: metaMock, mixCoord: nil}
		err := core.broadcastDropPartition(context.Background(), dropReq("p1"))
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		assert.ErrorContains(t, err, "mixCoord is not initialized")
		assert.Empty(t, recorder.snapshot())
		metaMock.AssertNotCalled(t, "GetCollectionByName", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("rejects_default_partition", func(t *testing.T) {
		core := &Core{}
		err := core.broadcastDropPartition(context.Background(), dropReq(Params.CommonCfg.DefaultPartitionName.GetValue()))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "default partition cannot be deleted")
	})

	t.Run("ignores_missing_partition", func(t *testing.T) {
		core, mixCoord, bapi, recorder := setupCore(t, false)
		err := core.broadcastDropPartition(context.Background(), dropReq("non_existent_part"))
		require.ErrorIs(t, err, errIgnoredDropPartition)
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
		mixCoord.AssertNotCalled(t, "ShowLoadPartitions", mock.Anything, mock.Anything)
		bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	})
}

func TestBroadcastDropPartitionRenameAndAlterAliasBarriers(t *testing.T) {
	paramtable.Init()

	const (
		aliasName     = "alias_target"
		dbID          = int64(1)
		collAID       = int64(100)
		collBID       = int64(200)
		defaultPartID = int64(10)
		p1ID          = int64(20)
	)

	makeColl := func(dbName, collName string, collID int64) *model.Collection {
		return &model.Collection{
			DBID:                dbID,
			DBName:              dbName,
			CollectionID:        collID,
			Name:                collName,
			ShardsNum:           1,
			VirtualChannelNames: []string{fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collID)},
			Partitions: []*model.Partition{
				{PartitionID: defaultPartID, PartitionName: "_default", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
				{PartitionID: p1ID, PartitionName: "p1", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
			},
		}
	}

	t.Run("alter_alias_changes_target_collection_id_non_retriable_preserves_B_under_recall_retry", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), dropPartitionTestWaitTimeout)
		t.Cleanup(cancel)

		origWAL := streaming.WAL()
		wal := mock_streaming.NewMockWALAccesser(t)
		wal.EXPECT().ControlChannel().Return("by-dev-rootcoord-dml_0").Maybe()
		streaming.SetWALForTest(wal)
		t.Cleanup(func() { streaming.SetWALForTest(origWAL) })

		var mu sync.Mutex
		current := makeColl(util.DefaultDBName, "coll_a", collAID)
		droppedOnB := false

		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetCollectionByName(mock.Anything, "", aliasName, typeutil.MaxTimestamp).
			RunAndReturn(func(context.Context, string, string, Timestamp) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return current.ShallowClone(), nil
			})
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: util.DefaultDBName}, nil)

		staleBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
		staleBAPI.EXPECT().Close().Return().Once()

		bBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
		bBAPI.EXPECT().Close().Return().Maybe()
		bBAPI.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
			func(context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
				mu.Lock()
				droppedOnB = true
				mu.Unlock()
				return &types.BroadcastAppendResult{}, nil
			},
		).Maybe()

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
				if lockCalls.Add(1) == 1 {
					close(barrierEntered)
					select {
					case <-barrierRelease:
					case <-callCtx.Done():
						return nil, callCtx.Err()
					}
					return staleBAPI, nil
				}
				return bBAPI, nil
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		// Both A.p1 and B.p1 are unloaded, so if ReCall erroneously retried attempt 2,
		// B.p1 would pass ShowLoadPartitions and be dropped.
		mixCoord := mocks.NewMixCoord(t)
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.Anything).Return(&querypb.ShowPartitionsResponse{
			Status: merr.Status(merr.WrapErrPartitionNotLoaded(p1ID)),
		}, nil).Maybe()

		core := &Core{meta: metaMock, mixCoord: mixCoord}

		type retryResult struct {
			attempts int
			err      error
		}
		resCh := make(chan retryResult, 1)
		go func() {
			attempts, err := runWithGrpcReCallRetry(t, 3, func() error {
				return core.broadcastDropPartition(ctx, &milvuspb.DropPartitionRequest{
					DbName:         "", // empty DB normalizes to "default"
					CollectionName: aliasName,
					PartitionName:  "p1",
				})
			})
			resCh <- retryResult{attempts: attempts, err: err}
		}()

		waitForSignal(t, barrierEntered, "alias barrierEntered")
		// Simulate AlterAlias retargeting alias_target from coll_a (100) -> coll_b (200)
		// while DropPartition is waiting on default:coll_a.
		mu.Lock()
		current = makeColl(util.DefaultDBName, "coll_b", collBID)
		mu.Unlock()
		releaseBarrier()

		var res retryResult
		select {
		case res = <-resCh:
		case <-time.After(dropPartitionTestWaitTimeout):
			require.FailNow(t, "timed out waiting for alter_alias retry result")
		}

		require.ErrorIs(t, res.err, merr.ErrCollectionDDLConflict)
		assert.Equal(t, int32(113), merr.Code(res.err))
		assert.False(t, errors.Is(res.err, merr.ErrServiceInternal))
		assert.False(t, errors.Is(res.err, merr.ErrParameterInvalid))
		assert.Equal(t, merr.SystemError, merr.GetErrorType(res.err))
		assert.False(t, merr.IsRetryableErr(res.err))
		assert.False(t, merr.Status(res.err).GetRetriable())
		assert.False(t, merr.IsRetryableErr(merr.Error(merr.Status(res.err))))
		assert.Equal(t, 1, res.attempts)
		assert.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(util.DefaultDBName, "coll_a")}, recorder.snapshot())
		staleBAPI.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		bBAPI.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		mixCoord.AssertNotCalled(t, "ShowLoadPartitions", mock.Anything, mock.Anything)
		mu.Lock()
		assert.False(t, droppedOnB, "B.p1 must remain intact")
		mu.Unlock()
	})

	t.Run("drop_and_recreate_same_collection_name_non_retriable_preserves_new_collection_under_recall_retry", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), dropPartitionTestWaitTimeout)
		t.Cleanup(cancel)

		origWAL := streaming.WAL()
		wal := mock_streaming.NewMockWALAccesser(t)
		wal.EXPECT().ControlChannel().Return("by-dev-rootcoord-dml_0").Maybe()
		streaming.SetWALForTest(wal)
		t.Cleanup(func() { streaming.SetWALForTest(origWAL) })

		var mu sync.Mutex
		current := makeColl(util.DefaultDBName, "coll_a", collAID)
		droppedOnRecreated := false

		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetCollectionByName(mock.Anything, util.DefaultDBName, "coll_a", typeutil.MaxTimestamp).
			RunAndReturn(func(context.Context, string, string, Timestamp) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return current.ShallowClone(), nil
			})
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: util.DefaultDBName}, nil)

		staleBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
		staleBAPI.EXPECT().Close().Return().Once()

		recreatedBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
		recreatedBAPI.EXPECT().Close().Return().Maybe()
		recreatedBAPI.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
			func(context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
				mu.Lock()
				droppedOnRecreated = true
				mu.Unlock()
				return &types.BroadcastAppendResult{}, nil
			},
		).Maybe()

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
				if lockCalls.Add(1) == 1 {
					close(barrierEntered)
					select {
					case <-barrierRelease:
					case <-callCtx.Done():
						return nil, callCtx.Err()
					}
					return staleBAPI, nil
				}
				return recreatedBAPI, nil
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		mixCoord := mocks.NewMixCoord(t)
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.Anything).Return(&querypb.ShowPartitionsResponse{
			Status: merr.Status(merr.WrapErrPartitionNotLoaded(p1ID)),
		}, nil).Maybe()

		core := &Core{meta: metaMock, mixCoord: mixCoord}

		type retryResult struct {
			attempts int
			err      error
		}
		resCh := make(chan retryResult, 1)
		go func() {
			attempts, err := runWithGrpcReCallRetry(t, 3, func() error {
				return core.broadcastDropPartition(ctx, &milvuspb.DropPartitionRequest{
					DbName:         util.DefaultDBName,
					CollectionName: "coll_a",
					PartitionName:  "p1",
				})
			})
			resCh <- retryResult{attempts: attempts, err: err}
		}()

		waitForSignal(t, barrierEntered, "recreate barrierEntered")
		// Simulate DropCollection(coll_a, ID=100) + CreateCollection(coll_a, ID=200)
		// with unloaded p1 while DropPartition is waiting on default:coll_a.
		mu.Lock()
		current = makeColl(util.DefaultDBName, "coll_a", collBID)
		mu.Unlock()
		releaseBarrier()

		var res retryResult
		select {
		case res = <-resCh:
		case <-time.After(dropPartitionTestWaitTimeout):
			require.FailNow(t, "timed out waiting for drop+recreate retry result")
		}

		require.ErrorIs(t, res.err, merr.ErrCollectionDDLConflict)
		assert.Equal(t, int32(113), merr.Code(res.err))
		assert.False(t, errors.Is(res.err, merr.ErrServiceInternal))
		assert.False(t, errors.Is(res.err, merr.ErrParameterInvalid))
		assert.Equal(t, merr.SystemError, merr.GetErrorType(res.err))
		assert.False(t, merr.IsRetryableErr(res.err))
		assert.False(t, merr.Status(res.err).GetRetriable())
		assert.False(t, merr.IsRetryableErr(merr.Error(merr.Status(res.err))))
		assert.Equal(t, 1, res.attempts)
		assert.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(util.DefaultDBName, "coll_a")}, recorder.snapshot())
		staleBAPI.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		recreatedBAPI.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		mixCoord.AssertNotCalled(t, "ShowLoadPartitions", mock.Anything, mock.Anything)
		mu.Lock()
		assert.False(t, droppedOnRecreated, "recreated coll_a.p1 must remain intact")
		mu.Unlock()
	})

	t.Run("rename_collection_via_alias_releases_stale_lock_and_relocks_new_name", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), dropPartitionTestWaitTimeout)
		t.Cleanup(cancel)

		origWAL := streaming.WAL()
		wal := mock_streaming.NewMockWALAccesser(t)
		wal.EXPECT().ControlChannel().Return("by-dev-rootcoord-dml_0").Maybe()
		streaming.SetWALForTest(wal)
		t.Cleanup(func() { streaming.SetWALForTest(origWAL) })

		var mu sync.Mutex
		current := makeColl(util.DefaultDBName, "coll_a", collAID)

		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetCollectionByName(mock.Anything, "", aliasName, typeutil.MaxTimestamp).
			RunAndReturn(func(context.Context, string, string, Timestamp) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return current.ShallowClone(), nil
			}).Times(4)
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: util.DefaultDBName}, nil).Times(4)

		staleBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
		staleBAPI.EXPECT().Close().Return().Once()

		freshBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
		freshBAPI.EXPECT().Close().Return().Once()
		var broadcastedDBName, broadcastedCollName string
		freshBAPI.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
				dropMsg := message.MustAsBroadcastDropPartitionMessageV1(msg)
				body := dropMsg.MustBody()
				broadcastedDBName = body.GetDbName()
				broadcastedCollName = body.GetCollectionName()
				return &types.BroadcastAppendResult{}, nil
			},
		).Once()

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

		mixCoord := mocks.NewMixCoord(t)
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
			return req.GetCollectionID() == collAID && len(req.GetPartitionIDs()) == 1 && req.GetPartitionIDs()[0] == p1ID
		})).Return(&querypb.ShowPartitionsResponse{
			Status: merr.Status(merr.WrapErrPartitionNotLoaded(p1ID)),
		}, nil).Once()

		core := &Core{meta: metaMock, mixCoord: mixCoord}

		errCh := make(chan error, 1)
		go func() {
			errCh <- core.broadcastDropPartition(ctx, &milvuspb.DropPartitionRequest{
				DbName:         "",
				CollectionName: aliasName,
				PartitionName:  "p1",
			})
		}()

		waitForSignal(t, barrierEntered, "rename barrierEntered")
		// Simulate RenameCollection coll_a -> coll_c (same CollectionID=100) while waiting on lock.
		mu.Lock()
		current = makeColl(util.DefaultDBName, "coll_c", collAID)
		mu.Unlock()
		releaseBarrier()

		require.NoError(t, waitForError(t, errCh, "rename dropPartition result"))
		require.Equal(t, int32(2), lockCalls.Load())
		require.Equal(t, [][]message.ResourceKey{
			expectedCollectionResourceKeys(util.DefaultDBName, "coll_a"),
			expectedCollectionResourceKeys(util.DefaultDBName, "coll_c"),
		}, recorder.snapshot())
		staleBAPI.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		freshBAPI.AssertNumberOfCalls(t, "Broadcast", 1)
		assert.Equal(t, util.DefaultDBName, broadcastedDBName)
		assert.Equal(t, "coll_c", broadcastedCollName)
	})

	t.Run("rename_collection_retry_exhaustion_is_non_retriable_under_recall_retry", func(t *testing.T) {
		var mu sync.Mutex
		version := 0

		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetCollectionByName(mock.Anything, util.DefaultDBName, aliasName, typeutil.MaxTimestamp).
			RunAndReturn(func(context.Context, string, string, Timestamp) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return makeColl(util.DefaultDBName, fmt.Sprintf("coll_v%d", version), collAID), nil
			}).Times(maxBroadcastLockRetries * 2)
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: util.DefaultDBName}, nil).Times(maxBroadcastLockRetries * 2)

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

		mixCoord := mocks.NewMixCoord(t)
		core := &Core{meta: metaMock, mixCoord: mixCoord}

		attempts, err := runWithGrpcReCallRetry(t, 3, func() error {
			return core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
				DbName:         util.DefaultDBName,
				CollectionName: aliasName,
				PartitionName:  "p1",
			})
		})
		require.ErrorIs(t, err, merr.ErrCollectionDDLConflict)
		assert.Equal(t, int32(113), merr.Code(err))
		assert.False(t, errors.Is(err, merr.ErrServiceInternal))
		assert.False(t, errors.Is(err, merr.ErrParameterInvalid))
		assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
		assert.False(t, merr.IsRetryableErr(err))
		assert.False(t, merr.Status(err).GetRetriable())
		assert.False(t, merr.IsRetryableErr(merr.Error(merr.Status(err))))
		assert.Equal(t, 1, attempts)

		expectedKeys := make([][]message.ResourceKey, 0, maxBroadcastLockRetries)
		for i := 0; i < maxBroadcastLockRetries; i++ {
			expectedKeys = append(expectedKeys, expectedCollectionResourceKeys(util.DefaultDBName, fmt.Sprintf("coll_v%d", i)))
		}
		require.Equal(t, expectedKeys, recorder.snapshot())
		require.Len(t, staleAPIs, maxBroadcastLockRetries)
		for _, bapi := range staleAPIs {
			bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		}
		mixCoord.AssertNotCalled(t, "ShowLoadPartitions", mock.Anything, mock.Anything)
	})

	t.Run("show_load_partitions_retryable_error_does_not_recall_onto_retargeted_alias_B", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), dropPartitionTestWaitTimeout)
		t.Cleanup(cancel)

		origWAL := streaming.WAL()
		wal := mock_streaming.NewMockWALAccesser(t)
		wal.EXPECT().ControlChannel().Return("by-dev-rootcoord-dml_0").Maybe()
		streaming.SetWALForTest(wal)
		t.Cleanup(func() { streaming.SetWALForTest(origWAL) })

		var mu sync.Mutex
		current := makeColl(util.DefaultDBName, "coll_a", collAID)
		droppedOnB := false

		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetCollectionByName(mock.Anything, util.DefaultDBName, aliasName, typeutil.MaxTimestamp).
			RunAndReturn(func(context.Context, string, string, Timestamp) (*model.Collection, error) {
				mu.Lock()
				defer mu.Unlock()
				return current.ShallowClone(), nil
			})
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: util.DefaultDBName}, nil)

		aBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
		aBAPI.EXPECT().Close().Run(func() {
			// Immediately after lock release on A, AlterAlias retargets alias_target -> coll_b.
			mu.Lock()
			current = makeColl(util.DefaultDBName, "coll_b", collBID)
			mu.Unlock()
		}).Return().Once()

		bBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
		bBAPI.EXPECT().Close().Return().Maybe()
		bBAPI.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
			func(context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
				mu.Lock()
				droppedOnB = true
				mu.Unlock()
				return &types.BroadcastAppendResult{}, nil
			},
		).Maybe()

		recorder := &resourceKeyRecorder{}
		var lockCalls atomic.Int32
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				recorder.record(rks)
				if lockCalls.Add(1) == 1 {
					return aBAPI, nil
				}
				return bBAPI, nil
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		mixCoord := mocks.NewMixCoord(t)
		// First call (collection A) returns retryable ErrServiceNotReady.
		// Second call (if ReCall erroneously retried onto B) would see B.p1 unloaded and drop it!
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
			return req.GetCollectionID() == collAID
		})).Return(&querypb.ShowPartitionsResponse{
			Status: merr.Status(merr.WrapErrServiceNotReadyMsg("querycoord restarting")),
		}, nil).Once()
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.ShowPartitionsRequest) bool {
			return req.GetCollectionID() == collBID
		})).Return(&querypb.ShowPartitionsResponse{
			Status: merr.Status(merr.WrapErrPartitionNotLoaded(p1ID)),
		}, nil).Maybe()

		core := &Core{meta: metaMock, mixCoord: mixCoord}

		attempts, err := runWithGrpcReCallRetry(t, 3, func() error {
			return core.broadcastDropPartition(ctx, &milvuspb.DropPartitionRequest{
				DbName:         util.DefaultDBName,
				CollectionName: aliasName,
				PartitionName:  "p1",
			})
		})
		require.ErrorIs(t, err, merr.ErrCollectionDDLConflict)
		assert.Equal(t, int32(113), merr.Code(err))
		assert.False(t, errors.Is(err, merr.ErrServiceNotReady))
		assert.False(t, errors.Is(err, merr.ErrServiceInternal))
		assert.False(t, errors.Is(err, merr.ErrParameterInvalid))
		assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
		assert.ErrorContains(t, err, "querycoord restarting")
		assert.False(t, merr.IsRetryableErr(err))
		assert.False(t, merr.Status(err).GetRetriable())
		assert.False(t, merr.IsRetryableErr(merr.Error(merr.Status(err))))
		assert.Equal(t, 1, attempts)
		assert.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(util.DefaultDBName, "coll_a")}, recorder.snapshot())
		aBAPI.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		bBAPI.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		mu.Lock()
		assert.False(t, droppedOnB, "B.p1 must remain intact when ShowLoadPartitions returns retryable error on A")
		mu.Unlock()
	})

	t.Run("authoritative_db_name_overrides_stale_coll_dbname_for_lock_and_broadcast", func(t *testing.T) {
		origWAL := streaming.WAL()
		wal := mock_streaming.NewMockWALAccesser(t)
		wal.EXPECT().ControlChannel().Return("by-dev-rootcoord-dml_0").Maybe()
		streaming.SetWALForTest(wal)
		t.Cleanup(func() { streaming.SetWALForTest(origWAL) })

		const (
			customDBID = int64(42)
			actualDB   = "actual_db"
			staleDB    = "stale_db"
		)
		staleColl := makeColl(staleDB, "coll_a", collAID)
		staleColl.DBID = customDBID

		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetCollectionByName(mock.Anything, actualDB, aliasName, typeutil.MaxTimestamp).
			Return(staleColl.ShallowClone(), nil).Times(2)
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, customDBID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: customDBID, Name: actualDB}, nil).Times(2)

		var broadcastedDBName string
		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Once()
		bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
				dropMsg := message.MustAsBroadcastDropPartitionMessageV1(msg)
				broadcastedDBName = dropMsg.MustBody().GetDbName()
				return &types.BroadcastAppendResult{}, nil
			},
		).Once()

		recorder := &resourceKeyRecorder{}
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				recorder.record(rks)
				return bapi, nil
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		mixCoord := mocks.NewMixCoord(t)
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.Anything).Return(&querypb.ShowPartitionsResponse{
			Status: merr.Status(merr.WrapErrPartitionNotLoaded(p1ID)),
		}, nil).Once()

		core := &Core{meta: metaMock, mixCoord: mixCoord}
		err := core.broadcastDropPartition(context.Background(), &milvuspb.DropPartitionRequest{
			DbName:         actualDB,
			CollectionName: aliasName,
			PartitionName:  "p1",
		})
		require.NoError(t, err)
		require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(actualDB, "coll_a")}, recorder.snapshot())
		assert.Equal(t, actualDB, broadcastedDBName)
	})
}

func TestStartBroadcastWithAliasOrCollectionLockEdgeCases(t *testing.T) {
	paramtable.Init()

	const (
		dbID    = int64(1)
		collAID = int64(100)
		collBID = int64(200)
	)

	makeColl := func(dbID int64, dbName, collName string, collID int64) *model.Collection {
		return &model.Collection{
			DBID:         dbID,
			DBName:       dbName,
			CollectionID: collID,
			Name:         collName,
		}
	}

	t.Run("canceled_context_returns_immediately", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		core := &Core{meta: rootcoordmocks.NewIMetaTable(t)}
		bapi, coll, dbName, err := core.startBroadcastWithAliasOrCollectionLock(ctx, util.DefaultDBName, "coll_a")
		require.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, bapi)
		assert.Nil(t, coll)
		assert.Empty(t, dbName)
	})

	t.Run("get_collection_error_before_lock", func(t *testing.T) {
		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetCollectionByName(mock.Anything, util.DefaultDBName, "missing", typeutil.MaxTimestamp).
			Return(nil, merr.WrapErrCollectionNotFound("missing")).Once()
		core := &Core{meta: metaMock}
		_, _, _, err := core.startBroadcastWithAliasOrCollectionLock(context.Background(), util.DefaultDBName, "missing")
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	})

	t.Run("get_database_by_id_error_before_lock", func(t *testing.T) {
		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetCollectionByName(mock.Anything, util.DefaultDBName, "coll_a", typeutil.MaxTimestamp).
			Return(makeColl(dbID, util.DefaultDBName, "coll_a", collAID), nil).Once()
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(nil, merr.WrapErrDatabaseNotFound(dbID)).Once()
		core := &Core{meta: metaMock}
		_, _, _, err := core.startBroadcastWithAliasOrCollectionLock(context.Background(), util.DefaultDBName, "coll_a")
		require.ErrorIs(t, err, merr.ErrDatabaseNotFound)
	})

	t.Run("start_broadcast_lock_error", func(t *testing.T) {
		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetCollectionByName(mock.Anything, util.DefaultDBName, "coll_a", typeutil.MaxTimestamp).
			Return(makeColl(dbID, util.DefaultDBName, "coll_a", collAID), nil).Once()
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: util.DefaultDBName}, nil).Once()

		lockErr := errors.New("broadcaster unavailable")
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return nil, lockErr
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		core := &Core{meta: metaMock}
		_, _, _, err := core.startBroadcastWithAliasOrCollectionLock(context.Background(), util.DefaultDBName, "coll_a")
		require.ErrorIs(t, err, lockErr)
	})

	t.Run("get_collection_error_after_lock_closes_bapi", func(t *testing.T) {
		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetCollectionByName(mock.Anything, util.DefaultDBName, "coll_a", typeutil.MaxTimestamp).
			Return(makeColl(dbID, util.DefaultDBName, "coll_a", collAID), nil).Once()
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: util.DefaultDBName}, nil).Once()
		metaMock.EXPECT().GetCollectionByName(mock.Anything, util.DefaultDBName, "coll_a", typeutil.MaxTimestamp).
			Return(nil, merr.WrapErrCollectionNotFound("coll_a")).Once()

		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Once()
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return bapi, nil
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		core := &Core{meta: metaMock}
		_, _, _, err := core.startBroadcastWithAliasOrCollectionLock(context.Background(), util.DefaultDBName, "coll_a")
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	})

	t.Run("get_database_by_id_error_after_lock_closes_bapi", func(t *testing.T) {
		metaMock := rootcoordmocks.NewIMetaTable(t)
		metaMock.EXPECT().GetCollectionByName(mock.Anything, util.DefaultDBName, "coll_a", typeutil.MaxTimestamp).
			Return(makeColl(dbID, util.DefaultDBName, "coll_a", collAID), nil).Times(2)
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: util.DefaultDBName}, nil).Once()
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(nil, merr.WrapErrDatabaseNotFound(dbID)).Once()

		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Once()
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return bapi, nil
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		core := &Core{meta: metaMock}
		_, _, _, err := core.startBroadcastWithAliasOrCollectionLock(context.Background(), util.DefaultDBName, "coll_a")
		require.ErrorIs(t, err, merr.ErrDatabaseNotFound)
	})

	t.Run("collection_id_changed_between_rename_retry_attempts", func(t *testing.T) {
		metaMock := rootcoordmocks.NewIMetaTable(t)
		// Attempt 0: before lock -> coll_a (100), after lock -> renamed coll_c (100) so retry.
		metaMock.EXPECT().GetCollectionByName(mock.Anything, util.DefaultDBName, "alias_x", typeutil.MaxTimestamp).
			Return(makeColl(dbID, util.DefaultDBName, "coll_a", collAID), nil).Once()
		metaMock.EXPECT().GetCollectionByName(mock.Anything, util.DefaultDBName, "alias_x", typeutil.MaxTimestamp).
			Return(makeColl(dbID, util.DefaultDBName, "coll_c", collAID), nil).Once()
		// Attempt 1: before lock -> alias retargeted to coll_b (200) -> fail immediately non-retriable.
		metaMock.EXPECT().GetCollectionByName(mock.Anything, util.DefaultDBName, "alias_x", typeutil.MaxTimestamp).
			Return(makeColl(dbID, util.DefaultDBName, "coll_b", collBID), nil).Once()
		metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
			Return(&model.Database{ID: dbID, Name: util.DefaultDBName}, nil).Times(2)

		staleBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
		staleBAPI.EXPECT().Close().Return().Once()
		patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
			func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				return staleBAPI, nil
			},
		).Build()
		t.Cleanup(func() { patch.UnPatch() })

		core := &Core{meta: metaMock}
		_, _, _, err := core.startBroadcastWithAliasOrCollectionLock(context.Background(), util.DefaultDBName, "alias_x")
		require.ErrorIs(t, err, merr.ErrCollectionDDLConflict)
		assert.Equal(t, int32(113), merr.Code(err))
		assert.False(t, errors.Is(err, merr.ErrServiceInternal))
		assert.False(t, errors.Is(err, merr.ErrParameterInvalid))
		assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
		assert.False(t, merr.IsRetryableErr(err))
		assert.False(t, merr.Status(err).GetRetriable())
		assert.False(t, merr.IsRetryableErr(merr.Error(merr.Status(err))))
	})

	t.Run("legacy_non_dbid_fallbacks_to_coll_dbname_or_normalized_fallback", func(t *testing.T) {
		core := &Core{meta: rootcoordmocks.NewIMetaTable(t)}

		got, err := core.resolveBroadcastDBName(context.Background(), makeColl(util.NonDBID, "legacy_db", "coll_a", collAID), "")
		require.NoError(t, err)
		assert.Equal(t, "legacy_db", got)

		got, err = core.resolveBroadcastDBName(context.Background(), makeColl(util.NonDBID, "", "coll_a", collAID), "")
		require.NoError(t, err)
		assert.Equal(t, util.DefaultDBName, got)

		got, err = core.resolveBroadcastDBName(context.Background(), nil, "explicit_db")
		require.NoError(t, err)
		assert.Equal(t, "explicit_db", got)
	})
}

// perKeyExclusiveLocker simulates the broadcaster's per-ExclusiveCollectionName lock
// so concurrent DDLs targeting the same collection serialize across broadcast+ACK.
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

func TestSerializedDropPartitionAfterLoadConcurrencyOrderA(t *testing.T) {
	paramtable.Init()

	const (
		dbName        = util.DefaultDBName
		collName      = "coll_race_order_a"
		dbID          = int64(1)
		collID        = int64(500)
		defaultPartID = int64(510)
		p1ID          = int64(520)
		p2ID          = int64(530)
	)

	for _, tc := range []struct {
		name        string
		loadPartIDs []int64
	}{
		{name: "load_partitions_wins_lock_first", loadPartIDs: []int64{p1ID}},
		{name: "load_collection_wins_lock_first", loadPartIDs: []int64{defaultPartID, p1ID, p2ID}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), dropPartitionTestWaitTimeout)
			t.Cleanup(cancel)

			origWAL := streaming.WAL()
			wal := mock_streaming.NewMockWALAccesser(t)
			wal.EXPECT().ControlChannel().Return("by-dev-rootcoord-dml_0").Maybe()
			streaming.SetWALForTest(wal)
			t.Cleanup(func() { streaming.SetWALForTest(origWAL) })

			catalog := metastoremocks.NewQueryCoordCatalog(t)
			catalog.EXPECT().SaveCollection(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			catalog.EXPECT().SaveCollection(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			collMgr := qcmeta.NewCollectionManager(catalog)

			metaMock := rootcoordmocks.NewIMetaTable(t)
			metaMock.EXPECT().GetCollectionByName(mock.Anything, dbName, collName, typeutil.MaxTimestamp).
				Return(&model.Collection{
					DBID:                dbID,
					DBName:              dbName,
					CollectionID:        collID,
					Name:                collName,
					ShardsNum:           1,
					VirtualChannelNames: []string{"by-dev-rootcoord-dml_0_500v0"},
					Partitions: []*model.Partition{
						{PartitionID: defaultPartID, PartitionName: "_default", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
						{PartitionID: p1ID, PartitionName: "p1", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
						{PartitionID: p2ID, PartitionName: "p2", CollectionID: collID, State: pb.PartitionState_PartitionCreated},
					},
				}, nil)
			metaMock.EXPECT().GetDatabaseByID(mock.Anything, dbID, typeutil.MaxTimestamp).
				Return(&model.Database{ID: dbID, Name: dbName}, nil)

			// Back mixCoord.ShowLoadPartitions with real CollectionManager.GetPartitionLoadPercentage.
			mixCoord := mocks.NewMixCoord(t)
			mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.Anything).RunAndReturn(
				func(callCtx context.Context, req *querypb.ShowPartitionsRequest) (*querypb.ShowPartitionsResponse, error) {
					var percentages []int64
					for _, pid := range req.GetPartitionIDs() {
						pct := collMgr.GetPartitionLoadPercentage(callCtx, pid)
						if pct < 0 {
							return &querypb.ShowPartitionsResponse{
								Status: merr.Status(merr.WrapErrPartitionNotLoaded(pid)),
							}, nil
						}
						percentages = append(percentages, int64(pct))
					}
					return &querypb.ShowPartitionsResponse{
						Status:              merr.Success(),
						PartitionIDs:        req.GetPartitionIDs(),
						InMemoryPercentages: percentages,
					}, nil
				},
			).Once()

			locker := newPerKeyExclusiveLocker()
			expectedLockKey := message.NewExclusiveCollectionNameResourceKey(dbName, collName).Key

			recorder := &resourceKeyRecorder{}
			dropBAPI := mock_broadcaster.NewMockBroadcastAPI(t)
			dropWaitingForLock := make(chan struct{})
			var waitOnce sync.Once

			patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
				func(callCtx context.Context, rks ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
					recorder.record(rks)
					if len(rks) < 2 {
						return nil, errors.New("expected 2 resource keys")
					}
					waitOnce.Do(func() { close(dropWaitingForLock) })
					unlock, err := locker.lock(callCtx, rks[1].Key)
					if err != nil {
						return nil, err
					}
					dropBAPI.EXPECT().Close().Run(unlock).Return().Once()
					return dropBAPI, nil
				},
			).Build()
			t.Cleanup(func() { patch.UnPatch() })

			core := &Core{meta: metaMock, mixCoord: mixCoord}

			// Step 1: Load operation acquires ExclusiveCollectionName and pauses inside ACK.
			ackEntered := make(chan struct{})
			ackRelease := make(chan struct{})
			var releaseAckOnce sync.Once
			releaseAck := func() { releaseAckOnce.Do(func() { close(ackRelease) }) }
			t.Cleanup(releaseAck)

			loadDone := make(chan error, 1)
			go func() {
				unlock, err := locker.lock(ctx, expectedLockKey)
				if err != nil {
					loadDone <- err
					return
				}
				defer unlock()

				// Broadcast finished, now paused inside alterLoadConfigV2AckCallback.
				close(ackEntered)
				select {
				case <-ackRelease:
				case <-ctx.Done():
					loadDone <- ctx.Err()
					return
				}

				// LoadCollectionJob.Execute -> PutCollection at 0% load progress before unlock.
				parts := make([]*qcmeta.Partition, 0, len(tc.loadPartIDs))
				for _, pid := range tc.loadPartIDs {
					parts = append(parts, &qcmeta.Partition{
						PartitionLoadInfo: &querypb.PartitionLoadInfo{
							CollectionID:  collID,
							PartitionID:   pid,
							ReplicaNumber: 1,
							Status:        querypb.LoadStatus_Loading,
						},
					})
				}
				loadDone <- collMgr.PutCollection(ctx, &qcmeta.Collection{
					CollectionLoadInfo: &querypb.CollectionLoadInfo{
						CollectionID:  collID,
						ReplicaNumber: 1,
						Status:        querypb.LoadStatus_Loading,
						LoadType:      querypb.LoadType_LoadCollection,
					},
				}, parts...)
			}()

			waitForSignal(t, ackEntered, "load ackEntered")

			// Step 2: Concurrent DropPartition starts and MUST block while Load ACK is paused.
			dropDone := make(chan error, 1)
			go func() {
				dropDone <- core.broadcastDropPartition(ctx, &milvuspb.DropPartitionRequest{
					DbName:         dbName,
					CollectionName: collName,
					PartitionName:  "p1",
				})
			}()

			waitForSignal(t, dropWaitingForLock, "dropWaitingForLock")
			select {
			case err := <-dropDone:
				t.Fatalf("DropPartition finished before Load ACK released ExclusiveCollectionName lock: %v", err)
			case <-time.After(50 * time.Millisecond):
				// Confirmed blocked while Load ACK holds the lock.
			}

			// Step 3: Release Load ACK -> commits 0% load state and unlocks ExclusiveCollectionName.
			releaseAck()
			require.NoError(t, waitForError(t, loadDone, "loadDone"))

			// Step 4: DropPartition unblocks, observes 0%-loaded partition, and fails with code=1100.
			dropErr := waitForError(t, dropDone, "dropDone")
			require.ErrorIs(t, dropErr, merr.ErrParameterInvalid)
			assert.Equal(t, int32(1100), merr.Code(dropErr))
			assert.ErrorContains(t, dropErr, "partition cannot be dropped, partition is loaded, please release it first")
			require.Equal(t, [][]message.ResourceKey{expectedCollectionResourceKeys(dbName, collName)}, recorder.snapshot())
			dropBAPI.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
		})
	}
}
