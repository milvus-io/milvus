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

package delegator

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	ubatomic "go.uber.org/atomic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/cluster"
	"github.com/milvus-io/milvus/internal/querynodev2/delegator/deletebuffer"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestDistribution_MarkOfflineNode(t *testing.T) {
	qv := NewChannelQueryView(nil, map[int64]int64{1: 100, 2: 100, 3: 100}, []int64{10}, 100)
	dist := NewDistribution("ch-1", qv)
	dist.AddDistributions(
		SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1},
		SegmentEntry{SegmentID: 2, PartitionID: 10, NodeID: 84, Version: 1},
		SegmentEntry{SegmentID: 3, PartitionID: 10, NodeID: 85, Version: 1},
	)
	dist.SyncTargetVersion(&querypb.SyncAction{
		TargetVersion:         100,
		SealedInTarget:        []int64{1, 2, 3},
		SealedSegmentRowCount: map[int64]int64{1: 100, 2: 100, 3: 100},
	}, []int64{10})

	var notified atomic.Int32
	dist.leaderViewUpdatedCallback = func(string) {
		notified.Add(1)
	}
	require.True(t, dist.Serviceable())

	// Segment 2 moved to replacement node 86 before dead-worker callback runs.
	dist.AddDistributions(SegmentEntry{SegmentID: 2, PartitionID: 10, NodeID: 86, Version: 2})

	dist.MarkOfflineNode(84)

	assert.False(t, dist.Serviceable())
	assert.Equal(t, int32(1), notified.Load())
	assert.True(t, dist.sealedSegments[1].Offline)
	assert.Equal(t, int64(-1), dist.sealedSegments[1].NodeID)
	assert.Equal(t, int64(100), dist.sealedSegments[1].TargetVersion)
	// Moved segment 2 and live node 85 segment 3 stay untouched.
	assert.False(t, dist.sealedSegments[2].Offline)
	assert.Equal(t, int64(86), dist.sealedSegments[2].NodeID)
	assert.False(t, dist.sealedSegments[3].Offline)
	assert.Equal(t, int64(85), dist.sealedSegments[3].NodeID)

	// Marking a second dead worker while Serviceable is already false must still notify delta tracking.
	dist.MarkOfflineNode(85)
	assert.Equal(t, int32(2), notified.Load())
	assert.True(t, dist.sealedSegments[3].Offline)

	// Reloading segments 1 and 3 on replacement node 86 preserves TargetVersion and restores serviceability.
	dist.AddDistributions(
		SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 86, Version: 2},
		SegmentEntry{SegmentID: 3, PartitionID: 10, NodeID: 86, Version: 2},
	)
	assert.True(t, dist.Serviceable())
	assert.Equal(t, int64(100), dist.sealedSegments[1].TargetVersion)
	sealed, _, _, ver, err := dist.PinReadableSegments(1.0, 10)
	require.NoError(t, err)
	defer dist.Unpin(ver)
	var readableIDs []int64
	for _, item := range sealed {
		for _, seg := range item.Segments {
			readableIDs = append(readableIDs, seg.SegmentID)
		}
	}
	assert.ElementsMatch(t, []int64{1, 2, 3}, readableIDs)

	// MarkOfflineNode is a no-op after Close.
	dist.Close()
	dist.MarkOfflineNode(86)
	assert.False(t, dist.sealedSegments[2].Offline)
}

func TestHandleWorkerReadError_AsyncProbeEvictsDeadWorker(t *testing.T) {
	paramtable.Init()
	paramtable.SetNodeID(75)

	qv := NewChannelQueryView(nil, map[int64]int64{1: 100, 2: 100}, []int64{10}, 100)
	dist := NewDistribution("ch-dead-worker", qv)
	dist.AddDistributions(
		SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1},
		SegmentEntry{SegmentID: 2, PartitionID: 10, NodeID: 85, Version: 1},
	)
	dist.SyncTargetVersion(&querypb.SyncAction{
		TargetVersion:         100,
		SealedInTarget:        []int64{1, 2},
		SealedSegmentRowCount: map[int64]int64{1: 100, 2: 100},
	}, []int64{10})

	deadW := cluster.NewMockWorker(t)
	deadW.EXPECT().IsHealthy().Return(true)
	var deadStopped atomic.Bool
	deadW.EXPECT().Stop().Run(func() { deadStopped.Store(true) }).Once()
	deadW.EXPECT().SearchSegments(mock.Anything, mock.Anything).Return(
		nil,
		status.Error(codes.Unavailable, "connection reset by peer"),
	).Once()

	liveW := cluster.NewMockWorker(t)
	liveW.EXPECT().IsHealthy().Return(true)
	liveW.EXPECT().SearchSegments(mock.Anything, mock.Anything).Return(
		&internalpb.SearchResults{Status: merr.Success()},
		nil,
	).Maybe()

	probeStarted := make(chan struct{})
	releaseProbe := make(chan struct{})
	var probedNode atomic.Int64

	mgr := cluster.NewWorkerManager(
		func(_ context.Context, nodeID int64) (cluster.Worker, error) {
			if nodeID == 84 {
				return deadW, nil
			}
			return liveW, nil
		},
		cluster.WithLocalNodeID(75),
		cluster.WithSessionChecker(context.Background(), func(_ context.Context, nodeID int64) (bool, error) {
			probedNode.Store(nodeID)
			close(probeStarted)
			<-releaseProbe
			return false, nil
		}, time.Second, time.Second),
	)

	sd := &shardDelegator{
		vchannelName:  "ch-dead-worker",
		distribution:  dist,
		workerManager: mgr,
	}

	sealed, growing, sealedRowCount, ver, err := dist.PinReadableSegments(1.0, 10)
	require.NoError(t, err)
	defer dist.Unpin(ver)

	req := &querypb.SearchRequest{
		Req: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{},
		},
	}

	// Hot path must fail fast without waiting for releaseProbe.
	_, err = sd.executeSearchSubTasks(context.Background(), req, sealed, growing, sealedRowCount, 0, nil)
	require.Error(t, err)
	<-probeStarted
	assert.Equal(t, int64(84), probedNode.Load())

	close(releaseProbe)
	require.Eventually(t, func() bool {
		return deadStopped.Load() && !dist.Serviceable()
	}, 2*time.Second, 5*time.Millisecond)
	assert.True(t, dist.sealedSegments[1].Offline)
	assert.False(t, dist.sealedSegments[2].Offline)
}

func TestHandleWorkerReadError_SkipsNonTransportErrors(t *testing.T) {
	paramtable.Init()
	paramtable.SetNodeID(75)

	var probeCount atomic.Int32
	mgr := cluster.NewWorkerManager(
		func(_ context.Context, _ int64) (cluster.Worker, error) { return nil, nil },
		cluster.WithLocalNodeID(75),
		cluster.WithSessionChecker(context.Background(), func(_ context.Context, _ int64) (bool, error) {
			probeCount.Add(1)
			return false, nil
		}, time.Millisecond, time.Second),
	)
	dist := NewDistribution("ch-skip", NewChannelQueryView(nil, map[int64]int64{1: 100}, []int64{10}, 100))
	dist.AddDistributions(SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1})
	sd := &shardDelegator{
		vchannelName:  "ch-skip",
		distribution:  dist,
		workerManager: mgr,
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	sd.handleWorkerReadError(canceledCtx, querypb.DataScope_Historical, 84, context.Canceled)
	sd.handleWorkerReadError(context.Background(), querypb.DataScope_Historical, 84, merr.ErrServiceTooManyRequests)
	sd.handleWorkerReadError(context.Background(), querypb.DataScope_Historical, 84, merr.ErrParameterInvalid)
	sd.handleWorkerReadError(context.Background(), querypb.DataScope_Historical, 84, merr.ErrSegmentNotLoaded)
	sd.handleWorkerReadError(context.Background(), querypb.DataScope_Streaming, 84, status.Error(codes.Unavailable, "connection refused"))
	sd.handleWorkerReadError(context.Background(), querypb.DataScope_Historical, 75, status.Error(codes.Unavailable, "connection refused"))

	assert.Equal(t, int32(0), probeCount.Load())
	assert.False(t, dist.sealedSegments[1].Offline)
}

func TestHandleWorkerReadError_ServerIDMismatchMarksAllOwnedSegmentsOfflineAndEvictsWorker(t *testing.T) {
	paramtable.Init()
	paramtable.SetNodeID(75)

	var deadStopped atomic.Bool
	deadWorker := cluster.NewMockWorker(t)
	deadWorker.EXPECT().IsHealthy().Return(true)
	deadWorker.EXPECT().Stop().Run(func() { deadStopped.Store(true) }).Once()

	mgr := cluster.NewWorkerManager(
		func(_ context.Context, nodeID int64) (cluster.Worker, error) {
			if nodeID == 84 {
				return deadWorker, nil
			}
			return nil, merr.WrapErrNodeNotFound(nodeID)
		},
		cluster.WithLocalNodeID(75),
	)
	_, err := mgr.GetWorker(context.Background(), 84)
	require.NoError(t, err)

	qv := NewChannelQueryView(nil, map[int64]int64{1: 100, 2: 100, 3: 100}, []int64{10, 20}, 100)
	dist := NewDistribution("ch-mismatch", qv)
	dist.AddDistributions(
		SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1},
		SegmentEntry{SegmentID: 2, PartitionID: 20, NodeID: 84, Version: 1},
		SegmentEntry{SegmentID: 3, PartitionID: 10, NodeID: 86, Version: 2},
	)
	dist.SyncTargetVersion(&querypb.SyncAction{
		TargetVersion:         100,
		SealedInTarget:        []int64{1, 2, 3},
		SealedSegmentRowCount: map[int64]int64{1: 100, 2: 100, 3: 100},
	}, []int64{10, 20})
	require.True(t, dist.Serviceable())

	sd := &shardDelegator{
		vchannelName:  "ch-mismatch",
		distribution:  dist,
		workerManager: mgr,
	}

	sd.handleWorkerReadError(context.Background(), querypb.DataScope_Historical, 84, merr.WrapErrNodeNotMatch(84, 99))

	assert.Empty(t, mgr.GetAllWorkers())
	assert.False(t, dist.Serviceable())
	assert.True(t, dist.sealedSegments[1].Offline)
	assert.True(t, dist.sealedSegments[2].Offline)
	assert.False(t, dist.sealedSegments[3].Offline)
	require.Eventually(t, deadStopped.Load, time.Second, time.Millisecond)
}

func TestOrganizeSubTask_MarksNodeOfflineOnErrNodeNotFound(t *testing.T) {
	paramtable.Init()
	paramtable.SetNodeID(75)

	qv := NewChannelQueryView(nil, map[int64]int64{1: 100}, []int64{10}, 100)
	dist := NewDistribution("ch-notfound", qv)
	dist.AddDistributions(SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1})
	dist.SyncTargetVersion(&querypb.SyncAction{
		TargetVersion:         100,
		SealedInTarget:        []int64{1},
		SealedSegmentRowCount: map[int64]int64{1: 100},
	}, []int64{10})
	require.True(t, dist.Serviceable())

	mgr := cluster.NewWorkerManager(func(_ context.Context, nodeID int64) (cluster.Worker, error) {
		return nil, merr.WrapErrNodeNotFound(nodeID, "querynode session not found")
	})
	sd := &shardDelegator{
		vchannelName:  "ch-notfound",
		distribution:  dist,
		workerManager: mgr,
	}

	sealed, growing, _, ver, err := dist.PinReadableSegments(1.0, 10)
	require.NoError(t, err)
	defer dist.Unpin(ver)

	req := &querypb.SearchRequest{Req: &internalpb.SearchRequest{Base: &commonpb.MsgBase{}}}
	_, err = organizeSubTask(context.Background(), req, sealed, growing, sd, true, sd.modifySearchRequest)
	require.NoError(t, err)
	assert.False(t, dist.Serviceable())
	assert.True(t, dist.sealedSegments[1].Offline)
}

func TestSyncIndexMeta_SkipsGoneWorkerOnGetWorkerNodeNotFound(t *testing.T) {
	paramtable.Init()
	paramtable.SetNodeID(75)

	liveWorker := cluster.NewMockWorker(t)
	liveWorker.EXPECT().IsHealthy().Return(true)
	liveWorker.EXPECT().SyncIndexMeta(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *querypb.SyncIndexMetaRequest) (*commonpb.Status, error) {
		assert.Equal(t, int64(85), req.GetBase().GetTargetID())
		return merr.Success(), nil
	}).Once()

	mgr := cluster.NewWorkerManager(func(_ context.Context, nodeID int64) (cluster.Worker, error) {
		if nodeID == 85 {
			return liveWorker, nil
		}
		return nil, merr.WrapErrNodeNotFound(nodeID, "querynode session not found")
	})

	qv := NewChannelQueryView(nil, map[int64]int64{1: 100, 2: 100}, []int64{10}, 100)
	dist := NewDistribution("ch-sync-index", qv)
	dist.AddDistributions(
		SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1},
		SegmentEntry{SegmentID: 2, PartitionID: 10, NodeID: 85, Version: 1},
	)
	dist.SyncTargetVersion(&querypb.SyncAction{
		TargetVersion:         100,
		SealedInTarget:        []int64{1, 2},
		SealedSegmentRowCount: map[int64]int64{1: 100, 2: 100},
	}, []int64{10})

	sd := &shardDelegator{
		collectionID:  1000,
		vchannelName:  "ch-sync-index",
		distribution:  dist,
		workerManager: mgr,
		lifetime:      lifetime.NewLifetime(lifetime.Working),
	}

	infos := []*indexpb.IndexInfo{{CollectionID: 1000, FieldID: 101, IndexID: 1}}
	err := sd.SyncIndexMeta(context.Background(), infos, 10)
	require.NoError(t, err)
}

func TestShouldProbeWorkerOffline_WrappedSegcoreError(t *testing.T) {
	wrapped := errors.Wrapf(merr.SegcoreError(2027, "external field not loaded"), "stack trace: test")
	assert.False(t, shouldProbeWorkerOffline(context.Background(), wrapped))
}

func TestForwardStreamingDeletion_MarksOfflineAndSkipsInvalidEntries(t *testing.T) {
	paramtable.Init()
	paramtable.SetNodeID(75)

	for _, tc := range []struct {
		name    string
		forward func(sd *shardDelegator, data []*DeleteData)
	}{
		{
			name: "by_bf",
			forward: func(sd *shardDelegator, data []*DeleteData) {
				sd.forwardStreamingByBF(context.Background(), data)
			},
		},
		{
			name: "direct",
			forward: func(sd *shardDelegator, data []*DeleteData) {
				sd.forwardStreamingDirect(context.Background(), data)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qv := NewChannelQueryView(nil, map[int64]int64{1: 100}, []int64{10}, 100)
			dist := NewDistribution("ch-forward-"+tc.name, qv)
			dist.AddDistributions(SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1})
			dist.SyncTargetVersion(&querypb.SyncAction{
				TargetVersion:         100,
				SealedInTarget:        []int64{1},
				SealedSegmentRowCount: map[int64]int64{1: 100},
			}, []int64{10})
			require.True(t, dist.Serviceable())

			var calledNodes sync.Map
			var getWorkerCalls atomic.Int32
			mgr := cluster.NewWorkerManager(func(_ context.Context, nodeID int64) (cluster.Worker, error) {
				calledNodes.Store(nodeID, true)
				getWorkerCalls.Add(1)
				return nil, merr.WrapErrNodeNotFound(nodeID, "querynode session not found")
			})

			sd := &shardDelegator{
				collectionID:  1000,
				vchannelName:  "ch-forward-" + tc.name,
				distribution:  dist,
				workerManager: mgr,
			}

			delData := []*DeleteData{{
				PartitionID: 10,
				PrimaryKeys: []storage.PrimaryKey{storage.NewInt64PrimaryKey(1)},
				Timestamps:  []uint64{100},
				RowCount:    1,
			}}

			// First delete batch hits ErrNodeNotFound for dead worker 84 and marks it offline.
			tc.forward(sd, delData)
			assert.False(t, dist.Serviceable())
			assert.True(t, dist.sealedSegments[1].Offline)
			assert.Equal(t, int32(1), getWorkerCalls.Load())

			// Subsequent delete batch skips the empty NodeID=-1 offline group without calling GetWorker.
			tc.forward(sd, delData)
			assert.Equal(t, int32(1), getWorkerCalls.Load())
			_, calledInvalid := calledNodes.Load(int64(-1))
			assert.False(t, calledInvalid)
		})
	}
}

func TestUpdateSchema_SkipsGoneWorkerOnErrNodeNotFound(t *testing.T) {
	paramtable.Init()
	paramtable.SetNodeID(75)

	newTestDelegator := func(t *testing.T, mgr cluster.Manager) (*shardDelegator, *distribution, *schemapb.CollectionSchema) {
		t.Helper()
		qv := NewChannelQueryView(nil, map[int64]int64{1: 100, 2: 100}, []int64{10}, 100)
		dist := NewDistribution("ch-update-schema", qv)
		dist.AddDistributions(
			SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1},
			SegmentEntry{SegmentID: 2, PartitionID: 10, NodeID: 85, Version: 1},
		)
		dist.SyncTargetVersion(&querypb.SyncAction{
			TargetVersion:         100,
			SealedInTarget:        []int64{1, 2},
			SealedSegmentRowCount: map[int64]int64{1: 100, 2: 100},
		}, []int64{10})

		oldSchema := newFunctionRuntimeTestSchema()
		sd := &shardDelegator{
			collectionID:               1000,
			vchannelName:               "ch-update-schema",
			collection:                 segments.NewCollectionWithoutSegcoreForTest(1000, oldSchema),
			lifetime:                   lifetime.NewLifetime(lifetime.Working),
			distribution:               dist,
			workerManager:              mgr,
			deleteBuffer:               deletebuffer.NewListDeleteBuffer[*deletebuffer.Item](0, 0, []string{"75", "ch-update-schema"}),
			latestRequiredMVCCTimeTick: ubatomic.NewUint64(0),
		}
		t.Cleanup(sd.Close)
		return sd, dist, newFunctionRuntimeTestSchemaWithVersion(1)
	}

	t.Run("gone_remote_worker_is_marked_offline_and_skipped", func(t *testing.T) {
		liveWorker := cluster.NewMockWorker(t)
		liveWorker.EXPECT().IsHealthy().Return(true)
		liveWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).Return(merr.Success(), nil).Once()

		localWorker := cluster.NewMockWorker(t)
		localWorker.EXPECT().IsHealthy().Return(true)
		localWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).Return(merr.Success(), nil).Once()

		mgr := cluster.NewWorkerManager(func(_ context.Context, nodeID int64) (cluster.Worker, error) {
			switch nodeID {
			case 75:
				return localWorker, nil
			case 85:
				return liveWorker, nil
			default:
				return nil, merr.WrapErrNodeNotFound(nodeID, "querynode session not found")
			}
		})

		sd, dist, newSchema := newTestDelegator(t, mgr)
		collectionManager := segments.NewMockCollectionManager(t)
		collectionManager.EXPECT().UpdateSchema(int64(1000), newSchema, uint64(100)).Run(func(int64, *schemapb.CollectionSchema, uint64) {
			sd.collection = segments.NewCollectionWithoutSegcoreForTest(1000, newSchema)
		}).Return(nil).Once()
		sd.collectionManager = collectionManager

		err := sd.UpdateSchema(context.Background(), newSchema, 100)
		require.NoError(t, err)
		assert.False(t, dist.Serviceable())
		assert.True(t, dist.sealedSegments[1].Offline)
		assert.False(t, dist.sealedSegments[2].Offline)
	})

	t.Run("transient_get_worker_error_still_fails", func(t *testing.T) {
		mgr := cluster.NewWorkerManager(func(_ context.Context, nodeID int64) (cluster.Worker, error) {
			return nil, merr.WrapErrServiceInternal("etcd transient error")
		})

		sd, _, newSchema := newTestDelegator(t, mgr)
		err := sd.UpdateSchema(context.Background(), newSchema, 100)
		require.Error(t, err)
	})

	t.Run("evicted_during_retry_returns_closing_and_skips_gone_worker", func(t *testing.T) {
		var deadStopped atomic.Bool
		var deadRemoved atomic.Bool
		var mgr cluster.Manager

		deadWorker := cluster.NewMockWorker(t)
		deadWorker.EXPECT().IsHealthy().Return(true)
		deadWorker.EXPECT().Stop().Run(func() { deadStopped.Store(true) }).Once()
		deadWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).RunAndReturn(func(_ context.Context, _ *querypb.UpdateSchemaRequest) (*commonpb.Status, error) {
			// Simulate another shard evicting dead worker 84 while UpdateSchema holds the cached handle.
			deadRemoved.Store(true)
			mgr.(cluster.WorkerOfflineNotifier).RemoveWorker(84)
			return nil, grpc.ErrClientConnClosing
		}).Once()

		liveWorker := cluster.NewMockWorker(t)
		liveWorker.EXPECT().IsHealthy().Return(true)
		liveWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).Return(merr.Success(), nil).Once()

		localWorker := cluster.NewMockWorker(t)
		localWorker.EXPECT().IsHealthy().Return(true)
		localWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).Return(merr.Success(), nil).Once()

		mgr = cluster.NewWorkerManager(func(_ context.Context, nodeID int64) (cluster.Worker, error) {
			switch nodeID {
			case 75:
				return localWorker, nil
			case 84:
				if deadRemoved.Load() {
					return nil, merr.WrapErrNodeNotFound(nodeID, "querynode session not found")
				}
				return deadWorker, nil
			case 85:
				return liveWorker, nil
			default:
				return nil, merr.WrapErrNodeNotFound(nodeID, "querynode session not found")
			}
		})

		sd, dist, newSchema := newTestDelegator(t, mgr)
		collectionManager := segments.NewMockCollectionManager(t)
		collectionManager.EXPECT().UpdateSchema(int64(1000), newSchema, uint64(100)).Run(func(int64, *schemapb.CollectionSchema, uint64) {
			sd.collection = segments.NewCollectionWithoutSegcoreForTest(1000, newSchema)
		}).Return(nil).Once()
		sd.collectionManager = collectionManager

		err := sd.UpdateSchema(context.Background(), newSchema, 100)
		require.NoError(t, err)
		assert.False(t, dist.Serviceable())
		assert.True(t, dist.sealedSegments[1].Offline)
		assert.False(t, dist.sealedSegments[2].Offline)
		require.Eventually(t, deadStopped.Load, time.Second, time.Millisecond)
	})

	t.Run("server_id_mismatch_evicts_and_skips_worker", func(t *testing.T) {
		var deadStopped atomic.Bool

		deadWorker := cluster.NewMockWorker(t)
		deadWorker.EXPECT().IsHealthy().Return(true)
		deadWorker.EXPECT().Stop().Run(func() { deadStopped.Store(true) }).Once()
		deadWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).Return(nil, merr.WrapErrNodeNotMatch(84, 99)).Once()

		liveWorker := cluster.NewMockWorker(t)
		liveWorker.EXPECT().IsHealthy().Return(true)
		liveWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).Return(merr.Success(), nil).Once()

		localWorker := cluster.NewMockWorker(t)
		localWorker.EXPECT().IsHealthy().Return(true)
		localWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).Return(merr.Success(), nil).Once()

		mgr := cluster.NewWorkerManager(func(_ context.Context, nodeID int64) (cluster.Worker, error) {
			switch nodeID {
			case 75:
				return localWorker, nil
			case 84:
				return deadWorker, nil
			case 85:
				return liveWorker, nil
			default:
				return nil, merr.WrapErrNodeNotFound(nodeID, "querynode session not found")
			}
		})

		sd, dist, newSchema := newTestDelegator(t, mgr)
		collectionManager := segments.NewMockCollectionManager(t)
		collectionManager.EXPECT().UpdateSchema(int64(1000), newSchema, uint64(100)).Run(func(int64, *schemapb.CollectionSchema, uint64) {
			sd.collection = segments.NewCollectionWithoutSegcoreForTest(1000, newSchema)
		}).Return(nil).Once()
		sd.collectionManager = collectionManager

		err := sd.UpdateSchema(context.Background(), newSchema, 100)
		require.NoError(t, err)
		assert.False(t, dist.Serviceable())
		assert.True(t, dist.sealedSegments[1].Offline)
		assert.False(t, dist.sealedSegments[2].Offline)
		require.Eventually(t, deadStopped.Load, time.Second, time.Millisecond)
	})
}

func TestSyncIndexMeta_SkipsWorkerEvictedMidCall(t *testing.T) {
	paramtable.Init()
	paramtable.SetNodeID(75)

	var deadStopped atomic.Bool
	var deadRemoved atomic.Bool
	var mgr cluster.Manager

	deadWorker := cluster.NewMockWorker(t)
	deadWorker.EXPECT().IsHealthy().Return(true)
	deadWorker.EXPECT().Stop().Run(func() { deadStopped.Store(true) }).Once()
	deadWorker.EXPECT().SyncIndexMeta(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ *querypb.SyncIndexMetaRequest) (*commonpb.Status, error) {
		deadRemoved.Store(true)
		mgr.(cluster.WorkerOfflineNotifier).RemoveWorker(84)
		return nil, grpc.ErrClientConnClosing
	}).Once()

	liveWorker := cluster.NewMockWorker(t)
	liveWorker.EXPECT().IsHealthy().Return(true)
	liveWorker.EXPECT().SyncIndexMeta(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

	mgr = cluster.NewWorkerManager(func(_ context.Context, nodeID int64) (cluster.Worker, error) {
		switch nodeID {
		case 84:
			if deadRemoved.Load() {
				return nil, merr.WrapErrNodeNotFound(nodeID, "querynode session not found")
			}
			return deadWorker, nil
		case 85:
			return liveWorker, nil
		default:
			return nil, merr.WrapErrNodeNotFound(nodeID, "querynode session not found")
		}
	})

	qv := NewChannelQueryView(nil, map[int64]int64{1: 100, 2: 100}, []int64{10}, 100)
	dist := NewDistribution("ch-sync-index-evicted", qv)
	dist.AddDistributions(
		SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1},
		SegmentEntry{SegmentID: 2, PartitionID: 10, NodeID: 85, Version: 1},
	)
	dist.SyncTargetVersion(&querypb.SyncAction{
		TargetVersion:         100,
		SealedInTarget:        []int64{1, 2},
		SealedSegmentRowCount: map[int64]int64{1: 100, 2: 100},
	}, []int64{10})

	sd := &shardDelegator{
		collectionID:  1000,
		vchannelName:  "ch-sync-index-evicted",
		distribution:  dist,
		workerManager: mgr,
		lifetime:      lifetime.NewLifetime(lifetime.Working),
	}

	infos := []*indexpb.IndexInfo{{CollectionID: 1000, FieldID: 101, IndexID: 1}}
	err := sd.SyncIndexMeta(context.Background(), infos, 10)
	require.NoError(t, err)
	require.Eventually(t, deadStopped.Load, time.Second, time.Millisecond)
}

func TestApplyDelete_StopsRetryingOnConnectionClosing(t *testing.T) {
	paramtable.Init()
	paramtable.SetNodeID(75)

	delData := DeleteData{
		PartitionID: 10,
		PrimaryKeys: []storage.PrimaryKey{storage.NewInt64PrimaryKey(1)},
		Timestamps:  []uint64{100},
		RowCount:    1,
	}
	entries := []SegmentEntry{{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1}}

	t.Run("applyDelete", func(t *testing.T) {
		worker := cluster.NewMockWorker(t)
		worker.EXPECT().Delete(mock.Anything, mock.Anything).Return(grpc.ErrClientConnClosing).Once()

		sd := &shardDelegator{
			collectionID: 1000,
			vchannelName: "ch-delete-closing",
			lifetime:     lifetime.NewLifetime(lifetime.Working),
		}
		failed := sd.applyDelete(context.Background(), 84, worker, func(int64) (DeleteData, bool) {
			return delData, true
		}, entries, querypb.DataScope_Historical)
		assert.Equal(t, []int64{1}, failed)
	})

	t.Run("applyDeleteBatch", func(t *testing.T) {
		worker := cluster.NewMockWorker(t)
		worker.EXPECT().DeleteBatch(mock.Anything, mock.Anything).Return(nil, grpc.ErrClientConnClosing).Once()

		sd := &shardDelegator{
			collectionID: 1000,
			vchannelName: "ch-delete-batch-closing",
			lifetime:     lifetime.NewLifetime(lifetime.Working),
		}
		failed := sd.applyDeleteBatch(context.Background(), 84, worker, []*DeleteData{&delData}, entries, querypb.DataScope_Historical)
		assert.Equal(t, []int64{1}, failed)
	})

	t.Run("applyDeleteBatch_server_id_mismatch_marks_segments_offline", func(t *testing.T) {
		worker := cluster.NewMockWorker(t)
		worker.EXPECT().DeleteBatch(mock.Anything, mock.Anything).Return(nil, merr.WrapErrNodeNotMatch(84, 99)).Once()

		sd := &shardDelegator{
			collectionID: 1000,
			vchannelName: "ch-delete-batch-mismatch",
			lifetime:     lifetime.NewLifetime(lifetime.Working),
		}
		failed := sd.applyDeleteBatch(context.Background(), 84, worker, []*DeleteData{&delData}, entries, querypb.DataScope_Historical)
		assert.Equal(t, []int64{1}, failed)
	})
}

func TestHandleWorkerReadError_ProbesTransportErrorEvenWhenCtxCanceled(t *testing.T) {
	paramtable.Init()
	paramtable.SetNodeID(75)

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	// Explicit transport/dial/missing-node errors must still trigger a probe even
	// when Proxy hedging canceled ctx concurrently.
	assert.True(t, shouldProbeWorkerOffline(canceledCtx, status.Error(codes.Unavailable, "dial tcp 10.0.0.84:21123: i/o timeout")))
	assert.True(t, shouldProbeWorkerOffline(canceledCtx, grpcclient.ErrConnect))
	assert.True(t, shouldProbeWorkerOffline(canceledCtx, merr.WrapErrNodeNotFound(84)))
	assert.True(t, shouldProbeWorkerOffline(canceledCtx, grpc.ErrClientConnClosing))

	// Pure cancellations and canceled deadline errors must still not probe.
	assert.False(t, shouldProbeWorkerOffline(canceledCtx, context.Canceled))
	assert.False(t, shouldProbeWorkerOffline(canceledCtx, status.Error(codes.Canceled, "context canceled")))
	assert.False(t, shouldProbeWorkerOffline(canceledCtx, context.DeadlineExceeded))
	assert.False(t, shouldProbeWorkerOffline(canceledCtx, status.Error(codes.DeadlineExceeded, "deadline exceeded")))

	// End-to-end: hedging-canceled read with codes.Unavailable still evicts dead worker 84.
	var deadStopped atomic.Bool
	deadWorker := cluster.NewMockWorker(t)
	deadWorker.EXPECT().IsHealthy().Return(true)
	deadWorker.EXPECT().Stop().Run(func() { deadStopped.Store(true) }).Once()

	mgr := cluster.NewWorkerManager(
		func(_ context.Context, nodeID int64) (cluster.Worker, error) {
			if nodeID == 84 {
				return deadWorker, nil
			}
			return nil, merr.WrapErrNodeNotFound(nodeID)
		},
		cluster.WithLocalNodeID(75),
		cluster.WithSessionChecker(context.Background(), func(_ context.Context, nodeID int64) (bool, error) {
			return nodeID != 84, nil
		}, time.Millisecond, time.Second),
	)
	_, err := mgr.GetWorker(context.Background(), 84)
	require.NoError(t, err)

	qv := NewChannelQueryView(nil, map[int64]int64{1: 100}, []int64{10}, 100)
	dist := NewDistribution("ch-hedge-cancel", qv)
	dist.AddDistributions(SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1})
	dist.SyncTargetVersion(&querypb.SyncAction{
		TargetVersion:         100,
		SealedInTarget:        []int64{1},
		SealedSegmentRowCount: map[int64]int64{1: 100},
	}, []int64{10})
	require.True(t, dist.Serviceable())

	sd := &shardDelegator{
		vchannelName:  "ch-hedge-cancel",
		distribution:  dist,
		workerManager: mgr,
	}

	sd.handleWorkerReadError(
		canceledCtx,
		querypb.DataScope_Historical,
		84,
		status.Error(codes.Unavailable, "connection error: dial tcp 10.0.0.84:21123: i/o timeout"),
	)

	require.Eventually(t, func() bool {
		return deadStopped.Load() && !dist.Serviceable()
	}, 2*time.Second, 5*time.Millisecond)
	assert.True(t, dist.sealedSegments[1].Offline)
}

func TestUpdateSchema_HandlesErrConnectAgainstDeadAndLiveWorkers(t *testing.T) {
	paramtable.Init()
	paramtable.SetNodeID(75)

	newTestDelegator := func(t *testing.T, mgr cluster.Manager) (*shardDelegator, *distribution, *schemapb.CollectionSchema) {
		t.Helper()
		qv := NewChannelQueryView(nil, map[int64]int64{1: 100, 2: 100}, []int64{10}, 100)
		dist := NewDistribution("ch-update-schema-connect", qv)
		dist.AddDistributions(
			SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1},
			SegmentEntry{SegmentID: 2, PartitionID: 10, NodeID: 85, Version: 1},
		)
		dist.SyncTargetVersion(&querypb.SyncAction{
			TargetVersion:         100,
			SealedInTarget:        []int64{1, 2},
			SealedSegmentRowCount: map[int64]int64{1: 100, 2: 100},
		}, []int64{10})
		require.True(t, dist.Serviceable())

		oldSchema := &schemapb.CollectionSchema{
			Name:    "test_col",
			Version: 1,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		}
		newSchema := &schemapb.CollectionSchema{
			Name:    "test_col",
			Version: 2,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "extra", DataType: schemapb.DataType_Int64, Nullable: true},
			},
		}

		sd := &shardDelegator{
			collectionID:  1000,
			vchannelName:  "ch-update-schema-connect",
			collection:    segments.NewCollectionWithoutSegcoreForTest(1000, oldSchema),
			distribution:  dist,
			workerManager: mgr,
			lifetime:      lifetime.NewLifetime(lifetime.Working),
		}
		return sd, dist, newSchema
	}

	t.Run("dead_worker_err_connect_evicts_and_skips_on_retry", func(t *testing.T) {
		var deadStopped atomic.Bool
		var sessionGone atomic.Bool
		sessionGone.Store(true)

		deadWorker := cluster.NewMockWorker(t)
		deadWorker.EXPECT().IsHealthy().Return(true)
		deadWorker.EXPECT().Stop().Run(func() { deadStopped.Store(true) }).Once()
		deadWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).
			Return(nil, grpcclient.ErrConnect).Once()

		liveWorker := cluster.NewMockWorker(t)
		liveWorker.EXPECT().IsHealthy().Return(true)
		liveWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).
			Return(merr.Success(), nil).Once()

		localWorker := cluster.NewMockWorker(t)
		localWorker.EXPECT().IsHealthy().Return(true)
		localWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).
			Return(merr.Success(), nil).Once()

		var getWorker84Calls atomic.Int32
		mgr := cluster.NewWorkerManager(
			func(_ context.Context, nodeID int64) (cluster.Worker, error) {
				switch nodeID {
				case 75:
					return localWorker, nil
				case 84:
					// First lookup returns the cached dead worker (not yet evicted).
					// After ProbeWorkerOffline evicts it, the retry lookup sees session absent.
					if getWorker84Calls.Add(1) == 1 {
						return deadWorker, nil
					}
					return nil, merr.WrapErrNodeNotFound(nodeID, "querynode session not found")
				case 85:
					return liveWorker, nil
				default:
					return nil, merr.WrapErrNodeNotFound(nodeID)
				}
			},
			cluster.WithLocalNodeID(75),
			cluster.WithSessionChecker(context.Background(), func(_ context.Context, nodeID int64) (bool, error) {
				if nodeID == 84 && sessionGone.Load() {
					return false, nil
				}
				return true, nil
			}, time.Millisecond, time.Second),
		)
		// Pre-populate cache with deadWorker before UpdateSchema runs.
		_, err := mgr.GetWorker(context.Background(), 84)
		require.NoError(t, err)

		sd, dist, newSchema := newTestDelegator(t, mgr)
		collectionManager := segments.NewMockCollectionManager(t)
		collectionManager.EXPECT().UpdateSchema(int64(1000), newSchema, uint64(100)).Run(func(int64, *schemapb.CollectionSchema, uint64) {
			sd.collection = segments.NewCollectionWithoutSegcoreForTest(1000, newSchema)
		}).Return(nil).Once()
		sd.collectionManager = collectionManager

		err = sd.UpdateSchema(context.Background(), newSchema, 100)
		require.NoError(t, err)
		assert.False(t, dist.Serviceable())
		assert.True(t, dist.sealedSegments[1].Offline)
		assert.False(t, dist.sealedSegments[2].Offline)
		require.Eventually(t, deadStopped.Load, time.Second, time.Millisecond)
	})

	t.Run("live_worker_transient_err_connect_retries_without_evicting", func(t *testing.T) {
		var calls atomic.Int32
		flakyWorker := cluster.NewMockWorker(t)
		flakyWorker.EXPECT().IsHealthy().Return(true)
		flakyWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).
			RunAndReturn(func(_ context.Context, _ *querypb.UpdateSchemaRequest) (*commonpb.Status, error) {
				if calls.Add(1) == 1 {
					return nil, grpcclient.ErrConnect
				}
				return merr.Success(), nil
			}).Times(2)

		liveWorker := cluster.NewMockWorker(t)
		liveWorker.EXPECT().IsHealthy().Return(true)
		liveWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).
			Return(merr.Success(), nil).Once()

		localWorker := cluster.NewMockWorker(t)
		localWorker.EXPECT().IsHealthy().Return(true)
		localWorker.EXPECT().UpdateSchema(mock.Anything, mock.AnythingOfType("*querypb.UpdateSchemaRequest")).
			Return(merr.Success(), nil).Once()

		mgr := cluster.NewWorkerManager(
			func(_ context.Context, nodeID int64) (cluster.Worker, error) {
				switch nodeID {
				case 75:
					return localWorker, nil
				case 84:
					return flakyWorker, nil
				case 85:
					return liveWorker, nil
				default:
					return nil, merr.WrapErrNodeNotFound(nodeID)
				}
			},
			cluster.WithLocalNodeID(75),
			cluster.WithSessionChecker(context.Background(), func(_ context.Context, _ int64) (bool, error) {
				return true, nil // session is still alive
			}, time.Millisecond, time.Second),
		)

		sd, dist, newSchema := newTestDelegator(t, mgr)
		collectionManager := segments.NewMockCollectionManager(t)
		collectionManager.EXPECT().UpdateSchema(int64(1000), newSchema, uint64(100)).Run(func(int64, *schemapb.CollectionSchema, uint64) {
			sd.collection = segments.NewCollectionWithoutSegcoreForTest(1000, newSchema)
		}).Return(nil).Once()
		sd.collectionManager = collectionManager

		err := sd.UpdateSchema(context.Background(), newSchema, 100)
		require.NoError(t, err)
		assert.Equal(t, int32(2), calls.Load())
		assert.True(t, dist.Serviceable())
		assert.False(t, dist.sealedSegments[1].Offline)
	})
}
