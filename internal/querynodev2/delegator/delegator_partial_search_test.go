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
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/cluster"
	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type partialSearchCall func(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error)

func partialSearchSuccess(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error) {
	return &internalpb.SearchResults{Status: merr.Success()}, nil
}

func partialSearchBlackhole(ctx context.Context, _ *querypb.SearchRequest) (*internalpb.SearchResults, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func newPartialSearchFixture(t *testing.T, ratio string, calls ...partialSearchCall) (*shardDelegator, []SnapshotItem, map[int64]int64) {
	t.Helper()
	paramtable.Init()
	params := paramtable.Get()
	key := params.QueryNodeCfg.PartialResultRequiredDataRatio.Key
	old := params.QueryNodeCfg.PartialResultRequiredDataRatio.GetValue()
	require.NoError(t, params.Save(key, ratio))
	t.Cleanup(func() { require.NoError(t, params.Save(key, old)) })
	manager := cluster.NewMockManager(t)
	rows := make(map[int64]int64)
	sealed := make([]SnapshotItem, len(calls))
	dist := NewDistribution("partial-search-test", NewChannelQueryView(nil, rows, []int64{1, 2}, initialTargetVersion))
	t.Cleanup(dist.Close)
	for i, call := range calls {
		workerID := paramtable.GetNodeID() + int64(i) + 1
		worker := cluster.NewMockWorker(t)
		worker.EXPECT().SearchSegments(mock.Anything, mock.Anything).RunAndReturn(call).Maybe()
		manager.EXPECT().GetWorker(mock.Anything, workerID).Return(worker, nil).Maybe()
		entry := SegmentEntry{SegmentID: int64(i + 1), NodeID: workerID, PartitionID: 1, Version: 1}
		sealed[i] = SnapshotItem{NodeID: workerID, Segments: []SegmentEntry{entry}}
		rows[entry.SegmentID] = 10
		dist.AddDistributions(entry)
	}
	// The production builder has no address for the unassigned node sentinel.
	manager.EXPECT().GetWorker(mock.Anything, int64(-1)).Return(nil, merr.WrapErrParameterInvalidMsg("addr is empty")).Maybe()
	return &shardDelegator{workerManager: manager, distribution: dist}, sealed, rows
}

func partialSearchRequest() *querypb.SearchRequest {
	return &querypb.SearchRequest{Req: &internalpb.SearchRequest{Base: &commonpb.MsgBase{}}}
}

func TestPartialSearchGraceAndProbation(t *testing.T) {
	var slowCalls atomic.Int64
	sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess,
		func(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			slowCalls.Add(1)
			return partialSearchBlackhole(ctx, req)
		})
	rows[1] = 90
	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		results, err := sd.executeSearchSubTasks(ctx, partialSearchRequest(), sealed, nil, rows)
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.NoError(t, ctx.Err())
		cancel()
	}
	require.EqualValues(t, 2, slowCalls.Load(), "cooldown must skip RPC without another grace wait")
	require.False(t, sd.distribution.sealedSegments[2].Offline)
	p := sd.workerProbations[sealed[1].NodeID]
	require.Equal(t, 2, p.consecFailures)
	require.True(t, time.Now().Before(p.blockedUntil))
}

func TestPartialSearchWaitsForCoverageAndGraceCompletion(t *testing.T) {
	// Before coverage, even a task slower than the maximum grace window must
	// keep running. Once coverage arrives, a short tail should still be kept.
	sd, sealed, rows := newPartialSearchFixture(t, "0.8",
		func(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			select {
			case <-time.After(350 * time.Millisecond):
				return partialSearchSuccess(ctx, req)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}, func(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			select {
			case <-time.After(400 * time.Millisecond):
				return partialSearchSuccess(ctx, req)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
	rows[1] = 90
	results, err := sd.executeSearchSubTasks(context.Background(), partialSearchRequest(), sealed, nil, rows)
	require.NoError(t, err)
	require.Len(t, results, 2)
}

func TestPartialSearchReserveAndZeroRows(t *testing.T) {
	for _, zeroRows := range []bool{false, true} {
		t.Run(map[bool]string{false: "coverage_unreachable", true: "zero_rows"}[zeroRows], func(t *testing.T) {
			sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchBlackhole)
			if zeroRows {
				rows[1] = 0
			}
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			_, err := sd.executeSearchSubTasks(ctx, partialSearchRequest(), sealed, nil, rows)
			require.Error(t, err)
			require.NoError(t, ctx.Err(), "fanout must leave reduction/error handling budget")
		})
	}
}

func TestPartialSearchFatalErrorsAndCallerCancel(t *testing.T) {
	for _, wire := range []bool{false, true} {
		t.Run(map[bool]string{false: "rpc_error", true: "response_status"}[wire], func(t *testing.T) {
			inputErr := merr.WrapErrParameterInvalidMsg("invalid search parameter")
			sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess,
				func(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error) {
					if wire {
						return &internalpb.SearchResults{Status: merr.Status(inputErr)}, nil
					}
					return nil, inputErr
				}, partialSearchBlackhole)
			rows[1] = 980
			_, err := sd.executeSearchSubTasks(context.Background(), partialSearchRequest(), sealed, nil, rows)
			require.Equal(t, merr.InputError, merr.GetErrorType(err))
			require.Empty(t, sd.workerProbations[sealed[1].NodeID])
		})
	}
	t.Run("impossible_coverage", func(t *testing.T) {
		sd, sealed, rows := newPartialSearchFixture(t, "0.8", func(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			return nil, status.Error(codes.Unavailable, "node unavailable")
		}, partialSearchBlackhole)
		rows[1] = 90
		_, err := sd.executeSearchSubTasks(context.Background(), partialSearchRequest(), sealed, nil, rows)
		require.Error(t, err)
		require.Zero(t, sd.workerProbations[sealed[1].NodeID].consecFailures, "fatal cancellation is not worker failure")
	})
	t.Run("caller_cancel", func(t *testing.T) {
		started := make(chan struct{})
		sd, sealed, rows := newPartialSearchFixture(t, "0.8", func(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			close(started)
			return partialSearchBlackhole(ctx, req)
		})
		ctx, cancel := context.WithCancel(context.Background())
		go func() { <-started; cancel() }()
		_, err := sd.executeSearchSubTasks(ctx, partialSearchRequest(), sealed, nil, rows)
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, sd.workerProbations[sealed[0].NodeID].consecFailures)
	})
}

func TestPartialSearchLocalGrowingSurvivesGrace(t *testing.T) {
	sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess, partialSearchBlackhole)
	rows[1] = 90
	local := cluster.NewMockWorker(t)
	local.EXPECT().SearchSegments(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
		select {
		case <-time.After(450 * time.Millisecond):
			return partialSearchSuccess(ctx, req)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}).Once()
	sd.workerManager.(*cluster.MockManager).EXPECT().GetWorker(mock.Anything, paramtable.GetNodeID()).Return(local, nil).Once()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	results, err := sd.executeSearchSubTasks(ctx, partialSearchRequest(), sealed, []SegmentEntry{{SegmentID: 3}}, rows)
	require.NoError(t, err)
	require.Len(t, results, 2)
	require.NotContains(t, sd.workerProbations, paramtable.GetNodeID())
}

func TestWorkerProbationHalfOpenAndStaleCompletions(t *testing.T) {
	sd := &shardDelegator{}
	failure := status.Error(codes.Unavailable, "node unavailable")
	first, ok := sd.acquireWorkerProbe(7, time.Now())
	require.True(t, ok)
	stale, ok := sd.acquireWorkerProbe(7, time.Now())
	require.True(t, ok)
	first(failure, false)
	second, ok := sd.acquireWorkerProbe(7, time.Now())
	require.True(t, ok)
	second(failure, false)
	p := sd.workerProbations[7]
	stale(nil, false)
	require.Same(t, p, sd.workerProbations[7], "old success cannot undo a newer cooldown")
	_, ok = sd.acquireWorkerProbe(7, time.Now())
	require.False(t, ok)
	var admitted atomic.Int64
	var wg sync.WaitGroup
	var finish func(error, bool)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if f, allowed := sd.acquireWorkerProbe(7, p.blockedUntil); allowed {
				admitted.Add(1)
				finish = f
			}
		}()
	}
	wg.Wait()
	require.EqualValues(t, 1, admitted.Load())
	finish(failure, false)
	require.WithinDuration(t, time.Now().Add(10*time.Second), p.blockedUntil, time.Second)
	probe, ok := sd.acquireWorkerProbe(7, p.blockedUntil)
	require.True(t, ok)
	probe(nil, true) // canceled probe must release its slot
	probe, ok = sd.acquireWorkerProbe(7, p.blockedUntil)
	require.True(t, ok)
	probe(nil, false)
	require.NotContains(t, sd.workerProbations, int64(7))
}

func TestPartialSearchHardFailureAndFallbackSnapshot(t *testing.T) {
	var calls atomic.Int64
	sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess,
		func(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			calls.Add(1)
			return &internalpb.SearchResults{Status: merr.Status(merr.WrapErrNodeNotFound(2))}, nil
		})
	rows[1] = 90
	for i := 0; i < 2; i++ {
		results, err := sd.executeSearchSubTasks(context.Background(), partialSearchRequest(), sealed, nil, rows)
		require.NoError(t, err)
		require.Len(t, results, 1)
	}
	require.EqualValues(t, 1, calls.Load())
	require.True(t, sd.distribution.sealedSegments[2].Offline)
	require.EqualValues(t, -1, sd.distribution.sealedSegments[2].NodeID)
}

func TestPartialSearchMissingWorkerClassification(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		offline bool
	}{
		{"missing", nil, true},
		{"node_not_found", merr.WrapErrNodeNotFound(2), true},
		{"unavailable", status.Error(codes.Unavailable, "temporary failure"), false},
		{"unhealthy", merr.WrapErrNodeNotAvailable(2), false},
		{"client_configuration", merr.WrapErrParameterInvalidMsg("addr is empty"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess, partialSearchSuccess)
			rows[1] = 90
			manager := sd.workerManager.(*cluster.MockManager)
			manager.ExpectedCalls = manager.ExpectedCalls[:1]
			manager.EXPECT().GetWorker(mock.Anything, sealed[1].NodeID).Return(nil, tc.err).Once()
			_, err := sd.executeSearchSubTasks(context.Background(), partialSearchRequest(), sealed, nil, rows)
			require.NoError(t, err)
			require.Equal(t, tc.offline, sd.distribution.sealedSegments[2].Offline)
		})
	}
}

func TestPartialSearchTwoStageFailureFallback(t *testing.T) {
	for _, tc := range []struct {
		name, ratio string
		err         error
		fallback    bool
	}{
		{"system", "0.8", status.Error(codes.Unavailable, "node unavailable"), true},
		{"input", "0.8", merr.WrapErrParameterInvalidMsg("invalid search"), false},
		{"default", "1", status.Error(codes.Unavailable, "node unavailable"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sd, sealed, rows := newPartialSearchFixture(t, tc.ratio, func(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error) {
				return nil, tc.err
			})
			req := partialSearchRequest()
			_, fallback, err := sd.twoStageSearch(context.Background(), req, sealed, nil, rows)
			require.Equal(t, tc.fallback, fallback)
			if tc.fallback {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.False(t, req.FilterOnly)
			require.False(t, req.EnableExprCache)
		})
	}
}

func TestPartialSearchScopeAndDefaultPath(t *testing.T) {
	t.Run("post_pruning_rows", func(t *testing.T) {
		sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess, func(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			return nil, merr.WrapErrServiceUnavailable("temporary failure")
		})
		rows[1], rows[99] = 90, 9000
		results, err := sd.executeSearchSubTasks(context.Background(), partialSearchRequest(), sealed, nil, rows)
		require.NoError(t, err)
		require.Len(t, results, 1)
	})
	t.Run("default_waits_for_deadline", func(t *testing.T) {
		sd, sealed, rows := newPartialSearchFixture(t, "1", partialSearchSuccess, partialSearchBlackhole)
		rows[1] = 90
		ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
		defer cancel()
		_, err := sd.executeSearchSubTasks(ctx, partialSearchRequest(), sealed, nil, rows)
		require.Error(t, err)
		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
		require.Empty(t, sd.workerProbations)
	})
	t.Run("query_never_uses_partial", func(t *testing.T) {
		_, sealed, _ := newPartialSearchFixture(t, "0.8", partialSearchSuccess)
		tasks := []subTask[*querypb.SearchRequest]{{req: partialSearchRequest(), targetID: sealed[0].NodeID}}
		_, err := executeSubTasks(context.Background(), tasks, nil,
			func(context.Context, *querypb.SearchRequest, cluster.Worker) (*internalpb.SearchResults, error) {
				t.Fatal("missing worker must not be called")
				return nil, nil
			}, "Query", mlog.With())
		require.Error(t, err)
	})
}

func TestPartialSearchTwoStageBudgetAndRecovery(t *testing.T) {
	var slowCalls atomic.Int64
	sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess,
		func(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			slowCalls.Add(1)
			return partialSearchBlackhole(ctx, req)
		})
	rows[1] = 90
	// One previous timeout means the Stage 1 timeout will open probation.
	finish, ok := sd.acquireWorkerProbe(sealed[1].NodeID, time.Now())
	require.True(t, ok)
	finish(context.DeadlineExceeded, false)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req := partialSearchRequest()
	_, fallback, err := sd.twoStageSearch(ctx, req, sealed, nil, rows)
	require.NoError(t, err)
	require.True(t, fallback)
	results, err := sd.executeSearchSubTasks(ctx, req, sealed, nil, rows)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.NoError(t, ctx.Err())
	require.EqualValues(t, 1, slowCalls.Load(), "fallback must inherit probation")

	// Recovery on the same pinned worker after cooldown requires no QC update.
	worker := cluster.NewMockWorker(t)
	worker.EXPECT().SearchSegments(mock.Anything, mock.Anything).RunAndReturn(partialSearchSuccess).Once()
	manager := sd.workerManager.(*cluster.MockManager)
	manager.ExpectedCalls = manager.ExpectedCalls[:1]
	manager.EXPECT().GetWorker(mock.Anything, sealed[1].NodeID).Return(worker, nil).Once()
	sd.workerProbations[sealed[1].NodeID].blockedUntil = time.Now().Add(-time.Second)
	results, err = sd.executeSearchSubTasks(ctx, req, sealed, nil, rows)
	require.NoError(t, err)
	require.Len(t, results, 2)
	require.NotContains(t, sd.workerProbations, sealed[1].NodeID)
}

func TestPartialSearchFilterBlackholeLeavesFallbackBudget(t *testing.T) {
	sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchBlackhole)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, fallback, err := sd.twoStageSearch(ctx, partialSearchRequest(), sealed, nil, rows)
	require.NoError(t, err)
	require.True(t, fallback)
	deadline, _ := ctx.Deadline()
	require.Greater(t, time.Until(deadline), 300*time.Millisecond)
}

func TestPartialSearchLocalGrowingFailureIsFatal(t *testing.T) {
	sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess)
	local := cluster.NewMockWorker(t)
	local.EXPECT().SearchSegments(mock.Anything, mock.Anything).Return(nil, context.DeadlineExceeded).Once()
	sd.workerManager.(*cluster.MockManager).EXPECT().GetWorker(mock.Anything, paramtable.GetNodeID()).Return(local, nil).Once()
	_, err := sd.executeSearchSubTasks(context.Background(), partialSearchRequest(), sealed, []SegmentEntry{{SegmentID: 3}}, rows)
	require.Error(t, err)
	require.NotContains(t, sd.workerProbations, paramtable.GetNodeID())
}

func TestPartialSearchDrainPreservesInputError(t *testing.T) {
	// A worker may finish with a real input error while its RPC is being
	// canceled. Draining after cancellation must not hide that error.
	sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess,
		func(ctx context.Context, _ *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			<-ctx.Done()
			return &internalpb.SearchResults{Status: merr.Status(merr.WrapErrParameterInvalidMsg("late input error"))}, nil
		})
	rows[1] = 90
	_, err := sd.executeSearchSubTasks(context.Background(), partialSearchRequest(), sealed, nil, rows)
	require.Equal(t, merr.InputError, merr.GetErrorType(err))
	require.NotContains(t, sd.workerProbations, sealed[1].NodeID)
}

func TestPartialSearchPartitionCoverage(t *testing.T) {
	sd, _, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess, partialSearchSuccess)
	// A known offline segment in another partition must not count against
	// this search. An unknown unloaded segment must still count.
	entry := sd.distribution.sealedSegments[2]
	entry.PartitionID, entry.Version = 2, 2
	sd.distribution.AddDistributions(entry)
	rows[1] = 90
	sd.distribution.MarkOfflineSegments(paramtable.GetNodeID()+2, []int64{2})
	sealed, _, _, version, err := sd.distribution.PinReadableSegments(0.8, 1)
	require.NoError(t, err)
	defer sd.distribution.Unpin(version)
	for _, item := range sealed {
		for _, segment := range item.Segments {
			require.NotEqualValues(t, 2, segment.SegmentID)
		}
	}
	rows[3] = 1
	sd.distribution.updateServiceable("test unknown unloaded segment")
	sealed, _, _, version2, err := sd.distribution.PinReadableSegments(0.8, 1)
	require.NoError(t, err)
	defer sd.distribution.Unpin(version2)
	var missing []int64
	for _, item := range sealed {
		if item.NodeID == -1 {
			for _, segment := range item.Segments {
				missing = append(missing, segment.SegmentID)
			}
		}
	}
	require.Equal(t, []int64{3}, missing)
}

func TestPartialSearchTransientClassification(t *testing.T) {
	for _, err := range []error{
		context.DeadlineExceeded,
		merr.Error(merr.Status(context.DeadlineExceeded)),
		status.Error(codes.DeadlineExceeded, "timeout"),
		status.Error(codes.Unavailable, "connection lost"),
	} {
		require.True(t, transientSearchFailure(merr.Wrap(err, "worker search failed")))
	}
	for _, err := range []error{
		context.Canceled,
		merr.WrapErrParameterInvalidMsg("invalid parameter"),
		merr.ErrServiceTooManyRequests,
		merr.WrapErrNodeNotFound(1),
	} {
		require.False(t, transientSearchFailure(err))
	}
}

func TestPartialSearchRatioRefreshDuringFanout(t *testing.T) {
	sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess,
		func(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			paramtable.Get().Save(paramtable.Get().QueryNodeCfg.PartialResultRequiredDataRatio.Key, "1")
			return nil, merr.WrapErrServiceUnavailable("worker failed")
		})
	rows[1] = 90
	results, err := sd.executeSearchSubTasks(context.Background(), partialSearchRequest(), sealed, nil, rows)
	require.NoError(t, err, "one fanout must use one coverage policy")
	require.Len(t, results, 1)
}

type partialSearchRPCServer struct {
	querypb.UnimplementedQueryNodeServer
	search partialSearchCall
}

func TestPartialSearchOfflineCoverageCountedOnce(t *testing.T) {
	sd, _, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess, partialSearchSuccess)
	rows[1], rows[2] = 80, 20
	sd.distribution.MarkOfflineSegments(paramtable.GetNodeID()+2, []int64{2})
	sealed, growing, counts, version, err := sd.distribution.PinReadableSegments(0.8)
	require.NoError(t, err)
	defer sd.distribution.Unpin(version)
	results, err := sd.executeSearchSubTasks(context.Background(), partialSearchRequest(), sealed, growing, counts)
	require.NoError(t, err, "80 healthy / 100 required rows must pass exactly at the threshold")
	require.Len(t, results, 1)
	occurrences := 0
	for _, item := range sealed {
		for _, segment := range item.Segments {
			if segment.SegmentID == 2 {
				occurrences++
			}
		}
	}
	require.Equal(t, 1, occurrences)
}

func TestPartialSearchPinnedWorkerLosesOneSegment(t *testing.T) {
	for _, ratio := range []string{"0.8", "0.95"} {
		t.Run(ratio, func(t *testing.T) {
			var calls atomic.Int64
			sd, sealed, rows := newPartialSearchFixture(t, ratio, func(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
				calls.Add(1)
				if len(req.GetSegmentIDs()) != 1 || req.GetSegmentIDs()[0] != 1 {
					return nil, merr.WrapErrServiceInternalMsg("offline segment reached worker: %v", req.GetSegmentIDs())
				}
				return partialSearchSuccess(ctx, req)
			})
			entry := SegmentEntry{SegmentID: 2, NodeID: sealed[0].NodeID, PartitionID: 1, Version: 1}
			sd.distribution.AddDistributions(entry)
			sealed[0].Segments = append(sealed[0].Segments, entry)
			rows[1], rows[2] = 90, 10
			// A delete-forward failure changes current distribution after pinning.
			sd.distribution.MarkOfflineSegments(sealed[0].NodeID, []int64{2})
			results, err := sd.executeSearchSubTasks(context.Background(), partialSearchRequest(), sealed, nil, rows)
			if ratio == "0.8" {
				require.NoError(t, err)
				require.Len(t, results, 1)
				require.EqualValues(t, 1, calls.Load())
			} else {
				require.Error(t, err, "offline rows must remain in the denominator")
			}
			require.Len(t, sealed[0].Segments, 2, "the pinned snapshot must remain unchanged")
			require.False(t, sd.distribution.sealedSegments[1].Offline)
			if p := sd.workerProbations[sealed[0].NodeID]; p != nil {
				require.Zero(t, p.consecFailures)
				require.True(t, p.blockedUntil.IsZero())
			}
		})
	}
}

func TestPartialSearchZeroRatioWaitsForSuccess(t *testing.T) {
	sd, sealed, rows := newPartialSearchFixture(t, "0", func(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
		select {
		case <-time.After(400 * time.Millisecond):
			return partialSearchSuccess(ctx, req)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	results, err := sd.executeSearchSubTasks(ctx, partialSearchRequest(), sealed, nil, rows)
	require.NoError(t, err)
	require.Len(t, results, 1, "ratio zero must not start grace before the first successful row")
	require.NotContains(t, sd.workerProbations, sealed[0].NodeID)
}

func TestPartialSearchCanceledStatusCountsGraceTimeout(t *testing.T) {
	sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess,
		func(ctx context.Context, _ *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			<-ctx.Done()
			return &internalpb.SearchResults{Status: merr.Status(context.Canceled)}, nil
		})
	rows[1] = 90
	results, err := sd.executeSearchSubTasks(context.Background(), partialSearchRequest(), sealed, nil, rows)
	require.NoError(t, err)
	require.Len(t, results, 1)
	p := sd.workerProbations[sealed[1].NodeID]
	require.NotNil(t, p)
	require.Equal(t, 1, p.consecFailures, "Status CanceledCode must retain the local grace timeout cause")
}

func TestPartialSearchTwoStagePinsRatioBeforeWorkerLookup(t *testing.T) {
	sd, sealed, rows := newPartialSearchFixture(t, "1", partialSearchSuccess, func(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error) {
		return nil, merr.WrapErrServiceUnavailable("worker unavailable")
	})
	rows[1] = 90
	manager := sd.workerManager.(*cluster.MockManager)
	manager.ExpectedCalls[0].Run(func(mock.Arguments) {
		require.NoError(t, paramtable.Get().Save(paramtable.Get().QueryNodeCfg.PartialResultRequiredDataRatio.Key, "0.8"))
	})
	_, fallback, err := sd.twoStageSearch(context.Background(), partialSearchRequest(), sealed, nil, rows)
	require.Error(t, err, "a search started at ratio 1 must not switch to partial after worker lookup")
	require.False(t, fallback)
	require.Empty(t, sd.workerProbations)
}

func TestPartialSearchHybridPolicyAndPruningIsolation(t *testing.T) {
	for _, initialRatio := range []string{"1", "0.8"} {
		t.Run(initialRatio, func(t *testing.T) {
			mockey.PatchConvey("hybrid policy snapshot", t, func() {
				fixture, _, _ := newPartialSearchFixture(t, initialRatio, partialSearchSuccess)
				fixture.distribution.queryView.syncedByCoord = true
				sd, channel := newExternalReadTestDelegator(t)
				sd.distribution = fixture.distribution
				req := partialSearchRequest()
				req.DmlChannels = []string{channel}
				req.Req.IsAdvanced = true
				req.Req.SubReqs = []*internalpb.SubSearchRequest{{FieldId: 101}, {FieldId: 102}}
				var ready, finished sync.WaitGroup
				ready.Add(2)
				finished.Add(2)
				var refresh sync.Once
				type observation struct {
					ratio       float64
					field, node int64
				}
				observed := make(chan observation, 2)
				stop := merr.WrapErrServiceUnavailable("stop before reduce after observing sub-search")
				mockey.Mock((*shardDelegator).search).To(func(_ *shardDelegator, ctx context.Context, subReq *querypb.SearchRequest, sealed []SnapshotItem, _ []SegmentEntry, _ map[int64]int64) ([]*internalpb.SearchResults, error) {
					defer finished.Done()
					refresh.Do(func() {
						next := "1"
						if initialRatio == "1" {
							next = "0.8"
						}
						paramtable.Get().Save(paramtable.Get().QueryNodeCfg.PartialResultRequiredDataRatio.Key, next)
					})
					_, ratio := withSearchRatio(ctx)
					// Pruning mutates SnapshotItem entries, even in full-result mode.
					sealed[0].NodeID = subReq.Req.FieldId
					ready.Done()
					ready.Wait()
					observed <- observation{ratio, subReq.Req.FieldId, sealed[0].NodeID}
					return nil, stop
				}).Build()
				_, err := sd.Search(context.Background(), req)
				require.ErrorIs(t, err, stop)
				finished.Wait()
				for i := 0; i < 2; i++ {
					item := <-observed
					expectedRatio := 0.8
					if initialRatio == "1" {
						expectedRatio = 1
					}
					require.Equal(t, expectedRatio, item.ratio)
					require.Equal(t, item.field, item.node)
				}
			})
		})
	}
}

func (s *partialSearchRPCServer) SearchSegments(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
	return s.search(ctx, req)
}

func TestPartialSearchRealRPCFailures(t *testing.T) {
	for _, tc := range []struct {
		name           string
		call           partialSearchCall
		input, offline bool
	}{
		{name: "blackhole", call: partialSearchBlackhole},
		{name: "unavailable", call: func(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			return nil, status.Error(codes.Unavailable, "transport unavailable")
		}},
		{name: "server_id_mismatch", offline: true, call: func(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			return nil, merr.WrapErrNodeNotMatch(1, 2)
		}},
		{name: "input_status", input: true, call: func(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			return &internalpb.SearchResults{Status: merr.Status(merr.WrapErrParameterInvalidMsg("bad search"))}, nil
		}},
		{name: "timeout_status", call: func(context.Context, *querypb.SearchRequest) (*internalpb.SearchResults, error) {
			return &internalpb.SearchResults{Status: merr.Status(context.DeadlineExceeded)}, nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paramtable.Init()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			querypb.RegisterQueryNodeServer(server, &partialSearchRPCServer{search: tc.call})
			serveDone := make(chan struct{})
			go func() {
				defer close(serveDone)
				server.Serve(listener)
			}()
			t.Cleanup(func() { server.Stop(); <-serveDone })
			client := grpcclient.NewClientBase[querypb.QueryNodeClient](&paramtable.Get().QueryNodeGrpcClientCfg, "milvus.proto.query.QueryNode")
			client.SetRole("querynode-partial-search-test")
			client.SetNodeID(paramtable.GetNodeID() + 2)
			client.SetGetAddrFunc(func() (string, error) { return listener.Addr().String(), nil })
			client.SetNewGrpcClientFunc(func(conn *grpc.ClientConn) querypb.QueryNodeClient {
				return querypb.NewQueryNodeClient(conn)
			})
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			sd, sealed, rows := newPartialSearchFixture(t, "0.8", partialSearchSuccess,
				func(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
					resp, err := client.ReCall(ctx, func(c querypb.QueryNodeClient) (any, error) { return c.SearchSegments(ctx, req) })
					if err != nil {
						return nil, err
					}
					return resp.(*internalpb.SearchResults), nil
				})
			rows[1] = 90
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			results, err := sd.executeSearchSubTasks(ctx, partialSearchRequest(), sealed, nil, rows)
			if tc.input {
				require.Equal(t, merr.InputError, merr.GetErrorType(err))
			} else {
				require.NoError(t, err)
				require.Len(t, results, 1)
			}
			require.NoError(t, ctx.Err())
			require.Equal(t, tc.offline, sd.distribution.sealedSegments[2].Offline)
			if !tc.offline && !tc.input {
				require.Equal(t, 1, sd.workerProbations[sealed[1].NodeID].consecFailures)
			}
		})
	}
}
