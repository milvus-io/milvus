package queryclient

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestHedgeSlotsAcrossRetries(t *testing.T) {
	r := NewQueryRetryContext()
	key := logicalShard{1, "p_1v0"}
	slot := planHedgeSlot{r, key}
	require.True(t, slot.Available())
	require.True(t, r.CanClaimExecHedge(key))
	var plans, execs atomic.Int32
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			if slot.TryClaim() {
				plans.Add(1)
			}
			if r.TryClaimExecHedge(key) {
				execs.Add(1)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, plans.Load())
	require.EqualValues(t, 1, execs.Load())
	require.True(t, r.TryBeginWholeRetry(1, nil))
	require.False(t, slot.Available())
	require.False(t, r.CanClaimExecHedge(key))
	key.vchannel = "p_1v1"
	require.True(t, r.CanClaimPlanHedge(key))
	require.True(t, r.CanClaimExecHedge(key))
}

func hedgeTestClient(t *testing.T, resp *viewpb.GetQueryPlanResponse, service legacyService) *shardExecutor {
	t.Helper()
	var plans atomic.Int32
	planner := &legacyPlanClient{planWithOptions: func(ctx context.Context, _ string, req *viewpb.GetQueryPlanRequest, opts wal.PlanOptions) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error) {
		assert.EqualValues(t, 1, plans.Add(1), "execution hedge must use the cached plan")
		slot := opts.HedgeSlot
		assert.Equal(t, req.GetStatisticsRequest() == nil, slot.Available())
		assert.Equal(t, req.GetStatisticsRequest() == nil, slot.TryClaim())
		assert.False(t, slot.Available())
		return resp, nil, nil
	}}
	mockPlanResult(t, planner)
	s := newTestShard(4, planner, service)
	s.selector = firstReplicaSelector{}
	s.config = func() SelectionConfig { return SelectionConfig{HedgeEnabled: true, HedgeMinDelay: time.Millisecond} }
	s.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0, 0, 1)
	t.Cleanup(s.Close)
	return s
}

func TestHedgeDispatchOptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		resp := retrySearchPlan("p_1v0", 1, 11, true)
		s := hedgeTestClient(t, resp, &legacyServiceClient{})
		params := retrySearchRequest().params(s.selectionConfig(), execBatch)
		r := &shardRetryState{}
		dispatch := func(ctx context.Context, primary *plannedShard, _ time.Time) attemptResult[*batchResponses[int]] {
			started := make(chan struct{})
			return runHedge(ctx, s, r, params.selection, primary, func(branch context.Context, shard *plannedShard, _ *batchResponses[int]) error {
				opts := shard.opts
				assert.Equal(t, shard == primary, opts.pending != nil)
				assert.True(t, opts.clonePayload)
				assert.Nil(t, opts.failures)
				assert.NotNil(t, opts.gate)
				assert.EqualValues(t, 1, opts.observation.collectionID)
				assert.True(t, opts.observation.hasDifferentReplica)
				assert.Equal(t, qnScope{1, params.selection.Decay}, opts.scope)
				if shard == primary {
					close(started)
					<-branch.Done()
					return branch.Err()
				}
				<-started
				assert.NotSame(t, primary.opts.observation, opts.observation)
				return nil
			})
		}
		result := executeShard(t.Context(), s, "p_1v0", params, r, dispatch)
		require.NoError(t, result.err)
		require.EqualValues(t, 2, result.plan.ShardID.ReplicaID)
	})
}

func TestHedgeWinnerDoesNotJoinLoser(t *testing.T) {
	for _, op := range []string{"search", "query"} {
		for _, winner := range []int64{1, 2} {
			t.Run(op, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					r := NewQueryRetryContext()
					ctx := WithQueryRetryContext(t.Context(), r)
					resp := retrySearchPlan("p_1v0", 1, 11, true)
					started, release := make(chan struct{}), make(chan struct{})
					run := func(ctx context.Context, id int64) error {
						if id == winner {
							<-started
							return nil
						}
						close(started)
						<-release
						assert.ErrorIs(t, ctx.Err(), context.Canceled)
						if op == "search" {
							return viewerror.NewViewInvalidated("late")
						}
						return nil
					}
					service := &legacyServiceClient{
						searchOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
							id := req.ShardId.ReplicaId
							return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{NumQueries: id}}, run(ctx, id)
						},
						queryOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
							id := req.ShardId.ReplicaId
							return &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{AllRetrieveCount: id}}, run(ctx, id)
						},
					}
					s := hedgeTestClient(t, resp, service)
					search, query := newLegacySearchCollector(), newLegacyQueryCollector()
					var plan *ShardPlan
					var err error
					if op == "search" {
						req := retrySearchRequest()
						req.Reducer = search
						plan, err = s.Search(ctx, req)
					} else {
						resp.Groups[0].Request = &viewpb.QueryPlanGroup_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{CollectionID: 1}}
						plan, err = s.Query(ctx, &ShardQueryRequest{VChannel: "p_1v0", Req: &internalpb.RetrieveRequest{CollectionID: 1}, Reducer: query})
					}
					require.NoError(t, err)
					require.Equal(t, winner, plan.ShardID.ReplicaID)
					require.Equal(t, 1, r.ShardAttempts(1, "p_1v0"))
					require.False(t, s.retryBudget.TryConsume(time.Now()))
					require.False(t, r.CanClaimExecHedge(logicalShard{1, "p_1v0"}))
					require.False(t, r.CanClaimPlanHedge(logicalShard{1, "p_1v0"}))
					require.True(t, r.TryBeginWholeRetry(1, nil))
					close(release)
					synctest.Wait()
					require.False(t, r.WorkerAttributedFailure())
					require.Empty(t, r.failedViews)
					require.Empty(t, s.breaker.Snapshot("p_1v0").ExcludedViews)
					if op == "search" {
						require.Len(t, search.results, 1)
						require.Equal(t, winner, search.results[plan.ShardID.String()][0].NumQueries)
					} else {
						require.Len(t, query.results, 1)
						require.Equal(t, winner, query.results[plan.ShardID.String()][0].AllRetrieveCount)
					}
				})
			})
		}
	}
}

func TestHedgeOverloadAndViewRetry(t *testing.T) {
	for _, mode := range []string{"fast overload", "both overload", "disconnect", "view", "input", "wal"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := NewQueryRetryContext()
				ctx := WithQueryRetryContext(t.Context(), r)
				resp := retrySearchPlan("p_1v0", 1, 11, true)
				addAlternative(resp, 3, 13)
				addAlternative(resp, 4, 14)
				var calls [5]atomic.Int32
				s := hedgeTestClient(t, resp, &legacyServiceClient{searchOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
					id := req.ShardId.ReplicaId
					calls[id].Add(1)
					if mode == "fast overload" {
						if id == 2 {
							time.Sleep(5 * time.Millisecond)
						}
					} else if id == 1 {
						time.Sleep(3 * time.Millisecond)
					}
					switch mode {
					case "disconnect":
						if id == 2 {
							return nil, status.Error(codes.Unavailable, "down")
						}
					case "view":
						if id == 3 {
							return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{}}, nil
						}
						return nil, viewerror.NewViewNotFound("gone")
					case "input":
						if id == 2 {
							return nil, merr.ErrParameterInvalid
						}
					case "wal":
						if id == 2 {
							return nil, wal.MarkGroupOverload(merr.ErrServiceTooManyRequests)
						}
					}
					return nil, merr.ErrServiceTooManyRequests
				}})
				// Leave enough credit that the bucket cannot mask an illegal third dispatch.
				s.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0, 0, 5)
				key := logicalShard{1, "p_1v0"}
				if mode == "view" {
					// No QN tombstone hides these two failed routes from the third pick.
					for _, route := range resp.Groups[0].Routes[:2] {
						route.WorkNodes[0].Node = &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}
					}
					original := firstReplicaSelector.Select
					defer mockey.Mock(firstReplicaSelector.Select).Origin(&original).To(func(_ firstReplicaSelector, ctx context.Context, p *routing.ResolvedPlan, f routing.RouteFilter) (routing.SelectionResult, bool) {
						if !f.RequireNewReplica && f.BypassHandoff {
							assert.Len(t, f.TriedRoutes, 2)
							assert.Len(t, f.TriedReplicas, 2)
							assert.Contains(t, f.TriedRoutes, p.Routes[1].Key())
							assert.Contains(t, f.TriedReplicas, int64(2))
						}
						return original(firstReplicaSelector{}, ctx, p, f)
					}).Build().UnPatch()
				}
				_, err := s.Search(ctx, retrySearchRequest())
				require.True(t, r.WorkerAttributedFailure())
				switch mode {
				case "view":
					require.NoError(t, err)
					require.EqualValues(t, 1, calls[3].Load())
				case "input":
					require.ErrorIs(t, err, merr.ErrParameterInvalid)
				case "wal":
					require.True(t, wal.IsGroupOverload(err))
				default:
					require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
					require.True(t, r.TryBeginWholeRetry(1, nil))
					require.False(t, r.consumeShard(key, true))
				}
				require.EqualValues(t, 1, calls[1].Load())
				require.EqualValues(t, 1, calls[2].Load())
				if mode != "view" {
					require.Zero(t, calls[3].Load())
				}
				require.Zero(t, calls[4].Load())
				require.Equal(t, mode == "fast overload", r.CanClaimExecHedge(key))
			})
		})
	}
}

func TestHedgePendingRPCsOnSameNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewQueryRetryContext()
		resp := retrySearchPlan("p_1v0", 1, 11, true)
		// Model two concurrent filter calls to one worker. Only one outlives the timer.
		route := resp.Groups[0].Routes[0]
		route.WorkNodes = append(route.WorkNodes, route.WorkNodes[0])
		var calls atomic.Int32
		release := make(chan struct{})
		started := make(chan struct{})
		s := hedgeTestClient(t, resp, &legacyServiceClient{searchOnView: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			if node == qviews.NewQueryNode(11) {
				if calls.Add(1) == 1 {
					close(started)
					<-release
					assert.ErrorIs(t, ctx.Err(), context.Canceled)
					return nil, status.Error(codes.Unavailable, "late disconnect")
				}
				<-started
			}
			return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{}}, nil
		}})
		original := firstReplicaSelector.Select
		defer mockey.Mock(firstReplicaSelector.Select).Origin(&original).To(func(_ firstReplicaSelector, ctx context.Context, p *routing.ResolvedPlan, f routing.RouteFilter) (routing.SelectionResult, bool) {
			if f.RequireNewReplica {
				assert.True(t, f.BypassHandoff)
				assert.False(t, f.AllowMirror)
				assert.Equal(t, map[int64]struct{}{11: {}}, f.FailedQueryNodes)
				delete(f.FailedQueryNodes, 11)
			}
			return original(firstReplicaSelector{}, ctx, p, f)
		}).Build().UnPatch()
		plan, err := s.Search(WithQueryRetryContext(t.Context(), r), retrySearchRequest())
		require.NoError(t, err)
		require.EqualValues(t, 2, plan.ShardID.ReplicaID)
		require.EqualValues(t, 2, calls.Load())
		key := routing.QNKey{CollectionID: 1, NodeID: 11}
		require.Equal(t, 1, s.qnStats.Estimate(key, time.Now(), time.Second).Inflight)
		close(release)
		synctest.Wait()
		require.Empty(t, r.failedNodes)
		require.Zero(t, s.qnStats.Estimate(key, time.Now(), time.Second).Inflight)
		for i := range 2 {
			for _, id := range []int64{11, 12} {
				k := routing.QNKey{CollectionID: 1, NodeID: id}
				s.qnStats.RecordFailure(t.Context(), k, time.Now(), time.Now(), time.Second)
				require.Equal(t, i == 1 && id == 11, s.qnStats.Estimate(k, time.Now(), time.Second).Penalty > 0)
			}
		}
	})
}

func TestHedgeAdmission(t *testing.T) {
	for _, mode := range []string{"fast", "p99", "deadline", "no replica", "budget", "low win rate", "cancel", "timer race", "mirror", "slot lost", "finish during select"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := NewQueryRetryContext()
				key := logicalShard{1, "p_1v0"}
				ctx, cancel := context.WithCancel(WithQueryRetryContext(t.Context(), r))
				defer cancel()
				resp := retrySearchPlan("p_1v0", 1, 11, true)
				if mode == "mirror" {
					resp = mirroredTestPlan(qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}, &viewpb.GetQueryPlanRequest{})
					addAlternative(resp, 2, 13)
				}
				var calls atomic.Int32
				release := make(chan struct{})
				s := hedgeTestClient(t, resp, &legacyServiceClient{searchOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
					calls.Add(1)
					if req.ShardId.ReplicaId == 1 {
						switch mode {
						case "no replica":
							r.excludeNode(12, routing.LocalNodeExclusion{Until: time.Now().Add(time.Minute)})
						case "cancel":
							cancel()
							<-ctx.Done()
							return nil, ctx.Err()
						case "slot lost":
							r.TryClaimExecHedge(key)
						case "finish during select":
							<-release
						}
						if mode == "timer race" {
							time.Sleep(time.Millisecond)
						} else if mode != "fast" && mode != "finish during select" {
							time.Sleep(3 * time.Millisecond)
						}
					}
					return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{}}, nil
				}})
				switch mode {
				case "p99":
					s.qnStats.RecordShard(1, time.Now(), 5*time.Millisecond, time.Second)
				case "deadline":
					short, stop := context.WithTimeout(ctx, 21*time.Millisecond)
					defer stop()
					ctx = short
				case "budget":
					require.True(t, s.retryBudget.TryConsume(time.Now()))
				case "low win rate":
					s.qnStats.RecordHedge(1, time.Now(), false, time.Second)
					defer mockey.Mock((*ha.HedgeOutcomes).Allow).Return(false).Build().UnPatch()
				case "finish during select":
					original := firstReplicaSelector.Select
					defer mockey.Mock(firstReplicaSelector.Select).Origin(&original).To(func(_ firstReplicaSelector, ctx context.Context, p *routing.ResolvedPlan, f routing.RouteFilter) (routing.SelectionResult, bool) {
						if f.RequireNewReplica {
							close(release)
							synctest.Wait()
						}
						return original(firstReplicaSelector{}, ctx, p, f)
					}).Build().UnPatch()
				}
				decision := map[string]string{"budget": "skipped_budget", "no replica": "skipped_no_replica", "low win rate": "skipped_low_win_rate"}[mode]
				if decision != "" {
					counter := metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), decision)
					before := testutil.ToFloat64(counter)
					defer func() { assert.Equal(t, before+1, testutil.ToFloat64(counter)) }()
				}
				plan, err := s.Search(ctx, retrySearchRequest())
				if mode == "cancel" {
					require.ErrorIs(t, err, context.Canceled)
					return
				}
				require.NoError(t, err)
				synctest.Wait()
				if mode == "timer race" {
					require.Contains(t, []int32{1, 2}, calls.Load())
					require.Equal(t, 1, r.ShardAttempts(1, "p_1v0"))
					return
				}
				require.EqualValues(t, 1, plan.ShardID.ReplicaID)
				if mode == "mirror" {
					require.EqualValues(t, 2, calls.Load())
				} else {
					require.EqualValues(t, 1, calls.Load())
				}
				require.Equal(t, mode != "slot lost", r.CanClaimExecHedge(key))
				if mode != "budget" && mode != "slot lost" {
					require.True(t, s.retryBudget.TryConsume(time.Now()))
				}
			})
		})
	}
}

func TestHedgeExcludesStatistics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		resp := statisticsResponse(1, 5, 11)
		addAlternative(resp, 4, 12)
		m := mockey.Mock((*fakeViewQueryServiceClient).StatisticsOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, _ qviews.WorkNode, _ *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error) {
			time.Sleep(time.Second)
			return &viewpb.StatisticsOnViewResponse{RowCount: 20}, nil
		}).Build()
		defer m.UnPatch()
		s := hedgeTestClient(t, resp, &fakeViewQueryServiceClient{})
		rows, err := s.statistics(t.Context(), "p_1v0", 1, &viewpb.StatisticsRequest{}, 99)
		require.NoError(t, err)
		require.EqualValues(t, 25, rows)
		require.Equal(t, 1, m.Times())
		require.True(t, s.retryBudget.TryConsume(time.Now()))
	})
}

func TestHedgeStreamFastPrimary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewQueryRetryContext()
		ctx := WithQueryRetryContext(t.Context(), r)
		planner := &legacyPlanClient{planWithOptions: func(ctx context.Context, vc string, _ *viewpb.GetQueryPlanRequest, opts wal.PlanOptions) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error) {
			slot := opts.HedgeSlot
			require.True(t, slot.Available())
			require.True(t, slot.TryClaim())
			resp := retrySearchPlan(vc, 1, 11, true)
			planned := resp.Groups[0].GetLegacySearchRequest()
			planned.Nq, planned.Topk, planned.MetricType = 1, 5, "IP"
			return resp, nil, nil
		}}
		mockPlanResult(t, planner)
		s := newTestShard(2, planner, &legacyServiceClient{searchResults: map[string]*internalpb.SearchResults{
			"p_1v0": newTestSearchChunk(5, []int64{7}, []float32{1}),
		}})
		selects := mockey.Mock(firstReplicaSelector.Select).Build()
		defer selects.UnPatch()
		s.selector = firstReplicaSelector{}
		defer s.Close()
		s.config = func() SelectionConfig { return SelectionConfig{HedgeEnabled: true, HedgeMinDelay: time.Millisecond} }
		req := retrySearchRequest()
		req.Req.Nq, req.Req.Topk, req.Req.MetricType = 1, 5, "IP"
		streams, _, err := s.SearchStreams(ctx, req, 1024)
		require.NoError(t, err)
		require.Equal(t, 1, selects.Times())
		for _, stream := range streams {
			chunk, err := stream.Recv()
			require.NoError(t, err)
			require.Equal(t, []int64{7}, chunk.GetResultData().GetIds().GetIntId().GetData())
			require.NoError(t, stream.Close())
		}
		key := logicalShard{1, "p_1v0"}
		require.False(t, r.CanClaimPlanHedge(key))
		require.True(t, r.CanClaimExecHedge(key))
	})
}

func TestOvertakenRPCsCountOncePerNode(t *testing.T) {
	s := newTestShard(1, nil, nil)
	defer s.Close()
	tracker := &pendingQNTracker{}
	now := time.Now()
	for range 3 {
		tracker.begin(11, now)
	}
	s.recordOvertaken(t.Context(), 100, tracker, now, time.Second)
	key := routing.QNKey{CollectionID: 100, NodeID: 11}
	s.qnStats.RecordFailure(t.Context(), key, now, now, time.Second)
	require.Zero(t, s.qnStats.Estimate(key, now, time.Second).Penalty)
	s.qnStats.RecordFailure(t.Context(), key, now, now, time.Second)
	require.Positive(t, s.qnStats.Estimate(key, now, time.Second).Penalty)
}

func TestFailureGateConcurrentRecord(t *testing.T) {
	for _, transition := range []string{"freeze", "activate"} {
		t.Run(transition, func(t *testing.T) {
			var gate failureGate
			r := NewQueryRetryContext()
			ctx := WithQueryRetryContext(t.Context(), r)
			b := NewCircuitBreaker(CircuitBreakerConfig{})
			key := logicalShard{100, "p_100v0"}
			a := &dispatchObservation{collectionID: key.collectionID, hasDifferentReplica: true}
			record := func(id int64, err error) {
				gate.record(ctx, a, &workNodeFailure{
					node: qviews.NewQueryNode(id), nodeID: id, started: time.Now(),
					shardID: qviews.ShardID{VChannel: key.vchannel, ReplicaID: id}, err: err,
				}, b)
			}
			const workers = 32
			var ready, done sync.WaitGroup
			start, transitioned := make(chan struct{}), make(chan struct{})
			ready.Add(workers)
			for i := range workers {
				id := int64(i + 1)
				done.Go(func() {
					record(id, merr.ErrServiceUnavailable)
					ready.Done()
					<-start
					record(id+workers, merr.ErrServiceUnavailable)
					<-transitioned
					record(id+2*workers, merr.ErrServiceUnavailable)
				})
			}
			ready.Wait()
			require.False(t, r.WorkerAttributedFailure())
			require.Nil(t, a.takeFailedWorkers())
			record(101, viewerror.NewViewInvalidated("foreground"))
			require.Empty(t, b.Snapshot(key.vchannel).ExcludedViews)
			commit := gate.freezeAndReplay
			if transition == "activate" {
				commit = gate.activate
			}
			done.Go(func() {
				<-start
				commit(ctx, a, b)
				close(transitioned)
			})
			close(start)
			done.Wait()
			commit(ctx, a, b)
			record(102, viewerror.NewViewInvalidated("late"))
			require.Nil(t, gate.buffered)

			// Unlike sets of excluded views, transient avoidance retains duplicates.
			// Racing records may fall on either side of a freeze, never both.
			counts := make(map[int64]int)
			for _, id := range r.takeTransient(key).avoid {
				counts[id]++
			}
			for id := int64(1); id <= 3*workers; id++ {
				switch {
				case id <= workers || transition == "activate":
					require.Equal(t, 1, counts[id], "node %d", id)
				case id <= 2*workers:
					require.LessOrEqual(t, counts[id], 1, "node %d", id)
				default:
					require.Zero(t, counts[id], "late node %d", id)
				}
			}
			failed := a.takeFailedWorkers()
			require.Contains(t, failed, int64(101))
			views := b.Snapshot(key.vchannel).ExcludedViews
			if transition == "freeze" {
				require.NotContains(t, failed, int64(102))
				require.Len(t, views, 1)
				require.EqualValues(t, 101, views[0].ShardID.ReplicaID)
				require.Len(t, r.failedViews, 1)
			} else {
				require.Contains(t, failed, int64(102))
				require.Len(t, views, 2)
				require.Len(t, r.failedViews, 2)
			}
		})
	}
}
