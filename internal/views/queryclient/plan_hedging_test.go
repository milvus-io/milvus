package queryclient

import (
	"context"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Only this planner opts into physical replica selection.
type walPlanClient struct {
	*legacyPlanClient
	alternative bool
}

func (p *walPlanClient) HasAlternativeWALReplica(context.Context, string) bool {
	return p.alternative
}

func planTestWAL(id int64) *types.PChannelInfoAssigned {
	return &types.PChannelInfoAssigned{
		Node:    types.StreamingNodeInfo{ServerID: id},
		Channel: types.PChannelInfo{Name: "p", WALReplicaID: id + 10},
	}
}

func planTestClient(t *testing.T, planner *legacyPlanClient, svc *legacyServiceClient) *shardViewQueryClient {
	t.Helper()
	client := newLegacyClient(ViewQueryClientConfig{HedgingConfig: testHedging},
		&walPlanClient{legacyPlanClient: planner, alternative: true}, svc, nil).shardClient
	t.Cleanup(client.Close)
	return client
}

func planTestQuery() *ShardQueryRequest {
	return &ShardQueryRequest{VChannel: "p_1v0", Req: &internalpb.RetrieveRequest{
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded, Limit: 1,
	}, Reducer: newLegacyQueryCollector()}
}

func TestPlanHedgeWinsBeforeWorkerDispatch(t *testing.T) {
	for _, op := range []string{"query", "query_stream", "search", "search_stream", "hybrid"} {
		t.Run(op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				var calls, workers atomic.Int64
				var joined atomic.Bool
				primary := make(chan *viewpb.GetQueryPlanRequest, 1)
				planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					id := calls.Add(1)
					wal := planTestWAL(id)
					contextutil.RecordQueryWALReplicaAttempt(ctx, wal)
					if id == 1 {
						assert.False(t, req.BypassHandoff)
						assert.Nil(t, contextutil.ExcludedQueryWALReplica(ctx))
						primary <- req
						<-ctx.Done()
						joined.Store(true)
						return nil, ctx.Err()
					}
					first := <-primary
					assert.NotSame(t, first, req)
					assert.NotSame(t, first.RoutingConstraints, req.RoutingConstraints)
					assert.Empty(t, req.RoutingConstraints.ExcludedReplicaIds)
					assert.True(t, req.BypassHandoff)
					assert.True(t, req.PrimaryOnly)
					assert.Equal(t, planTestWAL(1), contextutil.ExcludedQueryWALReplica(ctx))
					assert.Equal(t, first.GetConsistencyLevel(), req.GetConsistencyLevel())
					shard := qviews.ShardID{VChannel: vc, ReplicaID: 7}
					plan := legacyQueryPlan(shard, qviews.NewQueryNode(7))
					if search := req.GetLegacySearchRequest(); search != nil {
						assert.NotSame(t, first.GetLegacySearchRequest(), search)
						plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: search}
					} else {
						assert.NotSame(t, first.GetLegacyRetrieveRequest(), req.GetLegacyRetrieveRequest())
						plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: req.GetLegacyRetrieveRequest()}
					}
					contextutil.RecordQueryWALReplica(ctx, wal)
					return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
				}}
				checkWorker := func(ctx context.Context) {
					assert.True(t, joined.Load())
					assert.Equal(t, planTestWAL(2), contextutil.QueryWALReplica(ctx))
					assert.Nil(t, contextutil.ExcludedQueryWALReplica(ctx))
					workers.Add(1)
				}
				svc := &legacyServiceClient{
					queryOnView: func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
						checkWorker(ctx)
						return &viewpb.QueryOnViewResponse{LegacyResults: newTestQueryChunk([]int64{2})}, nil
					},
					searchOnView: func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
						checkWorker(ctx)
						return &viewpb.SearchOnViewResponse{LegacyResults: newTestSearchChunk(1, []int64{2}, []float32{1})}, nil
					},
					queryOnViewStream: func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
						checkWorker(ctx)
						return &fakeQueryStream{ctx: ctx}, nil
					},
					searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
						checkWorker(ctx)
						return &fakeSearchStream{ctx: ctx}, nil
					},
				}
				client := planTestClient(t, planner, svc)
				key := hedgeKey{channel: "p_1v0", op: op, consistency: commonpb.ConsistencyLevel_Bounded}
				client.hedging.completed(key, 4*time.Second, true, false, false)
				sent, won := hedgeCount("sent"), hedgeCount("won")
				start := time.Now()
				search := &ShardSearchRequest{VChannel: key.channel, Req: newTestSearchRequest(1), Reducer: newLegacySearchCollector()}
				planKey := key
				planKey.op = "plan_search"
				var plan *ShardPlan
				var err error
				switch op {
				case "query":
					planKey.op = "plan_query"
					plan, err = client.Query(ctx, planTestQuery())
				case "query_stream":
					planKey.op = "plan_query"
					var stream queryreducestream.ReduceStream
					stream, plan, err = client.QueryStream(ctx, planTestQuery(), 128)
					require.NoError(t, err)
					require.NoError(t, stream.Close())
				case "search":
					plan, err = client.Search(ctx, search)
				default:
					if op == "hybrid" {
						search.Req = hybridStreamRequest()
						search.Req.ConsistencyLevel = commonpb.ConsistencyLevel_Bounded
					}
					var streams []searchreducestream.ReduceStream
					streams, plan, err = client.SearchStreams(ctx, search, 128)
					require.NoError(t, err)
					for _, stream := range streams {
						require.NoError(t, stream.Close())
					}
				}
				require.NoError(t, err)
				require.Equal(t, planTestWAL(2), plan.walReplica)
				require.EqualValues(t, 7, plan.ShardID.ReplicaID)
				require.EqualValues(t, 2, calls.Load())
				if op == "hybrid" {
					require.EqualValues(t, 2, workers.Load())
				} else {
					require.EqualValues(t, 1, workers.Load())
				}
				require.Equal(t, time.Second, time.Since(start))
				require.Zero(t, client.hedging.delay(planKey, 0)) // The hedge returned immediately.
				require.Equal(t, 4*time.Second, client.hedging.delay(key, 0))
				require.Equal(t, 1.0, hedgeCount("sent")-sent)
				require.Equal(t, 1.0, hedgeCount("won")-won)
			})
		})
	}
}

func TestPlanHedgeLatencyDoesNotIncludeDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rpcTime = 15 * time.Millisecond
		planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			if contextutil.ExcludedQueryWALReplica(ctx) == nil {
				contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(1))
				<-ctx.Done()
				return nil, ctx.Err()
			}
			contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(2))
			time.Sleep(rpcTime)
			plan := legacyQueryPlanWithoutWorkNodes(qviews.ShardID{VChannel: vc, ReplicaID: 2})
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
		}}
		client := planTestClient(t, planner, &legacyServiceClient{})
		for range 5 {
			req := planTestQuery()
			key := hedgeKey{channel: req.VChannel, op: "plan_query", consistency: req.Req.ConsistencyLevel}
			start := time.Now()
			_, err := client.Query(t.Context(), req)
			require.NoError(t, err)
			require.Equal(t, testHedging().MinDelay+rpcTime, time.Since(start))
			require.Equal(t, rpcTime, client.hedging.delay(key, 0))
			require.Equal(t, testHedging().MinDelay, client.hedging.delay(key, testHedging().MinDelay))
		}
	})
}

func TestPlanHedgeLocalMissPreservesOverloadFailover(t *testing.T) {
	for _, scenario := range []string{"cold service", "empty candidates"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var rpc, missed atomic.Int64
				planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					if !req.BypassHandoff {
						if scenario == "cold service" {
							time.Sleep(2 * time.Second) // GetService has not published a target yet.
						}
						contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(1))
						if scenario == "empty candidates" {
							time.Sleep(2 * time.Second)
						}
						rpc.Add(1)
						return nil, merr.ErrServiceTooManyRequests
					}
					assert.Equal(t, planTestWAL(1), contextutil.ExcludedQueryWALReplica(ctx))
					if rpc.Load() == 0 {
						missed.Add(1)
						return nil, viewerror.NewAllCandidatesExcluded()
					}
					rpc.Add(1)
					contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(2))
					plan := legacyQueryPlanWithoutWorkNodes(qviews.ShardID{VChannel: vc, ReplicaID: 2})
					return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
				}}
				client := planTestClient(t, planner, &legacyServiceClient{})
				client.maxRetries = 1
				req := planTestQuery()
				sent, skipped := hedgeCount("sent"), hedgeCount("skipped_no_replica")
				plan, err := client.Query(t.Context(), req)
				require.NoError(t, err)
				require.EqualValues(t, 2, plan.ShardID.ReplicaID)
				require.EqualValues(t, 2, rpc.Load())
				require.Equal(t, scenario == "empty candidates", missed.Load() == 1)
				require.Equal(t, 1.0, hedgeCount("skipped_no_replica")-skipped)
				require.Equal(t, sent, hedgeCount("sent"))
				key := hedgeKey{channel: req.VChannel, op: "plan_query", consistency: req.Req.ConsistencyLevel}
				require.Nil(t, client.hedging.bucket(key).keys[key])
			})
		})
	}
}

func TestPlanHedgeEligibility(t *testing.T) {
	for _, scenario := range []string{"strong", "single", "unsupported", "statistics", "disabled", "low-win-rate", "p99", "no-replica", "no-pick", "mvcc", "barrier", "primary-wins", "canceled-before-dispatch"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int64
				query := planTestQuery()
				planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					id := calls.Add(1)
					wal := planTestWAL(id)
					if scenario == "no-pick" {
						time.Sleep(2 * time.Second)
					}
					if scenario == "canceled-before-dispatch" && id == 2 {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					contextutil.RecordQueryWALReplicaAttempt(ctx, wal)
					switch scenario {
					case "mvcc":
						assert.EqualValues(t, 42, req.GetQueryPlanMvcc().GetGrowingTimetick())
					case "barrier":
						assert.EqualValues(t, 42, req.GetBarrierMvcc())
					}
					if id == 1 {
						time.Sleep(2 * time.Second)
					} else if scenario == "no-replica" {
						return nil, viewerror.NewAllCandidatesExcluded()
					} else if scenario == "primary-wins" {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					if req.GetStatisticsRequest() != nil {
						return statisticsResponse(1, 19), nil
					}
					contextutil.RecordQueryWALReplica(ctx, wal)
					return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: legacyQueryPlanWithoutWorkNodes(qviews.ShardID{VChannel: vc, ReplicaID: id})}}, nil
				}}
				client := planTestClient(t, planner, &legacyServiceClient{})
				key := hedgeKey{channel: query.VChannel, op: "plan_query", consistency: query.Req.ConsistencyLevel}
				low, missing := hedgeCount("skipped_low_win_rate"), hedgeCount("skipped_no_replica")
				sent := hedgeCount("sent")
				switch scenario {
				case "strong", "mvcc", "barrier":
					query.Req.ConsistencyLevel = commonpb.ConsistencyLevel_Strong
					switch scenario {
					case "mvcc":
						query.MVCC = &viewpb.QueryPlanMVCC{GrowingTimetick: 42}
					case "barrier":
						query.BarrierMVCC = 42
					}
				case "single":
					client.queryPlanClient.(*walPlanClient).alternative = false
				case "unsupported":
					client.queryPlanClient = planner
				case "disabled":
					client.hedging.config = func() HedgingConfig { return HedgingConfig{} }
				case "low-win-rate":
					for range hedgeWinRateMinSamples {
						client.hedging.completed(key, time.Millisecond, true, true, false)
					}
					defer mockey.Mock(rand.Float64).Return(0.99).Build().UnPatch()
				case "p99":
					client.hedging.completed(key, 3*time.Second, true, false, false)
				}
				if scenario == "statistics" {
					rows, err := client.statistics(t.Context(), query.VChannel, 1, &viewpb.StatisticsRequest{}, 42)
					require.NoError(t, err)
					require.EqualValues(t, 19, rows)
				} else {
					plan, err := client.Query(t.Context(), query)
					require.NoError(t, err)
					winner := int64(1)
					if scenario == "mvcc" || scenario == "barrier" {
						winner = 2
					}
					require.Equal(t, planTestWAL(winner), plan.walReplica)
				}
				switch scenario {
				case "no-replica", "mvcc", "barrier", "primary-wins", "canceled-before-dispatch":
					require.EqualValues(t, 2, calls.Load())
				default:
					require.EqualValues(t, 1, calls.Load())
				}
				if scenario == "low-win-rate" {
					require.Equal(t, 1.0, hedgeCount("skipped_low_win_rate")-low)
				}
				switch scenario {
				case "no-replica", "no-pick", "canceled-before-dispatch":
					wantMissing := 1.0
					if scenario == "canceled-before-dispatch" {
						wantMissing = 0
					}
					require.Equal(t, wantMissing, hedgeCount("skipped_no_replica")-missing)
					stats := client.hedging.bucket(key).keys[key]
					if scenario == "no-replica" { // The WAL itself rejected the RPC.
						require.Equal(t, sent+1, hedgeCount("sent"))
						require.Equal(t, 1, stats.outcomes.count)
					} else {
						require.Equal(t, sent, hedgeCount("sent"))
						require.Nil(t, stats.outcomes)
					}
				}
			})
		})
	}
}

func TestPlanHedgeCancellationJoinsBothAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		var started, stopped atomic.Int64
		planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, _ string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(started.Add(1)))
			<-ctx.Done()
			stopped.Add(1)
			return nil, ctx.Err()
		}}
		client := planTestClient(t, planner, &legacyServiceClient{})
		_, err := client.Query(ctx, planTestQuery())
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.EqualValues(t, 2, stopped.Load())
	})
}

func TestHybridSearchRejectsInvalidSetupBeforePlanning(t *testing.T) {
	client := planTestClient(t, &legacyPlanClient{getQueryPlan: func(context.Context, string, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		t.Error("unexpected planning RPC")
		return nil, merr.ErrServiceInternal
	}}, &legacyServiceClient{})
	_, _, err := client.SearchStreams(t.Context(), nil, 128)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	request := &ShardSearchRequest{VChannel: "p_1v0", Req: hybridStreamRequest()}
	request.Req.ConsistencyLevel = commonpb.ConsistencyLevel_Bounded
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err = client.SearchStreams(ctx, request, 128)
	require.ErrorIs(t, err, context.Canceled)
	request.Req.SubReqs = nil
	_, _, err = client.SearchStreams(t.Context(), request, 128)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestPlanOverloadFailFast(t *testing.T) {
	refusal := viewerror.ConvertViewError("GetQueryPlan", viewerror.NewGRPCStatusFromError(merr.WrapErrTooManyRequests(8)).Err())
	second := merr.WrapErrTooManyRequests(16)
	input := merr.WrapErrParameterInvalidMsg("invalid")
	for _, tc := range []struct {
		name       string
		next, want error
	}{
		{"strong", nil, refusal},
		{"single", nil, refusal},
		{"unsupported", nil, refusal},
		{"removed", viewerror.NewAllCandidatesExcluded(), refusal},
		{"view-missing", viewerror.NewViewNotFound("gone"), refusal},
		{"unavailable", status.Error(codes.Unavailable, "lost"), refusal},
		{"retired", viewerror.NewNotPrimaryError("retired"), refusal},
		{"overloaded", second, second},
		{"input", input, input},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := 0
				planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, _ string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					n++
					contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(int64(n)))
					require.Empty(t, req.RoutingConstraints.ExcludedReplicaIds)
					if n == 1 {
						require.Nil(t, contextutil.ExcludedQueryWALReplica(ctx))
						return nil, refusal
					}
					require.True(t, req.BypassHandoff)
					require.True(t, req.PrimaryOnly)
					require.Equal(t, planTestWAL(1), contextutil.ExcludedQueryWALReplica(ctx))
					require.Equal(t, planTestWAL(1), contextutil.PreviousQueryWALReplica(ctx))
					return nil, tc.next
				}}
				client := planTestClient(t, planner, &legacyServiceClient{})
				client.hedging.config = nil // Overload failover is independent of hedging.
				client.maxRetries = 1
				query := planTestQuery()
				switch tc.name {
				case "strong":
					query.Req.ConsistencyLevel = commonpb.ConsistencyLevel_Strong
				case "single":
					client.queryPlanClient.(*walPlanClient).alternative = false
				case "unsupported":
					client.queryPlanClient = planner
				}
				start := time.Now()
				_, err := client.Query(t.Context(), query)
				require.Equal(t, tc.want, err)
				require.Zero(t, time.Since(start))
				if tc.next == nil {
					require.Equal(t, 1, n)
				} else {
					require.Equal(t, 2, n)
				}
				require.Empty(t, client.breaker.nodes)
				require.Empty(t, client.breaker.views)
			})
		})
	}
}

func TestPlanHedgeFailurePriority(t *testing.T) {
	input := merr.WrapErrParameterInvalidMsg("invalid input")
	terminal := merr.ErrServiceInternal
	refusal := merr.WrapErrTooManyRequests(1)
	transient := status.Error(codes.Unavailable, "lost")
	for _, tc := range []struct {
		name                 string
		primary, hedge, want error
		wal                  int64
	}{
		{"input", terminal, input, input, 2},
		{"terminal", terminal, refusal, terminal, 1},
		{"overload", transient, refusal, refusal, 2},
		{"no-replica", refusal, viewerror.NewAllCandidatesExcluded(), refusal, 1},
		{"tie", transient, viewerror.NewOnShutdownError("closing"), transient, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int64
				planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, _ string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					id := calls.Add(1)
					contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(id))
					if id == 1 {
						time.Sleep(2 * time.Second)
						return nil, tc.primary
					}
					return nil, tc.hedge
				}}
				client := planTestClient(t, planner, &legacyServiceClient{})
				client.maxRetries = 1
				query := planTestQuery()
				params := query.params()
				retry := &shardRetryState{}
				params.retryState = retry
				_, err := client.executeShard(t.Context(), query.VChannel, params)
				require.Equal(t, tc.want, err)
				require.EqualValues(t, 2, calls.Load())
				require.Equal(t, planTestWAL(tc.wal), retry.lastWAL)
				require.True(t, retry.planExtraUsed)
				require.False(t, retry.extraUsed)
				key := hedgeKey{channel: query.VChannel, op: "plan_query", consistency: query.Req.ConsistencyLevel}
				stats := client.hedging.bucket(key).keys[key]
				if isQueryInputError(tc.want) {
					require.Nil(t, stats)
					return
				}
				require.NotNil(t, stats)
				require.Empty(t, stats.samples.ring)
				require.Equal(t, 1, stats.outcomes.count)
			})
		})
	}
}

func TestPlanRetryDemotesLastAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			id := calls.Add(1)
			contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(id))
			if id == 1 {
				contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(9))
				return nil, viewerror.NewViewInvalidated("retired")
			}
			assert.Equal(t, planTestWAL(9), contextutil.PreviousQueryWALReplica(ctx))
			assert.Nil(t, contextutil.ExcludedQueryWALReplica(ctx))
			assert.True(t, req.BypassHandoff)
			assert.True(t, req.PrimaryOnly)
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: legacyQueryPlanWithoutWorkNodes(qviews.ShardID{VChannel: vc, ReplicaID: 2})}}, nil
		}}
		client := planTestClient(t, planner, &legacyServiceClient{})
		client.hedging.config = nil
		start := time.Now()
		_, err := client.Query(t.Context(), planTestQuery())
		require.NoError(t, err)
		require.EqualValues(t, 2, calls.Load())
		require.Equal(t, shardRetryInterval, time.Since(start))
	})
}

func TestPlanHedgeConvergesOnSameWAL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		hedgeStarted := make(chan struct{})
		planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			wal := planTestWAL(2)
			replica := int64(1)
			switch {
			case !req.BypassHandoff:
				contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(1))
				<-hedgeStarted
				// The original WAL retired. The handler now tries the hedge's WAL.
				contextutil.RecordQueryWALReplicaAttempt(ctx, wal)
			case len(req.RoutingConstraints.ExcludedReplicaIds) == 0:
				assert.Equal(t, planTestWAL(1), contextutil.ExcludedQueryWALReplica(ctx))
				contextutil.RecordQueryWALReplicaAttempt(ctx, wal)
				close(hedgeStarted)
				<-ctx.Done()
				return nil, ctx.Err()
			default:
				assert.Equal(t, []int64{1}, req.RoutingConstraints.ExcludedReplicaIds)
				assert.Nil(t, contextutil.ExcludedQueryWALReplica(ctx))
				assert.Equal(t, wal, contextutil.PreviousQueryWALReplica(ctx))
				contextutil.RecordQueryWALReplicaAttempt(ctx, wal)
				replica = 2
			}
			contextutil.RecordQueryWALReplica(ctx, wal)
			plan := legacyQueryPlan(qviews.ShardID{VChannel: vc, ReplicaID: replica}, qviews.NewQueryNode(replica))
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}, RoutingHints: &viewpb.QueryRoutingHints{HasAlternativeReplica: true}}, nil
		}}
		svc := &legacyServiceClient{queryOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			if req.ShardId.ReplicaId == 1 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &viewpb.QueryOnViewResponse{LegacyResults: newTestQueryChunk([]int64{2})}, nil
		}}
		plan, err := planTestClient(t, planner, svc).Query(ctx, planTestQuery())
		require.NoError(t, err)
		require.EqualValues(t, 2, plan.ShardID.ReplicaID)
		require.Equal(t, planTestWAL(2), plan.walReplica)
	})
}

func TestPlanHedgeDoubleFault(t *testing.T) {
	for _, tc := range []struct {
		name          string
		firstSN       int64
		firstDelay    time.Duration
		hedgeOnReplan bool
		overload      bool
	}{
		{name: "unused planning slot rescues replan", firstSN: 1, hedgeOnReplan: true},
		{name: "replan avoids losing primary", firstSN: 2},
		{name: "immediate overload avoids losing primary", firstSN: 2, overload: true},
		{name: "replan avoids losing hedge", firstSN: 1, firstDelay: 1500 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				sn1, sn2 := planTestWAL(1), planTestWAL(2)
				var calls, frozenSN, frozenQN atomic.Int64
				planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					id := calls.Add(1)
					excluded := contextutil.ExcludedQueryWALReplica(ctx)
					previous := contextutil.PreviousQueryWALReplica(ctx)
					replica := int64(1)
					wal := sn1
					assert.Equal(t, id != 1, req.BypassHandoff)
					assert.Equal(t, id != 1, req.PrimaryOnly)
					if len(req.RoutingConstraints.ExcludedReplicaIds) > 0 {
						replica = 2
						assert.Equal(t, []int64{1}, req.RoutingConstraints.ExcludedReplicaIds)
						if tc.hedgeOnReplan {
							assert.Equal(t, sn1, previous)
						} else {
							assert.Nil(t, previous)
						}
					}
					switch {
					case id == 1:
						assert.Nil(t, excluded)
						wal = planTestWAL(tc.firstSN)
					case replica == 1:
						assert.Equal(t, planTestWAL(tc.firstSN), excluded)
						if tc.firstSN == 1 {
							wal = sn2
						}
					case excluded == nil:
						// Demoting SN1 sends the replan to frozen SN2.
						assert.True(t, tc.hedgeOnReplan)
						wal = sn2
					default:
						assert.Equal(t, sn2, excluded)
					}
					contextutil.RecordQueryWALReplicaAttempt(ctx, wal)
					if wal.Node.ServerID == 2 {
						<-ctx.Done()
						frozenSN.Add(1)
						return nil, ctx.Err()
					}
					if id == 1 {
						time.Sleep(tc.firstDelay)
					}
					contextutil.RecordQueryWALReplica(ctx, wal)
					plan := legacyQueryPlan(qviews.ShardID{VChannel: vc, ReplicaID: replica}, qviews.NewQueryNode(replica))
					return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}, RoutingHints: &viewpb.QueryRoutingHints{HasAlternativeReplica: true}}, nil
				}}
				svc := &legacyServiceClient{queryOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
					assert.Equal(t, sn1, contextutil.QueryWALReplica(ctx))
					assert.Nil(t, contextutil.ExcludedQueryWALReplica(ctx))
					if req.ShardId.ReplicaId == 1 {
						if tc.overload {
							return nil, merr.ErrServiceTooManyRequests
						}
						<-ctx.Done()
						frozenQN.Add(1)
						return nil, ctx.Err()
					}
					return &viewpb.QueryOnViewResponse{LegacyResults: newTestQueryChunk([]int64{2})}, nil
				}}
				client := planTestClient(t, planner, svc)
				sent := hedgeCount("sent")
				start := time.Now()
				query := planTestQuery()
				plan, err := client.Query(ctx, query)
				require.NoError(t, err)

				require.EqualValues(t, 2, plan.ShardID.ReplicaID)
				require.Equal(t, sn1, plan.walReplica)
				require.EqualValues(t, 3, calls.Load())
				require.EqualValues(t, 1, frozenSN.Load())
				if tc.overload {
					require.Equal(t, testHedging().MinDelay, time.Since(start))
					require.Equal(t, 1.0, hedgeCount("sent")-sent)
					return
				}
				require.Equal(t, time.Second+max(time.Second, tc.firstDelay), time.Since(start))
				require.EqualValues(t, 1, frozenQN.Load())
				require.Equal(t, 2.0, hedgeCount("sent")-sent)
				for _, op := range []string{"plan_query", "query"} {
					key := hedgeKey{channel: query.VChannel, op: op, consistency: query.Req.ConsistencyLevel}
					stats := client.hedging.bucket(key).keys[key]
					require.NotNil(t, stats)
					require.NotNil(t, stats.outcomes)
					require.Equal(t, 1, stats.outcomes.count)
					require.Equal(t, op == "query" || tc.firstDelay == 0, stats.outcomes.ring[0].won)
				}
			})
		})
	}
}

func TestPlanHedgeStreamRetryKeepsSpentSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		var calls atomic.Int64
		planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			id := calls.Add(1)
			wal := planTestWAL(1)
			if id == 2 {
				// The execution hedge's replan needs the unused planning slot.
				contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(2))
				<-ctx.Done()
				return nil, ctx.Err()
			}
			contextutil.RecordQueryWALReplicaAttempt(ctx, wal)
			if id == 3 {
				assert.Equal(t, planTestWAL(2), contextutil.ExcludedQueryWALReplica(ctx))
				assert.Equal(t, []int64{1}, req.RoutingConstraints.ExcludedReplicaIds)
			}
			if id == 4 {
				// A receive retry outlasts both timers, with both slots spent.
				assert.Nil(t, contextutil.ExcludedQueryWALReplica(ctx))
				assert.Empty(t, req.RoutingConstraints.ExcludedReplicaIds)
				time.Sleep(2 * time.Second)
			}
			contextutil.RecordQueryWALReplica(ctx, wal)
			plan := legacyQueryPlan(qviews.ShardID{VChannel: vc, ReplicaID: id}, qviews.NewQueryNode(id))
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}, RoutingHints: &viewpb.QueryRoutingHints{HasAlternativeReplica: true}}, nil
		}}
		svc := &legacyServiceClient{queryOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
			switch req.ShardId.ReplicaId {
			case 1:
				time.Sleep(2500 * time.Millisecond)
				return nil, status.Error(codes.Unavailable, "open failed")
			case 3:
				return &fakeQueryStream{ctx: ctx, recv: []fakeQueryStreamRecv{{err: status.Error(codes.Unavailable, "receive failed")}}}, nil
			default:
				time.Sleep(2 * time.Second)
				return &fakeQueryStream{ctx: ctx, recv: []fakeQueryStreamRecv{{chunk: newTestQueryChunk([]int64{4})}}}, nil
			}
		}}
		client := planTestClient(t, planner, svc)
		sent := hedgeCount("sent")
		stream, plan, err := client.QueryStream(ctx, planTestQuery(), 128)
		require.NoError(t, err)
		chunk, err := stream.Recv()
		require.NoError(t, stream.Close())
		require.NoError(t, err)
		require.Equal(t, []int64{4}, chunk.GetIds().GetIntId().GetData())
		require.EqualValues(t, 4, plan.ShardID.ReplicaID)
		require.EqualValues(t, 4, calls.Load())
		require.Equal(t, 2.0, hedgeCount("sent")-sent)
	})
}

func TestPlanHedgeReplanOverloadDoesNotStartWALFailover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			wal := planTestWAL(calls.Add(1))
			contextutil.RecordQueryWALReplicaAttempt(ctx, wal)
			if len(req.RoutingConstraints.ExcludedReplicaIds) > 0 {
				return nil, merr.ErrServiceTooManyRequests
			}
			contextutil.RecordQueryWALReplica(ctx, wal)
			plan := legacyQueryPlan(qviews.ShardID{VChannel: vc, ReplicaID: 1}, qviews.NewQueryNode(1))
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}, RoutingHints: &viewpb.QueryRoutingHints{HasAlternativeReplica: true}}, nil
		}}
		svc := &legacyServiceClient{queryOnView: func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			time.Sleep(2 * time.Second)
			return nil, status.Error(codes.Unavailable, "lost")
		}}
		client := planTestClient(t, planner, svc)
		sent := hedgeCount("sent")
		_, err := client.Query(t.Context(), planTestQuery())
		require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
		require.EqualValues(t, 2, calls.Load())
		require.Equal(t, 1.0, hedgeCount("sent")-sent)
	})
}
