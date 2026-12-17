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
				require.Equal(t, time.Second, client.hedging.delay(planKey, 0))
				require.Equal(t, 4*time.Second, client.hedging.delay(key, 0))
				require.Equal(t, 1.0, hedgeCount("sent")-sent)
				require.Equal(t, 1.0, hedgeCount("won")-won)
			})
		})
	}
}

func TestPlanHedgeEligibility(t *testing.T) {
	for _, scenario := range []string{"strong", "single", "unsupported", "statistics", "disabled", "low-win-rate", "p99", "no-replica", "no-pick", "mvcc", "barrier", "primary-wins"} {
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
				case "no-replica", "mvcc", "barrier", "primary-wins":
					require.EqualValues(t, 2, calls.Load())
				default:
					require.EqualValues(t, 1, calls.Load())
				}
				if scenario == "low-win-rate" {
					require.Equal(t, 1.0, hedgeCount("skipped_low_win_rate")-low)
				}
				if scenario == "no-replica" || scenario == "no-pick" {
					require.Equal(t, 1.0, hedgeCount("skipped_no_replica")-missing)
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

func TestPlanHedgeNeverNestedInExecutionHedge(t *testing.T) {
	for _, scenario := range []string{"slow-replan", "overloaded-replan", "both-phases"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				var calls atomic.Int64
				planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					id := calls.Add(1)
					wal := planTestWAL(id)
					contextutil.RecordQueryWALReplicaAttempt(ctx, wal)
					assert.Equal(t, id != 1, req.PrimaryOnly)
					if scenario == "both-phases" && id == 1 {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					replica := int64(1)
					if len(req.RoutingConstraints.ExcludedReplicaIds) > 0 {
						assert.Equal(t, []int64{1}, req.RoutingConstraints.ExcludedReplicaIds)
						assert.Nil(t, contextutil.ExcludedQueryWALReplica(ctx))
						replica = 2
						time.Sleep(2 * time.Second)
						if scenario == "overloaded-replan" {
							return nil, merr.ErrServiceTooManyRequests
						}
					}
					contextutil.RecordQueryWALReplica(ctx, wal)
					plan := legacyQueryPlan(qviews.ShardID{VChannel: vc, ReplicaID: replica}, qviews.NewQueryNode(replica))
					return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}, HasAlternativeReplica: true}, nil
				}}
				svc := &legacyServiceClient{queryOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
					if req.ShardId.ReplicaId == 1 {
						if scenario == "overloaded-replan" {
							time.Sleep(2 * time.Second)
							return nil, status.Error(codes.Unavailable, "lost")
						}
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return &viewpb.QueryOnViewResponse{LegacyResults: newTestQueryChunk([]int64{2})}, nil
				}}
				client := planTestClient(t, planner, svc)
				sent := hedgeCount("sent")
				plan, err := client.Query(ctx, planTestQuery())
				if scenario == "overloaded-replan" {
					require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
				} else {
					require.NoError(t, err)
					require.EqualValues(t, 2, plan.ShardID.ReplicaID)
				}
				n := int64(2)
				if scenario == "both-phases" {
					n++
				}
				require.Equal(t, n, calls.Load())
				require.Equal(t, float64(n-1), hedgeCount("sent")-sent)
			})
		})
	}
}
