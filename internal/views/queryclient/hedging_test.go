package queryclient

import (
	"context"
	"fmt"
	"math/rand/v2"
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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func testHedging() HedgingConfig {
	return HedgingConfig{Enabled: true, MinDelay: time.Second}
}

func hedgeCount(decision string) float64 {
	return testutil.ToFloat64(metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), decision))
}

// The plan server owns selection. A second call without an exclusion would
// return the same replica; assert the wire request, including bypass.
func hedgingClient(t *testing.T, svc *legacyServiceClient, alternative bool) (*shardViewQueryClient, *atomic.Int64) {
	t.Helper()
	var plans atomic.Int64
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		n := plans.Add(1)
		ids := req.GetRoutingConstraints().GetExcludedReplicaIds()
		if n == 1 {
			assert.Empty(t, ids)
			assert.False(t, req.BypassHandoff)
		} else {
			assert.Equal(t, []int64{1}, ids)
			assert.True(t, req.BypassHandoff)
			assert.True(t, req.PrimaryOnly)
		}
		id := qviews.ShardID{VChannel: vc, ReplicaID: int64(len(ids) + 1)}
		plan := legacySearchPlan(id, qviews.NewQueryNode(id.ReplicaID))
		if req.GetLegacyRetrieveRequest() != nil {
			plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: req.GetLegacyRetrieveRequest()}
		} else {
			plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req.GetLegacySearchRequest()}
		}
		plan.Version.QueryVersion = id.ReplicaID
		return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}, RoutingHints: &viewpb.QueryRoutingHints{HasAlternativeReplica: alternative}}, nil
	}}
	client := newLegacyClient(ViewQueryClientConfig{HedgingConfig: testHedging}, planner, svc, nil).shardClient
	t.Cleanup(client.Close)
	return client, &plans
}

func TestBatchHedgeWinner(t *testing.T) {
	for _, query := range []bool{false, true} {
		for _, winner := range []int64{1, 2} {
			t.Run(fmt.Sprintf("query=%t/winner=%d", query, winner), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					entered := make(chan struct{})
					canceled := make(chan struct{})
					wait := func(ctx context.Context, id int64) {
						if id == winner {
							<-entered
							return
						}
						close(entered)
						<-ctx.Done()
						close(canceled)
						// A worker may still return a successful late response.
					}
					svc := &legacyServiceClient{
						searchOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
							id := req.ShardId.ReplicaId
							wait(ctx, id)
							return &viewpb.SearchOnViewResponse{LegacyResults: newTestSearchChunk(1, []int64{id}, []float32{1})}, nil
						},
						queryOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
							id := req.ShardId.ReplicaId
							wait(ctx, id)
							return &viewpb.QueryOnViewResponse{LegacyResults: newTestQueryChunk([]int64{id})}, nil
						},
					}
					client, plans := hedgingClient(t, svc, true)
					sent, won := hedgeCount("sent"), hedgeCount("won")
					var plan *ShardPlan
					var err error
					if query {
						collector := newLegacyQueryCollector()
						plan, err = client.Query(t.Context(), &ShardQueryRequest{VChannel: "a", Req: &internalpb.RetrieveRequest{}, Reducer: collector})
						require.NoError(t, err)
						require.Len(t, collector.results, 1)
						require.Equal(t, []int64{winner}, collector.results[plan.ShardID.String()][0].Ids.GetIntId().Data)
					} else {
						collector := &recordingSearchResultReducer{}
						plan, err = client.Search(t.Context(), &ShardSearchRequest{VChannel: "a", Req: newTestSearchRequest(1), Reducer: collector})
						require.NoError(t, err)
						require.Len(t, collector.results, 1)
						require.Equal(t, []int64{winner}, collector.results[0].ResultData.Ids.GetIntId().Data)
					}
					require.EqualValues(t, 2, plans.Load())
					require.Equal(t, winner, plan.ShardID.ReplicaID)
					require.Equal(t, winner, plan.Version.QueryVersion)
					require.Equal(t, 1.0, hedgeCount("sent")-sent)
					require.Equal(t, float64(winner-1), hedgeCount("won")-won)
					select {
					case <-canceled:
					default:
						t.Fatal("loser was not joined")
					}
				})
			})
		}
	}
}

func TestBatchHedgeFailurePrecedence(t *testing.T) {
	overload := viewerror.NewGRPCStatusFromError(merr.WrapErrTooManyRequests(1)).Err()
	transient := status.Error(codes.Unavailable, "lost worker")
	input := merr.WrapErrParameterInvalidMsg("invalid input")
	for _, tc := range []struct {
		name                 string
		primary, hedge, want error
	}{
		{"overload", transient, overload, merr.ErrServiceTooManyRequests},
		{"primary-overload", overload, transient, merr.ErrServiceTooManyRequests},
		{"terminal", merr.ErrServiceInternal, transient, merr.ErrServiceInternal},
		{"input", overload, input, merr.ErrParameterInvalid},
		{"success-after-input", input, nil, nil},
	} {
		for _, first := range []int64{1, 2} {
			t.Run(fmt.Sprintf("%s/first=%d", tc.name, first), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					svc := &legacyServiceClient{searchOnView: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
						// The hedge starts at 1s. Finish at 2s and 3s in virtual time.
						id := req.ShardId.ReplicaId
						delay := time.Duration(3-id) * time.Second
						if first != id {
							delay += time.Second
						}
						time.Sleep(delay)
						if id == 1 {
							return nil, tc.primary
						}
						if tc.hedge != nil {
							return nil, tc.hedge
						}
						return &viewpb.SearchOnViewResponse{LegacyResults: newTestSearchChunk(1, []int64{2}, []float32{1})}, nil
					}}
					client, plans := hedgingClient(t, svc, true)
					plan, err := client.Search(t.Context(), &ShardSearchRequest{VChannel: "a", Req: newTestSearchRequest(1), Reducer: newLegacySearchCollector()})
					if tc.want != nil {
						require.ErrorIs(t, ToMilvusError(err), tc.want)
						require.Nil(t, plan)
					} else {
						require.NoError(t, err)
						require.EqualValues(t, 2, plan.ShardID.ReplicaID)
					}
					require.EqualValues(t, 2, plans.Load())
					require.Empty(t, client.breaker.nodes)
					require.Empty(t, client.breaker.views)
				})
			})
		}
	}
}

func TestBatchOverloadRetryBudget(t *testing.T) {
	for _, scenario := range []string{"single", "failover", "twice", "alternate-unavailable", "phase1", "phase1-twice", "in-band"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				svc := &legacyServiceClient{queryOnView: func(_ context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
					if req.ShardId.ReplicaId == 1 || scenario == "twice" {
						if scenario == "in-band" {
							return &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Status(merr.ErrServiceTooManyRequests)}}, nil
						}
						return nil, merr.ErrServiceTooManyRequests
					}
					if scenario == "alternate-unavailable" {
						return nil, status.Error(codes.Unavailable, "lost")
					}
					return &viewpb.QueryOnViewResponse{LegacyResults: newTestQueryChunk([]int64{2})}, nil
				}}
				client, plans := hedgingClient(t, svc, scenario != "single")
				if scenario == "phase1" || scenario == "phase1-twice" {
					source := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
						n := plans.Add(1)
						contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(n))
						assert.Empty(t, req.GetRoutingConstraints().GetExcludedReplicaIds())
						assert.Equal(t, n > 1, req.BypassHandoff)
						if n > 1 {
							assert.Equal(t, planTestWAL(1), contextutil.ExcludedQueryWALReplica(ctx))
						}
						if n == 1 || scenario == "phase1-twice" {
							return nil, merr.ErrServiceTooManyRequests
						}
						return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: legacyQueryPlan(qviews.ShardID{VChannel: vc, ReplicaID: 2}, qviews.NewQueryNode(2))}}, nil
					}}
					client.queryPlanClient = &walPlanClient{legacyPlanClient: source, alternative: true}
				}
				started := time.Now()
				plan, err := client.Query(t.Context(), &ShardQueryRequest{VChannel: "a", Req: &internalpb.RetrieveRequest{ConsistencyLevel: commonpb.ConsistencyLevel_Bounded}, Reducer: newLegacyQueryCollector()})
				if scenario == "failover" || scenario == "phase1" || scenario == "in-band" {
					require.NoError(t, err)
					require.EqualValues(t, 2, plan.ShardID.ReplicaID)
				} else {
					require.True(t, isOverloadErr(err), "%v", err)
				}
				if scenario == "single" {
					require.EqualValues(t, 1, plans.Load())
				} else {
					require.EqualValues(t, 2, plans.Load())
				}
				require.Zero(t, time.Since(started))
				require.Empty(t, client.breaker.views)
				require.Empty(t, client.breaker.nodes)
			})
		})
	}
}

func TestHedgeSuppression(t *testing.T) {
	for _, scenario := range []string{"single", "disabled", "low-win-rate", "topology-change", "p99"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				svc := &legacyServiceClient{queryOnView: func(_ context.Context, _ qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
					time.Sleep(2 * time.Second)
					return &viewpb.QueryOnViewResponse{LegacyResults: newTestQueryChunk([]int64{1})}, nil
				}}
				client, plans := hedgingClient(t, svc, scenario != "single")
				key := hedgeKey{channel: "a", op: "query"}
				low, missing := hedgeCount("skipped_low_win_rate"), hedgeCount("skipped_no_replica")
				switch scenario {
				case "disabled":
					client.hedging.config = func() HedgingConfig { return HedgingConfig{} }
				case "low-win-rate":
					for range hedgeWinRateMinSamples {
						client.hedging.completed(key, time.Millisecond, true, true, false)
					}
					probe := mockey.Mock(rand.Float64).Return(0.99).Build()
					defer probe.UnPatch()
				case "p99":
					client.hedging.completed(key, 3*time.Second, true, false, false)
				case "topology-change":
					source := client.queryPlanClient.(*legacyPlanClient)
					client.queryPlanClient = &walPlanClient{legacyPlanClient: source}
					get := source.getQueryPlan
					source.getQueryPlan = func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
						contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(1))
						resp, err := get(ctx, vc, req)
						if req.GetBypassHandoff() {
							return nil, viewerror.NewAllCandidatesExcluded()
						}
						return resp, err
					}
				}
				sent := hedgeCount("sent")
				plan, err := client.Query(t.Context(), &ShardQueryRequest{VChannel: "a", Req: &internalpb.RetrieveRequest{}, Reducer: newLegacyQueryCollector()})
				require.NoError(t, err)
				require.EqualValues(t, 1, plan.ShardID.ReplicaID)
				if scenario == "topology-change" {
					require.EqualValues(t, 2, plans.Load())
					require.Equal(t, 1.0, hedgeCount("skipped_no_replica")-missing)
					require.Equal(t, sent, hedgeCount("sent"))
					require.Nil(t, client.hedging.bucket(key).keys[key].outcomes)
				} else {
					require.EqualValues(t, 1, plans.Load())
				}
				if scenario == "low-win-rate" {
					require.Equal(t, 1.0, hedgeCount("skipped_low_win_rate")-low)
				}
			})
		})
	}
}

func TestRemoteAdmissionMissPreservesExecutionFailover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := &legacyServiceClient{queryOnView: func(_ context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			if req.ShardId.ReplicaId == 1 {
				time.Sleep(2 * time.Second)
				return nil, merr.ErrServiceTooManyRequests
			}
			return &viewpb.QueryOnViewResponse{LegacyResults: newTestQueryChunk([]int64{2})}, nil
		}}
		client, plans := hedgingClient(t, svc, true)
		source := client.queryPlanClient.(*legacyPlanClient)
		client.queryPlanClient = &walPlanClient{legacyPlanClient: source}
		get := source.getQueryPlan
		source.getQueryPlan = func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			contextutil.RecordQueryWALReplicaAttempt(ctx, planTestWAL(1))
			resp, err := get(ctx, vc, req)
			if plans.Load() == 2 {
				return nil, viewerror.NewAllCandidatesExcluded()
			}
			return resp, err
		}
		sent, skipped := hedgeCount("sent"), hedgeCount("skipped_no_replica")
		req := planTestQuery()
		plan, err := client.Query(t.Context(), req)
		require.NoError(t, err)
		require.EqualValues(t, 2, plan.ShardID.ReplicaID)
		require.EqualValues(t, 3, plans.Load())
		require.Equal(t, sent, hedgeCount("sent"))
		require.Equal(t, skipped+1, hedgeCount("skipped_no_replica"))
		key := hedgeKey{channel: req.VChannel, op: "query", consistency: req.Req.ConsistencyLevel}
		require.Nil(t, client.hedging.bucket(key).keys[key])
	})
}

func TestHedgeControllerIdleCleanup(t *testing.T) {
	controller := &hedgeController{}
	key := hedgeKey{channel: "a", op: "search"}
	controller.completed(key, time.Second, true, true, true)
	require.Equal(t, time.Second, controller.delay(key, time.Millisecond))
	require.Equal(t, time.Millisecond, controller.delay(hedgeKey{channel: "a", op: "query"}, time.Millisecond))
	require.True(t, controller.allowHedge(key))
	controller.cleanup(time.Now().Add(6 * time.Minute))
	require.Empty(t, controller.bucket(key).keys)
}

func TestHedgeTwoStageIsolation(t *testing.T) {
	enableTwoStageSearch(t)
	tune := mockey.Mock(optimizers.OptimizeSearchParams).To(func(_ context.Context, req *querypb.SearchRequest, _ optimizers.QueryHook, _ int, _ bool, _ func(int64) int64, _ string) (*querypb.SearchRequest, error) {
		return req, nil
	}).Build()
	defer tune.UnPatch()
	for _, winner := range []int64{1, 2} {
		t.Run(fmt.Sprintf("winner=%d", winner), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				otherANN := make(chan struct{})
				var filters atomic.Int64
				svc := &legacyServiceClient{searchOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
					id := req.ShardId.ReplicaId
					if req.GetExecutionOptions().GetFilterOnly() {
						filters.Add(1)
						return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success(), SealedSegmentIDsSearched: []int64{10, 20}, FilterValidCounts: []int64{2, 3}, ScannedRemoteBytes: id * 100}}, nil
					}
					assert.True(t, req.GetExecutionOptions().GetEnableExprCache())
					if id == winner {
						<-otherANN
					} else {
						close(otherANN)
						<-ctx.Done()
					}
					return &viewpb.SearchOnViewResponse{LegacyResults: newTestSearchChunk(1, []int64{id}, []float32{1})}, nil
				}}
				client, plans := hedgingClient(t, svc, true)
				source := client.queryPlanClient.(*legacyPlanClient)
				get := source.getQueryPlan
				source.getQueryPlan = func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					resp, err := get(ctx, vc, req)
					plan := twoStageResponse(t, qviews.FromProtoShardID(resp.Primary.Plan.ShardId))
					plan.Primary.Plan.WorkNodes = plan.Primary.Plan.WorkNodes[:1]
					plan.RoutingHints = &viewpb.QueryRoutingHints{HasAlternativeReplica: true}
					return plan, err
				}
				collector := &recordingSearchResultReducer{}
				plan, err := client.Search(t.Context(), &ShardSearchRequest{VChannel: "a", Req: newTestSearchRequest(1), Reducer: collector})
				require.NoError(t, err)
				require.EqualValues(t, 2, plans.Load())
				require.EqualValues(t, 2, filters.Load())
				require.EqualValues(t, winner, plan.ShardID.ReplicaID)
				require.Len(t, collector.results, 1)
				require.EqualValues(t, winner*100, collector.results[0].ScannedRemoteBytes)
			})
		})
	}
}

// Ordinary failures may consume a normal retry, but never replenish a spent
// hedge or permit overload failover on the next replica.
func TestHedgeBudgetSurvivesRetryRounds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		plans := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			id := calls.Add(1)
			assert.Equal(t, id != 1, req.BypassHandoff)
			if id == 2 {
				assert.Equal(t, []int64{1}, req.GetRoutingConstraints().GetExcludedReplicaIds())
			} else {
				assert.Empty(t, req.GetRoutingConstraints().GetExcludedReplicaIds())
			}
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: legacySearchPlan(qviews.ShardID{VChannel: vc, ReplicaID: id}, qviews.NewQueryNode(id))}, RoutingHints: &viewpb.QueryRoutingHints{HasAlternativeReplica: true}}, nil
		}}
		svc := &legacyServiceClient{searchOnView: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			time.Sleep(2 * time.Second)
			if req.ShardId.ReplicaId < 3 {
				return nil, status.Error(codes.Unavailable, "disconnected")
			}
			return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Status(merr.ErrServiceTooManyRequests)}}, nil
		}}
		client := newLegacyClient(ViewQueryClientConfig{HedgingConfig: testHedging}, plans, svc, nil).shardClient
		defer client.Close()
		sent := hedgeCount("sent")
		_, err := client.Search(t.Context(), &ShardSearchRequest{VChannel: "a", Req: newTestSearchRequest(1), Reducer: newLegacySearchCollector()})
		require.True(t, isOverloadErr(err))
		require.EqualValues(t, 3, calls.Load())
		require.Equal(t, 1.0, hedgeCount("sent")-sent)
	})
}

func TestBatchReducerFailureRollsBack(t *testing.T) {
	svc := &legacyServiceClient{searchOnView: func(_ context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		return &viewpb.SearchOnViewResponse{LegacyResults: newTestSearchChunk(1, []int64{1}, []float32{1})}, nil
	}}
	collector := newLegacySearchCollector()
	client, _ := hedgingClient(t, svc, false)
	id := qviews.ShardID{VChannel: "a", ReplicaID: 1}
	// A reducer may mutate its bucket before returning an error.
	patch := mockey.Mock((*legacySearchCollector).Add).To(func(c *legacySearchCollector, shard qviews.ShardID, resp *viewpb.SearchOnViewResponse) error {
		c.results[shard.String()] = []*internalpb.SearchResults{resp.LegacyResults}
		return merr.ErrServiceInternal
	}).Build()
	defer patch.UnPatch()
	_, err := client.Search(t.Context(), &ShardSearchRequest{VChannel: id.VChannel, Req: newTestSearchRequest(1), Reducer: collector})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Equal(t, 1, patch.Times())
	require.Empty(t, collector.results)
}

func TestQueryWALReplicaRetryAndHedge(t *testing.T) {
	for _, scenario := range []string{"hedge", "replan"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int64
				planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					id := calls.Add(1)
					assert.Equal(t, commonpb.ConsistencyLevel_Bounded, req.GetConsistencyLevel())
					if id == 1 {
						assert.Nil(t, contextutil.PreviousQueryWALReplica(ctx))
					} else {
						previous := contextutil.PreviousQueryWALReplica(ctx)
						if assert.NotNil(t, previous) {
							assert.EqualValues(t, 11, previous.Channel.WALReplicaID)
						}
					}
					contextutil.RecordQueryWALReplica(ctx, &types.PChannelInfoAssigned{Node: types.StreamingNodeInfo{ServerID: id}, Channel: types.PChannelInfo{Name: "p", AccessMode: types.AccessModeRO, WALReplicaID: id + 10}})
					plan := legacyQueryPlanWithoutWorkNodes(qviews.ShardID{VChannel: vc, ReplicaID: id})
					plan.WorkNodes = []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}}}
					return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}, RoutingHints: &viewpb.QueryRoutingHints{HasAlternativeReplica: true}}, nil
				}}
				svc := &legacyServiceClient{queryOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
					id := req.ShardId.ReplicaId
					source := contextutil.QueryWALReplica(ctx)
					if assert.NotNil(t, source) {
						assert.Equal(t, id+10, source.Channel.WALReplicaID)
					}
					if id == 1 {
						if scenario == "hedge" {
							<-ctx.Done()
							return nil, ctx.Err()
						}
						return nil, viewerror.NewViewInvalidated("WAL replica replaced")
					}
					return &viewpb.QueryOnViewResponse{LegacyResults: newTestQueryChunk([]int64{id})}, nil
				}}
				client := newLegacyClient(ViewQueryClientConfig{HedgingConfig: testHedging}, planner, svc, nil).shardClient
				defer client.Close()
				plan, err := client.Query(t.Context(), &ShardQueryRequest{VChannel: "p_1v0", Req: &internalpb.RetrieveRequest{ConsistencyLevel: commonpb.ConsistencyLevel_Bounded}, Reducer: newLegacyQueryCollector()})
				require.NoError(t, err)
				require.EqualValues(t, 2, calls.Load())
				require.EqualValues(t, 12, plan.walReplica.Channel.WALReplicaID)
				require.Empty(t, client.breaker.nodes)
				require.Empty(t, client.breaker.views)
			})
		})
	}
}

func TestExecutionReplanWithoutWALExclusion(t *testing.T) {
	for _, scenario := range []string{"overload", "hedge"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int64
				replanned := make(chan struct{})
				planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					assert.Nil(t, contextutil.ExcludedQueryWALReplica(ctx))
					if calls.Add(1) == 1 {
						assert.False(t, contextutil.FailFastQueryPlan(ctx))
						contextutil.RecordQueryWALReplica(ctx, &types.PChannelInfoAssigned{Node: types.StreamingNodeInfo{ServerID: 1}})
						plan := legacyQueryPlan(qviews.ShardID{VChannel: vc, ReplicaID: 1}, qviews.NewQueryNode(1))
						return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}, RoutingHints: &viewpb.QueryRoutingHints{HasAlternativeReplica: true}}, nil
					}
					assert.Equal(t, []int64{1}, req.GetRoutingConstraints().GetExcludedReplicaIds())
					assert.NotNil(t, contextutil.PreviousQueryWALReplica(ctx))
					if !contextutil.FailFastQueryPlan(ctx) {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					close(replanned)
					return nil, status.Error(codes.Unavailable, "all WAL routes failed")
				}}
				overload := merr.WrapErrTooManyRequests(1)
				svc := &legacyServiceClient{queryOnView: func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
					if scenario == "overload" {
						return nil, overload
					}
					select {
					case <-replanned:
						return &viewpb.QueryOnViewResponse{LegacyResults: newTestQueryChunk([]int64{1})}, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}}
				client := newLegacyClient(ViewQueryClientConfig{HedgingConfig: testHedging}, planner, svc, nil).shardClient
				defer client.Close()
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				start := time.Now()
				plan, err := client.Query(ctx, &ShardQueryRequest{VChannel: "p_1v0", Req: &internalpb.RetrieveRequest{ConsistencyLevel: commonpb.ConsistencyLevel_Bounded}, Reducer: newLegacyQueryCollector()})
				require.EqualValues(t, 2, calls.Load())
				if scenario == "overload" {
					require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
					require.Zero(t, time.Since(start))
				} else {
					require.NoError(t, err)
					require.EqualValues(t, 1, plan.ShardID.ReplicaID)
					require.Equal(t, testHedging().MinDelay, time.Since(start))
				}
			})
		})
	}
}

func TestHedgeCancellationAndInputDoNotRecordLoss(t *testing.T) {
	for _, callerCancel := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			controller := &hedgeController{config: testHedging}
			key := hedgeKey{channel: "v", op: "search"}
			var used bool
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			started := make(chan struct{})
			result := raceHedge(ctx, controller.round(key, &used), func(ctx context.Context, hedge bool) attemptResult[int] {
				if hedge {
					if callerCancel {
						cancel()
					}
					close(started)
					return attemptResult[int]{err: context.Canceled}
				}
				<-started
				return attemptResult[int]{err: merr.WrapErrParameterInvalidMsg("invalid input")}
			})
			require.True(t, used)
			if callerCancel {
				require.ErrorIs(t, result.err, context.Canceled)
			} else {
				require.True(t, isQueryInputError(result.err))
			}
			require.Nil(t, controller.bucket(key).keys[key])
		})
	}
}
