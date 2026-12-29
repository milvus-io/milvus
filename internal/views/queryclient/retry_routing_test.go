package queryclient

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func retrySearchRequest() *ShardSearchRequest {
	return &ShardSearchRequest{VChannel: "p_1v0", Req: &internalpb.SearchRequest{CollectionID: 1}, Reducer: newLegacySearchCollector()}
}

func retrySearchPlan(vc string, replica, node int64, alternative bool) *viewpb.GetQueryPlanResponse {
	id := qviews.ShardID{ReplicaID: replica, VChannel: vc}
	resp := testResponse(legacySearchPlan(id, qviews.NewQueryNode(node)))
	if alternative {
		addAlternative(resp, replica+1, node+1)
	}
	return resp
}

func TestTransientSystemFailureAvoidsOnlyImmediateReplan(t *testing.T) {
	for _, scenario := range []string{"sole", "picker_wake", "alternative", "stale_hint", "exhausted", "cancel"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				retry := NewQueryRetryContext()
				ctx, cancel := context.WithCancel(WithQueryRetryContext(t.Context(), retry))
				defer cancel()
				alternative := scenario == "alternative" || scenario == "stale_hint"
				var plans, calls int
				start := time.Now()
				planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					plans++
					require.Equal(t, plans > 1, req.PrimaryOnly)
					require.Empty(t, req.GetRoutingConstraints().GetExcludedReplicaIds())
					if plans == 2 && scenario == "stale_hint" {
						require.Equal(t, []int64{11}, req.GetRoutingConstraints().GetExcludedQueryNodeIds())
						return nil, viewerror.NewAllCandidatesExcluded()
					}
					require.Empty(t, req.GetRoutingConstraints().GetExcludedQueryNodeIds())
					resp := retrySearchPlan(vc, 1, 11, alternative && plans == 1)
					if scenario == "stale_hint" && plans == 1 {
						resp.Groups[0].Routes[1].WorkNodes = resp.Groups[0].Routes[0].WorkNodes
					}
					return resp, nil
				}}
				failure := merr.SegcoreError(int32(merr.CodeStorageTransientError), "temporary IO")
				service := &legacyServiceClient{searchOnView: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
					calls++
					if calls == 1 || scenario == "exhausted" {
						// Exercise both embedded legacy status and interceptor errors.
						if calls == 1 {
							return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Status(failure)}}, nil
						}
						return nil, viewerror.ConvertViewError("SearchOnView", viewerror.NewGRPCStatusFromError(failure).Err())
					}
					if scenario == "alternative" && calls == 2 {
						assert.Equal(t, qviews.NewQueryNode(12), node)
						return nil, viewerror.NewViewInvalidated("retired")
					}
					return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
				}}
				if scenario == "picker_wake" {
					changed := make(chan struct{})
					patch := mockey.Mock((*legacyServiceClient).UnavailableQueryNodes).Return([]int64(nil), (<-chan struct{})(changed)).Build()
					defer patch.UnPatch()
					time.AfterFunc(5*time.Millisecond, func() { close(changed) })
				}
				if scenario == "cancel" {
					time.AfterFunc(5*time.Millisecond, cancel)
				}
				client := newTestShard(4, planner, service)
				client.selector = firstReplicaSelector{}
				defer client.Close()
				_, err := client.Search(ctx, retrySearchRequest())
				require.Empty(t, retry.failedNodes)
				require.Empty(t, client.breaker.Snapshot("").GoneNodes)
				require.False(t, retry.RoutingWaitExhausted())
				require.Equal(t, defaultRoutingWait, retry.routingWaitBudget)
				require.Equal(t, calls, retry.ShardAttempts(1, "p_1v0"))
				switch scenario {
				case "cancel":
					require.ErrorIs(t, err, context.Canceled)
					require.Equal(t, 1, calls)
				case "exhausted":
					require.Equal(t, merr.Code(failure), merr.Code(err))
					require.Equal(t, 4, calls)
					require.False(t, retry.CanRetryWhole([]string{"p_1v0"}))
				case "alternative":
					require.NoError(t, err)
					require.Equal(t, 3, calls)
					require.Zero(t, time.Since(start))
				case "picker_wake":
					require.NoError(t, err)
					require.Equal(t, 5*time.Millisecond, time.Since(start))
				default:
					require.NoError(t, err)
					require.Equal(t, 2, calls)
					require.GreaterOrEqual(t, time.Since(start), 30*time.Millisecond)
					require.LessOrEqual(t, time.Since(start), 80*time.Millisecond)
				}
			})
		})
	}
}

func TestWALReplicaLagReplansShard(t *testing.T) {
	// Layer 1 returns the RO's lag error when the planning RW is overloaded.
	lag := viewerror.ConvertViewError("SearchOnView", viewerror.NewGRPCStatusFromError(
		viewerror.NewNotPrimaryError("ro wal phase2 scope wait timed out")).Err())
	require.Equal(t, queryNodeFailure, classifyQueryError(lag))
	retry := NewQueryRetryContext()
	ctx := WithQueryRetryContext(t.Context(), retry)
	var plans, calls int
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plans++
		require.Equal(t, plans > 1, req.PrimaryOnly)
		require.Empty(t, req.GetRoutingConstraints().GetExcludedReplicaIds())
		resp := retrySearchPlan(vc, 1, 11, false)
		resp.Groups[0].Routes[0].WorkNodes[0].Node = &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}
		return resp, nil
	}}
	service := &legacyServiceClient{searchOnView: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		assert.Equal(t, qviews.NodeTypeStreamingNode, node.NodeType())
		calls++
		if calls == 1 {
			return nil, lag
		}
		return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
	}}
	client := newTestShard(4, planner, service)
	client.selector = firstReplicaSelector{}
	defer client.Close()
	_, err := client.Search(ctx, retrySearchRequest())
	require.NoError(t, err)
	require.Equal(t, 2, plans)
	require.Equal(t, 2, calls)
	require.Equal(t, 2, retry.ShardAttempts(1, "p_1v0"))
	require.Empty(t, retry.failedNodes)
	require.Empty(t, retry.failedViews)
}

func TestOverloadSwitchIsLogicalAndNeverSwitchesWALOverload(t *testing.T) {
	for _, scenario := range []string{"qn", "wal", "plan", "no_budget", "no_alternative", "all_excluded"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				retry := NewQueryRetryContext()
				ctx := WithQueryRetryContext(t.Context(), retry)
				maxAttempts := 4
				if scenario == "no_budget" {
					maxAttempts = 1
				}
				start := time.Now()
				walOverload := wal.MarkGroupOverload(merr.ErrServiceTooManyRequests)
				original := merr.WrapErrTooManyRequests(100, "first replica")
				var plans, calls int
				planner := &legacyPlanClient{planWithOptions: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest, opts wal.PlanOptions) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error) {
					plans++
					if scenario == "plan" {
						return nil, nil, walOverload
					}
					require.False(t, opts.FailFast)
					require.Empty(t, req.GetRoutingConstraints().GetExcludedReplicaIds())
					require.Equal(t, plans > 1, req.PrimaryOnly)
					return retrySearchPlan(vc, int64(plans), int64(plans+10), scenario != "no_alternative"), nil, nil
				}}
				mockPlanResult(t, planner)
				service := &legacyServiceClient{searchOnView: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
					calls++
					if scenario == "wal" {
						return nil, walOverload
					}
					if scenario == "all_excluded" {
						retry.excludeNode(12, routing.LocalNodeExclusion{Until: time.Now().Add(time.Minute)})
					}
					if calls == 2 {
						return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
					}
					return nil, original
				}}
				client := newTestShard(maxAttempts, planner, service)
				client.selector = firstReplicaSelector{}
				defer client.Close()
				_, err := client.Search(ctx, retrySearchRequest())
				switch scenario {
				case "qn":
					require.NoError(t, err)
					require.Equal(t, 2, retry.ShardAttempts(1, "p_1v0"))
					require.True(t, retry.TryBeginWholeRetry(1, []string{"p_1v0"}))
					_, err = client.Search(ctx, retrySearchRequest())
					require.ErrorIs(t, err, original)
					require.Equal(t, 2, plans, "a new physical replica does not reset overloadSwitched")
					require.Equal(t, 3, calls)
				case "plan", "wal":
					require.True(t, wal.IsGroupOverload(err))
					require.Equal(t, 1, plans)
				case "all_excluded":
					require.ErrorIs(t, err, original)
					require.Equal(t, 1, plans)
					require.Equal(t, 1, retry.ShardAttempts(1, "p_1v0"))
					require.Equal(t, 1, calls)
				default:
					require.ErrorIs(t, err, original)
					require.Equal(t, 1, plans)
				}
				require.Zero(t, time.Since(start))
				if scenario == "all_excluded" {
					require.Len(t, retry.failedNodes, 1)
				} else {
					require.Empty(t, retry.failedNodes)
				}
				require.Empty(t, retry.failedViews)
				require.Empty(t, client.breaker.Snapshot("").GoneNodes)
			})
		})
	}
}

func TestTierTwoRechecksPhaseOneResult(t *testing.T) {
	retry := NewQueryRetryContext()
	ctx := WithQueryRetryContext(t.Context(), retry)
	breaker := NewCircuitBreaker(CircuitBreakerConfig{})
	var plans int
	client := newTestShard(1, &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plans++
		if plans == 1 {
			// A concurrent shard observed this failure while our plan was in flight.
			observeWorkerFailure(ctx, breaker, nil, qviews.NewQueryNode(11), breakerTestKey("other", 2, 1, 1), time.Now(), status.Error(codes.Unavailable, "disconnected"))
			return retrySearchPlan(vc, 1, 11, false), nil
		}
		require.Equal(t, []int64{11}, req.GetRoutingConstraints().GetExcludedQueryNodeIds())
		return retrySearchPlan(vc, 2, 12, false), nil
	}}, &legacyServiceClient{searchOnView: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		assert.Equal(t, qviews.NewQueryNode(12), node)
		return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
	}})
	client.breaker = breaker
	client.selector = firstReplicaSelector{}
	defer client.Close()
	_, err := client.Search(ctx, retrySearchRequest())
	require.NoError(t, err)
	require.Equal(t, 2, plans)
	require.Equal(t, 1, retry.ShardAttempts(1, "p_1v0"))
}

func TestConcurrentTransientWorkersSoftAvoidedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		retry := NewQueryRetryContext()
		ctx := WithQueryRetryContext(t.Context(), retry)
		var plans int
		planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plans++
			switch plans {
			case 1:
				resp := retrySearchPlan(vc, 1, 11, true)
				resp.Groups[0].Routes[0].WorkNodes = append(resp.Groups[0].Routes[0].WorkNodes, retrySearchPlan(vc, 1, 12, true).Groups[0].Routes[0].WorkNodes[0])
				return resp, nil
			case 2:
				require.ElementsMatch(t, []int64{11, 12}, req.GetRoutingConstraints().GetExcludedQueryNodeIds())
				return retrySearchPlan(vc, 2, 13, false), nil
			default:
				require.Empty(t, req.GetRoutingConstraints().GetExcludedQueryNodeIds())
				return retrySearchPlan(vc, 3, 14, false), nil
			}
		}}
		service := &legacyServiceClient{searchOnView: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			switch node.(qviews.QueryNode).ID {
			case 11, 12:
				return nil, merr.ErrServiceUnavailable
			case 13:
				return nil, viewerror.NewViewInvalidated("retired")
			default:
				return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
			}
		}}
		client := newTestShard(4, planner, service)
		client.selector = firstReplicaSelector{}
		defer client.Close()
		start := time.Now()
		_, err := client.Search(ctx, retrySearchRequest())
		require.NoError(t, err)
		require.Zero(t, time.Since(start))
		require.Equal(t, 3, plans)
		require.Empty(t, retry.failedNodes)
		require.Empty(t, client.breaker.Snapshot("").GoneNodes)
	})
}

func TestMixedDisconnectAndTransientReplansImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewQueryRetryContext()
		ctx := WithQueryRetryContext(t.Context(), r)
		var plans int
		planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plans++
			if plans == 1 {
				resp := retrySearchPlan(vc, 1, 11, false)
				resp.Groups[0].Routes[0].WorkNodes = append(resp.Groups[0].Routes[0].WorkNodes, retrySearchPlan(vc, 1, 12, false).Groups[0].Routes[0].WorkNodes[0])
				return resp, nil
			}
			require.Equal(t, []int64{12}, req.GetRoutingConstraints().GetExcludedQueryNodeIds())
			return retrySearchPlan(vc, 1, 13, false), nil
		}}
		service := &legacyServiceClient{searchOnView: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			switch node.(qviews.QueryNode).ID {
			case 11:
				return nil, merr.ErrServiceUnavailable
			case 12:
				return nil, status.Error(codes.Unavailable, "disconnected")
			default:
				return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
			}
		}}
		client := newTestShard(4, planner, service)
		client.selector = firstReplicaSelector{}
		defer client.Close()
		start := time.Now()
		_, err := client.Search(ctx, retrySearchRequest())
		require.NoError(t, err)
		require.Equal(t, 2, plans)
		require.Zero(t, time.Since(start), "a sibling Q4 cannot delay the selected Q2 replan")
	})
}

func addAlternative(resp *viewpb.GetQueryPlanResponse, id, node int64) {
	g := resp.Groups[0]
	g.Routes = append(g.Routes, &viewpb.ReplicaRoute{ReplicaId: id, QueryVersion: 2, WorkNodes: []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: node}}}}})
}

// Choose the first eligible replica deterministically in scripted failure tests.
type firstReplicaSelector struct{}

func (firstReplicaSelector) Select(ctx context.Context, p *routing.ResolvedPlan, f routing.RouteFilter) (routing.SelectionResult, bool) {
	byID := map[int64][]*routing.CandidateRoute{}
	var ids []int64
	for _, r := range p.Routes {
		if f.Eligible(r) {
			id := r.ShardID.ReplicaID
			if len(byID[id]) == 0 {
				ids = append(ids, id)
			}
			byID[id] = append(byID[id], r)
		}
	}
	if len(ids) == 0 {
		return routing.SelectionResult{}, false
	}
	result, ok := (routing.RandomSelector{}).Select(ctx, &routing.ResolvedPlan{Routes: byID[ids[0]]}, f)
	result.HasDifferentReplica = len(ids) > 1
	return result, ok
}
