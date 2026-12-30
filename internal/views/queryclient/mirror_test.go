package queryclient

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func mirroredTestPlan(shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) *viewpb.GetQueryPlanResponse {
	plan := newTestSearchQueryPlan(shard, &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 99})
	if req.GetLegacyRetrieveRequest() != nil {
		plan.Request = &viewpb.QueryPlanGroup_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.CloneOf(req.GetLegacyRetrieveRequest())}
	}
	plan.Version.QueryVersion = 1
	resp := testResponse(plan)
	g := resp.Groups[0]
	g.ExecutionSummary = &viewpb.ExecutionSummary{GlobalOptimizer: &viewpb.GlobalOptimizerExecutionSummary{Flags: 2}}
	shadow := proto.CloneOf(g.Routes[0])
	shadow.QueryVersion = 2
	shadow.WorkNodes[0].GetQueryNode().NodeId = 12
	shadow.Dispatch = &viewpb.RouteDispatch{Mirror: true}
	g.Routes = append(g.Routes, shadow)
	return resp
}

func onlyTarget(resp *viewpb.GetQueryPlanResponse) *viewpb.GetQueryPlanResponse {
	g := resp.Groups[0]
	g.Routes = g.Routes[1:]
	g.Routes[0].Dispatch = nil
	return resp
}

func collected[T any](obj *T) func() bool {
	ref := weak.Make(obj)
	return func() bool { return ref.Value() == nil }
}

func TestMirrorWarmupReleasesForeground(t *testing.T) {
	for _, op := range []string{"search", "query"} {
		t.Run(op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					shard := qviews.ShardID{VChannel: vc, ReplicaID: 1}
					resp := mirroredTestPlan(shard, req)
					resp.Groups[0].Routes[1].Dispatch.WarmupTimeoutMs = 5000
					target := resp.Groups[0].Routes[1]
					for _, id := range []int64{13, 14} {
						worker := proto.CloneOf(target.WorkNodes[0])
						worker.GetQueryNode().NodeId = id
						target.WorkNodes = append(target.WorkNodes, worker)
					}
					return resp, nil
				}}
				returnLate, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
				defer close(release)
				var buffered, late func() bool
				wait := func(ctx context.Context, node qviews.WorkNode, released func() bool) {
					switch node.(qviews.QueryNode).ID {
					case 11: // Let the first mirror response reach the buffer before the primary wins.
						synctest.Wait()
					case 12:
						buffered = released
					case 13:
						<-returnLate
						late = released
					case 14: // Keep the mirror alive through the GC check.
						select {
						case <-ctx.Done():
						case <-release:
						}
						close(finished)
					}
				}
				service := &legacyServiceClient{
					searchOnView: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
						resp := &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}
						wait(ctx, node, collected(resp))
						return resp, nil
					},
					queryOnView: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
						resp := &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Success()}}
						wait(ctx, node, collected(resp))
						return resp, nil
					},
				}
				client := newTestShard(2, planner, service)
				// Drop every foreground reference while the mirror RPC is still blocked.
				released := func() []func() bool {
					if op == "search" {
						collector := newLegacySearchCollector()
						other := &internalpb.SearchResults{}
						collector.results["other"] = []*internalpb.SearchResults{other}
						req := &ShardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{}, Reducer: collector}
						plan, err := client.Search(t.Context(), req)
						require.NoError(t, err)
						winner := collector.results[plan.ShardID.String()]
						require.Len(t, winner, 1)
						return []func() bool{collected(req), collected(req.Req), collected(collector), collected(other), collected(winner[0])}
					}
					collector := newLegacyQueryCollector()
					other := &internalpb.RetrieveResults{}
					collector.results["other"] = []*internalpb.RetrieveResults{other}
					req := &ShardQueryRequest{VChannel: "channel", Req: &internalpb.RetrieveRequest{CollectQueryReadUsage: true}, Reducer: collector}
					plan, err := client.Query(t.Context(), req)
					require.NoError(t, err)
					winner := collector.results[plan.ShardID.String()]
					require.Len(t, winner, 1, "metered empty results must reach the reducer")
					return []func() bool{collected(req), collected(req.Req), collected(collector), collected(other), collected(winner[0])}
				}()
				close(returnLate)
				synctest.Wait()
				require.NotNil(t, buffered)
				require.NotNil(t, late)
				runtime.GC()
				require.True(t, buffered(), "mirror retained a buffered response")
				require.True(t, late(), "mirror retained a late response")
				for i, name := range []string{"shard request", "input", "reducer", "other shard", "winner"} {
					require.True(t, released[i](), "mirror retained %s", name)
				}
				select {
				case <-finished:
					t.Fatal("mirror stopped before the reachability check")
				default:
				}
			})
		})
	}
}

func TestMirrorBatchRace(t *testing.T) {
	paramtable.Init()
	for _, op := range []string{"search", "query"} {
		for _, outcome := range []string{"source", "timeout", "no warmup", "unmarked", "target", "source failure", "target failure", "both fail", "caller cancel"} {
			t.Run(fmt.Sprintf("%s/%s", op, outcome), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					budget := 200 * time.Millisecond
					if outcome == "timeout" {
						budget += 7 * time.Second
					}
					ctx, cancel := context.WithTimeout(t.Context(), budget)
					deadline, _ := ctx.Deadline()
					defer cancel()
					var plans atomic.Int32
					planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
						shard := qviews.ShardID{VChannel: vc, ReplicaID: 1}
						n := plans.Add(1)
						resp := mirroredTestPlan(shard, req)
						resp.Groups[0].Routes[1].Dispatch.WarmupTimeoutMs = 2500
						if outcome == "unmarked" {
							resp.Groups[0].Routes[1].Dispatch.Mirror = false
						}
						if outcome == "no warmup" {
							resp.Groups[0].Routes[1].Dispatch.WarmupTimeoutMs = 0
						}
						if n > 1 {
							if !req.PrimaryOnly {
								t.Error("retry should bypass handoff")
							}
							resp.Groups[0].Routes = resp.Groups[0].Routes[:1]
							resp.Groups[0].Routes[0].QueryVersion = 3
							resp.Groups[0].Routes[0].WorkNodes[0].GetQueryNode().NodeId = 13
						}
						return resp, nil
					}}
					release := []chan error{nil, make(chan error, 1), make(chan error, 1)}
					finished := []chan error{nil, make(chan error, 1), make(chan error, 1)}
					var calls atomic.Int32
					run := func(ctx context.Context, version int64) error {
						calls.Add(1)
						if version == 3 {
							return nil
						}
						if got := contextutil.QueryQueueDeadline(ctx); !got.Equal(deadline) {
							t.Errorf("worker %d queue deadline %v, want %v", version, got, deadline)
						}
						var err error
						select {
						case err = <-release[version]:
						case <-ctx.Done():
							err = ctx.Err()
						}
						finished[version] <- err
						return err
					}
					service := &legacyServiceClient{
						searchOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
							v := req.Version.QueryVersion
							return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success(), NumQueries: v}}, run(ctx, v)
						},
						queryOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
							v := req.Version.QueryVersion
							return &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Success(), AllRetrieveCount: v}}, run(ctx, v)
						},
					}
					client := newTestShard(2, planner, service)
					search, query := newLegacySearchCollector(), newLegacyQueryCollector()
					var retained *ShardPlan
					var err error
					returned := make(chan struct{})
					go func() {
						defer close(returned)
						if op == "search" {
							retained, err = client.Search(ctx, &ShardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{}, Reducer: search})
						} else {
							retained, err = client.Query(ctx, &ShardQueryRequest{VChannel: "channel", Req: &internalpb.RetrieveRequest{}, Reducer: query})
						}
					}()
					synctest.Wait()
					if outcome == "unmarked" {
						require.EqualValues(t, 1, calls.Load())
					} else {
						require.EqualValues(t, 2, calls.Load())
					}
					if outcome == "timeout" {
						// While still racing, B retains the caller's full execution budget.
						time.Sleep(7 * time.Second)
						synctest.Wait()
						require.Empty(t, finished[2])
					}
					failure := status.Error(codes.Unavailable, "worker unavailable")
					want := int64(1)
					switch outcome {
					case "source", "timeout", "no warmup", "unmarked":
						release[1] <- nil
					case "target":
						want = 2
						release[2] <- nil
					case "source failure", "target failure", "both fail":
						first := 1
						if outcome == "target failure" {
							first = 2
						}
						release[first] <- failure
						synctest.Wait()
						select {
						case <-returned:
							t.Fatal("returned before sibling completed")
						default:
						}
						want = int64(3 - first)
						if outcome == "both fail" {
							release[3-first] <- failure
							want = 3
						} else {
							release[3-first] <- nil
						}
					case "caller cancel":
						cancel()
					}
					<-returned
					// Cancel the original request immediately after it returns, as a Proxy caller would.
					cancel()
					synctest.Wait()
					if outcome == "caller cancel" {
						require.ErrorIs(t, err, context.Canceled)
						for i := 1; i <= 2; i++ {
							require.ErrorIs(t, <-finished[i], context.Canceled)
						}
						return
					}
					require.NoError(t, err)
					require.Equal(t, want, retained.Version.QueryVersion)
					if want == 2 {
						require.EqualValues(t, 2, retained.ExecutionSummary.GetGlobalOptimizer().GetFlags())
						require.EqualValues(t, 12, retained.Selections[0].GetQueryNode().GetNodeId())
					}
					id := retained.ShardID.String()
					if op == "search" {
						require.Len(t, search.results[id], 1)
						require.Equal(t, want, search.results[id][0].NumQueries)
					} else {
						require.Len(t, query.results[id], 1)
						require.Equal(t, want, query.results[id][0].AllRetrieveCount)
					}
					if outcome == "both fail" {
						require.EqualValues(t, 2, plans.Load())
					} else {
						require.EqualValues(t, 1, plans.Load())
					}
					switch outcome {
					case "source", "timeout":
						time.Sleep(2499 * time.Millisecond)
						synctest.Wait()
						select {
						case <-finished[2]:
							t.Fatal("target stopped before warmup deadline")
						default:
						}
						if outcome == "source" {
							release[2] <- nil
							require.NoError(t, <-finished[2])
						} else {
							time.Sleep(time.Millisecond)
							require.ErrorIs(t, <-finished[2], context.Canceled)
						}
					case "no warmup":
						require.ErrorIs(t, <-finished[2], context.Canceled)
					case "target":
						require.ErrorIs(t, <-finished[1], context.Canceled)
					}
				})
			})
		}
	}
}

func mirrorTestShard(resp *viewpb.GetQueryPlanResponse) *plannedShard {
	plan, err := routing.ParsePlan(&viewpb.GetQueryPlanRequest{Vchannel: "channel", Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{}}}, resp, nil)
	if err != nil {
		panic(err)
	}
	primary := prepareRoute(plan.Routes[0], dispatchOptions{})
	primary.mirror = plan.Routes[1]
	primary.warmupTimeoutMs = primary.mirror.Dispatch.WarmupTimeoutMs
	return primary
}

func TestMirrorDualFailureArbitration(t *testing.T) {
	overload := merr.ErrServiceTooManyRequests
	disconnected := status.Error(codes.Unavailable, "disconnected")
	wal := wal.MarkGroupOverload(overload)
	for _, tc := range []struct {
		name           string
		source, target error
		want           queryErrorClass
		switchReplica  bool
	}{
		{"qn and qn", overload, overload, queryOK, true},
		{"qn and wal", overload, wal, queryWALOverload, false},
		{"wal and qn", wal, overload, queryWALOverload, false},
		{"qn and unavailable", overload, disconnected, queryQNOverload, false},
		{"unavailable and qn", disconnected, overload, queryQNOverload, false},
		{"qn and terminal", overload, merr.WrapErrParameterInvalidMsg("dimension"), queryTerminal, false},
		{"wal and unavailable", wal, disconnected, queryWALOverload, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			retry := NewQueryRetryContext()
			ctx := WithQueryRetryContext(t.Context(), retry)
			var plans int
			source := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
				plans++
				if plans == 1 {
					resp := mirroredTestPlan(qviews.ShardID{ReplicaID: 1, VChannel: vc}, req)
					addAlternative(resp, 2, 13)
					return resp, nil
				}
				t.Fatal("unexpected second phase 1 call")
				return nil, nil
			}}
			service := &legacyServiceClient{searchOnView: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
				switch node.(qviews.QueryNode).ID {
				case 11:
					return nil, tc.source
				case 12:
					return nil, tc.target
				default:
					return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
				}
			}}
			client := newTestShard(2, source, service)
			client.selector = firstReplicaSelector{}
			defer client.Close()
			_, err := client.Search(ctx, retrySearchRequest())
			require.Equal(t, tc.want, classifyQueryError(err))
			require.Equal(t, 1, plans)
			require.Equal(t, tc.switchReplica, retry.ShardAttempts(1, "p_1v0") == 2)
			if tc.source == disconnected {
				require.Contains(t, retry.failedNodes, int64(11))
			} else if tc.target == disconnected {
				require.Contains(t, retry.failedNodes, int64(12))
			} else {
				require.Empty(t, retry.failedNodes)
			}
		})
	}
}

func TestDetachedMirrorCannotPublishLateFailures(t *testing.T) {
	for _, winner := range []int64{11, 12} {
		t.Run(fmt.Sprintf("winner=%d", winner), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				retry := NewQueryRetryContext()
				ctx := WithQueryRetryContext(t.Context(), retry)
				started, release := make(chan struct{}), make(chan struct{})
				source := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					resp := mirroredTestPlan(qviews.ShardID{ReplicaID: 1, VChannel: vc}, req)
					resp.Groups[0].Routes[1].Dispatch.WarmupTimeoutMs = 1000
					return resp, nil
				}}
				service := &legacyServiceClient{searchOnView: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
					id := node.(qviews.QueryNode).ID
					if id == winner {
						<-started
						return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
					}
					close(started)
					<-release
					if id == 12 && (ctx.Err() != nil || QueryRetryContextFromContext(ctx) != nil) {
						t.Error("warmup must outlive source without retaining foreground routing state")
					}
					return nil, &viewerror.NodeSessionUnavailable{NodeID: id, Gone: true, Cause: picker.ErrSubConnNotExist}
				}}
				client := newTestShard(2, source, service)
				client.selector = firstReplicaSelector{}
				defer client.Close()
				_, err := client.Search(ctx, retrySearchRequest())
				require.NoError(t, err)
				require.True(t, retry.TryBeginWholeRetry(1, []string{"p_1v0"}))
				close(release)
				synctest.Wait()
				require.False(t, retry.WorkerAttributedFailure())
				require.Empty(t, retry.failedNodes)
				require.Empty(t, client.breaker.Snapshot("").GoneNodes)
			})
		})
	}
}

func TestDeadMirrorWorkerRunsOnlyPrimary(t *testing.T) {
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		require.Contains(t, req.GetRoutingConstraints().GetExcludedQueryNodeIds(), int64(12))
		return mirroredTestPlan(qviews.ShardID{ReplicaID: 1, VChannel: vc}, req), nil
	}}
	service := &legacyServiceClient{searchOnView: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		require.EqualValues(t, 11, node.(qviews.QueryNode).ID)
		return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
	}}
	client := newTestShard(1, planner, service)
	client.breaker.ExcludeGoneNode(12, nil, time.Now())
	plan, err := client.Search(t.Context(), &ShardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{}, Reducer: newLegacySearchCollector()})
	require.NoError(t, err)
	require.EqualValues(t, 1, plan.Version.QueryVersion)
}

func TestFailedMirrorAtMaximumWaitsForSessionRevision(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		changed := make(chan struct{})
		var planned atomic.Int32
		planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			shard := qviews.ShardID{VChannel: vc, ReplicaID: 1}
			if len(req.GetRoutingConstraints().GetExcludedQueryNodeIds()) != 0 {
				require.ElementsMatch(t, []int64{11, 12}, req.GetRoutingConstraints().GetExcludedQueryNodeIds())
				return nil, viewerror.NewAllCandidatesExcluded()
			}
			planned.Add(1)
			resp := mirroredTestPlan(shard, req)
			if req.PrimaryOnly {
				onlyTarget(resp)
			}
			return resp, nil
		}}
		var calls atomic.Int32
		service := &legacyServiceClient{searchOnView: func(_ context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			calls.Add(1)
			select {
			case <-changed:
				return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
			default:
			}
			return nil, &viewerror.NodeSessionUnavailable{Cause: viewerror.ConvertViewError("SearchOnView", picker.ErrSubConnNotExist), Changed: changed}
		}}
		client := newTestShard(2, planner, service)
		result := make(chan error, 1)
		go func() {
			_, err := client.Search(t.Context(), &ShardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{}, Reducer: newLegacySearchCollector()})
			result <- err
		}()
		synctest.Wait()
		time.Sleep(2 * shardRetryInterval)
		synctest.Wait()
		require.EqualValues(t, 1, planned.Load(), "both available versions already failed")
		require.EqualValues(t, 2, calls.Load())
		close(changed)
		require.NoError(t, <-result)
		require.EqualValues(t, 2, planned.Load())
		require.EqualValues(t, 3, calls.Load())
	})
}

func TestMirrorMixedSessionFailures(t *testing.T) {
	paramtable.Init()
	for _, missing := range []int64{11, 12} {
		for _, first := range []int64{11, 12} {
			t.Run(fmt.Sprintf("missing=%d/first=%d", missing, first), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					changed := make(chan struct{})
					gate := make(chan struct{})
					var plans, calls atomic.Int32
					planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
						shard := qviews.ShardID{VChannel: vc, ReplicaID: 1}
						if qviews.NewQueryRoutingExclusions(shard.VChannel, req.RoutingConstraints).ExcludesNode(12) {
							return nil, viewerror.NewAllCandidatesExcluded()
						}
						n := plans.Add(1)
						resp := mirroredTestPlan(shard, req)
						if req.PrimaryOnly != (n > 1) {
							t.Errorf("plan %d bypass=%t", n, req.PrimaryOnly)
						}
						if n > 1 {
							return onlyTarget(resp), nil
						}
						return resp, nil
					}}
					client := newTestShard(2, planner, &legacyServiceClient{searchOnView: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
						id := node.(qviews.QueryNode).ID
						if calls.Add(1) > 2 {
							if id != 12 {
								t.Errorf("retried worker %d", id)
							}
							return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
						}
						if id != first {
							<-gate
						}
						if id == missing {
							return nil, &viewerror.NodeSessionUnavailable{Cause: viewerror.ConvertViewError("SearchOnView", picker.ErrSubConnNotExist), Changed: changed}
						}
						return nil, &viewerror.NodeSessionUnavailable{Cause: status.Error(codes.Unavailable, "transient worker failure"), Changed: changed}
					}})
					done := make(chan error, 1)
					go func() {
						_, err := client.Search(t.Context(), &ShardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{}, Reducer: newLegacySearchCollector()})
						done <- err
					}()
					synctest.Wait()
					close(gate)
					synctest.Wait()
					time.Sleep(2 * shardRetryInterval)
					synctest.Wait()
					require.EqualValues(t, 1, plans.Load())
					require.Empty(t, done)
					close(changed)
					require.NoError(t, <-done)
					require.EqualValues(t, 2, plans.Load())
					require.EqualValues(t, 3, calls.Load())
				})
			})
		}
	}
}

func TestMirrorOverloadSequentialFailover(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		var active atomic.Int32
		started := make(chan int64, 4)
		release := make(chan struct{})
		planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			shard := qviews.ShardID{VChannel: vc, ReplicaID: 1}
			require.Zero(t, active.Load())
			resp := mirroredTestPlan(shard, req)
			addAlternative(resp, 2, 13)
			return resp, nil
		}}
		client := newTestShard(2, planner, &legacyServiceClient{searchOnView: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			active.Add(1)
			defer active.Add(-1)
			id := req.ShardId.ReplicaId
			started <- id
			if id == 1 {
				<-release
				return nil, merr.WrapErrTooManyRequests(1, "full queue")
			}
			return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
		}})
		client.selector = firstReplicaSelector{}
		done := make(chan error, 1)
		go func() {
			_, err := client.Search(t.Context(), &ShardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{}, Reducer: newLegacySearchCollector()})
			done <- err
		}()
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 2, active.Load())
		require.Len(t, started, 2)
		require.EqualValues(t, 1, <-started)
		require.EqualValues(t, 1, <-started)
		close(release)
		require.NoError(t, <-done)
		require.Len(t, started, 1)
		require.EqualValues(t, 2, <-started)
	})
}

func TestMirrorBackgroundFanoutDropsForegroundBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		resp := mirroredTestPlan(qviews.ShardID{ReplicaID: 1, VChannel: "channel"}, &viewpb.GetQueryPlanRequest{})
		resp.Groups[0].Routes[1].Dispatch.WarmupTimeoutMs = 1000
		filterStarted, finishFilter := make(chan struct{}), make(chan struct{})
		ann := make(chan time.Time, 1)
		client := &shardExecutor{}
		primary := mirrorTestShard(resp)
		primary.opts = dispatchOptions{observation: &dispatchObservation{collectionID: 1}, scope: qnScope{1, time.Second}}
		result := raceMirror(ctx, client, primary, func(ctx context.Context, branch *plannedShard, _ *batchResponses[int]) error {
			if !branch.opts.clonePayload || branch.opts.scope != primary.opts.scope {
				t.Error("both branches must clone payloads and retain the QN scope")
			}
			if branch.plan.Version.QueryVersion == 2 {
				if branch.opts.observation != nil || branch.opts.mirrorDeadline == nil || branch.opts.mirrorDeadline.Load() == nil {
					t.Error("mirror must inherit the foreground deadline without the routing attempt")
				}
				close(filterStarted)
				<-finishFilter
			}
			return client.dispatch(branch.opts).fanOutToWorkNodes(ctx, branch.plan.WorkNodes, branch.response, branch.plan.ShardID, func(ctx context.Context, _ qviews.WorkNode, plan *executionPlan, _ qviews.ShardID) error {
				if plan.Version.QueryVersion == 1 {
					<-filterStarted
				} else {
					ann <- contextutil.QueryQueueDeadline(ctx)
				}
				return ctx.Err()
			})
		})
		require.NoError(t, result.err)
		<-ctx.Done()
		close(finishFilter)
		synctest.Wait()
		require.Len(t, ann, 1)
		require.True(t, (<-ann).IsZero())
	})
}

func TestMirrorSharedMissingWorkerBlocksMaximum(t *testing.T) {
	changed := make(chan struct{})
	resp := mirroredTestPlan(qviews.ShardID{ReplicaID: 1, VChannel: "channel"}, &viewpb.GetQueryPlanRequest{})
	target := resp.Groups[0].Routes[1]
	target.WorkNodes = append(target.WorkNodes, resp.Groups[0].Routes[0].WorkNodes[0])
	client := newTestShard(1, nil, &legacyServiceClient{})
	request := WithQueryRetryContext(t.Context(), NewQueryRetryContext())
	a := beginRoutingAttempt(request, client.breaker, "channel", nil, changed)
	observeWorkerFailure(request, client.breaker, a.newObservation(0, false), qviews.NewQueryNode(11), qviews.QueryViewKey{}, time.Now(), &viewerror.NodeSessionUnavailable{Cause: picker.ErrSubConnNotExist, Changed: changed})
	observeWorkerFailure(request, client.breaker, a.newObservation(0, false), qviews.NewQueryNode(12), qviews.QueryViewKey{}, time.Now(), status.Error(codes.Unavailable, "transient"))
	retry := beginRoutingAttempt(request, client.breaker, "channel", nil, nil)
	require.Equal(t, (<-chan struct{})(changed), retry.pickerChanged)
	require.ElementsMatch(t, []int64{11, 12}, retry.constraints.ExcludedQueryNodeIds)
	require.True(t, qviews.NewQueryRoutingExclusions("channel", retry.constraints).ExcludesRoute("channel", qviews.FromProtoDataVersion(resp.Groups[0].DataVersion), target))
	close(changed)
	retry = beginRoutingAttempt(request, client.breaker, "channel", nil, nil)
	require.False(t, qviews.NewQueryRoutingExclusions("channel", retry.constraints).ExcludesRoute("channel", qviews.FromProtoDataVersion(resp.Groups[0].DataVersion), target))
}

func TestMirrorSearchKeepsFilterResultsWithWinner(t *testing.T) {
	enableTwoStageSearch(t)
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		shard := qviews.ShardID{VChannel: vc, ReplicaID: 1}
		plan := twoStageResponse(t, shard)
		plan.GetLegacySearchRequest().PlaceholderGroup = []byte("optimized")
		plan.Version.QueryVersion = 1
		plan.WorkNodes = plan.WorkNodes[:1]
		resp := testResponse(plan)
		shadow := proto.CloneOf(resp.Groups[0].Routes[0])
		shadow.QueryVersion = 2
		shadow.Dispatch = &viewpb.RouteDispatch{Mirror: true}
		resp.Groups[0].Routes = append(resp.Groups[0].Routes, shadow)
		qviews.OmitUnchangedQueryPayloads(resp, req)
		return resp, nil
	}}
	tune := mockey.Mock(optimizers.OptimizeSearchParams).To(func(_ context.Context, req *querypb.SearchRequest, _ optimizers.QueryHook, _ int, _ bool, _ func(int64) int64, _ string) (*querypb.SearchRequest, error) {
		return req, nil
	}).Build()
	defer tune.UnPatch()
	sourceANN := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	service := &legacyServiceClient{searchOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		version := req.Version.QueryVersion
		// Each worker owns a clone, even when both branches borrowed the
		// optimized placeholder and a later ANN round still needs it.
		if string(req.LegacyReq.PlaceholderGroup) != "optimized" {
			t.Errorf("worker %d received placeholder %q", version, req.LegacyReq.PlaceholderGroup)
		}
		clear(req.LegacyReq.PlaceholderGroup)
		if got := contextutil.QueryQueueDeadline(ctx); !got.Equal(deadline) {
			t.Errorf("worker %d filter=%t queue deadline %v, want %v", version, req.ExecutionOptions.GetFilterOnly(), got, deadline)
		}
		if req.ExecutionOptions.GetFilterOnly() {
			if version == 2 {
				select {
				case <-sourceANN:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success(), SealedSegmentIDsSearched: []int64{10, 20}, FilterValidCounts: []int64{1, 2}, ScannedTotalBytes: version}}, nil
		}
		if version == 1 {
			close(sourceANN)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
	}}
	client := newTestShard(2, planner, service)
	collector := newLegacySearchCollector()
	plan, err := client.Search(ctx, &ShardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{}, Reducer: collector})
	require.NoError(t, err)
	require.EqualValues(t, 2, plan.Version.QueryVersion)
	require.Len(t, collector.results[plan.ShardID.String()], 1)
	require.EqualValues(t, 2, collector.results[plan.ShardID.String()][0].ScannedTotalBytes)
}

func TestMirrorDetachedWarmupStopsOnClientClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clientCtx, closeClient := context.WithCancel(t.Context())
		defer closeClient()
		resp := mirroredTestPlan(qviews.ShardID{ReplicaID: 1, VChannel: "channel"}, &viewpb.GetQueryPlanRequest{})
		resp.Groups[0].Routes[1].Dispatch.WarmupTimeoutMs = 10000
		started, stopped := make(chan struct{}), make(chan struct{})
		result := raceMirror(t.Context(), &shardExecutor{ctx: clientCtx}, mirrorTestShard(resp), func(ctx context.Context, branch *plannedShard, _ *batchResponses[int]) error {
			if branch.plan.Version.QueryVersion == 2 {
				close(started)
				<-ctx.Done()
				close(stopped)
				return ctx.Err()
			}
			<-started
			return nil
		})
		require.NoError(t, result.err)
		start := time.Now()
		closeClient()
		<-stopped
		require.Zero(t, time.Since(start))
	})
}
