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

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Existing reducer/MVCC tests isolate discovery while keeping explicit routing.
func setupTestReplicaRouting(t *testing.T) {
	patch := mockey.Mock((*replicaRouter).route).To(func(*replicaRouter, string) (*replicaRoute, error) {
		return &replicaRoute{changed: make(chan struct{}), snapshot: qviews.ReplicaSnapshot{Valid: true, Replicas: []qviews.Replica{{ReplicaID: 1}}}}, nil
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
}

type replicaTestSource struct{ QueryPlanClient }

func (*replicaTestSource) SubscribeReplicas(string, wal.ReplicaWatchHandler) (wal.ReplicaWatchSubscription, error) {
	panic("mockey")
}

func newTestReplicaRouter(t *testing.T) (*replicaRouter, *snview.ReplicaDirectoryForTest) {
	d := snview.NewReplicaDirectoryForTest()
	manager := d.AcquireStream(t.Context(), "p", nil)
	patch := mockey.Mock((*replicaTestSource).SubscribeReplicas).To(func(_ *replicaTestSource, vc string, h wal.ReplicaWatchHandler) (wal.ReplicaWatchSubscription, error) {
		return manager.Subscribe(t.Context(), vc, h)
	}).Build()
	r := newReplicaRouter(&replicaTestSource{})
	t.Cleanup(func() { r.Close(); manager.Close(); d.Close(); patch.UnPatch() })
	return r, d
}

func TestReplicaRouterWaitsForNonemptyAndRotates(t *testing.T) {
	r, d := newTestReplicaRouter(t)
	route, err := r.route("p_1v0")
	require.NoError(t, err)
	same, err := r.route("p_1v0")
	require.NoError(t, err)
	require.Same(t, route, same)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	_, _, err = route.nextReplica(ctx, map[qviews.Replica]bool{}, nil, testCollectionLoaded)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	version := qviews.QueryViewVersion{QueryVersion: 1}
	d.Set("p_1v0", 1, &version, false)
	d.Set("p_1v0", 2, &version, false)
	require.Eventually(t, func() bool { route.mu.Lock(); defer route.mu.Unlock(); return len(route.snapshot.Replicas) == 2 }, time.Second, time.Millisecond)
	tried := make(map[qviews.Replica]bool)
	first, _, err := route.nextReplica(t.Context(), tried, nil, testCollectionLoaded)
	require.NoError(t, err)
	tried[first] = true
	second, _, err := route.nextReplica(t.Context(), tried, nil, testCollectionLoaded)
	require.NoError(t, err)
	require.NotEqual(t, first.ReplicaID, second.ReplicaID)
	tried[second] = true
	ctx, cancel = context.WithTimeout(t.Context(), 2*replicaRetryInterval)
	_, _, err = route.nextReplica(ctx, tried, nil, testCollectionLoaded)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded, "dead candidates must not be retried on timer")
	version.QueryVersion++
	d.Set("p_1v0", first.ReplicaID, &version, false)
	ctx, cancel = context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	next, _, err := route.nextReplica(ctx, tried, nil, testCollectionLoaded)
	require.NoError(t, err)
	require.Equal(t, first.ReplicaID, next.ReplicaID)
	require.Equal(t, version, next.MaxUpViewVersion)
	r.Close()
	_, _, err = route.nextReplica(t.Context(), tried, nil, testCollectionLoaded)
	require.Error(t, err)
	_, err = r.route("p_1v0")
	require.Error(t, err)
}

func TestReplicaRouterTransientFailureRetriesWithoutDirectoryChange(t *testing.T) {
	r, d := newTestReplicaRouter(t)
	version := qviews.QueryViewVersion{QueryVersion: 1}
	d.Set("p_1v0", 1, &version, false)
	route, err := r.route("p_1v0")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	candidate, _, err := route.nextReplica(ctx, map[qviews.Replica]bool{}, nil, testCollectionLoaded)
	require.NoError(t, err)
	start := time.Now()
	next, _, err := route.nextReplica(ctx, map[qviews.Replica]bool{candidate: false}, nil, testCollectionLoaded)
	require.NoError(t, err)
	require.Equal(t, candidate, next)
	require.GreaterOrEqual(t, time.Since(start), replicaRetryInterval)
}

func TestShardFailoverRechecksDeadNodesAfterVersionChange(t *testing.T) {
	r, d := newTestReplicaRouter(t)
	version := qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1}
	d.Set("p_1v0", 1, &version, false)
	source := &fakeQueryPlanClient{}
	service := &fakeViewQueryServiceClient{}
	plans, calls := 0, 0
	planPatch := mockey.Mock((*fakeQueryPlanClient).GetQueryPlan).To(func(_ *fakeQueryPlanClient, _ context.Context, id qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plans++
		require.EqualValues(t, 1, id.ReplicaID)
		require.EqualValues(t, 123, req.GetBarrierMvcc())
		node := int64(11)
		if plans == 2 {
			next := version
			next.QueryVersion = 3
			d.Set("p_1v0", 1, &next, false)
		}
		if plans == 3 {
			node = 12
		}
		plan := newTestSearchQueryPlan(id, &viewpb.QueryPlanMVCC{GrowingTimetick: 123, TransformingTimetick: 123})
		plan.WorkNodes = []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: node}}}}
		return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
	}).Build()
	defer planPatch.UnPatch()
	rpcPatch := mockey.Mock((*fakeViewQueryServiceClient).SearchOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		calls++
		if node.(qviews.QueryNode).ID == 11 {
			next := version
			next.QueryVersion = 2
			d.Set("p_1v0", 1, &next, false)
			return nil, picker.ErrSubConnNotExist
		}
		return &viewpb.SearchOnViewResponse{}, nil
	}).Build()
	defer rpcPatch.UnPatch()
	client := newShardViewQueryClient(0, source, service)
	client.replicas = r
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := client.Search(ctx, &shardSearchRequest{VChannel: "p_1v0", Req: &internalpb.SearchRequest{}, BarrierMVCC: 123, Reducer: fakeSearchResultReducer{}})
	require.NoError(t, err)
	require.Equal(t, 3, plans)
	require.Equal(t, 2, calls, "new maximum with same dead worker must not dispatch")
}

func TestShardFailoverTriesHealthyReplica(t *testing.T) {
	for _, failure := range []error{picker.ErrSubConnNotExist, picker.ErrSubConnNotReady} {
		t.Run(failure.Error(), func(t *testing.T) {
			r, d := newTestReplicaRouter(t)
			version := qviews.QueryViewVersion{QueryVersion: 1}
			d.Set("p_1v0", 1, &version, false)
			d.Set("p_1v0", 2, &version, false)
			route, err := r.route("p_1v0")
			require.NoError(t, err)
			require.Eventually(t, func() bool { route.mu.Lock(); defer route.mu.Unlock(); return len(route.snapshot.Replicas) == 2 }, time.Second, time.Millisecond)
			source := &fakeQueryPlanClient{}
			service := &fakeViewQueryServiceClient{}
			var selected []int64
			planPatch := mockey.Mock((*fakeQueryPlanClient).GetQueryPlan).To(func(_ *fakeQueryPlanClient, _ context.Context, id qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
				selected = append(selected, id.ReplicaID)
				plan := newTestSearchQueryPlan(id, &viewpb.QueryPlanMVCC{})
				plan.WorkNodes = []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: id.ReplicaID + 10}}}}
				return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
			}).Build()
			defer planPatch.UnPatch()
			rpcPatch := mockey.Mock((*fakeViewQueryServiceClient).SearchOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
				if node.(qviews.QueryNode).ID == 11 {
					return nil, failure
				}
				return &viewpb.SearchOnViewResponse{}, nil
			}).Build()
			defer rpcPatch.UnPatch()
			client := newShardViewQueryClient(1, source, service)
			client.replicas = r
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			plan, err := client.Search(ctx, &shardSearchRequest{VChannel: "p_1v0", Req: &internalpb.SearchRequest{}, Reducer: fakeSearchResultReducer{}})
			require.NoError(t, err)
			require.EqualValues(t, 2, plan.ShardID.ReplicaID)
			require.Equal(t, []int64{1, 2}, selected)
		})
	}
}

func TestShardRetriesOlderHandoffViewWithoutDirectoryChange(t *testing.T) {
	for _, recoverTarget := range []bool{false, true} {
		name := "exhausted"
		if recoverTarget {
			name = "healthy target"
		}
		t.Run(name, func(t *testing.T) {
			r, d := newTestReplicaRouter(t)
			latest := qviews.QueryViewVersion{QueryVersion: 2}
			d.Set("p_1v0", 1, &latest, false)
			source := &fakeQueryPlanClient{}
			plans, dispatches := 0, 0
			patch := mockey.Mock((*fakeQueryPlanClient).GetQueryPlan).To(func(_ *fakeQueryPlanClient, _ context.Context, id qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
				plans++
				require.EqualValues(t, 123, req.GetBarrierMvcc())
				require.Equal(t, plans > 1, req.GetBypassHandoff())
				plan := newTestSearchQueryPlan(id, &viewpb.QueryPlanMVCC{GrowingTimetick: 123, TransformingTimetick: 123})
				plan.Version = &viewpb.QueryViewVersion{QueryVersion: 1}
				if recoverTarget && req.GetBypassHandoff() {
					plan.Version = latest.IntoProto()
					plan.WorkNodes[0].GetQueryNode().NodeId = 12
				}
				return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
			}).Build()
			defer patch.UnPatch()
			client := newShardViewQueryClient(3, source, nil)
			client.replicas = r
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			plan, err := client.executeShard(ctx, "p_1v0", &shardExecParams{
				barrierMVCC: 123,
				buildPlanReq: func(id qviews.ShardID) *viewpb.GetQueryPlanRequest {
					return &viewpb.GetQueryPlanRequest{ShardId: id.IntoProto()}
				},
				dispatchNode: func(_ context.Context, node qviews.WorkNode, _ *viewpb.QueryPlan, _ qviews.ShardID) error {
					dispatches++
					if node.(qviews.QueryNode).ID == 11 {
						return picker.ErrSubConnNotExist
					}
					return nil
				},
				resetShard: func(qviews.ShardID) {},
			})
			if recoverTarget {
				require.Equal(t, 2, plans, "retry selects the target without waiting for a directory update")
				require.NoError(t, err)
				require.Equal(t, latest, qviews.FromProtoQueryViewVersion(plan.Version))
				require.Equal(t, 2, dispatches, "known dead source must not be dispatched again")
			} else {
				require.Equal(t, 3, plans, "older SNs may ignore bypass_handoff; the budget still bounds retries")
				require.ErrorIs(t, err, picker.ErrSubConnNotExist, "return the cause within the attempt budget, not the caller deadline")
				require.Equal(t, 1, dispatches)
			}
		})
	}
}

func TestShardReconsidersMissingSessionOnResolverUpdate(t *testing.T) {
	r, d := newTestReplicaRouter(t)
	version := qviews.QueryViewVersion{QueryVersion: 1}
	d.Set("p_1v0", 1, &version, false)
	source := &fakeQueryPlanClient{}
	service := &fakeViewQueryServiceClient{}
	changed := make(chan struct{})
	calls := 0
	planPatch := mockey.Mock((*fakeQueryPlanClient).GetQueryPlan).To(func(_ *fakeQueryPlanClient, _ context.Context, id qviews.ShardID, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plan := newTestSearchQueryPlan(id, &viewpb.QueryPlanMVCC{})
		plan.WorkNodes = []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 11}}}}
		return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
	}).Build()
	defer planPatch.UnPatch()
	rpcPatch := mockey.Mock((*fakeViewQueryServiceClient).SearchOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		calls++
		if calls == 1 {
			// The directory caught up before the failed RPC returned. No View update.
			close(changed)
			return nil, &viewerror.NodeSessionUnavailable{Cause: viewerror.ConvertViewError("SearchOnView", picker.ErrSubConnNotExist), Changed: changed}
		}
		return &viewpb.SearchOnViewResponse{}, nil
	}).Build()
	defer rpcPatch.UnPatch()
	client := newShardViewQueryClient(0, source, service)
	client.replicas = r
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := client.Search(ctx, &shardSearchRequest{VChannel: "p_1v0", Req: &internalpb.SearchRequest{}, Reducer: fakeSearchResultReducer{}})
	require.NoError(t, err)
	require.Equal(t, 2, calls)
}

func TestReplicaRouterRejectsInvalidSubscriptionAndCancelsBackoff(t *testing.T) {
	r, d := newTestReplicaRouter(t)
	_, err := r.route("")
	require.Error(t, err)
	require.Empty(t, r.channels)
	version := qviews.QueryViewVersion{QueryVersion: 1}
	d.Set("p_1v0", 1, &version, false)
	route, err := r.route("p_1v0")
	require.NoError(t, err)
	candidate, _, err := route.nextReplica(t.Context(), map[qviews.Replica]bool{}, nil, testCollectionLoaded)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	_, _, err = route.nextReplica(ctx, map[qviews.Replica]bool{candidate: false}, nil, testCollectionLoaded)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	ctx, cancel = context.WithCancel(t.Context())
	cancel()
	_, _, err = route.nextReplica(ctx, map[qviews.Replica]bool{}, nil, testCollectionLoaded)
	require.ErrorIs(t, err, context.Canceled, "cached replicas cannot bypass caller cancellation")
}

func TestShardExhaustedAttemptsPreserveTransportError(t *testing.T) {
	setupTestReplicaRouting(t)
	id := qviews.ShardID{ReplicaID: 1, VChannel: "p_1v0"}
	plan := newTestSearchQueryPlan(id, &viewpb.QueryPlanMVCC{})
	plan.WorkNodes = []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 11}}}}
	source := &fakeQueryPlanClient{plan: plan}
	service := &fakeViewQueryServiceClient{}
	patch := mockey.Mock((*fakeViewQueryServiceClient).SearchOnView).Return(nil, picker.ErrSubConnNotReady).Build()
	defer patch.UnPatch()
	client := newShardViewQueryClient(1, source, service)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := client.Search(ctx, &shardSearchRequest{VChannel: id.VChannel, Req: &internalpb.SearchRequest{}, Reducer: fakeSearchResultReducer{}})
	require.ErrorIs(t, err, picker.ErrSubConnNotReady, "Proxy must receive the original cause after bounded attempts")
}

func TestViewQueryClientSharesOneReplicaRouterPerInstance(t *testing.T) {
	d := snview.NewReplicaDirectoryForTest()
	defer d.Close()
	stream := d.AcquireStream(t.Context(), "p", nil)
	defer stream.Close()
	var subscriptions []wal.ReplicaWatchSubscription
	patch := mockey.Mock((*replicaTestSource).SubscribeReplicas).To(func(_ *replicaTestSource, vc string, h wal.ReplicaWatchHandler) (wal.ReplicaWatchSubscription, error) {
		sub, err := stream.Subscribe(t.Context(), vc, h)
		subscriptions = append(subscriptions, sub)
		return sub, err
	}).Build()
	defer patch.UnPatch()
	source := &replicaTestSource{}
	client := NewViewQueryClient(ViewQueryClientConfig{}, source, nil, nil)
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	available, err := client.HasAvailableReplicas(ctx, []string{"p_1v0"})
	require.NoError(t, err)
	require.False(t, available)
	shared, err := client.(*viewQueryClient).scanner.shardClient.replicas.route("p_1v0")
	require.NoError(t, err)
	require.Len(t, subscriptions, 1)
	standalone := NewViewQueryClient(ViewQueryClientConfig{}, source, nil, nil)
	defer standalone.Close()
	independent, err := standalone.(*viewQueryClient).scanner.shardClient.replicas.route("p_1v0")
	require.NoError(t, err)
	require.NotSame(t, shared, independent)
	require.Len(t, subscriptions, 2)
	require.Eventually(t, func() bool { return subscriptions[1].Snapshot().Valid }, time.Second, time.Millisecond)
	exited := make(chan error, 2)
	for range 2 {
		go func() { _, _, err := shared.nextReplica(ctx, nil, nil, testCollectionLoaded); exited <- err }()
	}
	require.NoError(t, client.Close())
	for range 2 {
		select {
		case err := <-exited:
			require.Error(t, err)
			require.NotErrorIs(t, err, context.DeadlineExceeded)
		case <-ctx.Done():
			t.Fatal("shared client close did not release both waiters")
		}
	}
	require.NoError(t, client.Close())
	_, err = client.HasAvailableReplicas(ctx, []string{"p_1v0"})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	_, err = client.(*viewQueryClient).scanner.hasAvailableReplicas(ctx, []string{"p_1v0"})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.Len(t, subscriptions, 2)
	require.False(t, subscriptions[0].Snapshot().Valid)
	require.True(t, subscriptions[1].Snapshot().Valid, "an independent client retains its own subscription")
	require.NoError(t, standalone.Close())
	require.False(t, subscriptions[1].Snapshot().Valid)
}

func testCollectionLoaded(context.Context) (time.Time, error) {
	return time.Now().Add(loadStateCheckInterval), nil
}

type closeTestSubscription struct {
	calls int
	err   error
}

func (*closeTestSubscription) Snapshot() qviews.ReplicaSnapshot {
	return qviews.ReplicaSnapshot{Valid: true, Replicas: []qviews.Replica{{ReplicaID: 1}}}
}

func (s *closeTestSubscription) Close() error {
	s.calls++
	return s.err
}

func TestViewQueryClientClosesAllSubscriptionsOnceOnError(t *testing.T) {
	subs := map[string]*closeTestSubscription{
		"a": {err: merr.ErrServiceUnavailable},
		"b": {},
	}
	patch := mockey.Mock((*replicaTestSource).SubscribeReplicas).To(func(_ *replicaTestSource, vc string, h wal.ReplicaWatchHandler) (wal.ReplicaWatchSubscription, error) {
		sub := subs[vc]
		h(sub.Snapshot())
		return sub, nil
	}).Build()
	defer patch.UnPatch()
	c := NewViewQueryClient(ViewQueryClientConfig{}, &replicaTestSource{}, nil, nil)
	available, err := c.HasAvailableReplicas(t.Context(), []string{"a", "b"})
	require.NoError(t, err)
	require.True(t, available)
	require.ErrorIs(t, c.Close(), merr.ErrServiceUnavailable)
	require.NoError(t, c.Close())
	for _, sub := range subs {
		require.Equal(t, 1, sub.calls)
	}
}

func mirroredTestPlan(shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) *viewpb.GetQueryPlanResponse {
	resp := adaptiveTestPlan(shard)
	if req.GetLegacyRetrieveRequest() != nil {
		resp.Primary.Plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.CloneOf(req.GetLegacyRetrieveRequest())}
	}
	resp.Primary.Plan.Version.QueryVersion = 1
	mirror := proto.CloneOf(resp.Primary.Plan)
	mirror.Version.QueryVersion = 2
	mirror.WorkNodes[0].GetQueryNode().NodeId = 12
	resp.Mirror = &viewpb.MirrorExecution{Target: &viewpb.PlannedQuery{Plan: mirror, ExecutionSummary: &viewpb.ExecutionSummary{GlobalOptimizer: &viewpb.GlobalOptimizerExecutionSummary{Flags: 2}}}}
	return resp
}

func collected[T any](obj *T) func() bool {
	ref := weak.Make(obj)
	return func() bool { return ref.Value() == nil }
}

func TestMirrorWarmupReleasesForeground(t *testing.T) {
	for _, adaptive := range []bool{false, true} {
		for _, op := range []string{"search", "query"} {
			t.Run(fmt.Sprintf("adaptive=%t/%s", adaptive, op), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					planner := &adaptiveTestPlanner{plan: func(_ context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
						resp := mirroredTestPlan(shard, req)
						resp.Mirror.WarmupTimeoutMs = 5000
						target := resp.Mirror.Target.Plan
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
					service := &adaptiveTestService{
						search: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
							resp := &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}
							wait(ctx, node, collected(resp))
							return resp, nil
						},
						query: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
							resp := &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Success()}}
							wait(ctx, node, collected(resp))
							return resp, nil
						},
					}
					client := adaptiveTestClient(planner, service)
					if !adaptive {
						client.selectionConfig = nil
					}
					// Drop every foreground reference while the mirror RPC is still blocked.
					released := func() []func() bool {
						if op == "search" {
							collector := newShardSearchCollector()
							other := &internalpb.SearchResults{}
							collector.results["other"] = []*internalpb.SearchResults{other}
							req := &shardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{}, Reducer: collector}
							plan, err := client.Search(t.Context(), req)
							require.NoError(t, err)
							winner := collector.results[plan.ShardID.String()]
							require.Len(t, winner, 1)
							return []func() bool{collected(req), collected(req.Req), collected(collector), collected(other), collected(winner[0])}
						}
						collector := newShardQueryCollector()
						other := &internalpb.RetrieveResults{}
						collector.results["other"] = []*internalpb.RetrieveResults{other}
						req := &shardQueryRequest{VChannel: "channel", Req: &internalpb.RetrieveRequest{CollectQueryReadUsage: true}, Reducer: collector}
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
}

func TestMirrorBatchRace(t *testing.T) {
	paramtable.Init()
	for _, adaptive := range []bool{false, true} {
		for _, op := range []string{"search", "query"} {
			for _, outcome := range []string{"source", "timeout", "no warmup", "unknown mode", "target", "source failure", "target failure", "both fail", "caller cancel"} {
				t.Run(fmt.Sprintf("adaptive=%t/%s/%s", adaptive, op, outcome), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						budget := 200 * time.Millisecond
						if outcome == "timeout" {
							budget += 7 * time.Second
						}
						ctx, cancel := context.WithTimeout(t.Context(), budget)
						deadline, _ := ctx.Deadline()
						defer cancel()
						var plans atomic.Int32
						planner := &adaptiveTestPlanner{plan: func(_ context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
							n := plans.Add(1)
							resp := mirroredTestPlan(shard, req)
							resp.Mirror.WarmupTimeoutMs = 2500
							if outcome == "unknown mode" {
								resp.Mirror.Mode = viewpb.MirrorExecution_Mode(999)
							}
							if outcome == "no warmup" {
								resp.Mirror.WarmupTimeoutMs = 0
							}
							if n > 1 {
								if !req.BypassHandoff {
									t.Error("retry should bypass handoff")
								}
								resp.Mirror = nil
								resp.Primary.Plan.Version.QueryVersion = 3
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
						service := &adaptiveTestService{
							search: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
								v := req.Version.QueryVersion
								return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success(), NumQueries: v}}, run(ctx, v)
							},
							query: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
								v := req.Version.QueryVersion
								return &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Success(), AllRetrieveCount: v}}, run(ctx, v)
							},
						}
						client := adaptiveTestClient(planner, service)
						if !adaptive {
							client.selectionConfig = nil
						}
						search, query := newShardSearchCollector(), newShardQueryCollector()
						var retained *frame.ShardPlan
						var err error
						returned := make(chan struct{})
						go func() {
							defer close(returned)
							if op == "search" {
								retained, err = client.Search(ctx, &shardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{}, Reducer: search})
							} else {
								retained, err = client.Query(ctx, &shardQueryRequest{VChannel: "channel", Req: &internalpb.RetrieveRequest{}, Reducer: query})
							}
						}()
						synctest.Wait()
						if outcome == "unknown mode" {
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
						case "source", "timeout", "no warmup", "unknown mode":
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
}

func TestDualPlanFailureAfterPrimaryOverload(t *testing.T) {
	primaryErr := merr.WrapErrTooManyRequests(200, "primary queue")
	for _, tc := range []struct {
		name        string
		targetErr   error
		wantVersion int64
	}{
		{"retryable target", status.Error(codes.Unavailable, "target unavailable"), 2},
		{"overloaded target", merr.WrapErrTooManyRequests(201, "target queue"), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := mirroredTestPlan(qviews.ShardID{ReplicaID: 1, VChannel: "channel"}, &viewpb.GetQueryPlanRequest{})
			params := &shardExecParams{newAttempt: func() *shardBranchAttempt {
				return &shardBranchAttempt{dispatchNode: func(_ context.Context, _ qviews.WorkNode, plan *viewpb.QueryPlan, _ qviews.ShardID) error {
					if plan.Version.QueryVersion == 1 {
						return primaryErr
					}
					return tc.targetErr
				}}
			}}
			client := &shardViewQueryClient{}
			result := client.executeDualPlan(t.Context(), nil, resp, nil, params)
			require.Equal(t, tc.wantVersion, result.plan.Version.QueryVersion)
			require.EqualValues(t, 3-tc.wantVersion, result.otherFailure.plan.Version.QueryVersion)
			require.ErrorIs(t, result.otherFailure.err, map[int64]error{1: tc.targetErr, 2: primaryErr}[tc.wantVersion])
			require.Equal(t, tc.wantVersion == 1, isOverloadErr(result.err))
		})
	}
}

func TestDeadMirrorWorkerRunsOnlyPrimary(t *testing.T) {
	resp := mirroredTestPlan(qviews.ShardID{ReplicaID: 1, VChannel: "channel"}, &viewpb.GetQueryPlanRequest{})
	s := &shardViewQueryClient{}
	params := &shardExecParams{
		newAttempt: func() *shardBranchAttempt { t.Fatal("dead mirror dispatched"); return nil },
		dispatchNode: func(_ context.Context, node qviews.WorkNode, _ *viewpb.QueryPlan, _ qviews.ShardID) error {
			require.EqualValues(t, 11, node.(qviews.QueryNode).ID)
			return nil
		},
	}
	result := s.executeDualPlan(t.Context(), nil, resp, map[int64]struct{}{12: {}}, params)
	require.NoError(t, result.err)
	require.EqualValues(t, 1, result.plan.Version.QueryVersion)
}

func TestFailedMirrorAtMaximumWaitsForSessionRevision(t *testing.T) {
	paramtable.Init()
	for _, adaptive := range []bool{false, true} {
		t.Run(fmt.Sprintf("adaptive=%t", adaptive), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				changed := make(chan struct{})
				var planned atomic.Int32
				planner := &adaptiveTestPlanner{plan: func(_ context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					planned.Add(1)
					resp := mirroredTestPlan(shard, req)
					if req.BypassHandoff {
						resp.Primary.Plan = resp.Mirror.Target.Plan
						resp.Mirror = nil
					}
					return resp, nil
				}}
				var calls atomic.Int32
				service := &adaptiveTestService{search: func(_ context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
					calls.Add(1)
					select {
					case <-changed:
						return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
					default:
					}
					return nil, &viewerror.NodeSessionUnavailable{Cause: viewerror.ConvertViewError("SearchOnView", picker.ErrSubConnNotExist), Changed: changed}
				}}
				client := adaptiveTestClient(planner, service)
				if !adaptive {
					client.selectionConfig = nil
				}
				client.replicas.channels["channel"].snapshot.Replicas = []qviews.Replica{{ReplicaID: 1, MaxUpViewVersion: qviews.QueryViewVersion{QueryVersion: 2}}}
				result := make(chan error, 1)
				go func() {
					_, err := client.Search(t.Context(), &shardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{}, Reducer: newShardSearchCollector()})
					result <- err
				}()
				synctest.Wait()
				time.Sleep(2 * replicaRetryInterval)
				synctest.Wait()
				require.EqualValues(t, 1, planned.Load(), "both available versions already failed")
				require.EqualValues(t, 2, calls.Load())
				close(changed)
				require.NoError(t, <-result)
				require.EqualValues(t, 2, planned.Load())
				require.EqualValues(t, 3, calls.Load())
			})
		})
	}
}

func TestMirrorMixedSessionFailures(t *testing.T) {
	paramtable.Init()
	for _, adaptive := range []bool{false, true} {
		for _, missing := range []int64{11, 12} {
			for _, first := range []int64{11, 12} {
				t.Run(fmt.Sprintf("adaptive=%t/missing=%d/first=%d", adaptive, missing, first), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						changed := make(chan struct{})
						gate := make(chan struct{})
						var plans, calls atomic.Int32
						planner := &adaptiveTestPlanner{plan: func(_ context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
							n := plans.Add(1)
							resp := mirroredTestPlan(shard, req)
							if req.BypassHandoff != (n > 1) {
								t.Errorf("plan %d bypass=%t", n, req.BypassHandoff)
							}
							if n > 1 {
								return &viewpb.GetQueryPlanResponse{Primary: resp.Mirror.Target}, nil
							}
							return resp, nil
						}}
						client := adaptiveTestClient(planner, &adaptiveTestService{search: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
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
							return nil, status.Error(codes.Unavailable, "transient worker failure")
						}})
						if !adaptive {
							client.selectionConfig = nil
						}
						client.replicas.channels["channel"].snapshot.Replicas = []qviews.Replica{{ReplicaID: 1, MaxUpViewVersion: qviews.QueryViewVersion{QueryVersion: 2}}}
						done := make(chan error, 1)
						go func() {
							_, err := client.Search(t.Context(), &shardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{}, Reducer: newShardSearchCollector()})
							done <- err
						}()
						synctest.Wait()
						close(gate)
						synctest.Wait()
						time.Sleep(2 * replicaRetryInterval)
						synctest.Wait()
						if missing == 12 {
							require.EqualValues(t, 1, plans.Load())
							require.Empty(t, done)
						} else {
							require.Len(t, done, 1, "transient maximum retries without a revision")
						}
						close(changed)
						require.NoError(t, <-done)
						require.EqualValues(t, 2, plans.Load())
						require.EqualValues(t, 3, calls.Load())
					})
				})
			}
		}
	}
}

func TestMirrorOverloadSequentialFailover(t *testing.T) {
	paramtable.Init()
	for _, mode := range []string{"ordinary", "weighted", "hedge"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var active atomic.Int32
				started := make(chan int64, 4)
				release := make(chan struct{})
				planner := &adaptiveTestPlanner{plan: func(_ context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					if req.BypassHandoff != (shard.ReplicaID == 2) || active.Load() != 0 {
						t.Errorf("unexpected planning on replica %d with bypass=%t and %d active workers", shard.ReplicaID, req.BypassHandoff, active.Load())
					}
					if shard.ReplicaID == 1 {
						return mirroredTestPlan(shard, req), nil
					}
					return adaptiveTestPlan(shard), nil
				}}
				client := adaptiveTestClient(planner, &adaptiveTestService{search: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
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
				client.selectionConfig = func() ReplicaSelectionConfig {
					cfg := adaptiveTestConfig()
					cfg.LatencyWeighted = mode != "ordinary"
					cfg.HedgeEnabled = mode == "hedge"
					return cfg
				}
				done := make(chan error, 1)
				go func() {
					_, err := client.Search(t.Context(), &shardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{}, Reducer: newShardSearchCollector()})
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
		})
	}
}

func TestMirrorBackgroundFanoutDropsForegroundBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		resp := mirroredTestPlan(qviews.ShardID{ReplicaID: 1, VChannel: "channel"}, &viewpb.GetQueryPlanRequest{})
		resp.Mirror.WarmupTimeoutMs = 1000
		filterStarted, finishFilter := make(chan struct{}), make(chan struct{})
		ann := make(chan time.Time, 1)
		params := &shardExecParams{newAttempt: func() *shardBranchAttempt {
			return &shardBranchAttempt{
				responses: &branchResponses{},
				beforeDispatch: func(ctx context.Context, planned *viewpb.PlannedQuery, _ qviews.ShardID) error {
					if planned.Plan.Version.QueryVersion == 2 {
						close(filterStarted)
						<-finishFilter
					}
					return ctx.Err()
				},
				dispatchNode: func(ctx context.Context, _ qviews.WorkNode, plan *viewpb.QueryPlan, _ qviews.ShardID) error {
					if plan.Version.QueryVersion == 1 {
						<-filterStarted
					} else {
						ann <- contextutil.QueryQueueDeadline(ctx)
					}
					return ctx.Err()
				},
			}
		}}
		result := (&shardViewQueryClient{}).executeDualPlan(ctx, nil, resp, nil, params)
		require.NoError(t, result.err)
		<-ctx.Done()
		close(finishFilter)
		synctest.Wait()
		require.Len(t, ann, 1)
		require.True(t, (<-ann).IsZero())
	})
}

func TestMirrorSharedMissingWorkerBlocksMaximum(t *testing.T) {
	candidate := qviews.Replica{ReplicaID: 1, MaxUpViewVersion: qviews.QueryViewVersion{QueryVersion: 2}}
	resp := mirroredTestPlan(qviews.ShardID{ReplicaID: 1, VChannel: "channel"}, &viewpb.GetQueryPlanRequest{})
	target := resp.Mirror.Target.Plan
	target.WorkNodes = append(target.WorkNodes, resp.Primary.Plan.WorkNodes[0])
	changed := make(chan struct{})
	missing := &viewerror.NodeSessionUnavailable{Cause: picker.ErrSubConnNotExist, Changed: changed}
	sourceErr := &workNodeFailure{node: qviews.NewQueryNode(11), err: missing}
	result := branchResult{
		err: sourceErr, plan: &frame.ShardPlan{Version: resp.Primary.Plan.Version, Selections: resp.Primary.Plan.WorkNodes},
		otherFailure: &branchResult{
			err:  &workNodeFailure{node: qviews.NewQueryNode(12), err: status.Error(codes.Unavailable, "transient")},
			plan: &frame.ShardPlan{Version: target.Version, Selections: target.WorkNodes},
		},
	}
	state := shardRetryState{tried: map[qviews.Replica]bool{candidate: false}, deadNodes: make(map[int64]struct{})}
	state.recordBranchFailure(candidate, result)
	require.True(t, state.tried[candidate])
	require.Same(t, sourceErr, state.lastErr)
	require.Equal(t, (<-chan struct{})(changed), state.sessionChanged)
	require.Equal(t, map[int64]struct{}{11: {}}, state.deadNodes)
}
