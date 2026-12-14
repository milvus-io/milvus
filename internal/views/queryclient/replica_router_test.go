package queryclient

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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
		return &viewpb.GetQueryPlanResponse{Plan: plan}, nil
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
	_, err := client.Search(ctx, &ShardSearchRequest{VChannel: "p_1v0", Req: &internalpb.SearchRequest{}, BarrierMVCC: 123, Reducer: fakeSearchResultReducer{}})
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
				return &viewpb.GetQueryPlanResponse{Plan: plan}, nil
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
			plan, err := client.Search(ctx, &ShardSearchRequest{VChannel: "p_1v0", Req: &internalpb.SearchRequest{}, Reducer: fakeSearchResultReducer{}})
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
				return &viewpb.GetQueryPlanResponse{Plan: plan}, nil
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
		return &viewpb.GetQueryPlanResponse{Plan: plan}, nil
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
	_, err := client.Search(ctx, &ShardSearchRequest{VChannel: "p_1v0", Req: &internalpb.SearchRequest{}, Reducer: fakeSearchResultReducer{}})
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
	_, err := client.Search(ctx, &ShardSearchRequest{VChannel: id.VChannel, Req: &internalpb.SearchRequest{}, Reducer: fakeSearchResultReducer{}})
	require.ErrorIs(t, err, picker.ErrSubConnNotReady, "Proxy must receive the original cause after bounded attempts")
}

func TestReplicaSubscriptionsAreSharedWithinOneClient(t *testing.T) {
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
	deps := testDependencies()
	deps.QueryPlanClient = source
	client, err := newViewQueryClient(Config{}, deps)
	require.NoError(t, err)
	defer client.Close()
	firstRoute, err := client.shardClient.replicas.route("p_1v0")
	require.NoError(t, err)
	secondRoute, err := client.shardClient.replicas.route("p_1v0")
	require.NoError(t, err)
	require.Same(t, firstRoute, secondRoute)
	require.Len(t, subscriptions, 1)
	standalone, err := newViewQueryClient(Config{}, deps)
	require.NoError(t, err)
	defer standalone.Close()
	independent, err := standalone.shardClient.replicas.route("p_1v0")
	require.NoError(t, err)
	require.NotSame(t, firstRoute, independent)
	require.Len(t, subscriptions, 2)
	require.Eventually(t, func() bool { return subscriptions[1].Snapshot().Valid }, time.Second, time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	exited := make(chan error, 2)
	for _, route := range []*replicaRoute{firstRoute, secondRoute} {
		go func() { _, _, err := route.nextReplica(ctx, nil, nil, testCollectionLoaded); exited <- err }()
	}
	client.Close()
	for range 2 {
		select {
		case err := <-exited:
			require.Error(t, err)
			require.NotErrorIs(t, err, context.DeadlineExceeded)
		case <-ctx.Done():
			t.Fatal("shared client close did not release both waiters")
		}
	}
	require.False(t, subscriptions[0].Snapshot().Valid)
	require.True(t, subscriptions[1].Snapshot().Valid, "other client retains its own subscription")
	standalone.Close()
	require.False(t, subscriptions[1].Snapshot().Valid)
}

func testCollectionLoaded(context.Context) (time.Time, error) {
	return time.Now().Add(loadStateCheckInterval), nil
}

func TestClientReadinessUsesEverySubscribedChannel(t *testing.T) {
	router, directory := newTestReplicaRouter(t)
	client := &viewQueryClientImpl{shardClient: &shardViewQueryClient{replicas: router}}
	channels := []string{"p_1v0", "p_1v1"}
	version := &qviews.QueryViewVersion{QueryVersion: 1}
	directory.Set(channels[0], 1, version, false)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	ready, err := client.hasAvailableReplicas(ctx, channels)
	require.NoError(t, err)
	require.False(t, ready)
	directory.Set(channels[1], 1, version, false)
	require.Eventually(t, func() bool {
		ready, err := client.hasAvailableReplicas(ctx, channels)
		return ready && err == nil
	}, time.Second, time.Millisecond)
	client.Close()
	ready, err = client.hasAvailableReplicas(ctx, channels)
	require.False(t, ready)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}
