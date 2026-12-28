package queryclient

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestAdaptiveReadsReplanAfterSourceRetirement(t *testing.T) {
	levels := []commonpb.ConsistencyLevel{
		commonpb.ConsistencyLevel_Strong,
		commonpb.ConsistencyLevel_Bounded,
		commonpb.ConsistencyLevel_Eventually,
		commonpb.ConsistencyLevel_Customized,
	}
	for _, op := range []string{"search", "query"} {
		for _, streaming := range []bool{false, true} {
			for _, level := range levels {
				t.Run(fmt.Sprintf("%s/streaming=%t/level=%s", op, streaming, level), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					unchangedPlanned := make(chan struct{})
					var unchangedAttempts atomic.Int32
					planner := &adaptiveTestPlanner{plan: func(ctx context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
						switch shard.VChannel {
						case "U":
							if unchangedAttempts.Add(1) == 1 {
								close(unchangedPlanned)
							}
						case "S":
							select {
							case <-unchangedPlanned:
							case <-ctx.Done():
								return nil, ctx.Err()
							}
							return nil, viewerror.NewViewInvalidated("source retired")
						}
						plan := adaptiveTestPlan(shard)
						if req.GetLegacyRetrieveRequest() != nil {
							plan.Primary.Plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: req.GetLegacyRetrieveRequest()}
						}
						return plan, nil
					}}
					workers := &legacyServiceClient{
						searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
							return &fakeSearchStream{}, nil
						},
						queryOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
							return &fakeQueryStream{}, nil
						},
						searchOnView: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
							return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success(), NumQueries: 1}}, nil
						},
						queryOnView: func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
							return &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Success()}}, nil
						},
					}
					directory := &splitReadResolver{legacyResolver: legacyResolver{vchannels: []string{"U", "S"}}, fresh: []string{"U", "T1", "T2"}}
					client := newLegacyClient(ViewQueryClientConfig{ReplicaSelection: adaptiveTestConfig}, planner, workers, directory)
					for _, ch := range []string{"U", "S", "T1", "T2"} {
						client.shardClient.replicas.channels[ch] = &replicaRoute{changed: make(chan struct{}), snapshot: qviews.ReplicaSnapshot{Valid: true, Replicas: []qviews.Replica{{ReplicaID: 1}}}}
					}
					var plans []ShardPlan
					if op == "search" {
						result, err := client.Search(ctx, &LegacySearchRequest{AllowStreaming: streaming, ReduceStreamChunkBytes: 1024, Req: &internalpb.SearchRequest{CollectionID: 100, Nq: 1, Topk: 1, ConsistencyLevel: level, GuaranteeTimestamp: 42}})
						require.NoError(t, err)
						if streaming {
							require.NoError(t, result.Stream.Close())
						}
						plans = result.GetPlans()
					} else {
						result, err := client.Query(ctx, &LegacyQueryRequest{AllowStreaming: streaming, ReduceStreamChunkBytes: 1024, Req: &internalpb.RetrieveRequest{CollectionID: 100, Limit: 1, ConsistencyLevel: level, GuaranteeTimestamp: 42}})
						require.NoError(t, err)
						if streaming {
							require.NoError(t, result.Stream.Close())
						}
						plans = result.GetPlans()
					}
					var channels []string
					for _, plan := range plans {
						channels = append(channels, plan.ShardID.VChannel)
					}
					require.ElementsMatch(t, directory.fresh, channels)
					require.EqualValues(t, 2, unchangedAttempts.Load())
				})
			}
		}
	}
}

type delayedSplitReadResolver struct {
	legacyResolver
	fresh      []string
	delayCalls int32
	calls      atomic.Int32
}

func (r *delayedSplitReadResolver) RefreshVChannels(context.Context, int64) ([]string, error) {
	if r.calls.Add(1) <= r.delayCalls {
		return r.vchannels, nil
	}
	return r.fresh, nil
}

func TestReadWaitsForDelayedSplitReadTopologyPublication(t *testing.T) {
	origBase, origMax := splitReadTopologyBaseDelay, splitReadTopologyMaxDelay
	splitReadTopologyBaseDelay = time.Millisecond
	splitReadTopologyMaxDelay = 2 * time.Millisecond
	t.Cleanup(func() {
		splitReadTopologyBaseDelay, splitReadTopologyMaxDelay = origBase, origMax
	})

	var sourcePlans atomic.Int32
	planner := &adaptiveTestPlanner{plan: func(_ context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		if shard.VChannel == "S" {
			sourcePlans.Add(1)
			return nil, viewerror.NewSplitReadFenced("S")
		}
		plan := adaptiveTestPlan(shard)
		if req.GetLegacyRetrieveRequest() != nil {
			plan.Primary.Plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: req.GetLegacyRetrieveRequest()}
		}
		return plan, nil
	}}
	workers := &legacyServiceClient{
		searchOnView: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success(), NumQueries: 1}}, nil
		},
	}

	// Delay RootCoord publication for 6 refreshes (well beyond default maxRetries=3).
	directory := &delayedSplitReadResolver{
		legacyResolver: legacyResolver{vchannels: []string{"U", "S"}},
		fresh:          []string{"U", "T1", "T2"},
		delayCalls:     6,
	}
	client := newLegacyClient(ViewQueryClientConfig{ReplicaSelection: adaptiveTestConfig, MaxRetries: 3}, planner, workers, directory)
	for _, ch := range []string{"U", "S", "T1", "T2"} {
		client.shardClient.replicas.channels[ch] = &replicaRoute{changed: make(chan struct{}), snapshot: qviews.ReplicaSnapshot{Valid: true, Replicas: []qviews.Replica{{ReplicaID: 1}}}}
	}
	result, err := client.Search(t.Context(), &LegacySearchRequest{
		Req: &internalpb.SearchRequest{CollectionID: 100, Nq: 1, Topk: 1, ConsistencyLevel: commonpb.ConsistencyLevel_Strong},
	})
	require.NoError(t, err)
	var channels []string
	for _, p := range result.GetPlans() {
		channels = append(channels, p.ShardID.VChannel)
	}
	require.ElementsMatch(t, []string{"U", "T1", "T2"}, channels)
	require.EqualValues(t, 1, sourcePlans.Load(), "must wait on RefreshVChannels instead of burning maxRetries on source GetQueryPlan")
	require.GreaterOrEqual(t, directory.calls.Load(), int32(7))

	// Cancellation while waiting for publication fails promptly.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var stuckCalls atomic.Int32
	stuck := &cancelOnPollResolver{
		legacyResolver: legacyResolver{vchannels: []string{"U", "S"}},
		onPoll: func() {
			if stuckCalls.Add(1) == 2 {
				cancel()
			}
		},
	}
	client2 := newLegacyClient(ViewQueryClientConfig{ReplicaSelection: adaptiveTestConfig, MaxRetries: 3}, planner, workers, stuck)
	for _, ch := range []string{"U", "S", "T1", "T2"} {
		client2.shardClient.replicas.channels[ch] = &replicaRoute{changed: make(chan struct{}), snapshot: qviews.ReplicaSnapshot{Valid: true, Replicas: []qviews.Replica{{ReplicaID: 1}}}}
	}
	_, err = client2.Search(ctx, &LegacySearchRequest{
		Req: &internalpb.SearchRequest{CollectionID: 100, Nq: 1, Topk: 1, ConsistencyLevel: commonpb.ConsistencyLevel_Strong},
	})
	require.True(t, errors.Is(err, context.Canceled), "unexpected error: %v", err)
}

type cancelOnPollResolver struct {
	legacyResolver
	onPoll func()
}

func (r *cancelOnPollResolver) RefreshVChannels(context.Context, int64) ([]string, error) {
	r.onPoll()
	return r.vchannels, nil
}

func TestAdaptiveShardCancelsHangingSiblingOnReadTopologyChanged(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	primaryEntered := make(chan struct{})
	primaryCanceled := make(chan struct{})
	planner := &adaptiveTestPlanner{plan: func(pCtx context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		if shard.VChannel == "S" && shard.ReplicaID == 2 {
			select {
			case <-primaryEntered:
			case <-pCtx.Done():
				return nil, pCtx.Err()
			}
			return nil, viewerror.NewViewInvalidated("source retired during hedge")
		}
		plan := adaptiveTestPlan(shard)
		if req.GetLegacyRetrieveRequest() != nil {
			plan.Primary.Plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: req.GetLegacyRetrieveRequest()}
		}
		return plan, nil
	}}
	workers := &legacyServiceClient{
		searchOnView: func(wCtx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			if req.GetShardId().GetVchannel() == "S" && req.GetShardId().GetReplicaId() == 1 {
				close(primaryEntered)
				<-wCtx.Done()
				close(primaryCanceled)
				return nil, wCtx.Err()
			}
			return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success(), NumQueries: 1}}, nil
		},
	}

	directory := &splitReadResolver{
		legacyResolver: legacyResolver{vchannels: []string{"S"}},
		fresh:          []string{"T1", "T2"},
	}
	client := newLegacyClient(ViewQueryClientConfig{ReplicaSelection: adaptiveTestConfig, MaxRetries: 3}, planner, workers, directory)
	// Force first draw on "S" to select Replica 1 so Replica 2 runs as the hedge.
	for i := range client.shardClient.selection.shards {
		client.shardClient.selection.shards[i].rng.Seed(2)
	}
	client.shardClient.replicas.channels["S"] = &replicaRoute{
		changed:  make(chan struct{}),
		snapshot: qviews.ReplicaSnapshot{Valid: true, Replicas: []qviews.Replica{{ReplicaID: 1}, {ReplicaID: 2}}},
	}
	for _, ch := range []string{"T1", "T2"} {
		client.shardClient.replicas.channels[ch] = &replicaRoute{
			changed:  make(chan struct{}),
			snapshot: qviews.ReplicaSnapshot{Valid: true, Replicas: []qviews.Replica{{ReplicaID: 1}}},
		}
	}

	res, err := client.Search(ctx, &LegacySearchRequest{
		Req: &internalpb.SearchRequest{CollectionID: 100, Nq: 1, Topk: 1, ConsistencyLevel: commonpb.ConsistencyLevel_Strong},
	})
	require.NoError(t, err)

	select {
	case <-primaryCanceled:
	case <-time.After(time.Second):
		t.Fatal("expected hanging sibling on retired S to be canceled promptly via roundCtx")
	}
	require.NoError(t, ctx.Err(), "caller ctx must remain active")

	var channels []string
	for _, p := range res.GetPlans() {
		channels = append(channels, p.ShardID.VChannel)
	}
	require.ElementsMatch(t, []string{"T1", "T2"}, channels)

	// Verify canceled sibling did not leak inflight count or penalize Replica 1 failures.
	key := replicaPolicyKey{channel: "S", class: "search/Strong"}
	shard := client.shardClient.selection.shardFor(key)
	require.Eventually(t, func() bool {
		shard.mu.Lock()
		defer shard.mu.Unlock()
		stats := shard.keys[key]
		return stats != nil && stats.replicas[1].inflight == 0 && stats.replicas[2].inflight == 0
	}, time.Second, time.Millisecond)
	shard.mu.Lock()
	require.Zero(t, shard.keys[key].replicas[1].failures)
	shard.mu.Unlock()
}
