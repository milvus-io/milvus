package queryclient

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestResolveRestoresBeforeFilterAndClonesBeforeHybridTuning(t *testing.T) {
	input := hybridStreamRequest()
	input.SubReqs[0].PlaceholderGroup = []byte("input")
	req := &viewpb.GetQueryPlanRequest{Vchannel: "p_1v0", Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: input}}
	resp := retrySearchPlan(req.Vchannel, 1, 11, false)
	g := resp.Groups[0]
	g.DataVersion.StreamingVersion = 2
	g.Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(input)}
	g.GetLegacySearchRequest().SubReqs[0].PlaceholderGroup = []byte("optimized")
	old := proto.CloneOf(g)
	old.DataVersion.StreamingVersion = 1
	old.Routes[0].WorkNodes[0].GetQueryNode().NodeId = 12
	resp.Groups = append(resp.Groups, old)
	qviews.OmitUnchangedQueryPayloads(resp, req)
	plan, err := routing.ParsePlan(req, resp, nil)
	require.NoError(t, err)
	result, ok := (routing.RandomSelector{}).Select(t.Context(), plan, routing.RouteFilter{Exclusions: qviews.NewQueryRoutingExclusions(req.Vchannel, &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: []int64{11}})})
	require.True(t, ok)
	route := result.Primary
	before := proto.CloneOf(route.Group.SearchReq)
	require.Equal(t, []byte("optimized"), before.SubReqs[0].PlaceholderGroup)
	client := newTestShard(2, nil, &legacyServiceClient{})
	defer client.Close()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			branch := prepareRoute(route, dispatchOptions{})
			assert.NoError(t, client.dispatch(branch.opts).prepareSearchOptimization(t.Context(), branch.response, route.ShardID, 1, &searchOptimization{}, nil))
			sub := branch.response.GetLegacySearchRequest().SubReqs[0]
			sub.Topk++
			sub.PlaceholderGroup[0] = 'X'
		})
	}
	wg.Wait()
	require.True(t, proto.Equal(before, route.Group.SearchReq))
	require.True(t, proto.Equal(before, plan.Groups[0].SearchReq))
}

func TestLocallyFilteredROPlanReplansWriterFirst(t *testing.T) {
	ro := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{AccessMode: types.AccessModeRO, WALReplicaID: 7}}
	rw := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{AccessMode: types.AccessModeRW, WALReplicaID: 8}}
	retry := NewQueryRetryContext()
	ctx := WithQueryRetryContext(t.Context(), retry)
	plans := 0
	planner := &legacyPlanClient{planWithOptions: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest, opts wal.PlanOptions) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error) {
		plans++
		if plans == 1 {
			require.Nil(t, req.RoutingConstraints)
			return retrySearchPlan(vc, 1, 11, false), ro, nil
		}
		require.Equal(t, 2, plans)
		require.True(t, req.PrimaryOnly)
		require.True(t, opts.WriterFirst)
		require.True(t, opts.FailFast)
		require.Equal(t, ro, opts.PreviousReplica)
		require.Len(t, req.RoutingConstraints.ExcludedQueryViews, 1)
		return retrySearchPlan(vc, 2, 12, false), rw, nil
	}}
	mockPlanResult(t, planner)
	client := newTestShard(1, planner, &legacyServiceClient{searchOnView: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		assert.Equal(t, qviews.NewQueryNode(12), node)
		assert.Nil(t, wal.SourceOf(node))
		return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{}}, nil
	}})
	defer client.Close()
	attempt := beginRoutingAttempt(ctx, client.breaker, "p_1v0", nil, nil)
	observeWorkerFailure(ctx, client.breaker, attempt.newObservation(0, false), qviews.NewQueryNode(11), breakerTestKey("p_1v0", 1, 0, 1), time.Now(), viewerror.NewViewInvalidated("retired"))
	plan, err := client.Search(ctx, retrySearchRequest())
	require.NoError(t, err)
	require.Same(t, rw, plan.walReplica)
	require.Equal(t, 2, plans)
	require.Equal(t, 1, retry.ShardAttempts(1, "p_1v0"))
}

func TestLocalCandidatesShareShardBudget(t *testing.T) {
	retry := NewQueryRetryContext()

	ctx := WithQueryRetryContext(t.Context(), retry)
	plans, calls := 0, 0
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plans++
		resp := retrySearchPlan(vc, 1, 11, true)
		addAlternative(resp, 3, 13)
		addAlternative(resp, 4, 14)
		return resp, nil
	}}
	client := newTestShard(3, planner, &legacyServiceClient{searchOnView: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		calls++
		return nil, viewerror.NewViewInvalidated("retired")
	}})
	defer client.Close()
	_, err := client.Search(ctx, retrySearchRequest())
	require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
	require.Equal(t, 3, calls)
	require.Equal(t, 1, plans)
	require.Equal(t, calls, retry.ShardAttempts(1, "p_1v0"))
}

func TestFirstHopSendsOnlyGoneNodes(t *testing.T) {
	retry := NewQueryRetryContext()
	retry.excludeNode(22, routing.LocalNodeExclusion{Until: time.Now().Add(time.Minute)})
	ctx := WithQueryRetryContext(t.Context(), retry)
	plan := &fakeQueryPlanClient{plan: newTestSearchQueryPlan(qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}, &viewpb.QueryPlanMVCC{})}
	client := newTestShard(1, plan, &fakeViewQueryServiceClient{searchResponse: &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{}}})
	defer client.Close()
	client.breaker.ExcludeGoneNode(33, t.Context(), time.Now())
	_, err := client.Search(ctx, retrySearchRequest())
	require.NoError(t, err)
	require.Equal(t, []int64{33}, plan.planReq.GetRoutingConstraints().GetExcludedQueryNodeIds())
}

func TestFourReplicaOverloadStopsAfterOneSwitch(t *testing.T) {
	retry := NewQueryRetryContext()
	plans := 0
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plans++
		resp := retrySearchPlan(vc, 1, 11, true)
		addAlternative(resp, 3, 13)
		addAlternative(resp, 4, 14)
		return resp, nil
	}}
	var dispatched []int64
	client := newTestShard(4, planner, &legacyServiceClient{searchOnView: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		dispatched = append(dispatched, req.ShardId.ReplicaId)
		return nil, merr.ErrServiceTooManyRequests
	}})
	defer client.Close()
	_, err := client.Search(WithQueryRetryContext(t.Context(), retry), retrySearchRequest())
	require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
	require.Equal(t, 1, plans)
	require.Len(t, dispatched, 2)
	require.NotEqual(t, dispatched[0], dispatched[1])
	require.Equal(t, 2, retry.ShardAttempts(1, "p_1v0"))
	require.Empty(t, client.breaker.Snapshot("").GoneNodes)
	require.Empty(t, retry.failedNodes)
}

func TestHybridMirrorWarmupKeepsIndependentRequests(t *testing.T) {
	req := &viewpb.GetQueryPlanRequest{Vchannel: "p_1v0", Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: hybridStreamRequest()}}
	resp := mirroredTestPlan(qviews.ShardID{VChannel: req.Vchannel, ReplicaID: 1}, req)
	resp.Groups[0].Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(req.GetLegacySearchRequest())}
	plan, err := routing.ParsePlan(req, resp, nil)
	require.NoError(t, err)
	pick, ok := (routing.RandomSelector{}).Select(t.Context(), plan, routing.RouteFilter{AllowMirror: true})
	require.True(t, ok)
	require.NotNil(t, pick.Mirror)
	client := newTestShard(1, nil, &legacyServiceClient{})
	defer client.Close()
	primary := prepareRoute(pick.Primary, dispatchOptions{})
	primary.mirror, primary.warmupTimeoutMs = pick.Mirror, 5000
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	result := raceMirror(t.Context(), client.ctx, primary, func(ctx context.Context, branch *plannedShard, _ *batchResponses[int]) error {
		err := client.dispatch(branch.opts).prepareSearchOptimization(ctx, branch.response, branch.plan.ShardID, 1, &searchOptimization{}, nil)
		branch.response.GetLegacySearchRequest().SubReqs[0].Topk = branch.response.Version.QueryVersion
		if branch == primary {
			<-started
			return err
		}
		close(started)
		select {
		case <-release:
			branch.response.GetLegacySearchRequest().SubReqs[0].Topk++
		case <-ctx.Done():
			err = ctx.Err()
		}
		finished <- err
		return err
	})
	close(release)
	require.NoError(t, <-finished)
	require.NoError(t, result.err)
	require.Same(t, primary.plan, result.plan)
	require.EqualValues(t, 1, primary.response.GetLegacySearchRequest().SubReqs[0].Topk)
	require.True(t, proto.Equal(req.GetLegacySearchRequest(), plan.Groups[0].SearchReq))
}

func TestInvalidStreamCannotDispatchLocalCandidates(t *testing.T) {
	client := newTestShard(4, nil, &legacyServiceClient{})
	defer client.Close()
	for _, req := range []*ShardSearchRequest{nil, {Req: &internalpb.SearchRequest{IsAdvanced: true}}} {
		streams, plan, err := client.SearchStreams(t.Context(), req, 128)
		require.Error(t, err)
		require.Nil(t, streams)
		require.Nil(t, plan)
	}
}
