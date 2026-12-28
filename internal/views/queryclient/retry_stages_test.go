package queryclient

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRetainedRequeryObservesPinnedWorkersBeforeNormalization(t *testing.T) {
	key := breakerTestKey("p_1v0", 3, 7, 9)
	qn := qviews.NewQueryNode(11)
	sn := qviews.NewStreamingNodeFromVChannel("p_1v0")
	for _, tc := range []struct {
		name      string
		node      qviews.WorkNode
		err, want error
	}{
		{"gone", qn, &viewerror.NodeSessionUnavailable{Cause: picker.ErrSubConnNotExist, Gone: true}, merr.ErrServiceUnavailable},
		{"shutdown", qn, viewerror.NewOnShutdownError("draining"), merr.ErrServiceUnavailable},
		{"view", qn, viewerror.NewViewInvalidated("retired"), merr.ErrQueryViewNotReady},
		{"wal", sn, contextutil.MarkWALGroupOverload(merr.ErrServiceTooManyRequests), merr.ErrServiceTooManyRequests},
		{"sn view", sn, viewerror.NewViewNotFound("previous owner"), merr.ErrQueryViewNotReady},
		{"local", qn, &viewerror.LocalClientError{Cause: viewerror.NewOnShutdownError("local")}, merr.ErrServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewQueryRetryContext()
			ctx := WithQueryRetryContext(t.Context(), r)
			plan := ShardPlan{ShardID: key.ShardID, Version: key.QueryViewVersion.IntoProto(), Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 101, TransformingTimetick: 99}, WorkNodes: []qviews.WorkNode{tc.node}}
			service := &legacyServiceClient{queryOnView: func(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
				assert.Same(t, r, QueryRetryContextFromContext(ctx))
				assert.Equal(t, tc.node, node)
				assert.Equal(t, key.ShardID, qviews.FromProtoShardID(req.ShardId))
				assert.Equal(t, key.QueryViewVersion, qviews.FromProtoQueryViewVersion(req.Version))
				assert.Equal(t, legacyMVCCForNode(plan.Mvcc, node), req.LegacyReq.MvccTimestamp)
				return nil, tc.err
			}}
			client := newLegacyClient(ViewQueryClientConfig{}, nil, service, nil)
			defer client.shardClient.Close()
			_, err := client.Query(ctx, &LegacyQueryRequest{Req: &internalpb.RetrieveRequest{CollectionID: 1}, Plans: []ShardPlan{plan}})
			requireBusinessError(t, err)
			require.ErrorIs(t, err, tc.want)
			var worker *workNodeFailure
			require.NotErrorAs(t, err, &worker)
			require.Equal(t, tc.name != "local", r.WorkerAttributedFailure())
			require.Zero(t, r.ShardAttempts(1, key.ShardID.VChannel))
			require.Equal(t, 1, service.queryCallCount)
			_, snapshot := client.shardClient.breaker.begin(ctx, key.ShardID.VChannel, nil, nil)
			exclusions := qviews.NewQueryRoutingExclusions(key.ShardID.VChannel, snapshot.constraints)
			require.Equal(t, tc.name == "view", exclusions.ExcludesView(key))
			require.Equal(t, tc.name == "gone" || tc.name == "shutdown", exclusions.ExcludesNode(11))
			_, shared := beginBreakerTest(t, client.shardClient.breaker, "other")
			require.Equal(t, tc.name == "gone", qviews.NewQueryRoutingExclusions("other", shared.constraints).ExcludesNode(11))
		})
	}
}

func TestRetainedTransientOneShotAcrossWholeRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewQueryRetryContext()
		ctx := WithQueryRetryContext(t.Context(), r)
		req := retrySearchRequest()
		plan := ShardPlan{hasDifferentReplica: true, ShardID: qviews.ShardID{ReplicaID: 1, VChannel: req.VChannel}, Version: &viewpb.QueryViewVersion{QueryVersion: 5}, WorkNodes: []qviews.WorkNode{qviews.NewQueryNode(11)}}
		var plans int
		planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plans++
			if plans == 1 {
				require.Equal(t, []int64{11}, req.GetRoutingConstraints().GetExcludedQueryNodeIds())
			} else {
				require.Empty(t, req.GetRoutingConstraints().GetExcludedQueryNodeIds())
			}
			return retrySearchPlan(vc, 2, 12, false), nil
		}}
		service := &legacyServiceClient{
			queryOnView: func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
				return nil, merr.ErrServiceUnavailable
			},
			searchOnView: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
				return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
			},
		}
		client := newLegacyClient(ViewQueryClientConfig{}, planner, service, nil)
		defer client.shardClient.Close()
		start := time.Now()
		_, err := client.Query(ctx, &LegacyQueryRequest{Req: &internalpb.RetrieveRequest{CollectionID: 1}, Plans: []ShardPlan{plan}})
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.True(t, r.WorkerAttributedFailure())
		require.Empty(t, r.failedNodes)
		for range 2 {
			require.True(t, r.TryBeginWholeRetry(1, []string{req.VChannel}))
			_, err = client.shardClient.Search(ctx, req)
			require.NoError(t, err)
		}
		require.Equal(t, 2, plans)
		require.Zero(t, time.Since(start))
	})
}

func TestFilterOnlyFailureHasWorkerAttribution(t *testing.T) {
	enableTwoStageSearch(t)
	id := qviews.ShardID{ReplicaID: 3, VChannel: "p_1v0"}
	resp := twoStageResponse(t, id)
	r := NewQueryRetryContext()
	r.maxShardAttempts = 1
	ctx := WithQueryRetryContext(t.Context(), r)
	client := newShardViewQueryClient(1, &legacyPlanClient{getQueryPlan: func(context.Context, string, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		return testResponse(resp), nil
	}}, &legacyServiceClient{searchOnView: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		assert.True(t, req.GetExecutionOptions().GetFilterOnly())
		return nil, viewerror.NewOnShutdownError("filter worker closing")
	}})
	defer client.Close()
	_, err := client.Search(ctx, &ShardSearchRequest{VChannel: id.VChannel, Req: resp.GetLegacySearchRequest(), Reducer: fakeSearchResultReducer{}})
	var failure *workNodeFailure
	require.ErrorAs(t, err, &failure)
	require.Equal(t, id, failure.shardID)
	require.Equal(t, qviews.FromProtoQueryViewVersion(resp.Version), failure.version)
	require.EqualValues(t, 11, failure.nodeID)
	require.Contains(t, r.failedNodes, int64(11))
	require.True(t, r.WorkerAttributedFailure())
}

func TestHybridSetupRetriesTogetherAndRecvReturnsPublicError(t *testing.T) {
	r := NewQueryRetryContext()
	ctx := WithQueryRetryContext(t.Context(), r)
	request := hybridStreamRequest()
	var plans int
	var opened []uint64
	source := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plans++
		if plans > 1 {
			assert.Equal(t, []int64{11}, req.GetRoutingConstraints().GetExcludedQueryNodeIds())
		}
		resp := retrySearchPlan(vc, int64(plans), int64(10+plans), false)
		plan := resp.Groups[0]
		plan.Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: request}
		resp.Mvcc.TransformingTimetick = uint64(plans * 100)
		return resp, nil
	}}
	var children []*fakeSearchStream
	service := &legacyServiceClient{searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
		opened = append(opened, req.GetLegacyReq().GetMvccTimestamp())
		if len(opened) == 2 {
			return nil, picker.ErrSubConnNotReady
		}
		child := &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: status.Error(codes.Unavailable, "late failure")}}}
		children = append(children, child)
		return child, nil
	}}
	client := newLegacyClient(ViewQueryClientConfig{}, source, service, &legacyResolver{vchannels: []string{"p_1v0"}})
	defer client.shardClient.Close()
	result, err := client.Search(ctx, &LegacySearchRequest{Req: request, AllowStreaming: true, ReduceStreamChunkBytes: 128})
	require.NoError(t, err)
	require.Len(t, result.SubStreams, 2)
	require.Equal(t, []uint64{100, 100, 200, 200}, opened)
	require.Equal(t, 1, children[0].closeCount())
	require.False(t, r.WorkerAttributedFailure(), "the setup error was recovered")
	for _, stream := range result.SubStreams {
		_, err = stream.Recv()
		requireBusinessError(t, err)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.NoError(t, stream.Close())
	}
	require.True(t, r.WorkerAttributedFailure())
	require.Contains(t, r.failedNodes, int64(11))
	require.Contains(t, r.failedNodes, int64(12))
	require.Equal(t, 2, plans, "no sub-search may change snapshot on Recv")
	require.Equal(t, 2, r.ShardAttempts(request.CollectionID, "p_1v0"))
}

func TestHybridPublicStreamSiblingCancelPreservesWorkerAttribution(t *testing.T) {
	r := NewQueryRetryContext()
	ctx := WithQueryRetryContext(t.Context(), r)
	request := hybridStreamRequest()
	source := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		resp := retrySearchPlan(vc, 1, 11, false)
		resp.Groups[0].Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: request}
		return resp, nil
	}}
	subIdx := 0
	service := &legacyServiceClient{searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
		subIdx++
		if subIdx == 1 {
			return &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: status.Error(codes.Unavailable, "connection reset by peer")}}}, nil
		}
		return &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: status.Error(codes.Canceled, "sibling canceled")}}}, nil
	}}
	client := newLegacyClient(ViewQueryClientConfig{}, source, service, &legacyResolver{vchannels: []string{"p_1v0"}})
	defer client.shardClient.Close()

	result, err := client.Search(ctx, &LegacySearchRequest{Req: request, AllowStreaming: true, ReduceStreamChunkBytes: 128})
	require.NoError(t, err)
	require.Len(t, result.SubStreams, 2)
	require.False(t, r.WorkerAttributedFailure())

	// SubStream 0 observes a worker disconnect first, then sibling SubStream 1 observes Canceled.
	_, err0 := result.SubStreams[0].Recv()
	require.ErrorIs(t, err0, merr.ErrServiceUnavailable)
	require.True(t, r.WorkerAttributedFailure())

	_, err1 := result.SubStreams[1].Recv()
	require.Error(t, err1)
	require.True(t, r.WorkerAttributedFailure(), "sibling cancellation must not clobber earlier worker failure attribution")

	for _, stream := range result.SubStreams {
		require.NoError(t, stream.Close())
	}
}

func TestFailedStreamChunkRetainsWorkerIdentity(t *testing.T) {
	client := newShardViewQueryClient(2, nil, nil)
	defer client.Close()
	ctx, a := beginBreakerTest(t, client.breaker, "p_1v0")
	key := breakerTestKey("p_1v0", 1, 5, 7)
	node := qviews.NewQueryNode(11)
	for _, cause := range []error{merr.ErrServiceUnavailable, merr.ErrServiceTooManyRequests, merr.ErrIoTooManyRequests} {
		stream, err := observeViewStream(ctx, client.queryServiceClient.(*circuitBreakingViewClient), node, 0, key.ShardID.IntoProto(), key.QueryViewVersion.IntoProto(), func() (searchreducestream.ReduceStream, error) {
			return &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: &internalpb.SearchResults{Status: merr.Status(cause)}}}}, nil
		})
		require.NoError(t, err)
		chunk, err := stream.Recv()
		require.Nil(t, chunk)
		var worker *workNodeFailure
		require.ErrorAs(t, err, &worker)
		require.Equal(t, node, worker.node)
		require.Equal(t, key.QueryViewVersion, worker.version)
		require.Equal(t, classifyQueryError(testQNFailure(11, cause)), classifyQueryError(err))
		require.ErrorIs(t, ToMilvusError(err), cause)
		require.Empty(t, a.retry.failedNodes)
		require.NoError(t, stream.Close())
	}
}

func TestRetainedFanoutSiblingCancellationKeepsTerminalFailure(t *testing.T) {
	r := NewQueryRetryContext()
	ctx := WithQueryRetryContext(t.Context(), r)
	terminal := merr.WrapErrParameterInvalidMsg("invalid retained expression")
	service := &legacyServiceClient{queryOnView: func(workerCtx context.Context, node qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
		if node == qviews.NewQueryNode(11) {
			return nil, picker.ErrSubConnNotReady
		}
		// The independent server response arrives after the other shard has
		// canceled outstanding work, before this fanout has joined.
		<-workerCtx.Done()
		return nil, terminal
	}}
	client := newLegacyClient(ViewQueryClientConfig{}, nil, service, nil)
	defer client.shardClient.Close()
	plans := []ShardPlan{
		{ShardID: qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}, WorkNodes: []qviews.WorkNode{qviews.NewQueryNode(11)}},
		{ShardID: qviews.ShardID{VChannel: "p_1v1", ReplicaID: 1}, WorkNodes: []qviews.WorkNode{qviews.NewQueryNode(12)}},
	}
	_, err := client.Query(ctx, &LegacyQueryRequest{Req: &internalpb.RetrieveRequest{CollectionID: 1}, Plans: plans})
	require.ErrorIs(t, err, terminal)
	require.Contains(t, r.failedNodes, int64(11))
	require.True(t, r.WorkerAttributedFailure())
}

func TestWALGroupOverloadCannotRestartShardStream(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failure := contextutil.MarkWALGroupOverload(merr.ErrServiceTooManyRequests)
	child := &fakeQueryStream{recv: []fakeQueryStreamRecv{{err: failure}}}
	stream := &shardReduceStream[*internalpb.RetrieveResults]{
		ctx: ctx, cancel: cancel, stream: child,
		restart: func(error) (reduce.ReduceStream[*internalpb.RetrieveResults], context.CancelFunc, *ShardPlan, error) {
			t.Fatal("WAL overload must return directly")
			return nil, nil, nil, failure
		},
	}
	_, err := stream.Recv()
	require.ErrorIs(t, err, failure)
	require.NoError(t, stream.Close())
	require.Equal(t, 1, child.closeCount())
}
