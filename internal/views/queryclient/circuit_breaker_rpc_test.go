package queryclient

import (
	"context"
	"io"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestCircuitBreakingRPCObservesOnlyQueryNodes(t *testing.T) {
	for _, method := range []string{"search", "query", "statistics"} {
		for _, node := range []qviews.WorkNode{qviews.NewQueryNode(11), qviews.NewStreamingNodeFromVChannel("p_1v0")} {
			for _, scenario := range []struct {
				name string
				err  error
			}{
				{"not-found", viewerror.NewViewNotFound("missing")},
				{"invalidated", viewerror.NewViewInvalidated("closed")},
				{"connection", io.EOF},
				{"success", nil},
			} {
				t.Run(method+"/"+node.String()+"/"+scenario.name, func(t *testing.T) {
					b := NewQueryViewCircuitBreaker(QueryViewCircuitBreakerConfig{})
					key := breakerTestKey("p_1v0", 1, 1, 1)
					ctx, attempt := beginBreakerTest(t, b, key.ShardID.VChannel)
					client := &circuitBreakingViewClient{owner: &shardViewQueryClient{breaker: b, stats: &qnStatsStore{}}, inner: &fakeViewQueryServiceClient{}}
					var err error
					switch method {
					case "search":
						response := &viewpb.SearchOnViewResponse{}
						patch := mockey.Mock((*fakeViewQueryServiceClient).SearchOnView).Return(response, scenario.err).Build()
						defer patch.UnPatch()
						var got *viewpb.SearchOnViewResponse
						got, err = client.SearchOnView(ctx, node, &viewpb.SearchOnViewRequest{ShardId: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()})
						require.Same(t, response, got)
						require.Equal(t, 1, patch.Times())
					case "query":
						response := &viewpb.QueryOnViewResponse{}
						patch := mockey.Mock((*fakeViewQueryServiceClient).QueryOnView).Return(response, scenario.err).Build()
						defer patch.UnPatch()
						var got *viewpb.QueryOnViewResponse
						got, err = client.QueryOnView(ctx, node, &viewpb.QueryOnViewRequest{ShardId: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()})
						require.Same(t, response, got)
						require.Equal(t, 1, patch.Times())
					case "statistics":
						response := &viewpb.StatisticsOnViewResponse{}
						patch := mockey.Mock((*fakeViewQueryServiceClient).StatisticsOnView).Return(response, scenario.err).Build()
						defer patch.UnPatch()
						var got *viewpb.StatisticsOnViewResponse
						got, err = client.StatisticsOnView(ctx, node, &viewpb.StatisticsOnViewRequest{ShardId: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()})
						require.Same(t, response, got)
						require.Equal(t, 1, patch.Times())
					}
					require.ErrorIs(t, err, scenario.err)
					if node.NodeType() == qviews.NodeTypeQueryNode && classifyQueryError(scenario.err) == queryViewFailure {
						require.Contains(t, b.views[key.ShardID.VChannel], key)
						require.Contains(t, attempt.retry.failedViews, key)
						require.Empty(t, b.nodes)
					} else {
						require.Empty(t, b.nodes)
						require.Empty(t, b.views)
						require.Empty(t, attempt.retry.failedNodes)
						require.Empty(t, attempt.retry.failedViews)
					}
				})
			}
		}
	}
}

func TestRetainedStreamingNodeRPCDoesNotCreateViewExclusion(t *testing.T) {
	b := NewQueryViewCircuitBreaker(QueryViewCircuitBreakerConfig{})
	client := &circuitBreakingViewClient{owner: &shardViewQueryClient{breaker: b}}
	key := breakerTestKey("p_1v0", 1, 1, 1)
	failure := viewerror.NewViewInvalidated("old WAL owner closed")
	_, err := observeViewRPC(context.Background(), client, qviews.NewStreamingNodeFromVChannel(key.ShardID.VChannel), 0, key.ShardID.IntoProto(), key.QueryViewVersion.IntoProto(), func() (int, error) { return 0, failure })
	require.ErrorIs(t, err, failure)
	_, next := beginBreakerTest(t, b, key.ShardID.VChannel)
	require.Empty(t, next.constraints.ExcludedQueryViews)
	require.Empty(t, next.constraints.ExcludedQueryNodeIds)
}

func TestStreamingWorkerAttributionPrefersActualServer(t *testing.T) {
	key := breakerTestKey("p_1v0", 3, 5, 8)
	b := NewQueryViewCircuitBreaker(QueryViewCircuitBreakerConfig{})
	client := &circuitBreakingViewClient{owner: &shardViewQueryClient{breaker: b}}
	sn := qviews.NewStreamingNodeFromVChannel(key.ShardID.VChannel)
	for _, server := range []int64{11, 12} {
		ctx, attempt := beginBreakerTest(t, b, key.ShardID.VChannel)
		ctx = contextutil.WithQueryWALReplica(ctx, &types.PChannelInfoAssigned{Node: types.StreamingNodeInfo{ServerID: 11}})
		_, err := observeViewRPC(ctx, client, sn, 0, key.ShardID.IntoProto(), key.QueryViewVersion.IntoProto(), func() (int, error) {
			if server == 11 {
				return 0, merr.ErrServiceUnavailable
			}
			info := &viewpb.RPCRequestContext{Method: viewpb.ViewQueryService_QueryOnView_FullMethodName, Target: &viewpb.RPCRequestContext_StreamingNode{StreamingNode: &viewpb.StreamingNodeRequestContext{NodeId: server}}}
			return 0, viewerror.AttachRPCContext(viewerror.NewGRPCStatusFromError(merr.ErrServiceUnavailable).Err(), info)
		})
		var failure *workNodeFailure
		require.ErrorAs(t, err, &failure)
		require.Equal(t, server, failure.nodeID)
		require.Equal(t, key.ShardID, failure.shardID)
		require.Equal(t, key.QueryViewVersion, failure.version)
		require.Equal(t, queryTransient, classifyQueryError(err))
		require.True(t, attempt.retry.WorkerAttributedFailure())
		require.Empty(t, attempt.retry.failedNodes)
		require.Empty(t, attempt.retry.shards, "a WAL worker must not create a QN avoidance")
	}
}
