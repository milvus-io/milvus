package queryclient

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/queryclient/reducer"
	"github.com/milvus-io/milvus/internal/views/queryclient/renderer"
	"github.com/milvus-io/milvus/internal/views/queryclient/reranker"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The generic entry points accept builders supplied by the hosting process.
type (
	retryRankBuilder     struct{}
	retryRenderBuilder   struct{}
	retrySearchBuilder   struct{}
	retryRetrieveBuilder struct{}
)

func (*retryRankBuilder) Build(context.Context, *reranker.BuildRequest) (reranker.Reranker, error) {
	panic("mockey")
}

func (*retryRenderBuilder) Build(context.Context, *renderer.BuildRequest) (renderer.Renderer, error) {
	panic("mockey")
}

func (*retrySearchBuilder) Build(*internalpb.SearchRequest) (reducer.SearchResultReducer, error) {
	panic("mockey")
}

func (*retryRetrieveBuilder) Build(*internalpb.RetrieveRequest) (reducer.RetrieveResultReducer, error) {
	panic("mockey")
}

func TestViewQueryClientStageAttribution(t *testing.T) {
	for _, scenario := range []string{"success", "worker", "reducer"} {
		t.Run(scenario, func(t *testing.T) {
			mockey.PatchConvey("only an authoritative worker error can authorize a whole retry", t, func() {
				mockey.Mock((*retryRankBuilder).Build).Return(nil, nil).Build()
				mockey.Mock((*retryRenderBuilder).Build).Return(renderer.NewNoopRenderer(), nil).Build()
				mockey.Mock((*retrySearchBuilder).Build).Return(fakeSearchResultReducer{}, nil).Build()
				mockey.Mock((*retryRetrieveBuilder).Build).Return(newLegacyQueryCollector(), nil).Build()
				var localErr error
				if scenario == "reducer" {
					localErr = merr.ErrServiceUnavailable
				}
				mockey.Mock(fakeSearchResultReducer.Finish).Return(&internalpb.SearchResults{}, localErr).Build()
				mockey.Mock((*legacyQueryCollector).Finish).Return(&internalpb.RetrieveResults{}, localErr).Build()
				channels := []string{"p_1v0", "p_1v1"}
				var r *QueryRetryContext
				source := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					assert.Same(t, r, QueryRetryContextFromContext(ctx))
					id := int64(11)
					if req.PrimaryOnly {
						id = 12
					}
					resp := retrySearchPlan(vc, 1, id, false)
					if req.GetLegacyRetrieveRequest() != nil {
						resp = testResponse(legacyQueryPlan(qviews.ShardID{VChannel: vc, ReplicaID: 1}, qviews.NewQueryNode(id)))
					}
					return resp, nil
				}}
				workerError := func(ctx context.Context, node qviews.WorkNode, shard *viewpb.ShardID) error {
					assert.Same(t, r, QueryRetryContextFromContext(ctx))
					if shard.GetVchannel() == channels[0] && node == qviews.NewQueryNode(11) {
						if scenario == "worker" {
							return merr.WrapErrParameterInvalidMsg("invalid expression")
						}
						return viewerror.NewOnShutdownError("moved")
					}
					return nil
				}
				service := &legacyServiceClient{
					searchOnView: func(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
						return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, workerError(ctx, node, req.ShardId)
					},
					queryOnView: func(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
						return &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Success(), AllRetrieveCount: 1}}, workerError(ctx, node, req.ShardId)
					},
				}
				client := NewViewQueryClient(Config{CircuitBreaker: NewCircuitBreaker(CircuitBreakerConfig{})},
					testSNTransport(source, service), fakeQNTransport{service}, &legacyResolver{vchannels: channels}, NewDefaultFieldFetchPlanner(),
					&retryRankBuilder{}, &retryRenderBuilder{}, &retrySearchBuilder{}, &retryRetrieveBuilder{}, nil)
				defer client.Close()
				require.Equal(t, 3, client.Legacy().MaxRetries())
				for _, query := range []bool{false, true} {
					r = NewQueryRetryContext()
					ctx := WithQueryRetryContext(t.Context(), r)
					var err error
					if query {
						_, err = client.Query(ctx, &QueryRequest{Req: &internalpb.RetrieveRequest{CollectionID: 1}})
					} else {
						_, err = client.Search(ctx, &SearchRequest{Req: &internalpb.SearchRequest{CollectionID: 1}})
					}
					if scenario == "success" {
						require.NoError(t, err)
					} else {
						requireBusinessError(t, err)
					}
					require.Equal(t, scenario == "worker", r.WorkerAttributedFailure())
					if scenario != "worker" {
						require.Contains(t, r.failedNodes, int64(11))
						require.Equal(t, 2, r.ShardAttempts(1, channels[0]))
					}
				}
			})
		})
	}
}
