package queryclient

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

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
							plan.Plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: req.GetLegacyRetrieveRequest()}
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
