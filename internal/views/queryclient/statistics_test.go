package queryclient

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func statisticsResponse(version int64, rows int64, nodes ...int64) *viewpb.GetQueryPlanResponse {
	plan := &viewpb.QueryPlan{
		ShardId: &viewpb.ShardID{ReplicaId: 3, Vchannel: "p_1v0"},
		Version: &viewpb.QueryViewVersion{QueryVersion: version, DataVersion: &viewpb.DataVersion{StreamingVersion: 1}},
		Mvcc:    &viewpb.QueryPlanMVCC{GrowingTimetick: 99, TransformingTimetick: 99},
		Request: &viewpb.QueryPlan_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{PartitionIds: []int64{10}}},
	}
	for _, id := range nodes {
		plan.WorkNodes = append(plan.WorkNodes, &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: id}}})
	}
	return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan, GrowingInlineResponse: &viewpb.GrowingInlineResponse{
		Response: &viewpb.GrowingInlineResponse_StatisticsResponse{StatisticsResponse: &viewpb.StatisticsOnViewResponse{RowCount: rows}},
	}}}
}

func TestStatisticsRetriesEntireShardAndJoinsLateResults(t *testing.T) {
	setupTestReplicaRouting(t)
	mockey.PatchConvey("a retired View cannot contribute to its successor's count", t, func() {
		plans := 0
		lateFinished := false
		started := make(chan struct{})
		mockey.Mock((*fakeQueryPlanClient).GetQueryPlan).To(func(_ *fakeQueryPlanClient, _ context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			require.EqualValues(t, 1, shard.ReplicaID)
			require.IsType(t, &viewpb.GetQueryPlanRequest_BarrierMvcc{}, req.GetMvcc())
			require.EqualValues(t, 99, req.GetBarrierMvcc())
			plans++
			if plans == 1 {
				return statisticsResponse(1, 5, 11, 12), nil
			}
			require.True(t, lateFinished, "old workers must finish before another SN sample")
			return statisticsResponse(2, 7, 11, 12), nil
		}).Build()
		mockey.Mock((*compositeViewQueryServiceClient).StatisticsOnView).To(func(_ *compositeViewQueryServiceClient, ctx context.Context, node qviews.WorkNode, req *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error) {
			require.EqualValues(t, 3, req.GetShardId().GetReplicaId())
			require.Equal(t, []int64{10}, req.GetPartitionIds())
			require.EqualValues(t, 99, req.GetMvcc().GetTransformingTimetick())
			id := node.(qviews.QueryNode).ID
			if req.GetVersion().GetQueryVersion() == 1 {
				if id == 11 {
					close(started)
					<-ctx.Done()
					lateFinished = true
					return &viewpb.StatisticsOnViewResponse{RowCount: 100}, nil
				}
				<-started
				return nil, viewerror.NewViewInvalidated("handoff")
			}
			return &viewpb.StatisticsOnViewResponse{RowCount: (id - 9) * 10}, nil
		}).Build()
		client := newShardViewQueryClient(2, &fakeQueryPlanClient{}, &compositeViewQueryServiceClient{})
		rows, err := client.statistics(t.Context(), "p_1v0", 1, &viewpb.StatisticsRequest{}, 99)
		require.NoError(t, err)
		require.EqualValues(t, 57, rows)
		require.Equal(t, 2, plans)
	})
}

func TestStatisticsEmptyAndGrowingOnlyShards(t *testing.T) {
	setupTestReplicaRouting(t)
	for _, count := range []int64{0, 42} {
		response := statisticsResponse(1, count)
		// Even zero rows must remain distinguishable from an omitted inline result.
		wire, err := proto.Marshal(response)
		require.NoError(t, err)
		decoded := &viewpb.GetQueryPlanResponse{}
		require.NoError(t, proto.Unmarshal(wire, decoded))
		client := newShardViewQueryClient(1, &fakeQueryPlanClient{plan: decoded.Primary.Plan, growingInlineResponse: decoded.Primary.GrowingInlineResponse}, nil)
		rows, err := client.statistics(t.Context(), "p_1v0", 1, &viewpb.StatisticsRequest{}, 99)
		require.NoError(t, err)
		require.Equal(t, count, rows)
	}
}

func TestStatisticsRejectsMissingSNResult(t *testing.T) {
	setupTestReplicaRouting(t)
	response := statisticsResponse(1, 0)
	response.Primary.GrowingInlineResponse = nil
	client := newShardViewQueryClient(1, &fakeQueryPlanClient{plan: response.Primary.Plan, growingInlineResponse: response.Primary.GrowingInlineResponse}, nil)
	_, err := client.statistics(t.Context(), "p_1v0", 1, &viewpb.StatisticsRequest{}, 99)
	require.ErrorContains(t, err, "misses growing result")
}

func TestStatisticsCollectionAggregatesAndPropagatesFailure(t *testing.T) {
	setupTestReplicaRouting(t)
	mockey.PatchConvey("collection statistics combine one result per shard and return no partial count", t, func() {
		var shardErr error
		mockey.Mock((*shardViewQueryClient).statistics).To(func(_ *shardViewQueryClient, _ context.Context, channel string, collectionID int64, req *viewpb.StatisticsRequest, barrierMVCC uint64) (int64, error) {
			require.EqualValues(t, 1, collectionID)
			require.EqualValues(t, 99, barrierMVCC)
			if channel == "b" {
				return 7, shardErr
			}
			return 5, nil
		}).Build()
		resolver := &legacyResolver{vchannels: []string{"a", "b"}}
		client := &legacyClient{shardClient: &shardViewQueryClient{}, shardResolver: resolver}
		req := &viewpb.StatisticsRequest{}
		rows, err := client.Statistics(t.Context(), 1, req, 99)
		require.NoError(t, err)
		require.EqualValues(t, 12, rows)
		shardErr = context.DeadlineExceeded
		rows, err = client.Statistics(t.Context(), 1, req, 99)
		require.True(t, errors.Is(err, context.DeadlineExceeded))
		require.Zero(t, rows)
		mockey.Mock((*legacyResolver).ResolveVChannels).Return(nil, context.Canceled).Build()
		_, err = client.Statistics(t.Context(), 1, req, 99)
		require.True(t, errors.Is(err, context.Canceled))
	})
}

type splitReadResolver struct {
	legacyResolver
	fresh []string
}

func (s *splitReadResolver) RefreshVChannels(context.Context, int64) ([]string, error) {
	return s.fresh, nil
}

func TestStatisticsReplansCollectionAfterRetiredSource(t *testing.T) {
	setupTestReplicaRouting(t)
	firstU := make(chan struct{})
	var unchangedReads atomic.Int32
	planClient := &legacyPlanClient{getQueryPlan: func(ctx context.Context, id qviews.ShardID, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		var n int64
		switch id.VChannel {
		case "p_1v0":
			if unchangedReads.Add(1) == 1 {
				close(firstU)
				n = 100
			} else {
				n = 10
			}
		case "p_1v1":
			<-firstU
			return nil, viewerror.NewViewInvalidated("source retired")
		case "p_1v2":
			n = 20
		case "p_1v3":
			n = 30
		}
		response := statisticsResponse(1, n)
		response.Primary.Plan.ShardId = id.IntoProto()
		return response, nil
	}}
	directory := &splitReadResolver{legacyResolver: legacyResolver{vchannels: []string{"p_1v0", "p_1v1"}}, fresh: []string{"p_1v0", "p_1v2", "p_1v3"}}
	client := &legacyClient{shardResolver: directory, shardClient: newShardViewQueryClient(1, planClient, nil)}
	n, err := client.Statistics(t.Context(), 1, &viewpb.StatisticsRequest{}, 0)
	require.NoError(t, err)
	require.EqualValues(t, 60, n)
	require.EqualValues(t, 2, unchangedReads.Load())
}

type refreshCallbackResolver struct {
	legacyResolver
	refresh func(context.Context, int64) ([]string, error)
}

func (s *refreshCallbackResolver) RefreshVChannels(ctx context.Context, id int64) ([]string, error) {
	return s.refresh(ctx, id)
}

func TestStatisticsDiscardsPartialCountWhenTopologyRefreshCannotFinish(t *testing.T) {
	setupTestReplicaRouting(t)
	for _, cancelOnRefresh := range []bool{false, true} {
		name := "Describe failed"
		if cancelOnRefresh {
			name = "caller canceled after Describe"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			failure := errors.New("read topology unavailable")
			directory := &refreshCallbackResolver{legacyResolver: legacyResolver{vchannels: []string{"p_1v0", "p_1v1"}}, refresh: func(context.Context, int64) ([]string, error) {
				if cancelOnRefresh {
					cancel(failure)
					return []string{"p_1v0", "p_1v2", "p_1v3"}, nil
				}
				return nil, failure
			}}
			unchanged := make(chan struct{})
			plan := &legacyPlanClient{getQueryPlan: func(ctx context.Context, id qviews.ShardID, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
				switch id.VChannel {
				case "p_1v0":
					close(unchanged)
					response := statisticsResponse(1, 100)
					response.Primary.Plan.ShardId = id.IntoProto()
					return response, nil
				case "p_1v1":
					select {
					case <-unchanged:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					return nil, viewerror.NewViewInvalidated("source retired")
				default:
					t.Errorf("unexpected post-failure plan for %s", id.VChannel)
					return nil, failure
				}
			}}
			client := &legacyClient{shardResolver: directory, shardClient: newShardViewQueryClient(1, plan, nil)}
			n, err := client.Statistics(ctx, 1, &viewpb.StatisticsRequest{}, 0)
			require.ErrorIs(t, err, failure)
			require.Zero(t, n)
		})
	}
}
