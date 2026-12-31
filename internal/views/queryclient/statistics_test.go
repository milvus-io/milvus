package queryclient

import (
	"context"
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
	plan := &fixturePlan{
		ShardId:        &viewpb.ShardID{ReplicaId: 3, Vchannel: "p_1v0"},
		Version:        &viewpb.QueryViewVersion{QueryVersion: version, DataVersion: &viewpb.DataVersion{StreamingVersion: 1}},
		Mvcc:           &viewpb.QueryPlanMVCC{GrowingTimetick: 99, TransformingTimetick: 99},
		QueryPlanGroup: &viewpb.QueryPlanGroup{Request: &viewpb.QueryPlanGroup_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{PartitionIds: []int64{10}}}},
	}
	for _, id := range nodes {
		plan.WorkNodes = append(plan.WorkNodes, &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: id}}})
	}
	plan.GrowingInlineResponse = &viewpb.GrowingInlineResponse{
		Response: &viewpb.GrowingInlineResponse_StatisticsResponse{StatisticsResponse: &viewpb.StatisticsOnViewResponse{RowCount: rows}},
	}
	return testResponse(plan)
}

func TestStatisticsRetriesEntireShardAndJoinsLateResults(t *testing.T) {
	mockey.PatchConvey("a retired View cannot contribute to its successor's count", t, func() {
		plans := 0
		lateFinished := false
		started := make(chan struct{})
		mockey.Mock((*fakeQueryPlanClient).getPlan).To(func(_ *fakeQueryPlanClient, _ context.Context, shard string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			require.Equal(t, "p_1v0", shard)
			require.True(t, req.PrimaryOnly)
			require.IsType(t, &viewpb.GetQueryPlanRequest_BarrierMvcc{}, req.GetMvcc())
			require.EqualValues(t, 99, req.GetBarrierMvcc())
			plans++
			if plans == 1 {
				return statisticsResponse(1, 5, 11, 12), nil
			}
			require.True(t, lateFinished, "old workers must finish before another SN sample")
			return statisticsResponse(2, 7, 11, 12), nil
		}).Build()
		mockey.Mock((*fakeViewQueryServiceClient).StatisticsOnView).To(func(_ *fakeViewQueryServiceClient, ctx context.Context, node qviews.WorkNode, req *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error) {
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
		client := newTestShard(2, &fakeQueryPlanClient{}, &fakeViewQueryServiceClient{})
		rows, err := client.statistics(t.Context(), "p_1v0", 1, &viewpb.StatisticsRequest{}, 99)
		require.NoError(t, err)
		require.EqualValues(t, 57, rows)
		require.Equal(t, 2, plans)
	})
}

func TestStatisticsEmptyAndGrowingOnlyShards(t *testing.T) {
	for _, count := range []int64{0, 42} {
		response := statisticsResponse(1, count)
		// Even zero rows must remain distinguishable from an omitted inline result.
		wire, err := proto.Marshal(response)
		require.NoError(t, err)
		decoded := &viewpb.GetQueryPlanResponse{}
		require.NoError(t, proto.Unmarshal(wire, decoded))
		client := newTestShard(1, &fakeQueryPlanClient{plan: fixtureFromResponse(decoded, "p_1v0"), growingInlineResponse: decoded.Groups[0].GrowingInlineResponse}, &fakeViewQueryServiceClient{})
		rows, err := client.statistics(t.Context(), "p_1v0", 1, &viewpb.StatisticsRequest{}, 99)
		require.NoError(t, err)
		require.Equal(t, count, rows)
	}
}

func TestStatisticsRejectsMissingSNResult(t *testing.T) {
	response := statisticsResponse(1, 0)
	response.Groups[0].GrowingInlineResponse = nil
	client := newTestShard(1, &fakeQueryPlanClient{plan: fixtureFromResponse(response, "p_1v0"), growingInlineResponse: response.Groups[0].GrowingInlineResponse}, &fakeViewQueryServiceClient{})
	_, err := client.statistics(t.Context(), "p_1v0", 1, &viewpb.StatisticsRequest{}, 99)
	require.ErrorContains(t, err, "misses growing result")
}

// Wire validation normally rejects these cases in Phase 1. Inject a bad
// local projection to exercise the dispatch boundary independently.
func TestStatisticsRejectsInvalidPreparedPlan(t *testing.T) {
	for _, missing := range []bool{true, false} {
		resp := statisticsResponse(1, 42, 11)
		projected := &executionPlan{QueryPlanGroup: statisticsResponse(1, 42).Groups[0]}
		want := "non-QueryNode worker"
		if missing {
			projected.GrowingInlineResponse = nil
			want = "misses growing result"
		} else {
			projected.WorkNodes = []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}}}
		}
		t.Run(want, func(t *testing.T) {
			defer mockey.Mock((*fakeQueryPlanClient).getPlan).Return(resp, nil).Build().UnPatch()
			prepare := mockey.Mock(prepareRoute).Return(&plannedShard{plan: &ShardPlan{}, response: projected}).Build()
			defer prepare.UnPatch()
			client := newTestShard(2, &fakeQueryPlanClient{}, &fakeViewQueryServiceClient{})
			defer client.Close()
			rows, err := client.statistics(t.Context(), "p_1v0", 1, &viewpb.StatisticsRequest{}, 99)
			require.ErrorContains(t, err, want)
			require.Zero(t, rows)
			require.Equal(t, 1, prepare.Times())
		})
	}
}

func TestStatisticsCollectionAggregatesAndPropagatesFailure(t *testing.T) {
	mockey.PatchConvey("collection statistics combine one result per shard and return no partial count", t, func() {
		var shardErr error
		mockey.Mock((*shardExecutor).statistics).To(func(_ *shardExecutor, _ context.Context, channel string, collectionID int64, req *viewpb.StatisticsRequest, barrierMVCC uint64) (int64, error) {
			require.EqualValues(t, 1, collectionID)
			require.EqualValues(t, 99, barrierMVCC)
			if channel == "b" {
				return 7, shardErr
			}
			return 5, nil
		}).Build()
		resolver := &legacyResolver{vchannels: []string{"a", "b"}}
		client := &legacyClient{shardClient: newTestShard(1, nil, nil), shardResolver: resolver}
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

func TestStatisticsLocalSwitchResetsInlineAndWorkers(t *testing.T) {
	resp := statisticsResponse(1, 5, 11)
	older := statisticsResponse(2, 7, 12).Groups[0]
	older.DataVersion.StreamingVersion = 0
	older.Routes[0].ReplicaId = 4
	resp.Groups = append(resp.Groups, older)
	planner := mockey.Mock((*fakeQueryPlanClient).getPlan).Return(resp, nil).Build()
	defer planner.UnPatch()
	defer mockey.Mock((*fakeViewQueryServiceClient).StatisticsOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, node qviews.WorkNode, _ *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error) {
		if node.(qviews.QueryNode).ID == 11 {
			return nil, viewerror.NewViewInvalidated("retired")
		}
		return &viewpb.StatisticsOnViewResponse{RowCount: 20}, nil
	}).Build().UnPatch()
	client := newTestShard(2, &fakeQueryPlanClient{}, &fakeViewQueryServiceClient{})
	client.selector = firstReplicaSelector{}
	defer client.Close()
	rows, err := client.statistics(t.Context(), "p_1v0", 1, &viewpb.StatisticsRequest{}, 99)
	require.NoError(t, err)
	require.EqualValues(t, 27, rows)
	require.Equal(t, 1, planner.Times())
}
