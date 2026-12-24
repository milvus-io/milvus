package queryclient

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonpb "github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestIteratorViewOpenRetainsSuccessfulStreamPlan(t *testing.T) {
	setupTestReplicaRouting(t)
	channel := "by-dev-rootcoord-dml_0_100v0"
	attempts := 0
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		assert.NotNil(t, req.IteratorView)
		assert.Nil(t, req.IteratorView.GetVersion())
		assert.True(t, req.PrimaryOnly)
		attempts++
		plan := legacySearchPlan(shard, qviews.NewQueryNode(11))
		id := "unused"
		if attempts > 1 {
			plan.Version.QueryVersion++
			id = "successful"
		}
		return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan, IteratorLeaseId: id}}, nil
	}}
	service := &legacyServiceClient{searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
		if req.GetVersion().GetQueryVersion() == 1 {
			return &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: status.Error(codes.Unavailable, "before first chunk")}}}, nil
		}
		return &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: newTestSearchChunk(1, []int64{10}, []float32{0.9})}}}, nil
	}}
	client := NewLegacyViewQueryClient(ViewQueryClientConfig{MaxRetries: 2}, planner, service, &legacyResolver{vchannels: []string{channel}})
	result, err := client.Legacy().Search(t.Context(), &LegacySearchRequest{
		Req:            &internalpb.SearchRequest{CollectionID: 100, IsIterator: true, Nq: 1, Topk: 1, MetricType: "IP"},
		AllowStreaming: true, ReduceStreamChunkBytes: 128, BarrierMVCC: 42,
		IteratorSnapshot: &viewpb.SearchIteratorSnapshot{},
	})
	require.NoError(t, err)
	_, err = result.Stream.Recv()
	require.NoError(t, err)
	require.NoError(t, result.Stream.Close())
	require.Equal(t, 2, attempts)
	require.Equal(t, "successful", result.GetPlans()[0].IteratorLeaseID)
	require.EqualValues(t, 2, result.GetPlans()[0].Version.QueryVersion)
}

func TestIteratorViewRetryUsesOnlyPinnedReplica(t *testing.T) {
	setupTestReplicaRouting(t)
	shard := qviews.ShardID{ReplicaID: 73, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	pin := &viewpb.SearchIteratorView{ReplicaId: shard.ReplicaID, Version: &viewpb.QueryViewVersion{QueryVersion: 1}, LeaseId: "lease"}
	for _, stream := range []bool{false, true} {
		var requests []*viewpb.GetQueryPlanRequest
		primary := &viewpb.PlannedQuery{Plan: legacySearchPlan(shard, qviews.NewQueryNode(11)), IteratorLeaseId: pin.LeaseId}
		planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, id qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			assert.Equal(t, shard, id)
			requests = append(requests, proto.CloneOf(req))
			if len(requests) == 1 {
				return nil, status.Error(codes.Unavailable, "transient planning failure")
			}
			return &viewpb.GetQueryPlanResponse{Primary: proto.CloneOf(primary)}, nil
		}}
		service := &legacyServiceClient{searchResults: map[string]*internalpb.SearchResults{
			shard.VChannel: newTestSearchChunk(1, []int64{10}, []float32{0.9}),
		}}
		client := NewLegacyViewQueryClient(ViewQueryClientConfig{MaxRetries: 2}, planner, service, &legacyResolver{vchannels: []string{shard.VChannel}})
		req := &LegacySearchRequest{
			Req:            &internalpb.SearchRequest{CollectionID: 100, IsIterator: true, Nq: 1, Topk: 1, MetricType: "IP"},
			AllowStreaming: stream, ReduceStreamChunkBytes: 128, BarrierMVCC: 42,
			IteratorSnapshot: &viewpb.SearchIteratorSnapshot{Position: "c1:position", Views: map[string]*viewpb.SearchIteratorView{shard.VChannel: pin}},
		}
		result, err := client.Legacy().Search(t.Context(), req)
		require.NoError(t, err)
		if stream {
			_, err = result.Stream.Recv()
			require.NoError(t, err)
			require.NoError(t, result.Stream.Close())
		}
		require.Len(t, requests, 2)
		for _, planReq := range requests {
			require.True(t, planReq.PrimaryOnly)
			require.False(t, planReq.BypassHandoff)
			require.True(t, proto.Equal(pin, planReq.IteratorView))
			require.EqualValues(t, 42, planReq.GetBarrierMvcc())
		}
		require.Equal(t, pin.LeaseId, result.GetPlans()[0].IteratorLeaseID)

		primary.Plan.Version.QueryVersion++
		_, err = client.Legacy().Search(t.Context(), req)
		require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
		primary.Plan.Version.QueryVersion--
		primary.IteratorLeaseId = ""
		_, err = client.Legacy().Search(t.Context(), req)
		require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
		require.Len(t, requests, 4)
		req.IteratorSnapshot.Views = nil
		_, err = client.Legacy().Search(t.Context(), req)
		require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
		require.Len(t, requests, 4, "reject a changed topology before planning")
	}
}

func TestShardSearchReturnsQueryPlanMVCCForRequery(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	mvcc := &viewpb.QueryPlanMVCC{
		GrowingTimetick:      100,
		TransformingTimetick: 90,
	}
	version := &viewpb.QueryViewVersion{
		QueryVersion: 10,
	}
	queryNode := qviews.NewQueryNode(11)
	planClient := &fakeQueryPlanClient{
		plan: &viewpb.QueryPlan{
			ShardId: shardID.IntoProto(),
			Version: version,
			Mvcc:    mvcc,
			Request: &viewpb.QueryPlan_LegacySearchRequest{
				LegacySearchRequest: &internalpb.SearchRequest{},
			},
			WorkNodes: []*viewpb.QueryPlanWorkNode{
				{
					Node: &viewpb.QueryPlanWorkNode_QueryNode{
						QueryNode: &viewpb.QueryWorkNode{NodeId: queryNode.ID},
					},
				},
			},
		},
	}
	selection := &viewpb.SegmentSelection{SegmentIds: []int64{100}, Mode: viewpb.SegmentSelection_Exclude}
	subSelections := []*viewpb.SegmentSelection{{SegmentIds: []int64{101}, Mode: viewpb.SegmentSelection_Include}, {Mode: viewpb.SegmentSelection_All}}
	planClient.source = &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "by-dev-rootcoord-dml_0", WALReplicaID: 9}}
	planClient.executionSummary = &viewpb.ExecutionSummary{GlobalOptimizer: &viewpb.GlobalOptimizerExecutionSummary{Flags: 1 << viewpb.GlobalOptimizerExecutionSummary_PrunedByScalarFiltering}}
	planClient.plan.WorkNodes[0].SegmentSelection = selection
	planClient.plan.WorkNodes[0].SubSelections = subSelections
	queryService := &fakeViewQueryServiceClient{}
	client := newShardViewQueryClient(
		1,
		planClient,
		queryService,
	)

	shardPlan, err := client.Search(context.Background(), &ShardSearchRequest{
		VChannel: shardID.VChannel,
		Req: &internalpb.SearchRequest{
			CollectionID:     100,
			ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
			Nq:               1,
			Topk:             1,
			MetricType:       "IP",
		},
		Reducer: fakeSearchResultReducer{},
	})
	require.NoError(t, err)

	require.True(t, proto.Equal(selection, queryService.searchReq.GetSegmentSelection()))
	require.Equal(t, subSelections, queryService.searchReq.GetSubSelections())
	require.Equal(t, planClient.plan.WorkNodes, shardPlan.Selections)
	require.True(t, proto.Equal(planClient.executionSummary, shardPlan.ExecutionSummary))
	require.Equal(t, planClient.source, shardPlan.walReplica)
	require.True(t, proto.Equal(mvcc, shardPlan.Mvcc))
	require.True(t, proto.Equal(mvcc, queryService.searchReq.GetMvcc()))
	require.Equal(t, mvcc.GetTransformingTimetick(), queryService.searchReq.GetLegacyReq().GetMvccTimestamp())
}

func TestSessionSearchPreservesGuaranteeForShardPlanning(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	planClient := &fakeQueryPlanClient{
		plan: newTestSearchQueryPlan(shardID, &viewpb.QueryPlanMVCC{
			GrowingTimetick:      100,
			TransformingTimetick: 90,
		}),
	}
	queryService := &fakeViewQueryServiceClient{}
	client := newShardViewQueryClient(
		1,
		planClient,
		queryService,
	)

	_, err := client.Search(context.Background(), &ShardSearchRequest{
		VChannel: shardID.VChannel,
		Req: &internalpb.SearchRequest{
			CollectionID:       100,
			ConsistencyLevel:   commonpb.ConsistencyLevel_Session,
			GuaranteeTimestamp: 999,
			Nq:                 1,
			Topk:               1,
			MetricType:         "IP",
		},
		Reducer: fakeSearchResultReducer{},
	})
	require.NoError(t, err)

	require.Equal(t, commonpb.ConsistencyLevel_Session, planClient.planReq.GetConsistencyLevel())
	require.EqualValues(t, 999, planClient.planReq.GetLegacySearchRequest().GetGuaranteeTimestamp())
	require.Nil(t, planClient.planReq.GetQueryPlanMvcc())
	require.Equal(t, 0, planClient.mvccReqCount)
}

func TestStrongSearchAlwaysTargetsPrimary(t *testing.T) {
	setupTestReplicaRouting(t)
	vchannel := "by-dev-rootcoord-dml_0_100v0"
	primaryShardID := qviews.ShardID{ReplicaID: 1, VChannel: vchannel}
	planClient := &fakeQueryPlanClient{plan: newTestSearchQueryPlan(primaryShardID, &viewpb.QueryPlanMVCC{
		GrowingTimetick:      100,
		TransformingTimetick: 90,
	})}
	queryService := &fakeViewQueryServiceClient{}
	client := newShardViewQueryClient(
		1,
		planClient,
		queryService,
	)

	_, err := client.Search(context.Background(), &ShardSearchRequest{
		VChannel: vchannel,
		Req: &internalpb.SearchRequest{
			CollectionID:       100,
			ConsistencyLevel:   commonpb.ConsistencyLevel_Strong,
			GuaranteeTimestamp: 999,
			Nq:                 1,
			Topk:               1,
			MetricType:         "IP",
		},
		Reducer: fakeSearchResultReducer{},
	})
	require.NoError(t, err)

	// The client always targets the primary replica: the plan request carries
	// the primary shard ID and strong consistency is satisfied by the primary's
	// WAL directly, without a cross-replica MVCC round trip.
	require.Equal(t, primaryShardID.IntoProto(), planClient.planReq.GetShardId())
	require.Equal(t, commonpb.ConsistencyLevel_Strong, planClient.planReq.GetConsistencyLevel())
	require.Nil(t, planClient.planReq.GetQueryPlanMvcc())
	require.Equal(t, 0, planClient.mvccReqCount)
}

func TestShardStreamsRejectCanceledContextBeforePlanning(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	client := newShardViewQueryClient(1, nil, nil)
	_, _, err := client.SearchStreams(ctx, &ShardSearchRequest{Req: &internalpb.SearchRequest{}}, 1024)
	require.ErrorIs(t, err, context.Canceled)
	_, _, err = client.QueryStream(ctx, &ShardQueryRequest{Req: &internalpb.RetrieveRequest{}}, 1024)
	require.ErrorIs(t, err, context.Canceled)
}

func TestShardSearchStreamReturnsPerVChannelReduceStream(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	leftNode := qviews.NewQueryNode(11)
	rightNode := qviews.NewQueryNode(12)
	request := newTestSearchRequest(3)
	request.PlaceholderGroup = []byte("vectors")
	request.SerializedExprPlan = annPlan(t, 101, &planpb.QueryInfo{Topk: 3})
	plan := newTestSearchQueryPlan(shardID, &viewpb.QueryPlanMVCC{})
	plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.Clone(request).(*internalpb.SearchRequest)}
	planResponse := &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}
	qviews.OmitUnchangedQueryPayloads(planResponse, &viewpb.GetQueryPlanRequest{
		Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: request},
	})
	plan.WorkNodes = []*viewpb.QueryPlanWorkNode{
		{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: leftNode.ID}}},
		{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: rightNode.ID}}},
	}

	leftStream := &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: newTestSearchChunk(3, []int64{1, 2}, []float32{0.9, 0.8})}}}
	rightStream := &fakeSearchStream{recv: []fakeSearchStreamRecv{
		{chunk: newTestSearchChunk(3, []int64{1}, []float32{0.85})},
		{chunk: newTestSearchChunk(3, []int64{3}, []float32{0.7})},
	}}
	source := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{WALReplicaID: 7}}
	queryService := &fakeViewQueryServiceClient{
		searchOnViewStream: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
			assert.Same(t, source, contextutil.QueryWALReplica(ctx))
			switch node.Key() {
			case leftNode.Key():
				return leftStream, nil
			case rightNode.Key():
				return rightStream, nil
			default:
				return nil, errors.New("unexpected work node")
			}
		},
	}
	planClient := &fakeQueryPlanClient{plan: plan, source: source, clientOptimizeInfo: planResponse.Primary.ClientOptimizeInfo}
	client := newShardViewQueryClient(1, planClient, queryService)

	request.ConsistencyLevel = commonpb.ConsistencyLevel_Customized
	request.GuaranteeTimestamp = 123
	streams, shardPlan, err := client.SearchStreams(context.Background(), &ShardSearchRequest{
		VChannel: shardID.VChannel,
		Req:      request,
	}, 20)

	require.NoError(t, err)
	require.Len(t, streams, 1)
	stream := streams[0]
	require.Equal(t, shardID, shardPlan.ShardID)
	require.Equal(t, uint64(123), planClient.planReq.GetBarrierMvcc())
	require.Equal(t, int64(20), queryService.searchReq.GetStreamChunkBytes())
	require.Equal(t, request.GetPlaceholderGroup(), queryService.searchReq.GetLegacyReq().GetPlaceholderGroup())
	require.Equal(t, request.GetSerializedExprPlan(), queryService.searchReq.GetLegacyReq().GetSerializedExprPlan())
	chunk, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, chunk.GetResultData().GetIds().GetIntId().GetData())
	require.Equal(t, []float32{0.9, 0.8}, chunk.GetResultData().GetScores())
	chunk, err = stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{3}, chunk.GetResultData().GetIds().GetIntId().GetData())
	require.Equal(t, []float32{0.7}, chunk.GetResultData().GetScores())
	chunk, err = stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 1, leftStream.closeCount())
	require.Equal(t, 1, rightStream.closeCount())
}

func TestShardQueryStreamReturnsPerVChannelReduceStream(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	leftNode := qviews.NewQueryNode(11)
	rightNode := qviews.NewQueryNode(12)
	request := &internalpb.RetrieveRequest{CollectionID: 100, IsIterator: true, Limit: 3, SerializedExprPlan: []byte("filter plan")}
	plan := &viewpb.QueryPlan{
		ShardId: shardID.IntoProto(),
		Version: &viewpb.QueryViewVersion{QueryVersion: 1},
		Mvcc:    &viewpb.QueryPlanMVCC{},
		Request: &viewpb.QueryPlan_LegacyRetrieveRequest{
			LegacyRetrieveRequest: proto.Clone(request).(*internalpb.RetrieveRequest),
		},
		WorkNodes: []*viewpb.QueryPlanWorkNode{
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: leftNode.ID}}},
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: rightNode.ID}}},
		},
	}
	planResponse := &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}
	qviews.OmitUnchangedQueryPayloads(planResponse, &viewpb.GetQueryPlanRequest{
		Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: request},
	})
	leftChunk := newTestQueryChunk([]int64{1, 3})
	leftChunk.FieldsData = append(leftChunk.FieldsData, shardTestField(1, 10, 10))
	rightChunk := newTestQueryChunk([]int64{1, 2, 4})
	rightChunk.FieldsData = append(rightChunk.FieldsData, shardTestField(1, 20, 20, 20))
	leftStream := &fakeQueryStream{recv: []fakeQueryStreamRecv{{chunk: leftChunk}}}
	rightStream := &fakeQueryStream{recv: []fakeQueryStreamRecv{{chunk: rightChunk}}}
	source := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{WALReplicaID: 7}}
	queryService := &fakeViewQueryServiceClient{
		queryOnViewStream: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
			assert.Same(t, source, contextutil.QueryWALReplica(ctx))
			switch node.Key() {
			case leftNode.Key():
				return leftStream, nil
			case rightNode.Key():
				return rightStream, nil
			default:
				return nil, errors.New("unexpected work node")
			}
		},
	}
	planClient := &fakeQueryPlanClient{plan: plan, source: source, clientOptimizeInfo: planResponse.Primary.ClientOptimizeInfo}
	client := newShardViewQueryClient(1, planClient, queryService)

	chunkBytes := 2 * (8 + 8 + 8) // Two rows with int64 PK, value and timestamp.

	request.ConsistencyLevel = commonpb.ConsistencyLevel_Customized
	request.GuaranteeTimestamp = 123
	stream, shardPlan, err := client.QueryStream(context.Background(), &ShardQueryRequest{
		VChannel: shardID.VChannel,
		Req:      request,
	}, chunkBytes)

	require.NoError(t, err)
	require.Equal(t, shardID, shardPlan.ShardID)
	require.Equal(t, uint64(123), planClient.planReq.GetBarrierMvcc())
	require.Equal(t, int64(chunkBytes), queryService.queryReq.GetStreamChunkBytes())
	require.Equal(t, request.GetSerializedExprPlan(), queryService.queryReq.GetLegacyReq().GetSerializedExprPlan())
	chunk, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, chunk.GetIds().GetIntId().GetData())
	require.Equal(t, []int64{20, 20}, chunk.GetFieldsData()[1].GetScalars().GetLongData().GetData())
	chunk, err = stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{3, 4}, chunk.GetIds().GetIntId().GetData())
	chunk, err = stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 1, leftStream.closeCount())
	require.Equal(t, 1, rightStream.closeCount())
}

func TestShardSearchStreamCloseReleasesChildStream(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	request := newTestSearchRequest(1)
	plan := newTestSearchQueryPlan(shardID, &viewpb.QueryPlanMVCC{})
	plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.Clone(request).(*internalpb.SearchRequest)}
	childStream := &fakeSearchStream{}
	client := newShardViewQueryClient(
		1,
		&fakeQueryPlanClient{plan: plan},
		&fakeViewQueryServiceClient{
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				return childStream, nil
			},
		},
	)

	streams, _, err := client.SearchStreams(context.Background(), &ShardSearchRequest{VChannel: shardID.VChannel, Req: request}, 32)
	require.NoError(t, err)
	require.NoError(t, streams[0].Close())

	require.Equal(t, 1, childStream.closeCount())
}

func TestShardSearchClosesOpenedStreamsOnSetupFailure(t *testing.T) {
	logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn"})
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	leftNode := qviews.NewQueryNode(11)
	rightNode := qviews.NewQueryNode(12)
	request := newTestSearchRequest(1)
	plan := newTestSearchQueryPlan(shardID, &viewpb.QueryPlanMVCC{})
	plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.Clone(request).(*internalpb.SearchRequest)}
	plan.WorkNodes = []*viewpb.QueryPlanWorkNode{
		{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: leftNode.ID}}},
		{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: rightNode.ID}}},
	}

	closeErr := errors.New("setup cleanup failed")
	primaryErr := merr.WrapErrParameterInvalidMsg("open failed")
	openedStream := &fakeSearchStream{closeErr: closeErr}
	queryService := &fakeViewQueryServiceClient{
		searchOnViewStream: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
			if node.Key() == leftNode.Key() {
				return openedStream, nil
			}
			return nil, primaryErr
		},
	}
	client := newTestShardClient(1, shardID, plan, queryService)

	_, _, err := client.SearchStreams(context.Background(), &ShardSearchRequest{VChannel: shardID.VChannel, Req: request}, 32)

	require.ErrorIs(t, err, primaryErr)
	require.NotErrorIs(t, err, closeErr)
	require.Equal(t, int32(1100), merr.Status(err).GetCode())
	require.Contains(t, logs.String(), "setup cleanup failed")
	require.Equal(t, 1, openedStream.closeCount())
}

func TestShardStreamSetupCancelsBlockedWorker(t *testing.T) {
	for _, mode := range []string{"query", "search", "hybrid"} {
		t.Run(mode, func(t *testing.T) {
			search := mode != "query"
			setupTestReplicaRouting(t)
			shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
			left, right := qviews.NewQueryNode(11), qviews.NewQueryNode(12)
			searchReq := newTestSearchRequest(1)
			if mode == "hybrid" {
				searchReq = hybridStreamRequest()
			}
			queryReq := &internalpb.RetrieveRequest{CollectionID: 100, Limit: 1}
			plan := newTestSearchQueryPlan(shardID, &viewpb.QueryPlanMVCC{})
			if search {
				plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: searchReq}
			} else {
				plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: queryReq}
			}
			plan.WorkNodes = []*viewpb.QueryPlanWorkNode{
				{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: left.ID}}},
				{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: right.ID}}},
			}
			started := make(chan struct{})
			primaryErr := merr.WrapErrParameterInvalidMsg("worker open failed")
			open := func(ctx context.Context, node qviews.WorkNode) error {
				if node.Key() == left.Key() {
					close(started)
					<-ctx.Done()
					return ctx.Err()
				}
				<-started
				return primaryErr
			}
			service := &fakeViewQueryServiceClient{
				searchOnViewStream: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
					return nil, open(ctx, node)
				},
				queryOnViewStream: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
					return nil, open(ctx, node)
				},
			}
			client := newTestShardClient(1, shardID, plan, service)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				if search {
					_, _, err := client.SearchStreams(ctx, &ShardSearchRequest{VChannel: shardID.VChannel, Req: searchReq}, 32)
					done <- err
				} else {
					_, _, err := client.QueryStream(ctx, &ShardQueryRequest{VChannel: shardID.VChannel, Req: queryReq}, 32)
					done <- err
				}
			}()
			select {
			case err := <-done:
				require.ErrorIs(t, err, primaryErr)
			case <-time.After(time.Second):
				t.Fatal("blocked worker was not canceled after sibling failure")
			}
		})
	}
}

func TestHybridSetupFailureCancelsOtherSubSearch(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	left, right := qviews.NewQueryNode(11), qviews.NewQueryNode(12)
	request := hybridStreamRequest()
	plan := newTestSearchQueryPlan(shardID, &viewpb.QueryPlanMVCC{})
	plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: request}
	plan.WorkNodes = []*viewpb.QueryPlanWorkNode{
		{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: left.ID}}},
		{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: right.ID}}},
	}
	started := make(chan struct{})
	primaryErr := merr.WrapErrParameterInvalidMsg("worker open failed")
	opened := &fakeSearchStream{}
	service := &fakeViewQueryServiceClient{searchOnViewStream: func(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
		if node.Key() == right.Key() {
			<-started
			return nil, primaryErr
		}
		if req.GetLegacyReq().GetFieldId() == 101 {
			return opened, nil
		}
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	client := newTestShardClient(1, shardID, plan, service)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, err := client.SearchStreams(ctx, &ShardSearchRequest{VChannel: shardID.VChannel, Req: request}, 32)
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, primaryErr)
	case <-time.After(time.Second):
		t.Fatal("failure did not cancel the blocked sibling sub-search")
	}
	require.Equal(t, 1, opened.closeCount())
}

func TestShardStreamCloseFailureStopsRetryWithPrimaryError(t *testing.T) {
	logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn"})
	primaryErr := status.Error(codes.Unavailable, "worker unavailable")
	closeErr := errors.New("retry cleanup failed")
	child := &fakeQueryStream{recv: []fakeQueryStreamRecv{{err: primaryErr}}, closeErr: closeErr}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stream := &shardReduceStream[*internalpb.RetrieveResults]{
		stream: child, ctx: ctx, cancel: cancel,
		restart: func(error) (reduce.ReduceStream[*internalpb.RetrieveResults], context.CancelFunc, *ShardPlan, error) {
			t.Fatal("retry must not proceed after cleanup fails")
			return nil, nil, nil, nil
		},
	}
	_, err := stream.Recv()
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.NotErrorIs(t, err, closeErr)
	require.Contains(t, logs.String(), "retry cleanup failed")
	require.Equal(t, 1, child.closeCount())
	require.ErrorIs(t, stream.Close(), closeErr)
}

func TestShardSearchUsesBatchPathForUnsupportedSearch(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	request := newTestSearchRequest(1)
	request.GroupByFieldId = 100
	plan := newTestSearchQueryPlan(shardID, &viewpb.QueryPlanMVCC{})
	plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.Clone(request).(*internalpb.SearchRequest)}
	batchResult := newTestSearchChunk(1, []int64{10}, []float32{0.9})
	queryService := &fakeViewQueryServiceClient{
		searchResponse: &viewpb.SearchOnViewResponse{LegacyResults: batchResult},
		searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
			return nil, errors.New("stream path should not be used")
		},
	}
	reducer := &recordingSearchResultReducer{}
	client := newTestShardClient(1, shardID, plan, queryService)

	_, err := client.Search(context.Background(), &ShardSearchRequest{
		VChannel: shardID.VChannel,
		Req:      request,
		Reducer:  reducer,
	})

	require.NoError(t, err)
	require.Len(t, reducer.results, 1)
	require.Same(t, batchResult, reducer.results[0])
	require.Equal(t, 1, queryService.searchCalls)
	require.Zero(t, queryService.searchStreamCalls)
}

type fakeQueryPlanClient struct {
	source *types.PChannelInfoAssigned
	QueryPlanClient
	clientOptimizeInfo    *viewpb.QueryPlanClientOptimizeInfo
	executionSummary      *viewpb.ExecutionSummary
	growingInlineResponse *viewpb.GrowingInlineResponse
	plan                  *viewpb.QueryPlan
	planReq               *viewpb.GetQueryPlanRequest
	planReqCount          int
	mvccReq               *viewpb.GetMVCCTimestampRequest
	mvccShardID           qviews.ShardID
	mvccReqCount          int
}

func (f *fakeQueryPlanClient) GetQueryPlan(ctx context.Context, _ qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	contextutil.RecordQueryWALReplica(ctx, f.source)
	f.planReqCount++
	f.planReq = proto.Clone(req).(*viewpb.GetQueryPlanRequest)
	return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: f.plan, GrowingInlineResponse: f.growingInlineResponse, ExecutionSummary: f.executionSummary, ClientOptimizeInfo: f.clientOptimizeInfo}}, nil
}

func (f *fakeQueryPlanClient) GetMVCCTimestamp(_ context.Context, shardID qviews.ShardID, req *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	f.mvccReq = proto.Clone(req).(*viewpb.GetMVCCTimestampRequest)
	f.mvccShardID = shardID
	f.mvccReqCount++
	return &viewpb.GetMVCCTimestampResponse{Mvcc: f.plan.GetMvcc()}, nil
}

type fakeViewQueryServiceClient struct {
	ViewQueryServiceClient
	mu                 sync.Mutex
	searchReq          *viewpb.SearchOnViewRequest
	queryReq           *viewpb.QueryOnViewRequest
	searchResponse     *viewpb.SearchOnViewResponse
	searchOnViewStream func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error)
	queryOnViewStream  func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error)
	searchCalls        int
	searchStreamCalls  int
	queryStreamCalls   int
}

func (f *fakeViewQueryServiceClient) SearchOnView(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	f.mu.Lock()
	f.searchReq = req
	f.searchCalls++
	f.mu.Unlock()
	if f.searchResponse != nil {
		return f.searchResponse, nil
	}
	return &viewpb.SearchOnViewResponse{}, nil
}

func (f *fakeViewQueryServiceClient) SearchOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	f.mu.Lock()
	f.searchReq = req
	f.searchStreamCalls++
	f.mu.Unlock()
	if f.searchOnViewStream != nil {
		return f.searchOnViewStream(ctx, node, req)
	}
	return &fakeSearchStream{}, nil
}

func (f *fakeViewQueryServiceClient) QueryOnView(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return &viewpb.QueryOnViewResponse{}, nil
}

func (f *fakeViewQueryServiceClient) QueryOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	f.mu.Lock()
	f.queryReq = req
	f.queryStreamCalls++
	f.mu.Unlock()
	if f.queryOnViewStream != nil {
		return f.queryOnViewStream(ctx, node, req)
	}
	return &fakeQueryStream{}, nil
}

type fakeSearchResultReducer struct{}

func (fakeSearchResultReducer) Add(qviews.ShardID, *viewpb.SearchOnViewResponse) error {
	return nil
}

func (fakeSearchResultReducer) ResetShard(qviews.ShardID) {}

func (fakeSearchResultReducer) Finish() (*internalpb.SearchResults, error) {
	return &internalpb.SearchResults{}, nil
}

type recordingSearchResultReducer struct {
	results []*internalpb.SearchResults
}

func (r *recordingSearchResultReducer) Add(_ qviews.ShardID, response *viewpb.SearchOnViewResponse) error {
	r.results = append(r.results, response.GetLegacyResults())
	return nil
}

func (*recordingSearchResultReducer) ResetShard(qviews.ShardID) {}

func (*recordingSearchResultReducer) Finish() (*internalpb.SearchResults, error) {
	return &internalpb.SearchResults{}, nil
}

type fakeSearchStreamRecv struct {
	chunk *internalpb.SearchResults
	err   error
}

type fakeSearchStream struct {
	mu         sync.Mutex
	ctx        context.Context
	recv       []fakeSearchStreamRecv
	closeCalls int
	closeErr   error
}

func (s *fakeSearchStream) Recv() (*internalpb.SearchResults, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx != nil {
		select {
		case <-s.ctx.Done():
			return nil, s.ctx.Err()
		default:
		}
	}
	if len(s.recv) == 0 {
		return nil, io.EOF
	}
	next := s.recv[0]
	s.recv = s.recv[1:]
	return next.chunk, next.err
}

func (s *fakeSearchStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeCalls++
	return s.closeErr
}

func (*fakeSearchStream) Interrupt() (*internalpb.SearchResults, error) {
	return nil, errors.New("not implemented")
}

func (s *fakeSearchStream) closeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeCalls
}

type fakeQueryStreamRecv struct {
	chunk *internalpb.RetrieveResults
	err   error
}

type fakeQueryStream struct {
	mu         sync.Mutex
	ctx        context.Context
	recv       []fakeQueryStreamRecv
	closeCalls int
	closeErr   error
}

func (s *fakeQueryStream) Recv() (*internalpb.RetrieveResults, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx != nil {
		select {
		case <-s.ctx.Done():
			return nil, s.ctx.Err()
		default:
		}
	}
	if len(s.recv) == 0 {
		return nil, io.EOF
	}
	next := s.recv[0]
	s.recv = s.recv[1:]
	return next.chunk, next.err
}

func (s *fakeQueryStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeCalls++
	return s.closeErr
}

func (*fakeQueryStream) Interrupt() (*internalpb.RetrieveResults, error) {
	return nil, errors.New("not implemented")
}

func (s *fakeQueryStream) closeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeCalls
}

func newTestShardClient(maxRetries int, shardID qviews.ShardID, plan *viewpb.QueryPlan, queryService ViewQueryServiceClient) *shardViewQueryClient {
	return newShardViewQueryClient(
		maxRetries,
		&fakeQueryPlanClient{plan: plan},
		queryService,
	)
}

func newTestSearchRequest(topK int) *internalpb.SearchRequest {
	return &internalpb.SearchRequest{
		CollectionID:     100,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             int64(topK),
		MetricType:       "IP",
		IsIterator:       true,
	}
}

func newTestQueryChunk(ids []int64) *internalpb.RetrieveResults {
	values := make([]int64, len(ids))
	for i, id := range ids {
		values[i] = id * 10
	}
	return &internalpb.RetrieveResults{
		Status: merr.Success(),
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:    schemapb.DataType_Int64,
				FieldId: 101,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}},
					},
				},
			},
		},
	}
}

func newTestSearchChunk(topK int64, ids []int64, scores []float32) *internalpb.SearchResults {
	return &internalpb.SearchResults{
		Status:     merr.Success(),
		MetricType: "IP",
		NumQueries: 1,
		TopK:       topK,
		ResultData: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       topK,
			Topks:      []int64{int64(len(ids))},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
			},
			Scores: scores,
		},
	}
}

func newTestSearchQueryPlan(shardID qviews.ShardID, mvcc *viewpb.QueryPlanMVCC) *viewpb.QueryPlan {
	queryNode := qviews.NewQueryNode(11)
	return &viewpb.QueryPlan{
		ShardId: shardID.IntoProto(),
		Version: &viewpb.QueryViewVersion{QueryVersion: 10},
		Mvcc:    mvcc,
		Request: &viewpb.QueryPlan_LegacySearchRequest{
			LegacySearchRequest: &internalpb.SearchRequest{},
		},
		WorkNodes: []*viewpb.QueryPlanWorkNode{
			{
				Node: &viewpb.QueryPlanWorkNode_QueryNode{
					QueryNode: &viewpb.QueryWorkNode{NodeId: queryNode.ID},
				},
			},
		},
	}
}
