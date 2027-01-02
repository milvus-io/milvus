package queryclient

import (
	"context"
	"encoding/json"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func annPlan(t *testing.T, field int64, info *planpb.QueryInfo) []byte {
	t.Helper()
	data, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{FieldId: field, QueryInfo: info, Predicates: &planpb.Expr{}}}})
	require.NoError(t, err)
	return data
}

func enableTwoStageSearch(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().AutoIndexConfig
	for key, value := range map[string]string{cfg.TwoStageSearchEnabled.Key: "true", cfg.TwoStageSearchMinTopk.Key: "1", cfg.TwoStageSearchMinNumSegments.Key: "1"} {
		old := paramtable.Get().GetWithDefault(key, "")
		require.NoError(t, paramtable.Get().Save(key, value))
		t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(key, old)) })
	}
}

func twoStageResponse(t *testing.T, id qviews.ShardID) *viewpb.GetQueryPlanResponse {
	plan := newTestSearchQueryPlan(id, &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90})
	plan.GetLegacySearchRequest().Topk = 5
	plan.GetLegacySearchRequest().SerializedExprPlan = annPlan(t, 101, &planpb.QueryInfo{Topk: 5})
	plan.GetLegacySearchRequest().SearchType = internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER
	plan.GetLegacySearchRequest().SchemaVersion = 7
	plan.WorkNodes[0].SegmentSelection = &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Include, SegmentIds: []int64{10, 20}}
	plan.WorkNodes = append(plan.WorkNodes, &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}})
	return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan, ClientOptimizeInfo: &viewpb.QueryPlanClientOptimizeInfo{SearchOptimization: &viewpb.SearchOptimizationInfo{SealedSegmentCount: 2, VectorDim: 128, IndexType: "HNSW"}}}}
}

func TestTwoStageSearchStatistics(t *testing.T) {
	enableTwoStageSearch(t)
	for _, tc := range []struct {
		name               string
		counts, ids        []int64
		completed, wantErr bool
	}{
		{"complete", []int64{2, 3}, []int64{10, 20}, true, false},
		{"missing", nil, []int64{10, 20}, false, false},
		{"partial", []int64{2}, []int64{10}, false, false},
		{"negative", []int64{-1, 3}, []int64{10, 20}, false, true},
		{"duplicate", []int64{2, 3}, []int64{10, 10}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
			planResponse := twoStageResponse(t, id)
			plan := planResponse.Primary.GetPlan()
			vectors := []byte("read-only vectors")
			plan.GetLegacySearchRequest().PlaceholderGroup = vectors
			original := proto.Clone(plan.GetLegacySearchRequest())
			service := &fakeViewQueryServiceClient{}
			calls := 0
			patch := mockey.Mock((*fakeViewQueryServiceClient).SearchOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
				calls++
				require.IsType(t, qviews.QueryNode{}, node)
				assert.Same(t, &vectors[0], &req.LegacyReq.PlaceholderGroup[0])
				assert.EqualValues(t, 90, req.LegacyReq.MvccTimestamp)
				assert.Zero(t, plan.GetLegacySearchRequest().MvccTimestamp)
				require.True(t, proto.Equal(plan.Mvcc, req.Mvcc))
				require.True(t, proto.Equal(plan.Version, req.Version))
				require.True(t, proto.Equal(plan.WorkNodes[0].SegmentSelection, req.SegmentSelection))
				require.EqualValues(t, 7, req.LegacyReq.SchemaVersion)
				require.True(t, req.ExecutionOptions.FilterOnly)
				require.True(t, req.ExecutionOptions.EnableExprCache)
				return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success(), SealedSegmentIDsSearched: tc.ids, FilterValidCounts: tc.counts, FeatureBits: 1}}, nil
			}).Build()
			defer patch.UnPatch()
			optimized := false
			tune := mockey.Mock(optimizers.OptimizeSearchParams).To(func(_ context.Context, req *querypb.SearchRequest, _ optimizers.QueryHook, segments int, second bool, dim func(int64) int64, index string) (*querypb.SearchRequest, error) {
				optimized = true
				assert.Same(t, &vectors[0], &req.Req.PlaceholderGroup[0])
				require.Equal(t, 2, segments)
				require.Equal(t, tc.completed, second)
				require.EqualValues(t, 3, req.TotalChannelNum)
				require.EqualValues(t, 128, dim(0))
				require.Equal(t, "HNSW", index)
				req.Req.Topk = 3
				return req, nil
			}).Build()
			defer tune.UnPatch()
			client := newShardViewQueryClient(1, nil, service)
			var stage searchOptimization
			err := client.prepareSearchOptimization(t.Context(), planResponse.Primary, id, 3, &stage, nil)
			require.Equal(t, tc.wantErr, err != nil)
			require.Equal(t, tc.completed, stage.stages[0].completed)
			require.Equal(t, !tc.wantErr, optimized)
			require.Equal(t, 1, calls)
			if tc.completed {
				require.EqualValues(t, 3, plan.GetLegacySearchRequest().Topk)
			}
			require.EqualValues(t, 5, original.(*internalpb.SearchRequest).Topk)
			response := &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{}}
			stage.stages[0].mergeFeatures(qviews.NewQueryNode(11), response)
			bit, _ := featureusage.ExecBit(featureusage.FeatureTwoStageSearch)
			require.Equal(t, tc.completed, response.LegacyResults.FeatureBits&bit != 0)
			require.NotZero(t, response.LegacyResults.FeatureBits&1)
		})
	}
}

func TestTwoStageSearchRetriesEntireAttempt(t *testing.T) {
	enableTwoStageSearch(t)
	setupTestReplicaRouting(t)
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	source := &fakeQueryPlanClient{}
	service := &fakeViewQueryServiceClient{}
	var mu sync.Mutex
	plans, filters, anns := 0, 0, 0
	patchPlan := mockey.Mock((*fakeQueryPlanClient).GetQueryPlan).To(func(_ *fakeQueryPlanClient, _ context.Context, _ qviews.ShardID, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plans++
		planResponse := twoStageResponse(t, id)
		plan := planResponse.Primary.GetPlan()
		plan.WorkNodes = plan.WorkNodes[:1]
		plan.Version.QueryVersion = int64(plans)
		return planResponse, nil
	}).Build()
	defer patchPlan.UnPatch()
	patchRPC := mockey.Mock((*fakeViewQueryServiceClient).SearchOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		mu.Lock()
		defer mu.Unlock()
		if req.GetExecutionOptions().GetFilterOnly() {
			filters++
			require.EqualValues(t, filters, req.Version.QueryVersion)
			return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success(), SealedSegmentIDsSearched: []int64{10, 20}, FilterValidCounts: []int64{2, 3}}}, nil
		}
		anns++
		require.True(t, req.GetExecutionOptions().GetEnableExprCache())
		if anns == 1 {
			return nil, viewerror.NewViewNotFound("handoff")
		}
		return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
	}).Build()
	defer patchRPC.UnPatch()
	tune := mockey.Mock(optimizers.OptimizeSearchParams).To(func(_ context.Context, req *querypb.SearchRequest, _ optimizers.QueryHook, _ int, _ bool, _ func(int64) int64, _ string) (*querypb.SearchRequest, error) {
		return req, nil
	}).Build()
	defer tune.UnPatch()
	client := newShardViewQueryClient(3, source, service)
	defer client.replicas.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	plan, err := client.Search(ctx, &ShardSearchRequest{VChannel: id.VChannel, Req: twoStageResponse(t, id).Primary.GetPlan().GetLegacySearchRequest(), Reducer: fakeSearchResultReducer{}})
	require.NoError(t, err)
	require.Equal(t, 2, plans)
	require.Equal(t, 2, filters)
	require.Equal(t, 2, anns)
	require.EqualValues(t, 2, plan.Version.QueryVersion)
}

func TestTwoStageSearchSkipsIneligibleRequests(t *testing.T) {
	enableTwoStageSearch(t)
	for _, name := range []string{"no-sealed", "no-filter", "small-topk", "hybrid", "disabled"} {
		t.Run(name, func(t *testing.T) {
			id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
			planResponse := twoStageResponse(t, id)
			plan := planResponse.Primary.GetPlan()
			switch name {
			case "no-sealed":
				planResponse.Primary.ClientOptimizeInfo.SearchOptimization = nil
			case "no-filter":
				plan.GetLegacySearchRequest().SearchType = internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER
			case "small-topk":
				plan.GetLegacySearchRequest().Topk = 0
			case "hybrid":
				plan.GetLegacySearchRequest().IsAdvanced = true
				plan.GetLegacySearchRequest().SubReqs = []*internalpb.SubSearchRequest{{Skip: true}}
			case "disabled":
				require.NoError(t, paramtable.Get().Save(paramtable.Get().AutoIndexConfig.TwoStageSearchEnabled.Key, "false"))
				defer paramtable.Get().Save(paramtable.Get().AutoIndexConfig.TwoStageSearchEnabled.Key, "true")
			}
			// No service is installed: entering the filter round would panic.
			client := newShardViewQueryClient(1, nil, nil)
			var stage searchOptimization
			require.NoError(t, client.prepareSearchOptimization(t.Context(), planResponse.Primary, id, 1, &stage, nil))
			require.False(t, stage.stages[0].completed)
			require.Nil(t, stage.stages[0].filters)
		})
	}
}

func TestTwoStageSearchRejectsMalformedPlanBeforeFilter(t *testing.T) {
	enableTwoStageSearch(t)
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	response := twoStageResponse(t, id)
	response.Primary.GetPlan().GetLegacySearchRequest().SerializedExprPlan = []byte{0xff}
	client := newShardViewQueryClient(1, nil, nil)
	var stage searchOptimization
	err := client.prepareSearchOptimization(t.Context(), response.Primary, id, 1, &stage, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Nil(t, stage.stages[0].filters)
}

func TestTwoStageSearchCancellationJoinsFilterWorkers(t *testing.T) {
	enableTwoStageSearch(t)
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	planResponse := twoStageResponse(t, id)
	service := &fakeViewQueryServiceClient{}
	entered, exited := make(chan struct{}), make(chan struct{})
	patch := mockey.Mock((*fakeViewQueryServiceClient).SearchOnView).To(func(_ *fakeViewQueryServiceClient, ctx context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		close(entered)
		<-ctx.Done()
		close(exited)
		return nil, ctx.Err()
	}).Build()
	defer patch.UnPatch()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	client := newShardViewQueryClient(1, nil, service)
	var stage searchOptimization
	go func() { done <- client.prepareSearchOptimization(ctx, planResponse.Primary, id, 1, &stage, nil) }()
	<-entered
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	select {
	case <-exited:
	default:
		t.Fatal("returned before filter worker exited")
	}
	require.False(t, stage.stages[0].completed)
}

func TestTwoStageSearchMergesFilterCostsOnlyIntoItsWorker(t *testing.T) {
	stage := twoStageSearch{completed: true, filters: map[int64]*internalpb.SearchResults{
		11: {FeatureBits: 1, ScannedRemoteBytes: 7, ScannedTotalBytes: 9, CostAggregation: &internalpb.CostAggregation{ServiceTime: 4}, SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 11}},
	}}
	response := &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{ScannedRemoteBytes: 3, ScannedTotalBytes: 5, SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 13}}}
	stage.mergeFeatures(qviews.NewQueryNode(11), response)
	require.NoError(t, stage.mergeReadUsage(qviews.NewQueryNode(11), response.GetLegacyResults()))
	require.EqualValues(t, 24, response.GetLegacyResults().GetSearchReadUsage().GetDataBytes())
	batch := searchOptimization{stages: []twoStageSearch{stage}}
	missingUsage := &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}
	require.Error(t, batch.merge(qviews.NewQueryNode(11), missingUsage, true))
	require.Zero(t, missingUsage.LegacyResults.ScannedRemoteBytes)
	require.EqualValues(t, 10, response.LegacyResults.ScannedRemoteBytes)
	require.EqualValues(t, 14, response.LegacyResults.ScannedTotalBytes)
	require.EqualValues(t, 4, response.LegacyResults.CostAggregation.ServiceTime)
	other := &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{}}
	other.LegacyResults.IsTopkReduce = true
	other.LegacyResults.IsRecallEvaluation = true
	stage.mergeFeatures(qviews.NewQueryNode(12), other)
	require.True(t, other.LegacyResults.IsTopkReduce)
	require.True(t, other.LegacyResults.IsRecallEvaluation)
	require.Zero(t, other.LegacyResults.ScannedTotalBytes)
	stage.mergeFeatures(qviews.NewQueryNode(11), &viewpb.SearchOnViewResponse{})
}

func TestTwoStageSearchStreams(t *testing.T) {
	enableTwoStageSearch(t)
	setupTestReplicaRouting(t)
	for _, tc := range []struct {
		name      string
		counts    []int64
		empty     bool
		completed bool
	}{
		{name: "multiple chunks", counts: []int64{2, 3}, completed: true},
		{name: "empty result", counts: []int64{0, 0}, empty: true, completed: true},
		{name: "incomplete statistics", counts: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
			response := twoStageResponse(t, id)
			response.Primary.Plan.WorkNodes = response.Primary.Plan.WorkNodes[:1]
			request := response.Primary.Plan.GetLegacySearchRequest()
			request.Nq, request.MetricType = 1, "IP"
			planClient := &fakeQueryPlanClient{plan: response.Primary.Plan, clientOptimizeInfo: response.Primary.ClientOptimizeInfo}
			first := newTestSearchChunk(5, []int64{1}, []float32{0.9})
			second := newTestSearchChunk(5, []int64{2}, []float32{0.8})
			if tc.empty {
				first = newTestSearchChunk(5, nil, nil)
			}
			first.ScannedRemoteBytes, first.ScannedTotalBytes = 3, 5
			first.CostAggregation = &internalpb.CostAggregation{ServiceTime: 2}
			recv := []fakeSearchStreamRecv{{chunk: first}}
			if !tc.empty {
				recv = append(recv, fakeSearchStreamRecv{chunk: second})
			}
			service := &fakeViewQueryServiceClient{
				searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
					if tc.completed {
						require.Equal(t, []byte("optimized"), req.GetLegacyReq().GetSerializedExprPlan())
						require.True(t, req.GetExecutionOptions().GetEnableExprCache())
					} else {
						require.Equal(t, []byte("optimized"), req.GetLegacyReq().GetSerializedExprPlan())
						require.Nil(t, req.GetExecutionOptions())
					}
					return &fakeSearchStream{recv: recv}, nil
				},
			}
			filter := mockey.Mock((*fakeViewQueryServiceClient).SearchOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
				require.True(t, req.GetExecutionOptions().GetFilterOnly())
				return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{
					Status: merr.Success(), SealedSegmentIDsSearched: []int64{10, 20}, FilterValidCounts: tc.counts,
					FeatureBits: 1, ScannedRemoteBytes: 7, ScannedTotalBytes: 9,
					CostAggregation: &internalpb.CostAggregation{ServiceTime: 4},
				}}, nil
			}).Build()
			defer filter.UnPatch()
			tune := mockey.Mock(optimizers.OptimizeSearchParams).To(func(_ context.Context, req *querypb.SearchRequest, _ optimizers.QueryHook, _ int, _ bool, _ func(int64) int64, _ string) (*querypb.SearchRequest, error) {
				req.Req.SerializedExprPlan = []byte("optimized")
				return req, nil
			}).Build()
			defer tune.UnPatch()
			client := newShardViewQueryClient(1, planClient, service)
			defer client.replicas.Close()
			streams, _, err := client.SearchStreams(t.Context(), &ShardSearchRequest{VChannel: id.VChannel, Req: request}, 1)
			require.NoError(t, err)
			require.Len(t, streams, 1)
			defer streams[0].Close()
			var bits uint64
			var remote, total, serviceTime int64
			chunks := 0
			for {
				chunk, err := streams[0].Recv()
				if err == io.EOF {
					break
				}
				require.NoError(t, err)
				chunks++
				bits |= chunk.GetFeatureBits()
				remote += chunk.GetScannedRemoteBytes()
				total += chunk.GetScannedTotalBytes()
				serviceTime += chunk.GetCostAggregation().GetServiceTime()
			}
			if tc.empty {
				require.Equal(t, 1, chunks)
			} else {
				require.Equal(t, 2, chunks)
			}
			bit, _ := featureusage.ExecBit(featureusage.FeatureTwoStageSearch)
			require.Equal(t, tc.completed, bits&bit != 0)
			require.NotZero(t, bits&1)
			require.EqualValues(t, 10, remote)
			require.EqualValues(t, 14, total)
			require.EqualValues(t, 6, serviceTime)
		})
	}
}

func TestTwoStageSearchStreamsRetryDiscardsFilterMetadata(t *testing.T) {
	enableTwoStageSearch(t)
	setupTestReplicaRouting(t)
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	var plans, filters, streams int
	plan := mockey.Mock((*fakeQueryPlanClient).GetQueryPlan).To(func(_ *fakeQueryPlanClient, _ context.Context, _ qviews.ShardID, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plans++
		response := twoStageResponse(t, id)
		response.Primary.Plan.WorkNodes = response.Primary.Plan.WorkNodes[:1]
		response.Primary.Plan.GetLegacySearchRequest().Nq = 1
		response.Primary.Plan.GetLegacySearchRequest().MetricType = "IP"
		return response, nil
	}).Build()
	defer plan.UnPatch()
	filter := mockey.Mock((*fakeViewQueryServiceClient).SearchOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		filters++
		return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{
			Status: merr.Success(), SealedSegmentIDsSearched: []int64{10, 20}, FilterValidCounts: []int64{2, 3}, ScannedRemoteBytes: int64(filters * 7),
		}}, nil
	}).Build()
	defer filter.UnPatch()
	tune := mockey.Mock(optimizers.OptimizeSearchParams).To(func(_ context.Context, req *querypb.SearchRequest, _ optimizers.QueryHook, _ int, _ bool, _ func(int64) int64, _ string) (*querypb.SearchRequest, error) {
		return req, nil
	}).Build()
	defer tune.UnPatch()
	service := &fakeViewQueryServiceClient{searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
		streams++
		if streams == 1 {
			return &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: viewerror.NewViewNotFound("retry")}}}, nil
		}
		return &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: newTestSearchChunk(5, []int64{1}, []float32{0.9})}}}, nil
	}}
	client := newShardViewQueryClient(3, &fakeQueryPlanClient{}, service)
	defer client.replicas.Close()
	request := &internalpb.SearchRequest{Nq: 1, Topk: 5, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER}
	results, _, err := client.SearchStreams(t.Context(), &ShardSearchRequest{VChannel: id.VChannel, Req: request}, 1024)
	require.NoError(t, err)
	defer results[0].Close()
	chunk, err := results[0].Recv()
	require.NoError(t, err)
	require.EqualValues(t, 14, chunk.GetScannedRemoteBytes())
	require.Equal(t, 2, plans)
	require.Equal(t, 2, filters)
	require.Equal(t, 2, streams)
}

func TestTwoStageSearchStreamsMergeMultipleWorkerCosts(t *testing.T) {
	enableTwoStageSearch(t)
	setupTestReplicaRouting(t)
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	response := twoStageResponse(t, id)
	response.Primary.Plan.GetLegacySearchRequest().Nq = 1
	response.Primary.Plan.GetLegacySearchRequest().MetricType = "IP"
	response.Primary.Plan.WorkNodes[1] = &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 12}}}
	filter := mockey.Mock((*fakeViewQueryServiceClient).SearchOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		id, bytes := int64(10), int64(7)
		if node.(qviews.QueryNode).ID == 12 {
			id, bytes = 20, 11
		}
		return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{
			Status: merr.Success(), SealedSegmentIDsSearched: []int64{id}, FilterValidCounts: []int64{1}, ScannedRemoteBytes: bytes,
		}}, nil
	}).Build()
	defer filter.UnPatch()
	tune := mockey.Mock(optimizers.OptimizeSearchParams).To(func(_ context.Context, req *querypb.SearchRequest, _ optimizers.QueryHook, _ int, _ bool, _ func(int64) int64, _ string) (*querypb.SearchRequest, error) {
		return req, nil
	}).Build()
	defer tune.UnPatch()
	service := &fakeViewQueryServiceClient{searchOnViewStream: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
		id, bytes := int64(1), int64(3)
		if node.(qviews.QueryNode).ID == 12 {
			id, bytes = 2, 5
		}
		chunk := newTestSearchChunk(5, []int64{id}, []float32{0.9})
		chunk.ScannedRemoteBytes = bytes
		return &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: chunk}}}, nil
	}}
	client := newShardViewQueryClient(1, &fakeQueryPlanClient{plan: response.Primary.Plan, clientOptimizeInfo: response.Primary.ClientOptimizeInfo}, service)
	defer client.replicas.Close()
	streams, _, err := client.SearchStreams(t.Context(), &ShardSearchRequest{VChannel: id.VChannel, Req: response.Primary.Plan.GetLegacySearchRequest()}, 1024)
	require.NoError(t, err)
	defer streams[0].Close()
	chunk, err := streams[0].Recv()
	require.NoError(t, err)
	require.EqualValues(t, 26, chunk.GetScannedRemoteBytes())
	bit, _ := featureusage.ExecBit(featureusage.FeatureTwoStageSearch)
	require.NotZero(t, chunk.GetFeatureBits()&bit)
}

func TestLegacyTwoStageSearchChannelCountWithRetry(t *testing.T) {
	enableTwoStageSearch(t)
	setupTestReplicaRouting(t)
	channels := []string{"p_1v0", "p_1v1"}
	var mu sync.Mutex
	var counts []int32
	optimize := mockey.Mock(optimizers.OptimizeSearchParams).To(func(_ context.Context, req *querypb.SearchRequest, _ optimizers.QueryHook, _ int, _ bool, _ func(int64) int64, _ string) (*querypb.SearchRequest, error) {
		mu.Lock()
		counts = append(counts, req.GetTotalChannelNum())
		mu.Unlock()
		return req, nil
	}).Build()
	defer optimize.UnPatch()

	for _, streaming := range []bool{false, true} {
		name := "batch"
		if streaming {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			counts = nil
			plans := make(map[string]int)
			failed := false
			planClient := &legacyPlanClient{getQueryPlan: func(_ context.Context, id qviews.ShardID, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
				mu.Lock()
				plans[id.VChannel]++
				mu.Unlock()
				response := twoStageResponse(t, id)
				response.Primary.Plan.WorkNodes = response.Primary.Plan.WorkNodes[:1]
				response.Primary.Plan.GetLegacySearchRequest().Nq = 1
				response.Primary.Plan.GetLegacySearchRequest().MetricType = "IP"
				return response, nil
			}}
			failOnce := func(channel string) bool {
				mu.Lock()
				defer mu.Unlock()
				if channel == channels[0] && !failed {
					failed = true
					return true
				}
				return false
			}
			service := &legacyServiceClient{
				searchOnView: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
					if req.GetExecutionOptions().GetFilterOnly() {
						return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success(), SealedSegmentIDsSearched: []int64{10, 20}, FilterValidCounts: []int64{2, 3}}}, nil
					}
					if failOnce(req.GetShardId().GetVchannel()) {
						return nil, viewerror.NewViewNotFound("retry")
					}
					return &viewpb.SearchOnViewResponse{LegacyResults: newTestSearchChunk(5, []int64{1}, []float32{0.9})}, nil
				},
				searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
					if failOnce(req.GetShardId().GetVchannel()) {
						return &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: viewerror.NewViewNotFound("retry")}}}, nil
					}
					id := int64(1)
					if req.GetShardId().GetVchannel() == channels[1] {
						id = 2
					}
					return &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: newTestSearchChunk(5, []int64{id}, []float32{0.9})}}}, nil
				},
			}
			client := newLegacyClient(ViewQueryClientConfig{MaxRetries: 3}, planClient, service, &legacyResolver{vchannels: channels})
			defer client.shardClient.replicas.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			result, err := client.Search(ctx, &LegacySearchRequest{Req: &internalpb.SearchRequest{Nq: 1, Topk: 5, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER}, AllowStreaming: streaming, ReduceStreamChunkBytes: 1024})
			require.NoError(t, err)
			if streaming {
				defer result.Stream.Close()
				for {
					_, err := result.Stream.Recv()
					if err == io.EOF {
						break
					}
					require.NoError(t, err)
				}
			}
			require.Equal(t, map[string]int{channels[0]: 2, channels[1]: 1}, plans)
			require.Equal(t, []int32{2, 2, 2}, counts)
		})
	}
}

type testFilterPolicyHook struct {
	gotInput  extension.FilterStrategyInput
	decision  bool
	runCalled bool
}

func (h *testFilterPolicyHook) Run(params map[string]any) error {
	h.runCalled = true
	params["search_param"] = `{"level":5,"ef":301}`
	return nil
}
func (*testFilterPolicyHook) Init(string) error                        { return nil }
func (*testFilterPolicyHook) InitTuningConfig(map[string]string) error { return nil }
func (*testFilterPolicyHook) DeleteTuningConfig(string) error          { return nil }
func (*testFilterPolicyHook) CalculateEffectiveSegmentNum([]int64, int64) int {
	return 1
}

func (h *testFilterPolicyHook) ShouldUseInFilter(in extension.FilterStrategyInput) (bool, int32) {
	h.gotInput = in
	if !in.AutoFilterEnabled {
		return in.ExplicitHint == "in_filter", 0
	}
	return h.decision, 24
}

func (*testFilterPolicyHook) DecideSegmentInFilter(extension.SegmentInFilterInput) bool {
	return false
}

func TestTwoStageSearchBypassesFilterStageWhenAutoInFilterHits(t *testing.T) {
	enableTwoStageSearch(t)
	cfg := &paramtable.Get().AutoIndexConfig
	oldEnable := cfg.Enable.GetValue()
	oldAutoFilter := cfg.AutoFilterStrategyEnable.GetValue()
	require.NoError(t, paramtable.Get().Save(cfg.Enable.Key, "true"))
	require.NoError(t, paramtable.Get().Save(cfg.AutoFilterStrategyEnable.Key, "true"))
	t.Cleanup(func() {
		require.NoError(t, paramtable.Get().Save(cfg.Enable.Key, oldEnable))
		require.NoError(t, paramtable.Get().Save(cfg.AutoFilterStrategyEnable.Key, oldAutoFilter))
	})

	serializedPlan, err := proto.Marshal(&planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				VectorType: planpb.VectorType_FloatVector,
				FieldId:    101,
				QueryInfo: &planpb.QueryInfo{
					Topk:           100,
					GroupByFieldId: -1,
					SearchParams:   `{"level":1}`,
				},
				Predicates: &planpb.Expr{
					Expr: &planpb.Expr_UnaryRangeExpr{
						UnaryRangeExpr: &planpb.UnaryRangeExpr{
							ColumnInfo: &planpb.ColumnInfo{
								FieldId:  103,
								DataType: schemapb.DataType_VarChar,
							},
							Op:    planpb.OpType_Match,
							Value: &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "%d_%_"}},
						},
					},
				},
			},
		},
	})
	require.NoError(t, err)

	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	planResponse := twoStageResponse(t, id).Primary
	planResponse.ClientOptimizeInfo.SearchOptimization.FieldIndexTypes = map[int64]*viewpb.FieldIndexTypes{
		103: {IndexTypes: []string{"STL_SORT"}},
	}
	planResponse.Plan.Request = &viewpb.QueryPlan_LegacySearchRequest{
		LegacySearchRequest: &internalpb.SearchRequest{
			CollectionID:       77,
			FieldId:            101,
			Topk:               100,
			SearchType:         internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER,
			SerializedExprPlan: serializedPlan,
		},
	}

	hook := &testFilterPolicyHook{decision: true}
	// nil service proves Stage 1 SearchOnView RPC is completely skipped when auto in-filter hits
	client := newShardViewQueryClient(1, nil, nil)
	client.queryHook = hook

	var stage searchOptimization
	require.NoError(t, client.prepareSearchOptimization(t.Context(), planResponse, id, 1, &stage, nil))
	require.False(t, stage.stages[0].completed)
	require.True(t, hook.gotInput.AutoFilterEnabled)
	require.Equal(t, "HNSW", hook.gotInput.IndexType)
	require.NotNil(t, hook.gotInput.ScalarIndexTypes)
	require.Equal(t, []string{"STL_SORT"}, hook.gotInput.ScalarIndexTypes(103))
	require.Nil(t, hook.gotInput.ScalarIndexTypes(999))
	require.NotNil(t, hook.gotInput.Anns)
	require.True(t, hook.runCalled)

	// When AutoIndexConfig.Enable=false and client.queryHook is nil, ActiveInFilterHook
	// still resolves auto in-filter strategy when autoFilterStrategy.enable=true without invoking hook.Run.
	require.NoError(t, paramtable.Get().Save(cfg.Enable.Key, "false"))
	activeHook := &testFilterPolicyHook{decision: true}
	optimizers.SetActiveInFilterHookForTest(activeHook)
	t.Cleanup(func() { optimizers.SetActiveInFilterHookForTest(nil) })
	autoOffResp := twoStageResponse(t, id).Primary
	autoOffResp.ClientOptimizeInfo.SearchOptimization.FieldIndexTypes = map[int64]*viewpb.FieldIndexTypes{
		103: {IndexTypes: []string{"STL_SORT"}},
	}
	autoOffResp.Plan.Request = &viewpb.QueryPlan_LegacySearchRequest{
		LegacySearchRequest: &internalpb.SearchRequest{
			CollectionID:       77,
			FieldId:            101,
			Topk:               100,
			SearchType:         internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER,
			SerializedExprPlan: serializedPlan,
		},
	}
	client.queryHook = nil
	require.NoError(t, client.prepareSearchOptimization(t.Context(), autoOffResp, id, 1, &stage, nil))
	require.False(t, stage.stages[0].completed)
	require.Equal(t, "HNSW", activeHook.gotInput.IndexType)
	require.Equal(t, []string{"STL_SORT"}, activeHook.gotInput.ScalarIndexTypes(103))
	require.False(t, activeHook.runCalled)
	var autoOffPlan planpb.PlanNode
	require.NoError(t, proto.Unmarshal(autoOffResp.GetPlan().GetLegacySearchRequest().GetSerializedExprPlan(), &autoOffPlan))
	require.Contains(t, autoOffPlan.GetVectorAnns().GetQueryInfo().GetSearchParams(), "__auto_in_filter")

	// Nil SearchOptimization or nil SubSearchOptimizations skip InFilterQueryHook and sanitize spoofed flags.
	spoofedPlan, err := proto.Marshal(&planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				VectorType: planpb.VectorType_FloatVector,
				FieldId:    101,
				QueryInfo:  &planpb.QueryInfo{Topk: 100, GroupByFieldId: -1, SearchParams: `{"ef":100,"__auto_in_filter":true,"__auto_in_filter_sample_rows":64}`},
			},
		},
	})
	require.NoError(t, err)

	nilOptResp := twoStageResponse(t, id).Primary
	nilOptResp.ClientOptimizeInfo.SearchOptimization = nil
	nilOptResp.Plan.Request = &viewpb.QueryPlan_LegacySearchRequest{
		LegacySearchRequest: &internalpb.SearchRequest{CollectionID: 77, FieldId: 101, Topk: 100, SerializedExprPlan: spoofedPlan},
	}
	nilHook := &testFilterPolicyHook{decision: true}
	client.queryHook = nilHook
	require.NoError(t, client.prepareSearchOptimization(t.Context(), nilOptResp, id, 1, &stage, nil))
	require.False(t, nilHook.runCalled)
	require.Nil(t, nilHook.gotInput.Anns)
	var outPlan planpb.PlanNode
	require.NoError(t, proto.Unmarshal(nilOptResp.GetPlan().GetLegacySearchRequest().GetSerializedExprPlan(), &outPlan))
	require.NotContains(t, outPlan.GetVectorAnns().GetQueryInfo().GetSearchParams(), "__auto_in_filter")

	hybridResp := twoStageResponse(t, id).Primary
	hybridResp.Plan.Request = &viewpb.QueryPlan_LegacySearchRequest{
		LegacySearchRequest: &internalpb.SearchRequest{
			CollectionID: 77,
			IsAdvanced:   true,
			SubReqs:      []*internalpb.SubSearchRequest{{FieldId: 101, Topk: 100, SerializedExprPlan: spoofedPlan}},
		},
	}
	require.NoError(t, client.prepareSearchOptimization(t.Context(), hybridResp, id, 1, &stage, nil))
	require.False(t, nilHook.runCalled)
	require.Nil(t, nilHook.gotInput.Anns)
	require.NoError(t, proto.Unmarshal(hybridResp.GetPlan().GetLegacySearchRequest().GetSubReqs()[0].GetSerializedExprPlan(), &outPlan))
	require.NotContains(t, outPlan.GetVectorAnns().GetQueryInfo().GetSearchParams(), "__auto_in_filter")
}

type perSubFilterPolicyHook struct {
	mu          sync.Mutex
	admitByType map[string]bool
	inputs      map[int64]extension.FilterStrategyInput
}

func (*perSubFilterPolicyHook) Run(params map[string]any) error {
	return nil
}
func (*perSubFilterPolicyHook) Init(string) error                        { return nil }
func (*perSubFilterPolicyHook) InitTuningConfig(map[string]string) error { return nil }
func (*perSubFilterPolicyHook) DeleteTuningConfig(string) error          { return nil }
func (*perSubFilterPolicyHook) CalculateEffectiveSegmentNum(rows []int64, _ int64) int {
	return len(rows)
}

func (h *perSubFilterPolicyHook) ShouldUseInFilter(in extension.FilterStrategyInput) (bool, int32) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.inputs == nil {
		h.inputs = make(map[int64]extension.FilterStrategyInput)
	}
	if in.Anns != nil {
		h.inputs[in.Anns.GetFieldId()] = in
	}
	if !in.AutoFilterEnabled {
		return in.ExplicitHint == "in_filter", 0
	}
	return h.admitByType[in.IndexType], 24
}

func (*perSubFilterPolicyHook) DecideSegmentInFilter(extension.SegmentInFilterInput) bool {
	return false
}

func TestTwoStageSearchHybridPerSubRequestFilterStrategy(t *testing.T) {
	enableTwoStageSearch(t)
	cfg := &paramtable.Get().AutoIndexConfig
	oldEnable := cfg.Enable.GetValue()
	oldAutoFilter := cfg.AutoFilterStrategyEnable.GetValue()
	t.Cleanup(func() {
		require.NoError(t, paramtable.Get().Save(cfg.Enable.Key, oldEnable))
		require.NoError(t, paramtable.Get().Save(cfg.AutoFilterStrategyEnable.Key, oldAutoFilter))
	})
	require.NoError(t, paramtable.Get().Save(cfg.Enable.Key, "false"))

	makeFilteredSubPlan := func(fieldID int64, topHint, searchParams string) []byte {
		data, err := proto.Marshal(&planpb.PlanNode{
			Node: &planpb.PlanNode_VectorAnns{
				VectorAnns: &planpb.VectorANNS{
					VectorType: planpb.VectorType_FloatVector,
					FieldId:    fieldID,
					QueryInfo: &planpb.QueryInfo{
						Topk:           20,
						GroupByFieldId: -1,
						Hints:          topHint,
						SearchParams:   searchParams,
					},
					Predicates: &planpb.Expr{
						Expr: &planpb.Expr_UnaryRangeExpr{
							UnaryRangeExpr: &planpb.UnaryRangeExpr{
								ColumnInfo: &planpb.ColumnInfo{
									FieldId:  103,
									DataType: schemapb.DataType_VarChar,
								},
								Op:    planpb.OpType_Match,
								Value: &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "%hit%"}},
							},
						},
					},
				},
			},
		})
		require.NoError(t, err)
		return data
	}

	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	makeHybridResp := func(sub0Plan, sub1Plan []byte, sub0Type, sub1Type string) *viewpb.PlannedQuery {
		resp := twoStageResponse(t, id).Primary
		resp.ClientOptimizeInfo = &viewpb.QueryPlanClientOptimizeInfo{
			SubSearchOptimizations: []*viewpb.SearchOptimizationInfo{
				{
					SealedSegmentCount:     2,
					IndexType:              sub0Type,
					VectorDim:              128,
					SealedSegmentRowCounts: []int64{20000, 20000},
					FieldIndexTypes:        map[int64]*viewpb.FieldIndexTypes{103: {IndexTypes: []string{"STL_SORT"}}},
				},
				{
					SealedSegmentCount:     2,
					IndexType:              sub1Type,
					VectorDim:              128,
					SealedSegmentRowCounts: []int64{20000, 20000},
				},
			},
		}
		resp.Plan.Request = &viewpb.QueryPlan_LegacySearchRequest{
			LegacySearchRequest: &internalpb.SearchRequest{
				CollectionID: 77,
				IsAdvanced:   true,
				SubReqs: []*internalpb.SubSearchRequest{
					{FieldId: 101, Topk: 20, SearchType: internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER, SerializedExprPlan: sub0Plan},
					{FieldId: 102, Topk: 20, SearchType: internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER, SerializedExprPlan: sub1Plan},
				},
			},
		}
		return resp
	}

	var mu sync.Mutex
	var filteredFields []int64
	service := &adaptiveTestService{search: func(_ context.Context, _ qviews.WorkNode, r *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		require.True(t, r.GetExecutionOptions().GetFilterOnly())
		mu.Lock()
		filteredFields = append(filteredFields, r.GetLegacyReq().GetFieldId())
		mu.Unlock()
		return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{
			Status:                   merr.Success(),
			SealedSegmentIDsSearched: []int64{10, 20},
			FilterValidCounts:        []int64{5000, 5000},
		}}, nil
	}}

	// 1. Auto on, asymmetric eligibility: HNSW sub-request admits in_filter (bypasses Stage 1 and clears explicit hints),
	//    while SPARSE_INVERTED_INDEX sub-request stays on Pre-filter / Two-Stage and also clears explicit hints.
	require.NoError(t, paramtable.Get().Save(cfg.AutoFilterStrategyEnable.Key, "true"))
	hook := &perSubFilterPolicyHook{admitByType: map[string]bool{"HNSW": true, "SPARSE_INVERTED_INDEX": false}}
	optimizers.SetActiveInFilterHookForTest(hook)
	t.Cleanup(func() { optimizers.SetActiveInFilterHookForTest(nil) })

	client := newShardViewQueryClient(1, nil, service)
	asymResp := makeHybridResp(
		makeFilteredSubPlan(101, "disable", `{"ef":128,"hints":"disable"}`),
		makeFilteredSubPlan(102, "in_filter", `{"ef":128,"hints":"in_filter"}`),
		"HNSW",
		"SPARSE_INVERTED_INDEX",
	)
	var stage searchOptimization
	filteredFields = nil
	require.NoError(t, client.prepareSearchOptimization(t.Context(), asymResp, id, 1, &stage, nil))
	require.Equal(t, []int64{102}, filteredFields)
	require.False(t, stage.stages[0].completed)
	require.True(t, stage.stages[1].completed)
	require.Len(t, stage.subOptions, 2)
	require.Nil(t, stage.subOptions[0])
	require.True(t, stage.subOptions[1].GetEnableExprCache())

	var sub0Out, sub1Out planpb.PlanNode
	require.NoError(t, proto.Unmarshal(asymResp.GetPlan().GetLegacySearchRequest().GetSubReqs()[0].GetSerializedExprPlan(), &sub0Out))
	require.NoError(t, proto.Unmarshal(asymResp.GetPlan().GetLegacySearchRequest().GetSubReqs()[1].GetSerializedExprPlan(), &sub1Out))
	require.Empty(t, sub0Out.GetVectorAnns().GetQueryInfo().GetHints())
	require.Contains(t, sub0Out.GetVectorAnns().GetQueryInfo().GetSearchParams(), `"__auto_in_filter":true`)
	require.NotContains(t, sub0Out.GetVectorAnns().GetQueryInfo().GetSearchParams(), `"hints"`)
	require.Empty(t, sub1Out.GetVectorAnns().GetQueryInfo().GetHints())
	require.NotContains(t, sub1Out.GetVectorAnns().GetQueryInfo().GetSearchParams(), `"__auto_in_filter"`)
	require.NotContains(t, sub1Out.GetVectorAnns().GetQueryInfo().GetSearchParams(), `"hints"`)

	// 2. Auto on, both HNSW sub-requests eligible (#57886): no hints, hint A only, and hint B only all admit both branches.
	for _, tc := range []struct {
		name  string
		hint0 string
		hint1 string
	}{
		{name: "no_hints", hint0: "", hint1: ""},
		{name: "hint_a_only", hint0: "in_filter", hint1: ""},
		{name: "hint_b_only", hint0: "", hint1: "in_filter"},
	} {
		t.Run("auto_on_"+tc.name, func(t *testing.T) {
			filteredFields = nil
			resp := makeHybridResp(
				makeFilteredSubPlan(101, tc.hint0, `{"ef":128}`),
				makeFilteredSubPlan(102, tc.hint1, `{"ef":128}`),
				"HNSW",
				"HNSW",
			)
			var subStage searchOptimization
			require.NoError(t, client.prepareSearchOptimization(t.Context(), resp, id, 1, &subStage, nil))
			require.Empty(t, filteredFields)
			for idx, subReq := range resp.GetPlan().GetLegacySearchRequest().GetSubReqs() {
				var p planpb.PlanNode
				require.NoError(t, proto.Unmarshal(subReq.GetSerializedExprPlan(), &p))
				require.Empty(t, p.GetVectorAnns().GetQueryInfo().GetHints(), "sub %d", idx)
				require.Contains(t, p.GetVectorAnns().GetQueryInfo().GetSearchParams(), `"__auto_in_filter":true`, "sub %d", idx)
			}
		})
	}

	// 3. Auto off: explicit per-subrequest hints="in_filter" bypass Two-Stage only on the hinted branch.
	require.NoError(t, paramtable.Get().Save(cfg.AutoFilterStrategyEnable.Key, "false"))
	for _, tc := range []struct {
		name             string
		sub0Hint         string
		sub0Params       string
		sub1Hint         string
		sub1Params       string
		expectedFiltered []int64
		expectSub0In     bool
		expectSub1In     bool
	}{
		{
			name:             "no_hints",
			sub0Params:       `{"ef":128}`,
			sub1Params:       `{"ef":128}`,
			expectedFiltered: []int64{101, 102},
		},
		{
			name:             "hint_a_only",
			sub0Hint:         "in_filter",
			sub0Params:       `{"ef":128}`,
			sub1Params:       `{"ef":128}`,
			expectedFiltered: []int64{102},
			expectSub0In:     true,
		},
		{
			name:             "hint_b_only_json",
			sub0Params:       `{"ef":128}`,
			sub1Params:       `{"ef":128,"hints":"in_filter"}`,
			expectedFiltered: []int64{101},
			expectSub1In:     true,
		},
	} {
		t.Run("auto_off_"+tc.name, func(t *testing.T) {
			filteredFields = nil
			resp := makeHybridResp(
				makeFilteredSubPlan(101, tc.sub0Hint, tc.sub0Params),
				makeFilteredSubPlan(102, tc.sub1Hint, tc.sub1Params),
				"HNSW",
				"HNSW",
			)
			var subStage searchOptimization
			require.NoError(t, client.prepareSearchOptimization(t.Context(), resp, id, 1, &subStage, nil))
			require.ElementsMatch(t, tc.expectedFiltered, filteredFields)

			var p0, p1 planpb.PlanNode
			require.NoError(t, proto.Unmarshal(resp.GetPlan().GetLegacySearchRequest().GetSubReqs()[0].GetSerializedExprPlan(), &p0))
			require.NoError(t, proto.Unmarshal(resp.GetPlan().GetLegacySearchRequest().GetSubReqs()[1].GetSerializedExprPlan(), &p1))
			if tc.expectSub0In {
				require.Equal(t, "in_filter", p0.GetVectorAnns().GetQueryInfo().GetHints())
			} else {
				require.Empty(t, p0.GetVectorAnns().GetQueryInfo().GetHints())
			}
			if tc.expectSub1In {
				require.Equal(t, "in_filter", p1.GetVectorAnns().GetQueryInfo().GetHints())
			} else {
				require.Empty(t, p1.GetVectorAnns().GetQueryInfo().GetHints())
			}
		})
	}
}

type tuningHook struct {
	optimizers.QueryHook
	params   map[string]any
	rows     [][]int64
	calls    int
	reduceTo int64
}

func (h *tuningHook) Run(params map[string]any) error {
	h.calls++
	h.params = params
	if h.reduceTo > 0 {
		params[common.TopKKey] = h.reduceTo
	}
	params[common.SearchParamKey] = `{"ef":42}`
	return nil
}

func (h *tuningHook) CalculateEffectiveSegmentNum(rows []int64, topk int64) int {
	h.rows = append(h.rows, append([]int64(nil), rows...))
	effective := 0
	for _, row := range rows {
		if row >= topk {
			effective++
		}
	}
	return effective
}

func saveTuningSetting(t *testing.T, key, value string) {
	t.Helper()
	cfg := paramtable.Get()
	old := cfg.GetWithDefault(key, "")
	require.NoError(t, cfg.Save(key, value))
	t.Cleanup(func() { require.NoError(t, cfg.Save(key, old)) })
}

func TestLegacyUnfilteredANNTopKReduction(t *testing.T) {
	enableTwoStageSearch(t)
	setupTestReplicaRouting(t)
	cfg := &paramtable.Get().AutoIndexConfig
	saveTuningSetting(t, cfg.Enable.Key, "true")
	oldOptimize := cfg.EnableOptimize.SwapTempValue("true")
	defer cfg.EnableOptimize.SwapTempValue(oldOptimize)
	const globalTopK, localTopK = 10000, 2000
	for _, streaming := range []bool{false, true} {
		t.Run(map[bool]string{false: "batch", true: "stream"}[streaming], func(t *testing.T) {
			plan := &planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{
				FieldId: 101, QueryInfo: &planpb.QueryInfo{Topk: globalTopK, GroupByFieldId: -1, SearchParams: "{}"},
			}}}
			serialized, err := proto.Marshal(plan)
			require.NoError(t, err)
			req := &internalpb.SearchRequest{
				CollectionID: 100, FieldId: 101, Nq: 1, MetricType: "IP", Topk: globalTopK,
				SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER, SerializedExprPlan: serialized,
				IsTopkReduce: true, IsRecallEvaluation: true,
			}
			before := proto.CloneOf(req)
			hook := &tuningHook{reduceTo: localTopK}
			attempts, filters, anns := 0, 0, 0
			planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, id qviews.ShardID, input *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
				attempts++
				response := twoStageResponse(t, id)
				response.Primary.Plan.WorkNodes = response.Primary.Plan.WorkNodes[:1]
				response.Primary.Plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(input.GetLegacySearchRequest())}
				return response, nil
			}}
			// One worker per shard attempt. Simulate an old worker that omits both
			// flags and force a replan to check the hook runs once on each attempt.
			search := func(r *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
				if r.GetExecutionOptions().GetFilterOnly() {
					filters++
					return &internalpb.SearchResults{Status: merr.Success()}, nil
				}
				anns++
				assert.Equal(t, attempts, hook.calls)
				assert.Equal(t, false, hook.params[common.WithFilterKey])
				assert.Equal(t, true, hook.params[common.WithOptimizeKey])
				assert.EqualValues(t, globalTopK, r.LegacyReq.Topk)
				assert.True(t, r.LegacyReq.IsTopkReduce)
				assert.True(t, r.LegacyReq.IsRecallEvaluation)
				var tuned planpb.PlanNode
				assert.NoError(t, proto.Unmarshal(r.LegacyReq.SerializedExprPlan, &tuned))
				assert.Nil(t, tuned.GetVectorAnns().GetPredicates())
				assert.EqualValues(t, localTopK, tuned.GetVectorAnns().GetQueryInfo().GetTopk())
				if anns == 1 {
					return nil, viewerror.NewViewNotFound("retry on new view")
				}
				return newTestSearchChunk(globalTopK, []int64{1}, []float32{0.9}), nil
			}
			service := &legacyServiceClient{
				searchOnView: func(_ context.Context, _ qviews.WorkNode, r *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
					result, err := search(r)
					return &viewpb.SearchOnViewResponse{LegacyResults: result}, err
				},
				searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, r *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
					result, err := search(r)
					return &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: result, err: err}}}, nil
				},
			}
			client := newLegacyClient(ViewQueryClientConfig{MaxRetries: 3, QueryHook: hook}, planner, service, &legacyResolver{vchannels: []string{"p_1v0"}})
			defer client.shardClient.replicas.Close()
			result, err := client.Search(t.Context(), &LegacySearchRequest{Req: req, AllowStreaming: streaming, ReduceStreamChunkBytes: 1024})
			require.NoError(t, err)
			var returned *internalpb.SearchResults
			if streaming {
				require.NotNil(t, result.Stream)
				defer result.Stream.Close()
				returned, err = result.Stream.Recv()
				require.NoError(t, err)
			} else {
				require.Len(t, result.Results, 1)
				returned = result.Results[0]
			}
			require.Zero(t, filters)
			require.Equal(t, 2, attempts)
			require.Equal(t, attempts, hook.calls)
			require.Equal(t, attempts, anns)
			require.True(t, proto.Equal(before, req))
			require.Equal(t, []int64{1}, returned.GetResultData().GetIds().GetIntId().GetData())
			require.True(t, returned.GetIsTopkReduce())
			require.True(t, returned.GetIsRecallEvaluation())
		})
	}
}

func TestANNAdmissionAndTuning(t *testing.T) {
	enableTwoStageSearch(t)
	cfg := &paramtable.Get().AutoIndexConfig
	saveTuningSetting(t, cfg.Enable.Key, "true")
	saveTuningSetting(t, cfg.TwoStageSearchMinNumSegments.Key, "2")
	for _, tc := range []struct {
		name               string
		rows               []int64
		filters, effective int
	}{
		{"disabled", []int64{5, 6}, 0, 2},
		{"below", []int64{4, 7}, 0, 1},
		{"threshold", []int64{5, 7}, 1, 1},
		{"legacy-view", nil, 1, 1},
		{"misaligned", []int64{7}, 1, 1},
		{"legacy-sn", nil, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "disabled" {
				saveTuningSetting(t, cfg.TwoStageSearchEnabled.Key, "false")
			}
			id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
			response := twoStageResponse(t, id)
			response.Primary.ClientOptimizeInfo.SearchOptimization.SealedSegmentRowCounts = tc.rows
			if tc.name == "legacy-sn" {
				response.Primary.ClientOptimizeInfo = nil
			}
			req := response.Primary.Plan.GetLegacySearchRequest()
			req.SerializedExprPlan = annPlan(t, 101, &planpb.QueryInfo{Topk: 5, GroupByFieldId: -1, SearchParams: "{}"})
			req.PlaceholderGroup = []byte("read-only vectors")
			req.IsTopkReduce = true
			calls := 0
			service := &adaptiveTestService{search: func(_ context.Context, _ qviews.WorkNode, r *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
				calls++
				require.True(t, r.GetExecutionOptions().GetFilterOnly())
				return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success(), SealedSegmentIDsSearched: []int64{10, 20}, FilterValidCounts: []int64{2, 6}}}, nil
			}}
			client := newShardViewQueryClient(1, nil, service)
			hook := &tuningHook{}
			client.queryHook = hook
			var stage searchOptimization
			require.NoError(t, client.prepareSearchOptimization(t.Context(), response.Primary, id, 0, &stage, nil))
			require.Equal(t, tc.filters, calls)
			require.Equal(t, tc.effective, hook.params[common.SegmentNumKey])
			require.Equal(t, tc.filters == 0, hook.params[common.WithFilterKey])
			if len(tc.rows) == 2 {
				require.Equal(t, tc.rows, hook.rows[0])
			}
			if calls > 0 {
				require.Equal(t, []int64{2, 6}, hook.rows[len(hook.rows)-1])
			}
			tuned := response.Primary.Plan.GetLegacySearchRequest()
			require.Same(t, &req.PlaceholderGroup[0], &tuned.PlaceholderGroup[0])
			require.False(t, tuned.IsTopkReduce)
			require.True(t, req.IsTopkReduce)
			var plan planpb.PlanNode
			require.NoError(t, proto.Unmarshal(tuned.SerializedExprPlan, &plan))
			require.JSONEq(t, `{"ef":42}`, plan.GetVectorAnns().GetQueryInfo().GetSearchParams())
		})
	}
}

func TestSingleStageKnowhereAndStrictGroup(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	saveTuningSetting(t, cfg.AutoIndexConfig.TwoStageSearchEnabled.Key, "false")
	saveTuningSetting(t, cfg.KnowhereConfig.Enable.Key, "true")
	saveTuningSetting(t, cfg.QueryNodeCfg.StrictGroupStrategy.Key, "per_group")
	key := cfg.KnowhereConfig.IndexParam.KeyPrefix + "TEST_INDEX.search.default_param"
	require.NoError(t, cfg.Save(key, "0.5"))
	defer cfg.Remove(key)
	id := qviews.ShardID{ReplicaID: 1, VChannel: "p_1v0"}
	response := twoStageResponse(t, id)
	response.Primary.ClientOptimizeInfo.SearchOptimization.IndexType = "TEST_INDEX"
	req := response.Primary.Plan.GetLegacySearchRequest()
	req.IsTopkReduce, req.IsRecallEvaluation = true, true
	req.SerializedExprPlan = annPlan(t, 101, &planpb.QueryInfo{Topk: 5, GroupByFieldId: 2, GroupSize: 3, StrictGroupSize: true, SearchParams: "{}"})
	client := newShardViewQueryClient(1, nil, nil)
	var stage searchOptimization
	require.NoError(t, client.prepareSearchOptimization(t.Context(), response.Primary, id, 1, &stage, nil))
	tuned := response.Primary.Plan.GetLegacySearchRequest()
	require.False(t, tuned.GetIsTopkReduce())
	require.False(t, tuned.GetIsRecallEvaluation())
	var plan planpb.PlanNode
	require.NoError(t, proto.Unmarshal(tuned.SerializedExprPlan, &plan))
	var params map[string]any
	require.NoError(t, json.Unmarshal([]byte(plan.GetVectorAnns().GetQueryInfo().GetSearchParams()), &params))
	require.Equal(t, 0.5, params["default_param"])
	require.Equal(t, "per_group", params[common.StrictGroupStrategyKey])
}

func TestHybridSearchTuningAcrossDispatchPaths(t *testing.T) {
	enableTwoStageSearch(t)
	setupTestReplicaRouting(t)
	bit, _ := featureusage.ExecBit(featureusage.FeatureTwoStageSearch)
	for _, path := range []string{"batch", "streams", "adaptive"} {
		t.Run(path, func(t *testing.T) {
			id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
			response := twoStageResponse(t, id)
			plan := response.Primary.Plan
			plan.WorkNodes = plan.WorkNodes[:1]
			selected := &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Include, SegmentIds: []int64{20}}
			plan.WorkNodes[0].SubSelections = []*viewpb.SegmentSelection{{}, selected}
			req := hybridStreamRequest()
			req.IsTopkReduce = true
			req.CollectSearchReadUsage = path != "streams"
			for _, sub := range req.SubReqs {
				sub.MetricType = "IP"
				sub.Offset = 0
				sub.SerializedExprPlan = annPlan(t, sub.FieldId, &planpb.QueryInfo{Topk: sub.Topk})
			}
			plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(req)}
			response.Primary.ClientOptimizeInfo = &viewpb.QueryPlanClientOptimizeInfo{SubSearchOptimizations: []*viewpb.SearchOptimizationInfo{
				{SealedSegmentCount: 2, VectorDim: 101, SealedSegmentRowCounts: []int64{10, 20}},
				{SealedSegmentCount: 1, VectorDim: 102, SealedSegmentRowCounts: []int64{20}},
			}}
			defer mockey.Mock(optimizers.OptimizeSearchParams).To(func(_ context.Context, r *querypb.SearchRequest, _ optimizers.QueryHook, n int, second bool, dim func(int64) int64, _ string) (*querypb.SearchRequest, error) {
				field := r.Req.FieldId
				if dim(field) != field || (field == 102) != second || n != int(103-field) {
					return nil, merr.WrapErrServiceInternalMsg("unexpected tuning for field %d, segments %d, second %t", field, n, second)
				}
				r.Req.IsTopkReduce = false
				r.Req.IsRecallEvaluation = !second
				r.Req.SerializedExprPlan = []byte{byte(field)}
				return r, nil
			}).Build().UnPatch()
			filterCalls := 0
			ranked := func(field, topk int64) *internalpb.SearchResults {
				result := newTestSearchChunk(topk, []int64{field, field + 10}, []float32{.9, .8})
				result.ScannedRemoteBytes = 3
				return result
			}
			service := &legacyServiceClient{
				searchOnView: func(_ context.Context, _ qviews.WorkNode, r *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
					if r.GetExecutionOptions().GetFilterOnly() {
						filterCalls++
						require.False(t, r.LegacyReq.IsAdvanced)
						require.EqualValues(t, 102, r.LegacyReq.FieldId)
						require.EqualValues(t, 90, r.LegacyReq.MvccTimestamp)
						require.True(t, proto.Equal(selected, r.SegmentSelection))
						require.True(t, r.ExecutionOptions.EnableExprCache)
						return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{
							Status: merr.Success(), FilterValidCounts: []int64{6}, SealedSegmentIDsSearched: []int64{20}, ScannedRemoteBytes: 7, FeatureBits: 1,
							SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 5},
						}}, nil
					}
					require.True(t, r.LegacyReq.IsAdvanced)
					require.False(t, r.LegacyReq.IsTopkReduce)
					require.True(t, r.LegacyReq.IsRecallEvaluation)
					require.Nil(t, r.ExecutionOptions)
					require.Len(t, r.SubExecutionOptions, 2)
					require.False(t, r.SubExecutionOptions[0].GetEnableExprCache())
					require.True(t, r.SubExecutionOptions[1].GetEnableExprCache())
					result := &internalpb.SearchResults{Status: merr.Success(), IsAdvanced: true, ScannedRemoteBytes: 6, SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 9}}
					for i, sub := range r.LegacyReq.SubReqs {
						require.Equal(t, []byte{byte(sub.FieldId)}, sub.SerializedExprPlan)
						result.SubResults = append(result.SubResults, &internalpb.SubSearchResults{ReqIndex: int64(i), ResultData: ranked(sub.FieldId, sub.Topk).ResultData})
					}
					return &viewpb.SearchOnViewResponse{LegacyResults: result}, nil
				},
				searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, r *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
					field := r.LegacyReq.FieldId
					require.Equal(t, []byte{byte(field)}, r.LegacyReq.SerializedExprPlan)
					require.Equal(t, field == 102, r.GetExecutionOptions().GetEnableExprCache())
					require.Equal(t, field == 101, r.LegacyReq.IsRecallEvaluation)
					require.False(t, r.LegacyReq.IsTopkReduce)
					return &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: ranked(field, r.LegacyReq.Topk)}}}, nil
				},
			}
			client := newShardViewQueryClient(1, &fakeQueryPlanClient{plan: plan, clientOptimizeInfo: response.Primary.ClientOptimizeInfo}, service)
			defer client.replicas.Close()
			collector := &recordingSearchResultReducer{}
			shardReq := &ShardSearchRequest{VChannel: id.VChannel, Req: req, Reducer: collector}
			if path == "streams" {
				streams, _, err := client.SearchStreams(t.Context(), shardReq, 4096)
				require.NoError(t, err)
				require.Len(t, streams, 2)
				require.True(t, proto.Equal(req, plan.GetLegacySearchRequest()), "stream preparation must not rewrite the shared parent")
				for i, stream := range streams {
					defer stream.Close()
					chunk, err := stream.Recv()
					require.NoError(t, err)
					require.Equal(t, i == 1, chunk.FeatureBits&bit != 0)
					require.Equal(t, i == 0, chunk.GetIsRecallEvaluation())
					require.False(t, chunk.GetIsTopkReduce())
					require.Equal(t, i == 1, chunk.FeatureBits&1 != 0)
					require.EqualValues(t, 3+7*i, chunk.ScannedRemoteBytes)
					require.Equal(t, []int64{101 + int64(i), 111 + int64(i)}, chunk.ResultData.Ids.GetIntId().Data)
				}
			} else {
				if path == "adaptive" {
					client.selectionConfig = adaptiveTestConfig
				}
				_, err := client.Search(t.Context(), shardReq)
				require.NoError(t, err)
				require.Len(t, collector.results, 1)
				result := collector.results[0]
				require.NotZero(t, result.FeatureBits&bit)
				require.True(t, result.GetIsRecallEvaluation())
				require.False(t, result.GetIsTopkReduce())
				require.EqualValues(t, 13, result.ScannedRemoteBytes)
				require.EqualValues(t, 14, result.SearchReadUsage.DataBytes)
				require.Len(t, result.SubResults, 2)
				for i, sub := range result.SubResults {
					require.Equal(t, []int64{101 + int64(i), 111 + int64(i)}, sub.ResultData.Ids.GetIntId().Data)
				}
			}
			require.Equal(t, 1, filterCalls)
			require.True(t, req.IsTopkReduce)
		})
	}
}

func TestHybridStreamTuningFailureStopsDispatch(t *testing.T) {
	setupTestReplicaRouting(t)
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	req := hybridStreamRequest()
	req.SubReqs[0].SerializedExprPlan = annPlan(t, 101, &planpb.QueryInfo{Topk: 3})
	req.SubReqs[1].SerializedExprPlan = []byte{0xff}
	original := proto.CloneOf(req)
	plan := legacySearchPlan(id, qviews.NewQueryNode(11))
	plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req}
	// An older planner may return no optimization metadata. Both children still
	// require single-stage tuning before any worker streams can be opened.
	client := newShardViewQueryClient(1, &fakeQueryPlanClient{plan: plan}, nil)
	defer client.replicas.Close()
	streams, _, err := client.SearchStreams(t.Context(), &ShardSearchRequest{VChannel: id.VChannel, Req: req}, 4096)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Nil(t, streams)
	require.True(t, proto.Equal(original, req))
}

func TestHybridElementFilterSkipsOnlyItsFilterRound(t *testing.T) {
	enableTwoStageSearch(t)
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	response := twoStageResponse(t, id)
	req := hybridStreamRequest()
	for i, sub := range req.SubReqs {
		// Simulate a planner that classified both predicates as ordinary filters.
		sub.SearchType = internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER
		predicate := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{}}}
		if i == 0 {
			predicate = &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{
				StructName: "struct_array", ElementExpr: predicate,
			}}}
		}
		data, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{
			FieldId: sub.FieldId, QueryInfo: &planpb.QueryInfo{Topk: sub.Topk}, Predicates: predicate,
		}}})
		require.NoError(t, err)
		sub.SerializedExprPlan = data
	}
	response.Primary.Plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req}
	response.Primary.ClientOptimizeInfo = &viewpb.QueryPlanClientOptimizeInfo{SubSearchOptimizations: []*viewpb.SearchOptimizationInfo{
		{SealedSegmentCount: 2}, {SealedSegmentCount: 2},
	}}

	var mu sync.Mutex
	var filtered []int64
	service := &adaptiveTestService{search: func(_ context.Context, _ qviews.WorkNode, r *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		assert.True(t, r.GetExecutionOptions().GetFilterOnly())
		mu.Lock()
		filtered = append(filtered, r.GetLegacyReq().GetFieldId())
		mu.Unlock()
		return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{
			Status: merr.Success(), SealedSegmentIDsSearched: []int64{10, 20}, FilterValidCounts: []int64{1, 2},
		}}, nil
	}}
	secondStages := make(map[int64][]bool)
	defer mockey.Mock(optimizers.OptimizeSearchParams).To(func(_ context.Context, r *querypb.SearchRequest, _ optimizers.QueryHook, _ int, second bool, _ func(int64) int64, _ string) (*querypb.SearchRequest, error) {
		mu.Lock()
		secondStages[r.Req.FieldId] = append(secondStages[r.Req.FieldId], second)
		mu.Unlock()
		return r, nil
	}).Build().UnPatch()

	client := newShardViewQueryClient(1, nil, service)
	var stage searchOptimization
	require.NoError(t, client.prepareSearchOptimization(t.Context(), response.Primary, id, 1, &stage, nil))
	assert.Equal(t, []int64{102}, filtered)
	assert.Equal(t, map[int64][]bool{101: {false}, 102: {true}}, secondStages)
	require.Len(t, stage.subOptions, 2)
	assert.Nil(t, stage.subOptions[0])
	assert.True(t, stage.subOptions[1].GetEnableExprCache())
}

func TestHybridConcurrentFiltersAndPartialFallback(t *testing.T) {
	enableTwoStageSearch(t)
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	response := twoStageResponse(t, id)
	req := hybridStreamRequest()
	req.IsTopkReduce = true
	for _, sub := range req.SubReqs {
		sub.SearchType = internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER
		sub.SerializedExprPlan = annPlan(t, sub.FieldId, &planpb.QueryInfo{Topk: sub.Topk})
	}
	req.SubReqs = append(req.SubReqs, &internalpb.SubSearchRequest{Skip: true, SerializedExprPlan: []byte("skipped")})
	response.Primary.Plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req}
	response.Primary.Plan.WorkNodes = append(response.Primary.Plan.WorkNodes, &viewpb.QueryPlanWorkNode{
		Node:          &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 12}},
		SubSelections: []*viewpb.SegmentSelection{{Mode: viewpb.SegmentSelection_None}, {Mode: viewpb.SegmentSelection_None}, {}},
	})
	response.Primary.ClientOptimizeInfo = &viewpb.QueryPlanClientOptimizeInfo{SubSearchOptimizations: []*viewpb.SearchOptimizationInfo{
		{SealedSegmentCount: 2}, {SealedSegmentCount: 2}, {},
	}}
	// Neither RPC can complete until the other one has entered.
	entered := map[int64]chan struct{}{101: make(chan struct{}), 102: make(chan struct{})}
	service := &adaptiveTestService{search: func(ctx context.Context, node qviews.WorkNode, r *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		if node != qviews.NewQueryNode(11) {
			return nil, merr.WrapErrServiceInternalMsg("unexpected filter node")
		}
		field := r.LegacyReq.FieldId
		close(entered[field])
		select {
		case <-entered[203-field]:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		result := &internalpb.SearchResults{Status: merr.Success(), ScannedTotalBytes: field, SealedSegmentIDsSearched: []int64{10, 20}}
		if field == 101 {
			result.FilterValidCounts = []int64{1, 2}
		}
		return &viewpb.SearchOnViewResponse{LegacyResults: result}, nil
	}}
	client := newShardViewQueryClient(1, nil, service)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var stage searchOptimization
	require.NoError(t, client.prepareSearchOptimization(ctx, response.Primary, id, 1, &stage, nil))
	require.False(t, req.IsTopkReduce)
	require.True(t, req.SubReqs[2].Skip)
	require.Equal(t, []byte("skipped"), req.SubReqs[2].SerializedExprPlan)
	require.Len(t, stage.subOptions, 3)
	require.True(t, stage.subOptions[0].GetEnableExprCache())
	require.Nil(t, stage.subOptions[1])
	require.Nil(t, stage.subOptions[2])
	result := &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}
	require.NoError(t, stage.merge(qviews.NewQueryNode(11), result, false))
	require.EqualValues(t, 203, result.LegacyResults.ScannedTotalBytes)
	response.Primary.ClientOptimizeInfo.SubSearchOptimizations = response.Primary.ClientOptimizeInfo.SubSearchOptimizations[:1]
	require.ErrorIs(t, client.prepareSearchOptimization(ctx, response.Primary, id, 1, &stage, nil), merr.ErrServiceInternal)
}
