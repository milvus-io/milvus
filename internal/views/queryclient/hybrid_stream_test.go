package queryclient

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func hybridStreamRequest() *internalpb.SearchRequest {
	return &internalpb.SearchRequest{
		CollectionID: 100, IsAdvanced: true, Nq: 1, Topk: 1,
		SubReqs: []*internalpb.SubSearchRequest{
			{Nq: 1, Topk: 3, Offset: 1, MetricType: "IP", FieldId: 101, SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
			{Nq: 1, Topk: 2, MetricType: "COSINE", FieldId: 102, SearchType: internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER},
		},
	}
}

func TestHybridStreamsShareOptimizedShardPlan(t *testing.T) {
	setupTestReplicaRouting(t)
	for _, skipped := range []bool{false, true} {
		t.Run(map[bool]string{false: "both", true: "skipped"}[skipped], func(t *testing.T) {
			request := hybridStreamRequest()
			shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
			plan := legacySearchPlan(shard, qviews.NewQueryNode(11))
			plan.WorkNodes = append(plan.WorkNodes, &viewpb.QueryPlanWorkNode{
				Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "by-dev-rootcoord-dml_0"}},
			})
			planned := proto.Clone(request).(*internalpb.SearchRequest)
			firstPlan := annPlan(t, 101, &planpb.QueryInfo{Topk: 3})
			planned.SubReqs[0].SerializedExprPlan = firstPlan
			planned.SubReqs[1].Skip = skipped
			plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: planned}
			planClient := &fakeQueryPlanClient{plan: plan}
			var opened []*fakeSearchStream
			var mu sync.Mutex
			service := &fakeViewQueryServiceClient{searchOnViewStream: func(_ context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				require.False(t, req.GetLegacyReq().GetIsAdvanced())
				require.Empty(t, req.GetLegacyReq().GetSubReqs())
				require.True(t, proto.Equal(plan.GetMvcc(), req.GetMvcc()))
				require.True(t, proto.Equal(plan.GetVersion(), req.GetVersion()))
				require.Equal(t, legacyMVCCForNode(plan.GetMvcc(), node), req.GetLegacyReq().GetMvccTimestamp())
				require.EqualValues(t, 20, req.GetStreamChunkBytes())
				if req.GetLegacyReq().GetFieldId() == 101 {
					require.Equal(t, firstPlan, req.GetLegacyReq().GetSerializedExprPlan())
					require.EqualValues(t, 3, req.GetLegacyReq().GetTopk())
				} else {
					require.False(t, skipped)
					require.EqualValues(t, 102, req.GetLegacyReq().GetFieldId())
				}
				stream := &fakeSearchStream{}
				mu.Lock()
				opened = append(opened, stream)
				mu.Unlock()
				return stream, nil
			}}
			streams, retainedPlan, err := newShardViewQueryClient(1, planClient, service).SearchStreams(context.Background(), &ShardSearchRequest{Req: request, VChannel: shard.VChannel}, 20)
			require.NoError(t, err)
			require.Len(t, streams, 2)
			require.Equal(t, 1, planClient.planReqCount)
			require.True(t, planClient.planReq.GetLegacySearchRequest().GetIsAdvanced())
			require.Equal(t, shard, retainedPlan.ShardID)
			require.Len(t, opened, map[bool]int{false: 4, true: 2}[skipped])
			for _, stream := range streams {
				_, err := stream.Recv()
				require.ErrorIs(t, err, io.EOF)
				require.NoError(t, stream.Close())
			}
			for _, stream := range opened {
				require.Equal(t, 1, stream.closeCount())
			}
			require.Empty(t, request.SubReqs[0].GetSerializedExprPlan())
		})
	}
}

func TestHybridStreamSetupFailureClosesEarlierSubSearches(t *testing.T) {
	setupTestReplicaRouting(t)
	request := hybridStreamRequest()
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	plan := legacySearchPlan(shard, qviews.NewQueryNode(11))
	plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: request}
	child := &fakeSearchStream{}
	failure := errors.New("second sub-search failed to open")
	service := &fakeViewQueryServiceClient{searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
		if req.GetLegacyReq().GetFieldId() == 102 {
			return nil, failure
		}
		return child, nil
	}}
	streams, _, err := newShardViewQueryClient(1, &fakeQueryPlanClient{plan: plan}, service).SearchStreams(context.Background(), &ShardSearchRequest{Req: request, VChannel: shard.VChannel}, 20)
	require.ErrorIs(t, err, failure)
	require.Nil(t, streams)
	require.Equal(t, 1, child.closeCount())
}

func TestLegacyHybridClosingOneStreamKeepsSiblingAlive(t *testing.T) {
	setupTestReplicaRouting(t)
	request := hybridStreamRequest()
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	plan := legacySearchPlan(shard, qviews.NewQueryNode(11))
	plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: request}
	var workerContexts []context.Context
	service := &legacyServiceClient{searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
		workerContexts = append(workerContexts, ctx)
		chunk := newTestSearchChunk(2, []int64{1}, []float32{0.9})
		chunk.MetricType = req.GetLegacyReq().GetMetricType()
		return &fakeSearchStream{ctx: ctx, recv: []fakeSearchStreamRecv{{chunk: chunk}}}, nil
	}}
	client := NewLegacyViewQueryClient(ViewQueryClientConfig{MaxRetries: 1}, &legacyPlanClient{plans: map[string]*viewpb.QueryPlan{shard.VChannel: plan}}, service, &legacyResolver{vchannels: []string{shard.VChannel}})
	result, err := client.Legacy().Search(t.Context(), &LegacySearchRequest{Req: request, AllowStreaming: true, ReduceStreamChunkBytes: 128})
	require.NoError(t, err)
	for _, stream := range result.SubStreams {
		defer stream.Close()
	}
	require.Len(t, result.SubStreams, 2)
	require.Len(t, workerContexts, 2)
	require.NoError(t, result.SubStreams[0].Close())
	require.NoError(t, workerContexts[1].Err())
	chunk, err := result.SubStreams[1].Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1}, chunk.GetResultData().GetIds().GetIntId().GetData())
	require.NoError(t, result.SubStreams[1].Close())
	require.ErrorIs(t, workerContexts[1].Err(), context.Canceled)
}

func TestHybridStreamsPreserveElementAndEmbeddingListRequests(t *testing.T) {
	setupTestReplicaRouting(t)
	request := hybridStreamRequest()
	for index, kind := range []commonpb.PlaceholderType{commonpb.PlaceholderType_FloatVector, commonpb.PlaceholderType_EmbListFloatVector} {
		var err error
		request.SubReqs[index].PlaceholderGroup, err = proto.Marshal(&commonpb.PlaceholderGroup{
			Placeholders: []*commonpb.PlaceholderValue{{Tag: "$0", Type: kind, Values: [][]byte{{1, 2, 3, 4}}}},
		})
		require.NoError(t, err)
		request.SubReqs[index].SerializedExprPlan = annPlan(t, request.SubReqs[index].FieldId, &planpb.QueryInfo{Topk: request.SubReqs[index].Topk})
	}
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	plan := legacySearchPlan(shard, qviews.NewQueryNode(11))
	plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.Clone(request).(*internalpb.SearchRequest)}
	var opened int
	service := &fakeViewQueryServiceClient{searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
		index := int(req.GetLegacyReq().GetFieldId() - 101)
		require.Equal(t, request.SubReqs[index].GetPlaceholderGroup(), req.GetLegacyReq().GetPlaceholderGroup())
		require.Equal(t, request.SubReqs[index].GetSerializedExprPlan(), req.GetLegacyReq().GetSerializedExprPlan())
		opened++
		return &fakeSearchStream{}, nil
	}}
	streams, _, err := newShardViewQueryClient(1, &fakeQueryPlanClient{plan: plan}, service).SearchStreams(context.Background(), &ShardSearchRequest{Req: request, VChannel: shard.VChannel}, 20)
	require.NoError(t, err)
	require.Equal(t, 2, opened)
	for _, stream := range streams {
		require.NoError(t, stream.Close())
	}
}

func TestSearchStreamsPreserveRangeAndIterativeFilterPlans(t *testing.T) {
	setupTestReplicaRouting(t)
	for _, hybrid := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "hybrid"}[hybrid], func(t *testing.T) {
			request := hybridStreamRequest()
			infos := []*planpb.QueryInfo{
				{SearchParams: `{"radius":10,"range_filter":1}`},
				{SearchParams: `{"ef":128}`, Hints: "iterative_filter"},
			}
			for i, sub := range request.SubReqs {
				plan := &planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{QueryInfo: infos[i]}}}
				var err error
				sub.SerializedExprPlan, err = proto.Marshal(plan)
				require.NoError(t, err)
				sub.SearchType = internalpb.SearchType_DEFAULT
			}
			if !hybrid {
				request.IsAdvanced = false
				request.SerializedExprPlan = request.SubReqs[0].SerializedExprPlan
				request.SubReqs = nil
			}
			shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
			plan := legacySearchPlan(shard, qviews.NewQueryNode(11))
			plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: request}
			calls := 0
			service := &fakeViewQueryServiceClient{searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				actual := &planpb.PlanNode{}
				require.NoError(t, proto.Unmarshal(req.GetLegacyReq().GetSerializedExprPlan(), actual))
				require.True(t, proto.Equal(infos[calls], actual.GetVectorAnns().GetQueryInfo()))
				require.Equal(t, internalpb.SearchType_DEFAULT, req.GetLegacyReq().GetSearchType())
				calls++
				return &fakeSearchStream{}, nil
			}}
			streams, _, err := newShardViewQueryClient(1, &fakeQueryPlanClient{plan: plan}, service).SearchStreams(context.Background(), &ShardSearchRequest{Req: request, VChannel: shard.VChannel}, 20)
			require.NoError(t, err)
			require.Equal(t, map[bool]int{false: 1, true: 2}[hybrid], calls)
			for _, stream := range streams {
				require.NoError(t, stream.Close())
			}
		})
	}
}

func proxyDecodeCount(t *testing.T, label string) uint64 {
	t.Helper()
	var sample dto.Metric
	h := metrics.ProxyDecodeResultLatency.WithLabelValues(paramtable.GetStringNodeID(), label).(prometheus.Metric)
	require.NoError(t, h.Write(&sample))
	return sample.GetHistogram().GetSampleCount()
}

func TestLegacyHybridStreamsReduceEachSubSearchAcrossVChannels(t *testing.T) {
	t.Run("multiple chunks", func(t *testing.T) {
		testHybridSubStreams(t, 20, false)
	})
	t.Run("serialized worker results", func(t *testing.T) {
		testHybridSubStreams(t, 256<<10, true)
	})
}

func TestShardStreamSkipsFailedDecodeSample(t *testing.T) {
	paramtable.Init()
	invalidHits := newTestSearchChunk(1, []int64{1}, nil)
	blob, err := proto.Marshal(invalidHits.GetResultData())
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		blob    []byte
		wantErr string
	}{
		{"invalid protobuf", []byte{0xff}, "decode Search Chunk"},
		{"decoded chunk rejected by buffer", blob, "score count 0 does not match hit count 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chunk := newTestSearchChunk(1, nil, nil)
			chunk.ResultData, chunk.SlicedBlob = nil, tc.blob
			child := &fakeSearchStream{ctx: t.Context(), recv: []fakeSearchStreamRecv{{chunk: chunk}}}
			stream, err := searchreducestream.NewShardReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 1, MetricType: "IP"}, []searchreducestream.ReduceStream{child}, 1024)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, stream.Close()) })

			before := proxyDecodeCount(t, metrics.SearchLabel)
			_, err = stream.Recv()
			require.ErrorContains(t, err, tc.wantErr)
			require.Equal(t, before, proxyDecodeCount(t, metrics.SearchLabel))
		})
	}
}

func testHybridSubStreams(t *testing.T, chunkBytes int, serialized bool) {
	setupTestReplicaRouting(t)
	request := hybridStreamRequest()
	plans := make(map[string]*viewpb.QueryPlan)
	channels := []string{"by-dev-rootcoord-dml_0_100v0", "by-dev-rootcoord-dml_1_100v1"}
	for _, channel := range channels {
		shard := qviews.ShardID{ReplicaID: 1, VChannel: channel}
		plan := legacySearchPlan(shard, qviews.NewQueryNode(11))
		plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.Clone(request).(*internalpb.SearchRequest)}
		plans[channel] = plan
	}
	var calls atomic.Int64
	service := &legacyServiceClient{searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
		calls.Add(1)
		ids, scores := []int64{1, 3, 5}, []float32{.9, .7, .5}
		if req.GetShardId().GetVchannel() == channels[1] {
			ids, scores = []int64{2, 4, 6}, []float32{.8, .6, .4}
		}
		if req.GetLegacyReq().GetFieldId() == 102 {
			for i := range ids {
				ids[i] += 10
			}
		}
		chunk := newTestSearchChunk(req.GetLegacyReq().GetTopk(), ids, scores)
		if limit := int(req.GetLegacyReq().GetTopk()); len(ids) > limit {
			chunk = newTestSearchChunk(int64(limit), ids[:limit], scores[:limit])
		}
		chunk.MetricType = req.GetLegacyReq().GetMetricType()
		chunk.FeatureBits = 8
		if serialized {
			blob, err := proto.Marshal(chunk.ResultData)
			if err != nil {
				return nil, err
			}
			chunk.SlicedBlob, chunk.ResultData = blob, nil
		}
		chunks, err := searchreducestream.SplitSearchResult(chunk, int(req.GetStreamChunkBytes()))
		if err != nil {
			return nil, err
		}
		stream := &fakeSearchStream{ctx: ctx}
		for _, chunk := range chunks {
			stream.recv = append(stream.recv, fakeSearchStreamRecv{chunk: chunk})
		}
		return stream, nil
	}}
	client := NewLegacyViewQueryClient(ViewQueryClientConfig{}, &legacyPlanClient{plans: plans}, service, &legacyResolver{vchannels: channels})
	search := proxyDecodeCount(t, metrics.SearchLabel)
	hybrid := proxyDecodeCount(t, metrics.HybridSearchLabel)
	result, err := client.Legacy().Search(context.Background(), &LegacySearchRequest{Req: request, AllowStreaming: true, ReduceStreamChunkBytes: chunkBytes})
	require.NoError(t, err)
	for _, stream := range result.SubStreams {
		defer stream.Close()
	}
	require.Nil(t, result.Stream)
	require.Empty(t, result.Results)
	require.Len(t, result.SubStreams, 2)
	require.Len(t, result.Plans, 2)
	require.EqualValues(t, 4, calls.Load())
	for i, stream := range result.SubStreams {
		var ids []int64
		var bits uint64
		for int64(len(ids)) < request.SubReqs[i].GetTopk() {
			chunk, err := stream.Recv()
			require.NoError(t, err)
			ids = append(ids, chunk.GetResultData().GetIds().GetIntId().GetData()...)
			bits |= chunk.GetFeatureBits()
		}
		require.Equal(t, [][]int64{{1, 2, 3}, {11, 12}}[i], ids)
		require.EqualValues(t, 8, bits)
		require.NoError(t, stream.Close())
	}
	if serialized {
		search += 4 // Two sub-searches on each of two vchannels.
	}
	require.Equal(t, hybrid, proxyDecodeCount(t, metrics.HybridSearchLabel))
	require.Equal(t, search, proxyDecodeCount(t, metrics.SearchLabel))
}

func TestLegacyHybridGroupStreamsPreserveVChannelCandidates(t *testing.T) {
	setupTestReplicaRouting(t)
	request := hybridStreamRequest()
	request.GroupByFieldIds = []int64{200}
	for _, sub := range request.SubReqs {
		sub.Topk, sub.Offset, sub.GroupByFieldId, sub.GroupSize = 1, 0, 200, 1
	}
	channels := []string{"grouped-hybrid-v0", "grouped-hybrid-v1"}
	plans := make(map[string]*viewpb.QueryPlan)
	for _, channel := range channels {
		shard := qviews.ShardID{ReplicaID: 1, VChannel: channel}
		plan := legacySearchPlan(shard, qviews.NewQueryNode(11))
		plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.Clone(request).(*internalpb.SearchRequest)}
		plans[channel] = plan
	}
	service := &legacyServiceClient{searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
		id := int64(1)
		if req.GetShardId().GetVchannel() == channels[1] {
			id = 2
		}
		if req.GetLegacyReq().GetFieldId() == 102 {
			id += 10
		}
		chunk := newTestSearchChunk(1, []int64{id}, []float32{.9})
		chunk.MetricType = req.GetLegacyReq().GetMetricType()
		chunk.ResultData.GroupByFieldValues = []*schemapb.FieldData{{
			FieldId: 200, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{id}}}}},
		}}
		return &fakeSearchStream{ctx: ctx, recv: []fakeSearchStreamRecv{{chunk: chunk}}}, nil
	}}
	client := NewLegacyViewQueryClient(ViewQueryClientConfig{}, &legacyPlanClient{plans: plans}, service, &legacyResolver{vchannels: channels})
	result, err := client.Legacy().Search(context.Background(), &LegacySearchRequest{Req: request, AllowStreaming: true, ReduceStreamChunkBytes: 1})
	require.NoError(t, err)
	for _, stream := range result.SubStreams {
		defer stream.Close()
	}
	require.Len(t, result.SubStreams, 2)
	for i, stream := range result.SubStreams {
		var ids []int64
		for {
			chunk, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			ids = append(ids, chunk.GetResultData().GetIds().GetIntId().GetData()...)
		}
		require.Equal(t, [][]int64{{1, 2}, {11, 12}}[i], ids)
		require.NoError(t, stream.Close())
	}
}
