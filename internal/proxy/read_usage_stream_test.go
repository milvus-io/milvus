// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package proxy

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/channelmgr"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/ratelimitutil"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
)

// TestProxySearchRequeryFailureOrCancelReportsZeroUsage verifies that even when
// the Search stage already recorded its SearchReadUsage into the request's
// SearchUsage meter, a subsequent requery/PostExecute failure or context
// cancellation results in strictly 0 bytes reported to both
// RequestUsageReporter and ProxyReadUsageBytes.
func TestProxySearchRequeryFailureOrCancelReportsZeroUsage(t *testing.T) {
	oldRate := rateCol
	var err error
	rateCol, err = ratelimitutil.NewRateCollector(ratelimitutil.DefaultWindow, ratelimitutil.DefaultGranularity, false)
	require.NoError(t, err)
	t.Cleanup(func() { rateCol = oldRate })

	_, reporter := configureByteUsage(t, true, true)
	autoLoad := &Params.ProxyCfg.EnableAutoLoad
	oldAutoLoad := autoLoad.SwapTempValue("false")
	t.Cleanup(func() { autoLoad.SwapTempValue(oldAutoLoad) })

	node := &Proxy{
		viewQueryClient: struct{ queryclient.Client }{},
		sched:           &scheduler.TaskScheduler{DqQueue: &scheduler.DqTaskQueue{}},
	}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	db := t.Name()
	t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), db) })

	t.Run("requery_failure_reports_zero", func(t *testing.T) {
		enqueue := mockey.Mock((*scheduler.DqTaskQueue).Enqueue).To(func(_ *scheduler.DqTaskQueue, task taskmodel.Task) error {
			st := task.(*searchTask)
			require.True(t, st.GetCollectSearchReadUsage())
			// Simulate Search streaming stage succeeding and adding read usage,
			// followed by requery failing in PostExecute.
			meter := querymeter.SearchUsageFromContext(st.TraceCtx())
			require.NotNil(t, meter)
			require.NoError(t, meter.AddRead(&internalpb.QueryReadUsage{DataBytes: 512}))
			task.Notify(merr.WrapErrServiceInternalMsg("requery failed"))
			return nil
		}).Build()
		defer enqueue.UnPatch()

		res, rpcErr := node.Search(t.Context(), &milvuspb.SearchRequest{DbName: db, CollectionName: "col", Nq: 1})
		require.NoError(t, rpcErr)
		require.Error(t, merr.Error(res.GetStatus()))
		require.Empty(t, reporter.reports)
		assertReadUsageBytes(t, hookutil.OpTypeSearch, db, 0, 0)
	})

	t.Run("ctx_cancel_after_search_and_requery_reports_zero", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		enqueue := mockey.Mock((*scheduler.DqTaskQueue).Enqueue).To(func(_ *scheduler.DqTaskQueue, task taskmodel.Task) error {
			st := task.(*searchTask)
			meter := querymeter.SearchUsageFromContext(st.TraceCtx())
			require.NotNil(t, meter)
			require.NoError(t, meter.AddRead(&internalpb.QueryReadUsage{DataBytes: 256}))
			task.Notify(nil)
			cancel()
			return nil
		}).Build()
		defer enqueue.UnPatch()
		searchRes := mockey.Mock((*searchTask).Result).Return(&milvuspb.SearchResults{Status: merr.Success()}).Build()
		defer searchRes.UnPatch()

		res, rpcErr := node.Search(ctx, &milvuspb.SearchRequest{DbName: db, CollectionName: "col", Nq: 1})
		require.NoError(t, rpcErr)
		require.Equal(t, merr.CanceledCode, res.GetStatus().GetCode())
		require.Empty(t, reporter.reports)
		assertReadUsageBytes(t, hookutil.OpTypeSearch, db, 0, 0)
	})
}

type dualVChannelReadUsageServer struct {
	viewpb.UnimplementedQueryPlanServiceServer
	viewpb.UnimplementedViewQueryServiceServer

	searchExecCalls atomic.Int32
	queryExecCalls  atomic.Int32
	streamCalls     atomic.Int32
	searchResult    func(*viewpb.SearchOnViewRequest) *internalpb.SearchResults
	queryResult     func(*viewpb.QueryOnViewRequest) *internalpb.RetrieveResults
	workNodes       func(vchannel string) []*viewpb.QueryPlanWorkNode
}

func (s *dualVChannelReadUsageServer) GetQueryPlan(_ context.Context, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	plan := &viewpb.QueryPlan{
		ShardId:   req.GetShardId(),
		Version:   &viewpb.QueryViewVersion{QueryVersion: 1},
		Mvcc:      &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 100},
		WorkNodes: s.workNodes(req.GetShardId().GetVchannel()),
	}
	if sr := req.GetLegacySearchRequest(); sr != nil {
		plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(sr)}
	} else if qr := req.GetLegacyRetrieveRequest(); qr != nil {
		plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.CloneOf(qr)}
	}
	return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
}

func (s *dualVChannelReadUsageServer) SearchOnView(_ context.Context, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	s.searchExecCalls.Add(1)
	return &viewpb.SearchOnViewResponse{LegacyResults: s.searchResult(req)}, nil
}

func (s *dualVChannelReadUsageServer) SearchOnViewStream(stream viewpb.ViewQueryService_SearchOnViewStreamServer) error {
	initial, err := stream.Recv()
	if err != nil {
		return err
	}
	s.searchExecCalls.Add(1)
	s.streamCalls.Add(1)
	req := initial.GetRequest()
	chunks, err := searchreducestream.SplitSearchResult(s.searchResult(req), int(req.GetStreamChunkBytes()))
	if err != nil {
		return err
	}
	for _, chunk := range chunks {
		if err := stream.Send(&viewpb.SearchOnViewStreamResponse{
			Payload: &viewpb.SearchOnViewStreamResponse_Chunk{Chunk: chunk},
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *dualVChannelReadUsageServer) QueryOnView(_ context.Context, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	s.queryExecCalls.Add(1)
	return &viewpb.QueryOnViewResponse{LegacyResults: s.queryResult(req)}, nil
}

func (s *dualVChannelReadUsageServer) QueryOnViewStream(stream viewpb.ViewQueryService_QueryOnViewStreamServer) error {
	initial, err := stream.Recv()
	if err != nil {
		return err
	}
	s.queryExecCalls.Add(1)
	s.streamCalls.Add(1)
	req := initial.GetRequest()
	chunks, err := queryreducestream.SplitRetrieveResult(s.queryResult(req), int(req.GetStreamChunkBytes()))
	if err != nil {
		return err
	}
	for _, chunk := range chunks {
		if err := stream.Send(&viewpb.QueryOnViewStreamResponse{
			Payload: &viewpb.QueryOnViewStreamResponse_Chunk{Chunk: chunk},
		}); err != nil {
			return err
		}
	}
	return nil
}

type multiVChannelResolver struct {
	vchannels []string
}

func (r *multiVChannelResolver) ResolveVChannels(context.Context, int64) ([]string, error) {
	return r.vchannels, nil
}

func newStreamingReadUsageProxy(t *testing.T, vchannels []string, server *dualVChannelReadUsageServer) *Proxy {
	t.Helper()
	node, coordinator := newAutoLoadSchedulingProxy(t)
	cache := node.metaCache.(*MockCache)
	cache.EXPECT().GetPartitions(mock.Anything, mock.Anything, "collection").Return(map[string]int64{"_default": 11}, nil).Maybe()
	oldRateCol := rateCol
	require.NoError(t, node.initRateCollector())
	t.Cleanup(func() { rateCol = oldRateCol })

	loadInfo := mockey.Mock((*mocks.MockMixCoordClient).GetQueryViewLoadInfo).Return(
		&querypb.GetQueryViewLoadInfoResponse{Status: merr.Success()}, nil).Build()
	t.Cleanup(func() { loadInfo.UnPatch() })

	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	viewpb.RegisterQueryPlanServiceServer(grpcServer, server)
	viewpb.RegisterViewQueryServiceServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(func() { grpcServer.Stop(); _ = listener.Close() })

	conn, err := grpc.NewClient("passthrough:///streaming-read-usage",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	directory := snview.NewReplicaDirectoryForTest()
	for _, vch := range vchannels {
		directory.Set(vch, 1, &qviews.QueryViewVersion{}, false)
	}
	stream := directory.AcquireStream(t.Context(), funcutil.ToPhysicalChannel(vchannels[0]), nil)
	t.Cleanup(func() { stream.Close(); directory.Close() })

	client := queryclient.NewLegacyViewQueryClient(
		queryclient.ViewQueryClientConfig{LoadInfoClient: coordinator},
		&dqlRetryPlanClient{client: viewpb.NewQueryPlanServiceClient(conn), replicas: stream, ctx: t.Context()},
		&dqlRetryServiceClient{client: viewpb.NewViewQueryServiceClient(conn)},
		&multiVChannelResolver{vchannels: vchannels},
	)
	t.Cleanup(client.Close)
	node.viewQueryClient = client
	require.NoError(t, node.sched.Start())
	return node
}

// TestProxyDualVChannelPrunedSearchStreamingMatchesBatch verifies P2:
// with two vchannels (v0 pruned to 0 workers, v1 returning 1 hit < topK=2 with
// IsTopkReduce=false and read usage 120) and EnableResultLimitCheck=true, both
// Batch and Streaming execute exactly 1 search round, return identical results,
// and publish identical queried/returned bytes to RequestUsageReporter once.
func TestProxyDualVChannelPrunedSearchStreamingMatchesBatch(t *testing.T) {
	params := paramtable.Get()
	oldLimitCheck := params.AutoIndexConfig.EnableResultLimitCheck.SwapTempValue("true")
	t.Cleanup(func() { params.AutoIndexConfig.EnableResultLimitCheck.SwapTempValue(oldLimitCheck) })

	type outcome struct {
		execCalls int32
		ids       []int64
		reported  int64
		reports   int
		queried   float64
		returned  float64
	}

	run := func(t *testing.T, streaming bool) outcome {
		oldEnable := params.ProxyCfg.EnableReduceStream.SwapTempValue(fmt.Sprintf("%t", streaming))
		oldChunk := params.ProxyCfg.ReduceStreamChunkBytes.SwapTempValue("1")
		t.Cleanup(func() {
			params.ProxyCfg.EnableReduceStream.SwapTempValue(oldEnable)
			params.ProxyCfg.ReduceStreamChunkBytes.SwapTempValue(oldChunk)
		})

		_, reporter := configureByteUsage(t, true, true)
		db := fmt.Sprintf("%s_%t", t.Name(), streaming)
		t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), db) })

		server := &dualVChannelReadUsageServer{
			workNodes: func(vch string) []*viewpb.QueryPlanWorkNode {
				if vch == "by-dev-rootcoord-dml_0_100v0" {
					// VChannel A fully pruned (0 workers).
					return nil
				}
				return []*viewpb.QueryPlanWorkNode{{
					Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 11}},
				}}
			},
			searchResult: func(req *viewpb.SearchOnViewRequest) *internalpb.SearchResults {
				// VChannel B did NOT perform top-k reduction and returns 1 hit (< topK=2).
				return &internalpb.SearchResults{
					Status:          merr.Success(),
					MetricType:      "L2",
					NumQueries:      1,
					TopK:            req.GetLegacyReq().GetTopk(),
					IsTopkReduce:    false,
					SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 120},
					ResultData: &schemapb.SearchResultData{
						NumQueries: 1,
						TopK:       req.GetLegacyReq().GetTopk(),
						Topks:      []int64{1},
						Scores:     []float32{-0.5},
						Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{42}}}},
					},
				}
			},
		}

		vchannels := []string{"by-dev-rootcoord-dml_0_100v0", "by-dev-rootcoord-dml_0_100v1"}
		node := newStreamingReadUsageProxy(t, vchannels, server)
		plgBytes, err := proto.Marshal(constructTestVectorsPlaceholderGroup(1, 4, false))
		require.NoError(t, err)
		req := &milvuspb.SearchRequest{
			DbName:         db,
			CollectionName: "collection",
			DslType:        commonpb.DslType_BoolExprV1,
			SearchInput:    &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: plgBytes},
			SearchParams: []*commonpb.KeyValuePair{
				{Key: "anns_field", Value: "vector"},
				{Key: "topk", Value: "2"},
				{Key: "metric_type", Value: "L2"},
				{Key: "params", Value: `{"nprobe": 8}`},
			},
			Nq: 1,
		}
		// Update cache db name lookup for this sub-test.
		cache := node.metaCache.(*MockCache)
		cache.EXPECT().GetCollectionID(mock.Anything, db, "collection").Return(int64(100), nil).Maybe()
		baseInfo, err := cache.GetCollectionInfo(node.ctx, "db", "collection", 100)
		require.NoError(t, err)
		info := &collectionInfo{CollID: 100, VChannels: vchannels, Schema: baseInfo.Schema}
		cache.EXPECT().GetCollectionInfo(mock.Anything, db, "collection", mock.Anything).Return(info, nil).Maybe()
		cache.EXPECT().GetCollectionSchema(mock.Anything, db, "collection").Return(baseInfo.Schema, nil).Maybe()

		res, err := node.Search(t.Context(), req)
		require.NoError(t, err)
		require.NoError(t, merr.Error(res.GetStatus()))
		if streaming {
			require.GreaterOrEqual(t, server.streamCalls.Load(), int32(1))
		} else {
			require.Zero(t, server.streamCalls.Load())
		}
		require.Len(t, reporter.reports, 1)
		report := reporter.reports[0].(map[string]any)
		nodeID := paramtable.GetStringNodeID()
		return outcome{
			execCalls: server.searchExecCalls.Load(),
			ids:       res.GetResults().GetIds().GetIntId().GetData(),
			reported:  report[hookutil.BytesKey].(int64),
			reports:   len(reporter.reports),
			queried:   testutil.ToFloat64(metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, hookutil.OpTypeSearch, db, readUsageQuery)),
			returned:  testutil.ToFloat64(metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, hookutil.OpTypeSearch, db, readUsageReturn)),
		}
	}

	var batch, stream outcome
	t.Run("batch", func(t *testing.T) { batch = run(t, false) })
	t.Run("streaming", func(t *testing.T) { stream = run(t, true) })
	require.EqualValues(t, 1, batch.execCalls, "batch must not trigger spurious retry for pruned shard")
	require.EqualValues(t, 1, stream.execCalls, "streaming must execute exactly once")
	require.Equal(t, batch, stream)
	require.EqualValues(t, 120, stream.queried)
}

// TestProxyOuterRPCsStreamingReadUsageAndUpsert exercises real outer Proxy
// Query, HybridSearch, and Upsert (lookup) with EnableReduceStream=true,
// ReduceStreamChunkBytes=1, and a dedicated RequestUsageReporter.
func TestProxyOuterRPCsStreamingReadUsageAndUpsert(t *testing.T) {
	params := paramtable.Get()
	oldEnable := params.ProxyCfg.EnableReduceStream.SwapTempValue("true")
	oldChunk := params.ProxyCfg.ReduceStreamChunkBytes.SwapTempValue("1")
	t.Cleanup(func() {
		params.ProxyCfg.EnableReduceStream.SwapTempValue(oldEnable)
		params.ProxyCfg.ReduceStreamChunkBytes.SwapTempValue(oldChunk)
	})

	t.Run("query_and_hybrid_search_streaming_report_and_cancel_zero", func(t *testing.T) {
		_, reporter := configureByteUsage(t, true, true)
		db := "db"
		t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), db) })

		server := &dualVChannelReadUsageServer{
			workNodes: func(string) []*viewpb.QueryPlanWorkNode {
				return []*viewpb.QueryPlanWorkNode{{
					Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 11}},
				}}
			},
			queryResult: func(_ *viewpb.QueryOnViewRequest) *internalpb.RetrieveResults {
				return &internalpb.RetrieveResults{
					Status: merr.Success(),
					Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
					FieldsData: []*schemapb.FieldData{
						testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Int64, "id", 100, []int64{1, 2}),
						testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Int64, "", 1, []int64{10, 10}),
					},
					CostAggregation: &internalpb.CostAggregation{
						QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 88},
					},
				}
			},
			searchResult: func(req *viewpb.SearchOnViewRequest) *internalpb.SearchResults {
				return &internalpb.SearchResults{
					Status:          merr.Success(),
					MetricType:      "L2",
					NumQueries:      1,
					TopK:            req.GetLegacyReq().GetTopk(),
					SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 64},
					ResultData: &schemapb.SearchResultData{
						NumQueries: 1,
						TopK:       req.GetLegacyReq().GetTopk(),
						Topks:      []int64{2},
						Scores:     []float32{-0.1, -0.2},
						Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
					},
				}
			},
		}

		node := newStreamingReadUsageProxy(t, []string{"v0"}, server)

		// 1. Streaming Query with real RequestUsageReporter.
		qRes, err := node.Query(t.Context(), &milvuspb.QueryRequest{
			DbName:         db,
			CollectionName: "collection",
			Expr:           "id in [1, 2]",
			OutputFields:   []string{"id"},
		})
		require.NoError(t, err)
		require.NoError(t, merr.Error(qRes.GetStatus()))
		require.EqualValues(t, 1, server.streamCalls.Load())
		require.Len(t, reporter.reports, 1)
		// 88 queried + 16 returned (2 int64 PKs) = 104 bytes.
		require.EqualValues(t, 104, reporter.reports[0].(map[string]any)[hookutil.BytesKey])
		assertReadUsageBytes(t, hookutil.OpTypeQuery, db, 88, 16)

		// 2. Canceled Query reports strictly 0 additional bytes.
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		qCanceled, err := node.Query(canceledCtx, &milvuspb.QueryRequest{
			DbName:         db,
			CollectionName: "collection",
			Expr:           "id in [1, 2]",
			OutputFields:   []string{"id"},
		})
		require.NoError(t, err)
		require.Error(t, merr.Error(qCanceled.GetStatus()))
		require.Len(t, reporter.reports, 1)
		assertReadUsageBytes(t, hookutil.OpTypeQuery, db, 88, 16)

		// 3. Streaming HybridSearch with real RequestUsageReporter.
		plgBytes, err := proto.Marshal(constructTestVectorsPlaceholderGroup(1, 4, false))
		require.NoError(t, err)
		subReq := &milvuspb.SearchRequest{
			DbName:         db,
			CollectionName: "collection",
			DslType:        commonpb.DslType_BoolExprV1,
			SearchInput:    &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: plgBytes},
			SearchParams: []*commonpb.KeyValuePair{
				{Key: "anns_field", Value: "vector"},
				{Key: "topk", Value: "2"},
				{Key: "metric_type", Value: "L2"},
				{Key: "params", Value: `{"nprobe": 8}`},
			},
			Nq: 1,
		}
		hRes, err := node.HybridSearch(t.Context(), &milvuspb.HybridSearchRequest{
			DbName:         db,
			CollectionName: "collection",
			Requests:       []*milvuspb.SearchRequest{proto.CloneOf(subReq), proto.CloneOf(subReq)},
			RankParams: []*commonpb.KeyValuePair{
				{Key: "strategy", Value: "rrf"},
				{Key: "params", Value: `{"k": 60}`},
				{Key: "limit", Value: "2"},
			},
		})
		require.NoError(t, err)
		require.NoError(t, merr.Error(hRes.GetStatus()))
		require.EqualValues(t, 3, server.streamCalls.Load()) // 1 query + 2 hybrid sub-search streams
		require.Len(t, reporter.reports, 2)
		// 2 sub-searches * 64 queried = 128 queried bytes.
		nodeID := paramtable.GetStringNodeID()
		require.EqualValues(t, 128, testutil.ToFloat64(metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, hookutil.OpTypeHybridSearch, db, readUsageQuery)))
	})

	t.Run("upsert_lookup_uses_streaming_reduce_and_reports_usage", func(t *testing.T) {
		_, reporter := configureByteUsage(t, true, true)
		metacache.MockWriteSchemaForTest(t)

		server := &dualVChannelReadUsageServer{
			workNodes: func(string) []*viewpb.QueryPlanWorkNode {
				return []*viewpb.QueryPlanWorkNode{{
					Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 11}},
				}}
			},
			queryResult: func(_ *viewpb.QueryOnViewRequest) *internalpb.RetrieveResults {
				return &internalpb.RetrieveResults{
					Status: merr.Success(),
					Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
					FieldsData: []*schemapb.FieldData{
						testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Int64, "id", 100, []int64{1}),
						testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Int64, "", 1, []int64{10}),
					},
					CostAggregation: &internalpb.CostAggregation{
						QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 73},
					},
				}
			},
		}

		// Use the real queryTask PreExecute/Execute/PostExecute (no queryTask mocks)
		// so Upsert's PK lookup executes through real Streaming Reduce and ReadUsage().
		node := newStreamingReadUsageProxy(t, []string{"v0"}, server)
		cache := node.metaCache.(*MockCache)
		schema, err := cache.GetCollectionSchema(node.ctx, "db", "collection")
		require.NoError(t, err)
		schema.PkField.AutoID = true
		cache.EXPECT().GetDatabaseInfo(mock.Anything, "db").Return(&databaseInfo{DBID: 9}, nil).Maybe()
		cache.EXPECT().GetPartitionInfo(mock.Anything, "db", "collection", "").Return(&partitionInfo{Name: "_default", PartitionID: 11}, nil).Maybe()
		cache.EXPECT().GetPartitionID(mock.Anything, "db", "collection", "_default").Return(int64(11), nil).Maybe()
		chMgr := channelmgr.NewMockChannelsMgr(t)
		chMgr.EXPECT().GetVChannels(int64(100)).Return([]string{"v0"}, nil).Maybe()
		node.chMgr = chMgr

		node.rowIDAllocator = &allocator.IDAllocator{}
		allocOne := mockey.Mock((*allocator.IDAllocator).AllocOne).Return(int64(42), nil).Build()
		t.Cleanup(func() { allocOne.UnPatch() })
		alloc := mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(42), int64(43), nil).Build()
		t.Cleanup(func() { alloc.UnPatch() })

		fakeWAL := &dmlAutoLoadWAL{}
		oldWAL := streaming.WAL()
		streaming.SetWALForTest(fakeWAL)
		t.Cleanup(func() { streaming.SetWALForTest(oldWAL) })

		upsertWrite := mockey.Mock((*upsertTask).Execute).To(func(*upsertTask, context.Context) error {
			fakeWAL.calls++
			return nil
		}).Build()
		t.Cleanup(func() { upsertWrite.UnPatch() })

		db := "db"
		t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), db) })
		nodeID := paramtable.GetStringNodeID()
		reads := metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, hookutil.OpTypeUpsert, db, readUsageQuery)
		before := testutil.ToFloat64(reads)

		res, err := node.Upsert(node.ctx, &milvuspb.UpsertRequest{
			DbName: db, CollectionName: "collection", NumRows: 1, FieldsData: autoLoadTestRow(),
		})
		require.NoError(t, err)
		require.NoError(t, merr.Error(res.GetStatus()))
		require.EqualValues(t, 1, server.streamCalls.Load(), "Upsert lookup must use QueryOnViewStream")
		require.EqualValues(t, 73, testutil.ToFloat64(reads)-before)
		require.Len(t, reporter.reports, 1)
		require.EqualValues(t, 73, reporter.reports[0].(map[string]any)[hookutil.BytesKey])
	})
}
