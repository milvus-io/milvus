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

package dql

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/shardclient"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type testLeaderSearchStream struct {
	grpc.ClientStream
	ctx    context.Context
	send   func(*querypb.SearchStreamRequest)
	chunks []*internalpb.SearchResults
	err    error
}

func TestSearchReduceStreamPartialResultUsesBatch(t *testing.T) {
	paramtable.Init()
	tables := paramtable.Get()
	key := tables.QueryNodeCfg.PartialResultRequiredDataRatio.Key
	t.Cleanup(func() { tables.Reset(key) })
	task := &SearchTask{SearchRequest: &internalpb.SearchRequest{SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER}}
	tables.Save(key, "1")
	require.True(t, task.supportsStreamingReduce())
	tables.Save(key, "0.9")
	require.False(t, task.supportsStreamingReduce())
}

func (s *testLeaderSearchStream) Send(request *querypb.SearchStreamRequest) error {
	if s.send != nil {
		s.send(request)
	}
	return nil
}

func (s *testLeaderSearchStream) CloseSend() error { return nil }

func (s *testLeaderSearchStream) Recv() (*internalpb.SearchResults, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	if len(s.chunks) == 0 {
		if s.err != nil {
			return nil, s.err
		}
		return nil, io.EOF
	}
	chunk := s.chunks[0]
	s.chunks = s.chunks[1:]
	return chunk, nil
}

func TestSearchTaskReduceStreamBatchParity(t *testing.T) {
	t.Run("without offset", func(t *testing.T) { testSearchTaskReduceStreamBatchParity(t, 0, false) })
	t.Run("with offset", func(t *testing.T) { testSearchTaskReduceStreamBatchParity(t, 1, false) })
	t.Run("grouped with offset", func(t *testing.T) { testSearchTaskReduceStreamBatchParity(t, 1, true) })
}

func TestConsumeSearchStreamSingleVChannelQuota(t *testing.T) {
	quota := &paramtable.Get().QuotaConfig.MaxOutputSize
	for _, limit := range []int64{16, 15} {
		t.Run(fmt.Sprintf("quota%d", limit), func(t *testing.T) {
			defer quota.SwapTempValue(quota.SwapTempValue(fmt.Sprint(limit)))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			leader := &testLeaderSearchStream{ctx: ctx}
			for _, id := range []int64{1, 2} {
				data := genSearchResultData(1, 2, []int64{id}, []float32{-float32(id)})
				data.Topks[0] = 1
				data.FieldsData = []*schemapb.FieldData{getFieldData("value", 100, schemapb.DataType_Int64, []int64{id}, 1)}
				leader.chunks = append(leader.chunks, &internalpb.SearchResults{Status: merr.Success(), MetricType: "L2", ResultData: data})
			}
			inputs := []searchreducestream.ReduceStream{&grpcSearchStream{rpc: leader, cancel: cancel}}
			stream := searchreducestream.NewReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 2}, inputs, schemapb.DataType_Int64, quota.GetAsInt64(), 1)
			result, err := consumeSearchResultStream(ctx, stream)
			if err == nil {
				final, reduceErr := reduceResults(t.Context(), []*internalpb.SearchResults{result}, 1, 2, 0, "L2", schemapb.DataType_Int64, &planpb.QueryInfo{}, false, false, 0, nil, false)
				require.NoError(t, reduceErr)
				require.Equal(t, []int64{1, 2}, final.GetResults().GetFieldsData()[0].GetScalars().GetLongData().GetData())
			}
			if limit < 16 {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestGroupedSearchRetainedKeyQuota(t *testing.T) {
	quota := &paramtable.Get().QuotaConfig.MaxOutputSize
	ids := []int64{1, 2}
	single := genSearchResultData(1, 2, ids, []float32{-1, -2})
	single.Topks[0] = 2
	single.FieldsData = []*schemapb.FieldData{getFieldData("value", 100, schemapb.DataType_Int64, ids, 1)}
	single.GroupByFieldValue = getFieldData("group", 101, schemapb.DataType_Int64, []int64{10, 20}, 1)
	composite := genSearchResultData(1, 1, ids, []float32{-1, -2})
	composite.Topks[0] = 2
	composite.FieldsData = []*schemapb.FieldData{getFieldData("value", 100, schemapb.DataType_Int64, ids, 1)}
	number, err := typeutil.NewFieldDataBuilder(schemapb.DataType_Int8, false, 2)
	require.NoError(t, err)
	key := number.Add(nil).Add(nil).Build()
	key.FieldId = 101
	composite.GroupByFieldValues = []*schemapb.FieldData{key, getFieldData("name", 102, schemapb.DataType_VarChar, []string{"x", "x"}, 1)}

	for _, tc := range []struct {
		name          string
		data          *schemapb.SearchResultData
		info          *planpb.QueryInfo
		offset, bytes int64
		aggregation   bool
		wantIDs       []int64
	}{
		{"single", single, &planpb.QueryInfo{GroupByFieldId: 101, GroupSize: 1}, 0, 16, false, ids},
		{"skip first group", single, &planpb.QueryInfo{GroupByFieldId: 101, GroupSize: 1}, 1, 8, false, ids[1:]},
		{"composite", composite, &planpb.QueryInfo{GroupByFieldIds: []int64{101, 102}, GroupSize: 2}, 0, 16, false, ids},
		{"aggregation", composite, &planpb.QueryInfo{GroupByFieldIds: []int64{101, 102}, GroupSize: 2}, 0, 16, true, ids},
	} {
		for _, path := range []string{"Batch", "ReduceStream"} {
			for _, cap := range []int64{tc.bytes, tc.bytes - 1} {
				t.Run(fmt.Sprintf("%s/%s/quota%d", tc.name, path, cap), func(t *testing.T) {
					defer quota.SwapTempValue(quota.SwapTempValue(fmt.Sprint(cap)))
					result := &internalpb.SearchResults{Status: merr.Success(), MetricType: "L2", ResultData: proto.CloneOf(tc.data)}
					if path == "ReduceStream" {
						req := &internalpb.SearchRequest{Nq: 1, Topk: tc.data.TopK, Offset: tc.offset, GroupSize: tc.info.GroupSize, GroupByFieldId: tc.info.GroupByFieldId, GroupByFieldIds: tc.info.GroupByFieldIds}
						leader := &grpcSearchStream{rpc: &testLeaderSearchStream{ctx: t.Context()}, first: result, cancel: func() {}}
						stream := searchreducestream.NewReduceStream(req, []searchreducestream.ReduceStream{leader}, schemapb.DataType_Int64, cap, 1)
						var err error
						result, err = consumeSearchResultStream(t.Context(), stream)
						require.NoError(t, err)
					}
					final, err := reduceResults(t.Context(), []*internalpb.SearchResults{result}, 1, tc.data.TopK, tc.offset, "L2", schemapb.DataType_Int64, tc.info, false, tc.aggregation, 0, nil, false)
					if cap < tc.bytes {
						require.ErrorIs(t, err, merr.ErrParameterInvalid)
						require.ErrorContains(t, err, "maxOutputSize")
						return
					}
					require.NoError(t, err)
					require.Equal(t, tc.wantIDs, final.GetResults().GetIds().GetIntId().GetData())
					if tc.data == composite {
						require.Equal(t, []bool{false, false}, final.GetResults().GetGroupByFieldValues()[0].GetValidData())
						require.Equal(t, []string{"x", "x"}, final.GetResults().GetGroupByFieldValues()[1].GetScalars().GetStringData().GetData())
					}
				})
			}
		}
	}
}

func testSearchTaskReduceStreamBatchParity(t *testing.T, offset int64, grouped bool) {
	paramtable.Init()
	cfg := &paramtable.Get().ProxyCfg
	paramtable.Get().Save(cfg.EnableReduceStream.Key, "true")
	paramtable.Get().Save(cfg.ReduceStreamChunkBytes.Key, "1")
	t.Cleanup(func() {
		paramtable.Get().Reset(cfg.EnableReduceStream.Key)
		paramtable.Get().Reset(cfg.ReduceStreamChunkBytes.Key)
	})
	ctx := context.Background()
	req := &internalpb.SearchRequest{
		Base: &commonpb.MsgBase{}, Nq: 2, Topk: 2, Offset: offset,
		SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER,
	}

	lb := shardclient.NewMockLBPolicy(t)
	task := &SearchTask{
		ctx: ctx, SearchRequest: req, request: &milvuspb.SearchRequest{},
		schema: mustNewSchemaInfo(constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, "test")),
		lb:     lb, resultBuf: typeutil.NewConcurrentSet[*internalpb.SearchResults](),
	}

	batch := []*internalpb.SearchResults{
		{Status: merr.Success(), MetricType: "L2", ResultData: genSearchResultData(2, 2, []int64{1, 5, 6, 8}, []float32{-1, -4, -2, -3})},
		{Status: merr.Success(), MetricType: "L2", ResultData: genSearchResultData(2, 2, []int64{1, 2, 3}, []float32{-1, -1, -2})},
	}
	batch[0].ResultData.Topks = []int64{2, 2}
	batch[1].ResultData.Topks = []int64{2, 1}
	info := &planpb.QueryInfo{}
	if grouped {
		req.GroupByFieldId, req.GroupSize = 101, 2
		info.GroupByFieldId, info.GroupSize = req.GroupByFieldId, req.GroupSize
		// The first vector has three distinct groups, the second reuses NULL.
		// Both vchannels contribute to the same group across Chunk boundaries.
		for i, values := range [][]any{{int64(7), nil, nil, int64(8)}, {int64(7), int64(8), nil}} {
			b, err := typeutil.NewFieldDataBuilder(schemapb.DataType_Int64, false, len(values))
			require.NoError(t, err)
			for _, v := range values {
				b.Add(v)
			}
			batch[i].ResultData.GroupByFieldValue = b.Build()
		}
	}
	for i, result := range batch {
		result.ChannelsMvcc = map[string]uint64{[]string{"a", "b"}[i]: uint64(i + 1)}
	}
	batchResult, err := reduceResults(ctx, batch, 2, 2, offset, "L2", schemapb.DataType_Int64, info, false, false, 0, nil, false)
	require.NoError(t, err)

	a, b := mocks.NewMockQueryNodeClient(t), mocks.NewMockQueryNodeClient(t)
	var opened []*testLeaderSearchStream
	for i, qn := range []*mocks.MockQueryNodeClient{a, b} {
		result := proto.CloneOf(batch[i])
		channel := []string{"a", "b"}[i]
		var chunks []*internalpb.SearchResults
		require.NoError(t, searchreducestream.SplitSearchResult(result, 2, 2, 1, func(chunk *internalpb.SearchResults) error {
			chunks = append(chunks, chunk)
			return nil
		}))
		qn.EXPECT().SearchStream(mock.Anything).RunAndReturn(func(rpcCtx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_SearchStreamClient, error) {
			stream := &testLeaderSearchStream{ctx: rpcCtx, chunks: chunks, send: func(request *querypb.SearchStreamRequest) {
				require.EqualValues(t, 1, request.GetChunkBytes())
				require.EqualValues(t, 1, request.GetRequest().GetTotalChannelNum())
				require.Equal(t, []string{channel}, request.GetRequest().GetDmlChannels())
			}}
			opened = append(opened, stream)
			return stream, nil
		}).Once()
	}
	lb.EXPECT().UpdateCostMetrics(mock.Anything, mock.Anything).Twice()
	lb.EXPECT().Execute(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, workload shardclient.CollectionWorkLoad) error {
		if err := workload.Exec(ctx, 1, a, "a"); err != nil {
			return err
		}
		return workload.Exec(ctx, 2, b, "b")
	}).Once()

	require.NoError(t, task.Execute(ctx))
	chunks, err := task.collectSearchResults(ctx)
	require.NoError(t, err)
	require.Len(t, chunks, 1, "ordinary post-processing sees one already-merged result")
	require.Equal(t, map[string]uint64{"a": 1, "b": 2}, chunks[0].GetChannelsMvcc())
	if grouped {
		require.Equal(t, []int64{3, 3}, chunks[0].GetResultData().GetTopks(), "keep the offset group but discard the third group")
	}
	streamResult, err := reduceResults(ctx, chunks, 2, 2, offset, "L2", schemapb.DataType_Int64, info, false, false, 0, nil, false)
	require.NoError(t, err)
	require.True(t, proto.Equal(batchResult, streamResult), "batch: %v; stream: %v", batchResult, streamResult)
	for _, stream := range opened {
		require.ErrorIs(t, stream.ctx.Err(), context.Canceled)
	}
}

func TestHybridSearchStreamReportsCostFromLeaderSummary(t *testing.T) {
	qn := mocks.NewMockQueryNodeClient(t)
	lb := shardclient.NewMockLBPolicy(t)
	req := &internalpb.SearchRequest{Base: &commonpb.MsgBase{}, IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{Nq: 1, Topk: 2}}}
	task := &SearchTask{SearchRequest: req, lb: lb, queryChannelsNode: typeutil.NewConcurrentMap[string, int64]()}
	cost := &internalpb.CostAggregation{TotalRelatedDataSize: 37}
	qn.EXPECT().SearchStream(mock.Anything).RunAndReturn(func(ctx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_SearchStreamClient, error) {
		return &testLeaderSearchStream{ctx: ctx, chunks: []*internalpb.SearchResults{
			{IsAdvanced: true, SubResults: []*internalpb.SubSearchResults{{ReqIndex: 0}}}, {IsAdvanced: true, CostAggregation: cost},
		}, send: func(open *querypb.SearchStreamRequest) {
			require.EqualValues(t, 1, open.GetChunkBytes())
		}}, nil
	}).Once()
	lb.EXPECT().UpdateCostMetrics(int64(1), cost).Once()
	stream, err := task.openSearchStream(t.Context(), qn, 1, "a", 1)
	require.NoError(t, err)
	defer stream.Close()
	for range 2 {
		_, err = stream.Recv()
		require.NoError(t, err)
	}
}

func TestSearchStreamFirstStatusIsAvailableForLeaderRetry(t *testing.T) {
	qn := mocks.NewMockQueryNodeClient(t)
	mgr := shardclient.NewMockShardClientManager(t)
	task := &SearchTask{SearchRequest: &internalpb.SearchRequest{Base: &commonpb.MsgBase{}, CollectionID: 42}, shardClientMgr: mgr}
	var rpcCtx context.Context
	qn.EXPECT().SearchStream(mock.Anything).RunAndReturn(func(ctx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_SearchStreamClient, error) {
		rpcCtx = ctx
		return &testLeaderSearchStream{ctx: ctx, chunks: []*internalpb.SearchResults{
			{Status: merr.Status(merr.WrapErrCollectionNotLoaded(42))},
		}}, nil
	}).Once()
	mgr.EXPECT().InvalidateShardLeaderCache([]int64{42}).Once()

	stream, err := task.openSearchStream(context.Background(), qn, 1, "a", 1)
	require.Nil(t, stream)
	require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
	require.ErrorIs(t, rpcCtx.Err(), context.Canceled)
}

func TestSearchStreamFallsBackToUnaryBeforeFirstChunk(t *testing.T) {
	qn := mocks.NewMockQueryNodeClient(t)
	lb := shardclient.NewMockLBPolicy(t)
	task := &SearchTask{
		SearchRequest: &internalpb.SearchRequest{Base: &commonpb.MsgBase{}},
		lb:            lb, queryChannelsNode: typeutil.NewConcurrentMap[string, int64](),
	}
	var rpcCtx context.Context
	qn.EXPECT().SearchStream(mock.Anything).RunAndReturn(func(ctx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_SearchStreamClient, error) {
		rpcCtx = ctx
		return &testLeaderSearchStream{ctx: ctx, err: status.Error(codes.Unimplemented, "old leader")}, nil
	}).Once()
	batch := &internalpb.SearchResults{Status: merr.Success(), NumQueries: 1}
	qn.EXPECT().Search(mock.Anything, mock.Anything).Return(batch, nil).Once()
	lb.EXPECT().UpdateCostMetrics(int64(1), mock.Anything).Once()

	stream, err := task.openSearchStream(context.Background(), qn, 1, "a", 1)
	require.NoError(t, err)
	defer stream.Close()
	require.ErrorIs(t, rpcCtx.Err(), context.Canceled)
	result, err := stream.Recv()
	require.NoError(t, err)
	require.Same(t, batch, result)
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestHybridGroupReduceStreamPreFusionQuota(t *testing.T) {
	for _, tc := range []struct{ limit, offset int64 }{{32, 0}, {31, 0}, {32, 1}, {31, 1}} {
		t.Run(fmt.Sprintf("quota%d/offset%d", tc.limit, tc.offset), func(t *testing.T) {
			req := &internalpb.SearchRequest{Nq: 1, Topk: 1 + tc.offset, Offset: tc.offset, GroupByFieldId: 101, GroupSize: 1}
			var inputs []searchreducestream.ReduceStream
			for _, id := range []int64{1, 2} {
				data := genSearchResultData(1, req.Topk, []int64{id}, []float32{-float32(id)})
				data.Topks[0] = 1
				data.FieldsData = []*schemapb.FieldData{getFieldData("value", 100, schemapb.DataType_Int64, []int64{id}, 1)}
				data.GroupByFieldValue = getFieldData("group", 101, schemapb.DataType_Int64, []int64{7}, 1)
				chunk := &internalpb.SearchResults{Status: merr.Success(), MetricType: "L2", ResultData: data}
				leader := &testLeaderSearchStream{ctx: t.Context(), chunks: []*internalpb.SearchResults{chunk}}
				inputs = append(inputs, &grpcSearchStream{rpc: leader, cancel: func() {}})
			}
			stream := searchreducestream.NewHybridGroupReduceStream(req, inputs, schemapb.DataType_Int64, tc.limit, 1)
			got, err := consumeSearchResultStream(t.Context(), stream)
			if tc.limit < 32 {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "maxOutputSize")
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []int64{1, 2}, got.GetResultData().GetIds().GetIntId().GetData())
		})
	}
}

func TestHybridGroupReduceStreamBatchParity(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	const groupFieldID = 101
	op := hybridSearchReduceOperator{
		traceCtx: ctx, primaryFieldSchema: &schemapb.FieldSchema{DataType: schemapb.DataType_Int64},
		subReqs: []*internalpb.SubSearchRequest{
			{Nq: 2, Topk: 2, Offset: 1, GroupByFieldId: groupFieldID, GroupSize: 2}, {Nq: 2, Topk: 2, Offset: 1},
		},
		queryInfos: []*planpb.QueryInfo{{GroupByFieldId: groupFieldID, GroupSize: 2}, {}},
	}
	batch := make([]*internalpb.SearchResults, 2)
	lb := shardclient.NewMockLBPolicy(t)
	task := &SearchTask{
		ctx: ctx, SearchRequest: &internalpb.SearchRequest{Base: &commonpb.MsgBase{}, IsAdvanced: true, Nq: 2, SubReqs: op.subReqs},
		lb: lb, resultBuf: typeutil.NewConcurrentSet[*internalpb.SearchResults](), queryChannelsNode: typeutil.NewConcurrentMap[string, int64](),
		schema: mustNewSchemaInfo(constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, "test")),
	}
	nodes := []*mocks.MockQueryNodeClient{mocks.NewMockQueryNodeClient(t), mocks.NewMockQueryNodeClient(t)}
	for i := range batch {
		offset := int64(i * 10)
		grouped := genSearchResultData(2, 2, []int64{1, 2 + offset, 3 + offset, 4 + offset, 5 + offset, 6 + offset}, []float32{-1, -2, -3, -1, -2, -3})
		grouped.Topks = []int64{3, 3}
		grouped.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_Int64, ValidData: []bool{true, false, true, true, true, false},
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{7, 7, 8, 8}}},
			}},
		}
		plain := genSearchResultData(2, 2, []int64{1 + offset, 2 + offset, 3 + offset, 4 + offset}, []float32{1, 0.5, 1, 0.5})
		plain.Topks = []int64{2, 2}
		batch[i] = &internalpb.SearchResults{
			Status: merr.Success(), IsAdvanced: true, NumQueries: 2,
			ChannelsMvcc: map[string]uint64{"a": 1},
			SubResults: []*internalpb.SubSearchResults{
				{ReqIndex: 0, NumQueries: 2, TopK: 2, MetricType: "L2", ResultData: grouped},
				{ReqIndex: 1, NumQueries: 2, TopK: 2, MetricType: "IP", ResultData: plain},
			},
		}
		rpc := &testLeaderSearchStream{send: func(open *querypb.SearchStreamRequest) {
			require.EqualValues(t, 1, open.GetChunkBytes())
		}}
		require.NoError(t, searchreducestream.SplitHybridSearchResult(proto.CloneOf(batch[i]), 1, func(chunk *internalpb.SearchResults) error {
			rpc.chunks = append(rpc.chunks, chunk)
			return nil
		}))
		if i == 0 {
			rpc.chunks = append(rpc.chunks, &internalpb.SearchResults{IsAdvanced: true, CostAggregation: &internalpb.CostAggregation{}})
		}
		nodes[i].EXPECT().SearchStream(mock.Anything).RunAndReturn(func(ctx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_SearchStreamClient, error) {
			rpc.ctx = ctx
			return rpc, nil
		}).Once()
	}
	lb.EXPECT().UpdateCostMetrics(mock.Anything, mock.Anything).Once()
	lb.EXPECT().Execute(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, w shardclient.CollectionWorkLoad) error {
		if err := w.Exec(ctx, 1, nodes[0], "a"); err != nil {
			return err
		}
		return w.Exec(ctx, 2, nodes[1], "b")
	}).Once()
	require.NoError(t, task.executeSearchStream(ctx, shardclient.CollectionWorkLoad{}, 1))
	drained, err := task.collectSearchResults(ctx)
	require.NoError(t, err)
	require.Len(t, drained, 1)
	candidates := drained[0].GetSubResults()[0].GetResultData()
	require.Equal(t, []int64{6, 6}, candidates.GetTopks())
	require.Equal(t, []int64{1, 2, 3, 1, 12, 13, 4, 5, 6, 14, 15, 16}, candidates.GetIds().GetIntId().GetData())
	require.Equal(t, map[string]uint64{"a": 1}, drained[0].GetChannelsMvcc())
	want, err := op.run(ctx, nil, batch)
	require.NoError(t, err)
	got, err := op.run(ctx, nil, drained)
	require.NoError(t, err)
	wantResults, gotResults := want[0].([]*milvuspb.SearchResults), got[0].([]*milvuspb.SearchResults)
	require.Len(t, gotResults, len(wantResults))
	for i, expected := range wantResults {
		require.True(t, proto.Equal(expected, gotResults[i]), "sub-search %d: Batch %v; stream %v", i, expected, gotResults[i])
	}
	require.Equal(t, []int64{6, 6}, gotResults[0].GetResults().GetTopks(), "grouped candidates must not be clipped before fusion")
}

type testLeaderQueryStream struct {
	grpc.ClientStream
	ctx    context.Context
	send   func(*querypb.QueryReduceStreamRequest)
	chunks []*internalpb.RetrieveResults
	err    error
}

func (s *testLeaderQueryStream) Send(request *querypb.QueryReduceStreamRequest) error {
	if s.send != nil {
		s.send(request)
	}
	return nil
}

func (s *testLeaderQueryStream) CloseSend() error { return nil }

func (s *testLeaderQueryStream) Recv() (*internalpb.RetrieveResults, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	if len(s.chunks) == 0 {
		if s.err != nil {
			return nil, s.err
		}
		return nil, io.EOF
	}
	chunk := s.chunks[0]
	s.chunks = s.chunks[1:]
	return chunk, nil
}

func TestSearchStreamMidStreamRetry(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.ProxyCfg.EnableReduceStream.Key, "true")
	params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, "1")
	t.Cleanup(func() {
		params.Reset(params.ProxyCfg.EnableReduceStream.Key)
		params.Reset(params.ProxyCfg.ReduceStreamChunkBytes.Key)
	})
	schema := mustNewSchemaInfo(constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, "test"))
	first := &internalpb.SearchResults{
		Status: merr.Success(), MetricType: "L2", NumQueries: 1, TopK: 2,
		ResultData: genSearchResultData(1, 2, []int64{1}, []float32{0.9}),
	}
	first.ResultData.Topks = []int64{1}
	second := &internalpb.SearchResults{
		Status: merr.Success(), MetricType: "L2", NumQueries: 1, TopK: 2,
		ResultData: genSearchResultData(1, 2, []int64{2}, []float32{0.8}),
	}
	second.ResultData.Topks = []int64{1}

	t.Run("retries_unavailable_and_keeps_captured_chunk_bytes", func(t *testing.T) {
		qn := mocks.NewMockQueryNodeClient(t)
		lb := shardclient.NewMockLBPolicy(t)
		mgr := shardclient.NewMockShardClientManager(t)
		task := &SearchTask{
			ctx: t.Context(), schema: schema, lb: lb, shardClientMgr: mgr,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{}, CollectionID: 7, Nq: 1, Topk: 2,
				SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER,
			},
			request:           &milvuspb.SearchRequest{},
			resultBuf:         typeutil.NewConcurrentSet[*internalpb.SearchResults](),
			queryChannelsNode: typeutil.NewConcurrentMap[string, int64](),
		}
		attempts := 0
		qn.EXPECT().SearchStream(mock.Anything).RunAndReturn(func(rpcCtx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_SearchStreamClient, error) {
			attempts++
			if attempts == 1 {
				return &testLeaderSearchStream{
					ctx:    rpcCtx,
					chunks: []*internalpb.SearchResults{proto.CloneOf(first)},
					err:    status.Error(codes.Unavailable, "leader restarted mid-stream"),
					send: func(open *querypb.SearchStreamRequest) {
						require.EqualValues(t, 1, open.GetChunkBytes())
						params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, "64")
					},
				}, nil
			}
			return &testLeaderSearchStream{
				ctx:    rpcCtx,
				chunks: []*internalpb.SearchResults{proto.CloneOf(first), proto.CloneOf(second)},
				send: func(open *querypb.SearchStreamRequest) {
					require.EqualValues(t, 1, open.GetChunkBytes())
				},
			}, nil
		}).Twice()
		mgr.EXPECT().InvalidateShardLeaderCache([]int64{7}).Once()
		lb.EXPECT().UpdateCostMetrics(mock.Anything, mock.Anything).Twice()
		lb.EXPECT().Execute(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, w shardclient.CollectionWorkLoad) error {
			require.True(t, w.OverloadRetryable)
			require.False(t, w.Hedgeable)
			return w.Exec(ctx, 1, qn, "ch")
		}).Twice()

		require.NoError(t, task.Execute(t.Context()))
		require.Equal(t, 2, attempts)
		collected := task.resultBuf.Collect()
		require.Len(t, collected, 1)
		require.Equal(t, []int64{1, 2}, collected[0].GetResultData().GetIds().GetIntId().GetData())
	})

	t.Run("does_not_retry_non_retryable_or_open_failure", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			opened bool
			err    error
		}{
			{"non_retryable_mid_stream", true, merr.WrapErrParameterInvalidMsg("bad query")},
			{"overload_mid_stream", true, merr.WrapErrTooManyRequests(200)},
			{"open_failure", false, status.Error(codes.Unavailable, "all leaders failed open")},
		} {
			t.Run(tc.name, func(t *testing.T) {
				qn := mocks.NewMockQueryNodeClient(t)
				lb := shardclient.NewMockLBPolicy(t)
				task := &SearchTask{
					ctx: t.Context(), schema: schema, lb: lb,
					SearchRequest: &internalpb.SearchRequest{
						Base: &commonpb.MsgBase{}, CollectionID: 7, Nq: 1, Topk: 2,
						SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER,
					},
					request:           &milvuspb.SearchRequest{},
					resultBuf:         typeutil.NewConcurrentSet[*internalpb.SearchResults](),
					queryChannelsNode: typeutil.NewConcurrentMap[string, int64](),
				}
				if tc.opened {
					qn.EXPECT().SearchStream(mock.Anything).RunAndReturn(func(rpcCtx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_SearchStreamClient, error) {
						return &testLeaderSearchStream{ctx: rpcCtx, chunks: []*internalpb.SearchResults{proto.CloneOf(first)}, err: tc.err}, nil
					}).Once()
					lb.EXPECT().UpdateCostMetrics(mock.Anything, mock.Anything).Once()
					lb.EXPECT().Execute(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, w shardclient.CollectionWorkLoad) error {
						return w.Exec(ctx, 1, qn, "ch")
					}).Once()
				} else {
					lb.EXPECT().Execute(mock.Anything, mock.Anything).Return(tc.err).Once()
				}
				err := task.Execute(t.Context())
				require.ErrorIs(t, err, tc.err)
				require.Empty(t, task.resultBuf.Collect())
			})
		}
	})
}

func TestQueryStreamMidStreamRetry(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.ProxyCfg.EnableReduceStream.Key, "true")
	params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, "1")
	t.Cleanup(func() {
		params.Reset(params.ProxyCfg.EnableReduceStream.Key)
		params.Reset(params.ProxyCfg.ReduceStreamChunkBytes.Key)
	})
	schema := mustNewSchemaInfo(constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, "test"))
	first := &internalpb.RetrieveResults{
		Status: merr.Success(),
		Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
		FieldsData: []*schemapb.FieldData{
			getFieldData("int64", 100, schemapb.DataType_Int64, []int64{10}, 1),
		},
	}
	second := &internalpb.RetrieveResults{
		Status: merr.Success(),
		Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{2}}}},
		FieldsData: []*schemapb.FieldData{
			getFieldData("int64", 100, schemapb.DataType_Int64, []int64{20}, 1),
		},
	}

	qn := mocks.NewMockQueryNodeClient(t)
	lb := shardclient.NewMockLBPolicy(t)
	mgr := shardclient.NewMockShardClientManager(t)
	task := &QueryTask{
		ctx: t.Context(), schema: schema, lb: lb, shardclientMgr: mgr,
		RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}, CollectionID: 7, Limit: 10},
		request:         &milvuspb.QueryRequest{},
		resultBuf:       typeutil.NewConcurrentSet[*internalpb.RetrieveResults](),
	}
	attempts := 0
	qn.EXPECT().QueryReduceStream(mock.Anything).RunAndReturn(func(rpcCtx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_QueryReduceStreamClient, error) {
		attempts++
		if attempts == 1 {
			return &testLeaderQueryStream{
				ctx:    rpcCtx,
				chunks: []*internalpb.RetrieveResults{proto.CloneOf(first)},
				err:    status.Error(codes.Unavailable, "leader restarted mid-stream"),
				send: func(open *querypb.QueryReduceStreamRequest) {
					require.EqualValues(t, 1, open.GetChunkBytes())
					params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, "64")
				},
			}, nil
		}
		return &testLeaderQueryStream{
			ctx:    rpcCtx,
			chunks: []*internalpb.RetrieveResults{proto.CloneOf(first), proto.CloneOf(second)},
			send: func(open *querypb.QueryReduceStreamRequest) {
				require.EqualValues(t, 1, open.GetChunkBytes())
			},
		}, nil
	}).Twice()
	mgr.EXPECT().InvalidateShardLeaderCache([]int64{7}).Once()
	lb.EXPECT().UpdateCostMetrics(mock.Anything, mock.Anything).Twice()
	lb.EXPECT().Execute(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, w shardclient.CollectionWorkLoad) error {
		require.True(t, w.OverloadRetryable)
		require.False(t, w.Hedgeable)
		return w.Exec(ctx, 1, qn, "ch")
	}).Twice()

	require.NoError(t, task.Execute(t.Context()))
	require.Equal(t, 2, attempts)
	collected := task.resultBuf.Collect()
	require.Len(t, collected, 1)
	require.Equal(t, []int64{1, 2}, collected[0].GetIds().GetIntId().GetData())
}

func TestReduceStreamRetriesLeaderStatusFromMidStreamWorkerDisconnect(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.ProxyCfg.EnableReduceStream.Key, "true")
	params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, "1")
	t.Cleanup(func() {
		params.Reset(params.ProxyCfg.EnableReduceStream.Key)
		params.Reset(params.ProxyCfg.ReduceStreamChunkBytes.Key)
	})
	schema := mustNewSchemaInfo(constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, "test"))
	workerDisconnectStatus := merr.Status(merr.Wrapf(
		merr.WrapErrServiceUnavailableErr(status.Error(codes.Unavailable, "worker disconnected mid-stream"), "worker 2 stream failed"),
		"child stream 0 Recv failed",
	))
	require.True(t, workerDisconnectStatus.GetRetriable())

	t.Run("search", func(t *testing.T) {
		first := &internalpb.SearchResults{
			Status: merr.Success(), MetricType: "L2", NumQueries: 1, TopK: 2,
			ResultData: genSearchResultData(1, 2, []int64{1}, []float32{0.9}),
		}
		first.ResultData.Topks = []int64{1}
		second := &internalpb.SearchResults{
			Status: merr.Success(), MetricType: "L2", NumQueries: 1, TopK: 2,
			ResultData: genSearchResultData(1, 2, []int64{2}, []float32{0.8}),
		}
		second.ResultData.Topks = []int64{1}

		qn := mocks.NewMockQueryNodeClient(t)
		lb := shardclient.NewMockLBPolicy(t)
		mgr := shardclient.NewMockShardClientManager(t)
		task := &SearchTask{
			ctx: t.Context(), schema: schema, lb: lb, shardClientMgr: mgr,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{}, CollectionID: 7, Nq: 1, Topk: 2,
				SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER,
			},
			request:           &milvuspb.SearchRequest{},
			resultBuf:         typeutil.NewConcurrentSet[*internalpb.SearchResults](),
			queryChannelsNode: typeutil.NewConcurrentMap[string, int64](),
		}
		attempts := 0
		qn.EXPECT().SearchStream(mock.Anything).RunAndReturn(func(rpcCtx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_SearchStreamClient, error) {
			attempts++
			if attempts == 1 {
				return &testLeaderSearchStream{
					ctx:    rpcCtx,
					chunks: []*internalpb.SearchResults{proto.CloneOf(first), {Status: workerDisconnectStatus}},
				}, nil
			}
			return &testLeaderSearchStream{
				ctx:    rpcCtx,
				chunks: []*internalpb.SearchResults{proto.CloneOf(first), proto.CloneOf(second)},
			}, nil
		}).Twice()
		mgr.EXPECT().InvalidateShardLeaderCache([]int64{7}).Once()
		lb.EXPECT().UpdateCostMetrics(mock.Anything, mock.Anything).Twice()
		lb.EXPECT().Execute(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, w shardclient.CollectionWorkLoad) error {
			return w.Exec(ctx, int64(attempts+1), qn, "ch")
		}).Twice()

		require.NoError(t, task.Execute(t.Context()))
		require.Equal(t, 2, attempts)
		collected := task.resultBuf.Collect()
		require.Len(t, collected, 1)
		require.Equal(t, []int64{1, 2}, collected[0].GetResultData().GetIds().GetIntId().GetData())
	})

	t.Run("query", func(t *testing.T) {
		first := &internalpb.RetrieveResults{
			Status:     merr.Success(),
			Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
			FieldsData: []*schemapb.FieldData{getFieldData("int64", 100, schemapb.DataType_Int64, []int64{10}, 1)},
		}
		second := &internalpb.RetrieveResults{
			Status:     merr.Success(),
			Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{2}}}},
			FieldsData: []*schemapb.FieldData{getFieldData("int64", 100, schemapb.DataType_Int64, []int64{20}, 1)},
		}

		qn := mocks.NewMockQueryNodeClient(t)
		lb := shardclient.NewMockLBPolicy(t)
		mgr := shardclient.NewMockShardClientManager(t)
		task := &QueryTask{
			ctx: t.Context(), schema: schema, lb: lb, shardclientMgr: mgr,
			RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}, CollectionID: 7, Limit: 10},
			request:         &milvuspb.QueryRequest{},
			resultBuf:       typeutil.NewConcurrentSet[*internalpb.RetrieveResults](),
		}
		attempts := 0
		qn.EXPECT().QueryReduceStream(mock.Anything).RunAndReturn(func(rpcCtx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_QueryReduceStreamClient, error) {
			attempts++
			if attempts == 1 {
				return &testLeaderQueryStream{
					ctx:    rpcCtx,
					chunks: []*internalpb.RetrieveResults{proto.CloneOf(first), {Status: workerDisconnectStatus}},
				}, nil
			}
			return &testLeaderQueryStream{
				ctx:    rpcCtx,
				chunks: []*internalpb.RetrieveResults{proto.CloneOf(first), proto.CloneOf(second)},
			}, nil
		}).Twice()
		mgr.EXPECT().InvalidateShardLeaderCache([]int64{7}).Once()
		lb.EXPECT().UpdateCostMetrics(mock.Anything, mock.Anything).Twice()
		lb.EXPECT().Execute(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, w shardclient.CollectionWorkLoad) error {
			return w.Exec(ctx, int64(attempts+1), qn, "ch")
		}).Twice()

		require.NoError(t, task.Execute(t.Context()))
		require.Equal(t, 2, attempts)
		collected := task.resultBuf.Collect()
		require.Len(t, collected, 1)
		require.Equal(t, []int64{1, 2}, collected[0].GetIds().GetIntId().GetData())
	})
}

func TestStreamSerialOverloadFailover(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.ProxyCfg.EnableReduceStream.Key, "true")
	params.Save(params.ProxyCfg.ReduceStreamChunkBytes.Key, "1")
	t.Cleanup(func() {
		params.Reset(params.ProxyCfg.EnableReduceStream.Key)
		params.Reset(params.ProxyCfg.ReduceStreamChunkBytes.Key)
	})
	schema := mustNewSchemaInfo(constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, "test"))
	overload := merr.Status(merr.WrapErrTooManyRequests(200))

	t.Run("search", func(t *testing.T) {
		qn, lb, mgr := mocks.NewMockQueryNodeClient(t), shardclient.NewMockLBPolicy(t), shardclient.NewMockShardClientManager(t)
		okChunk := &internalpb.SearchResults{
			Status: merr.Success(), MetricType: "L2", NumQueries: 1, TopK: 1,
			ResultData: genSearchResultData(1, 1, []int64{9}, []float32{0.5}),
		}
		okChunk.ResultData.Topks = []int64{1}
		qn.EXPECT().SearchStream(mock.Anything).RunAndReturn(func(rpcCtx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_SearchStreamClient, error) {
			return &testLeaderSearchStream{ctx: rpcCtx, chunks: []*internalpb.SearchResults{{Status: overload}}}, nil
		}).Once()
		qn.EXPECT().SearchStream(mock.Anything).RunAndReturn(func(rpcCtx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_SearchStreamClient, error) {
			return &testLeaderSearchStream{ctx: rpcCtx, chunks: []*internalpb.SearchResults{okChunk}}, nil
		}).Once()
		lb.EXPECT().UpdateCostMetrics(int64(2), mock.Anything).Once()
		task := &SearchTask{
			ctx: t.Context(), schema: schema, lb: lb, shardClientMgr: mgr,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{}, CollectionID: 7, Nq: 1, Topk: 1,
				SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER,
			},
			request:           &milvuspb.SearchRequest{},
			resultBuf:         typeutil.NewConcurrentSet[*internalpb.SearchResults](),
			queryChannelsNode: typeutil.NewConcurrentMap[string, int64](),
		}
		lb.EXPECT().Execute(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, w shardclient.CollectionWorkLoad) error {
			require.True(t, w.OverloadRetryable)
			require.False(t, w.Hedgeable)
			require.ErrorIs(t, w.Exec(ctx, 1, qn, "ch"), merr.ErrServiceTooManyRequests)
			_, published := task.queryChannelsNode.Get("ch")
			require.False(t, published)
			return w.Exec(ctx, 2, qn, "ch")
		}).Once()
		require.NoError(t, task.Execute(t.Context()))
		collected := task.resultBuf.Collect()
		require.Len(t, collected, 1)
		require.Equal(t, []int64{9}, collected[0].GetResultData().GetIds().GetIntId().GetData())
	})

	t.Run("query", func(t *testing.T) {
		qn, lb, mgr := mocks.NewMockQueryNodeClient(t), shardclient.NewMockLBPolicy(t), shardclient.NewMockShardClientManager(t)
		okChunk := &internalpb.RetrieveResults{
			Status:     merr.Success(),
			Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{9}}}},
			FieldsData: []*schemapb.FieldData{getFieldData("int64", 100, schemapb.DataType_Int64, []int64{90}, 1)},
		}
		qn.EXPECT().QueryReduceStream(mock.Anything).RunAndReturn(func(rpcCtx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_QueryReduceStreamClient, error) {
			return &testLeaderQueryStream{ctx: rpcCtx, chunks: []*internalpb.RetrieveResults{{Status: overload}}}, nil
		}).Once()
		qn.EXPECT().QueryReduceStream(mock.Anything).RunAndReturn(func(rpcCtx context.Context, _ ...grpc.CallOption) (querypb.QueryNode_QueryReduceStreamClient, error) {
			return &testLeaderQueryStream{ctx: rpcCtx, chunks: []*internalpb.RetrieveResults{okChunk}}, nil
		}).Once()
		lb.EXPECT().UpdateCostMetrics(int64(2), mock.Anything).Once()
		task := &QueryTask{
			ctx: t.Context(), schema: schema, lb: lb, shardclientMgr: mgr,
			RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}, CollectionID: 7, Limit: 10},
			request:         &milvuspb.QueryRequest{},
			resultBuf:       typeutil.NewConcurrentSet[*internalpb.RetrieveResults](),
		}
		lb.EXPECT().Execute(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, w shardclient.CollectionWorkLoad) error {
			require.True(t, w.OverloadRetryable)
			require.False(t, w.Hedgeable)
			require.ErrorIs(t, w.Exec(ctx, 1, qn, "ch"), merr.ErrServiceTooManyRequests)
			return w.Exec(ctx, 2, qn, "ch")
		}).Once()
		require.NoError(t, task.Execute(t.Context()))
		collected := task.resultBuf.Collect()
		require.Len(t, collected, 1)
		require.Equal(t, []int64{9}, collected[0].GetIds().GetIntId().GetData())
	})
}
