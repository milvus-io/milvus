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

package viewquery

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	serviceinterceptor "github.com/milvus-io/milvus/internal/util/streamingutil/service/interceptor"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type sendStatusTestState struct {
	ctx              context.Context
	sendErr, recvErr error
	closeCount       int
}

type sendStatusTestClient struct {
	viewpb.ViewQueryServiceClient
	state *sendStatusTestState
}

func (c *sendStatusTestClient) SearchOnViewStream(ctx context.Context, _ ...grpc.CallOption) (viewpb.ViewQueryService_SearchOnViewStreamClient, error) {
	c.state.ctx = ctx
	return &sendStatusSearchStream{state: c.state}, nil
}

func (c *sendStatusTestClient) QueryOnViewStream(ctx context.Context, _ ...grpc.CallOption) (viewpb.ViewQueryService_QueryOnViewStreamClient, error) {
	c.state.ctx = ctx
	return &sendStatusQueryStream{state: c.state}, nil
}

type sendStatusSearchStream struct {
	grpc.ClientStream
	state *sendStatusTestState
}

func (s *sendStatusSearchStream) Send(*viewpb.SearchOnViewStreamRequest) error {
	return s.state.sendErr
}

func (s *sendStatusSearchStream) Recv() (*viewpb.SearchOnViewStreamResponse, error) {
	return nil, s.state.recvErr
}
func (s *sendStatusSearchStream) CloseSend() error { s.state.closeCount++; return nil }

type sendStatusQueryStream struct {
	grpc.ClientStream
	state *sendStatusTestState
}

func (s *sendStatusQueryStream) Send(*viewpb.QueryOnViewStreamRequest) error { return s.state.sendErr }
func (s *sendStatusQueryStream) Recv() (*viewpb.QueryOnViewStreamResponse, error) {
	return nil, s.state.recvErr
}
func (s *sendStatusQueryStream) CloseSend() error { s.state.closeCount++; return nil }

func TestGRPCReduceStreamSendStatus(t *testing.T) {
	serverErr := status.Error(codes.Unavailable, "server rejected request")
	clientErr := status.Error(codes.ResourceExhausted, "client send failed")
	for _, query := range []bool{false, true} {
		for _, tc := range []struct {
			name             string
			sendErr, recvErr error
		}{{"send_eof_server_status", io.EOF, serverErr}, {"send_eof_success", io.EOF, io.EOF}, {"send_client_error", clientErr, nil}} {
			t.Run(fmt.Sprintf("query_%t/%s", query, tc.name), func(t *testing.T) {
				state := &sendStatusTestState{sendErr: tc.sendErr, recvErr: tc.recvErr}
				client := &sendStatusTestClient{state: state}
				var recv func() error
				var closeStream func() error
				var err error
				if query {
					var stream queryreducestream.ReduceStream
					stream, err = reduce.NewQueryGRPCReduceStream(t.Context(), client, &viewpb.QueryOnViewRequest{})
					if stream != nil {
						recv = func() error { _, err := stream.Recv(); return err }
						closeStream = stream.Close
					}
				} else {
					var stream searchreducestream.ReduceStream
					stream, err = reduce.NewSearchGRPCReduceStream(t.Context(), client, &viewpb.SearchOnViewRequest{})
					if stream != nil {
						recv = func() error { _, err := stream.Recv(); return err }
						closeStream = stream.Close
					}
				}
				if tc.sendErr != io.EOF {
					require.ErrorIs(t, err, tc.sendErr)
					require.Equal(t, context.Canceled, state.ctx.Err())
					require.Equal(t, 1, state.closeCount)
					return
				}
				require.NoError(t, err)
				require.NoError(t, state.ctx.Err())
				require.ErrorIs(t, recv(), tc.recvErr)
				require.NoError(t, closeStream())
				require.Equal(t, context.Canceled, state.ctx.Err())
				require.Equal(t, 1, state.closeCount)
			})
		}
	}
}

func TestGRPCReduceStreamEarlyServerRejection(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer(grpc.StreamInterceptor(func(_ any, _ grpc.ServerStream, _ *grpc.StreamServerInfo, _ grpc.StreamHandler) error {
		return status.Error(codes.Unavailable, "worker unavailable")
	}))
	viewpb.RegisterViewQueryServiceServer(server, &viewpb.UnimplementedViewQueryServiceServer{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(ctx, "bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
		return listener.Dial()
	}), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := viewpb.NewViewQueryServiceClient(conn)
	plan := make([]byte, 2<<20)
	t.Run("search", func(t *testing.T) {
		stream, err := reduce.NewSearchGRPCReduceStream(ctx, client, &viewpb.SearchOnViewRequest{LegacyReq: &internalpb.SearchRequest{SerializedExprPlan: plan}})
		require.NoError(t, err)
		defer stream.Close()
		_, err = stream.Recv()
		require.Equal(t, codes.Unavailable, status.Code(err))
	})
	t.Run("query", func(t *testing.T) {
		stream, err := reduce.NewQueryGRPCReduceStream(ctx, client, &viewpb.QueryOnViewRequest{LegacyReq: &internalpb.RetrieveRequest{SerializedExprPlan: plan}})
		require.NoError(t, err)
		defer stream.Close()
		_, err = stream.Recv()
		require.Equal(t, codes.Unavailable, status.Code(err))
	})
}

func TestSearchOnViewStreamSendsChunksAndEOF(t *testing.T) {
	tasks := &streamTestSearchTasks{tasks: []SearchSegmentTask{struct{}{}}}
	provider := &streamTestProvider{searchTasks: tasks}
	scheduler := &streamTestScheduler{result: streamTestResult()}
	server := NewServer(provider, scheduler)

	client, cleanup := startSearchStreamTestServer(t, server)
	defer cleanup()
	request := streamTestRequest()
	request.StreamChunkBytes = 20
	request.SegmentSelection = &viewpb.SegmentSelection{SegmentIds: []int64{123}, Mode: viewpb.SegmentSelection_Include}
	stream, err := reduce.NewSearchGRPCReduceStream(context.Background(), client, request)
	require.NoError(t, err)

	first := recvSearchStreamChunk(t, stream)
	assertStreamChunk(t, first, []int64{1, 2}, []int64{2, 0})
	require.Equal(t, int64(100), first.GetCostAggregation().GetTotalRelatedDataSize())
	require.Equal(t, map[string]uint64{"channel-a": 1000}, first.GetChannelsMvcc())
	require.Equal(t, int64(30), first.GetScannedRemoteBytes())
	require.Equal(t, int64(40), first.GetScannedTotalBytes())
	require.Equal(t, int64(50), first.GetResultData().GetAllSearchCount())

	second := recvSearchStreamChunk(t, stream)
	assertStreamChunk(t, second, []int64{3, 10}, []int64{1, 1})
	require.Nil(t, second.GetCostAggregation())
	require.Empty(t, second.GetChannelsMvcc())
	require.Zero(t, second.GetScannedRemoteBytes())
	require.Zero(t, second.GetScannedTotalBytes())
	require.Zero(t, second.GetResultData().GetAllSearchCount())
	assertStreamChunk(t, recvSearchStreamChunk(t, stream), []int64{11}, []int64{0, 1})

	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, stream.Close())
	require.Equal(t, 1, tasks.releaseCount)
	require.Equal(t, int64(10), provider.request.GetCollectionID())
	require.Equal(t, []int64{123}, provider.selection.GetSegmentIds())
}

func TestSearchOnViewStreamReusesEncodedSingleChunk(t *testing.T) {
	result := streamTestResult()
	data := result.ResultData
	blob, err := proto.Marshal(data)
	require.NoError(t, err)
	result.ResultData, result.SlicedBlob = nil, blob
	result.SlicedNumCount = result.NumQueries
	tasks := &streamTestSearchTasks{tasks: []SearchSegmentTask{struct{}{}}}
	server := NewServer(&streamTestProvider{searchTasks: tasks}, &streamTestScheduler{result: result})
	client, cleanup := startSearchStreamTestServer(t, server)
	defer cleanup()
	stream, err := reduce.NewSearchGRPCReduceStream(context.Background(), client, streamTestRequest())
	require.NoError(t, err)
	defer stream.Close()

	chunk := recvSearchStreamChunk(t, stream)
	require.True(t, proto.Equal(result, chunk))
	require.Nil(t, chunk.GetResultData())
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 1, tasks.releaseCount)

	worker, err := reduce.NewSearchGRPCReduceStream(context.Background(), client, streamTestRequest())
	require.NoError(t, err)
	defer worker.Close()
	reduced, err := searchreducestream.NewReduceStream(streamTestRequest().GetLegacyReq(),
		[]searchreducestream.ReduceStream{worker}, 256*1024)
	require.NoError(t, err)
	defer reduced.Close()
	output := recvSearchStreamChunk(t, reduced)
	require.True(t, proto.Equal(data, output.GetResultData()))
	require.True(t, proto.Equal(result.GetCostAggregation(), output.GetCostAggregation()))
	require.Equal(t, result.GetChannelsMvcc(), output.GetChannelsMvcc())
	_, err = reduced.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestSearchOnViewStreamSendsEmptyChunkWithMetadata(t *testing.T) {
	result := &internalpb.SearchResults{
		Status:             merr.Success(),
		MetricType:         "IP",
		NumQueries:         2,
		TopK:               3,
		CostAggregation:    &internalpb.CostAggregation{TotalRelatedDataSize: 100},
		ChannelsMvcc:       map[string]uint64{"channel-a": 1000},
		ScannedRemoteBytes: 30,
		ScannedTotalBytes:  40,
		ResultData: &schemapb.SearchResultData{
			NumQueries:     2,
			TopK:           3,
			Topks:          []int64{0, 0},
			Ids:            &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{}}},
			AllSearchCount: 50,
		},
	}
	server := NewServer(
		&streamTestProvider{searchTasks: &streamTestSearchTasks{tasks: []SearchSegmentTask{struct{}{}}}},
		&streamTestScheduler{result: result},
	)
	client, cleanup := startSearchStreamTestServer(t, server)
	defer cleanup()
	stream, err := reduce.NewSearchGRPCReduceStream(context.Background(), client, streamTestRequest())
	require.NoError(t, err)

	chunk := recvSearchStreamChunk(t, stream)
	require.Empty(t, chunk.GetResultData().GetIds().GetIntId().GetData())
	require.Equal(t, []int64{0, 0}, chunk.GetResultData().GetTopks())
	require.Equal(t, int64(100), chunk.GetCostAggregation().GetTotalRelatedDataSize())
	require.Equal(t, map[string]uint64{"channel-a": 1000}, chunk.GetChannelsMvcc())
	require.Equal(t, int64(30), chunk.GetScannedRemoteBytes())
	require.Equal(t, int64(40), chunk.GetScannedTotalBytes())
	require.Equal(t, int64(50), chunk.GetResultData().GetAllSearchCount())

	chunk, err = stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, stream.Close())
}

func TestSearchOnViewStreamReturnsServerError(t *testing.T) {
	server := NewServer(&streamTestProvider{
		searchErr: viewerror.NewViewNotFound("missing view"),
	}, &streamTestScheduler{})
	client, cleanup := startSearchStreamTestServer(t, server)
	defer cleanup()
	stream, err := reduce.NewSearchGRPCReduceStream(context.Background(), client, streamTestRequest())
	require.NoError(t, err)

	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.Equal(t, codes.NotFound, status.Code(err))
}

func TestSearchOnViewStreamAcceptsPlainANNRequest(t *testing.T) {
	server := NewServer(
		&streamTestProvider{searchTasks: &streamTestSearchTasks{tasks: []SearchSegmentTask{struct{}{}}}},
		&streamTestScheduler{result: streamTestResult()},
	)
	client, cleanup := startSearchStreamTestServer(t, server)
	defer cleanup()

	request := streamTestRequest()
	request.LegacyReq.IsIterator = false
	stream, err := reduce.NewSearchGRPCReduceStream(context.Background(), client, request)
	require.NoError(t, err)

	chunk := recvSearchStreamChunk(t, stream)
	assertStreamChunk(t, chunk, []int64{1, 2, 3, 10, 11}, []int64{3, 2})
	chunk, err = stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, stream.Close())
}

func TestSearchOnViewStreamRejectsUnsupportedSearch(t *testing.T) {
	server := NewServer(&streamTestProvider{}, &streamTestScheduler{})
	client, cleanup := startSearchStreamTestServer(t, server)
	defer cleanup()

	request := streamTestRequest()
	request.LegacyReq.IsAdvanced = true
	stream, err := reduce.NewSearchGRPCReduceStream(context.Background(), client, request)
	require.NoError(t, err)

	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestSearchOnViewStreamSendsGroupByColumns(t *testing.T) {
	result := streamTestResult()
	result.ResultData.GroupByFieldValues = []*schemapb.FieldData{{
		FieldId: 100, Type: schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 1, 2, 1, 2}}},
		}},
	}}
	server := NewServer(
		&streamTestProvider{searchTasks: &streamTestSearchTasks{tasks: []SearchSegmentTask{struct{}{}}}},
		&streamTestScheduler{result: result},
	)
	client, cleanup := startSearchStreamTestServer(t, server)
	defer cleanup()
	request := streamTestRequest()
	request.LegacyReq.IsIterator = false
	request.LegacyReq.GroupByFieldIds = []int64{100}
	request.LegacyReq.GroupSize = 2
	request.StreamChunkBytes = 1
	stream, err := reduce.NewSearchGRPCReduceStream(context.Background(), client, request)
	require.NoError(t, err)
	defer stream.Close()
	var ids, groups []int64
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		ids = append(ids, chunk.GetResultData().GetIds().GetIntId().GetData()...)
		groups = append(groups, chunk.GetResultData().GetGroupByFieldValues()[0].GetScalars().GetLongData().GetData()...)
	}
	require.Equal(t, []int64{1, 2, 3, 10, 11}, ids)
	require.Equal(t, []int64{1, 1, 2, 1, 2}, groups)
}

func TestSearchOnViewStreamCloseCancelsServer(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan struct{})
	server := NewServer(
		&streamTestProvider{searchTasks: &streamTestSearchTasks{tasks: []SearchSegmentTask{struct{}{}}}},
		&streamBlockingScheduler{started: started, stopped: stopped},
	)
	client, cleanup := startSearchStreamTestServer(t, server)
	defer cleanup()
	stream, err := reduce.NewSearchGRPCReduceStream(context.Background(), client, streamTestRequest())
	require.NoError(t, err)

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("SearchOnViewStream server did not start")
	}
	require.NoError(t, stream.Close())

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("SearchOnViewStream server was not canceled")
	}
}

func TestQueryOnViewStreamSendsChunksAndEOF(t *testing.T) {
	tasks := &streamTestQueryTasks{tasks: []QuerySegmentTask{struct{}{}}}
	provider := &streamTestProvider{queryTasks: tasks}
	scheduler := &streamTestScheduler{queryResult: &internalpb.RetrieveResults{
		Status: merr.Success(),
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:    schemapb.DataType_Int64,
				FieldId: 101,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 20, 30}}},
					},
				},
			},
		},
		AllRetrieveCount: 3,
		HasMoreResult:    true,
	}}
	server := NewServer(provider, scheduler)
	client, cleanup := startSearchStreamTestServer(t, server)
	defer cleanup()
	request := &viewpb.QueryOnViewRequest{
		LegacyReq: &internalpb.RetrieveRequest{
			CollectionID: 10,
			IsIterator:   true,
			Limit:        3,
		},
		ShardId: &viewpb.ShardID{ReplicaId: 1, Vchannel: "by-dev-rootcoord-dml_0_100v0"},
		Version: &viewpb.QueryViewVersion{
			DataVersion:  &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 2},
			QueryVersion: 3,
		},
		Mvcc:             &viewpb.QueryPlanMVCC{GrowingTimetick: 10},
		StreamChunkBytes: 32,
		SegmentSelection: &viewpb.SegmentSelection{SegmentIds: []int64{456}, Mode: viewpb.SegmentSelection_Include},
	}
	stream, err := reduce.NewQueryGRPCReduceStream(context.Background(), client, request)
	require.NoError(t, err)

	first, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, first.GetIds().GetIntId().GetData())
	require.Equal(t, []int64{10, 20}, first.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	require.Equal(t, int64(3), first.GetAllRetrieveCount())
	require.True(t, first.GetHasMoreResult())

	second, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{3}, second.GetIds().GetIntId().GetData())
	require.Equal(t, []int64{30}, second.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	require.Zero(t, second.GetAllRetrieveCount())
	require.False(t, second.GetHasMoreResult())

	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, stream.Close())
	require.Equal(t, 1, tasks.releaseCount)
	require.Equal(t, int64(10), provider.queryRequest.GetCollectionID())
	require.Equal(t, []int64{456}, provider.selection.GetSegmentIds())

	request.LegacyReq.IsIterator = false
	request.LegacyReq.Limit = typeutil.Unlimited
	stream, err = reduce.NewQueryGRPCReduceStream(t.Context(), client, request)
	require.NoError(t, err)
	var ids []int64
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		ids = append(ids, chunk.GetIds().GetIntId().GetData()...)
	}
	require.Equal(t, []int64{1, 2, 3}, ids)
	require.Equal(t, typeutil.Unlimited, provider.queryRequest.GetLimit())
	require.NoError(t, stream.Close())

	request.LegacyReq.IsIterator = true
	stream, err = reduce.NewQueryGRPCReduceStream(t.Context(), client, request)
	require.NoError(t, err)
	first, err = stream.Recv()
	require.NoError(t, err)
	require.True(t, first.GetHasMoreResult())
	require.NoError(t, stream.Close())
}

func TestQueryOnViewStreamPreservesComputedResults(t *testing.T) {
	for _, empty := range []bool{false, true} {
		ids, details := []int64{1, 2}, [][]byte{[]byte(`[{"content":"first"}]`), []byte(`[{"content":"second"}]`)}
		if empty {
			ids, details = nil, nil
		}
		result := &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
			FieldsData: []*schemapb.FieldData{{
				FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}}}},
			}},
			ComputedResults: []*schemapb.FieldData{{
				FieldName: "matches", Type: schemapb.DataType_JSON,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: details}}}},
			}},
		}
		plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{{
			Name:  "scan",
			Stage: schemapb.FunctionChainStage_FunctionChainStageQueryScan, OutputColumns: []string{"matches"},
			Ops: []*schemapb.FunctionChainOp{{Op: "grep", Inputs: []string{"text"}, Outputs: []string{"matches"}}},
		}}}
		encodedPlan, err := proto.Marshal(plan)
		require.NoError(t, err)
		common := streamTestRequest()
		request := &viewpb.QueryOnViewRequest{
			LegacyReq: &internalpb.RetrieveRequest{Limit: typeutil.Unlimited, SerializedExprPlan: encodedPlan},
			ShardId:   common.ShardId, Version: common.Version, Mvcc: common.Mvcc, StreamChunkBytes: 1,
		}
		provider := &streamTestProvider{queryTasks: &streamTestQueryTasks{tasks: []QuerySegmentTask{struct{}{}}}}
		client, cleanup := startSearchStreamTestServer(t, NewServer(provider, &streamTestScheduler{queryResult: result}))
		t.Cleanup(cleanup)
		worker, err := reduce.NewQueryGRPCReduceStream(t.Context(), client, request)
		require.NoError(t, err)
		shard, err := queryreducestream.NewShardReduceStream(request.LegacyReq, nil, []queryreducestream.ReduceStream{worker}, 1)
		require.NoError(t, err)
		stream, err := queryreducestream.NewReduceStream(request.LegacyReq, nil, []queryreducestream.ReduceStream{shard}, 1)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, stream.Close()) })
		var gotIDs []int64
		var gotDetails [][]byte
		for {
			chunk, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			require.Len(t, chunk.ComputedResults, 1)
			require.Equal(t, "matches", chunk.ComputedResults[0].FieldName)
			require.Equal(t, schemapb.DataType_JSON, chunk.ComputedResults[0].Type)
			gotIDs = append(gotIDs, chunk.GetIds().GetIntId().GetData()...)
			gotDetails = append(gotDetails, chunk.ComputedResults[0].GetScalars().GetJsonData().GetData()...)
		}
		require.Equal(t, ids, gotIDs)
		require.Equal(t, details, gotDetails)
		require.Equal(t, encodedPlan, provider.queryRequest.GetSerializedExprPlan())
	}
}

func TestQueryOnViewStreamPreservesElementIndices(t *testing.T) {
	result := &internalpb.RetrieveResults{
		Status: merr.Success(), ElementLevel: true, HasMoreResult: true,
		Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
		FieldsData: []*schemapb.FieldData{{
			FieldId: 101, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 20}}},
			}},
		}},
		ElementIndices: []*internalpb.ElementIndices{{Indices: []int32{0, 2, 4}}, {Indices: []int32{1, 3}}},
	}
	tasks := &streamTestQueryTasks{tasks: []QuerySegmentTask{struct{}{}}}
	server := NewServer(&streamTestProvider{queryTasks: tasks}, &streamTestScheduler{queryResult: result})
	client, cleanup := startSearchStreamTestServer(t, server)
	defer cleanup()
	stream, err := reduce.NewQueryGRPCReduceStream(context.Background(), client, &viewpb.QueryOnViewRequest{
		LegacyReq: &internalpb.RetrieveRequest{CollectionID: 10, Limit: 4},
		ShardId:   &viewpb.ShardID{ReplicaId: 1, Vchannel: "by-dev-rootcoord-dml_0_100v0"},
		Version: &viewpb.QueryViewVersion{
			DataVersion: &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 2}, QueryVersion: 3,
		},
		Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 10}, StreamChunkBytes: 1,
	})
	require.NoError(t, err)
	for i := range 2 {
		chunk, err := stream.Recv()
		require.NoError(t, err)
		require.True(t, chunk.GetElementLevel())
		require.Equal(t, i == 0, chunk.GetHasMoreResult())
		require.Equal(t, []int64{int64(i + 1)}, chunk.GetIds().GetIntId().GetData())
		require.Equal(t, result.ElementIndices[i].GetIndices(), chunk.ElementIndices[0].GetIndices())
	}
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, stream.Close())
	require.Equal(t, 1, tasks.releaseCount)
}

func TestQueryOnViewStreamAcceptsOrderByQuery(t *testing.T) {
	tasks := &streamTestQueryTasks{tasks: []QuerySegmentTask{struct{}{}}}
	provider := &streamTestProvider{queryTasks: tasks}
	server := NewServer(
		provider,
		&streamTestScheduler{queryResult: &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1}},
			}},
		}},
	)
	client, cleanup := startSearchStreamTestServer(t, server)
	defer cleanup()

	stream, err := reduce.NewQueryGRPCReduceStream(context.Background(), client, &viewpb.QueryOnViewRequest{
		LegacyReq: &internalpb.RetrieveRequest{
			CollectionID: 10,
			Limit:        1,
			OrderByFields: []*planpb.OrderByField{
				{FieldId: 101, Ascending: true},
			},
		},
		ShardId: &viewpb.ShardID{ReplicaId: 1, Vchannel: "by-dev-rootcoord-dml_0_100v0"},
		Version: &viewpb.QueryViewVersion{
			DataVersion:  &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 2},
			QueryVersion: 3,
		},
		Mvcc:             &viewpb.QueryPlanMVCC{GrowingTimetick: 10},
		StreamChunkBytes: 32,
	})
	require.NoError(t, err)

	chunk, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1}, chunk.GetIds().GetIntId().GetData())
	require.NoError(t, stream.Close())
	require.Equal(t, 1, tasks.releaseCount)
	require.Equal(t, int64(101), provider.queryRequest.GetOrderByFields()[0].GetFieldId())
}

func TestQueryOnViewStreamAcceptsGroupByQuery(t *testing.T) {
	for _, orderBy := range [][]*planpb.OrderByField{nil, {{FieldId: 100, Ascending: true}}} {
		tasks := &streamTestQueryTasks{tasks: []QuerySegmentTask{struct{}{}}}
		provider := &streamTestProvider{queryTasks: tasks}
		server := NewServer(
			provider,
			&streamTestScheduler{queryResult: &internalpb.RetrieveResults{
				Status: merr.Success(),
				FieldsData: []*schemapb.FieldData{
					{
						Type:    schemapb.DataType_Int64,
						FieldId: 100,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}},
						}},
					},
					{
						Type:    schemapb.DataType_Int64,
						FieldId: 101,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{3, 4}}},
						}},
					},
				},
			}},
		)
		client, cleanup := startSearchStreamTestServer(t, server)
		defer cleanup()

		stream, err := reduce.NewQueryGRPCReduceStream(context.Background(), client, &viewpb.QueryOnViewRequest{
			LegacyReq: &internalpb.RetrieveRequest{
				CollectionID:    10,
				GroupByFieldIds: []int64{100},
				OrderByFields:   orderBy,
				Limit:           2,
				Aggregates: []*planpb.Aggregate{
					{Op: planpb.AggregateOp_count, FieldId: 101},
				},
			},
			ShardId: &viewpb.ShardID{ReplicaId: 1, Vchannel: "by-dev-rootcoord-dml_0_100v0"},
			Version: &viewpb.QueryViewVersion{
				DataVersion:  &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 2},
				QueryVersion: 3,
			},
			Mvcc:             &viewpb.QueryPlanMVCC{GrowingTimetick: 10},
			StreamChunkBytes: 32,
		})
		require.NoError(t, err)

		var groups []int64
		for {
			chunk, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			require.NoError(t, recvErr)
			groups = append(groups, chunk.GetFieldsData()[0].GetScalars().GetLongData().GetData()...)
		}
		require.Equal(t, []int64{1, 2}, groups)
		require.NoError(t, stream.Close())
		require.Equal(t, 1, tasks.releaseCount)
	}
}

func TestQueryOnViewStreamAcceptsGlobalAggregation(t *testing.T) {
	for _, op := range []string{"count", "sum", "avg", "min", "max"} {
		t.Run(op, func(t *testing.T) {
			aggregates, err := agg.NewAggregate(op, 101, op+"(value)", schemapb.DataType_Int64)
			require.NoError(t, err)
			result := &internalpb.RetrieveResults{Status: merr.Success(), AllRetrieveCount: 7}
			for range aggregates {
				result.FieldsData = append(result.FieldsData, &schemapb.FieldData{
					Type: schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{7}}},
					}},
				})
			}
			tasks := &streamTestQueryTasks{tasks: []QuerySegmentTask{struct{}{}}}
			server := NewServer(&streamTestProvider{queryTasks: tasks}, &streamTestScheduler{queryResult: result})
			client, cleanup := startSearchStreamTestServer(t, server)
			defer cleanup()
			stream, err := reduce.NewQueryGRPCReduceStream(t.Context(), client, &viewpb.QueryOnViewRequest{
				LegacyReq: &internalpb.RetrieveRequest{CollectionID: 10, Limit: typeutil.Unlimited, Aggregates: agg.AggregatesToPB(aggregates)},
				ShardId:   &viewpb.ShardID{ReplicaId: 1, Vchannel: "by-dev-rootcoord-dml_0_100v0"},
				Version: &viewpb.QueryViewVersion{
					DataVersion: &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 2}, QueryVersion: 3,
				},
				Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 10}, StreamChunkBytes: 1,
			})
			require.NoError(t, err)
			defer stream.Close()
			chunk, err := stream.Recv()
			require.NoError(t, err)
			require.Len(t, chunk.FieldsData, len(result.FieldsData))
			for i, field := range chunk.FieldsData {
				require.True(t, proto.Equal(result.FieldsData[i], field))
			}
			require.Equal(t, result.AllRetrieveCount, chunk.AllRetrieveCount)
			_, err = stream.Recv()
			require.ErrorIs(t, err, io.EOF)
			require.NoError(t, stream.Close())
			require.Equal(t, 1, tasks.releaseCount)
		})
	}
}

func startSearchStreamTestServer(t *testing.T, service viewpb.ViewQueryServiceServer) (viewpb.ViewQueryServiceClient, func()) {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer(grpc.StreamInterceptor(serviceinterceptor.NewServiceStreamServerInterceptor()))
	viewpb.RegisterViewQueryServiceServer(grpcServer, service)
	go func() {
		_ = grpcServer.Serve(listener)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	connection, err := grpc.DialContext(ctx, "bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	cancel()
	require.NoError(t, err)

	return viewpb.NewViewQueryServiceClient(connection), func() {
		_ = connection.Close()
		grpcServer.Stop()
		_ = listener.Close()
	}
}

func recvSearchStreamChunk(t *testing.T, stream searchreducestream.ReduceStream) *internalpb.SearchResults {
	t.Helper()
	chunk, err := stream.Recv()
	require.NoError(t, err)
	return chunk
}

func assertStreamChunk(t *testing.T, chunk *internalpb.SearchResults, ids, topks []int64) {
	t.Helper()
	require.True(t, merr.Ok(chunk.GetStatus()))
	require.Equal(t, ids, chunk.GetResultData().GetIds().GetIntId().GetData())
	require.Equal(t, topks, chunk.GetResultData().GetTopks())
}

func streamTestRequest() *viewpb.SearchOnViewRequest {
	return &viewpb.SearchOnViewRequest{
		LegacyReq: &internalpb.SearchRequest{
			CollectionID: 10,
			Nq:           2,
			Topk:         3,
			MetricType:   "IP",
			IsIterator:   true,
		},
		ShardId: &viewpb.ShardID{ReplicaId: 1, Vchannel: "by-dev-rootcoord-dml_0_100v0"},
		Version: &viewpb.QueryViewVersion{
			DataVersion:  &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 2},
			QueryVersion: 3,
		},
		Mvcc:             &viewpb.QueryPlanMVCC{GrowingTimetick: 10, TransformingTimetick: 9},
		StreamChunkBytes: 1024,
	}
}

func streamTestResult() *internalpb.SearchResults {
	return &internalpb.SearchResults{
		Status:             merr.Success(),
		MetricType:         "IP",
		NumQueries:         2,
		TopK:               3,
		CostAggregation:    &internalpb.CostAggregation{TotalRelatedDataSize: 100},
		ChannelsMvcc:       map[string]uint64{"channel-a": 1000},
		ScannedRemoteBytes: 30,
		ScannedTotalBytes:  40,
		ResultData: &schemapb.SearchResultData{
			NumQueries:     2,
			TopK:           3,
			Topks:          []int64{3, 2},
			AllSearchCount: 50,
			Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 10, 11}},
			}},
			Scores: []float32{0.9, 0.8, 0.7, 0.95, 0.85},
		},
	}
}

type streamTestProvider struct {
	TaskProvider
	searchTasks  SearchSegmentTasks
	searchErr    error
	request      *internalpb.SearchRequest
	queryTasks   QuerySegmentTasks
	queryRequest *internalpb.RetrieveRequest
	selection    *viewpb.SegmentSelection
}

func (p *streamTestProvider) AcquireSearchSegmentTasks(
	_ context.Context,
	_ qviews.ShardID,
	_ qviews.QueryViewVersion,
	_ *viewpb.QueryPlanMVCC,
	request *internalpb.SearchRequest,
	selection *viewpb.SegmentSelection,
) (SearchSegmentTasks, error) {
	p.request = request
	p.selection = selection
	if p.searchErr != nil {
		return nil, p.searchErr
	}
	return p.searchTasks, nil
}

func (p *streamTestProvider) AcquireQuerySegmentTasks(
	_ context.Context,
	_ qviews.ShardID,
	_ qviews.QueryViewVersion,
	_ *viewpb.QueryPlanMVCC,
	request *internalpb.RetrieveRequest,
	selection *viewpb.SegmentSelection,
) (QuerySegmentTasks, error) {
	p.queryRequest = request
	p.selection = selection
	return p.queryTasks, nil
}

type streamTestSearchTasks struct {
	tasks        []SearchSegmentTask
	releaseCount int
}

type streamTestQueryTasks struct {
	tasks        []QuerySegmentTask
	releaseCount int
}

func (t *streamTestQueryTasks) Tasks() []QuerySegmentTask {
	return t.tasks
}

func (t *streamTestQueryTasks) Release() {
	t.releaseCount++
}

func (t *streamTestSearchTasks) Tasks() []SearchSegmentTask {
	return t.tasks
}

func (t *streamTestSearchTasks) Release() {
	t.releaseCount++
}

type streamTestScheduler struct {
	result      *internalpb.SearchResults
	queryResult *internalpb.RetrieveResults
}

func (s *streamTestScheduler) Search(context.Context, SearchSegmentTasks) (*internalpb.SearchResults, error) {
	return s.result, nil
}

func (s *streamTestScheduler) Query(context.Context, QuerySegmentTasks) (*internalpb.RetrieveResults, error) {
	return s.queryResult, nil
}

type streamBlockingScheduler struct {
	started chan struct{}
	stopped chan struct{}
}

func (s *streamBlockingScheduler) Search(ctx context.Context, _ SearchSegmentTasks) (*internalpb.SearchResults, error) {
	close(s.started)
	<-ctx.Done()
	close(s.stopped)
	return nil, ctx.Err()
}

func (s *streamBlockingScheduler) Query(context.Context, QuerySegmentTasks) (*internalpb.RetrieveResults, error) {
	return nil, nil
}

type fakeStreamSearchScheduler struct {
	openFn      func(ctx context.Context, tasks SearchSegmentTasks, chunkBytes int) (searchreducestream.ReduceStream, bool, error)
	searchCalls int
	searchRes   *internalpb.SearchResults
}

func (s *fakeStreamSearchScheduler) Search(_ context.Context, _ SearchSegmentTasks) (*internalpb.SearchResults, error) {
	s.searchCalls++
	return s.searchRes, nil
}

func (s *fakeStreamSearchScheduler) Query(context.Context, QuerySegmentTasks) (*internalpb.RetrieveResults, error) {
	return nil, nil
}

func (s *fakeStreamSearchScheduler) OpenSearchStream(ctx context.Context, tasks SearchSegmentTasks, chunkBytes int) (searchreducestream.ReduceStream, bool, error) {
	return s.openFn(ctx, tasks, chunkBytes)
}

type countingStreamTestProvider struct {
	streamTestProvider
	acquireCalls int
}

func (p *countingStreamTestProvider) AcquireSearchSegmentTasks(
	ctx context.Context,
	shardID qviews.ShardID,
	version qviews.QueryViewVersion,
	mvcc *viewpb.QueryPlanMVCC,
	request *internalpb.SearchRequest,
	selection *viewpb.SegmentSelection,
) (SearchSegmentTasks, error) {
	p.acquireCalls++
	return p.streamTestProvider.AcquireSearchSegmentTasks(ctx, shardID, version, mvcc, request, selection)
}

type eventRecordingSearchTasks struct {
	tasks        []SearchSegmentTask
	releaseCount int
	onRelease    func()
}

func (t *eventRecordingSearchTasks) Tasks() []SearchSegmentTask { return t.tasks }
func (t *eventRecordingSearchTasks) Release() {
	t.releaseCount++
	if t.onRelease != nil {
		t.onRelease()
	}
}

func TestSearchOnViewStreamSegmentIteratorEarlyStopSkewed(t *testing.T) {
	const (
		numSegs   = 5
		topK      = 100
		budgetD   = 20
		perSegLen = 120
	)
	distributions := []struct {
		name      string
		gtPerSeg  [numSegs]int
		wantMaxD1 []int // segment indices expected to stay at 1 pull (budgetD)
	}{
		{name: "uniform", gtPerSeg: [numSegs]int{20, 20, 20, 20, 20}},
		{name: "moderate", gtPerSeg: [numSegs]int{10, 20, 40, 20, 10}, wantMaxD1: []int{0, 4}},
		{name: "extreme", gtPerSeg: [numSegs]int{80, 5, 5, 5, 5}, wantMaxD1: []int{1, 2, 3, 4}},
	}

	for _, tc := range distributions {
		t.Run(tc.name, func(t *testing.T) {
			type hit struct {
				pk    int64
				score float32
			}
			segHits := make([][]hit, numSegs)
			expectedPKs := make([]int64, 0, topK)
			// Assign top-100 ranks strictly descending from score 1000.0 down to 901.0.
			rank := 0
			for seg := 0; seg < numSegs; seg++ {
				for c := 0; c < tc.gtPerSeg[seg]; c++ {
					pk := int64(seg*10000 + rank + 1)
					score := float32(1000 - rank)
					segHits[seg] = append(segHits[seg], hit{pk: pk, score: score})
					expectedPKs = append(expectedPKs, pk)
					rank++
				}
			}
			require.Equal(t, topK, rank)
			// Fill each segment's tail with lower scores so every segment has perSegLen hits.
			for seg := 0; seg < numSegs; seg++ {
				for len(segHits[seg]) < perSegLen {
					idx := len(segHits[seg])
					segHits[seg] = append(segHits[seg], hit{
						pk:    int64(seg*10000 + 5000 + idx),
						score: float32(500-idx) - float32(seg)*0.01,
					})
				}
			}

			pulledHits := make([]int, numSegs)
			pulledBatches := make([]int, numSegs)
			var closeMu sync.Mutex
			var closeOrder []string
			recordClose := func(ev string) {
				closeMu.Lock()
				closeOrder = append(closeOrder, ev)
				closeMu.Unlock()
			}

			tasks := &eventRecordingSearchTasks{
				tasks: make([]SearchSegmentTask, numSegs),
				onRelease: func() {
					recordClose("tasks_release")
				},
			}
			provider := &countingStreamTestProvider{
				streamTestProvider: streamTestProvider{searchTasks: tasks},
			}
			scheduler := &fakeStreamSearchScheduler{
				openFn: func(ctx context.Context, _ SearchSegmentTasks, chunkBytes int) (searchreducestream.ReduceStream, bool, error) {
					children := make([]searchreducestream.ReduceStream, numSegs)
					for seg := 0; seg < numSegs; seg++ {
						s := seg
						cursor := 0
						children[s] = reduce.NewSegmentIterator(
							ctx,
							func(context.Context) (*internalpb.SearchResults, error) {
								if cursor >= len(segHits[s]) {
									return nil, io.EOF
								}
								end := min(cursor+budgetD, len(segHits[s]))
								slice := segHits[s][cursor:end]
								isFirst := cursor == 0
								cursor = end
								pulledBatches[s]++
								pulledHits[s] += len(slice)

								ids := make([]int64, len(slice))
								scores := make([]float32, len(slice))
								for i, h := range slice {
									ids[i] = h.pk
									scores[i] = h.score
								}
								res := &internalpb.SearchResults{
									Status:     merr.Success(),
									MetricType: "IP",
									NumQueries: 1,
									TopK:       topK,
									ResultData: &schemapb.SearchResultData{
										NumQueries: 1,
										TopK:       topK,
										Topks:      []int64{int64(len(slice))},
										Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
										Scores:     scores,
									},
								}
								if isFirst {
									res.SealedSegmentIDsSearched = []int64{int64(s + 1)}
									res.ResultData.AllSearchCount = perSegLen
								}
								return res, nil
							},
							func() error {
								recordClose(fmt.Sprintf("native_close_%d", s))
								return nil
							},
							nil,
						)
					}
					rs, err := searchreducestream.NewShardReduceStream(&internalpb.SearchRequest{
						Nq:         1,
						Topk:       topK,
						MetricType: "IP",
					}, children, chunkBytes)
					return rs, err == nil, err
				},
			}

			client, cleanup := startSearchStreamTestServer(t, NewServer(provider, scheduler))
			defer cleanup()

			req := streamTestRequest()
			req.LegacyReq.Nq = 1
			req.LegacyReq.Topk = topK
			req.LegacyReq.IsIterator = false
			req.StreamChunkBytes = 256

			stream, err := reduce.NewSearchGRPCReduceStream(t.Context(), client, req)
			require.NoError(t, err)
			defer stream.Close()

			var gotPKs []int64
			var allSearchCount int64
			for {
				chunk, recvErr := stream.Recv()
				if errors.Is(recvErr, io.EOF) {
					break
				}
				require.NoError(t, recvErr)
				gotPKs = append(gotPKs, chunk.GetResultData().GetIds().GetIntId().GetData()...)
				allSearchCount += chunk.GetResultData().GetAllSearchCount()
			}

			require.Equal(t, expectedPKs, gotPKs)
			require.Equal(t, int64(numSegs*perSegLen), allSearchCount)
			require.Equal(t, 1, provider.acquireCalls)
			require.Equal(t, 0, scheduler.searchCalls)
			require.Equal(t, 1, tasks.releaseCount)

			totalPulled := 0
			for s := 0; s < numSegs; s++ {
				totalPulled += pulledHits[s]
			}
			// Must stay within topK + (S-1)*d (180 vs full-topK 500).
			require.LessOrEqual(t, totalPulled, topK+(numSegs-1)*budgetD, "pulledHits=%v", pulledHits)
			for _, s := range tc.wantMaxD1 {
				require.Equal(t, 1, pulledBatches[s], "seg %d should stop after 1 pull (pulledBatches=%v)", s, pulledBatches)
				require.Equal(t, budgetD, pulledHits[s])
			}
			// All native iterators must close strictly before tasks.Release runs.
			closeMu.Lock()
			gotCloseOrder := append([]string(nil), closeOrder...)
			closeMu.Unlock()
			require.Len(t, gotCloseOrder, numSegs+1)
			require.Equal(t, "tasks_release", gotCloseOrder[numSegs])
		})
	}
}

func TestSearchOnViewStreamSegmentIteratorFallbackReusesTasks(t *testing.T) {
	tasks := &streamTestSearchTasks{tasks: []SearchSegmentTask{struct{}{}}}
	provider := &countingStreamTestProvider{
		streamTestProvider: streamTestProvider{searchTasks: tasks},
	}
	res := streamTestResult()
	scheduler := &fakeStreamSearchScheduler{
		openFn: func(context.Context, SearchSegmentTasks, int) (searchreducestream.ReduceStream, bool, error) {
			return nil, false, nil
		},
		searchRes: res,
	}

	client, cleanup := startSearchStreamTestServer(t, NewServer(provider, scheduler))
	defer cleanup()

	req := streamTestRequest()
	req.LegacyReq.IsIterator = false
	stream, err := reduce.NewSearchGRPCReduceStream(t.Context(), client, req)
	require.NoError(t, err)
	defer stream.Close()

	chunk := recvSearchStreamChunk(t, stream)
	assertStreamChunk(t, chunk, []int64{1, 2, 3, 10, 11}, []int64{3, 2})
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 1, provider.acquireCalls)
	require.Equal(t, 1, scheduler.searchCalls)
	require.Equal(t, 1, tasks.releaseCount)
}

type legacyPushOnlySearchServer struct {
	viewpb.UnimplementedViewQueryServiceServer
	chunks []*internalpb.SearchResults
}

func (s *legacyPushOnlySearchServer) SearchOnViewStream(stream viewpb.ViewQueryService_SearchOnViewStreamServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	// Simulates an older server that ignores search-stream-pull metadata and
	// pushes all Chunks immediately before returning EOF.
	for _, chunk := range s.chunks {
		if err := stream.Send(&viewpb.SearchOnViewStreamResponse{
			Payload: &viewpb.SearchOnViewStreamResponse_Chunk{Chunk: chunk},
		}); err != nil {
			return err
		}
	}
	return nil
}

type signaledSearchTasks struct {
	tasks    []SearchSegmentTask
	released chan struct{}
	once     sync.Once
}

func (t *signaledSearchTasks) Tasks() []SearchSegmentTask { return t.tasks }
func (t *signaledSearchTasks) Release() {
	t.once.Do(func() { close(t.released) })
}

func TestSearchOnViewStreamPullCreditsPacingAndFallback(t *testing.T) {
	t.Run("losing worker pauses after Chunk 1 even with 12-byte hits and 256KiB chunkBytes", func(t *testing.T) {
		const (
			topK      = int64(20)
			batchSize = 4
		)
		var segPulls atomic.Int32
		leafClosed := make(chan struct{})
		tasks := &signaledSearchTasks{
			tasks:    []SearchSegmentTask{struct{}{}},
			released: make(chan struct{}),
		}
		provider := &countingStreamTestProvider{
			streamTestProvider: streamTestProvider{searchTasks: tasks},
		}
		scheduler := &fakeStreamSearchScheduler{
			openFn: func(ctx context.Context, _ SearchSegmentTasks, chunkBytes int) (searchreducestream.ReduceStream, bool, error) {
				require.True(t, reduce.SearchStreamPullGateEnabled(ctx))
				var cursor int
				leaf := reduce.NewSegmentIterator(
					ctx,
					func(context.Context) (*internalpb.SearchResults, error) {
						if cursor >= int(topK) {
							return nil, io.EOF
						}
						segPulls.Add(1)
						end := min(cursor+batchSize, int(topK))
						pks := make([]int64, 0, end-cursor)
						scores := make([]float32, 0, end-cursor)
						for i := cursor; i < end; i++ {
							pks = append(pks, int64(100+i))
							scores = append(scores, float32(100-i))
						}
						cursor = end
						return &internalpb.SearchResults{
							Status:     merr.Success(),
							MetricType: "IP",
							NumQueries: 1,
							TopK:       topK,
							ResultData: &schemapb.SearchResultData{
								NumQueries: 1,
								TopK:       topK,
								Topks:      []int64{int64(len(pks))},
								Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
								Scores:     scores,
							},
						}, nil
					},
					func() error {
						close(leafClosed)
						return nil
					},
					nil,
				)
				raw, err := searchreducestream.NewShardReduceStream(
					&internalpb.SearchRequest{Nq: 1, Topk: topK, MetricType: "IP"},
					[]searchreducestream.ReduceStream{leaf},
					chunkBytes,
				)
				if err != nil {
					return nil, false, err
				}
				return raw.(*searchreducestream.OrderedReduceStream).WithChunkMaxHits(batchSize), true, nil
			},
		}

		client, cleanup := startSearchStreamTestServer(t, NewServer(provider, scheduler))
		defer cleanup()

		req := streamTestRequest()
		req.LegacyReq.Nq = 1
		req.LegacyReq.Topk = topK
		req.LegacyReq.IsIterator = false
		req.StreamChunkBytes = 256 * 1024

		stream, err := reduce.NewSearchGRPCReduceStream(reduce.WithSearchStreamPullCredits(t.Context()), client, req)
		require.NoError(t, err)

		// Read Chunk #1 only (simulating a losing work node whose Chunk #1 head
		// is never popped from Proxy's merge heap).
		chunk1 := recvSearchStreamChunk(t, stream)
		require.Equal(t, []int64{100, 101, 102, 103}, chunk1.GetResultData().GetIds().GetIntId().GetData())

		// Give the server plenty of time; PullGate must keep it paused at 1 pull!
		time.Sleep(50 * time.Millisecond)
		require.Equal(t, int32(1), segPulls.Load(), "pull-paced worker must stay paused at 1 pull until doorbell arrives")

		// Request Chunk #2 via doorbell -> advances to 2 pulls.
		chunk2 := recvSearchStreamChunk(t, stream)
		require.Equal(t, []int64{104, 105, 106, 107}, chunk2.GetResultData().GetIds().GetIntId().GetData())
		time.Sleep(50 * time.Millisecond)
		require.Equal(t, int32(2), segPulls.Load(), "pull-paced worker must pause again after Chunk #2")

		// Early cancel before full topK=20 stops cleanly without pulling further.
		require.NoError(t, stream.Close())
		select {
		case <-leafClosed:
		case <-time.After(2 * time.Second):
			t.Fatal("pull-paced server did not close leaf iterator after client cancel")
		}
		select {
		case <-tasks.released:
		case <-time.After(2 * time.Second):
			t.Fatal("pull-paced server did not release tasks after client cancel")
		}
		require.Equal(t, int32(2), segPulls.Load())
	})

	t.Run("rolling upgrade: pull-credit client works with older push-only server", func(t *testing.T) {
		legacySrv := &legacyPushOnlySearchServer{
			chunks: []*internalpb.SearchResults{
				{
					Status: merr.Success(), MetricType: "IP", NumQueries: 1, TopK: 4,
					ResultData: &schemapb.SearchResultData{
						NumQueries: 1, TopK: 4, Topks: []int64{2},
						Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
						Scores: []float32{0.9, 0.8},
					},
				},
				{
					Status: merr.Success(), MetricType: "IP", NumQueries: 1, TopK: 4,
					ResultData: &schemapb.SearchResultData{
						NumQueries: 1, TopK: 4, Topks: []int64{2},
						Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{3, 4}}}},
						Scores: []float32{0.7, 0.6},
					},
				},
			},
		}
		client, cleanup := startSearchStreamTestServer(t, legacySrv)
		defer cleanup()

		stream, err := reduce.NewSearchGRPCReduceStream(reduce.WithSearchStreamPullCredits(t.Context()), client, streamTestRequest())
		require.NoError(t, err)
		defer stream.Close()

		c1 := recvSearchStreamChunk(t, stream)
		require.Equal(t, []int64{1, 2}, c1.GetResultData().GetIds().GetIntId().GetData())
		c2 := recvSearchStreamChunk(t, stream)
		require.Equal(t, []int64{3, 4}, c2.GetResultData().GetIds().GetIntId().GetData())
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	})
}

func TestSearchOnViewStreamGroupByStopsAtTopKTimesGroupSize(t *testing.T) {
	const topK = int64(2)
	const groupSize = int64(2)
	var segPulls atomic.Int32
	leafClosed := make(chan struct{})
	tasks := &signaledSearchTasks{
		tasks:    []SearchSegmentTask{struct{}{}},
		released: make(chan struct{}),
	}
	provider := &countingStreamTestProvider{
		streamTestProvider: streamTestProvider{searchTasks: tasks},
	}
	scheduler := &fakeStreamSearchScheduler{
		openFn: func(ctx context.Context, _ SearchSegmentTasks, chunkBytes int) (searchreducestream.ReduceStream, bool, error) {
			leaf := reduce.NewSegmentIterator(
				ctx,
				func(context.Context) (*internalpb.SearchResults, error) {
					n := segPulls.Add(1)
					if n > 10 {
						return nil, io.EOF
					}
					base := int64(n-1) * 4
					pks := []int64{base + 1, base + 2, base + 3, base + 4}
					scores := []float32{float32(100 - base), float32(99 - base), float32(98 - base), float32(97 - base)}
					groups := []int64{1, 1, 2, 2}
					return &internalpb.SearchResults{
						Status:     merr.Success(),
						MetricType: "IP",
						NumQueries: 1,
						TopK:       topK,
						ResultData: &schemapb.SearchResultData{
							NumQueries: 1,
							TopK:       topK,
							Topks:      []int64{4},
							Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
							Scores:     scores,
							GroupByFieldValues: []*schemapb.FieldData{{
								Type:      schemapb.DataType_Int64,
								FieldId:   101,
								FieldName: "grp",
								Field: &schemapb.FieldData_Scalars{
									Scalars: &schemapb.ScalarField{
										Data: &schemapb.ScalarField_LongData{
											LongData: &schemapb.LongArray{Data: groups},
										},
									},
								},
							}},
						},
					}, nil
				},
				func() error {
					close(leafClosed)
					return nil
				},
				nil,
			)
			raw, err := searchreducestream.NewShardReduceStream(
				&internalpb.SearchRequest{
					Nq:              1,
					Topk:            topK,
					MetricType:      "IP",
					GroupByFieldIds: []int64{101},
					GroupSize:       groupSize,
				},
				[]searchreducestream.ReduceStream{leaf},
				chunkBytes,
			)
			if err != nil {
				return nil, false, err
			}
			return raw, true, nil
		},
	}

	client, cleanup := startSearchStreamTestServer(t, NewServer(provider, scheduler))
	defer cleanup()

	req := streamTestRequest()
	req.LegacyReq.Nq = 1
	req.LegacyReq.Topk = topK
	req.LegacyReq.GroupByFieldIds = []int64{101}
	req.LegacyReq.GroupSize = groupSize
	req.LegacyReq.IsIterator = false
	req.StreamChunkBytes = 256 * 1024

	stream, err := reduce.NewSearchGRPCReduceStream(t.Context(), client, req)
	require.NoError(t, err)
	defer stream.Close()

	c1 := recvSearchStreamChunk(t, stream)
	require.Equal(t, []int64{1, 2, 3, 4}, c1.GetResultData().GetIds().GetIntId().GetData())
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	select {
	case <-leafClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not close GroupBy leaf iterator after reaching topK*groupSize")
	}
	require.Equal(t, int32(1), segPulls.Load(), "server must stop at topK*groupSize without pulling remaining chunks")
}
