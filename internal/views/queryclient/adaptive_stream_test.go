// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package queryclient

import (
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func adaptiveQueryPlanner() *adaptiveTestPlanner {
	return &adaptiveTestPlanner{plan: func(_ context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		result := adaptiveTestPlan(shard)
		result.Plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.Clone(req.GetLegacyRetrieveRequest()).(*internalpb.RetrieveRequest)}
		return result, nil
	}}
}

type controlledAdaptiveQueryStream struct {
	*fakeQueryStream
	receive func() (*internalpb.RetrieveResults, error)
}

func (s *controlledAdaptiveQueryStream) Recv() (*internalpb.RetrieveResults, error) {
	return s.receive()
}

func TestAdaptiveQueryStreamCommitsOnlyCompleteWinner(t *testing.T) {
	for _, mode := range []string{"hedge", "late_error", "close_error"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				primary := &fakeQueryStream{recv: []fakeQueryStreamRecv{{chunk: newTestQueryChunk([]int64{1})}}}
				backup := &fakeQueryStream{recv: []fakeQueryStreamRecv{{chunk: newTestQueryChunk([]int64{2})}, {chunk: newTestQueryChunk([]int64{3})}}}
				calls := 0
				service := &legacyServiceClient{queryOnViewStream: func(_ context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
					require.Equal(t, int64(1024), req.StreamChunkBytes)
					require.Equal(t, uint64(req.GetShardId().ReplicaId*100), req.GetMvcc().GetGrowingTimetick())
					if req.GetShardId().ReplicaId == 2 {
						return backup, nil
					}
					if mode == "close_error" {
						primary.closeErr = status.Error(codes.Unavailable, "stream disconnected")
						return primary, nil
					}
					return &controlledAdaptiveQueryStream{fakeQueryStream: primary, receive: func() (*internalpb.RetrieveResults, error) {
						calls++
						if calls == 1 {
							return primary.Recv()
						}
						if mode == "hedge" {
							<-release
							return nil, io.EOF
						}
						return nil, status.Error(codes.Unavailable, "stream disconnected")
					}}, nil
				}}
				client := adaptiveTestClient(adaptiveQueryPlanner(), service)
				collector := newLegacyQueryCollector()
				plan, err := client.Query(t.Context(), &ShardQueryRequest{VChannel: "channel", Req: &internalpb.RetrieveRequest{CollectionID: 100, Limit: 10}, Reducer: collector, StreamChunkBytes: 1024})
				if mode == "hedge" {
					key := replicaPolicyKey{channel: "channel", class: "query/Strong"}
					state := client.selection.shardFor(key)
					state.mu.Lock()
					failures, inflight := state.keys[key].replicas[1].failures, state.keys[key].replicas[1].inflight
					state.mu.Unlock()
					require.Equal(t, 1, failures, "blocked Recv remains observable after stream setup")
					require.Equal(t, 1, inflight)
				}
				close(release)
				synctest.Wait()
				require.NoError(t, err)
				require.Equal(t, int64(2), plan.ShardID.ReplicaID)
				require.Equal(t, uint64(200), plan.Mvcc.GrowingTimetick)
				require.Len(t, collector.results, 1)
				chunks := collector.results[plan.ShardID.String()]
				require.Len(t, chunks, 2)
				require.Equal(t, []int64{2}, chunks[0].GetIds().GetIntId().GetData())
				require.Equal(t, []int64{3}, chunks[1].GetIds().GetIntId().GetData())
				require.Equal(t, 1, primary.closeCount())
				require.Equal(t, 1, backup.closeCount())
			})
		})
	}
}

func TestAdaptiveQueryStreamCancellationDiscardsChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := &fakeQueryStream{}
		ctx, cancel := context.WithCancel(t.Context())
		collector := newLegacyQueryCollector()
		calls := 0
		service := &legacyServiceClient{queryOnViewStream: func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
			return &controlledAdaptiveQueryStream{fakeQueryStream: stream, receive: func() (*internalpb.RetrieveResults, error) {
				calls++
				if calls == 1 {
					return newTestQueryChunk([]int64{1}), nil
				}
				cancel()
				<-ctx.Done()
				return nil, ctx.Err()
			}}, nil
		}}
		client := adaptiveTestClient(adaptiveQueryPlanner(), service)
		client.replicas.channels["channel"].snapshot.Replicas = client.replicas.channels["channel"].snapshot.Replicas[:1]
		_, err := client.Query(ctx, &ShardQueryRequest{VChannel: "channel", Req: &internalpb.RetrieveRequest{CollectionID: 100}, Reducer: collector, StreamChunkBytes: 1024})
		synctest.Wait()
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, collector.results)
		require.Equal(t, 1, stream.closeCount())
	})
}

type adaptiveChunkRPCServer struct {
	viewpb.UnimplementedViewQueryServiceServer
	result *internalpb.RetrieveResults
}

func (s *adaptiveChunkRPCServer) QueryOnView(context.Context, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return &viewpb.QueryOnViewResponse{LegacyResults: s.result}, nil
}

func (s *adaptiveChunkRPCServer) QueryOnViewStream(stream viewpb.ViewQueryService_QueryOnViewStreamServer) error {
	request, err := stream.Recv()
	if err != nil {
		return err
	}
	chunks, err := queryreducestream.SplitRetrieveResult(s.result, int(request.GetRequest().GetStreamChunkBytes()))
	if err != nil {
		return err
	}
	for _, chunk := range chunks {
		if err := stream.Send(&viewpb.QueryOnViewStreamResponse{Payload: &viewpb.QueryOnViewStreamResponse_Chunk{Chunk: chunk}}); err != nil {
			return err
		}
	}
	return nil
}

func TestAdaptiveQueryStreamAvoidsUnaryReceiveLimit(t *testing.T) {
	ids := make([]int64, 4096)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	result := newTestQueryChunk(ids)
	result.AllRetrieveCount = 9000
	result.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 12345}
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	viewpb.RegisterViewQueryServiceServer(server, &adaptiveChunkRPCServer{result: result})
	defer server.Stop()
	defer listener.Close()
	go func() { _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///chunk-test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(4096)))
	require.NoError(t, err)
	defer conn.Close()
	rpc := viewpb.NewViewQueryServiceClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = rpc.QueryOnView(ctx, &viewpb.QueryOnViewRequest{})
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	service := &legacyServiceClient{queryOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
		return reduce.NewQueryGRPCReduceStream(ctx, rpc, req)
	}}
	client := adaptiveTestClient(adaptiveQueryPlanner(), service)
	collector := newLegacyQueryCollector()
	plan, err := client.Query(ctx, &ShardQueryRequest{VChannel: "channel", Req: &internalpb.RetrieveRequest{CollectionID: 100, Limit: 4096}, Reducer: collector, StreamChunkBytes: 1024})
	require.NoError(t, err)
	chunks := collector.results[plan.ShardID.String()]
	require.Greater(t, len(chunks), 1)
	var received []int64
	var count, dataSize int64
	for _, chunk := range chunks {
		received = append(received, chunk.GetIds().GetIntId().GetData()...)
		count += chunk.AllRetrieveCount
		dataSize += chunk.GetCostAggregation().GetTotalRelatedDataSize()
	}
	require.Equal(t, ids, received)
	require.Equal(t, int64(9000), count)
	require.Equal(t, int64(12345), dataSize)
}

func TestLegacyAdaptiveQueryChunkedBatchParity(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	filter, err := planparserv2.CreateRetrievePlan(helper, "id > 0", nil)
	require.NoError(t, err)
	expr, err := proto.Marshal(filter)
	require.NoError(t, err)
	original := newTestQueryChunk([]int64{1, 2, 3, 4})
	original.AllRetrieveCount = 42
	original.HasMoreResult = true
	original.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 100}
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "unary", true: "chunked"}[enabled], func(t *testing.T) {
			streamed := false
			service := &legacyServiceClient{
				queryOnView: func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
					return &viewpb.QueryOnViewResponse{LegacyResults: proto.Clone(original).(*internalpb.RetrieveResults)}, nil
				},
				queryOnViewStream: func(_ context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
					streamed = true
					require.Equal(t, int64(16), req.StreamChunkBytes)
					chunks, err := queryreducestream.SplitRetrieveResult(proto.Clone(original).(*internalpb.RetrieveResults), 16)
					if err != nil {
						return nil, err
					}
					stream := &fakeQueryStream{}
					for _, chunk := range chunks {
						stream.recv = append(stream.recv, fakeQueryStreamRecv{chunk: chunk})
					}
					return stream, nil
				},
			}
			shard := adaptiveTestClient(adaptiveQueryPlanner(), service)
			cfg := adaptiveTestConfig()
			cfg.HedgeMinDelay = time.Hour
			shard.selectionConfig = func() ReplicaSelectionConfig { return cfg }
			client := &legacyClient{shardClient: shard, shardResolver: &legacyResolver{vchannels: []string{"channel"}}}
			result, err := client.Query(t.Context(), &LegacyQueryRequest{Req: &internalpb.RetrieveRequest{CollectionID: 100, Limit: 4, SerializedExprPlan: expr}, Schema: schema, AllowStreaming: enabled, ReduceStreamChunkBytes: 16})
			require.NoError(t, err)
			require.Equal(t, enabled, streamed)
			require.Nil(t, result.Stream)
			require.Len(t, result.Results, 1)
			got := result.Results[0]
			require.Equal(t, []int64{1, 2, 3, 4}, got.GetIds().GetIntId().GetData())
			require.Equal(t, []int64{10, 20, 30, 40}, got.FieldsData[0].GetScalars().GetLongData().Data)
			require.Equal(t, int64(42), got.AllRetrieveCount)
			require.Equal(t, int64(100), got.GetCostAggregation().GetTotalRelatedDataSize())
			require.Equal(t, uint64(100), got.MvccTimestamp)
		})
	}
}
