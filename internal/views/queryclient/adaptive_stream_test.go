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
	"fmt"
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
				require.Len(t, chunks, 1)
				require.Equal(t, []int64{2, 3}, chunks[0].GetIds().GetIntId().GetData())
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
	require.Len(t, chunks, 1)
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
	for _, reduceType := range []reduce.IReduceType{reduce.IReduceNoOrder, reduce.IReduceInOrder, reduce.IReduceInOrderForBest} {
		for _, hasMore := range []bool{false, true} {
			original.HasMoreResult = hasMore
			for _, enabled := range []bool{false, true} {
				t.Run(fmt.Sprintf("reduce=%d/more=%t/%s", reduceType, hasMore, map[bool]string{false: "unary", true: "chunked"}[enabled]), func(t *testing.T) {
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
					result, err := client.Query(t.Context(), &LegacyQueryRequest{Req: &internalpb.RetrieveRequest{CollectionID: 100, Limit: 4, ReduceType: int32(reduceType), SerializedExprPlan: expr}, Schema: schema, AllowStreaming: enabled, ReduceStreamChunkBytes: 16})
					require.NoError(t, err)
					require.Equal(t, enabled, streamed)
					got := collectAdaptiveResult(t, result)
					require.Equal(t, []int64{1, 2, 3, 4}, got.GetIds().GetIntId().GetData())
					require.Equal(t, []int64{10, 20, 30, 40}, got.FieldsData[0].GetScalars().GetLongData().Data)
					require.Equal(t, int64(42), got.AllRetrieveCount)
					require.Equal(t, int64(100), got.GetCostAggregation().GetTotalRelatedDataSize())
					require.Equal(t, uint64(100), got.MvccTimestamp)
				})
			}
		}
	}
}

// SplitRetrieveResult places worker metadata on its first transport chunk.
// Reassembly must copy every row without applying another limit or deduplication.
func TestAdaptiveWorkerChunksRoundTrip(t *testing.T) {
	for _, elementLevel := range []bool{false, true} {
		t.Run(fmt.Sprint(elementLevel), func(t *testing.T) {
			original := newTestQueryChunk([]int64{1, 1, 2, 3})
			original.HasMoreResult = true
			original.AllRetrieveCount = 42
			original.ReqID = 123
			original.MvccTimestamp = 456
			original.FeatureBits = 7
			original.ScannedRemoteBytes = 100
			original.ScannedTotalBytes = 200
			original.ChannelIDsRetrieved = []string{"channel"}
			original.SealedSegmentIDsRetrieved = []int64{1000}
			original.GlobalSealedSegmentIDs = []int64{1001}
			original.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 789}
			original.ElementLevel = elementLevel
			if elementLevel {
				original.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{0}}, {Indices: []int32{1}}, {Indices: []int32{0}}, {Indices: []int32{0}}}
			}
			nullable := proto.Clone(original.FieldsData[0]).(*schemapb.FieldData)
			nullable.FieldId = 102
			typeutil.SetFieldDataValidData(nullable, []bool{true, false, true, true})
			nullable.GetScalars().GetLongData().Data = []int64{10, 0, 20, 30}
			original.FieldsData = append(original.FieldsData, nullable)
			timestamp := proto.Clone(original.FieldsData[0]).(*schemapb.FieldData)
			timestamp.FieldId = 1
			original.FieldsData = append(original.FieldsData, timestamp)
			computed := proto.Clone(nullable).(*schemapb.FieldData)
			computed.FieldName = "computed"
			original.ComputedResults = []*schemapb.FieldData{computed}
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_Int64}, {FieldID: 102, DataType: schemapb.DataType_Int64, Nullable: true}}}
			chunks, err := queryreducestream.SplitRetrieveResult(proto.Clone(original).(*internalpb.RetrieveResults), 16)
			require.NoError(t, err)
			require.Greater(t, len(chunks), 1)
			got, err := concatenateWorkerQueryChunks(chunks, schema)
			require.NoError(t, err)
			require.True(t, proto.Equal(original, got), "expected %v, got %v", original, got)
		})
	}
}

func TestAdaptiveIteratorPagesAcrossWorkers(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}, {FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64}}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	for _, reduceType := range []reduce.IReduceType{reduce.IReduceInOrder, reduce.IReduceInOrderForBest} {
		for _, workers := range []int{1, 2} {
			t.Run(fmt.Sprintf("reduce=%d/workers=%d", reduceType, workers), func(t *testing.T) {
				lowerBound := int64(0)
				for page := 0; page < 3; page++ {
					offset := int64(0)
					if page == 0 {
						offset = 2
					}
					filter, err := planparserv2.CreateRetrievePlan(helper, fmt.Sprintf("id > %d", lowerBound), nil)
					require.NoError(t, err)
					expr, err := proto.Marshal(filter)
					require.NoError(t, err)
					response := func(node qviews.WorkNode) *internalpb.RetrieveResults {
						first := int64(1)
						if workers == 2 && node.(qviews.QueryNode).ID == 12 {
							first = 2
						}
						var ids []int64
						for i := first; i <= 8; i += int64(workers) {
							ids = append(ids, lowerBound+i)
						}
						r := newTestQueryChunk(ids)
						r.HasMoreResult = true
						return r
					}
					service := &legacyServiceClient{
						queryOnView: func(_ context.Context, node qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
							return &viewpb.QueryOnViewResponse{LegacyResults: response(node)}, nil
						},
						queryOnViewStream: func(_ context.Context, node qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
							chunks, err := queryreducestream.SplitRetrieveResult(response(node), 16)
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
					planner := adaptiveQueryPlanner()
					originalPlan := planner.plan
					planner.plan = func(ctx context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
						r, err := originalPlan(ctx, shard, req)
						if err == nil && workers == 2 {
							r.Plan.WorkNodes = append(r.Plan.WorkNodes, &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 12}}})
						}
						return r, err
					}
					shard := adaptiveTestClient(planner, service)
					cfg := adaptiveTestConfig()
					cfg.HedgeMinDelay = time.Hour
					shard.selectionConfig = func() ReplicaSelectionConfig { return cfg }
					client := &legacyClient{shardClient: shard, shardResolver: &legacyResolver{vchannels: []string{"channel"}}}
					var unary *internalpb.RetrieveResults
					for _, streaming := range []bool{false, true} {
						result, err := client.Query(t.Context(), &LegacyQueryRequest{Req: &internalpb.RetrieveRequest{CollectionID: 100, Limit: 4 + offset, ReduceType: int32(reduceType), SerializedExprPlan: expr}, Schema: schema, AllowStreaming: streaming, ReduceStreamChunkBytes: 16})
						require.NoError(t, err)
						got := collectAdaptiveResult(t, result)
						if !streaming {
							unary = got
						} else {
							unary.Status = got.Status // Final stream normalizes an omitted success status.
							require.True(t, proto.Equal(unary, got), "unary=%v streamed=%v", unary, got)
						}
						// Proxy skips offset after shard reduction; a transport chunk
						// must not exhaust the page before those prefix rows are available.
						require.GreaterOrEqual(t, len(got.GetIds().GetIntId().Data), int(4+offset))
						require.Equal(t, []int64{lowerBound + offset + 1, lowerBound + offset + 2, lowerBound + offset + 3, lowerBound + offset + 4}, got.GetIds().GetIntId().Data[offset:offset+4])
					}
					lowerBound += 4 + offset
				}
			})
		}
	}
}

func collectAdaptiveResult(t *testing.T, result *LegacyQueryResult) *internalpb.RetrieveResults {
	t.Helper()
	if result.Stream == nil {
		require.Len(t, result.Results, 1)
		return result.Results[0]
	}
	defer result.Stream.Close()
	var chunks []*internalpb.RetrieveResults
	for {
		chunk, err := result.Stream.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		chunks = append(chunks, chunk)
	}
	require.NotEmpty(t, chunks)
	merged, err := concatenateWorkerQueryChunks(chunks, nil)
	require.NoError(t, err)
	return merged
}

type changingQueryResolver struct{ resolve func() }

func (r changingQueryResolver) ResolveVChannels(context.Context, int64) ([]string, error) {
	r.resolve()
	return []string{"channel"}, nil
}

func TestAdaptiveQueryKeepsEntryConfigSnapshot(t *testing.T) {
	cfg := adaptiveTestConfig()
	cfg.HedgeMinDelay = time.Hour
	reads, streams, unary := 0, 0, 0
	service := &legacyServiceClient{
		queryOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
			streams++
			return &fakeQueryStream{recv: []fakeQueryStreamRecv{{chunk: newTestQueryChunk([]int64{1})}}}, nil
		},
		queryOnView: func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			unary++
			return nil, status.Error(codes.ResourceExhausted, "unary receive limit")
		},
	}
	shard := adaptiveTestClient(adaptiveQueryPlanner(), service)
	shard.selectionConfig = func() ReplicaSelectionConfig { reads++; return cfg }
	client := &legacyClient{shardClient: shard, shardResolver: changingQueryResolver{resolve: func() { cfg.HedgeEnabled = false; cfg.LatencyWeighted = false }}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}, {FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64}}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	filter, err := planparserv2.CreateRetrievePlan(helper, "id > 0", nil)
	require.NoError(t, err)
	expr, err := proto.Marshal(filter)
	require.NoError(t, err)
	result, err := client.Query(t.Context(), &LegacyQueryRequest{Req: &internalpb.RetrieveRequest{CollectionID: 100, Limit: 1, SerializedExprPlan: expr}, Schema: schema, AllowStreaming: true, ReduceStreamChunkBytes: 16})
	require.NoError(t, err)
	require.NotNil(t, result.Stream)
	require.NoError(t, result.Stream.Close())
	require.Equal(t, 1, reads)
	require.Equal(t, 1, streams)
	require.Zero(t, unary)
	_, err = shard.Query(t.Context(), &ShardQueryRequest{VChannel: "channel", Req: &internalpb.RetrieveRequest{CollectionID: 100, Limit: 1}, Reducer: newLegacyQueryCollector()})
	require.Error(t, err)
	require.Equal(t, 2, reads)
	require.Equal(t, 1, unary)
}

func (s *adaptiveChunkRPCServer) SearchOnView(context.Context, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{SlicedBlob: make([]byte, 8192)}}, nil
}

func TestAdaptiveSearchUnaryReceiveLimit(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	viewpb.RegisterViewQueryServiceServer(server, &adaptiveChunkRPCServer{})
	defer server.Stop()
	defer listener.Close()
	go func() { _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///search-limit", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(4096)))
	require.NoError(t, err)
	defer conn.Close()
	rpc := viewpb.NewViewQueryServiceClient(conn)
	client := adaptiveTestClient(&adaptiveTestPlanner{plan: func(_ context.Context, id qviews.ShardID, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		return adaptiveTestPlan(id), nil
	}}, &legacyServiceClient{searchOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		return rpc.SearchOnView(ctx, req)
	}})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err = client.Search(ctx, &ShardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{CollectionID: 100, Topk: 1, Nq: 1}, Reducer: newLegacySearchCollector()})
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
}
