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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/frontend"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestSearchStreamingSettings(t *testing.T) {
	setupTestReplicaRouting(t)
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "stream-settings"}
	input := newTestSearchChunk(3, []int64{1, 2, 3}, []float32{.9, .8, .7})
	service := &fanoutServiceClient{
		searchOnView: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			return &viewpb.SearchOnViewResponse{LegacyResults: proto.Clone(input).(*internalpb.SearchResults)}, nil
		},
		searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, request *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
			if request.GetStreamChunkBytes() != request.GetLegacyReq().GetReqID() {
				return nil, fmt.Errorf("received Chunk bytes %d, expected %d", request.GetStreamChunkBytes(), request.GetLegacyReq().GetReqID())
			}
			chunks, err := searchreducestream.SplitSearchResult(proto.Clone(input).(*internalpb.SearchResults), int(request.GetStreamChunkBytes()))
			if err != nil {
				return nil, err
			}
			stream := &fakeSearchStream{ctx: ctx}
			for _, chunk := range chunks {
				stream.recv = append(stream.recv, fakeSearchStreamRecv{chunk: chunk})
			}
			return stream, nil
		},
	}
	client := newFanoutTestClient(t, Config{},
		&fanoutPlanClient{getQueryPlan: func(_ context.Context, _ qviews.ShardID, request *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plan := fanoutSearchPlan(shard, qviews.NewQueryNode(11))
			plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.Clone(request.GetLegacySearchRequest()).(*internalpb.SearchRequest)}
			return &viewpb.GetQueryPlanResponse{Plan: plan}, nil
		}},
		service, &fanoutResolver{vchannels: []string{shard.VChannel}})
	t.Run("concurrent", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			enabled    bool
			chunkBytes int
		}{
			{"Batch", false, 64}, {"one-byte", true, 1}, {"larger", true, 128},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				wantStream := tc.enabled
				wantBytes := tc.chunkBytes
				request := &internalpb.SearchRequest{CollectionID: 100, ReqID: int64(wantBytes), Nq: 1, Topk: 3, MetricType: "IP"}
				if !wantStream {
					rows, _, err := client.searchBatch(context.Background(), request)
					require.NoError(t, err)
					require.Len(t, rows, 1)
					return
				}
				result, _, err := client.searchStream(context.Background(), request, wantBytes, nil)
				require.NoError(t, err)
				require.NotNil(t, result[0])
				t.Cleanup(func() { require.NoError(t, result[0].Close()) })
				var ids []int64
				for {
					chunk, err := result[0].Recv()
					if err == io.EOF {
						break
					}
					require.NoError(t, err)
					if wantBytes == 1 {
						require.Equal(t, 1, typeutil.GetSizeOfIDs(chunk.GetResultData().GetIds()))
					}
					ids = append(ids, chunk.GetResultData().GetIds().GetIntId().GetData()...)
				}
				require.Equal(t, []int64{1, 2, 3}, ids)
			})
		}
	})
}

func TestHybridStreamingChunkBytes(t *testing.T) {
	setupTestReplicaRouting(t)
	request := hybridStreamRequest()
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "hybrid-settings"}
	var calls int
	service := &fanoutServiceClient{searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
		require.EqualValues(t, 1, req.GetStreamChunkBytes())
		calls++
		chunk := newTestSearchChunk(req.GetLegacyReq().GetTopk(), []int64{1, 2}, []float32{.9, .8})
		chunk.MetricType = req.GetLegacyReq().GetMetricType()
		chunks, err := searchreducestream.SplitSearchResult(chunk, 1)
		require.NoError(t, err)
		stream := &fakeSearchStream{ctx: ctx}
		for _, part := range chunks {
			stream.recv = append(stream.recv, fakeSearchStreamRecv{chunk: part})
		}
		return stream, nil
	}}
	client := newFanoutTestClient(t, Config{},
		&fanoutPlanClient{getQueryPlan: func(_ context.Context, _ qviews.ShardID, request *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plan := fanoutSearchPlan(shard, qviews.NewQueryNode(11))
			plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.Clone(request.GetLegacySearchRequest()).(*internalpb.SearchRequest)}
			return &viewpb.GetQueryPlanResponse{Plan: plan}, nil
		}},
		service, &fanoutResolver{vchannels: []string{shard.VChannel}})
	result, _, err := client.searchStream(context.Background(), request, 1, nil)
	require.NoError(t, err)
	require.Len(t, result, 2)
	require.Equal(t, 2, calls)
	for _, stream := range result {
		chunk, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, 1, typeutil.GetSizeOfIDs(chunk.GetResultData().GetIds()))
		require.NoError(t, stream.Close())
	}
}

func TestQueryStreamingSettings(t *testing.T) {
	setupTestReplicaRouting(t)
	inputs := map[string]*internalpb.RetrieveResults{
		"left": newTestQueryChunk([]int64{1, 3}), "right": newTestQueryChunk([]int64{2, 4}),
	}
	service := &fanoutServiceClient{
		queryOnView: func(_ context.Context, _ qviews.WorkNode, request *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			return &viewpb.QueryOnViewResponse{LegacyResults: proto.Clone(inputs[request.GetShardId().GetVchannel()]).(*internalpb.RetrieveResults)}, nil
		},
		queryOnViewStream: func(ctx context.Context, _ qviews.WorkNode, request *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
			if request.GetStreamChunkBytes() != request.GetLegacyReq().GetBase().GetMsgID() {
				return nil, fmt.Errorf("received Chunk bytes %d, expected %d", request.GetStreamChunkBytes(), request.GetLegacyReq().GetBase().GetMsgID())
			}
			chunks, err := queryreducestream.SplitRetrieveResult(proto.Clone(inputs[request.GetShardId().GetVchannel()]).(*internalpb.RetrieveResults), int(request.GetStreamChunkBytes()))
			if err != nil {
				return nil, err
			}
			stream := &fakeQueryStream{ctx: ctx}
			for _, chunk := range chunks {
				stream.recv = append(stream.recv, fakeQueryStreamRecv{chunk: chunk})
			}
			return stream, nil
		},
	}
	client := newFanoutTestClient(t, Config{},
		&fanoutPlanClient{getQueryPlan: func(_ context.Context, shard qviews.ShardID, request *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plan := fanoutQueryPlan(shard, qviews.NewQueryNode(11))
			plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.Clone(request.GetLegacyRetrieveRequest()).(*internalpb.RetrieveRequest)}
			return &viewpb.GetQueryPlanResponse{Plan: plan}, nil
		}}, service, &fanoutResolver{vchannels: []string{"left", "right"}})
	t.Run("concurrent", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			enabled    bool
			chunkBytes int
			iterator   bool
		}{
			{"Batch", false, 64, false},
			{"one-byte", true, 1, false},
			{"larger", true, 128, false},
			{"iterator", true, 1, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				wantStream := tc.enabled
				wantBytes := tc.chunkBytes
				request := &internalpb.RetrieveRequest{CollectionID: 100, Base: &commonpb.MsgBase{MsgID: int64(wantBytes)}, Limit: 4, IsIterator: tc.iterator}
				if !wantStream {
					rows, _, err := client.queryBatch(context.Background(), request, nil, false)
					require.NoError(t, err)
					require.Len(t, rows, 2)
					return
				}
				result, _, err := client.queryStream(context.Background(), request, nil, wantBytes, nil)
				require.NoError(t, err)
				require.NotNil(t, result)
				t.Cleanup(func() { require.NoError(t, result.Close()) })
				var ids, values []int64
				for {
					chunk, err := result.Recv()
					if err == io.EOF {
						break
					}
					require.NoError(t, err)
					if wantBytes == 1 {
						require.Equal(t, 1, typeutil.GetSizeOfIDs(chunk.GetIds()))
					}
					ids = append(ids, chunk.GetIds().GetIntId().GetData()...)
					values = append(values, chunk.GetFieldsData()[0].GetScalars().GetLongData().GetData()...)
				}
				require.Equal(t, []int64{1, 2, 3, 4}, ids)
				require.Equal(t, []int64{10, 20, 30, 40}, values)
			})
		}
	})
}

func TestQueryStreamingSettingsLeaveRetainedPlansOnBatch(t *testing.T) {
	setupTestReplicaRouting(t)
	for _, plans := range [][]ShardPlan{{}, {{
		ShardID: qviews.ShardID{ReplicaID: 1, VChannel: "retained"},
		Mvcc:    &viewpb.QueryPlanMVCC{GrowingTimetick: 100}, WorkNodes: []qviews.WorkNode{qviews.NewQueryNode(11)},
	}}} {
		service := &fanoutServiceClient{queryOnView: func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			return &viewpb.QueryOnViewResponse{LegacyResults: newTestQueryChunk([]int64{1})}, nil
		}}
		client := newFanoutTestClient(t, Config{}, &fanoutPlanClient{}, service, &fanoutResolver{})
		plan := &frontend.QueryPlan{RetrieveRequest: &internalpb.RetrieveRequest{Limit: 1}}
		result, err := client.scanQuery(t.Context(), plan, nil, plans, RuntimeConfig{EnableReduceStream: true, ReduceStreamChunkBytes: 1}, false)
		require.NoError(t, err)
		require.Len(t, result.Value.rows, len(plans))
		require.Equal(t, len(plans), service.queryCallCount)
	}
}
