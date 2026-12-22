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

package queryclient

import (
	"context"
	"io"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/util/querymeter"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestLegacySearchStreamAndBatchReadUsageParity(t *testing.T) {
	setupTestReplicaRouting(t)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "usage-search-a"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "usage-search-b"}
	qn1, qn2 := qviews.NewQueryNode(11), qviews.NewQueryNode(12)

	workerResult := func(vch string, node qviews.WorkNode) *internalpb.SearchResults {
		id := node.(qviews.QueryNode).ID
		switch {
		case vch == shardA.VChannel && id == 11:
			r := newTestSearchChunk(3, []int64{1, 2, 3}, []float32{0.9, 0.8, 0.7})
			r.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 110, ValidityBits: map[int64]uint64{101: 3}}
			r.CostAggregation = &internalpb.CostAggregation{ResponseTime: 10, TotalRelatedDataSize: 1000}
			return r
		case vch == shardA.VChannel && id == 12:
			r := newTestSearchChunk(3, []int64{4, 5}, []float32{0.85, 0.65})
			r.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 220, ValidityBits: map[int64]uint64{101: 5, 102: 2}}
			r.CostAggregation = &internalpb.CostAggregation{ResponseTime: 40, TotalRelatedDataSize: 2000}
			return r
		default:
			// Shard B has 0 work nodes (pruned in Phase 1).
			return nil
		}
	}

	service := &legacyServiceClient{
		searchOnView: func(_ context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			return &viewpb.SearchOnViewResponse{LegacyResults: proto.CloneOf(workerResult(req.GetShardId().GetVchannel(), node))}, nil
		},
		searchOnViewStream: func(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
			chunks, err := searchreducestream.SplitSearchResult(proto.CloneOf(workerResult(req.GetShardId().GetVchannel(), node)), int(req.GetStreamChunkBytes()))
			if err != nil {
				return nil, err
			}
			stream := &fakeSearchStream{ctx: ctx}
			for _, c := range chunks {
				stream.recv = append(stream.recv, fakeSearchStreamRecv{chunk: c})
			}
			return stream, nil
		},
	}

	client := newLegacyClient(ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{getQueryPlan: func(_ context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plan := legacySearchPlan(shard, qn1)
			if shard.VChannel == shardA.VChannel {
				plan.WorkNodes = append(plan.WorkNodes, &viewpb.QueryPlanWorkNode{
					Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: qn2.ID}},
				})
			} else {
				// Pruned shard: 0 work nodes.
				plan.WorkNodes = nil
			}
			plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(req.GetLegacySearchRequest())}
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
		}},
		service, &legacyResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}})

	req := &internalpb.SearchRequest{CollectionID: 100, Nq: 1, Topk: 3, MetricType: "IP", CollectSearchReadUsage: true}
	batchRes, err := client.Search(t.Context(), &LegacySearchRequest{Req: req, AllowStreaming: false})
	require.NoError(t, err)
	batchUsage, err := querymeter.CollectSearchUsage(batchRes.Results)
	require.NoError(t, err)

	streamRes, err := client.Search(t.Context(), &LegacySearchRequest{Req: req, AllowStreaming: true, ReduceStreamChunkBytes: 1})
	require.NoError(t, err)
	require.NotNil(t, streamRes.Stream)
	defer streamRes.Stream.Close()

	var chunks []*internalpb.SearchResults
	for {
		c, recvErr := streamRes.Stream.Recv()
		if recvErr == io.EOF {
			break
		}
		require.NoError(t, recvErr)
		chunks = append(chunks, c)
	}
	require.Len(t, chunks, 5)
	require.True(t, proto.Equal(batchUsage, chunks[0].GetSearchReadUsage()))
	require.EqualValues(t, 330, chunks[0].GetSearchReadUsage().GetDataBytes())
	require.Equal(t, map[int64]uint64{101: 8, 102: 2}, chunks[0].GetSearchReadUsage().GetValidityBits())
	for _, later := range chunks[1:] {
		require.Nil(t, later.GetSearchReadUsage())
	}
}

func TestLegacyHybridSearchStreamSkippedSubReqsReadUsage(t *testing.T) {
	setupTestReplicaRouting(t)
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "usage-hybrid-skip"}
	qn := qviews.NewQueryNode(11)

	for _, skipAll := range []bool{false, true} {
		t.Run("skip_all="+map[bool]string{false: "false", true: "true"}[skipAll], func(t *testing.T) {
			service := &legacyServiceClient{
				searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
					r := newTestSearchChunk(req.GetLegacyReq().GetTopk(), []int64{1, 2}, []float32{0.9, 0.8})
					r.MetricType = req.GetLegacyReq().GetMetricType()
					r.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 42, ValidityBits: map[int64]uint64{102: 4}}
					chunks, err := searchreducestream.SplitSearchResult(r, int(req.GetStreamChunkBytes()))
					if err != nil {
						return nil, err
					}
					stream := &fakeSearchStream{ctx: ctx}
					for _, c := range chunks {
						stream.recv = append(stream.recv, fakeSearchStreamRecv{chunk: c})
					}
					return stream, nil
				},
			}
			client := newLegacyClient(ViewQueryClientConfig{MaxRetries: 1},
				&legacyPlanClient{getQueryPlan: func(_ context.Context, s qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					cloned := proto.CloneOf(req.GetLegacySearchRequest())
					cloned.SubReqs[0].Skip = true
					if skipAll {
						cloned.SubReqs[1].Skip = true
					}
					plan := legacySearchPlan(s, qn)
					plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: cloned}
					return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
				}},
				service, &legacyResolver{vchannels: []string{shard.VChannel}})

			req := hybridStreamRequest()
			req.CollectSearchReadUsage = true
			res, err := client.Search(t.Context(), &LegacySearchRequest{Req: req, AllowStreaming: true, ReduceStreamChunkBytes: 1})
			require.NoError(t, err)
			require.Len(t, res.SubStreams, 2)

			total := &internalpb.QueryReadUsage{}
			for i, s := range res.SubStreams {
				chunk, recvErr := s.Recv()
				require.NoError(t, recvErr)
				require.NotNil(t, chunk.GetSearchReadUsage(), "sub-stream %d must report measured usage", i)
				require.NoError(t, querymeter.AddReadUsage(total, chunk.GetSearchReadUsage()))
				require.NoError(t, s.Close())
			}
			if skipAll {
				require.EqualValues(t, 0, total.GetDataBytes())
			} else {
				require.EqualValues(t, 42, total.GetDataBytes())
				require.Equal(t, map[int64]uint64{102: 4}, total.GetValidityBits())
			}
		})
	}
}

func TestLegacyQueryStreamAndBatchReadUsageParity(t *testing.T) {
	setupTestReplicaRouting(t)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "usage-query-a"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "usage-query-b"}
	qn1, qn2 := qviews.NewQueryNode(11), qviews.NewQueryNode(12)

	workerResult := func(vch string, node qviews.WorkNode) *internalpb.RetrieveResults {
		id := node.(qviews.QueryNode).ID
		switch {
		case vch == shardA.VChannel && id == 11:
			r := newTestQueryChunk([]int64{1, 3})
			r.CostAggregation = &internalpb.CostAggregation{
				ResponseTime:         15,
				ServiceTime:          5,
				TotalRelatedDataSize: 300,
				QueryReadUsage:       &internalpb.QueryReadUsage{DataBytes: 70, ValidityBits: map[int64]uint64{101: 2}},
			}
			return r
		case vch == shardA.VChannel && id == 12:
			r := newTestQueryChunk([]int64{2, 4})
			r.CostAggregation = &internalpb.CostAggregation{
				ResponseTime:         60,
				ServiceTime:          22,
				TotalRelatedDataSize: 400,
				QueryReadUsage:       &internalpb.QueryReadUsage{DataBytes: 80, ValidityBits: map[int64]uint64{101: 4, 102: 1}},
			}
			return r
		default:
			return nil
		}
	}

	service := &legacyServiceClient{
		queryOnView: func(_ context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			return &viewpb.QueryOnViewResponse{LegacyResults: proto.CloneOf(workerResult(req.GetShardId().GetVchannel(), node))}, nil
		},
		queryOnViewStream: func(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
			chunks, err := queryreducestream.SplitRetrieveResult(proto.CloneOf(workerResult(req.GetShardId().GetVchannel(), node)), int(req.GetStreamChunkBytes()))
			if err != nil {
				return nil, err
			}
			stream := &fakeQueryStream{ctx: ctx}
			for _, c := range chunks {
				stream.recv = append(stream.recv, fakeQueryStreamRecv{chunk: c})
			}
			return stream, nil
		},
	}

	client := newLegacyClient(ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{getQueryPlan: func(_ context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plan := legacyQueryPlan(shard, qn1)
			if shard.VChannel == shardA.VChannel {
				plan.WorkNodes = append(plan.WorkNodes, &viewpb.QueryPlanWorkNode{
					Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: qn2.ID}},
				})
			} else {
				plan.WorkNodes = nil
			}
			plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.CloneOf(req.GetLegacyRetrieveRequest())}
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
		}},
		service, &legacyResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}})

	req := &internalpb.RetrieveRequest{CollectionID: 100, Limit: 4, CollectQueryReadUsage: true}
	batchRes, err := client.Query(t.Context(), &LegacyQueryRequest{Req: req, AllowStreaming: false})
	require.NoError(t, err)
	batchUsage := &internalpb.QueryReadUsage{}
	for _, r := range batchRes.Results {
		require.NoError(t, querymeter.AddReadUsage(batchUsage, r.GetCostAggregation().GetQueryReadUsage()))
	}

	streamRes, err := client.Query(t.Context(), &LegacyQueryRequest{Req: req, AllowStreaming: true, ReduceStreamChunkBytes: 1})
	require.NoError(t, err)
	require.NotNil(t, streamRes.Stream)
	defer streamRes.Stream.Close()

	var chunks []*internalpb.RetrieveResults
	for {
		c, recvErr := streamRes.Stream.Recv()
		if recvErr == io.EOF {
			break
		}
		require.NoError(t, recvErr)
		chunks = append(chunks, c)
	}
	require.Len(t, chunks, 4)
	require.True(t, proto.Equal(batchUsage, chunks[0].GetCostAggregation().GetQueryReadUsage()))
	require.EqualValues(t, 150, chunks[0].GetCostAggregation().GetQueryReadUsage().GetDataBytes())
	require.EqualValues(t, 60, chunks[0].GetCostAggregation().GetResponseTime())
	require.EqualValues(t, 700, chunks[0].GetCostAggregation().GetTotalRelatedDataSize())
	for _, later := range chunks[1:] {
		require.Nil(t, later.GetCostAggregation())
	}
}

type barrierSearchStream struct {
	ctx        context.Context
	recv       []fakeSearchStreamRecv
	beforeRecv func(index int)
	afterRecv  func(index int)
	next       int
}

func (s *barrierSearchStream) Recv() (*internalpb.SearchResults, error) {
	idx := s.next
	if s.beforeRecv != nil {
		s.beforeRecv(idx)
	}
	if idx >= len(s.recv) {
		return nil, io.EOF
	}
	s.next++
	item := s.recv[idx]
	if s.afterRecv != nil {
		s.afterRecv(idx)
	}
	return item.chunk, item.err
}

func (s *barrierSearchStream) Close() error                                  { return nil }
func (s *barrierSearchStream) Interrupt() (*internalpb.SearchResults, error) { return nil, nil }

func TestShardReduceStreamPreOutputRetryDiscardsFirstAttemptUsage(t *testing.T) {
	setupTestReplicaRouting(t)
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "usage-preoutput-retry"}
	qn1, qn2 := qviews.NewQueryNode(11), qviews.NewQueryNode(12)

	// Barrier guarantees worker 11's Chunk 0 (DataBytes: 999) has been returned
	// to the shard reducer before worker 12 emits its retryable error.
	worker11Delivered := make(chan struct{})
	var attempts atomic.Int32
	service := &legacyServiceClient{
		searchOnViewStream: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
			attempt := attempts.Load()
			id := node.(qviews.QueryNode).ID
			if attempt == 1 {
				if id == 11 {
					c := newTestSearchChunk(2, []int64{1}, []float32{0.9})
					c.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 999}
					return &barrierSearchStream{
						ctx:  ctx,
						recv: []fakeSearchStreamRecv{{chunk: c}},
						afterRecv: func(index int) {
							if index == 0 {
								close(worker11Delivered)
							}
						},
					}, nil
				}
				return &barrierSearchStream{
					ctx:  ctx,
					recv: []fakeSearchStreamRecv{{err: viewerror.NewViewInvalidated("stale")}},
					beforeRecv: func(index int) {
						if index == 0 {
							<-worker11Delivered
						}
					},
				}, nil
			}
			c := newTestSearchChunk(2, []int64{id}, []float32{0.8})
			c.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 21}
			return &fakeSearchStream{ctx: ctx, recv: []fakeSearchStreamRecv{{chunk: c}}}, nil
		},
	}

	client := newLegacyClient(ViewQueryClientConfig{MaxRetries: 2},
		&legacyPlanClient{getQueryPlan: func(_ context.Context, s qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			attempts.Add(1)
			plan := legacySearchPlan(s, qn1)
			plan.WorkNodes = append(plan.WorkNodes, &viewpb.QueryPlanWorkNode{
				Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: qn2.ID}},
			})
			plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(req.GetLegacySearchRequest())}
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
		}},
		service, &legacyResolver{vchannels: []string{shard.VChannel}})

	res, err := client.Search(t.Context(), &LegacySearchRequest{
		Req:                    &internalpb.SearchRequest{CollectionID: 100, Nq: 1, Topk: 2, MetricType: "IP", CollectSearchReadUsage: true},
		AllowStreaming:         true,
		ReduceStreamChunkBytes: 64,
	})
	require.NoError(t, err)
	defer res.Stream.Close()

	chunk, err := res.Stream.Recv()
	require.NoError(t, err)
	require.EqualValues(t, 2, attempts.Load())
	// Must contain ONLY attempt 2's usage (21 + 21 = 42), never attempt 1's 999.
	require.EqualValues(t, 42, chunk.GetSearchReadUsage().GetDataBytes())
}

func TestShardReduceStreamDoesNotRetryMissingReadUsage(t *testing.T) {
	setupTestReplicaRouting(t)
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "usage-no-retry-missing"}
	qn := qviews.NewQueryNode(11)

	var attempts atomic.Int32
	service := &legacyServiceClient{
		searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
			// Simulate an older worker omitting SearchReadUsage on a multi-chunk response.
			c := newTestSearchChunk(2, []int64{1}, []float32{0.9})
			c.SearchReadUsage = nil
			return &fakeSearchStream{ctx: ctx, recv: []fakeSearchStreamRecv{{chunk: c}}}, nil
		},
	}
	client := newLegacyClient(ViewQueryClientConfig{MaxRetries: 3},
		&legacyPlanClient{getQueryPlan: func(_ context.Context, s qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			attempts.Add(1)
			plan := legacySearchPlan(s, qn)
			plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(req.GetLegacySearchRequest())}
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
		}},
		service, &legacyResolver{vchannels: []string{shard.VChannel}})

	res, err := client.Search(t.Context(), &LegacySearchRequest{
		Req:                    &internalpb.SearchRequest{CollectionID: 100, Nq: 1, Topk: 2, MetricType: "IP", CollectSearchReadUsage: true},
		AllowStreaming:         true,
		ReduceStreamChunkBytes: 1,
	})
	require.NoError(t, err)
	defer res.Stream.Close()

	_, err = res.Stream.Recv()
	require.True(t, querymeter.IsMissingReadUsage(err), "expected ErrMissingReadUsage, got %v", err)
	require.EqualValues(t, 1, attempts.Load(), "missing read usage must not waste shard streaming retries")
}

// TestSearchStreamsOnFirstChunkStatusPrecedesReadUsage exercises the real
// shardViewQueryClient.SearchStreams two-stage onFirstChunk path so removing
// merr.Ok(chunk.GetStatus()) in shard_client.go immediately breaks this test.
func TestSearchStreamsOnFirstChunkStatusPrecedesReadUsage(t *testing.T) {
	enableTwoStageSearch(t)
	setupTestReplicaRouting(t)
	id := qviews.ShardID{VChannel: "two-stage-failed-chunk", ReplicaID: 1}
	response := twoStageResponse(t, id)
	plan := response.Primary.Plan
	plan.WorkNodes = plan.WorkNodes[:1]
	req := &internalpb.SearchRequest{
		CollectionID:           100,
		Nq:                     1,
		Topk:                   5,
		MetricType:             "IP",
		SearchType:             internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER,
		SerializedExprPlan:     annPlan(t, 101, &planpb.QueryInfo{Topk: 5}),
		CollectSearchReadUsage: true,
	}
	plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(req)}
	response.Primary.ClientOptimizeInfo = &viewpb.QueryPlanClientOptimizeInfo{
		SearchOptimization: &viewpb.SearchOptimizationInfo{
			SealedSegmentCount:     2,
			VectorDim:              4,
			SealedSegmentRowCounts: []int64{10, 20},
		},
	}

	service := &legacyServiceClient{
		searchOnView: func(_ context.Context, _ qviews.WorkNode, r *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			require.True(t, r.GetExecutionOptions().GetFilterOnly())
			return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{
				Status:                   merr.Success(),
				FilterValidCounts:        []int64{4, 5},
				SealedSegmentIDsSearched: []int64{10, 20},
				SearchReadUsage:          &internalpb.QueryReadUsage{DataBytes: 15},
			}}, nil
		},
		searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
			failedChunk := &internalpb.SearchResults{
				Status:          merr.Status(merr.WrapErrSegmentNotLoaded(99)),
				SearchReadUsage: nil,
			}
			return &fakeSearchStream{ctx: ctx, recv: []fakeSearchStreamRecv{{chunk: failedChunk}}}, nil
		},
	}

	client := newShardViewQueryClient(1, &fakeQueryPlanClient{plan: plan, clientOptimizeInfo: response.Primary.ClientOptimizeInfo}, service)
	defer client.replicas.Close()
	streams, _, err := client.SearchStreams(t.Context(), &ShardSearchRequest{
		TotalChannelNum: 1,
		VChannel:        id.VChannel,
		Req:             req,
	}, 4096)
	require.NoError(t, err)
	require.Len(t, streams, 1)
	defer streams[0].Close()

	_, err = streams[0].Recv()
	require.ErrorIs(t, err, merr.ErrSegmentNotLoaded)
	require.False(t, querymeter.IsMissingReadUsage(err), "failed chunk status must not be masked by missing read usage")
}
