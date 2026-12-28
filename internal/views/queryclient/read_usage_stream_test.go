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
	"fmt"
	"io"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func splitSearchChunksForTest(result *internalpb.SearchResults, chunkBytes int) ([]*internalpb.SearchResults, error) {
	var chunks []*internalpb.SearchResults
	err := searchreducestream.SplitSearchResult(result, chunkBytes, func(chunk *internalpb.SearchResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	return chunks, err
}

func splitRetrieveChunksForTest(result *internalpb.RetrieveResults, chunkBytes int) ([]*internalpb.RetrieveResults, error) {
	var chunks []*internalpb.RetrieveResults
	err := queryreducestream.SplitRetrieveResult(result, chunkBytes, func(chunk *internalpb.RetrieveResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	return chunks, err
}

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
			chunks, err := splitSearchChunksForTest(proto.CloneOf(workerResult(req.GetShardId().GetVchannel(), node)), int(req.GetStreamChunkBytes()))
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
					chunks, err := splitSearchChunksForTest(r, int(req.GetStreamChunkBytes()))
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
			chunks, err := splitRetrieveChunksForTest(proto.CloneOf(workerResult(req.GetShardId().GetVchannel(), node)), int(req.GetStreamChunkBytes()))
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

// TestMergeFeaturesPreservesZeroExecutionTopkFlag verifies that planned
// optimizer top-k reduction (stage.isTopkReduce=true) is not leaked back onto
// zero-execution worker results (such as worker-side optimizeAndPin pruning all
// segments) across both batch and streaming paths, while executed worker
// results (modern and legacy pre-#57003) still preserve IsTopkReduce=true.
func TestMergeFeaturesPreservesZeroExecutionTopkFlag(t *testing.T) {
	enableTwoStageSearch(t)
	setupTestReplicaRouting(t)
	cfg := &paramtable.Get().AutoIndexConfig
	oldEnable := cfg.Enable.SwapTempValue("true")
	defer cfg.Enable.SwapTempValue(oldEnable)
	oldOptimize := cfg.EnableOptimize.SwapTempValue("true")
	defer cfg.EnableOptimize.SwapTempValue(oldOptimize)

	const globalTopK, localTopK = 10000, 2000

	t.Run("worker_side_pruned_empty_result_batch_and_stream", func(t *testing.T) {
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
					IsTopkReduce: true, CollectSearchReadUsage: true,
				}
				hook := &tuningHook{reduceTo: localTopK}
				planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, id qviews.ShardID, input *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					response := twoStageResponse(t, id)
					response.Primary.Plan.WorkNodes = response.Primary.Plan.WorkNodes[:1]
					response.Primary.Plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(input.GetLegacySearchRequest())}
					return response, nil
				}}
				// Simulate a worker whose optimizeAndPin pruned all segments and returned EmptySearchResults.
				// Test both modern workers (IsTopkReduce=false) and legacy pre-fix workers (IsTopkReduce=true).
				for _, legacyStaleFlag := range []bool{false, true} {
					t.Run(map[bool]string{false: "modern_worker", true: "legacy_worker_stale_flag"}[legacyStaleFlag], func(t *testing.T) {
						prunedWorker := func(r *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
							require.True(t, r.GetLegacyReq().GetIsTopkReduce(), "optimizer should still plan topk reduction on worker request")
							res, err := viewquery.EmptySearchResults(r.GetLegacyReq())
							if err == nil && legacyStaleFlag {
								res.IsTopkReduce = true
							}
							return res, err
						}
						service := &legacyServiceClient{
							searchOnView: func(_ context.Context, _ qviews.WorkNode, r *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
								res, err := prunedWorker(r)
								return &viewpb.SearchOnViewResponse{LegacyResults: res}, err
							},
							searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, r *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
								res, err := prunedWorker(r)
								require.NoError(t, err)
								chunks, err := splitSearchChunksForTest(res, 1)
								require.NoError(t, err)
								recv := make([]fakeSearchStreamRecv, len(chunks))
								for i, c := range chunks {
									recv[i] = fakeSearchStreamRecv{chunk: c}
								}
								return &fakeSearchStream{ctx: ctx, recv: recv}, nil
							},
						}
						client := newLegacyClient(ViewQueryClientConfig{MaxRetries: 1, QueryHook: hook}, planner, service, &legacyResolver{vchannels: []string{"pruned-worker-v0"}})
						defer client.shardClient.replicas.Close()

						result, err := client.Search(t.Context(), &LegacySearchRequest{Req: req, AllowStreaming: streaming, ReduceStreamChunkBytes: 1})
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
						require.False(t, returned.GetIsTopkReduce(), "worker-side pruned empty result must not claim IsTopkReduce")
						require.NotNil(t, returned.GetSearchReadUsage())
						require.Zero(t, returned.GetSearchReadUsage().GetDataBytes())
					})
				}
			})
		}
	})

	t.Run("hybrid_batch_worker_pruned_subreq_recomputes_past_parent_pollution", func(t *testing.T) {
		opt := searchOptimization{
			stages: []twoStageSearch{
				{tuned: true, isTopkReduce: false},
				{tuned: true, isTopkReduce: true},
			},
		}
		// Simulate real advanced_search.go expansion/assembly: parent IsTopkReduce
		// was OR'd from [false, true] -> true, propagated to sub0 (executed), which
		// wrote IsTopkReduce=true onto the assembled parent response even though
		// sub1 (the only topk-reduced sub-request) was pruned on the worker.
		parentReq := &internalpb.SearchRequest{
			IsAdvanced:   true,
			IsTopkReduce: true,
			Nq:           1,
			Topk:         2,
			SubReqs: []*internalpb.SubSearchRequest{
				{Nq: 1, Topk: 2, MetricType: "IP"},
				{Nq: 1, Topk: 100, MetricType: "IP"},
			},
		}
		subReqs, err := viewquery.BuildSubSearchRequests(parentReq)
		require.NoError(t, err)
		require.Len(t, subReqs, 2)
		require.True(t, subReqs[0].GetIsTopkReduce(), "BuildSubSearchRequest propagates parent IsTopkReduce to sub0")

		sub1Pruned, err := viewquery.EmptySearchResults(subReqs[1])
		require.NoError(t, err)
		require.Zero(t, sub1Pruned.GetSlicedNumCount())
		require.Zero(t, sub1Pruned.GetSlicedOffset())

		resp := &viewpb.SearchOnViewResponse{
			LegacyResults: &internalpb.SearchResults{
				Status:       merr.Success(),
				IsAdvanced:   true,
				IsTopkReduce: true, // Contaminated by executed sub0 inheriting parent.IsTopkReduce=true.
				SubResults: []*internalpb.SubSearchResults{
					{
						ReqIndex:       0,
						SlicedNumCount: 1,
						SlicedOffset:   1,
						ResultData: &schemapb.SearchResultData{
							NumQueries: 1, TopK: 2, Topks: []int64{1}, Scores: []float32{0.9},
							Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
						},
					},
					{
						ReqIndex:       1,
						SlicedBlob:     sub1Pruned.GetSlicedBlob(),
						SlicedNumCount: sub1Pruned.GetSlicedNumCount(),
						SlicedOffset:   sub1Pruned.GetSlicedOffset(),
						ResultData:     sub1Pruned.GetResultData(),
					},
				},
			},
		}
		require.NoError(t, opt.merge(qviews.NewQueryNode(11), resp, false))
		require.False(t, resp.GetLegacyResults().GetIsTopkReduce(), "pruned reduced subreq must recompute IsTopkReduce=false despite parent contamination")

		// Out-of-order ReqIndex [1, 0]: pruned sub1 at slice index 0 still yields false.
		resp.LegacyResults.IsTopkReduce = true
		resp.LegacyResults.SubResults[0], resp.LegacyResults.SubResults[1] = resp.LegacyResults.SubResults[1], resp.LegacyResults.SubResults[0]
		require.NoError(t, opt.merge(qviews.NewQueryNode(11), resp, false))
		require.False(t, resp.GetLegacyResults().GetIsTopkReduce())

		// Legacy worker with enableResultZeroCopy=true: sub1 executed with 0 hits
		// (nil SlicedBlob, empty ResultData, AllSearchCount=0) but carries
		// SlicedNumCount=1, SlicedOffset=1 from encodeAndAssignReducedResult.
		resp.LegacyResults.IsTopkReduce = false
		resp.LegacyResults.SubResults[0].SlicedNumCount = 1
		resp.LegacyResults.SubResults[0].SlicedOffset = 1
		require.NoError(t, opt.merge(qviews.NewQueryNode(11), resp, false))
		require.True(t, resp.GetLegacyResults().GetIsTopkReduce(), "zero-copy 0-hit executed subreq with slice markers must preserve IsTopkReduce=true")

		// Legacy worker with enableResultZeroCopy=false: sub1 executed with 0 hits
		// carrying SlicedBlob only (SlicedNumCount=0, SlicedOffset=0).
		resp.LegacyResults.IsTopkReduce = false
		resp.LegacyResults.SubResults[0].SlicedNumCount = 0
		resp.LegacyResults.SubResults[0].SlicedOffset = 0
		resp.LegacyResults.SubResults[0].SlicedBlob = []byte{1}
		require.NoError(t, opt.merge(qviews.NewQueryNode(11), resp, false))
		require.True(t, resp.GetLegacyResults().GetIsTopkReduce(), "non-zero-copy 0-hit executed subreq with SlicedBlob must preserve IsTopkReduce=true")
	})

	t.Run("executed_worker_retains_topk_reduce_modern_and_legacy", func(t *testing.T) {
		stage := twoStageSearch{tuned: true, isTopkReduce: true}
		// Modern worker: executed search matched 0 rows and explicitly reported IsTopkReduce=true.
		modernZeroHit := &viewpb.SearchOnViewResponse{
			LegacyResults: &internalpb.SearchResults{
				Status:         merr.Success(),
				Base:           &commonpb.MsgBase{SourceID: 11},
				SlicedNumCount: 1,
				SlicedOffset:   1,
				IsTopkReduce:   true,
				ResultData:     &schemapb.SearchResultData{NumQueries: 1, TopK: 2, Topks: []int64{0}, Ids: &schemapb.IDs{}},
			},
		}
		stage.mergeFeatures(qviews.NewQueryNode(11), modernZeroHit)
		require.True(t, modernZeroHit.GetLegacyResults().GetIsTopkReduce())

		// Legacy pre-#57003 worker (enableResultZeroCopy=true): executed search matched 0 rows
		// carrying slice markers / Base and omitted IsTopkReduce.
		legacyZeroCopy := &viewpb.SearchOnViewResponse{
			LegacyResults: &internalpb.SearchResults{
				Status:         merr.Success(),
				SlicedNumCount: 1,
				SlicedOffset:   1,
				IsTopkReduce:   false,
				ResultData:     &schemapb.SearchResultData{NumQueries: 1, TopK: 2, Topks: []int64{0}, Ids: &schemapb.IDs{}},
			},
		}
		stage.mergeFeatures(qviews.NewQueryNode(11), legacyZeroCopy)
		require.True(t, legacyZeroCopy.GetLegacyResults().GetIsTopkReduce())

		// Legacy pre-#57003 worker pruned empty result carrying stale IsTopkReduce=true
		// (no Base, no SlicedBlob, no slice markers, no hits) must be cleared to false.
		legacyPruned := &viewpb.SearchOnViewResponse{
			LegacyResults: &internalpb.SearchResults{
				Status:       merr.Success(),
				IsTopkReduce: true,
				ResultData:   &schemapb.SearchResultData{NumQueries: 1, TopK: 2, Topks: []int64{0}, Ids: &schemapb.IDs{}},
			},
		}
		stage.mergeFeatures(qviews.NewQueryNode(11), legacyPruned)
		require.False(t, legacyPruned.GetLegacyResults().GetIsTopkReduce())
	})

	t.Run("hybrid_single_pass_many_subreqs_and_oob_req_index", func(t *testing.T) {
		const n = 64
		stages := make([]twoStageSearch, n)
		subs := make([]*internalpb.SubSearchResults, 0, n+2)
		// Include negative and out-of-range ReqIndex entries to verify bounds guards.
		subs = append(subs,
			&internalpb.SubSearchResults{ReqIndex: -1, SlicedNumCount: 1, SlicedOffset: 1},
			&internalpb.SubSearchResults{ReqIndex: n + 5, SlicedNumCount: 1, SlicedOffset: 1},
		)
		for i := range n {
			stages[i] = twoStageSearch{tuned: true, isTopkReduce: i == n-1}
			sub := &internalpb.SubSearchResults{ReqIndex: int64(i)}
			if i < n-1 {
				// Non-reduced sub-requests executed, reduced sub-request (n-1) pruned.
				sub.SlicedNumCount = 1
				sub.SlicedOffset = 1
			}
			subs = append(subs, sub)
		}
		opt := searchOptimization{stages: stages}
		resp := &viewpb.SearchOnViewResponse{
			LegacyResults: &internalpb.SearchResults{
				Status:       merr.Success(),
				IsAdvanced:   true,
				IsTopkReduce: true,
				SubResults:   subs,
			},
		}
		require.NoError(t, opt.merge(qviews.NewQueryNode(11), resp, false))
		require.False(t, resp.GetLegacyResults().GetIsTopkReduce(), "OOB ReqIndex and executed non-reduced stages must not set IsTopkReduce")

		// Once the reduced sub-request (n-1) has execution evidence, single pass sets IsTopkReduce=true.
		subs[len(subs)-1].SlicedNumCount = 1
		subs[len(subs)-1].SlicedOffset = 1
		require.NoError(t, opt.merge(qviews.NewQueryNode(11), resp, false))
		require.True(t, resp.GetLegacyResults().GetIsTopkReduce())

		// Unplanned stages (tuned=false, isTopkReduce=false) leave existing IsTopkReduce untouched.
		unplanned := searchOptimization{stages: make([]twoStageSearch, 2)}
		respUnplanned := &viewpb.SearchOnViewResponse{
			LegacyResults: &internalpb.SearchResults{
				Status:       merr.Success(),
				IsAdvanced:   true,
				IsTopkReduce: true,
				SubResults:   []*internalpb.SubSearchResults{{ReqIndex: 0}, {ReqIndex: 1}},
			},
		}
		require.NoError(t, unplanned.merge(qviews.NewQueryNode(11), respUnplanned, false))
		require.True(t, respUnplanned.GetLegacyResults().GetIsTopkReduce())
	})
}

func BenchmarkSearchOptimizationMergeHybridTopkReduce(b *testing.B) {
	node := qviews.NewQueryNode(11)
	for _, n := range []int{64, 1024} {
		for _, tc := range []struct {
			name     string
			hitIndex int
			want     bool
		}{
			{name: "first_hit", hitIndex: 0, want: true},
			{name: "last_hit", hitIndex: n - 1, want: true},
			{name: "no_hit", hitIndex: -1, want: false},
		} {
			b.Run(fmt.Sprintf("subreqs=%d/%s", n, tc.name), func(b *testing.B) {
				stages := make([]twoStageSearch, n)
				subs := make([]*internalpb.SubSearchResults, n)
				for i := range n {
					stages[i] = twoStageSearch{tuned: true, isTopkReduce: true}
					sub := &internalpb.SubSearchResults{ReqIndex: int64(i)}
					if i == tc.hitIndex {
						sub.SlicedNumCount = 1
						sub.SlicedOffset = 1
					}
					subs[i] = sub
				}
				opt := searchOptimization{stages: stages}
				resp := &viewpb.SearchOnViewResponse{
					LegacyResults: &internalpb.SearchResults{
						Status:       merr.Success(),
						IsAdvanced:   true,
						IsTopkReduce: true,
						SubResults:   subs,
					},
				}

				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					resp.LegacyResults.IsTopkReduce = true
					if err := opt.merge(node, resp, false); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				require.Equal(b, tc.want, resp.GetLegacyResults().GetIsTopkReduce())
			})
		}
	}
}
