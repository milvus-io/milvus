package queryclient

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	querystream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchstream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Deliberately ignore context cancellation. A join before Close deadlocks.
type closeOnlyStream struct {
	entered, closed chan struct{}
	closes          atomic.Int32
}

func (s *closeOnlyStream) Recv() (*internalpb.SearchResults, error) {
	close(s.entered)
	<-s.closed
	return nil, io.ErrClosedPipe
}

func (s *closeOnlyStream) Close() error {
	if s.closes.Add(1) == 1 {
		close(s.closed)
	}
	return nil
}

func (s *closeOnlyStream) Interrupt() (*internalpb.SearchResults, error) {
	return nil, io.ErrUnexpectedEOF
}

func TestStreamHedgePrimedOwnership(t *testing.T) {
	for _, mode := range []string{"eof", "metadata", "unconsumed"} {
		t.Run(mode, func(t *testing.T) {
			child := &fakeSearchStream{closeErr: io.ErrUnexpectedEOF}
			var s *ha.PrimedReduceStream[*internalpb.SearchResults]
			if mode == "eof" {
				s = ha.NewPrimedReduceStream[*internalpb.SearchResults](child, nil, io.EOF, nil)
				child.recv = []fakeSearchStreamRecv{{err: io.ErrUnexpectedEOF}}
				for range 2 {
					_, err := s.Recv()
					require.ErrorIs(t, err, io.EOF)
				}
			} else {
				s = ha.NewPrimedReduceStream(child, &internalpb.SearchResults{FeatureBits: 42}, nil, nil)
				if mode == "metadata" {
					chunk, err := s.Recv()
					require.NoError(t, err)
					require.EqualValues(t, 42, chunk.FeatureBits)
					_, err = s.Recv()
					require.ErrorIs(t, err, io.EOF)
				}
			}
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() { assert.ErrorIs(t, s.Close(), io.ErrUnexpectedEOF) })
			}
			wg.Wait()
			require.Equal(t, 1, child.closeCount())
			_, err := s.Recv()
			require.ErrorIs(t, err, io.ErrClosedPipe)
		})
	}
	synctest.Test(t, func(t *testing.T) {
		child := &closeOnlyStream{entered: make(chan struct{}), closed: make(chan struct{})}
		s := &ha.PrimedReduceStream[*internalpb.SearchResults]{ReduceStream: child}
		_, err := s.Interrupt()
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		go func() { _, err := s.Recv(); assert.ErrorIs(t, err, io.ErrClosedPipe) }()
		<-child.entered
		require.NoError(t, s.Close())
		synctest.Wait()
	})
}

func streamPlan(req *internalpb.SearchRequest, vc string, alternative bool) *viewpb.GetQueryPlanResponse {
	resp := retrySearchPlan(vc, 1, 11, alternative)
	resp.Groups[0].Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(req)}
	return resp
}

func TestStreamHedgeWinningPlan(t *testing.T) {
	for _, op := range []string{"search", "query", "hybrid"} {
		t.Run(op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				req := newTestSearchRequest(2)
				if op == "hybrid" {
					req = hybridStreamRequest()
				}
				resp := streamPlan(req, "p_100v0", true)
				query := &internalpb.RetrieveRequest{CollectionID: 100, Limit: 1}
				a := resp.Groups[0]
				if op == "query" {
					a.Request = &viewpb.QueryPlanGroup_LegacyRetrieveRequest{LegacyRetrieveRequest: query}
				}
				b := proto.CloneOf(a)
				a.DataVersion.StreamingVersion++
				a.Routes, b.Routes = a.Routes[:1], b.Routes[1:]
				b.Routes[0].QueryVersion = 77
				b.ExecutionSummary = &viewpb.ExecutionSummary{GlobalOptimizer: &viewpb.GlobalOptimizerExecutionSummary{Flags: 9}}
				resp.Groups = append(resp.Groups, b)
				release := make(chan struct{})
				var calls, refills atomic.Int32
				var late *fakeQueryStream
				var blockers []*closeOnlyStream
				service := &legacyServiceClient{
					queryOnViewStream: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (querystream.ReduceStream, error) {
						calls.Add(1)
						if node == qviews.NewQueryNode(11) {
							<-release
							assert.ErrorIs(t, ctx.Err(), context.Canceled)
							late = &fakeQueryStream{}
							return late, nil
						}
						return &fakeQueryStream{ctx: ctx, recv: []fakeQueryStreamRecv{{chunk: newTestQueryChunk([]int64{12})}}}, nil
					},
					searchOnViewStream: func(ctx context.Context, node qviews.WorkNode, r *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
						calls.Add(1)
						assert.True(t, r.GetExecutionOptions().GetReturnHitLocations())
						if node == qviews.NewQueryNode(11) {
							child := &closeOnlyStream{entered: make(chan struct{}), closed: make(chan struct{})}
							blockers = append(blockers, child)
							return child, nil
						}
						chunk := newTestSearchChunk(r.LegacyReq.Topk, []int64{12}, []float32{1})
						chunk.MetricType = r.LegacyReq.MetricType
						chunk.HitLocations = &internalpb.SearchHitLocations{SegmentIds: []int64{712}, SegmentOffsets: []int64{4}}
						return &fakeSearchStream{ctx: ctx, recv: []fakeSearchStreamRecv{{chunk: chunk}}}, nil
					},
					queryOnView: func(_ context.Context, node qviews.WorkNode, r *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
						refills.Add(1)
						assert.Equal(t, qviews.NewQueryNode(12), node)
						assert.EqualValues(t, 2, r.ShardId.ReplicaId)
						assert.EqualValues(t, 77, r.Version.QueryVersion)
						assert.True(t, proto.Equal(resp.Mvcc, r.Mvcc))
						return &viewpb.QueryOnViewResponse{LegacyResults: newTestQueryChunk([]int64{12})}, nil
					},
				}
				s := hedgeTestClient(t, resp, service)
				client := &legacyClient{shardClient: s, shardResolver: &legacyResolver{vchannels: []string{"p_100v0"}}}
				r := NewQueryRetryContext()
				ctx := WithQueryRetryContext(t.Context(), r)
				var plans []ShardPlan
				if op == "query" {
					result, err := client.Query(ctx, &LegacyQueryRequest{Req: query, AllowStreaming: true, ReduceStreamChunkBytes: 1})
					require.NoError(t, err)
					close(release)
					chunk, err := result.Stream.Recv()
					require.NoError(t, err)
					require.Equal(t, []int64{12}, chunk.GetIds().GetIntId().GetData())
					require.NoError(t, result.Stream.Close())
					plans = result.GetPlans()
				} else {
					result, err := client.Search(ctx, &LegacySearchRequest{Req: req, AllowStreaming: true, ReturnHitLocations: true, ReduceStreamChunkBytes: 1})
					require.NoError(t, err)
					streams := result.SubStreams
					if op == "search" {
						streams = []searchstream.ReduceStream{result.Stream}
					}
					for _, stream := range streams {
						chunk, err := stream.Recv()
						require.NoError(t, err)
						loc := chunk.GetHitLocations()
						require.Equal(t, []int64{712}, loc.GetSegmentIds())
						owner := result.Hits.reader.(*searchHitRoutes).owners[loc.SourceIndices[0]]
						require.Equal(t, qviews.NewQueryNode(12), owner.node)
						require.EqualValues(t, 77, owner.request.Version.QueryVersion)
						require.NoError(t, stream.Close())
					}
					plans = result.GetPlans()
				}
				synctest.Wait()
				if op == "query" {
					require.Equal(t, 1, late.closeCount())
				}
				for _, child := range blockers {
					require.EqualValues(t, 1, child.closes.Load())
				}
				require.Len(t, plans, 1)
				require.EqualValues(t, 2, plans[0].ShardID.ReplicaID)
				require.EqualValues(t, 77, plans[0].Version.QueryVersion)
				require.Equal(t, []qviews.WorkNode{qviews.NewQueryNode(12)}, plans[0].WorkNodes)
				require.Same(t, b.ExecutionSummary, plans[0].ExecutionSummary)
				require.EqualValues(t, 2*max(1, len(req.SubReqs)), calls.Load())
				require.False(t, r.CanClaimExecHedge(logicalShard{100, "p_100v0"}))
				_, err := client.Query(ctx, &LegacyQueryRequest{Req: query, Plans: plans})
				require.NoError(t, err)
				require.EqualValues(t, 1, refills.Load())
				// Even two blocked Hybrid sub-searches on one QN count once.
				key := routing.QNKey{CollectionID: 100, NodeID: 11}
				for i := range 2 {
					s.qnStats.RecordFailure(ctx, key, time.Now(), time.Now(), time.Second)
					require.Equal(t, i == 1, s.qnStats.Estimate(key, time.Now(), time.Second).Penalty > 0)
				}
			})
		})
	}
}

func TestStreamHedgeOverload(t *testing.T) {
	for _, mode := range []string{"fast", "both", "skipped", "cancel", "late", "open", "input"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				req := hybridStreamRequest()
				resp := streamPlan(req, "p_100v0", true)
				addAlternative(resp, 3, 13)
				addAlternative(resp, 4, 14)
				r := NewQueryRetryContext()
				ctx, cancel := context.WithCancel(WithQueryRetryContext(t.Context(), r))
				defer cancel()
				var calls [5]atomic.Int32
				late := make(chan struct{})
				service := &legacyServiceClient{searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
					id := req.ShardId.ReplicaId
					calls[id].Add(1)
					if id == 1 {
						switch mode {
						case "both", "input", "skipped":
							time.Sleep(3 * time.Millisecond)
						case "cancel":
							cancel()
							<-ctx.Done()
							return nil, ctx.Err()
						case "late":
							<-late
							return nil, viewerror.NewViewInvalidated("late")
						case "open":
							return nil, merr.ErrServiceTooManyRequests
						}
					}
					if id == 2 && mode == "input" {
						return nil, merr.ErrParameterInvalid
					}
					if id == 2 && mode != "both" {
						return &fakeSearchStream{}, nil
					}
					return &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: merr.ErrServiceTooManyRequests}}}, nil
				}}
				s := hedgeTestClient(t, resp, service)
				s.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0, 0, 6)
				if mode == "skipped" {
					s.qnStats.RecordHedge(100, time.Now(), false, time.Second)
					defer mockey.Mock((*ha.HedgeOutcomes).Allow).Return(false).Build().UnPatch()
				}
				streams, plan, err := s.SearchStreams(ctx, &ShardSearchRequest{Req: req, VChannel: "p_100v0"}, 1)
				key := logicalShard{100, "p_100v0"}
				switch mode {
				case "both":
					require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
					require.True(t, r.shards[key].overloadSwitched)
					require.Equal(t, 1, r.ShardAttempts(100, key.vchannel))
				case "cancel":
					require.ErrorIs(t, err, context.Canceled)
				case "input":
					require.ErrorIs(t, err, merr.ErrParameterInvalid)
				default:
					require.NoError(t, err)
					require.EqualValues(t, 2, plan.ShardID.ReplicaID)
					for _, stream := range streams {
						require.NoError(t, stream.Close())
					}
					if mode == "late" {
						require.True(t, r.TryBeginWholeRetry(100, nil))
						close(late)
						synctest.Wait()
						require.False(t, r.WorkerAttributedFailure())
						require.Empty(t, r.failedViews)
						require.Nil(t, r.shards[key].pendingOverload)
					} else {
						require.True(t, r.shards[key].overloadSwitched)
						require.True(t, r.CanClaimExecHedge(key))
						require.Equal(t, 2, r.ShardAttempts(100, key.vchannel))
					}
				}
				require.Zero(t, calls[3].Load())
				require.Zero(t, calls[4].Load())
			})
		})
	}
}

func TestStreamHedgeTTFB(t *testing.T) {
	for _, mode := range []string{"ordinary", "single", "primed", "hybrid1", "hybrid3", "skipped", "mixed", "failed", "closed", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				count := mockey.Mock((*ha.LatencySamples).Add).Build()
				defer count.UnPatch()
				req := newTestSearchRequest(2)
				switch mode {
				case "hybrid1", "hybrid3", "skipped", "mixed":
					req = hybridStreamRequest()
					req.SubReqs = append(req.SubReqs, proto.CloneOf(req.SubReqs[1]))
					if mode == "hybrid1" {
						req.SubReqs = req.SubReqs[:1]
					}
				}
				resp := streamPlan(req, "p_100v0", mode != "single")
				for i, sub := range resp.Groups[0].GetLegacySearchRequest().SubReqs {
					sub.Skip = mode == "skipped" || mode == "mixed" && i == 1
				}
				s := hedgeTestClient(t, resp, &legacyServiceClient{searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
					time.Sleep(time.Millisecond)
					if mode == "failed" {
						return &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: merr.ErrParameterInvalid}}}, nil
					}
					if mode == "ordinary" || mode == "primed" {
						return &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: newTestSearchChunk(2, []int64{7}, []float32{1})}}}, nil
					}
					return &fakeSearchStream{}, nil
				}})
				s.config = func() SelectionConfig {
					return SelectionConfig{HedgeEnabled: mode == "primed" || mode == "single", HedgeMinDelay: time.Second}
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				streams, _, err := s.SearchStreams(ctx, &ShardSearchRequest{Req: req, VChannel: "p_100v0"}, 1)
				require.NoError(t, err)
				if mode == "primed" || mode == "skipped" {
					require.Equal(t, 1, count.Times())
				} else {
					require.Zero(t, count.Times())
				}
				if mode == "canceled" {
					cancel()
				}
				for i, stream := range streams {
					if mode != "closed" {
						_, err = stream.Recv()
						if mode == "ordinary" || mode == "primed" {
							require.NoError(t, err)
						}
						if mode == "hybrid3" && i < 2 {
							require.Zero(t, count.Times())
						}
						_, _ = stream.Recv()
					}
					require.NoError(t, stream.Close())
				}
				if mode == "failed" || mode == "closed" || mode == "canceled" {
					require.Zero(t, count.Times())
					return
				}
				require.Equal(t, 1, count.Times())
				latency, ok := s.qnStats.P99(100, time.Now())
				require.True(t, ok)
				if mode != "skipped" {
					require.GreaterOrEqual(t, latency, time.Millisecond)
				}
			})
		})
	}
}

func TestStreamHedgePendingStages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracker := &pendingQNTracker{}
		ctx := t.Context()
		child := &closeOnlyStream{entered: make(chan struct{}), closed: make(chan struct{})}
		client := newTestShard(1, nil, &legacyServiceClient{searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
			assert.Contains(t, tracker.PendingNodeIDs(), int64(11))
			return child, nil
		}})
		defer client.Close()
		stream, err := client.dispatch(dispatchOptions{pending: tracker}).SearchOnViewStream(ctx, qviews.NewQueryNode(11), &viewpb.SearchOnViewRequest{})
		require.NoError(t, err)
		require.Empty(t, tracker.PendingNodeIDs())
		go func() { _, _ = stream.Recv() }()
		<-child.entered
		require.Contains(t, tracker.PendingNodeIDs(), int64(11))
		require.NoError(t, stream.Close())
		require.Empty(t, tracker.PendingNodeIDs())
		synctest.Wait()
		est := client.qnStats.Estimate(routing.QNKey{CollectionID: 0, NodeID: 11}, time.Now(), time.Second)
		require.False(t, est.Known)
		require.Zero(t, est.Inflight)
	})
}

func TestStreamHedgeSNOpenBarrier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := newTestSearchRequest(1)
		resp := streamPlan(req, "p_100v0", true)
		a := resp.Groups[0].Routes[0]
		a.WorkNodes = append(a.WorkNodes, &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}})
		s := hedgeTestClient(t, resp, &legacyServiceClient{searchOnViewStream: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
			if node.NodeType() == qviews.NodeTypeStreamingNode {
				time.Sleep(120 * time.Millisecond)
			} else {
				time.Sleep(2 * time.Millisecond)
			}
			return &fakeSearchStream{}, nil
		}})
		s.config = func() SelectionConfig { return SelectionConfig{HedgeEnabled: true, HedgeMinDelay: time.Second} }
		streams, plan, err := s.SearchStreams(t.Context(), &ShardSearchRequest{Req: req, VChannel: "p_100v0"}, 128)
		require.NoError(t, err)
		require.EqualValues(t, 1, plan.ShardID.ReplicaID)
		for _, stream := range streams {
			require.NoError(t, stream.Close())
		}
		synctest.Wait()
		est := s.qnStats.Estimate(routing.QNKey{CollectionID: 100, NodeID: 11}, time.Now(), time.Second)
		require.True(t, est.Known)
		require.Equal(t, 2*time.Millisecond, est.Mean)
	})
	synctest.Test(t, func(t *testing.T) {
		req := newTestSearchRequest(1)
		resp := streamPlan(req, "p_100v0", true)
		a := resp.Groups[0].Routes[0]
		a.WorkNodes = append(a.WorkNodes, &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}})
		s := hedgeTestClient(t, resp, &legacyServiceClient{searchOnViewStream: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
			if node.NodeType() == qviews.NodeTypeStreamingNode {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &fakeSearchStream{}, nil
		}})
		streams, plan, err := s.SearchStreams(t.Context(), &ShardSearchRequest{Req: req, VChannel: "p_100v0"}, 128)
		require.NoError(t, err)
		require.EqualValues(t, 2, plan.ShardID.ReplicaID)
		require.NoError(t, streams[0].Close())
		synctest.Wait()
		key := routing.QNKey{CollectionID: 100, NodeID: 11}
		for range 2 {
			s.qnStats.RecordFailure(t.Context(), key, time.Now(), time.Now(), time.Second)
		}
		est := s.qnStats.Estimate(key, time.Now(), time.Second)
		require.Zero(t, est.Penalty)
		require.False(t, est.Known)
		require.Zero(t, est.Inflight)
	})
}

func TestStreamHedgeFilterOnlyFailure(t *testing.T) {
	original := workerDispatcher.SearchOnView
	defer mockey.Mock(workerDispatcher.SearchOnView).Origin(&original).To(func(d workerDispatcher, ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		assert.True(t, d.opts.clonePayload)
		assert.NotNil(t, d.opts.gate)
		return original(d, ctx, node, req)
	}).Build().UnPatch()
	enableTwoStageSearch(t)
	plan := twoStageResponse(t, qviews.ShardID{VChannel: "p_100v0", ReplicaID: 1})
	plan.WorkNodes = plan.WorkNodes[:1]
	req := plan.GetLegacySearchRequest()
	req.Nq, req.MetricType = 1, "IP"
	resp := testResponse(plan)
	addAlternative(resp, 2, 12)
	r := NewQueryRetryContext()
	s := hedgeTestClient(t, resp, &legacyServiceClient{searchOnView: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		assert.True(t, req.GetExecutionOptions().GetEnableExprCache())
		assert.True(t, req.GetExecutionOptions().GetFilterOnly())
		assert.False(t, r.WorkerAttributedFailure())
		return nil, merr.ErrParameterInvalid
	}})
	s.config = func() SelectionConfig { return SelectionConfig{HedgeEnabled: true, HedgeMinDelay: time.Second} }
	_, _, err := s.SearchStreams(WithQueryRetryContext(t.Context(), r), &ShardSearchRequest{Req: req, VChannel: "p_100v0"}, 128)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.True(t, r.WorkerAttributedFailure())
}

// Force an opener to return valid streams even after cancellation, as a
// transport can do between successful setup and transferring its handles.
func TestStreamHedgeLateOpenOrQueued(t *testing.T) {
	for _, mode := range []string{"late open", "both queued", "cancel queued", "blocked receive"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var branches [2]streamBranch[*internalpb.SearchResults]
				var children [2]*fakeSearchStream
				var streams [2]context.Context
				release := make(chan struct{})
				done := make(chan error, 2)
				blocked := &closeOnlyStream{entered: make(chan struct{}), closed: make(chan struct{})}
				for i := range branches {
					b := &branches[i]
					plan, cancelPlan := context.WithCancel(t.Context())
					defer cancelPlan()
					stream, cancelStream := context.WithCancel(t.Context())
					defer cancelStream()
					streams[i] = stream
					b.planCancel, b.streamCancel = cancelPlan, cancelStream
					children[i] = &fakeSearchStream{}
					go func() {
						_, err := b.prime(t.Context(), plan, streams[i], nil, func(_ context.Context, ctx context.Context, _ *plannedShard, register func(context.CancelFunc)) ([]*workerGroup[*internalpb.SearchResults], error) {
							assert.Nil(t, register)
							var child searchstream.ReduceStream = children[i]
							if i == 1 {
								if mode == "late open" {
									<-release
								}
								if mode == "blocked receive" {
									child = blocked
								}
							}
							group := &workerGroup[*internalpb.SearchResults]{
								arbitratedStream: &arbitratedStream[*internalpb.SearchResults]{ReduceStream: child, ctx: ctx, failures: &reducerFailures{}},
								cancel:           func() {},
							}
							return []*workerGroup[*internalpb.SearchResults]{group}, nil
						})
						done <- err
					}()
				}
				synctest.Wait()
				if mode == "both queued" || mode == "cancel queued" {
					require.Len(t, done, 2)
				} else {
					require.Len(t, done, 1)
				}
				execCtx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if mode == "cancel queued" {
					cancel()
				}
				winner, err := branches[0].claim(execCtx)
				if mode == "cancel queued" {
					require.ErrorIs(t, err, context.Canceled)
					require.Nil(t, winner)
				} else {
					require.NoError(t, err)
					cancel()
				}
				for i := range branches {
					branches[i].discard()
					branches[i].discard()
				}
				close(release)
				synctest.Wait()
				require.Len(t, done, 2)
				if mode != "cancel queued" {
					require.NoError(t, streams[0].Err())
					require.Zero(t, children[0].closeCount())
					require.NoError(t, winner[0].Close())
					branches[0].streamCancel()
				}
				require.Equal(t, 1, children[0].closeCount())
				require.ErrorIs(t, streams[1].Err(), context.Canceled)
				if mode == "blocked receive" {
					require.EqualValues(t, 1, blocked.closes.Load())
				} else {
					require.Equal(t, 1, children[1].closeCount())
				}
			})
		})
	}
}

func TestStreamHedgeCanceledBeforeClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		setup, cancel := context.WithCancel(t.Context())
		defer cancel()
		// The coordinator has selected the alternate but has not handed out
		// its primed stream. Setup cancellation must release both branches.
		defer mockey.Mock((*shardExecutor).recordOvertaken).To(func(*shardExecutor, context.Context, int64, *pendingQNTracker, time.Time, time.Duration) {
			cancel()
		}).Build().UnPatch()
		req := newTestSearchRequest(1)
		primary := &closeOnlyStream{entered: make(chan struct{}), closed: make(chan struct{})}
		winner := &fakeSearchStream{}
		s := hedgeTestClient(t, streamPlan(req, "p_100v0", true), &legacyServiceClient{
			searchOnViewStream: func(_ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
				if node == qviews.NewQueryNode(11) {
					return primary, nil
				}
				return winner, nil
			},
		})
		streams, plan, err := s.SearchStreams(t.Context(), &ShardSearchRequest{Req: req, VChannel: "p_100v0", setupCtx: setup}, 128)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, streams)
		require.Nil(t, plan)
		synctest.Wait()
		require.EqualValues(t, 1, primary.closes.Load())
		require.Equal(t, 1, winner.closeCount())
	})
}

func TestStreamHedgeSetupCanceledDuringPrime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := hybridStreamRequest()
		setup, cancel := context.WithCancel(t.Context())
		var children [2]*closeOnlyStream
		for i := range children {
			children[i] = &closeOnlyStream{entered: make(chan struct{}), closed: make(chan struct{})}
		}
		s := hedgeTestClient(t, streamPlan(req, "p_100v0", true), &legacyServiceClient{searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, r *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
			return children[r.LegacyReq.FieldId-101], nil
		}})
		go func() {
			for _, child := range children {
				<-child.entered
			}
			cancel()
		}()
		streams, plan, err := s.SearchStreams(t.Context(), &ShardSearchRequest{Req: req, VChannel: "p_100v0", setupCtx: setup}, 1)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, streams)
		require.Nil(t, plan)
		synctest.Wait()
		for _, child := range children {
			require.EqualValues(t, 1, child.closes.Load())
		}
		_, ok := s.qnStats.P99(100, time.Now())
		require.False(t, ok)
	})
}
