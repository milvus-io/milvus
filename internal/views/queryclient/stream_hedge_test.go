package queryclient

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestStreamHedgeWaitsForVchannelDemand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channels := []string{"a", "b", "slow"}
		planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			id := int64(1 + len(req.GetRoutingConstraints().GetExcludedReplicaIds()))
			plan := legacyQueryPlan(qviews.ShardID{VChannel: vc, ReplicaID: id}, qviews.NewQueryNode(id))
			resp := &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}
			if vc != "slow" {
				resp.RoutingHints = &viewpb.QueryRoutingHints{HasAlternativeReplica: true}
			}
			return resp, nil
		}}
		client := newLegacyClient(ViewQueryClientConfig{HedgingConfig: testHedging}, planner, &legacyServiceClient{}, nil).shardClient
		defer client.Close()
		params := make([]*shardExecParams, len(channels))
		opens := make([]atomic.Int64, len(channels))
		sent := hedgeCount("sent")
		const setup = 250 * time.Millisecond
		streams, _, _, err := openVchannelStreams(t.Context(), len(channels),
			func(ctx context.Context, register func(context.CancelFunc), i int) (queryreducestream.ReduceStream, *ShardPlan, error) {
				params[i] = planTestQuery().params()
				params[i].hedgeOp = "query_stream"
				group, plan, err := streamShard(t.Context(), ctx, register, client, channels[i], params[i],
					func(_ context.Context, ctx context.Context, _ *plannedShard) ([]queryreducestream.ReduceStream, error) {
						opens[i].Add(1)
						if channels[i] == "slow" {
							time.Sleep(4 * time.Second)
						} else {
							time.Sleep(setup)
						}
						return []queryreducestream.ReduceStream{&fakeQueryStream{ctx: ctx}}, nil
					})
				if err != nil {
					return nil, nil, err
				}
				return group[0], plan, nil
			}, func(s queryreducestream.ReduceStream) { closeStream(t.Context(), s) })
		require.NoError(t, err)
		for i, stream := range streams {
			_, err := stream.Recv()
			require.ErrorIs(t, err, io.EOF)
			require.NoError(t, stream.Close())
			require.EqualValues(t, 1, opens[i].Load())
			require.False(t, params[i].retryState.extraUsed)
			if channels[i] != "slow" {
				key := hedgeKey{channel: channels[i], op: "query_stream", consistency: params[i].consistencyLevel}
				require.Equal(t, setup, client.hedging.delay(key, 0))
			}
		}
		require.Equal(t, sent, hedgeCount("sent"))
	})
}

func TestStreamHedgeResumesRemainingDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const setup = 250 * time.Millisecond
		svc := &legacyServiceClient{queryOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
			if req.ShardId.ReplicaId == 1 {
				time.Sleep(setup)
				return &blockingRetryTestStream{ctx: ctx, entered: make(chan struct{})}, nil
			}
			return &fakeQueryStream{ctx: ctx}, nil
		}}
		client, plans := hedgingClient(t, svc, true)
		stream, _, err := client.QueryStream(t.Context(), planTestQuery(), 128)
		require.NoError(t, err)
		time.Sleep(4 * time.Second)
		require.EqualValues(t, 1, plans.Load())
		start := time.Now()
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, testHedging().MinDelay-setup, time.Since(start))
		require.EqualValues(t, 2, plans.Load())
		require.NoError(t, stream.Close())
	})
}

func TestStreamHedgeFirstOutput(t *testing.T) {
	for _, query := range []bool{true, false} {
		for _, scenario := range []string{"slow-recv", "slow-open", "empty", "primary", "close", "setup-refusal", "recv-refusal", "single-setup-refusal"} {
			t.Run(fmt.Sprintf("query=%t/%s", query, scenario), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					entered := make(chan struct{})
					var primary context.Context
					single := scenario == "single-setup-refusal"
					beforeOpen := func(ctx context.Context, id int64) error {
						if id != 1 {
							return nil
						}
						primary = ctx
						switch scenario {
						case "slow-open":
							<-ctx.Done()
							return ctx.Err()
						case "setup-refusal", "single-setup-refusal":
							return merr.ErrServiceTooManyRequests
						}
						return nil
					}
					svc := &legacyServiceClient{
						queryOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
							id := req.ShardId.ReplicaId
							if err := beforeOpen(ctx, id); err != nil {
								return nil, err
							}
							if id == 1 {
								switch scenario {
								case "primary":
								case "close":
									return &fakeQueryStream{ctx: ctx}, nil
								case "recv-refusal":
									return &fakeQueryStream{ctx: ctx, recv: []fakeQueryStreamRecv{{err: merr.ErrServiceTooManyRequests}}}, nil
								default:
									return &blockingRetryTestStream{ctx: ctx, entered: entered}, nil
								}
							}
							if scenario == "empty" {
								return &fakeQueryStream{ctx: ctx}, nil
							}
							return &fakeQueryStream{ctx: ctx, recv: []fakeQueryStreamRecv{
								// The last PK remains pending until the next input or EOF confirms it.
								{chunk: newTestQueryChunk([]int64{id, id + 2, id + 4, id + 6})},
								{err: merr.ErrServiceTooManyRequests},
							}}, nil
						},
						searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
							id := req.ShardId.ReplicaId
							if err := beforeOpen(ctx, id); err != nil {
								return nil, err
							}
							if id == 1 {
								switch scenario {
								case "primary":
								case "close":
									return &fakeSearchStream{ctx: ctx}, nil
								case "recv-refusal":
									return &fakeSearchStream{ctx: ctx, recv: []fakeSearchStreamRecv{{err: merr.ErrServiceTooManyRequests}}}, nil
								default:
									return &blockingHybridSearchStream{ctx: ctx, entered: entered}, nil
								}
							}
							if scenario == "empty" {
								return &fakeSearchStream{ctx: ctx}, nil
							}
							return &fakeSearchStream{ctx: ctx, recv: []fakeSearchStreamRecv{
								{chunk: newTestSearchChunk(6, []int64{id, id + 2, id + 4}, []float32{1, .9, .8})},
								{err: merr.ErrServiceTooManyRequests},
							}}, nil
						},
					}
					client, plans := hedgingClient(t, svc, !single)
					var plan *ShardPlan
					var err error
					var recv func() ([]int64, error)
					var stream interface{ Close() error }
					if query {
						var child queryreducestream.ReduceStream
						child, plan, err = client.QueryStream(t.Context(), &ShardQueryRequest{VChannel: "a", Req: &internalpb.RetrieveRequest{Limit: 6}}, 1)
						stream = child
						recv = func() ([]int64, error) {
							chunk, err := child.Recv()
							return chunk.GetIds().GetIntId().GetData(), err
						}
					} else {
						var children []searchreducestream.ReduceStream
						children, plan, err = client.SearchStreams(t.Context(), &ShardSearchRequest{VChannel: "a", Req: newTestSearchRequest(6)}, 1)
						if err == nil {
							stream = children[0]
							recv = func() ([]int64, error) {
								chunk, err := children[0].Recv()
								return chunk.GetResultData().GetIds().GetIntId().GetData(), err
							}
						}
					}
					if single {
						require.True(t, isOverloadErr(err))
						require.EqualValues(t, 1, plans.Load())
						return
					}
					require.NoError(t, err)
					select {
					case <-entered:
						t.Fatal("setup consumed a chunk")
					default:
					}
					if scenario == "close" {
						require.NoError(t, stream.Close())
						require.ErrorIs(t, primary.Err(), context.Canceled)
						require.EqualValues(t, 1, plans.Load())
						return
					}
					ids, err := recv()
					if scenario == "empty" {
						require.ErrorIs(t, err, io.EOF)
					} else {
						require.NoError(t, err)
						winner := int64(2)
						if scenario == "primary" {
							winner = 1
						}
						require.Equal(t, []int64{winner}, ids)
						time.Sleep(3 * time.Second)
						// Continue directly on the winner; a late overload may
						// not switch replicas even when the budget is unused.
						for i := 0; i < 4 && err == nil; i++ {
							var more []int64
							more, err = recv()
							ids = append(ids, more...)
						}
						require.True(t, isOverloadErr(err), "%v", err)
						require.Equal(t, []int64{winner, winner + 2, winner + 4}, ids)
					}
					if scenario == "primary" {
						require.EqualValues(t, 1, plans.Load())
						require.NoError(t, primary.Err())
					} else {
						require.EqualValues(t, 2, plans.Load())
						require.ErrorIs(t, primary.Err(), context.Canceled)
					}
					require.NoError(t, stream.Close())
					require.Equal(t, plans.Load(), plan.ShardID.ReplicaID)
					require.Equal(t, plans.Load(), plan.Version.QueryVersion)
				})
			})
		}
	}
}

func TestStreamHedgeCloseWhileReceiving(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := &legacyServiceClient{queryOnViewStream: func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
			return &blockingRetryTestStream{ctx: ctx, entered: make(chan struct{})}, nil
		}}
		client, plans := hedgingClient(t, svc, true)
		stream, _, err := client.QueryStream(t.Context(), &ShardQueryRequest{VChannel: "a", Req: &internalpb.RetrieveRequest{Limit: 1}}, 1)
		require.NoError(t, err)
		_, err = stream.Interrupt()
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		done := make(chan error, 1)
		go func() { _, err := stream.Recv(); done <- err }()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.EqualValues(t, 2, plans.Load())
		require.NoError(t, stream.Close())
		require.ErrorIs(t, <-done, context.Canceled)
	})
}
