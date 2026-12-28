package handler

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/lbstats"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSNObservePinnedRPCs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &snStatsStore{}
		routes := queryTestRoutes()
		check := func(ctx context.Context, id int64) {
			got, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.Equal(t, id, got)
			require.Equal(t, 1, s.estimate("p0", id, time.Now(), snTestDecay).inflight)
			time.Sleep(3 * time.Millisecond)
		}
		plan := &fakeQueryPlanServiceClient{
			getQueryPlan: func(ctx context.Context, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
				check(ctx, 1)
				return &viewpb.GetQueryPlanResponse{}, nil
			},
			getMVCCTimestamp: func(ctx context.Context, _ *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
				check(ctx, 1)
				return &viewpb.GetMVCCTimestampResponse{}, nil
			},
		}
		hits := 0
		view := &fakeViewQueryServiceClient{readHitsOnView: func(ctx context.Context, _ *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
			check(ctx, 2)
			hits++
			if hits == 1 {
				return nil, merr.ErrServiceTooManyRequests
			}
			return &viewpb.ReadHitsOnViewResponse{}, nil
		}}
		owner := newTestHandlerClient(plan, view, nil)
		owner.watcher = fakeAssignmentWatcher{replicas: routes, assignment: &routes[0]}
		client := owner.QueryViewClient().(*queryViewClient)
		client.stats = s
		client.config = func() snSelectionConfig { return snSelectionConfig{LatencyWeighted: true} }
		req := &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Strong}}
		for _, ctx := range []context.Context{t.Context(), contextutil.WithFailFastQueryPlan(t.Context())} {
			_, err := client.GetQueryPlan(ctx, "p0_1v0", req)
			require.NoError(t, err)
		}
		_, err := client.GetMVCCTimestamp(t.Context(), qviews.ShardID{VChannel: "p0_1v0"}, &viewpb.GetMVCCTimestampRequest{})
		require.NoError(t, err)
		writer := s.estimate("p0", 1, time.Now(), snTestDecay)
		require.True(t, writer.known)
		require.Zero(t, writer.inflight)
		require.Zero(t, writer.penalty)
		// Converting the floating-point decayed mean back to nanoseconds truncates.
		require.InDelta(t, 3*time.Millisecond, writer.mean, 1)
		ctx := contextutil.WithQueryWALReplica(t.Context(), &routes[1])
		_, err = client.ReadHitsOnView(ctx, routes[1].Channel, &viewpb.ReadHitsOnViewRequest{})
		require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
		require.Equal(t, 1, hits)
		require.Equal(t, snEstimate{}, s.estimate("p0", 2, time.Now(), snTestDecay))
		_, err = client.ReadHitsOnView(ctx, routes[1].Channel, &viewpb.ReadHitsOnViewRequest{})
		require.NoError(t, err)
		require.Equal(t, 2, hits)
		est := s.estimate("p0", 2, time.Now(), snTestDecay)
		require.Zero(t, est.inflight)
		require.Equal(t, 3*time.Millisecond, est.mean)
		_, ok := s.P99("p0", time.Now())
		require.False(t, ok)
	})
}

func TestSNObserveFirstWALChunk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &snStatsStore{}
		chunk := &internalpb.SearchResults{NumQueries: 7}
		owner := newTestHandlerClient(nil, &fakeViewQueryServiceClient{searchOnViewStream: func(ctx context.Context) (viewpb.ViewQueryService_SearchOnViewStreamClient, error) {
			time.Sleep(2 * time.Millisecond)
			return &fakeSearchOnViewClientStream{ctx: ctx}, nil
		}}, nil)
		client := owner.QueryViewClient().(*queryViewClient)
		client.stats = s
		defer mockey.Mock((*fakeSearchOnViewClientStream).Recv).To(func(*fakeSearchOnViewClientStream) (*viewpb.SearchOnViewStreamResponse, error) {
			require.Equal(t, 1, s.estimate("p0", 101, time.Now(), snTestDecay).inflight)
			time.Sleep(8 * time.Millisecond)
			return &viewpb.SearchOnViewStreamResponse{Payload: &viewpb.SearchOnViewStreamResponse_Chunk{Chunk: chunk}}, nil
		}).Build().UnPatch()
		stream, err := client.SearchOnViewStream(t.Context(), types.PChannelInfo{Name: "p0"}, &viewpb.SearchOnViewRequest{})
		require.NoError(t, err)
		defer stream.Close()
		require.Equal(t, snEstimate{known: true, mean: 10 * time.Millisecond}, s.estimate("p0", 101, time.Now(), snTestDecay))
		time.Sleep(time.Second)
		got, err := stream.Recv()
		require.NoError(t, err)
		require.Same(t, chunk, got)
		require.Equal(t, 10*time.Millisecond, s.estimate("p0", 101, time.Now(), snTestDecay).mean)
	})
}

func TestSNRetryBudgetOnceAcrossWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		budget := lbstats.NewRetryBudgetWithParams(time.Now(), 1, 0, 4)
		for range 4 {
			require.True(t, budget.TryConsume(time.Now()))
		}
		calls := 0
		owner := newTestHandlerClient(&fakeQueryPlanServiceClient{getQueryPlan: func(context.Context, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			calls++
			time.Sleep(time.Millisecond)
			if calls < 3 {
				return nil, status.Error(codes.Unavailable, "unavailable")
			}
			return &viewpb.GetQueryPlanResponse{}, nil
		}}, nil, nil)
		defer mockey.Mock(fakeAssignmentWatcher.WatchRevision).To(func(_ fakeAssignmentWatcher, ctx context.Context, _ uint64) error {
			<-ctx.Done()
			return ctx.Err()
		}).Build().UnPatch()
		client := owner.QueryViewClient().(*queryViewClient)
		client.stats = &snStatsStore{}
		client.retryBudget = budget
		start := time.Now()
		_, err := client.planOnReplica(t.Context(), "p0", &viewpb.GetQueryPlanRequest{})
		require.NoError(t, err)
		require.Equal(t, 3, calls)
		require.True(t, budget.TryConsume(time.Now()))
		require.False(t, budget.TryConsume(time.Now()))
		require.Equal(t, time.Millisecond, client.stats.estimate("p0", 101, time.Now(), snTestDecay).mean)
		p99, ok := client.stats.P99("p0", time.Now())
		require.True(t, ok)
		require.Equal(t, time.Since(start), p99)
		require.Greater(t, p99, 100*time.Millisecond)
	})
}

func TestSNRetryBudgetFailover(t *testing.T) {
	lag := viewerror.NewViewNotFound("behind")
	busy := merr.ErrServiceTooManyRequests
	for _, phase := range []string{"plan", "execute"} {
		for _, tc := range []struct {
			name     string
			order    []int64
			failures []error
			credit   float64
			want     []int64
			wantErr  error
		}{
			{"empty", []int64{1, 2, 3}, []error{busy}, 0, []int64{1}, busy},
			{"one deposit", []int64{1, 2, 3}, []error{busy, busy}, 1, []int64{1, 2}, busy},
			{"last replica", []int64{1}, []error{busy}, 1, []int64{1}, busy},
			{"funded", []int64{2, 1}, []error{busy}, 1, []int64{2, 1}, nil},
			{"lag fallback", []int64{2, 1}, []error{lag}, 0, []int64{2, 1}, nil},
			{"lag before overload", []int64{2, 1, 3}, []error{lag, busy}, 0, []int64{2, 1}, lag},
			{"lag fallback after overload", []int64{2, 3, 1}, []error{lag, busy}, 0, []int64{2, 3, 1}, nil},
			{"skip unfunded follower", []int64{2, 3, 4, 1}, []error{lag, busy}, 0, []int64{2, 3, 1}, nil},
			{"writer first", []int64{2, 3, 1}, nil, 0, []int64{1}, nil},
		} {
			writerFirst := tc.name == "writer first"
			if writerFirst && phase == "execute" {
				continue
			}
			t.Run(phase+"/"+tc.name, func(t *testing.T) {
				all := queryTestRoutes()
				extra := all[1]
				extra.Node.ServerID = 4
				extra.Channel.WALReplicaID = 14
				all = append(all, extra)
				var routes []types.PChannelInfoAssigned
				for _, id := range tc.order {
					routes = append(routes, all[id-1])
				}
				ctx := t.Context()
				if writerFirst {
					ctx = contextutil.WithWriterFirstQueryPlan(ctx, &all[1])
				}
				var attempts []int64
				call := func(ctx context.Context) error {
					id, _ := contextutil.GetPickServerID(ctx)
					attempts = append(attempts, id)
					if i := len(attempts) - 1; i < len(tc.failures) {
						return tc.failures[i]
					}
					return nil
				}
				owner := newTestHandlerClient(&fakeQueryPlanServiceClient{getQueryPlan: func(ctx context.Context, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					return &viewpb.GetQueryPlanResponse{}, call(ctx)
				}}, &fakeViewQueryServiceClient{queryOnView: func(ctx context.Context, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
					return &viewpb.QueryOnViewResponse{}, call(ctx)
				}}, nil)
				owner.watcher = fakeAssignmentWatcher{replicas: routes}
				client := owner.QueryViewClient().(*queryViewClient)
				client.stats = &snStatsStore{}
				client.retryBudget = lbstats.NewRetryBudgetWithParams(time.Now(), tc.credit, 0, 2)
				for range 2 {
					require.True(t, client.retryBudget.TryConsume(time.Now()))
				}
				var err error
				if phase == "plan" {
					_, err = client.planOnReplica(ctx, "p0", &viewpb.GetQueryPlanRequest{})
				} else {
					_, err = client.QueryOnView(ctx, routes[0].Channel, &viewpb.QueryOnViewRequest{})
				}
				require.Equal(t, tc.want, attempts)
				require.ErrorIs(t, err, tc.wantErr)
				require.Equal(t, tc.wantErr == busy, contextutil.IsWALGroupOverload(err))
				require.Equal(t, tc.name == "last replica", client.retryBudget.TryConsume(time.Now()))
				_, ok := client.stats.P99("p0", time.Now())
				require.Equal(t, phase == "plan" && err == nil, ok)
			})
		}
	}
}
