package wal

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSNObservePinnedRPCs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSNStatsStore()
		routes := queryTestRoutes()
		check := func(ctx context.Context, id int64) {
			got, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.Equal(t, id, got)
			require.Equal(t, 1, s.estimate("p0", id, time.Now(), snTestDecay).Inflight)
			time.Sleep(3 * time.Millisecond)
		}
		plan := &snPlanFixture{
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
		view := &snViewFixture{readHitsOnView: func(ctx context.Context, _ *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
			check(ctx, 2)
			hits++
			if hits == 1 {
				return nil, merr.ErrServiceTooManyRequests
			}
			return &viewpb.ReadHitsOnViewResponse{}, nil
		}}
		owner := newSNFixture(plan, view)
		owner.watcher = snRoutes{replicas: routes, assignment: &routes[0]}
		client := NewRouter(owner, nil)
		client.stats = s
		client.config = func() ha.SelectionConfig { return ha.SelectionConfig{LatencyWeighted: true} }
		req := &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Strong}}
		for _, fast := range []bool{false, true} {
			_, _, err := client.GetQueryPlan(t.Context(), "p0_1v0", req, PlanOptions{FailFast: fast})
			require.NoError(t, err)
		}
		_, err := client.GetMVCCTimestamp(t.Context(), qviews.ShardID{VChannel: "p0_1v0"}, &viewpb.GetMVCCTimestampRequest{})
		require.NoError(t, err)
		writer := s.estimate("p0", 1, time.Now(), snTestDecay)
		require.True(t, writer.Known)
		require.Zero(t, writer.Inflight)
		require.Zero(t, writer.Penalty)
		// Converting the floating-point decayed mean back to nanoseconds truncates.
		require.InDelta(t, 3*time.Millisecond, writer.Mean, 1)
		ctx := t.Context()
		_, err = client.ReadHitsOnView(ctx, snTestTarget(&routes[1]), &viewpb.ReadHitsOnViewRequest{})
		require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
		require.Equal(t, 1, hits)
		require.Equal(t, ha.NodeEstimate{}, s.estimate("p0", 2, time.Now(), snTestDecay))
		_, err = client.ReadHitsOnView(ctx, snTestTarget(&routes[1]), &viewpb.ReadHitsOnViewRequest{})
		require.NoError(t, err)
		require.Equal(t, 2, hits)
		// A replacement on the same node cannot serve the original offsets.
		original := routes[1]
		routes[1].Channel.WALReplicaID++
		_, err = client.ReadHitsOnView(ctx, snTestTarget(&original), &viewpb.ReadHitsOnViewRequest{})
		require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
		require.Equal(t, 2, hits)
		est := s.estimate("p0", 2, time.Now(), snTestDecay)
		require.Zero(t, est.Inflight)
		require.Equal(t, 3*time.Millisecond, est.Mean)
		_, ok := s.P99("p0", time.Now())
		require.False(t, ok)
	})
}

func TestSNObserveFirstWALChunk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSNStatsStore()
		chunk := &internalpb.SearchResults{NumQueries: 7}
		owner := newSNFixture(nil, &snViewFixture{searchOnViewStream: func(ctx context.Context) (reduce.ReduceStream[*internalpb.SearchResults], error) {
			time.Sleep(2 * time.Millisecond)
			return &fakeSearchStream{}, nil
		}})
		client := NewRouter(owner, nil)
		client.stats = s
		defer mockey.Mock((*fakeSearchStream).Recv).To(func(*fakeSearchStream) (*internalpb.SearchResults, error) {
			require.Equal(t, 1, s.estimate("p0", 101, time.Now(), snTestDecay).Inflight)
			time.Sleep(8 * time.Millisecond)
			return chunk, nil
		}).Build().UnPatch()
		stream, err := client.SearchOnViewStream(t.Context(), snTestTarget(nil), &viewpb.SearchOnViewRequest{})
		require.NoError(t, err)
		defer stream.Close()
		require.Equal(t, ha.NodeEstimate{Known: true, Mean: 10 * time.Millisecond}, s.estimate("p0", 101, time.Now(), snTestDecay))
		time.Sleep(time.Second)
		got, err := stream.Recv()
		require.NoError(t, err)
		require.Same(t, chunk, got)
		require.Equal(t, 10*time.Millisecond, s.estimate("p0", 101, time.Now(), snTestDecay).Mean)
	})
}

func TestWaitChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		wal, avail := make(chan struct{}), make(chan struct{})
		close(wal)
		require.NoError(t, waitChange(t.Context(), wal, avail, time.Second))
		close(avail)
		require.NoError(t, waitChange(t.Context(), nil, avail, time.Second))
		require.Equal(t, start, time.Now())

		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(time.Millisecond, cancel)
		require.ErrorIs(t, waitChange(ctx, nil, nil, time.Second), context.Canceled)
		require.Equal(t, time.Millisecond, time.Since(start))
		require.NoError(t, waitChange(t.Context(), nil, nil, time.Second))
		require.Equal(t, time.Second+time.Millisecond, time.Since(start))
	})
}

func TestSNRetryBudgetOnceAcrossWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		budget := ha.NewRetryBudgetWithParams(time.Now(), 1, 0, 4)
		for range 4 {
			require.True(t, budget.TryConsume(time.Now()))
		}
		calls := 0
		owner := newSNFixture(&snPlanFixture{getQueryPlan: func(context.Context, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			calls++
			time.Sleep(time.Millisecond)
			if calls < 3 {
				return nil, status.Error(codes.Unavailable, "unavailable")
			}
			return &viewpb.GetQueryPlanResponse{}, nil
		}}, nil)
		client := NewRouter(owner, nil)
		client.stats = newSNStatsStore()
		client.retryBudget = budget
		start := time.Now()
		_, _, err := client.planOnReplica(t.Context(), "p0", &viewpb.GetQueryPlanRequest{}, PlanOptions{})
		require.NoError(t, err)
		require.Equal(t, 3, calls)
		require.True(t, budget.TryConsume(time.Now()))
		require.False(t, budget.TryConsume(time.Now()))
		require.Equal(t, time.Millisecond, client.stats.estimate("p0", 101, time.Now(), snTestDecay).Mean)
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
				var opts PlanOptions
				if writerFirst {
					opts = PlanOptions{WriterFirst: true, FailFast: true, PreviousReplica: &all[1]}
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
				owner := newSNFixture(&snPlanFixture{getQueryPlan: func(ctx context.Context, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					return &viewpb.GetQueryPlanResponse{}, call(ctx)
				}}, &snViewFixture{queryOnView: func(ctx context.Context, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
					return &viewpb.QueryOnViewResponse{}, call(ctx)
				}})
				owner.watcher = snRoutes{replicas: routes}
				client := NewRouter(owner, nil)
				client.stats = newSNStatsStore()
				client.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), tc.credit, 0, 2)
				for range 2 {
					require.True(t, client.retryBudget.TryConsume(time.Now()))
				}
				var err error
				if phase == "plan" {
					_, _, err = client.planOnReplica(ctx, "p0", &viewpb.GetQueryPlanRequest{}, opts)
				} else {
					_, err = client.QueryOnView(ctx, snTestTarget(nil), &viewpb.QueryOnViewRequest{})
				}
				require.Equal(t, tc.want, attempts)
				require.ErrorIs(t, err, tc.wantErr)
				require.Equal(t, tc.wantErr == busy, IsGroupOverload(err))
				require.Equal(t, tc.name == "last replica", client.retryBudget.TryConsume(time.Now()))
				_, ok := client.stats.P99("p0", time.Now())
				require.Equal(t, phase == "plan" && err == nil, ok)
			})
		}
	}
}

func TestPlanViewInvalidated(t *testing.T) {
	invalid := viewerror.NewViewInvalidated("retired")
	busy := merr.ErrServiceTooManyRequests
	for _, tc := range []struct {
		name            string
		order, want     []int64
		second, wantErr error
	}{
		{"RO then writer", []int64{2, 1}, []int64{2, 1}, nil, nil},
		{"RO then overloaded writer", []int64{2, 1}, []int64{2, 1}, busy, invalid},
		{"RO then overloaded RO then writer", []int64{2, 3, 1}, []int64{2, 3, 1}, busy, nil},
		{"writer terminal", []int64{1, 2}, []int64{1}, nil, invalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			watch := mockey.Mock(waitChange).Return(context.Canceled).Build()
			defer watch.UnPatch()
			report := mockey.Mock((*snFixture).ReportAssignmentError).Return(nil).Build()
			defer report.UnPatch()
			var attempts []int64
			owner := newSNFixture(&snPlanFixture{getQueryPlan: func(ctx context.Context, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
				id, _ := contextutil.GetPickServerID(ctx)
				attempts = append(attempts, id)
				switch len(attempts) {
				case 1:
					return nil, invalid
				case 2:
					if tc.second != nil {
						return nil, tc.second
					}
				}
				return &viewpb.GetQueryPlanResponse{}, nil
			}}, nil)
			owner.watcher = snRoutes{}
			for _, id := range tc.order {
				owner.watcher.replicas = append(owner.watcher.replicas, queryTestRoutes()[id-1])
			}
			client := NewRouter(owner, nil)
			req := &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 1}}
			_, source, err := client.GetQueryPlan(t.Context(), "p0_1v0", req, PlanOptions{})
			require.ErrorIs(t, err, tc.wantErr)
			require.False(t, IsGroupOverload(err))
			require.Equal(t, tc.want, attempts)
			if err == nil {
				require.Equal(t, types.AccessModeRW, source.Channel.AccessMode)
			}
			require.Zero(t, watch.Times())
			require.Zero(t, report.Times())
		})
	}
}

func TestSNWriterChangeAndExcludedSibling(t *testing.T) {
	routes := queryTestRoutes()
	writerCalls := 0
	owner := newSNFixture(&snPlanFixture{
		getMVCCTimestamp: func(ctx context.Context, _ *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
			id, _ := contextutil.GetPickServerID(ctx)
			require.EqualValues(t, 1, id)
			writerCalls++
			if writerCalls == 1 {
				return nil, viewerror.NewNotPrimaryError("moved")
			}
			return &viewpb.GetMVCCTimestampResponse{}, nil
		},
		getQueryPlan: func(ctx context.Context, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			id, _ := contextutil.GetPickServerID(ctx)
			if id == 1 {
				return nil, status.Error(codes.Unavailable, "writer unavailable")
			}
			return nil, viewerror.NewAllCandidatesExcluded()
		},
	}, nil)
	owner.watcher.replicas = routes[1:]
	client := NewRouter(owner, nil)
	watch := mockey.Mock(waitChange).To(func(context.Context, <-chan struct{}, <-chan struct{}, time.Duration) error {
		if writerCalls > 1 {
			return context.Canceled
		}
		owner.watcher.replicas = routes[:2]
		return nil
	}).Build()
	defer watch.UnPatch()
	report := mockey.Mock((*snFixture).ReportAssignmentError).Return(nil).Build()
	defer report.UnPatch()
	req := &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Strong}}
	_, _, err := client.GetQueryPlan(t.Context(), "p0_100v0", req, PlanOptions{FailFast: true})
	require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
	require.Zero(t, watch.Times())
	_, err = client.GetMVCCTimestamp(t.Context(), qviews.ShardID{VChannel: "p0_100v0"}, &viewpb.GetMVCCTimestampRequest{})
	require.NoError(t, err)
	require.Equal(t, 2, writerCalls)
	require.Equal(t, 2, watch.Times())
	require.Equal(t, 1, report.Times())
	req.Mvcc = &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 1}
	// Neither candidate order can turn this exclusion into an assignment wait.
	for range 2 {
		_, _, err = client.GetQueryPlan(t.Context(), "p0_100v0", req, PlanOptions{})
		require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
		require.Equal(t, 2, watch.Times())
	}
}

func TestSNUninstrumentedSingleRoute(t *testing.T) {
	routes := queryTestRoutes()[:1]
	selector := roundRobinWALSelector{}
	require.Equal(t, routes, selector.Order(t.Context(), "p0", routes))
	result, err := observeRPC(t.Context(), nil, "p0", routes[0], time.Second, func() (int64, error) {
		return routes[0].Node.ServerID, nil
	})
	require.EqualValues(t, 1, result)
	require.NoError(t, err)
	require.False(t, queryViewRPCNeedsWaitForReady(err))
}

type fakeSearchStream struct {
	reduce.ReduceStream[*internalpb.SearchResults]
}

func (*fakeSearchStream) Close() error                             { return nil }
func (*fakeSearchStream) Recv() (*internalpb.SearchResults, error) { return nil, io.EOF }
