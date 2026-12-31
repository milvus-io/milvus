package wal

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func hedgePlanClient(n int, call func(context.Context, int64) error) *Router {
	owner := newSNFixture(&snPlanFixture{getQueryPlan: func(ctx context.Context, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		id, _ := contextutil.GetPickServerID(ctx)
		if err := call(ctx, id); err != nil {
			return nil, err
		}
		return &viewpb.GetQueryPlanResponse{Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: uint64(id * 10)}}, nil
	}}, nil)
	owner.watcher = snRoutes{replicas: queryTestRoutes()[:n]}
	client := NewRouter(owner, nil)
	client.stats = newSNStatsStore()
	client.config = func() ha.SelectionConfig {
		return ha.SelectionConfig{HedgeEnabled: true, HedgeMinDelay: time.Millisecond}
	}
	client.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0, 0, 1)
	return client
}

func TestPlanHedgePublishesOnlyWinningWAL(t *testing.T) {
	for _, tc := range []struct {
		name   string
		winner int64
		late   error
	}{
		{"primary", 1, nil}, {"hedge", 2, nil}, {"late failure", 2, status.Error(codes.Unavailable, "late")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				started := make(chan struct{})
				client := hedgePlanClient(2, func(ctx context.Context, id int64) error {
					if id == tc.winner {
						<-started
						return nil
					}
					close(started)
					<-release
					assert.ErrorIs(t, ctx.Err(), context.Canceled)
					return tc.late
				})
				var source *types.PChannelInfoAssigned
				ctx := t.Context()
				begin := time.Now()
				resp, source, err := client.GetQueryPlan(ctx, "p0_1v0", &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 2}}, PlanOptions{})
				require.NoError(t, err)
				require.Equal(t, time.Millisecond, time.Since(begin))
				require.Equal(t, uint64(tc.winner*10), resp.Mvcc.GrowingTimetick)
				require.Equal(t, tc.winner, source.Node.ServerID)
				require.EqualValues(t, tc.winner+10, source.Channel.WALReplicaID)
				require.Equal(t, queryTestRoutes()[tc.winner-1].Channel, source.Channel)
				require.False(t, client.retryBudget.TryConsume(time.Now()))
				require.Equal(t, 1, client.stats.estimate("p0", 3-tc.winner, time.Now(), snTestDecay).Inflight)
				close(release)
				synctest.Wait()
				require.Equal(t, tc.winner, source.Node.ServerID)
				require.Zero(t, client.stats.estimate("p0", 3-tc.winner, time.Now(), snTestDecay).Inflight)
				if tc.winner == 2 {
					// One more failure is below threshold, two more reach it.
					for i := range 2 {
						client.stats.RecordOvertaken(ctx, 1, begin, time.Now(), snTestDecay)
						require.Equal(t, i == 1, client.stats.estimate("p0", 1, time.Now(), snTestDecay).Penalty > 0)
					}
				}
			})
		})
	}
}

func TestPlanHedgeFailureOrder(t *testing.T) {
	overload := merr.ErrServiceTooManyRequests
	lag := viewerror.NewViewNotFound("lag")
	schema := viewerror.NewSchemaMismatch("schema")
	down := status.Error(codes.Unavailable, "lost")
	moved := viewerror.NewNotPrimaryError("writer changed")
	for _, tc := range []struct {
		name              string
		a, b, want        error
		n, calls, reports int
	}{
		{"schema", schema, down, schema, 3, 2, 0},
		{"second terminal", down, schema, schema, 3, 2, 0},
		{"busy", overload, overload, overload, 3, 2, 0},
		{"lag", overload, lag, lag, 2, 2, 0},
		{"writer", moved, overload, moved, 2, 2, 1},
		{"writer missing", lag, down, lag, 3, 2, 0},
		{"ro excluded", overload, viewerror.NewAllCandidatesExcluded(), overload, 2, 2, 0},
		{"continue", down, lag, nil, 3, 3, 0},
		{"ro invalidated", down, viewerror.NewViewInvalidated("retired"), nil, 3, 3, 0},
		{"watch", down, down, context.Canceled, 2, 2, 0},
	} {
		for _, first := range []int64{1, 2} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var calls atomic.Int32
					client := hedgePlanClient(tc.n, func(_ context.Context, id int64) error {
						calls.Add(1)
						if id != first {
							time.Sleep(4 * time.Millisecond)
						} else if id == 1 {
							time.Sleep(2 * time.Millisecond)
						}
						return []error{tc.a, tc.b, nil}[id-1]
					})

					reports := mockey.Mock((*snFixture).ReportAssignmentError).To(func(_ *snFixture, _ context.Context, channel types.PChannelInfo, err error) error {
						assert.Equal(t, queryTestRoutes()[0].Channel, channel)
						assert.Same(t, moved, err)
						return nil
					}).Build()
					defer reports.UnPatch()
					watch := mockey.Mock(waitChange).Return(context.Canceled).Build()
					defer watch.UnPatch()
					_, _, err := client.planOnReplica(t.Context(), "p0", &viewpb.GetQueryPlanRequest{}, PlanOptions{})
					require.ErrorIs(t, err, tc.want)
					require.Equal(t, tc.want == overload, IsGroupOverload(err))
					require.EqualValues(t, tc.calls, calls.Load())
					require.Equal(t, tc.reports, reports.Times())
					if tc.name == "watch" {
						require.Equal(t, 1, watch.Times())
					} else {
						require.Zero(t, watch.Times())
					}
				})
			})
		}
	}
}

type testPlanSlot struct{ claimed bool }

func (s *testPlanSlot) Available() bool { return !s.claimed }
func (s *testPlanSlot) TryClaim() bool {
	available := s.Available()
	s.claimed = true
	return available
}

func TestPlanHedgeAdmission(t *testing.T) {
	for _, mode := range []string{"fast", "failFast", "low win rate", "budget", "deadline", "p99", "claimed", "success", "cancel", "statistics", "closed"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				slot := &testPlanSlot{}
				var calls atomic.Int32
				client := hedgePlanClient(2, func(ctx context.Context, id int64) error {
					calls.Add(1)
					if id == 1 && mode != "fast" {
						if mode == "success" {
							<-ctx.Done()
							return ctx.Err()
						}
						if mode == "cancel" {
							cancel()
							<-ctx.Done()
							return ctx.Err()
						}
						time.Sleep(3 * time.Millisecond)
					}
					return nil
				})
				req := &viewpb.GetQueryPlanRequest{}
				switch mode {
				case "failFast":

				case "claimed":
					slot.claimed = true
				case "statistics":
					req.Request = &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{}}
				case "low win rate":
					client.stats.RecordHedge("p0", time.Now(), false, time.Second)
					defer mockey.Mock((*ha.HedgeOutcomes).Allow).Return(false).Build().UnPatch()
				case "budget":
					counter := metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), "skipped_budget")
					before := testutil.ToFloat64(counter)
					defer func() { assert.Equal(t, before+1, testutil.ToFloat64(counter)) }()
					require.True(t, client.retryBudget.TryConsume(time.Now()))
				case "deadline":
					short, stop := context.WithTimeout(ctx, 21*time.Millisecond)
					defer stop()
					ctx = short
				case "p99":
					client.stats.AddSample("p0", time.Now(), 5*time.Millisecond, snTestDecay)
				case "closed":
					client.transport.(*snFixture).closed = true
				}

				_, _, err := client.planOnReplica(ctx, "p0", req, PlanOptions{FailFast: mode == "failFast", HedgeSlot: slot})
				switch mode {
				case "cancel":
					require.ErrorIs(t, err, context.Canceled)
				case "closed":
					require.ErrorIs(t, err, merr.ErrServiceNotReady)
					return
				case "success":
					require.NoError(t, err)
					require.EqualValues(t, 2, calls.Load())
				default:
					require.NoError(t, err)
					require.EqualValues(t, 1, calls.Load())
				}
				require.Equal(t, mode == "claimed" || mode == "success", slot.claimed)
			})
		})
	}
}

func TestPlanHedgeAcrossWatch(t *testing.T) {
	for _, fast := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			var round, calls atomic.Int32
			client := hedgePlanClient(2, func(ctx context.Context, id int64) error {
				calls.Add(1)
				if round.Load() == 0 {
					if !fast && id == 1 {
						time.Sleep(2 * time.Millisecond)
					}
					return status.Error(codes.Unavailable, "lost")
				}
				if id == 2 {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(5 * time.Millisecond):
					}
				}
				return nil
			})
			client.retryBudget = nil
			defer mockey.Mock(waitChange).To(func(context.Context, <-chan struct{}, <-chan struct{}, time.Duration) error {
				round.Add(1)
				return nil
			}).Build().UnPatch()
			resp, _, err := client.planOnReplica(t.Context(), "p0", &viewpb.GetQueryPlanRequest{}, PlanOptions{})
			require.NoError(t, err)
			require.EqualValues(t, 1, round.Load())
			if fast {
				require.EqualValues(t, 10, resp.Mvcc.GrowingTimetick)
				require.EqualValues(t, 4, calls.Load())
			} else {
				require.EqualValues(t, 20, resp.Mvcc.GrowingTimetick)
				require.EqualValues(t, 3, calls.Load())
			}
		})
	}
}

func TestPlanHedgeNilStats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := hedgePlanClient(2, func(ctx context.Context, id int64) error {
			if id == 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		})
		client.stats = nil
		var source *types.PChannelInfoAssigned
		resp, source, err := client.planOnReplica(t.Context(), "p0", &viewpb.GetQueryPlanRequest{}, PlanOptions{})
		require.NoError(t, err)
		require.EqualValues(t, 20, resp.Mvcc.GrowingTimetick)
		require.NotNil(t, source)
		require.EqualValues(t, 2, source.Node.ServerID)
	})
}
