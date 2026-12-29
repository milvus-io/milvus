package queryclient

import (
	"context"
	"slices"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestPhase2UniformFirstChoiceAndSourceFallback(t *testing.T) {
	routes := queryTestRoutes()
	for id := int64(4); id <= 5; id++ {
		ro := routes[1]
		ro.Node.ServerID = id
		ro.Channel.WALReplicaID = id + 10
		routes = append(routes, ro)
	}
	var attempts []int64
	req := &viewpb.SearchOnViewRequest{Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 21, TransformingTimetick: 15}}
	svc := &snViewFixture{searchOnView: func(ctx context.Context, actual *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		require.Same(t, req, actual)
		id, ok := contextutil.GetPickServerID(ctx)
		require.True(t, ok)
		attempts = append(attempts, id)
		if id != 1 {
			return nil, viewerror.NewNotPrimaryError("behind")
		}
		return &viewpb.SearchOnViewResponse{}, nil
	}}
	owner := newSNFixture(nil, svc)
	owner.watcher = snRoutes{replicas: routes}
	client := NewSNClient(owner, nil)
	reports := mockey.Mock((*snFixture).ReportAssignmentError).Return(nil).Build()
	defer reports.UnPatch()
	ctx := t.Context()
	for i := range 25 {
		attempts = nil
		_, err := client.SearchOnView(ctx, snTestTarget(&routes[0]), req)
		require.NoError(t, err)
		want := []int64{int64(i%5 + 1)}
		if want[0] != 1 {
			want = append(want, 1)
		}
		require.Equal(t, want, attempts)
	}
	require.Zero(t, reports.Times())
}

func TestPhase2WALFailover(t *testing.T) {
	lag := viewerror.NewNotPrimaryError("lag")
	gone := viewerror.NewViewInvalidated("retired")
	closed := viewerror.NewOnShutdownError("closing")
	overload := viewerror.ConvertViewError("query", viewerror.NewGRPCStatusFromError(merr.ErrServiceTooManyRequests).Err())
	stale := viewerror.NewSchemaMismatch("stale")
	for _, tc := range []struct {
		name     string
		failures []error
		want     []int64
		err      error
	}{
		{"non-source invalidated", []error{gone}, []int64{1, 3}, nil},
		{"missing view", []error{viewerror.NewViewNotFound("missing")}, []int64{1, 3}, nil},
		{"source invalidated", []error{lag, gone}, []int64{1, 3}, gone},
		{"overload then retired", []error{overload, gone}, []int64{1, 3}, gone},
		{"source shutdown", []error{closed, closed}, []int64{1, 3, 2}, nil},
		{"source busy", []error{lag, overload}, []int64{1, 3, 2}, nil},
		{"source moved", []error{picker.ErrSubConnNotExist, lag}, []int64{1, 3, 2}, nil},
		{"source unavailable", []error{picker.ErrSubConnNotReady, status.Error(codes.Unavailable, "down")}, []int64{1, 3, 2}, nil},
		{"exhausted", []error{lag, closed, lag}, []int64{1, 3, 2}, closed},
		{"overload then stale", []error{overload, stale}, []int64{1, 3}, stale},
		{"input", []error{merr.ErrParameterInvalid}, []int64{1}, merr.ErrParameterInvalid},
		{"deadline", []error{context.DeadlineExceeded}, []int64{1}, context.DeadlineExceeded},
		{"stale", []error{stale}, []int64{1}, stale},
	} {
		t.Run(tc.name, func(t *testing.T) {
			routes := queryTestRoutes()
			ctx := t.Context()
			var attempts []int64
			owner := newSNFixture(nil, &snViewFixture{queryOnView: func(ctx context.Context, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
				id, _ := contextutil.GetPickServerID(ctx)
				attempts = append(attempts, id)
				if len(attempts) <= len(tc.failures) {
					return nil, tc.failures[len(attempts)-1]
				}
				return &viewpb.QueryOnViewResponse{}, nil
			}})
			owner.watcher = snRoutes{replicas: routes}
			_, err := NewSNClient(owner, nil).QueryOnView(ctx, snTestTarget(&routes[2]), &viewpb.QueryOnViewRequest{})
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.want, attempts)
		})
	}
}

func TestWALGroupOverload(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		routes := queryTestRoutes()
		calls := 0
		fail := func() error {
			calls++
			if mixed && calls != 1 {
				return picker.ErrSubConnNotReady
			}
			return viewerror.ConvertViewError("busy", viewerror.NewGRPCStatusFromError(merr.ErrServiceTooManyRequests).Err())
		}
		owner := newSNFixture(&snPlanFixture{getQueryPlan: func(context.Context, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			return nil, fail()
		}},
			&snViewFixture{queryOnView: func(context.Context, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
				return nil, fail()
			}})
		owner.watcher = snRoutes{replicas: routes}
		ctx := t.Context()
		client := NewSNClient(owner, nil)
		check := func(err error) {
			require.Equal(t, 3, calls)
			require.True(t, isWALGroupOverload(merr.Wrap(err, "worker")))
			require.Equal(t, merr.Code(merr.ErrServiceTooManyRequests), merr.Code(err))
			calls = 0
		}
		_, _, err := client.GetQueryPlan(ctx, "p0_1v0", &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Eventually}}, PlanOptions{})
		check(err)
		_, err = client.QueryOnView(ctx, snTestTarget(&routes[0]), &viewpb.QueryOnViewRequest{})
		check(err)
	}
	require.False(t, isWALGroupOverload(merr.ErrServiceTooManyRequests))
}

func TestWALGroupMixedOverload(t *testing.T) {
	overload := viewerror.ConvertViewError("busy", viewerror.NewGRPCStatusFromError(merr.ErrServiceTooManyRequests).Err())
	lag := viewerror.NewNotPrimaryError("ro wal phase2 scope wait timed out")
	for _, tc := range []struct {
		name    string
		roErr   error
		wantLag bool
	}{
		{"not primary", viewerror.ConvertViewError("query", viewerror.NewGRPCStatusFromError(lag).Err()), true},
		{"missing", viewerror.NewViewNotFound("missing"), true},
		{"invalidated", viewerror.NewViewInvalidated("retired"), true},
		{"shutdown", viewerror.NewOnShutdownError("closing"), false},
		{"unavailable", status.Error(codes.Unavailable, "down"), false},
		{"excluded", viewerror.NewAllCandidatesExcluded(), false},
		{"not ready", picker.ErrSubConnNotReady, false},
		{"not found", picker.ErrSubConnNotExist, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			routes := queryTestRoutes()[:2]
			var attempts []int64
			fail := func(ctx context.Context) error {
				id, ok := contextutil.GetPickServerID(ctx)
				require.True(t, ok)
				attempts = append(attempts, id)
				if id == routes[0].Node.ServerID {
					return overload
				}
				return tc.roErr
			}
			owner := newSNFixture(&snPlanFixture{
				getQueryPlan: func(ctx context.Context, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					return nil, fail(ctx)
				},
			}, &snViewFixture{
				searchOnView: func(ctx context.Context, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
					return nil, fail(ctx)
				},
				queryOnView: func(ctx context.Context, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
					return nil, fail(ctx)
				},
				queryOnViewStream: func(ctx context.Context) (queryreducestream.ReduceStream, error) {
					return nil, fail(ctx)
				},
			})
			owner.watcher = snRoutes{replicas: routes}
			client := NewSNClient(owner, nil)
			ctx := t.Context()
			check := func(err error, order ...int64) {
				t.Helper()
				require.Equal(t, order, attempts)
				attempts = nil
				if tc.wantLag {
					require.Same(t, tc.roErr, err)
					require.False(t, isWALGroupOverload(err))
					require.NotErrorIs(t, err, merr.ErrServiceTooManyRequests)
				} else {
					require.True(t, isWALGroupOverload(err))
					require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
				}
			}
			_, _, err := client.GetQueryPlan(ctx, "p0_1v0", &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 10}}, PlanOptions{})
			check(err, 1, 2)
			_, err = client.SearchOnView(ctx, snTestTarget(&routes[0]), &viewpb.SearchOnViewRequest{})
			check(err, 1, 2)
			_, err = client.QueryOnView(ctx, snTestTarget(&routes[0]), &viewpb.QueryOnViewRequest{})
			check(err, 2, 1)
			_, err = client.QueryOnViewStream(ctx, snTestTarget(&routes[0]), &viewpb.QueryOnViewRequest{})
			check(err, 1, 2)
		})
	}
}

func TestRemovedWALSourceOverridesOverload(t *testing.T) {
	routes := queryTestRoutes()
	owner := newSNFixture(nil, &snViewFixture{
		queryOnView: func(context.Context, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			return nil, merr.ErrServiceTooManyRequests
		},
	})
	owner.watcher = snRoutes{replicas: routes[1:]}
	ctx := t.Context()
	_, err := NewSNClient(owner, nil).QueryOnView(ctx, snTestTarget(&routes[0]), &viewpb.QueryOnViewRequest{})
	require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
	require.False(t, isWALGroupOverload(err))
}

func TestWALGroupCancellationWinsOverOverload(t *testing.T) {
	routes := queryTestRoutes()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	owner := newSNFixture(&snPlanFixture{getQueryPlan: func(context.Context, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		calls++
		cancel()
		return nil, merr.ErrServiceTooManyRequests
	}}, &snViewFixture{queryOnView: func(context.Context, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
		calls++
		cancel()
		return nil, merr.ErrServiceTooManyRequests
	}})
	owner.watcher = snRoutes{replicas: routes}
	client := NewSNClient(owner, nil)
	_, _, err := client.GetQueryPlan(ctx, "p0_1v0", &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Eventually}}, PlanOptions{})
	require.ErrorIs(t, err, context.Canceled)
	_, err = client.QueryOnView(ctx, snTestTarget(&routes[0]), &viewpb.QueryOnViewRequest{})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls)
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	_, err = client.QueryOnView(ctx, snTestTarget(&routes[0]), &viewpb.QueryOnViewRequest{})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2, calls)
}

func TestWriterFirstAfterLocalRORejection(t *testing.T) {
	routes := queryTestRoutes()
	owner := newSNFixture(nil, nil)
	owner.watcher = snRoutes{replicas: routes}
	ctx := t.Context()
	client := NewSNClient(owner, nil)
	for range 6 {
		got, _, _ := client.candidates(ctx, "p0", PlanOptions{WriterFirst: true, PreviousReplica: &routes[1]})
		require.Len(t, got, 3)
		require.Equal(t, int64(1), got[0].Node.ServerID)
		require.Equal(t, int64(2), got[2].Node.ServerID)
	}
}

type snFixture struct {
	StreamingNodeTransport
	watcher snRoutes
	plan    *snPlanFixture
	view    *snViewFixture
	closed  bool
}
type snRoutes struct {
	replicas   []types.PChannelInfoAssigned
	assignment *types.PChannelInfoAssigned
}
type snPlanFixture struct {
	getQueryPlan     func(context.Context, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error)
	getMVCCTimestamp func(context.Context, *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error)
}
type snViewFixture struct {
	searchOnView       func(context.Context, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error)
	queryOnView        func(context.Context, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error)
	readHitsOnView     func(context.Context, *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error)
	searchOnViewStream func(context.Context) (searchreducestream.ReduceStream, error)
	queryOnViewStream  func(context.Context) (queryreducestream.ReduceStream, error)
}

func newSNFixture(plan *snPlanFixture, view *snViewFixture) *snFixture {
	return &snFixture{plan: plan, view: view, watcher: snRoutes{assignment: &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p0", AccessMode: types.AccessModeRW, Term: 1}, Node: types.StreamingNodeInfo{ServerID: 101}}}}
}

func snTestTarget(source *types.PChannelInfoAssigned) *WALTarget {
	return &WALTarget{StreamingNode: qviews.StreamingNode{PChannel: "p0"}, Source: source}
}

func (f *snFixture) GetAllWALReplicas(context.Context, string) []types.PChannelInfoAssigned {
	if f.watcher.replicas != nil {
		return slices.Clone(f.watcher.replicas)
	}
	return []types.PChannelInfoAssigned{*f.watcher.assignment}
}

func (f *snFixture) SnapshotWALReplicas(ctx context.Context, ch string) ([]types.PChannelInfoAssigned, uint64) {
	return f.GetAllWALReplicas(ctx, ch), 0
}

func (f *snFixture) HasWALReplica(ctx context.Context, ch string, id, replica int64) bool {
	for _, r := range f.GetAllWALReplicas(ctx, ch) {
		if r.Node.ServerID == id && r.Channel.WALReplicaID == replica {
			return true
		}
	}
	return false
}

func (*snFixture) UnavailableNodes() ([]int64, <-chan struct{})                           { return nil, nil }
func (*snFixture) WatchWALRevision(context.Context, uint64) error                         { return context.Canceled }
func (*snFixture) ReportAssignmentError(context.Context, types.PChannelInfo, error) error { return nil }

func (f *snFixture) GetQueryPlan(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	if f.closed {
		return nil, merr.ErrServiceNotReady
	}
	return f.plan.getQueryPlan(contextutil.WithPickServerID(ctx, route.Node.ServerID), req)
}

func (f *snFixture) GetMVCCTimestamp(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	return f.plan.getMVCCTimestamp(contextutil.WithPickServerID(ctx, route.Node.ServerID), req)
}

func (f *snFixture) SearchOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	return f.view.searchOnView(contextutil.WithPickServerID(ctx, route.Node.ServerID), req)
}

func (f *snFixture) QueryOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return f.view.queryOnView(contextutil.WithPickServerID(ctx, route.Node.ServerID), req)
}

func (f *snFixture) ReadHitsOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	return f.view.readHitsOnView(contextutil.WithPickServerID(ctx, route.Node.ServerID), req)
}

func (f *snFixture) SearchOnViewStream(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	return f.view.searchOnViewStream(contextutil.WithPickServerID(ctx, route.Node.ServerID))
}

func (f *snFixture) QueryOnViewStream(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	return f.view.queryOnViewStream(contextutil.WithPickServerID(ctx, route.Node.ServerID))
}
