package handler

import (
	"context"
	"io"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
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
	svc := &fakeViewQueryServiceClient{searchOnView: func(ctx context.Context, actual *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		require.Same(t, req, actual)
		id, ok := contextutil.GetPickServerID(ctx)
		require.True(t, ok)
		attempts = append(attempts, id)
		if id != 1 {
			return nil, viewerror.NewNotPrimaryError("behind")
		}
		return &viewpb.SearchOnViewResponse{}, nil
	}}
	owner := newTestHandlerClient(nil, svc, nil)
	owner.watcher = fakeAssignmentWatcher{replicas: routes}
	owner.rebalanceTrigger = &analyzerTrigger{}
	reports := mockey.Mock((*analyzerTrigger).ReportAssignmentError).Return(nil).Build()
	defer reports.UnPatch()
	ctx := contextutil.WithQueryWALReplica(t.Context(), &routes[0])
	for i := range 25 {
		attempts = nil
		_, err := owner.QueryViewClient().SearchOnView(ctx, routes[0].Channel, req)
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
			ctx := contextutil.WithQueryWALReplica(t.Context(), &routes[2])
			var attempts []int64
			owner := newTestHandlerClient(nil, &fakeViewQueryServiceClient{queryOnView: func(ctx context.Context, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
				id, _ := contextutil.GetPickServerID(ctx)
				attempts = append(attempts, id)
				if len(attempts) <= len(tc.failures) {
					return nil, tc.failures[len(attempts)-1]
				}
				return &viewpb.QueryOnViewResponse{}, nil
			}}, nil)
			owner.watcher = fakeAssignmentWatcher{replicas: routes}
			_, err := owner.QueryViewClient().QueryOnView(ctx, routes[2].Channel, &viewpb.QueryOnViewRequest{})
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
		owner := newTestHandlerClient(&fakeQueryPlanServiceClient{getQueryPlan: func(context.Context, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			return nil, fail()
		}},
			&fakeViewQueryServiceClient{queryOnView: func(context.Context, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
				return nil, fail()
			}}, nil)
		owner.watcher = fakeAssignmentWatcher{replicas: routes}
		ctx := contextutil.WithQueryWALReplica(t.Context(), &routes[0])
		client := owner.QueryViewClient()
		check := func(err error) {
			require.Equal(t, 3, calls)
			require.True(t, contextutil.IsWALGroupOverload(merr.Wrap(err, "worker")))
			require.Equal(t, merr.Code(merr.ErrServiceTooManyRequests), merr.Code(err))
			calls = 0
		}
		_, err := client.GetQueryPlan(ctx, "p0_1v0", &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Eventually}})
		check(err)
		_, err = client.QueryOnView(ctx, routes[0].Channel, &viewpb.QueryOnViewRequest{})
		check(err)
	}
	require.False(t, contextutil.IsWALGroupOverload(merr.ErrServiceTooManyRequests))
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
			owner := newTestHandlerClient(&fakeQueryPlanServiceClient{
				getQueryPlan: func(ctx context.Context, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					return nil, fail(ctx)
				},
			}, &fakeViewQueryServiceClient{
				searchOnView: func(ctx context.Context, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
					return nil, fail(ctx)
				},
				queryOnView: func(ctx context.Context, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
					return nil, fail(ctx)
				},
				queryOnViewStream: func(ctx context.Context) (viewpb.ViewQueryService_QueryOnViewStreamClient, error) {
					return &fakeQueryOnViewClientStream{ctx: ctx}, nil
				},
			}, nil)
			defer mockey.Mock((*fakeQueryOnViewClientStream).Recv).To(func(s *fakeQueryOnViewClientStream) (*viewpb.QueryOnViewStreamResponse, error) {
				return nil, fail(s.ctx)
			}).Build().UnPatch()
			owner.watcher = fakeAssignmentWatcher{replicas: routes}
			client := owner.QueryViewClient()
			ctx := contextutil.WithQueryWALReplica(t.Context(), &routes[0])
			check := func(err error, order ...int64) {
				t.Helper()
				require.Equal(t, order, attempts)
				attempts = nil
				if tc.wantLag {
					require.Same(t, tc.roErr, err)
					require.False(t, contextutil.IsWALGroupOverload(err))
					require.NotErrorIs(t, err, merr.ErrServiceTooManyRequests)
				} else {
					require.True(t, contextutil.IsWALGroupOverload(err))
					require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
				}
			}
			_, err := client.GetQueryPlan(ctx, "p0_1v0", &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 10}})
			check(err, 1, 2)
			_, err = client.SearchOnView(ctx, routes[0].Channel, &viewpb.SearchOnViewRequest{})
			check(err, 1, 2)
			_, err = client.QueryOnView(ctx, routes[0].Channel, &viewpb.QueryOnViewRequest{})
			check(err, 2, 1)
			_, err = client.QueryOnViewStream(ctx, routes[0].Channel, &viewpb.QueryOnViewRequest{})
			check(err, 1, 2)
		})
	}
}

func TestRemovedWALSourceOverridesOverload(t *testing.T) {
	routes := queryTestRoutes()
	owner := newTestHandlerClient(nil, &fakeViewQueryServiceClient{
		queryOnView: func(context.Context, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			return nil, merr.ErrServiceTooManyRequests
		},
	}, nil)
	owner.watcher = fakeAssignmentWatcher{replicas: routes[1:]}
	ctx := contextutil.WithQueryWALReplica(t.Context(), &routes[0])
	_, err := owner.QueryViewClient().QueryOnView(ctx, routes[0].Channel, &viewpb.QueryOnViewRequest{})
	require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
	require.False(t, contextutil.IsWALGroupOverload(err))
}

func TestWALWorkerStreamCommit(t *testing.T) {
	down := status.Error(codes.Unavailable, "lost")
	lag := viewerror.NewNotPrimaryError("lag")
	for _, tc := range []struct {
		name             string
		open, send, recv error
	}{
		{"open", down, nil, nil},
		{"send", nil, down, nil},
		{"send EOF with server error", nil, io.EOF, lag},
		{"lag", nil, nil, lag},
		{"unavailable", nil, nil, down},
		{"busy", nil, nil, merr.ErrServiceTooManyRequests},
		{"empty", nil, nil, io.EOF},
		{"clean send EOF", nil, io.EOF, io.EOF},
		{"after first chunk", nil, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			routes := queryTestRoutes()
			var attempts []int64
			first := &fakeSearchOnViewClientStream{}
			winner := &fakeSearchOnViewClientStream{}
			svc := &fakeViewQueryServiceClient{searchOnViewStream: func(ctx context.Context) (viewpb.ViewQueryService_SearchOnViewStreamClient, error) {
				id, _ := contextutil.GetPickServerID(ctx)
				attempts = append(attempts, id)
				if len(attempts) == 1 {
					first.ctx = ctx
					if tc.open != nil {
						return nil, tc.open
					}
					return first, nil
				}
				require.ErrorIs(t, first.ctx.Err(), context.Canceled)
				if tc.open == nil {
					require.Equal(t, 1, first.closeCalls)
				}
				winner.ctx = ctx
				return winner, nil
			}}
			req := &viewpb.SearchOnViewRequest{}
			defer mockey.Mock((*fakeSearchOnViewClientStream).Send).To(func(s *fakeSearchOnViewClientStream, r *viewpb.SearchOnViewStreamRequest) error {
				require.Same(t, req, r.GetRequest())
				if s == first {
					return tc.send
				}
				return nil
			}).Build().UnPatch()
			chunk := &internalpb.SearchResults{NumQueries: 7}
			delivered := false
			defer mockey.Mock((*fakeSearchOnViewClientStream).Recv).To(func(s *fakeSearchOnViewClientStream) (*viewpb.SearchOnViewStreamResponse, error) {
				if s == first && tc.recv != nil {
					return nil, tc.recv
				}
				if delivered {
					return nil, down
				}
				delivered = true
				return &viewpb.SearchOnViewStreamResponse{Payload: &viewpb.SearchOnViewStreamResponse_Chunk{Chunk: chunk}}, nil
			}).Build().UnPatch()
			owner := newTestHandlerClient(nil, svc, nil)
			owner.watcher = fakeAssignmentWatcher{replicas: routes}
			ctx := contextutil.WithQueryWALReplica(t.Context(), &routes[2])
			stream, err := owner.QueryViewClient().SearchOnViewStream(ctx, routes[2].Channel, req)
			require.NoError(t, err)
			defer stream.Close()
			got, err := stream.Recv()
			if tc.recv == io.EOF {
				require.ErrorIs(t, err, io.EOF)
				require.Equal(t, []int64{1}, attempts)
				return
			}
			require.NoError(t, err)
			require.Same(t, chunk, got)
			_, err = stream.Recv()
			require.ErrorIs(t, err, down)
			if tc.open == nil && tc.send == nil && tc.recv == nil {
				require.Equal(t, []int64{1}, attempts)
			} else {
				require.Equal(t, []int64{1, 3}, attempts)
			}
		})
	}
}

func TestQueryWALStreamOverload(t *testing.T) {
	routes := queryTestRoutes()
	var attempts []*fakeQueryOnViewClientStream
	svc := &fakeViewQueryServiceClient{queryOnViewStream: func(ctx context.Context) (viewpb.ViewQueryService_QueryOnViewStreamClient, error) {
		stream := &fakeQueryOnViewClientStream{ctx: ctx}
		attempts = append(attempts, stream)
		return stream, nil
	}}
	chunk := &internalpb.RetrieveResults{}
	defer mockey.Mock((*fakeQueryOnViewClientStream).Recv).To(func(*fakeQueryOnViewClientStream) (*viewpb.QueryOnViewStreamResponse, error) {
		if len(attempts) <= 4 {
			return nil, merr.ErrServiceTooManyRequests
		}
		return &viewpb.QueryOnViewStreamResponse{Payload: &viewpb.QueryOnViewStreamResponse_Chunk{Chunk: chunk}}, nil
	}).Build().UnPatch()
	owner := newTestHandlerClient(nil, svc, nil)
	owner.watcher = fakeAssignmentWatcher{replicas: routes}
	ctx := contextutil.WithQueryWALReplica(t.Context(), &routes[0])
	open := func() error {
		stream, err := owner.QueryViewClient().QueryOnViewStream(ctx, routes[0].Channel, &viewpb.QueryOnViewRequest{})
		if err != nil {
			return err
		}
		defer stream.Close()
		got, err := stream.Recv()
		require.Same(t, chunk, got)
		return err
	}
	require.True(t, contextutil.IsWALGroupOverload(open()))
	require.Len(t, attempts, 3)
	require.NoError(t, open())
	require.Len(t, attempts, 5)
	for _, attempt := range attempts {
		require.Equal(t, 1, attempt.closeCalls)
		require.ErrorIs(t, attempt.ctx.Err(), context.Canceled)
	}
}

func TestWALGroupCancellationWinsOverOverload(t *testing.T) {
	routes := queryTestRoutes()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	owner := newTestHandlerClient(&fakeQueryPlanServiceClient{getQueryPlan: func(context.Context, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		calls++
		cancel()
		return nil, merr.ErrServiceTooManyRequests
	}}, &fakeViewQueryServiceClient{queryOnView: func(context.Context, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
		calls++
		cancel()
		return nil, merr.ErrServiceTooManyRequests
	}}, nil)
	owner.watcher = fakeAssignmentWatcher{replicas: routes}
	client := owner.QueryViewClient()
	_, err := client.GetQueryPlan(ctx, "p0_1v0", &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Eventually}})
	require.ErrorIs(t, err, context.Canceled)
	_, err = client.QueryOnView(ctx, routes[0].Channel, &viewpb.QueryOnViewRequest{})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls)
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	_, err = client.QueryOnView(ctx, routes[0].Channel, &viewpb.QueryOnViewRequest{})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2, calls)
}

func TestWriterFirstAfterLocalRORejection(t *testing.T) {
	routes := queryTestRoutes()
	owner := newTestHandlerClient(nil, nil, nil)
	owner.watcher = fakeAssignmentWatcher{replicas: routes}
	ctx := contextutil.WithWriterFirstQueryPlan(t.Context(), &routes[1])
	for range 6 {
		got, _, _ := owner.queryViewClient.(*queryViewClient).candidates(ctx, "p0")
		require.Len(t, got, 3)
		require.Equal(t, int64(1), got[0].Node.ServerID)
		require.Equal(t, int64(2), got[2].Node.ServerID)
	}
}
