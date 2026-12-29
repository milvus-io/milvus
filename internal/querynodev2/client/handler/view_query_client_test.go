package handler

import (
	"context"
	"io"
	"net"
	"path"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/json"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestClientSearchOnViewRoutesByQueryNodeID(t *testing.T) {
	searchReq := &viewpb.SearchOnViewRequest{}
	searchResp := &viewpb.SearchOnViewResponse{}
	service := &fakeViewQueryServiceClient{
		searchOnView: func(ctx context.Context, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			serverID, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.Equal(t, int64(11), serverID)
			require.Same(t, searchReq, req)
			return searchResp, nil
		},
	}
	client := &clientImpl{
		availability: balancer.NewNodeAvailability(),
		lifetime:     typeutil.NewLifetime(),
	}
	client.queryViewClient = &queryViewClient{
		owner:   client,
		service: fakeLazyService[viewpb.ViewQueryServiceClient]{service: service},
	}

	resp, err := client.QueryViewClient().SearchOnView(context.Background(), 11, searchReq)

	require.NoError(t, err)
	require.Same(t, searchResp, resp)
}

func TestClientSearchOnViewStreamRoutesByQueryNodeID(t *testing.T) {
	searchReq := &viewpb.SearchOnViewRequest{}
	clientStream := &fakeSearchOnViewClientStream{}
	service := &fakeViewQueryServiceClient{
		searchOnViewStream: func(ctx context.Context) (viewpb.ViewQueryService_SearchOnViewStreamClient, error) {
			serverID, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.Equal(t, int64(11), serverID)
			clientStream.ctx = ctx
			return clientStream, nil
		},
	}
	client := &clientImpl{
		lifetime:     typeutil.NewLifetime(),
		availability: balancer.NewNodeAvailability(),
	}
	client.queryViewClient = &queryViewClient{
		owner:   client,
		service: fakeLazyService[viewpb.ViewQueryServiceClient]{service: service},
	}

	stream, err := client.QueryViewClient().SearchOnViewStream(context.Background(), 11, searchReq)

	require.NoError(t, err)
	require.Same(t, searchReq, clientStream.sent.GetRequest())
	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, stream.Close())
	require.Equal(t, 1, clientStream.closeCalls)
}

func TestClientQueryOnViewStreamRoutesByQueryNodeID(t *testing.T) {
	queryReq := &viewpb.QueryOnViewRequest{}
	clientStream := &fakeQueryOnViewClientStream{}
	service := &fakeViewQueryServiceClient{
		queryOnViewStream: func(ctx context.Context) (viewpb.ViewQueryService_QueryOnViewStreamClient, error) {
			serverID, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.Equal(t, int64(11), serverID)
			clientStream.ctx = ctx
			return clientStream, nil
		},
	}
	client := &clientImpl{lifetime: typeutil.NewLifetime(), availability: balancer.NewNodeAvailability()}
	client.queryViewClient = &queryViewClient{
		owner:   client,
		service: fakeLazyService[viewpb.ViewQueryServiceClient]{service: service},
	}

	stream, err := client.QueryViewClient().QueryOnViewStream(context.Background(), 11, queryReq)

	require.NoError(t, err)
	require.Same(t, queryReq, clientStream.sent.GetRequest())
	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, stream.Close())
	require.Equal(t, 1, clientStream.closeCalls)
}

func TestClientPreservesViewQueryRPCError(t *testing.T) {
	viewErr := viewerror.NewViewInvalidated("stale view")
	service := &fakeViewQueryServiceClient{
		queryOnView: func(context.Context, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			return nil, viewerror.ConvertViewError(viewpb.ViewQueryService_QueryOnView_FullMethodName, viewerror.NewGRPCStatusFromViewError(viewErr).Err())
		},
	}
	client := &clientImpl{
		availability: balancer.NewNodeAvailability(),
		lifetime:     typeutil.NewLifetime(),
	}
	client.queryViewClient = &queryViewClient{
		owner:   client,
		service: fakeLazyService[viewpb.ViewQueryServiceClient]{service: service},
	}

	_, err := client.QueryViewClient().QueryOnView(context.Background(), 11, &viewpb.QueryOnViewRequest{})

	require.Error(t, err)
	require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
	require.Nil(t, viewerror.RPCContextFromDetails(status.Convert(err).Details()))
}

type fakeLazyService[T any] struct {
	service T
	err     error
}

func (s fakeLazyService[T]) GetConn(context.Context) (*grpc.ClientConn, error) {
	return nil, nil
}

func (s fakeLazyService[T]) GetService(context.Context) (T, error) {
	return s.service, s.err
}

func TestQueryViewServiceAcquisitionFailure(t *testing.T) {
	failure := status.Error(codes.Unavailable, "connection is closing")
	client := &queryViewClient{
		owner:   &clientImpl{lifetime: typeutil.NewLifetime()},
		service: fakeLazyService[viewpb.ViewQueryServiceClient]{err: failure},
	}
	_, err := client.QueryOnView(t.Context(), 11, &viewpb.QueryOnViewRequest{})
	var local *viewerror.LocalClientError
	require.ErrorAs(t, err, &local)
	require.Same(t, failure, local.Cause)
	var unavailable *viewerror.NodeSessionUnavailable
	require.NotErrorAs(t, err, &unavailable, "service acquisition failure does not prove a missing QN session")
}

func (s fakeLazyService[T]) Close() {}

type fakeViewQueryServiceClient struct {
	viewpb.ViewQueryServiceClient
	searchOnView       func(context.Context, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error)
	searchOnViewStream func(context.Context) (viewpb.ViewQueryService_SearchOnViewStreamClient, error)
	queryOnView        func(context.Context, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error)
	queryOnViewStream  func(context.Context) (viewpb.ViewQueryService_QueryOnViewStreamClient, error)
}

func (c *fakeViewQueryServiceClient) SearchOnView(ctx context.Context, req *viewpb.SearchOnViewRequest, _ ...grpc.CallOption) (*viewpb.SearchOnViewResponse, error) {
	return c.searchOnView(ctx, req)
}

func (c *fakeViewQueryServiceClient) SearchOnViewStream(ctx context.Context, _ ...grpc.CallOption) (viewpb.ViewQueryService_SearchOnViewStreamClient, error) {
	return c.searchOnViewStream(ctx)
}

func (c *fakeViewQueryServiceClient) QueryOnView(ctx context.Context, req *viewpb.QueryOnViewRequest, _ ...grpc.CallOption) (*viewpb.QueryOnViewResponse, error) {
	return c.queryOnView(ctx, req)
}

func TestMissingSessionCarriesPickerRevision(t *testing.T) {
	owner := &clientImpl{lifetime: typeutil.NewLifetime(), availability: balancer.NewNodeAvailability()}
	_, changed := owner.availability.Snapshot()
	service := &fakeViewQueryServiceClient{}
	patch := mockey.Mock((*fakeViewQueryServiceClient).QueryOnView).To(func(_ *fakeViewQueryServiceClient, ctx context.Context, _ *viewpb.QueryOnViewRequest, _ ...grpc.CallOption) (*viewpb.QueryOnViewResponse, error) {
		require.True(t, contextutil.IsFailFastPick(ctx))
		return nil, picker.ErrSubConnNotExist
	}).Build()
	defer patch.UnPatch()
	client := &queryViewClient{owner: owner, service: fakeLazyService[viewpb.ViewQueryServiceClient]{service: service}}
	_, err := client.QueryOnView(t.Context(), 11, &viewpb.QueryOnViewRequest{})
	var unavailable *viewerror.NodeSessionUnavailable
	require.ErrorAs(t, err, &unavailable)
	require.Equal(t, changed, unavailable.Changed)
	require.True(t, picker.IsErrSubConnNoExist(unavailable.Cause))
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.NotEmpty(t, err.Error())
}

func TestQueryNodeReplacementIsSessionUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name        string
		failure     error
		unavailable bool
	}{
		{"node replaced", viewerror.NewNotPrimaryError("node not match"), true},
		{"missing session", picker.ErrSubConnNotExist, true},
		{"temporary connection", picker.ErrSubConnNotReady, true},
		{"remote shutdown", viewerror.NewOnShutdownError("stopping"), true},
		{"connection lost", status.Error(codes.Unavailable, "lost"), true},
		{"clean EOF", io.EOF, false},
		{"view retired", viewerror.NewViewInvalidated("retired"), false},
		{"success", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner := &clientImpl{lifetime: typeutil.NewLifetime(), availability: balancer.NewNodeAvailability()}
			_, changed := owner.availability.Snapshot()
			client := &queryViewClient{owner: owner, service: fakeLazyService[viewpb.ViewQueryServiceClient]{}}
			_, err := executeViewQueryRPC(t.Context(), client, 11, func(ctx context.Context, _ viewpb.ViewQueryServiceClient, _ <-chan struct{}) (*viewpb.QueryOnViewResponse, error) {
				require.True(t, contextutil.IsFailFastPick(ctx))
				// Another node changes availability during dispatch.
				owner.availability = balancer.NewNodeAvailability()
				return nil, tc.failure
			})
			if tc.unavailable {
				var unavailable *viewerror.NodeSessionUnavailable
				require.ErrorAs(t, err, &unavailable)
				require.Same(t, tc.failure, unavailable.Cause)
				require.EqualValues(t, 11, unavailable.NodeID)
				if !picker.IsErrSubConnNoExist(tc.failure) && !viewerror.AsViewError(tc.failure).IsNotPrimary() {
					_, changed = owner.availability.Snapshot()
				}
				require.Equal(t, changed, unavailable.Changed)
			} else {
				require.Equal(t, tc.failure, err)
			}
		})
	}
}

// Local admission failures must not be attributed to the selected remote node.
func TestClientAdmissionFailureHasNoRPCContext(t *testing.T) {
	for _, stopped := range []bool{false, true} {
		owner := &clientImpl{lifetime: typeutil.NewLifetime()}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		if stopped {
			owner.lifetime.SetState(typeutil.LifetimeStateStopped)
		} else {
			cancel()
		}
		client := &queryViewClient{owner: owner}
		_, err := client.SearchOnView(ctx, 11, &viewpb.SearchOnViewRequest{})
		require.Error(t, err)
		require.Nil(t, viewerror.RPCContextFromDetails(status.Convert(err).Details()))
		if stopped {
			require.True(t, viewerror.AsViewError(err).IsOnShutdown())
			var local *viewerror.LocalClientError
			require.ErrorAs(t, err, &local)
		} else {
			require.Same(t, context.Canceled, err)
		}
	}
}

func (c *fakeViewQueryServiceClient) QueryOnViewStream(ctx context.Context, _ ...grpc.CallOption) (viewpb.ViewQueryService_QueryOnViewStreamClient, error) {
	return c.queryOnViewStream(ctx)
}

type fakeSearchOnViewClientStream struct {
	ctx        context.Context
	sent       *viewpb.SearchOnViewStreamRequest
	closeCalls int
}

func (s *fakeSearchOnViewClientStream) Send(request *viewpb.SearchOnViewStreamRequest) error {
	s.sent = request
	return nil
}

func (*fakeSearchOnViewClientStream) Recv() (*viewpb.SearchOnViewStreamResponse, error) {
	return nil, io.EOF
}

func (*fakeSearchOnViewClientStream) Header() (metadata.MD, error) {
	return nil, nil
}

func (*fakeSearchOnViewClientStream) Trailer() metadata.MD {
	return nil
}

func (s *fakeSearchOnViewClientStream) CloseSend() error {
	s.closeCalls++
	return nil
}

func (s *fakeSearchOnViewClientStream) Context() context.Context {
	return s.ctx
}

func (*fakeSearchOnViewClientStream) SendMsg(interface{}) error {
	return nil
}

func (*fakeSearchOnViewClientStream) RecvMsg(interface{}) error {
	return io.EOF
}

type fakeQueryOnViewClientStream struct {
	ctx        context.Context
	sent       *viewpb.QueryOnViewStreamRequest
	closeCalls int
}

func (s *fakeQueryOnViewClientStream) Send(request *viewpb.QueryOnViewStreamRequest) error {
	s.sent = request
	return nil
}

func (*fakeQueryOnViewClientStream) Recv() (*viewpb.QueryOnViewStreamResponse, error) {
	return nil, io.EOF
}

func (*fakeQueryOnViewClientStream) Header() (metadata.MD, error) {
	return nil, nil
}

func (*fakeQueryOnViewClientStream) Trailer() metadata.MD {
	return nil
}

func (s *fakeQueryOnViewClientStream) CloseSend() error {
	s.closeCalls++
	return nil
}

func (s *fakeQueryOnViewClientStream) Context() context.Context {
	return s.ctx
}

func (*fakeQueryOnViewClientStream) SendMsg(interface{}) error {
	return nil
}

func (*fakeQueryOnViewClientStream) RecvMsg(interface{}) error {
	return io.EOF
}

// A ready peer keeps the ClientConn ready while the other QN connects. Its
// SubConn transition must update routing without another resolver publication.
func TestQueryNodePickerReportsReadinessByNodeID(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	etcd, root := kvfactory.GetEtcdAndPath()
	prefix := path.Join(root, "picker-test", funcutil.RandomString(12))
	patch := mockey.Mock(sessionutil.GetSessionPrefixByRole).Return(prefix).Build()
	defer patch.UnPatch()
	register := func(id int64) (net.Listener, string) {
		t.Helper()
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = listener.Close() })
		key := path.Join(prefix, strconv.FormatInt(id, 10))
		data, err := json.Marshal(sessionutil.SessionRaw{ServerID: id, Address: listener.Addr().String(), Version: "3.0.0"})
		require.NoError(t, err)
		_, err = etcd.Put(ctx, key, string(data))
		require.NoError(t, err)
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
			defer done()
			_, err := etcd.Delete(cleanup, key)
			require.NoError(t, err)
		})
		return listener, key
	}
	serve := func(listener net.Listener) *grpc.Server {
		server := grpc.NewServer()
		go func() { _ = server.Serve(listener) }()
		t.Cleanup(server.Stop)
		return server
	}
	qn11, key11 := register(11)
	qn22, _ := register(22)
	serve(qn11)
	client := NewClient(etcd)
	t.Cleanup(client.Close)
	waitFor := func(want []int64) {
		t.Helper()
		for {
			unavailable, changed := client.QueryViewClient().UnavailableNodes()
			if slices.Equal(unavailable, want) {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("unavailable %v, want %v", unavailable, want)
			case <-changed:
			}
		}
	}
	waitFor([]int64{22})
	server22 := serve(qn22)
	waitFor(nil)
	// Deleting QN11 changes membership even though both snapshots have no
	// unready nodes. A failed pick can now confirm this exact session is gone.
	_, revision := client.QueryViewClient().UnavailableNodes()
	_, err := etcd.Delete(ctx, key11)
	require.NoError(t, err)
	select {
	case <-revision:
	case <-ctx.Done():
		t.Fatal("picker missed node removal")
	}
	require.Eventually(t, func() bool {
		_, err := client.QueryViewClient().SearchOnView(ctx, 11, &viewpb.SearchOnViewRequest{})
		var missing *viewerror.NodeSessionUnavailable
		return errors.As(err, &missing) && missing.Gone
	}, 5*time.Second, 10*time.Millisecond)
	server22.Stop()
	waitFor([]int64{22})
}

func TestViewStreamSessionFailure(t *testing.T) {
	for _, failure := range []error{viewerror.NewGRPCStatusFromError(viewerror.NewNotPrimaryError("replaced")).Err(), picker.ErrSubConnNotExist, viewerror.NewOnShutdownError("stopping"), status.Error(codes.Unavailable, "lost")} {
		mockey.PatchConvey(failure.Error(), t, func() {
			mockey.Mock((*fakeSearchOnViewClientStream).Recv).Return(nil, failure).Build()
			mockey.Mock((*fakeQueryOnViewClientStream).Recv).Return(nil, failure).Build()
			var revision chan struct{}
			mockey.Mock((*balancer.NodeAvailability).Snapshot).To(func(*balancer.NodeAvailability) ([]int64, <-chan struct{}) {
				return nil, revision
			}).Build()
			for _, gone := range []bool{false, true} {
				revision = make(chan struct{})
				owner := &clientImpl{lifetime: typeutil.NewLifetime(), availability: balancer.NewNodeAvailability(), sessionChanges: &sessionChanges{}}
				_, changed := owner.availability.Snapshot()
				searchRPC, queryRPC := &fakeSearchOnViewClientStream{}, &fakeQueryOnViewClientStream{}
				service := &fakeViewQueryServiceClient{
					searchOnViewStream: func(context.Context) (viewpb.ViewQueryService_SearchOnViewStreamClient, error) { return searchRPC, nil },
					queryOnViewStream:  func(context.Context) (viewpb.ViewQueryService_QueryOnViewStreamClient, error) { return queryRPC, nil },
				}
				client := &queryViewClient{owner: owner, service: fakeLazyService[viewpb.ViewQueryServiceClient]{service: service}}
				search, err := client.SearchOnViewStream(t.Context(), 11, &viewpb.SearchOnViewRequest{})
				require.NoError(t, err)
				query, err := client.QueryOnViewStream(t.Context(), 11, &viewpb.QueryOnViewRequest{})
				require.NoError(t, err)
				// An unrelated picker change invalidates the original revision.
				close(revision)
				revision = make(chan struct{})
				inFlight := !picker.IsErrSubConnNoExist(failure) && !viewerror.AsViewError(failure).IsNotPrimary()
				if inFlight {
					_, changed = owner.availability.Snapshot()
				}
				if gone {
					owner.sessionChanges.gone = map[int64]sessionRemoval{11: {until: time.Now().Add(time.Minute), ctx: t.Context()}}
				}
				_, searchErr := search.Recv()
				_, queryErr := query.Recv()
				for _, err := range []error{searchErr, queryErr} {
					var missing *viewerror.NodeSessionUnavailable
					require.ErrorAs(t, err, &missing)
					require.Same(t, failure, missing.Cause)
					require.Equal(t, changed, missing.Changed)
					require.Equal(t, gone, missing.Gone)
					require.Equal(t, owner.sessionChanges.removal(11), missing.Removal)
					if inFlight {
						select {
						case <-missing.Changed:
							t.Fatal("failure captured a stale revision")
						default:
						}
					}
				}
				require.NoError(t, search.Close())
				require.NoError(t, query.Close())
				require.Equal(t, 1, searchRPC.closeCalls)
				require.Equal(t, 1, queryRPC.closeCalls)
			}
		})
	}
}

func TestViewStreamDuringLocalShutdown(t *testing.T) {
	for _, failure := range []error{status.Error(codes.Unavailable, "connection closed"), io.EOF} {
		t.Run(failure.Error(), func(t *testing.T) {
			patch := mockey.Mock((*fakeSearchOnViewClientStream).Recv).Return(nil, failure).Build()
			defer patch.UnPatch()
			owner := &clientImpl{lifetime: typeutil.NewLifetime(), availability: balancer.NewNodeAvailability()}
			service := &fakeViewQueryServiceClient{searchOnViewStream: func(context.Context) (viewpb.ViewQueryService_SearchOnViewStreamClient, error) {
				return &fakeSearchOnViewClientStream{}, nil
			}}
			client := &queryViewClient{owner: owner, service: fakeLazyService[viewpb.ViewQueryServiceClient]{service: service}}
			stream, err := client.SearchOnViewStream(t.Context(), 11, &viewpb.SearchOnViewRequest{})
			require.NoError(t, err)
			owner.lifetime.SetState(typeutil.LifetimeStateStopped)
			_, err = stream.Recv()
			var local *viewerror.LocalClientError
			require.Equal(t, failure != io.EOF, errors.As(err, &local))
			require.ErrorIs(t, err, failure)
			var missing *viewerror.NodeSessionUnavailable
			require.NotErrorAs(t, err, &missing)
			require.NoError(t, stream.Close())
		})
	}
}

func TestViewSessionFailureAtDispatch(t *testing.T) {
	mockey.PatchConvey("synchronous failures retain the picker revision", t, func() {
		mockey.Mock((*grpc.ClientConn).NewStream).Return(nil, picker.ErrSubConnNotExist).Build()
		mockey.Mock((*grpc.ClientConn).Invoke).Return(picker.ErrSubConnNotExist).Build()
		owner := &clientImpl{lifetime: typeutil.NewLifetime(), availability: balancer.NewNodeAvailability()}
		_, changed := owner.availability.Snapshot()
		client := &queryViewClient{owner: owner, service: fakeLazyService[viewpb.ViewQueryServiceClient]{service: viewpb.NewViewQueryServiceClient(&grpc.ClientConn{})}}
		search, searchErr := client.SearchOnViewStream(t.Context(), 11, &viewpb.SearchOnViewRequest{})
		query, queryErr := client.QueryOnViewStream(t.Context(), 11, &viewpb.QueryOnViewRequest{})
		_, statsErr := client.StatisticsOnView(t.Context(), 11, &viewpb.StatisticsOnViewRequest{})
		_, readHitsErr := client.ReadHitsOnView(t.Context(), 11, &viewpb.ReadHitsOnViewRequest{})
		require.Nil(t, search)
		require.Nil(t, query)
		for _, err := range []error{searchErr, queryErr, statsErr, readHitsErr} {
			var missing *viewerror.NodeSessionUnavailable
			require.ErrorAs(t, err, &missing)
			require.Equal(t, changed, missing.Changed)
			require.False(t, missing.Gone)
		}
	})
}
