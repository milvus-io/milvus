package milvusclient

import (
	"context"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

type ClientSuite struct {
	MockSuiteBase
}

func (s *ClientSuite) TestNewClient() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("authority preserves caller dial options", func() {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		cfg := &ClientConfig{
			Address:       "bufnet",
			EnableTLSAuth: true, // The plaintext server requires the caller's credentials override.
			DialOptions: []grpc.DialOption{
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(s.mockDialer),
				grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
					ctx = metadata.AppendToOutgoingContext(ctx, "caller-header", "present")
					return invoker(ctx, method, req, reply, cc, opts...)
				}),
			},
		}
		cfg.WithGrpcAuthority("first.example.com").WithGrpcAuthority("second.example.com")
		c, err := New(ctx, cfg)
		s.Require().NoError(err)
		defer c.Close(ctx)

		s.mock.AssertCalled(s.T(), "Connect", mock.MatchedBy(func(ctx context.Context) bool {
			md, _ := metadata.FromIncomingContext(ctx)
			return slices.Equal(md.Get(":authority"), []string{"second.example.com"}) &&
				slices.Equal(md.Get("caller-header"), []string{"present"})
		}), mock.Anything)
	})

	s.Run("empty_addr", func() {
		_, err := New(ctx, &ClientConfig{})
		s.Error(err)
		s.T().Log(err)
	})
}

type trackingConn struct {
	net.Conn
	onClose func()
	once    sync.Once
}

func (c *trackingConn) Close() error {
	c.once.Do(c.onClose)
	return c.Conn.Close()
}

func (s *ClientSuite) TestNewClientClosesConnWhenConnectRPCFails() {
	ctx := context.Background()

	// Count underlying connections handed to gRPC so the test can observe
	// whether the ClientConn is actually closed, not just dereferenced.
	var openConns atomic.Int32
	dialer := func(ctx context.Context, addr string) (net.Conn, error) {
		conn, err := s.mockDialer(ctx, addr)
		if err != nil {
			return nil, err
		}
		openConns.Add(1)
		return &trackingConn{Conn: conn, onClose: func() { openConns.Add(-1) }}, nil
	}

	// Drop the Maybe() Connect expectation installed by SetupTest, then make
	// the Connect RPC fail with a non-retryable code (Unauthenticated is not in
	// retryableCodes, so the RetryInterceptor does not retry it and no backoff
	// delays the test). The deferred resetMock restores the default Connect
	// expectation on normal return or early Require failure: SetupTest calls
	// New() (which invokes Connect) before re-registering setupConnect, so a
	// suite left without its default expectation would break every test that
	// runs after this one.
	defer s.resetMock()
	s.mock.ExpectedCalls = nil
	s.mock.Calls = nil
	s.mock.EXPECT().Connect(mock.Anything, mock.AnythingOfType("*milvuspb.ConnectRequest")).
		Return(nil, status.Error(codes.Unauthenticated, "invalid credential")).Once()

	_, err := New(ctx, &ClientConfig{
		Address: "bufnet",
		DialOptions: []grpc.DialOption{
			grpc.WithBlock(),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(dialer),
		},
	})
	s.Require().Error(err)

	// New() returns nil on failure, so the caller has no handle to Close the
	// dialed conn; it must have been closed inside connect().
	s.Eventually(func() bool {
		return openConns.Load() == 0
	}, 3*time.Second, 50*time.Millisecond)
}

func TestClient(t *testing.T) {
	suite.Run(t, new(ClientSuite))
}

func (s *ClientSuite) TestExecuteDQLDoesNotReplayBatch() {
	for _, tc := range []struct {
		name    string
		status  *commonpb.Status
		results []*milvuspb.DQLResult
	}{
		{name: "response too large", status: &commonpb.Status{Code: 1102, ErrorCode: commonpb.ErrorCode_IllegalArgument}},
		{name: "operator canceled", status: &commonpb.Status{Code: 3002, ErrorCode: commonpb.ErrorCode_UnexpectedError}},
		{name: "batch queue full", status: &commonpb.Status{Code: 4, ErrorCode: commonpb.ErrorCode_UnexpectedError, Retriable: true}},
		{
			name:   "rate-limited item",
			status: merr.Success(),
			results: []*milvuspb.DQLResult{
				{Status: &commonpb.Status{Code: rateLimitModernCode, ErrorCode: commonpb.ErrorCode_RateLimit, Retriable: true}},
			},
		},
	} {
		s.Run(tc.name, func() {
			s.resetMock()
			want := &milvuspb.ExecuteDQLResponse{Status: tc.status, Results: tc.results}
			s.mock.EXPECT().ExecuteDQL(mock.Anything, mock.Anything).Return(want, nil).Once()
			// Let an unexpected replay finish so the call count reports it.
			s.mock.EXPECT().ExecuteDQL(mock.Anything, mock.Anything).Return(&milvuspb.ExecuteDQLResponse{Status: merr.Success()}, nil).Maybe()

			got, err := s.client.GetService().ExecuteDQL(s.T().Context(), &milvuspb.ExecuteDQLRequest{})
			s.Require().NoError(err)
			s.mock.AssertNumberOfCalls(s.T(), "ExecuteDQL", 1)
			s.Equal(tc.status.GetCode(), merr.Code(merr.CheckRPCCall(got, err)))
			s.True(proto.Equal(want, got))
		})
	}
}
