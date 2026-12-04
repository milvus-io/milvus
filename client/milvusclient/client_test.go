package milvusclient

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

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

func TestClient(t *testing.T) {
	suite.Run(t, new(ClientSuite))
}

func (s *ClientSuite) TestExecuteDQLDoesNotRetryParameterTooLarge() {
	const parameterTooLarge = 1102
	s.mock.EXPECT().ExecuteDQL(mock.Anything, mock.Anything).Return(&milvuspb.ExecuteDQLResponse{
		Status: &commonpb.Status{Code: parameterTooLarge, Reason: "ExecuteDQL response exceeds quotaAndLimits.limits.maxOutputSize"},
	}, nil).Once()
	response, err := s.client.GetService().ExecuteDQL(s.T().Context(), &milvuspb.ExecuteDQLRequest{})
	s.Require().NoError(err)
	s.EqualValues(parameterTooLarge, merr.Code(merr.CheckRPCCall(response, err)))
	s.Empty(response.GetResults())
	s.mock.AssertNumberOfCalls(s.T(), "ExecuteDQL", 1)
}
