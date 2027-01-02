package base

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

func TestLoggingUnaryInterceptorOmitsCredentials(t *testing.T) {
	sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "info"})
	interceptor := LoggingUnaryInterceptor()
	create := milvusclient.NewCreateUserOption("user", "dummy-create").Request()
	update := milvusclient.NewUpdatePasswordOption("user", "dummy-old", "dummy-new").Request()
	for method, req := range map[string]proto.Message{
		"CreateCredential": create,
		"UpdateCredential": update,
	} {
		original := proto.Clone(req)
		called := false
		invoke := func(_ context.Context, _ string, got, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
			called = true
			require.Same(t, req, got)
			require.True(t, proto.Equal(original, req))
			return nil
		}
		err := interceptor(t.Context(), "/milvus.proto.milvus.MilvusService/"+method, req, nil, nil, invoke)
		require.NoError(t, err)
		require.True(t, called)
		require.Contains(t, sink.String(), method)
	}
	for _, value := range []string{"dummy-", create.GetPassword(), update.GetOldPassword(), update.GetNewPassword()} {
		require.NotContains(t, sink.String(), value)
	}
}
