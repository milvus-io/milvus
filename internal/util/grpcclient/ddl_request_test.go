package grpcclient

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestDDLAlterStatusRetry(t *testing.T) {
	for _, test := range []struct {
		name     string
		first    error
		attempts int
	}{
		{"retryable", merr.ErrServiceUnavailable, 2},
		{"invalid", merr.WrapErrParameterInvalidMsg("invalid schema"), 1},
		{"ok", nil, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := &ClientBase[rootcoordpb.RootCoordClient]{MaxAttempts: 2, grpcClient: &clientConnWrapper[rootcoordpb.RootCoordClient]{}}
			calls := 0
			invoke := func(_ rootcoordpb.RootCoordClient) (any, error) {
				calls++
				if calls == 1 {
					return &milvuspb.AlterCollectionSchemaResponse{AlterStatus: merr.Status(test.first)}, nil
				}
				return &milvuspb.AlterCollectionSchemaResponse{AlterStatus: merr.Success()}, nil
			}
			out, err := c.ReCall(t.Context(), invoke)
			require.NoError(t, err)
			require.Equal(t, test.attempts, calls)
			st := out.(*milvuspb.AlterCollectionSchemaResponse).GetAlterStatus()
			if test.attempts == 1 && test.first != nil {
				require.ErrorIs(t, merr.Error(st), merr.ErrParameterInvalid)
			} else {
				require.True(t, merr.Ok(st))
			}
			canceled, cancel := context.WithCancel(t.Context())
			cancel()
			_, err = c.ReCall(canceled, invoke)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, test.attempts, calls)
		})
	}
}
