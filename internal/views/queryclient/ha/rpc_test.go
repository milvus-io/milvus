package ha

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestHedgeBusinessCause(t *testing.T) {
	require.True(t, IsInputError(status.Error(codes.InvalidArgument, "invalid")))
	require.True(t, IsInputError(merr.ErrParameterInvalid))
	require.False(t, IsInputError(merr.ErrServiceUnavailable))
	for _, cause := range []error{merr.ErrParameterInvalid, context.Canceled, context.DeadlineExceeded} {
		st, err := status.New(codes.Unknown, "rpc").WithDetails(merr.Status(cause))
		require.NoError(t, err)
		require.True(t, errors.Is(BusinessCause(st.Err()), cause))
		require.Equal(t, cause == merr.ErrParameterInvalid, IsInputError(st.Err()))
	}
	untouched := status.Error(codes.Unavailable, "unavailable")
	require.Same(t, untouched, BusinessCause(untouched))
}
