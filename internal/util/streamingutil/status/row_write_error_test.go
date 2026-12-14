package status

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRowWriteDecodeErrorStopsPermanentRetries(t *testing.T) {
	for _, cause := range []error{message.ErrMalformedBody, merr.WrapErrServiceInternalMsg("request row mapping mismatch"), merr.ErrIoPermissionDenied, errors.New("cipher plugin failure")} {
		err := RowWriteDecodeError(t.Context(), cause)
		require.ErrorIs(t, err, cause)
		require.True(t, AsStreamingError(err).IsUnrecoverable())
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, RowWriteDecodeError(ctx, merr.ErrIoPermissionDenied), context.Canceled)
	require.ErrorIs(t, RowWriteDecodeError(t.Context(), merr.ErrServiceUnavailable), merr.ErrServiceUnavailable)
}
