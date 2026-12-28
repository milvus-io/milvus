package broadcast

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestDDLAdmissionShutdown(t *testing.T) {
	op := &ddlrequest.Operation{}
	ctx := ddlrequest.Attach(t.Context(), op)
	require.NoError(t, admissionError(ctx, nil))
	require.ErrorIs(t, admissionError(ctx, context.Canceled), context.Canceled)
	require.False(t, op.Interrupted)
	require.ErrorIs(t, admissionError(ctx, status.NewOnShutdownError("closing")), merr.ErrServiceUnavailable)
	require.True(t, op.Interrupted)
	require.False(t, op.Registered)
}
