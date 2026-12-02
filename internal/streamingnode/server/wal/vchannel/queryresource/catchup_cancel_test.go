package queryresource

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
)

type canceledCatchupModule struct {
	recordingModule
	cancel  context.CancelFunc
	applied int
}

func (m *canceledCatchupModule) ApplyCatchupEvent(ctx context.Context, _ walview.VChannelResourceEvent) error {
	m.applied++
	m.cancel()
	return ctx.Err()
}

func TestInitializeCancellationDuringCatchupDoesNotPublishReady(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	module := &canceledCatchupModule{cancel: cancel}
	r := NewQueryRuntime(module)
	defer r.Close()
	for range 2 {
		require.True(t, r.ObserveEvent(ctx, walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 1}}))
	}
	require.ErrorIs(t, r.Initialize(ctx, walview.VChannelWALView{}), context.Canceled)
	require.Equal(t, 1, module.applied)
	require.Equal(t, queryRuntimePreparing, r.state)
	require.Empty(t, module.advances)
}
