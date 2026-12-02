package replica

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
)

func TestDrainWriterAdmission(t *testing.T) {
	var gate Admission
	require.True(t, gate.Enter())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, gate.Drain(ctx), context.Canceled)
	require.False(t, gate.Enter())
	gate.Leave()
	require.NoError(t, gate.Drain(t.Context()))
	require.False(t, gate.Enter())
	var empty Admission
	require.NoError(t, empty.Drain(t.Context()))
}

func TestPersistenceDrainOutlivesCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewPersistenceAdmission(t.Context())
		op, done, entered := g.Begin(t.Context())
		require.True(t, entered)
		disconnected, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, g.Drain(disconnected, time.Second), context.Canceled)
		_, _, entered = g.Begin(t.Context())
		require.False(t, entered)
		result := make(chan error, 1)
		go func() { result <- g.Drain(t.Context(), time.Hour) }()
		time.Sleep(time.Second)
		synctest.Wait()
		require.ErrorIs(t, op.Err(), context.Canceled)
		select {
		case <-result:
			t.Fatal("drain returned before the canceled operation released its admission")
		default:
		}
		done()
		require.True(t, status.IsHandoffForced(<-result))
		require.True(t, status.IsHandoffForced(g.Drain(t.Context(), time.Hour)))
	})
}
