package replica

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWriterClockCoverage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c WriterClock
		b := NewBuffer(100)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		short, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		result := make(chan error, 1)
		go func() { result <- c.WaitCovered(ctx, short, b, 150) }()
		synctest.Wait()
		c.Observe(2, 110, 150)
		synctest.Wait()
		require.Empty(t, result)
		c.Observe(2, 90, 140)
		c.Observe(1, 100, 200)
		c.Reset(1)
		synctest.Wait()
		require.Empty(t, result)
		b.Observe(nil, 110)
		require.NoError(t, <-result)
		c.Reset(2)
		go func() { result <- c.WaitCovered(ctx, short, b, 150) }()
		synctest.Wait()
		require.Empty(t, result)
		c.Observe(2, 110, 160)
		require.NoError(t, <-result)
		c.Observe(3, 100, 120)
		require.ErrorIs(t, c.WaitCovered(ctx, short, b, 150), context.DeadlineExceeded)
		require.NoError(t, c.WaitCovered(ctx, short, b, 110))
		go func() { result <- c.WaitCovered(ctx, t.Context(), b, 160) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-result, context.Canceled)
		require.ErrorIs(t, c.WaitCovered(ctx, short, b, 100), context.Canceled)
		b.Close()
		require.ErrorIs(t, c.WaitCovered(t.Context(), short, b, 100), io.EOF)
	})
}
