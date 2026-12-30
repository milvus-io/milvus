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
		short := time.Now().Add(time.Second)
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
		go func() { result <- c.WaitCovered(ctx, time.Time{}, b, 160) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-result, context.Canceled)
		require.ErrorIs(t, c.WaitCovered(ctx, short, b, 100), context.Canceled)
		b.Close()
		require.ErrorIs(t, c.WaitCovered(t.Context(), short, b, 100), io.EOF)
	})
}

func TestReplicaDeadlineProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewBuffer(100)
		var c WriterClock
		c.Observe(1, 100, 120)
		ctx := t.Context()
		for _, deadline := range []time.Time{time.Now(), time.Now().Add(-time.Second)} {
			require.NoError(t, b.WaitThroughUntil(ctx, deadline, 100))
			require.NoError(t, c.WaitCovered(ctx, deadline, b, 100))
			require.NoError(t, c.WaitCovered(ctx, deadline, b, 120))
			require.ErrorIs(t, b.WaitThroughUntil(ctx, deadline, 101), context.DeadlineExceeded)
			require.ErrorIs(t, c.WaitCovered(ctx, deadline, b, 121), context.DeadlineExceeded)
		}
		deadline := time.Now().Add(time.Second)
		require.ErrorIs(t, b.WaitThroughUntil(ctx, deadline, 101), context.DeadlineExceeded)
		require.Equal(t, deadline, time.Now())
		b.Close()
		require.ErrorIs(t, b.WaitThroughUntil(ctx, deadline, 100), io.EOF)
		require.ErrorIs(t, c.WaitCovered(ctx, deadline, b, 120), io.EOF)
	})
}

func TestReplicaCoveredReadsDoNotWaitForSpill(t *testing.T) {
	b := NewBuffer(100)
	defer b.Close()
	var c WriterClock
	c.Observe(1, 100, 120)
	b.mu.Lock()
	defer b.mu.Unlock()
	c.mu.RLock()
	defer c.mu.RUnlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		deadline := time.Now().Add(time.Second)
		if b.Through() != 100 || b.WaitThroughUntil(t.Context(), deadline, 100) != nil ||
			c.WaitCovered(t.Context(), deadline, b, 120) != nil {
			t.Error("covered read failed")
		}
		b.QuerySnapshot("v", 0)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("covered reads blocked on the buffer or needed an exclusive clock lock")
	}
}

func TestReplicaReadProbeAllocations(t *testing.T) {
	b := NewBuffer(100)
	defer b.Close()
	var c WriterClock
	c.Observe(1, 100, 120)
	ctx := t.Context()
	future, expired := time.Now().Add(time.Minute), time.Now()
	allocs := testing.AllocsPerRun(100, func() {
		if b.WaitThroughUntil(ctx, future, 100) != nil || c.WaitCovered(ctx, future, b, 120) != nil {
			t.Fatal("covered read failed")
		}
		if b.WaitThroughUntil(ctx, expired, 101) != context.DeadlineExceeded ||
			c.WaitCovered(ctx, expired, b, 121) != context.DeadlineExceeded {
			t.Fatal("expired probe did not time out")
		}
	})
	require.Zero(t, allocs)
}

func TestReplicaPendingWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c WriterClock
		b := NewBuffer(100)
		deadline := time.Now().Add(time.Second)
		result := make(chan error, 2)
		ctx, cancel := context.WithCancel(t.Context())
		go func() { result <- b.WaitThroughUntil(ctx, deadline, 101) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-result, context.Canceled)

		go func() { result <- c.WaitCovered(t.Context(), deadline, b, 101) }()
		synctest.Wait()
		b.Observe(nil, 101)
		require.NoError(t, <-result)
		go func() { result <- c.WaitCovered(t.Context(), deadline, b, 102) }()
		go func() { result <- b.WaitThroughUntil(t.Context(), deadline, 102) }()
		synctest.Wait()
		b.Close()
		require.ErrorIs(t, <-result, io.EOF)
		require.ErrorIs(t, <-result, io.EOF)
	})
}
