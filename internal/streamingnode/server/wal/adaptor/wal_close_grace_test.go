package adaptor

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestForceCancelAfterGracefulTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := &roWALAdaptorImpl{
		availableCtx:    ctx,
		availableCancel: cancel,
	}

	cancelAvailable := w.forceCancelAfterGracefulTimeout()
	require.NoError(t, w.availableCtx.Err())

	cancelAvailable()
	select {
	case <-w.Available():
	case <-time.After(time.Second):
		t.Fatal("returned cancel function did not cancel availableCtx immediately")
	}

	// Already-canceled context returns a safe no-op without scheduling a timer.
	noop := w.forceCancelAfterGracefulTimeout()
	noop()
	require.ErrorIs(t, w.availableCtx.Err(), context.Canceled)

	// When the caller does not cancel early, the grace timer cancels availableCtx.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	w2 := &roWALAdaptorImpl{
		availableCtx:    ctx2,
		availableCancel: cancel2,
	}
	_ = w2.forceCancelAfterGracefulTimeout()
	select {
	case <-w2.Available():
	case <-time.After(4 * time.Second):
		t.Fatal("grace timer did not cancel availableCtx after graceful timeout")
	}
}
