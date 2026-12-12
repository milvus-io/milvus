package dag

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestScopeRefreshesWholeAttempt(t *testing.T) {
	bound, checks, wrapped, waits := 0, 0, 0, 0
	scope := RetryScope{
		Readiness: func(ctx context.Context, last error) error {
			checks++
			if checks == 2 {
				require.ErrorIs(t, last, merr.ErrQueryViewNotReady)
			}
			return nil
		},
		Invalidate: func(context.Context) { bound++ },
		OnRetry:    func(context.Context) { waits++ },
		WrapRetry:  func(ctx context.Context, run func(context.Context) error) error { wrapped++; return run(ctx) },
	}
	out := Port[int]("scan")
	scans := 0
	got, err := RunScope(t.Context(), scope, func(ctx context.Context, first bool) (*Results, error) {
		require.Equal(t, scans == 0, first)
		g, err := Compile([]Node{Source(out, func(context.Context) (Artifact[int], error) {
			scans++
			return Artifact[int]{Value: bound, Delta: Delta{ScannedTotalBytes: int64(10 * scans)}}, nil
		})}, out)
		require.NoError(t, err)
		r, err := g.Run(ctx)
		require.NoError(t, err)
		if scans == 1 {
			return r, merr.ErrQueryViewNotReady
		}
		return r, nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, wrapped)
	require.Equal(t, 1, waits)
	require.Equal(t, 2, checks)
	v, err := Get(got, out)
	require.NoError(t, err)
	require.Equal(t, 1, v)
	require.EqualValues(t, 20, got.Delta.ScannedTotalBytes)
}

func TestScopeFreezesIteratorAndBoundsRefresh(t *testing.T) {
	for _, iterator := range []bool{true, false} {
		count := 0
		scope := RetryScope{Iterator: iterator, MaxViewRefreshes: 1, Invalidate: func(context.Context) { count++ }}
		result, err := RunScope(t.Context(), scope, func(context.Context, bool) (int, error) { return 99, merr.ErrQueryViewNotReady })
		require.Zero(t, result)
		require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
		if iterator {
			require.Zero(t, count)
		} else {
			require.Equal(t, 1, count)
		}
	}
}

func TestScopeReadinessAndInconsistentRequery(t *testing.T) {
	reads, checks := 0, 0
	scope := RetryScope{
		Readiness: func(ctx context.Context, previous error) error {
			checks++
			switch checks {
			case 1:
				return merr.ErrQueryViewNotReady
			case 2:
				require.NoError(t, previous)
			case 3:
				require.ErrorIs(t, previous, merr.ErrCollectionNotLoaded)
			case 4:
				require.ErrorIs(t, previous, merr.ErrInconsistentRequery)
			}
			return nil
		},
		RetryReadiness: func(err error) bool { return err == merr.ErrQueryViewNotReady },
	}
	value, err := RunScope(t.Context(), scope, func(_ context.Context, first bool) (int, error) {
		require.Equal(t, reads == 0, first)
		reads++
		switch reads {
		case 1:
			return 0, merr.ErrCollectionNotLoaded
		case 2:
			return 0, merr.ErrInconsistentRequery
		}
		return 19, nil
	})
	require.NoError(t, err)
	require.Equal(t, 19, value)
	require.Equal(t, 3, reads)
	require.Equal(t, 4, checks)
}

func TestScopeTerminalErrors(t *testing.T) {
	for _, fail := range []error{merr.ErrCollectionNotLoaded, merr.ErrParameterInvalid, context.DeadlineExceeded} {
		v, err := RunScope(t.Context(), RetryScope{}, func(context.Context, bool) (int, error) { return 3, fail })
		require.ErrorIs(t, err, fail)
		require.Zero(t, v)
	}
	readiness := RetryScope{Readiness: func(context.Context, error) error { return merr.ErrServiceUnavailable }}
	v, err := RunScope(t.Context(), readiness, func(context.Context, bool) (int, error) { panic("unreachable") })
	require.Zero(t, v)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	v, err = RunScope(t.Context(), RetryScope{WrapRetry: func(ctx context.Context, run func(context.Context) error) error {
		require.NoError(t, run(ctx))
		return merr.ErrServiceNotReady
	}}, func(context.Context, bool) (int, error) { return 4, nil })
	require.Zero(t, v)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}

func TestScopeCancellation(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	v, err := RunScope(ctx, RetryScope{}, func(context.Context, bool) (int, error) {
		cancel(merr.ErrServiceUnavailable)
		return 4, merr.ErrInconsistentRequery
	})
	require.Zero(t, v)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	_, err = RunScope(ctx, RetryScope{}, func(context.Context, bool) (int, error) { panic("unreachable") })
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
}

// The host has a slot on entry and after return. Readiness and backoff run
// outside it; every read gets the slot even after the first read fails.
func TestSlotDuringReadOnly(t *testing.T) {
	held := true
	seen := 0
	policy := RetryScope{
		WrapReadRetry: func(ctx context.Context, loop func(context.Context, func(context.Context) error) error, read func(context.Context) error) error {
			require.True(t, held)
			held = false
			defer func() { held = true }()
			return loop(ctx, func(ctx context.Context) error {
				require.False(t, held)
				held = true
				defer func() { held = false }()
				return read(ctx)
			})
		},
		Readiness: func(context.Context, error) error { require.False(t, held); return nil },
		OnRetry:   func(context.Context) { require.False(t, held) },
	}
	v, err := RunScope(t.Context(), policy, func(context.Context, bool) (int, error) {
		require.True(t, held)
		seen++
		if seen == 1 {
			return 0, merr.ErrCollectionNotLoaded
		}
		return 23, nil
	})
	require.NoError(t, err)
	require.Equal(t, 23, v)
	require.True(t, held)
}
