package dag

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// RetryScope binds the recovery policy of one logical query. Readiness checks
// the replica directory and can force a cold load after a confirmed release.
// A DML caller can also retry transient readiness failures and use WrapRetry
// to release and restore its host admission slot around the retry loop.
type RetryScope struct {
	// WrapReadRetry runs the retry loop with a host-provided read callback.
	// The host may hold an execution slot during reads and release it during waits.
	WrapReadRetry    func(context.Context, func(context.Context, func(context.Context) error) error, func(context.Context) error) error
	Iterator         bool
	MaxViewRefreshes int
	Readiness        func(context.Context, error) error
	RetryReadiness   func(error) bool
	Invalidate       func(context.Context)
	OnRetry          func(context.Context)
	WrapRetry        func(context.Context, func(context.Context) error) error
}

// RunScope binds and executes a new attempt within run. The first flag lets
// callers count a user request exactly once. Only a successful run and host
// slot restoration publish a result; every other attempt loses its artifacts.
func RunScope[T any](ctx context.Context, scope RetryScope, run func(context.Context, bool) (T, error)) (T, error) {
	var result T
	first := true
	refreshes := 0
	if scope.MaxViewRefreshes <= 0 {
		scope.MaxViewRefreshes = 3
	}
	read := func(ctx context.Context) error {
		value, err := run(ctx, first)
		first = false
		if err == nil {
			result = value
		}
		return err
	}
	loop := func(ctx context.Context, attempt func(context.Context) error) error {
		var previousRead, terminal error
		err := retry.Handle(ctx, func() (bool, error) {
			again := false
			terminal = nil
			if err := context.Cause(ctx); err != nil {
				return false, err
			}
			if scope.Readiness != nil {
				terminal = scope.Readiness(ctx, previousRead)
			}
			if terminal != nil {
				again = scope.RetryReadiness != nil && scope.RetryReadiness(terminal)
			} else {
				err := attempt(ctx)
				if err == nil {
					return false, nil
				}
				previousRead, terminal = err, err
				if ctx.Err() != nil || merr.IsCanceledOrTimeout(err) || merr.GetErrorType(err) == merr.InputError {
					return false, err
				}
				switch {
				case errors.Is(err, merr.ErrQueryViewNotReady):
					if !scope.Iterator && refreshes < scope.MaxViewRefreshes && scope.Invalidate != nil {
						scope.Invalidate(ctx)
						refreshes++
						again = true
					}
				case errors.Is(err, merr.ErrCollectionNotLoaded):
					again = scope.Readiness != nil
				case errors.Is(err, merr.ErrInconsistentRequery):
					again = true
				}
			}
			if again && scope.OnRetry != nil {
				scope.OnRetry(ctx)
			}
			return again, terminal
		})
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		// retry.Handle may return the preceding failure when the last attempt
		// encountered a child deadline. Preserve the terminal attempt's cause.
		if terminal != nil {
			return terminal
		}
		return err
	}
	runLoop := func(ctx context.Context) error {
		if scope.WrapReadRetry != nil {
			return scope.WrapReadRetry(ctx, loop, read)
		}
		return loop(ctx, read)
	}
	var err error
	if scope.WrapRetry != nil {
		err = scope.WrapRetry(ctx, runLoop)
	} else {
		err = runLoop(ctx)
	}
	if err != nil {
		var zero T
		return zero, err
	}
	return result, nil
}
