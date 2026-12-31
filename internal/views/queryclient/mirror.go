package queryclient

import (
	"context"
	"sync/atomic"
	"time"
)

// raceMirror publishes the first successful branch. Only the optional target
// may outlive the foreground request, bounded by the timeout supplied by SN.
func raceMirror[T any](ctx context.Context, s *shardExecutor, source *plannedShard,
	run func(context.Context, *plannedShard, *batchResponses[T]) error,
) attemptResult[*batchResponses[T]] {
	target := prepareRoute(source.mirror, dispatchOptions{scope: source.opts.scope, clonePayload: true})
	timeout := time.Duration(source.warmupTimeoutMs) * time.Millisecond
	// Both plans can borrow the same payload bytes after restoration.
	source.opts.clonePayload = true
	primaryCtx, cancelPrimary := context.WithCancel(ctx)
	defer cancelPrimary()
	mirrorCtx, cancelMirror := context.WithCancel(WithQueryRetryContext(context.WithoutCancel(ctx), nil))
	var stopClientCancel func() bool
	if s.ctx != nil {
		stopClientCancel = context.AfterFunc(s.ctx, cancelMirror)
	}
	cleanup := func() {
		if stopClientCancel != nil {
			stopClientCancel()
		}
		cancelMirror()
	}
	// A filter RPC can still be in flight when the source wins. Subsequent
	// fanouts then run as background work without the old admission budget.
	var foreground atomic.Pointer[time.Time]
	if deadline, ok := ctx.Deadline(); ok {
		foreground.Store(&deadline)
		target.opts.mirrorDeadline = &foreground
	}
	// Buffered results let a canceled loser exit independently after the winner returns.
	type completion struct {
		result attemptResult[*batchResponses[T]]
		mirror bool
	}
	done := make(chan completion, 2)
	launch := func(ctx context.Context, a *plannedShard, background bool) *batchResponses[T] {
		responses := &batchResponses[T]{}
		go func() {
			err := run(ctx, a, responses)
			done <- completion{result: attemptResult[*batchResponses[T]]{plan: a.plan, err: err, value: responses}, mirror: background}
		}()
		return responses
	}
	detach := false
	var gates [2]failureGate
	source.opts.gate, target.opts.gate = &gates[0], &gates[1]
	defer func() {
		for i := range gates {
			gates[i].freezeAndReplay(ctx, source.opts.observation, s.breaker)
		}
		if !detach {
			cleanup()
			return
		}
		// Drop the foreground deadline only after both gates have closed.
		foreground.Store(nil)
		deadline := time.AfterFunc(timeout, cancelMirror)
		go func() {
			<-done
			deadline.Stop()
			cleanup()
		}()
	}()
	launch(primaryCtx, source, false)
	buffer := launch(mirrorCtx, target, true)
	var primaryErr, mirrorErr error
	for remaining := 2; remaining > 0; remaining-- {
		select {
		case <-ctx.Done():
			return attemptResult[*batchResponses[T]]{plan: source.plan, err: ctx.Err()}
		case completed := <-done:
			if err := ctx.Err(); err != nil {
				completed.result.err = err
				return completed.result
			}
			if completed.result.err != nil {
				if completed.mirror {
					mirrorErr = completed.result.err
				} else {
					primaryErr = completed.result.err
				}
				continue
			}
			if completed.mirror {
				return completed.result
			}
			buffer.discard()
			detach = remaining == 2 && timeout > 0
			return completed.result
		}
	}
	// Only dual failure reaches this point. A mixed failure cannot authorize
	// the one overload switch, even when QN overload wins arbitration.
	err := selectFailure(ctx, []error{primaryErr, mirrorErr})
	if classifyQueryError(err) == queryQNOverload &&
		(classifyQueryError(primaryErr) != queryQNOverload || classifyQueryError(mirrorErr) != queryQNOverload) {
		source.hasDifferentReplica = false
	}
	return attemptResult[*batchResponses[T]]{plan: source.plan, err: err}
}
