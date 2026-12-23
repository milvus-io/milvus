package queryclient

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/views/qviews"
)

type (
	mirrorRaceKey     struct{}
	mirrorDeadlineKey struct{}
)

// raceMirror publishes the first successful branch. Only the optional target
// may outlive the foreground request, bounded by the timeout supplied by SN.
func raceMirror[T any](ctx, clientCtx context.Context, source *plannedShard,
	run func(context.Context, *plannedShard, *batchResponses[T]) error,
) attemptResult[*batchResponses[T]] {
	mirror := source.mirror
	plan := mirror.Target.Plan
	target := &plannedShard{
		response: mirror.Target, routing: source.routing,
		plan: retainShardPlan(mirror.Target, qviews.FromProtoShardID(plan.ShardId), workNodesFromPlan(plan), source.plan.walReplica),
	}
	timeout := time.Duration(mirror.GetWarmupTimeoutMs()) * time.Millisecond
	// Both plans can borrow the same payload bytes after restoration.
	ctx = context.WithValue(ctx, mirrorRaceKey{}, true)
	primaryCtx, cancelPrimary := context.WithCancel(ctx)
	defer cancelPrimary()
	mirrorCtx, cancelMirror := context.WithCancel(context.WithoutCancel(ctx))
	var stopClientCancel func() bool
	if clientCtx != nil {
		stopClientCancel = context.AfterFunc(clientCtx, cancelMirror)
	}
	cleanup := func() {
		if stopClientCancel != nil {
			stopClientCancel()
		}
		cancelMirror()
	}
	detached := false
	defer func() {
		if !detached {
			cleanup()
		}
	}()
	// A filter RPC can still be in flight when the source wins. Subsequent
	// fanouts then run as background work without the old admission budget.
	var foreground atomic.Pointer[time.Time]
	if deadline, ok := ctx.Deadline(); ok {
		foreground.Store(&deadline)
		mirrorCtx = context.WithValue(mirrorCtx, mirrorDeadlineKey{}, &foreground)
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
	launch(primaryCtx, source, false)
	buffer := launch(mirrorCtx, target, true)
	var primary, mirrorRes attemptResult[*batchResponses[T]]
	for remaining := 2; remaining > 0; remaining-- {
		select {
		case <-ctx.Done():
			return attemptResult[*batchResponses[T]]{plan: source.plan, err: ctx.Err()}
		case completed := <-done:
			if err := ctx.Err(); err != nil {
				completed.result.err = err
				return completed.result
			}
			if completed.mirror {
				mirrorRes = completed.result
			} else {
				primary = completed.result
			}
			if completed.result.err != nil {
				continue
			}
			if completed.mirror {
				return completed.result
			}
			buffer.discard()
			if remaining == 2 && timeout > 0 {
				detached = true
				foreground.Store(nil)
				deadline := time.AfterFunc(timeout, cancelMirror)
				go func() {
					<-done
					deadline.Stop()
					cleanup()
				}()
			}
			return completed.result
		}
	}
	if isOverloadErr(primary.err) && !isOverloadErr(mirrorRes.err) && retryableQueryError(mirrorRes.err) {
		return mirrorRes
	}
	return primary
}
