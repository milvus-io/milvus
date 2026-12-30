package queryclient

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/util/reduce"
	commonctx "github.com/milvus-io/milvus/pkg/v3/util/contextutil"
)

// Planning and filter RPCs end with setup. Successful worker streams outlive it.
type streamOpener[T any] func(planCtx, streamCtx context.Context, a *plannedShard, register func(context.CancelFunc)) ([]*workerGroup[T], error)

// Only the foreground publishes an opened attempt. A hedged winner has
// already consumed a first chunk (possibly EOF) from every group.
type openedStream[T any] struct {
	groups         []*workerGroup[T]
	first          []firstChunk[T]
	streamCancel   context.CancelFunc
	hedgeSent      bool
	hasAlternative bool
}

func streamShard[T any](ctx, setupCtx context.Context, register func(context.CancelFunc), s *shardExecutor,
	channel string, params *shardExecParams, round *hybridReceiveRound, open streamOpener[T],
) ([]reduce.ReduceStream[T], *ShardPlan, error) {
	ctx = s.withRetryContext(ctx)
	if setupCtx == nil {
		setupCtx = ctx
	} else {
		setupCtx = WithQueryRetryContext(setupCtx, QueryRetryContextFromContext(ctx))
	}
	var cancel context.CancelFunc
	if params.mode == execStream {
		ctx, cancel = commonctx.MergeContext(ctx, s.ctx)
		if register != nil {
			register(cancel)
		}
		register = nil
	}
	retry := &shardRetryState{}
	dispatch := func(execCtx context.Context, a *plannedShard, started time.Time) attemptResult[openedStream[T]] {
		cfg, key := params.selection, retry.key
		sample := func() {
			now := time.Now()
			s.qnStats.RecordShard(key.collectionID, now, now.Sub(started), cfg.Decay)
		}
		if cfg.HedgeEnabled && a.hasDifferentReplica && retry.overload == nil && retry.retry.CanClaimExecHedge(key) {
			result := runStreamHedge(execCtx, ctx, s, cfg, retry, a, open)
			if result.err == nil {
				if register != nil {
					register(result.value.streamCancel)
				}
				sample()
			}
			return result
		}
		attemptCtx := ctx
		var stop context.CancelFunc
		if params.mode == execStream {
			attemptCtx, stop = context.WithCancel(ctx)
		}
		groups, err := open(execCtx, attemptCtx, a, register)
		if err != nil {
			if stop != nil {
				stop()
			}
			return attemptResult[openedStream[T]]{plan: a.plan, err: err}
		}
		observeFirstChunks(execCtx, groups, a, sample)
		return attemptResult[openedStream[T]]{plan: a.plan, value: openedStream[T]{
			groups: groups, streamCancel: stop, hasAlternative: a.hasDifferentReplica,
		}}
	}
	setup := func(planCtx context.Context) attemptResult[openedStream[T]] {
		return executeShard(planCtx, s, channel, params, retry, dispatch)
	}
	result := setup(setupCtx)
	if result.err != nil {
		if cancel != nil {
			cancel()
		}
		return nil, nil, result.err
	}
	if params.mode == execHybrid {
		return result.value.publishHybrid(result.plan, round, retry), result.plan, nil
	}
	shard := result.value.publishSingle(ctx, cancel, result.plan, retry, setup)
	return []reduce.ReduceStream[T]{shard}, shard.plan, nil
}
