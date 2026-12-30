package queryclient

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	commonctx "github.com/milvus-io/milvus/pkg/v3/util/contextutil"
)

// Planning and filter RPCs end with setup. Successful worker streams outlive it.
type streamOpener[T any] func(planCtx, streamCtx context.Context, a *plannedShard, register func(context.CancelFunc)) ([]*workerGroup[T], error)

type streamResult[T any] struct {
	streams        []reduce.ReduceStream[T]
	streamCancel   context.CancelFunc
	replicaID      int64
	hedgeSent      bool
	hasAlternative bool
}

// Only the foreground installs receive hooks. A priming failure belongs to
// setup and cannot authorize a whole-request retry in a later receive round.
func (result *streamResult[T]) publish(groups []*workerGroup[T], first []firstChunk[T], params *shardExecParams, retry *shardRetryState, plan *ShardPlan) {
	result.streams = make([]reduce.ReduceStream[T], len(groups))
	var remaining atomic.Int32
	remaining.Store(int32(len(groups)))
	for i, group := range groups {
		var stream reduce.ReduceStream[T] = group
		if first != nil {
			var onClose func()
			if params.mode == execHybrid {
				cancel := result.streamCancel
				onClose = func() {
					if remaining.Add(-1) == 0 {
						cancel()
					}
				}
			}
			stream = ha.NewPrimedReduceStream[T](group, first[i].value, first[i].err, onClose)
		}
		if params.mode == execHybrid {
			if round := params.round; round != nil {
				observation := shardReceiveFailure{
					key: retry.key, replicaID: result.replicaID,
					hedgeSent: result.hedgeSent, hasAlternative: result.hasAlternative,
					wasOverloadSwitch: retry.overload != nil,
				}
				group.onFailure = func(err error) {
					failure := observation
					failure.err = err
					round.record(failure)
				}
			}
			stream = &shardReduceStream[T]{stream: stream, ctx: group.ctx, cancel: group.cancel, plan: plan}
		}
		result.streams[i] = stream
	}
}

func streamShard[T any](ctx, setupCtx context.Context, register func(context.CancelFunc), s *shardExecutor,
	channel string, params *shardExecParams, open streamOpener[T],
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
	dispatch := func(execCtx context.Context, a *plannedShard, started time.Time) attemptResult[streamResult[T]] {
		cfg, key := params.selection, retry.key
		sample := func() {
			now := time.Now()
			s.qnStats.RecordShard(key.collectionID, now, now.Sub(started), cfg.Decay)
		}
		if cfg.HedgeEnabled && a.hasDifferentReplica && retry.overload == nil && retry.retry.CanClaimExecHedge(key) {
			result := runStreamHedge(execCtx, ctx, s, params, retry, a, open)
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
			return attemptResult[streamResult[T]]{plan: a.plan, err: err}
		}
		current := streamResult[T]{
			streamCancel: stop, replicaID: a.plan.ShardID.ReplicaID, hasAlternative: a.hasDifferentReplica,
		}
		observeFirstChunks(execCtx, groups, a, sample)
		current.publish(groups, nil, params, retry, a.plan)
		return attemptResult[streamResult[T]]{plan: a.plan, value: current}
	}
	result := executeShard(setupCtx, s, channel, params, retry, dispatch)
	if result.err != nil {
		if cancel != nil {
			cancel()
		}
		return nil, nil, result.err
	}
	current, plan := result.value, result.plan
	if params.mode == execHybrid {
		return current.streams, plan, nil
	}
	published := *plan
	shard := &shardReduceStream[T]{
		stream: current.streams[0], ctx: ctx, cancel: cancel, workerCancel: current.streamCancel, plan: &published,
		restart: func(err error) (reduce.ReduceStream[T], context.CancelFunc, *ShardPlan, error) {
			if err := retry.prepareRetry(ctx, err); err != nil {
				return nil, nil, nil, err
			}
			next := executeShard(ctx, s, channel, params, retry, dispatch)
			if next.err != nil {
				return nil, nil, nil, next.err
			}
			return next.value.streams[0], next.value.streamCancel, next.plan, nil
		},
	}
	return []reduce.ReduceStream[T]{shard}, &published, nil
}
