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
func (result *streamResult[T]) publish(groups []*workerGroup[T], first []firstChunk[T], params *shardExecParams, plan *ShardPlan) {
	result.streams = make([]reduce.ReduceStream[T], len(groups))
	var remaining atomic.Int32
	remaining.Store(int32(len(groups)))
	for i, group := range groups {
		var stream reduce.ReduceStream[T] = group
		if first != nil {
			var onClose func()
			if params.hybrid {
				cancel := result.streamCancel
				onClose = func() {
					if remaining.Add(-1) == 0 {
						cancel()
					}
				}
			}
			stream = ha.NewPrimedReduceStream[T](group, first[i].value, first[i].err, onClose)
		}
		if params.hybrid {
			if round := params.round; round != nil {
				observation := shardReceiveFailure{
					key: params.retryState.key, replicaID: result.replicaID,
					hedgeSent: result.hedgeSent, hasAlternative: result.hasAlternative,
					wasOverloadSwitch: params.retryState.overload != nil,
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
	params.streaming = true
	params.selection = s.selectionConfig()
	if setupCtx == nil {
		setupCtx = ctx
	} else {
		setupCtx = WithQueryRetryContext(setupCtx, QueryRetryContextFromContext(ctx))
	}
	var cancel context.CancelFunc
	if !params.hybrid {
		ctx, cancel = commonctx.MergeContext(ctx, s.ctx)
		if register != nil {
			register(cancel)
		}
		register = nil
	}
	retry := &shardRetryState{}
	params.retryState = retry
	var current streamResult[T]
	params.execute = func(execCtx context.Context, a *plannedShard) (*ShardPlan, error) {
		cfg, key, started := params.selection, retry.key, retry.attemptStarted
		sample := func() {
			now := time.Now()
			s.qnStats.RecordShard(key.collectionID, now, now.Sub(started), cfg.Decay)
		}
		if cfg.HedgeEnabled && a.hasDifferentReplica && retry.overload == nil && retry.retry.CanClaimExecHedge(key) {
			result := runStreamHedge(execCtx, ctx, s, params, a, open)
			if result.err == nil {
				current = result.value
				if register != nil {
					register(current.streamCancel)
				}
				sample()
			}
			return result.plan, result.err
		}
		attemptCtx := ctx
		var stop context.CancelFunc
		if !params.hybrid {
			attemptCtx, stop = context.WithCancel(ctx)
		}
		groups, err := open(execCtx, attemptCtx, a, register)
		if err != nil {
			if stop != nil {
				stop()
			}
			return a.plan, err
		}
		current = streamResult[T]{
			streamCancel: stop, replicaID: a.plan.ShardID.ReplicaID, hasAlternative: a.hasDifferentReplica,
		}
		observeFirstChunks(execCtx, groups, a, sample)
		current.publish(groups, nil, params, a.plan)
		return a.plan, nil
	}
	plan, err := s.executeShard(setupCtx, channel, params)
	if err != nil {
		if cancel != nil {
			cancel()
		}
		return nil, nil, err
	}
	if params.hybrid {
		return current.streams, plan, nil
	}
	published := *plan
	shard := &shardReduceStream[T]{
		stream: current.streams[0], ctx: ctx, cancel: cancel, workerCancel: current.streamCancel, plan: &published,
		restart: func(err error) (reduce.ReduceStream[T], context.CancelFunc, *ShardPlan, error) {
			if err := retry.prepareRetry(ctx, err); err != nil {
				return nil, nil, nil, err
			}
			next, err := s.executeShard(ctx, channel, params)
			return current.streams[0], current.streamCancel, next, err
		},
	}
	return []reduce.ReduceStream[T]{shard}, &published, nil
}
