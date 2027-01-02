package inspector

import (
	"context"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// All state is guarded by inspector.barrierMu. A state belongs to one WAL
// registration; waiters do not survive a change of owner. WAB retains published
// volatile progress until consumed, so Inspector need not carry old scopes.
type barrierState struct {
	ctx      context.Context
	cancel   context.CancelFunc
	waiters  map[*barrierWaiter]struct{}
	revision uint64
}

type barrierWaiter struct {
	vchannel string
	timetick uint64
	done     chan struct{}
	missed   chan struct{} // a finished sync left this replica waiter uncovered
}

func (s *timeTickSyncInspectorImpl) EnsureBarrier(ctx context.Context, channel types.PChannelInfo, vchannel string, timetick uint64) error {
	if timetick == 0 || vchannel == "" {
		return merr.WrapErrServiceInternalMsg("query barrier requires a vchannel and timestamp")
	}
	s.barrierMu.Lock()
	state := s.barriers[channel]
	s.barrierMu.Unlock()
	if state == nil {
		return status.NewOnShutdownError("query barrier WAL is unavailable: %s", channel.Name)
	}
	if err := s.waitConfirmed(ctx, state, channel, timetick); err != nil {
		return err
	}
	waiter := &barrierWaiter{vchannel: vchannel, timetick: timetick, done: make(chan struct{}), missed: make(chan struct{}, 1)}
	s.barrierMu.Lock()
	if state.ctx.Err() != nil {
		s.barrierMu.Unlock()
		return status.NewOnShutdownError("query barrier WAL is unavailable: %s", channel.Name)
	}
	state.waiters[waiter] = struct{}{}
	state.revision++
	s.barrierMu.Unlock()
	defer func() {
		s.barrierMu.Lock()
		delete(state.waiters, waiter)
		s.barrierMu.Unlock()
	}()
	for {
		s.TriggerSync(channel, false)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-state.ctx.Done():
			return status.NewOnShutdownError("query barrier WAL is unavailable: %s", channel.Name)
		case <-waiter.done:
			return nil
		case <-waiter.missed:
		}
		if err := s.waitConfirmed(ctx, state, channel, timetick); err != nil {
			return err
		}
		select {
		case <-waiter.done:
			return nil
		default:
		}
	}
}

// waitConfirmed returns once a sync of a replica writer can cover timetick.
// Legacy writers keep relying on the heartbeat for an incomplete prefix.
func (s *timeTickSyncInspectorImpl) waitConfirmed(ctx context.Context, state *barrierState, channel types.PChannelInfo, timetick uint64) error {
	if channel.WALReplicaID == 0 {
		return nil
	}
	operator, _ := s.operators.Get(channel.Name)
	prefix, ok := operator.(confirmedPrefixOperator)
	if !ok {
		return nil
	}
	waitCtx, cancel := contextutil.MergeContext(ctx, state.ctx)
	defer cancel()
	if err := prefix.WaitConfirmed(waitCtx, timetick); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return status.NewOnShutdownError("query barrier WAL is unavailable: %s", channel.Name)
	}
	return nil
}

// finishBarrierSync completes the waiters a sync covered. On a replica writer all
// VChannels share the confirmed prefix, so an earlier sync can already cover a
// waiter that this one did not report. The others retry once outstanding appends
// let the prefix reach their target. Failed syncs keep the heartbeat retry.
func (s *timeTickSyncInspectorImpl) finishBarrierSync(state *barrierState, operator TimeTickSyncOperator, published map[string]uint64, err error) {
	s.completeBarriers(state, published, err)
	if err != nil || operator.Channel().WALReplicaID == 0 {
		return
	}
	query := operator.MVCCManager().QueryMVCC()
	s.barrierMu.Lock()
	defer s.barrierMu.Unlock()
	if state.ctx.Err() != nil {
		return
	}
	for waiter := range state.waiters {
		if _, covered := query.SnapshotAt(waiter.vchannel, waiter.timetick); covered {
			close(waiter.done)
			delete(state.waiters, waiter)
			continue
		}
		select {
		case waiter.missed <- struct{}{}:
		default:
		}
	}
}

func (s *barrierState) targets() (map[string]uint64, uint64) {
	if s == nil {
		return nil, 0
	}
	// Only pending requests participate in the next publication. Idle syncs
	// must not copy or serialize every scope ever queried on this owner.
	targets := make(map[string]uint64, len(s.waiters))
	for waiter := range s.waiters {
		targets[waiter.vchannel] = max(targets[waiter.vchannel], waiter.timetick)
	}
	return targets, s.revision
}

func (s *timeTickSyncInspectorImpl) completeBarriers(state *barrierState, published map[string]uint64, err error) {
	s.barrierMu.Lock()
	defer s.barrierMu.Unlock()
	if state.ctx.Err() != nil {
		return
	}
	if err != nil {
		if se := status.AsStreamingError(err); se.IsFenced() || se.IsOnShutdown() {
			state.cancel()
		}
		// Other failures, or an ACK prefix still below the target, are retried
		// by the inspector's existing heartbeat. Callers own no retry timers.
		return
	}
	for waiter := range state.waiters {
		if published[waiter.vchannel] >= waiter.timetick {
			close(waiter.done)
			delete(state.waiters, waiter)
		}
	}
}
