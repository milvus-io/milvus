package recovery

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// observeQueryBarriers passively consumes an ordered MVCCBarrier.
// It never drives writes or waits for a requested MVCC. Caller holds r.mu.
func (r *recoveryStorageImpl) observeQueryBarriers(ctx context.Context, msg message.ImmutableMessage) {
	if msg.MessageType() != message.MessageTypeMVCCBarrier {
		return
	}
	tick := msg.TimeTick()
	for _, channel := range message.MustAsImmutableMVCCBarrierMessageV2(msg).Header().GetVchannels() {
		module := r.vchannelManager.Module(channel)
		if module == nil {
			continue
		}
		// Summary coverage precedes any runtime bootstrap at the new base.
		r.summaryManager.ObserveQueryBarrier(channel, tick)
		module.ObserveQueryBarrier(ctx, tick)
	}
}

// A moved segment already incorporates deletes through the source fence. Its
// new VChannel must independently observe an ordered prefix through that cursor
// before its catch-up can finish. Quiet targets have no DML to advance it.
func (r *recoveryStorageImpl) ensureQuietTargetTransformCursor(ctx context.Context, channel string, cursor uint64) error {
	module := r.vchannelManager.Module(channel)
	if module == nil || !module.IsPreparingSplitTarget() {
		return nil
	}
	if err := resource.Resource().TSOAllocator().BarrierUntil(ctx, cursor); err != nil {
		return err
	}
	return resource.Resource().TimeTickInspector().EnsureBarrier(ctx, r.channel, channel, cursor)
}
