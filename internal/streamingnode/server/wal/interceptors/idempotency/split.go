package idempotency

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitseed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// Both targets retain the complete source window until its absolute expiry.
// Normal LRU pressure cannot silently discard a source AutoID retry result.
type splitSeedWindow struct {
	expiry  uint64
	entries map[IdempotencyKey]*idempotencyview.Record
}

func (m *windowManager) installSeed(vc string, seed *streamingpb.IdempotencySeed, expiry uint64) {
	window := &splitSeedWindow{expiry: expiry, entries: make(map[IdempotencyKey]*idempotencyview.Record, len(seed.Entries))}
	for _, record := range splitseed.Records(seed) {
		window.entries[IdempotencyKey(record.IdempotencyKey)] = record
	}
	m.mu.Lock()
	m.seeds[vc] = window
	m.mu.Unlock()
}

// activateSplit handles the single ordered SwitchShardSplit switch message.
// On Stage 1 (source), the message appends directly to produce T_switch.
// On Stage 2 (targets), it loads the source's local IdempotencySeed, enforces
// barrier >= switch_time_tick so G_i > T_switch, appends, and installs the seed.
func (impl *idempotencyInterceptor) activateSplit(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	m := message.MustAsMutableSwitchShardSplitMessageV2(msg)
	h := m.Header()
	vc := msg.VChannel()
	if vc == h.SourceVchannel {
		return appendOp(ctx, msg)
	}
	state := impl.param.ShardManager.SplitState(vc)
	var seed *streamingpb.IdempotencySeed
	switchTick := h.SwitchTimeTick
	if slices.Contains(h.TargetVchannels, vc) && (state.Split.GetSplitTaskId() != h.SplitTaskId || state.Split.GetSwitchTimeTick() == 0) {
		var err error
		seed, err = splitseed.ForActivation(ctx, resource.Resource().ChunkManager(), h, vc, msg.ReplicateHeader() != nil)
		if err != nil {
			return nil, err
		}
		switchTick = seed.SwitchTimeTick
	}
	if switchTick == 0 {
		return nil, status.NewInner("split %d switch timetick is unavailable for activation on %s", h.SplitTaskId, vc)
	}
	h.SwitchTimeTick = switchTick
	m.OverwriteHeader(h)
	if msg.BarrierTimeTick() == 0 {
		msg.WithBarrierTimeTick(switchTick)
	} else if msg.BarrierTimeTick() < switchTick {
		return nil, status.NewInner("activation timestamp lower bound precedes local switch tick %d", switchTick)
	}
	id, err := appendOp(ctx, msg)
	if err == nil && seed != nil {
		impl.cache.installSeed(vc, seed, tsoutil.AddPhysicalDurationOnTs(switchTick, idempotencyview.LoadRetentionConfig().TTL))
	}
	return id, err
}

// Duplicate decisions and BeginTxn must respect the same physical shard gate
// as data-bearing appends. Ordinary collection ManualFlush remains admissible
// across split states so broadcast flushes never block on preparing targets
// or fenced/retired sources.
func validateSplitAdmission(msg message.MutableMessage, state splitstate.State) error {
	switch msg.MessageType() {
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeDelete:
		_, err := splitstate.Target(state, msg.VChannel(), message.SplitTargetOf(msg), msg.ReplicateHeader() != nil)
		return err
	case message.MessageTypeManualFlush:
		return nil
	case message.MessageTypeCreateSegment, message.MessageTypeBeginTxn, message.MessageTypeCommitTxn:
		effective := state.EffectiveState()
		switch effective {
		case streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING:
			return nil
		default:
			return status.NewShardFenced("shard %s is %s", msg.VChannel(), effective)
		}
	default:
		return nil
	}
}

// Expiration follows this target's own accepted writes, even when the clock
// advances while the target is quiet or its WAL moves to a new owner.
func (m *windowManager) expireSeedLocked(vc string, seed *splitSeedWindow) bool {
	if tsoutil.CalculateDuration(m.seedMVCC(vc), seed.expiry) < 0 {
		return false
	}
	delete(m.seeds, vc)
	return true
}
