package idempotency

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitseed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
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

// A control ACK schedules the ordered broadcast callback and acquires its
// resource keys. A source ACK can also become the first stored broadcast copy.
// Gate both before either can reach the WAL. Targets validate the same task
// while installing their seed. Any first ACK then carries the local fence,
// including when promotion must supplement a missing target natively.
func bindReplicatedActivationFence(ctx context.Context, msg message.MutableMessage) error {
	m := message.MustAsMutableActivateSplitMessageV2(msg)
	h := m.Header()
	if msg.VChannel() != h.SourceVchannel && !funcutil.IsControlChannel(msg.VChannel()) {
		return nil
	}
	fence, err := splitseed.AdoptionFence(ctx, resource.Resource().MetaKV(), h, msg.VChannel())
	if err != nil {
		return err
	}
	h.FenceTimeTick = fence
	m.OverwriteHeader(h)
	if msg.BarrierTimeTick() == 0 {
		msg.WithBarrierTimeTick(fence)
	}
	return nil
}

// Resolve the local fence before timetick allocation. Keyed native writes
// share replicatedMu, so none can take a window decision between making this
// target writable and installing the seed.
func (impl *idempotencyInterceptor) activateSplit(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	m := message.MustAsMutableActivateSplitMessageV2(msg)
	h := m.Header()
	vc := msg.VChannel()
	state := impl.param.ShardManager.SplitState(vc)
	fence := state.GetFenceTimeTick()
	var seed *streamingpb.IdempotencySeed
	if vc != h.SourceVchannel && (state.GetSplitTaskId() != h.SplitTaskId || state.GetActivateTimeTick() == 0) {
		var err error
		seed, err = splitseed.ForActivation(ctx, resource.Resource().MetaKV(), resource.Resource().ChunkManager(), h, vc)
		if err != nil {
			return nil, err
		}
		fence = seed.FenceTimeTick
	}
	if fence == 0 || (msg.ReplicateHeader() == nil && fence != h.FenceTimeTick) {
		return nil, status.NewInner("split %d local source fence is unavailable or mismatches activation", h.SplitTaskId)
	}
	h.FenceTimeTick = fence
	m.OverwriteHeader(h)
	if msg.BarrierTimeTick() == 0 {
		msg.WithBarrierTimeTick(fence)
	} else if msg.BarrierTimeTick() < fence {
		return nil, status.NewInner("activation timestamp lower bound precedes local fence %d", fence)
	}
	id, err := appendOp(ctx, msg)
	if err == nil && seed != nil {
		impl.cache.installSeed(vc, seed, tsoutil.AddPhysicalDurationOnTs(fence, idempotencyview.LoadRetentionConfig().TTL))
	}
	return id, err
}

// Duplicate decisions and BeginTxn must respect the same physical shard gate
// as data-bearing appends. Ordinary collection ManualFlush (round == 0) remains
// admissible across split states so broadcast flushes never block on preparing
// targets or fenced/retired sources; split-internal preflushes (round > 0) require
// an active source.
func validateSplitAdmission(msg message.MutableMessage, state *streamingpb.VChannelSplitState) error {
	switch msg.MessageType() {
	case message.MessageTypeInsert:
		switch msg.Version() {
		case message.VersionOld, message.VersionV1:
			h := message.MustAsMutableInsertMessageV1(msg).Header()
			_, err := splitstate.Target(state, msg.VChannel(), h.SplitTargetOrdinal, h.SplitTargetVchannel, msg.ReplicateHeader() != nil)
			return err
		default:
			h := message.MustAsMutableInsertMessageV2(msg).Header()
			_, err := splitstate.Target(state, msg.VChannel(), h.SplitTargetOrdinal, h.SplitTargetVchannel, msg.ReplicateHeader() != nil)
			return err
		}
	case message.MessageTypeUpsert:
		h := message.MustAsMutableUpsertMessageV2(msg).Header()
		_, err := splitstate.Target(state, msg.VChannel(), h.SplitTargetOrdinal, h.SplitTargetVchannel, msg.ReplicateHeader() != nil)
		return err
	case message.MessageTypeDelete:
		h := message.MustAsMutableDeleteMessageV1(msg).Header()
		_, err := splitstate.Target(state, msg.VChannel(), h.SplitTargetOrdinal, h.SplitTargetVchannel, msg.ReplicateHeader() != nil)
		return err
	case message.MessageTypeManualFlush:
		if message.MustAsMutableManualFlushMessageV2(msg).Header().GetSplitPreflushRound() > 0 &&
			state.State != etcdpb.ShardState_ShardNormal && state.State != etcdpb.ShardState_ShardPreparingSplit {
			return status.NewShardFenced("shard %s is %s", msg.VChannel(), state.State)
		}
	case message.MessageTypeCreateSegment, message.MessageTypeBeginTxn, message.MessageTypeCommitTxn:
		if state.State != etcdpb.ShardState_ShardNormal && state.State != etcdpb.ShardState_ShardPreparingSplit {
			return status.NewShardFenced("shard %s is %s", msg.VChannel(), state.State)
		}
	}
	return nil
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
