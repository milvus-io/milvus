package mvcc

import (
	"context"
	"iter"
	"slices"
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func NewQueryMVCCManager(recoveryTimeTick uint64) *QueryMVCCManager {
	cm := &QueryMVCCManager{
		through:    recoveryTimeTick,
		frontiers:  make(map[string]QueryVChannelMVCC),
		pending:    make(map[string]uint64),
		readFences: make(map[string]struct{}),
	}
	cm.throughNotifier.Advance(recoveryTimeTick)
	return cm
}

// QueryMVCCManager owns query snapshots and their freshness bounds. Only ordered
// ACK-prefix publication changes query targets and channel membership. Append
// callbacks merely raise a minimum prefix for Strong reads; they may run after
// publication because Acker.Ack precedes the callback.
type QueryMVCCManager struct {
	mu              sync.RWMutex
	readFences      map[string]struct{}
	frontiers       map[string]QueryVChannelMVCC
	pending         map[string]uint64
	pendingAll      uint64
	through         uint64
	throughNotifier syncutil.WatermarkNotifier
}

// ApplyRecoveryBarrier runs for live channels before append admission opens.
// Recovery has consumed the complete prefix through this owner's opening fence.
func (cm *QueryMVCCManager) ApplyRecoveryBarrier(channel string, tick uint64) {
	cm.mu.Lock()
	cm.frontiers[channel] = QueryVChannelMVCC{GrowingTimetick: tick, TransformingTimetick: tick}
	cm.through = max(cm.through, tick)
	published := cm.through
	cm.mu.Unlock()
	cm.throughNotifier.Advance(published)
}

// FenceReads rejects new Phase 1 query plans across all consistency levels while old generation leases can drain.
func (cm *QueryMVCCManager) FenceReads(channel string) {
	cm.mu.Lock()
	cm.readFences[channel] = struct{}{}
	cm.mu.Unlock()
}

func (cm *QueryMVCCManager) ReadsFenced(channel string) bool {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	_, fenced := cm.readFences[channel]
	return fenced
}

// ObserveAppend records completed, query-relevant writes without changing the
// snapshot. A callback already covered by publication cannot recreate state,
// including a delayed Create callback after an ordered Create/Drop prefix.
func (cm *QueryMVCCManager) ObserveAppend(msg message.MutableMessage) {
	if !msg.IsPersisted() || (msg.TxnContext() != nil && msg.MessageType() != message.MessageTypeCommitTxn) {
		return
	}
	kind, channel, tick := msg.MessageType(), msg.VChannel(), msg.TimeTick()
	if kind == message.MessageTypeSwitchShardSplit && channel == message.MustAsMutableSwitchShardSplitMessageV2(msg).Header().SourceVchannel {
		cm.FenceReads(channel)
	}
	if kind != message.MessageTypeInsert && kind != message.MessageTypeUpsert && !messageutil.AdvancesQueryTransformMVCC(msg) {
		return
	}
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if tick <= cm.through {
		return
	}
	if messageutil.IsPChannelTransformBarrier(kind) && (channel == "" || msg.IsPChannelLevel()) {
		cm.pendingAll = max(cm.pendingAll, tick)
	} else if channel != "" && !msg.IsPChannelLevel() && !funcutil.IsControlChannel(channel) {
		cm.pending[channel] = max(cm.pending[channel], tick)
	}
}

// Minimum fixes the required prefix once per query. Eventually may reuse the
// current complete snapshot; a channel whose Create is still pending must first
// become visible. Strong also covers completed channel and global publications.
func (cm *QueryMVCCManager) Minimum(channel string, strong bool) uint64 {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	minimum := cm.through
	if _, live := cm.frontiers[channel]; strong || !live {
		minimum = max(minimum, cm.pending[channel], cm.pendingAll)
	}
	return minimum
}

// Snapshot returns one pair from one complete prefix, never append-time maxima.
// A ready zero pair denotes an absent channel. The caller's minimum is fixed
// while waiting, so concurrent writes cannot keep moving the wait target.
func (cm *QueryMVCCManager) Snapshot(channel string, minimum uint64) (QueryVChannelMVCC, bool) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.frontiers[channel], cm.through >= minimum
}

// SnapshotAt returns execution frontiers equivalent to the fixed timestamp,
// only after the complete published prefix covers it. Publication precedes
// confirmation delivery; the caller acquires its View before sampling.
// If a frontier is below timestamp, the covered interval contains no relevant
// events for that frontier. Otherwise timestamp excludes all later events.
// A ready zero pair still denotes an absent channel, as with Snapshot.
func (cm *QueryMVCCManager) SnapshotAt(channel string, timestamp uint64) (QueryVChannelMVCC, bool) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	if cm.through < timestamp {
		return QueryVChannelMVCC{}, false
	}
	snapshot := cm.frontiers[channel]
	snapshot.GrowingTimetick = min(snapshot.GrowingTimetick, timestamp)
	snapshot.TransformingTimetick = min(snapshot.TransformingTimetick, timestamp)
	return snapshot, true
}

func (cm *QueryMVCCManager) WaitSnapshot(ctx context.Context, channel string, minimum uint64) (QueryVChannelMVCC, error) {
	if err := ctx.Err(); err != nil {
		return QueryVChannelMVCC{}, err
	}
	if _, err := cm.throughNotifier.Wait(ctx, minimum); err != nil {
		return QueryVChannelMVCC{}, err
	}
	if err := ctx.Err(); err != nil {
		return QueryVChannelMVCC{}, err
	}
	cm.mu.RLock()
	snapshot, live := cm.frontiers[channel]
	cm.mu.RUnlock()
	if !live {
		return QueryVChannelMVCC{}, merr.WrapErrChannelNotFound(channel)
	}
	return snapshot, nil
}

// Publish consumes a complete successful ACK prefix before its confirmation is
// appended to WAL/WAB. The data is already durable; execution still waits for
// consumer visibility. Retained ACKs may be supplied again after an append-entry
// cancellation, so messages covered by the previous prefix are not reapplied.
func (cm *QueryMVCCManager) Publish(messages iter.Seq2[message.ImmutableMessage, bool], through uint64, barrierChannels []string) {
	cm.mu.Lock()
	if messages != nil {
		for msg, insertOnly := range messages {
			if msg.TimeTick() <= cm.through {
				continue
			}
			cm.applyLocked(msg, insertOnly)
			channel := msg.VChannel()
			if cm.pending[channel] <= through {
				delete(cm.pending, channel)
			}
		}
	}
	for _, channel := range barrierChannels {
		if current, live := cm.frontiers[channel]; live {
			current.GrowingTimetick = max(current.GrowingTimetick, through)
			current.TransformingTimetick = max(current.TransformingTimetick, through)
			cm.frontiers[channel] = current
		}
	}
	cm.through = max(cm.through, through)
	if cm.pendingAll <= cm.through {
		cm.pendingAll = 0
	}
	published := cm.through
	cm.mu.Unlock()
	cm.throughNotifier.Advance(published)
}

func (cm *QueryMVCCManager) applyLocked(msg message.ImmutableMessage, insertOnly bool) {
	if !msg.IsPersisted() || (msg.TxnContext() != nil && msg.MessageType() != message.MessageTypeCommitTxn) {
		return
	}
	channel, kind, tick := msg.VChannel(), msg.MessageType(), msg.TimeTick()
	if channel == "" || msg.IsPChannelLevel() {
		if messageutil.IsPChannelTransformBarrier(kind) {
			for channel, current := range cm.frontiers {
				current.TransformingTimetick = max(current.TransformingTimetick, tick)
				cm.frontiers[channel] = current
			}
		}
		return
	}
	if funcutil.IsControlChannel(channel) {
		return
	}
	if kind == message.MessageTypeRetireSplitSource || kind == message.MessageTypeDropCollection {
		delete(cm.readFences, channel)
		delete(cm.frontiers, channel)
		return
	}
	current, live := cm.frontiers[channel]
	activeTarget := kind == message.MessageTypeSwitchShardSplit && slices.Contains(message.MustAsImmutableSwitchShardSplitMessageV2(msg).Header().GetTargetVchannels(), channel)
	if kind == message.MessageTypeSwitchShardSplit && message.MustAsImmutableSwitchShardSplitMessageV2(msg).Header().SourceVchannel == channel {
		cm.readFences[channel] = struct{}{}
	}
	if activeTarget && !live {
		cm.frontiers[channel] = QueryVChannelMVCC{GrowingTimetick: tick, TransformingTimetick: tick}
		return
	}
	if !live && kind != message.MessageTypeCreateCollection && kind != message.MessageTypeRestoreSnapshot {
		return
	}
	if (kind == message.MessageTypeCommitTxn && insertOnly) || (kind == message.MessageTypeUpsert && !messageutil.AdvancesQueryTransformMVCC(msg)) {
		kind = message.MessageTypeInsert
	}
	switch kind {
	case message.MessageTypeCreateCollection, message.MessageTypeRestoreSnapshot:
		current.GrowingTimetick = tick
		current.TransformingTimetick = tick
	case message.MessageTypeInsert:
		current.GrowingTimetick = max(current.GrowingTimetick, tick)
	case message.MessageTypeDelete, message.MessageTypeUpsert, message.MessageTypeUpdate, message.MessageTypeCommitTxn:
		current.TransformingTimetick = max(current.TransformingTimetick, tick)
		current.GrowingTimetick = max(current.GrowingTimetick, tick)
	default:
		if !messageutil.AdvancesQueryTransformMVCC(msg) {
			return
		}
		current.TransformingTimetick = max(current.TransformingTimetick, tick)
	}
	cm.frontiers[channel] = current
}

// QueryVChannelMVCC is the executable projection of one complete WAL prefix.
// Pure growing writes leave the Transform frontier unchanged.
type QueryVChannelMVCC struct {
	GrowingTimetick      uint64
	TransformingTimetick uint64
}
