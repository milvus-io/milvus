package mvcc

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

// Confirm records the successful confirmation of a published ACK prefix.
// Sync and AlterWAL serialize these calls. Any batch with data is persisted.
func (cm *QueryMVCCManager) Confirm(through uint64, persisted bool) {
	cm.mu.Lock()
	if persisted {
		cm.persistedThrough = max(cm.persistedThrough, through)
	}
	cm.confirmedThrough = max(cm.confirmedThrough, through)
	after, end, notify := cm.persistedThrough, cm.confirmedThrough, cm.onEmptyRange
	cm.mu.Unlock()
	// Subscribe reads the manager under the publisher lock.
	if notify != nil {
		notify(after, end)
	}
}

// SetEmptyRangeListener installs the writer's single replica publisher.
// Passing nil detaches it. An already sampled callback may still run.
func (cm *QueryMVCCManager) SetEmptyRangeListener(notify func(after, through uint64)) {
	cm.mu.Lock()
	cm.onEmptyRange = notify
	cm.mu.Unlock()
}

// EmptyRange returns the confirmed interval (after, through] without WAL records.
func (cm *QueryMVCCManager) EmptyRange() (after, through uint64) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.persistedThrough, cm.confirmedThrough
}

// SnapshotAll exports an immutable writer baseline from one complete ACK prefix.
func (cm *QueryMVCCManager) SnapshotAll() (uint64, map[string]*viewpb.QueryPlanMVCC) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	out := make(map[string]*viewpb.QueryPlanMVCC, len(cm.frontiers))
	for vc, f := range cm.frontiers {
		out[vc] = &viewpb.QueryPlanMVCC{GrowingTimetick: f.GrowingTimetick, TransformingTimetick: f.TransformingTimetick}
	}
	return cm.through, out
}

// A replica may start scanning after Create, or receive a writer snapshot
// before it has scanned that far. Keep the seed separate from local observations.
type replicaBaseline struct {
	seedThrough         uint64
	seed                map[string]*viewpb.QueryPlanMVCC
	created             map[string]uint64
	dropped             map[string]uint64
	recovery, transform uint64
}

func NewReplicaQueryMVCCManager(checkpoint uint64) *QueryMVCCManager {
	cm := NewQueryMVCCManager(checkpoint)
	cm.replica = &replicaBaseline{seedThrough: checkpoint, created: make(map[string]uint64), dropped: make(map[string]uint64)}
	return cm
}

// RefreshReplicaAfterDrops replaces the remote seed while the local writer is
// active. Avoid copying all live channels on checkpoints with no drops, and
// never hold the reader and writer locks together.
func (cm *QueryMVCCManager) RefreshReplicaAfterDrops(writer *QueryMVCCManager) {
	cm.mu.RLock()
	pending := len(cm.replica.dropped) != 0
	cm.mu.RUnlock()
	if pending {
		cm.SeedReplica(writer.SnapshotAll())
	}
}

// SeedReplica takes ownership of an immutable map. A legacy writer supplies
// no proof for channels whose creation predates the local replay range.
func (cm *QueryMVCCManager) SeedReplica(through uint64, seed map[string]*viewpb.QueryPlanMVCC) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	r := cm.replica
	if through == 0 {
		// A new subscription to an older writer cannot refresh the baseline.
		r.seed = nil
		return
	}
	if through < r.seedThrough {
		return
	}
	// Protobuf omits an empty map. Distinguish a proven empty snapshot
	// from the absence of a seed on a legacy stream.
	if seed == nil {
		seed = make(map[string]*viewpb.QueryPlanMVCC)
	}
	r.seedThrough, r.seed = through, seed
	// A complete seed supersedes local membership up to its prefix. Keep
	// channels created later when the scanner is ahead of the writer snapshot.
	for vc := range cm.frontiers {
		if seed[vc] == nil && r.created[vc] <= through {
			delete(cm.frontiers, vc)
			delete(r.created, vc)
		}
	}
	for vc, tick := range r.dropped {
		if through >= tick && seed[vc] == nil {
			delete(r.dropped, vc)
		}
	}
}

// ObserveReplica consumes the scanner's transaction-assembled, confirmed
// batch. Publish its frontiers before waking Buffer.WaitThrough callers.
func (cm *QueryMVCCManager) ObserveReplica(batch []message.ImmutableMessage, through uint64) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	r := cm.replica
	for _, msg := range batch {
		tick := msg.TimeTick()
		if tick <= cm.through || !msg.IsPersisted() {
			continue
		}
		insertOnly := false
		switch msg.MessageType() {
		case message.MessageTypeTxn:
			insertOnly = messageutil.ClassifyTransformLogMessage(msg) == messageutil.TransformLogKindNone
			msg = message.AsImmutableTxnMessage(msg).Commit()
		case message.MessageTypeMVCCBarrier:
			for _, vc := range message.MustAsImmutableMVCCBarrierMessageV2(msg).Header().GetVchannels() {
				if vc != "" && !funcutil.IsControlChannel(vc) && r.dropped[vc] == 0 {
					cm.frontiers[vc] = QueryVChannelMVCC{GrowingTimetick: tick, TransformingTimetick: tick}
				}
			}
			continue
		case message.MessageTypeRecoveryBarrier:
			r.recovery = tick
		case message.MessageTypeCreateCollection, message.MessageTypeRestoreSnapshot, message.MessageTypeDropCollection:
			vc := msg.VChannel()
			if vc == "" || msg.IsPChannelLevel() || funcutil.IsControlChannel(vc) {
				continue
			}
			if msg.MessageType() == message.MessageTypeDropCollection {
				delete(r.created, vc)
				r.dropped[vc] = tick
			} else {
				r.created[vc] = tick
				delete(r.dropped, vc)
			}
		}
		// Global barriers also apply to historical channels not yet seen
		// locally. The ordinary per-message classification is shared with RW.
		if messageutil.IsPChannelTransformBarrier(msg.MessageType()) && (msg.VChannel() == "" || msg.IsPChannelLevel()) {
			r.transform = tick
		}
		cm.applyLocked(msg, insertOnly)
	}
	cm.through = max(cm.through, through)
}

// ReplicaSnapshot combines a proven baseline with the scanned suffix. A
// future seed can be clipped because both frontiers are reachable on consumers.
func (cm *QueryMVCCManager) ReplicaSnapshot(vc string, barrier uint64) (*viewpb.QueryPlanMVCC, bool) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	r := cm.replica
	seed := r.seed[vc]
	// A newer complete writer snapshot also confirms which channels were dropped.
	recovered := r.recovery > 0 && r.seed == nil
	if r.dropped[vc] != 0 || (r.created[vc] == 0 && !recovered && seed == nil) {
		return nil, false
	}
	local := cm.frontiers[vc]
	limit := cm.through
	if barrier > 0 {
		limit = min(limit, barrier)
	}
	return &viewpb.QueryPlanMVCC{
		GrowingTimetick:      min(limit, max(seed.GetGrowingTimetick(), local.GrowingTimetick, r.recovery)),
		TransformingTimetick: min(limit, max(seed.GetTransformingTimetick(), local.TransformingTimetick, r.transform, r.recovery)),
	}, true
}
