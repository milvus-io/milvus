package mvcc

import (
	"time"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

const (
	replicaDroppedRetention = 10 * time.Minute
	replicaDroppedPruneStep = time.Minute
)

// The scanner may start after Create. A persisted RecoveryBarrier covers
// every historical channel, including those absent from the local suffix.
type replicaBaseline struct {
	created             map[string]uint64
	dropped             map[string]time.Time
	lastDroppedPrune    time.Time
	recovery, transform uint64
}

func NewReplicaQueryMVCCManager(checkpoint uint64) *QueryMVCCManager {
	cm := NewQueryMVCCManager(checkpoint)
	cm.replica = &replicaBaseline{created: make(map[string]uint64), dropped: make(map[string]time.Time)}
	return cm
}

// ObserveReplica consumes the scanner's transaction-assembled, confirmed
// batch. Publish its frontiers before waking Buffer.WaitThrough callers.
func (cm *QueryMVCCManager) ObserveReplica(batch []message.ImmutableMessage, through uint64) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	r := cm.replica
	var now time.Time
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
				if vc != "" && !funcutil.IsControlChannel(vc) && r.dropped[vc].IsZero() {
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
				if now.IsZero() {
					now = time.Now()
				}
				r.dropped[vc] = now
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
	if len(r.dropped) > 0 {
		if now.IsZero() {
			now = time.Now()
		}
		if r.lastDroppedPrune.IsZero() || now.Sub(r.lastDroppedPrune) >= replicaDroppedPruneStep {
			for vc, droppedAt := range r.dropped {
				if now.Sub(droppedAt) >= replicaDroppedRetention {
					delete(r.dropped, vc)
				}
			}
			r.lastDroppedPrune = now
		}
	}
	cm.through = max(cm.through, through)
}

// ReplicaSnapshot clips both execution frontiers to the scanned prefix and optional fixed barrier.
func (cm *QueryMVCCManager) ReplicaSnapshot(vc string, barrier uint64) (*viewpb.QueryPlanMVCC, bool) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	r := cm.replica
	if !r.dropped[vc].IsZero() || (r.created[vc] == 0 && r.recovery == 0) {
		return nil, false
	}
	limit := cm.through
	if barrier > 0 {
		limit = min(limit, barrier)
	}
	local := cm.frontiers[vc]
	return &viewpb.QueryPlanMVCC{
		GrowingTimetick:      min(limit, max(local.GrowingTimetick, r.recovery)),
		TransformingTimetick: min(limit, max(local.TransformingTimetick, r.transform, r.recovery)),
	}, true
}
