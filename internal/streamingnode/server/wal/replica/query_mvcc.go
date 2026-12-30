package replica

import (
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/querymvcc"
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
type queryMVCC struct {
	mu                  sync.RWMutex
	through             uint64
	frontiers           map[string]querymvcc.Frontier
	created             map[string]uint64
	dropped             map[string]time.Time
	lastDroppedPrune    time.Time
	recovery, transform uint64
}

func newQueryMVCC(recoveredThrough uint64) queryMVCC {
	return queryMVCC{
		through:   recoveredThrough,
		frontiers: make(map[string]querymvcc.Frontier),
		created:   make(map[string]uint64),
		dropped:   make(map[string]time.Time),
	}
}

func (r *queryMVCC) observe(batch []message.ImmutableMessage, previousThrough, through uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.through = max(r.through, through)
	now := time.Now()
	for _, msg := range batch {
		tick := msg.TimeTick()
		if tick <= previousThrough || !msg.IsPersisted() {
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
					r.frontiers[vc] = querymvcc.Frontier{GrowingTimetick: tick, TransformingTimetick: tick}
				}
			}
			continue
		case message.MessageTypeRecoveryBarrier:
			r.recovery = tick
			continue
		}
		vc, kind := msg.VChannel(), msg.MessageType()
		if vc == "" || msg.IsPChannelLevel() {
			if messageutil.IsPChannelTransformBarrier(kind) {
				r.transform = tick
			}
			continue
		}
		if funcutil.IsControlChannel(vc) || (msg.TxnContext() != nil && kind != message.MessageTypeCommitTxn) {
			continue
		}
		switch kind {
		case message.MessageTypeDropCollection:
			delete(r.created, vc)
			delete(r.frontiers, vc)
			r.dropped[vc] = now
			continue
		case message.MessageTypeCreateCollection, message.MessageTypeRestoreSnapshot:
			r.created[vc] = tick
			delete(r.dropped, vc)
		default:
			if !r.dropped[vc].IsZero() {
				continue
			}
		}
		if next, changed := querymvcc.Advance(r.frontiers[vc], msg, insertOnly); changed {
			r.frontiers[vc] = next
		}
	}
	if len(r.dropped) == 0 || now.Sub(r.lastDroppedPrune) < replicaDroppedPruneStep {
		return
	}
	r.lastDroppedPrune = now
	for vc, droppedAt := range r.dropped {
		if now.Sub(droppedAt) >= replicaDroppedRetention {
			delete(r.dropped, vc)
		}
	}
}

// QuerySnapshot returns execution frontiers, not collection membership. After a
// drop tombstone expires, QueryView admission still excludes retired collections.
func (b *Buffer) QuerySnapshot(vc string, barrier uint64) (querymvcc.Frontier, bool) {
	r := &b.queryMVCC
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !r.dropped[vc].IsZero() || (r.created[vc] == 0 && r.recovery == 0) {
		return querymvcc.Frontier{}, false
	}
	limit := r.through
	if barrier > 0 {
		limit = min(limit, barrier)
	}
	local := r.frontiers[vc]
	return querymvcc.Frontier{
		GrowingTimetick:      min(limit, max(local.GrowingTimetick, r.recovery)),
		TransformingTimetick: min(limit, max(local.TransformingTimetick, r.transform, r.recovery)),
	}, true
}
