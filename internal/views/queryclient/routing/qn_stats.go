package routing

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
)

type QNKey struct{ CollectionID, NodeID int64 }

type QNStats struct{ *ha.Store[QNKey, int64] }

func NewQNStats() *QNStats {
	return &QNStats{ha.NewStore(16384, 1024,
		func(k QNKey) uint64 { return uint64(k.CollectionID*31 + k.NodeID) },
		func(id int64) uint64 { return uint64(id) })}
}

func (s *QNStats) RecordSuccess(k QNKey, start, now time.Time, decay time.Duration) {
	s.update(k, now, decay, func(lat *ha.DecayedLatency) { lat.RecordSuccess(now, now.Sub(start), decay) })
}

func (s *QNStats) RecordFailure(ctx context.Context, k QNKey, start, now time.Time, decay time.Duration) {
	s.update(k, now, decay, func(lat *ha.DecayedLatency) { lat.RecordFailure(now, ha.AttemptPenalty(ctx, start, now), decay) })
}

func (s *QNStats) update(k QNKey, now time.Time, decay time.Duration, update func(*ha.DecayedLatency)) {
	s.UpdateNode(k.NodeID, now, update)
	if k.CollectionID != 0 {
		s.UpdateFine(k, now, decay, update)
	}
}

func (s *QNStats) Estimate(k QNKey, now time.Time, decay time.Duration) ha.NodeEstimate {
	est, _ := s.ReadNode(k.NodeID, now, decay)
	fine, _ := s.ReadFine(k, now, decay)
	if fine.Known {
		est.Mean, est.Known = fine.Mean, true
	}
	est.Penalty = max(est.Penalty, fine.Penalty)
	return est
}

func (s *QNStats) RecordShard(id int64, now time.Time, elapsed, decay time.Duration) {
	s.MaybeCleanup(now, decay)
	s.AddSample(id, now, elapsed, decay)
}
