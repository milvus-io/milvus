package queryclient

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/views/lbstats"
)

type qnKey struct{ collectionID, nodeID int64 }

type qnStatsStore struct{ *lbstats.Store[qnKey, int64] }

func newQNStatsStore() *qnStatsStore {
	return &qnStatsStore{lbstats.NewStore(16384, 1024,
		func(k qnKey) uint64 { return uint64(k.collectionID*31 + k.nodeID) },
		func(id int64) uint64 { return uint64(id) })}
}

func (s *qnStatsStore) record(ctx context.Context, k qnKey, start, now time.Time, decay time.Duration, class queryErrorClass) {
	// Admission refusals can trigger a replica switch without changing either tier.
	if class != queryOK && class != queryNodeFailure && class != queryTransient {
		return
	}
	elapsed := now.Sub(start)
	update := func(lat *lbstats.DecayedLatency) {
		if class == queryOK {
			lat.RecordSuccess(now, elapsed, decay)
		} else {
			lat.RecordFailure(now, lbstats.AttemptPenalty(ctx, start, now), decay)
		}
	}
	s.UpdateNode(k.nodeID, now, update)
	if k.collectionID != 0 {
		s.UpdateFine(k, now, decay, update)
	}
}

func (s *qnStatsStore) estimate(k qnKey, now time.Time, decay time.Duration) lbstats.NodeEstimate {
	est, _ := s.ReadNode(k.nodeID, now, decay)
	fine, _ := s.ReadFine(k, now, decay)
	if fine.Known {
		est.Mean, est.Known = fine.Mean, true
	}
	est.Penalty = max(est.Penalty, fine.Penalty)
	return est
}

func (s *qnStatsStore) recordShard(id int64, now time.Time, elapsed, decay time.Duration) {
	s.MaybeCleanup(now, decay)
	s.AddSample(id, now, elapsed, decay)
}
