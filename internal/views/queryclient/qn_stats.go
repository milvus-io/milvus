package queryclient

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/views/lbstats"
)

const (
	qnShardCount        = 64
	finePerShard        = 16384 / qnShardCount
	collectionsPerShard = 1024 / qnShardCount
)

type qnKey struct{ collectionID, nodeID int64 }

type nodeStats struct {
	latency  lbstats.DecayedLatency
	inflight int
}

type qnStatsStore struct {
	nodes       [qnShardCount]lbstats.StatsShard[int64, nodeStats]
	fine        [qnShardCount]lbstats.StatsShard[qnKey, lbstats.DecayedLatency]
	collections [qnShardCount]lbstats.SampleShard[int64]
	cleanupMu   sync.Mutex
	nextCleanup atomic.Int64
}

func (s *qnStatsStore) maybeCleanup(now time.Time, decay time.Duration) {
	ns := lbstats.Offset(now)
	if ns < s.nextCleanup.Load() || !s.cleanupMu.TryLock() {
		return
	}
	defer s.cleanupMu.Unlock()
	if ns < s.nextCleanup.Load() {
		return
	}
	s.nextCleanup.Store(ns + int64(time.Minute))
	before := ns - int64(lbstats.IdleTTL(decay))
	for i := range qnShardCount {
		s.nodes[i].Cleanup(before, func(n *nodeStats) bool { return n.inflight == 0 })
		s.fine[i].Cleanup(before, nil)
		s.collections[i].Cleanup(before, nil)
	}
}

func (s *qnStatsStore) BeginNode(nodeID int64, now time.Time, decay time.Duration) func() {
	s.maybeCleanup(now, decay)
	shard := &s.nodes[nodeID&(qnShardCount-1)]
	shard.Mu.Lock()
	n := shard.Touch(nodeID, lbstats.Offset(now), 0, 0)
	n.inflight++
	shard.Mu.Unlock()
	return func() {
		shard.Mu.Lock()
		n.inflight--
		shard.Mu.Unlock()
	}
}

func (s *qnStatsStore) fineShard(k qnKey) *lbstats.StatsShard[qnKey, lbstats.DecayedLatency] {
	return &s.fine[(k.collectionID*31+k.nodeID)&(qnShardCount-1)]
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
	ns := lbstats.Offset(now)
	nodes := &s.nodes[k.nodeID&(qnShardCount-1)]
	nodes.Mu.Lock()
	update(&nodes.Touch(k.nodeID, ns, 0, 0).latency)
	nodes.Mu.Unlock()
	if k.collectionID != 0 {
		fine := s.fineShard(k)
		fine.Mu.Lock()
		update(fine.Touch(k, ns, finePerShard, lbstats.IdleTTL(decay)))
		fine.Mu.Unlock()
	}
}

type nodeEstimate struct {
	mean, penalty time.Duration
	known         bool
	inflight      int
}

func (s *qnStatsStore) estimate(k qnKey, now time.Time, decay time.Duration) nodeEstimate {
	var result nodeEstimate
	nodes := &s.nodes[k.nodeID&(qnShardCount-1)]
	nodes.Mu.Lock()
	if e := nodes.Entries[k.nodeID]; e != nil {
		result.inflight = e.Value.inflight
		result.mean, result.known = e.Value.latency.Mean(now, decay)
		result.penalty = e.Value.latency.CurrentPenalty(now, decay)
	}
	nodes.Mu.Unlock()
	fine := s.fineShard(k)
	fine.Mu.Lock()
	if e := fine.Entries[k]; e != nil {
		if mean, ok := e.Value.Mean(now, decay); ok {
			result.mean, result.known = mean, true
		}
		result.penalty = max(result.penalty, e.Value.CurrentPenalty(now, decay))
	}
	fine.Mu.Unlock()
	return result
}

func (s *qnStatsStore) recordShard(id int64, now time.Time, elapsed, decay time.Duration) {
	s.maybeCleanup(now, decay)
	s.collections[id&(qnShardCount-1)].AddSample(id, now, elapsed, decay, collectionsPerShard)
}

func (s *qnStatsStore) P99(id int64, now time.Time) (time.Duration, bool) {
	return s.collections[id&(qnShardCount-1)].P99(id, now)
}

func (s *qnStatsStore) RecordHedge(id int64, now time.Time, won bool, decay time.Duration) {
	s.collections[id&(qnShardCount-1)].RecordHedge(id, now, won, decay, collectionsPerShard)
}

func (s *qnStatsStore) AllowHedge(id int64, now time.Time, draw float64) bool {
	return s.collections[id&(qnShardCount-1)].AllowHedge(id, now, draw)
}
