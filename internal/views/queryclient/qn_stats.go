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

type collectionStats struct {
	samples  lbstats.LatencySamples
	outcomes *lbstats.HedgeOutcomes
}

type statsEntry[V any] struct {
	value      V
	lastUsedNs int64
}

type statsShard[K comparable, V any] struct {
	mu      sync.Mutex
	entries map[K]*statsEntry[V]
}

// touch requires the shard lock. Only physical nodes (limit zero) can
// remain bound to an entry after unlocking, protected by inflight.
func (s *statsShard[K, V]) touch(key K, ns int64, limit int, ttl time.Duration) *V {
	if e := s.entries[key]; e != nil {
		e.lastUsedNs = max(ns, e.lastUsedNs)
		return &e.value
	}
	if s.entries == nil {
		s.entries = make(map[K]*statsEntry[V])
	}
	if limit > 0 {
		lbstats.EvictSampled(s.entries, limit, ns, ttl, func(e *statsEntry[V]) int64 { return e.lastUsedNs })
	}
	e := &statsEntry[V]{lastUsedNs: ns}
	s.entries[key] = e
	return &e.value
}

func (s *statsShard[K, V]) cleanup(before int64, idle func(*V) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, e := range s.entries {
		if e.lastUsedNs < before && (idle == nil || idle(&e.value)) {
			delete(s.entries, k)
		}
	}
}

type collectionShard struct {
	statsShard[int64, collectionStats]
	scratch []time.Duration
}

type qnStatsStore struct {
	nodes       [qnShardCount]statsShard[int64, nodeStats]
	fine        [qnShardCount]statsShard[qnKey, lbstats.DecayedLatency]
	collections [qnShardCount]collectionShard
	cleanupMu   sync.Mutex
	nextCleanup atomic.Int64
}

func idleTTL(decay time.Duration) time.Duration { return max(3*time.Minute, 6*decay) }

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
	before := ns - int64(idleTTL(decay))
	for i := range qnShardCount {
		s.nodes[i].cleanup(before, func(n *nodeStats) bool { return n.inflight == 0 })
		s.fine[i].cleanup(before, nil)
		s.collections[i].cleanup(before, nil)
	}
}

func (s *qnStatsStore) BeginNode(nodeID int64, now time.Time, decay time.Duration) func() {
	s.maybeCleanup(now, decay)
	shard := &s.nodes[nodeID&(qnShardCount-1)]
	shard.mu.Lock()
	n := shard.touch(nodeID, lbstats.Offset(now), 0, 0)
	n.inflight++
	shard.mu.Unlock()
	return func() {
		shard.mu.Lock()
		n.inflight--
		shard.mu.Unlock()
	}
}

func (s *qnStatsStore) fineShard(k qnKey) *statsShard[qnKey, lbstats.DecayedLatency] {
	return &s.fine[(k.collectionID*31+k.nodeID)&(qnShardCount-1)]
}

func replicaAttemptPenalty(ctx context.Context, start, now time.Time) time.Duration {
	penalty := time.Minute
	if deadline, ok := ctx.Deadline(); ok {
		penalty = deadline.Sub(start)
	}
	return min(max(penalty, now.Sub(start)), time.Hour)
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
			lat.RecordFailure(now, replicaAttemptPenalty(ctx, start, now), decay)
		}
	}
	ns := lbstats.Offset(now)
	nodes := &s.nodes[k.nodeID&(qnShardCount-1)]
	nodes.mu.Lock()
	update(&nodes.touch(k.nodeID, ns, 0, 0).latency)
	nodes.mu.Unlock()
	if k.collectionID != 0 {
		fine := s.fineShard(k)
		fine.mu.Lock()
		update(fine.touch(k, ns, finePerShard, idleTTL(decay)))
		fine.mu.Unlock()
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
	nodes.mu.Lock()
	if e := nodes.entries[k.nodeID]; e != nil {
		result.inflight = e.value.inflight
		result.mean, result.known = e.value.latency.Mean(now, decay)
		result.penalty = e.value.latency.CurrentPenalty(now, decay)
	}
	nodes.mu.Unlock()
	fine := s.fineShard(k)
	fine.mu.Lock()
	if e := fine.entries[k]; e != nil {
		if mean, ok := e.value.Mean(now, decay); ok {
			result.mean, result.known = mean, true
		}
		result.penalty = max(result.penalty, e.value.CurrentPenalty(now, decay))
	}
	fine.mu.Unlock()
	return result
}

func (s *qnStatsStore) recordShard(id int64, now time.Time, elapsed, decay time.Duration) {
	s.maybeCleanup(now, decay)
	shard := &s.collections[id&(qnShardCount-1)]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	shard.touch(id, lbstats.Offset(now), collectionsPerShard, idleTTL(decay)).samples.Add(now, elapsed)
}

func (s *qnStatsStore) P99(id int64, now time.Time) (time.Duration, bool) {
	shard := &s.collections[id&(qnShardCount-1)]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if e := shard.entries[id]; e != nil {
		return e.value.samples.P99(now, &shard.scratch)
	}
	return 0, false
}

func (s *qnStatsStore) RecordHedge(id int64, now time.Time, won bool, decay time.Duration) {
	shard := &s.collections[id&(qnShardCount-1)]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	entry := shard.touch(id, lbstats.Offset(now), collectionsPerShard, idleTTL(decay))
	if entry.outcomes == nil {
		entry.outcomes = &lbstats.HedgeOutcomes{}
	}
	entry.outcomes.Add(now, won)
}

func (s *qnStatsStore) AllowHedge(id int64, now time.Time, draw float64) bool {
	shard := &s.collections[id&(qnShardCount-1)]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	e := shard.entries[id]
	return e == nil || e.value.outcomes == nil || e.value.outcomes.Allow(now, draw)
}
