package lbstats

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type sampleStats struct {
	samples  LatencySamples
	Outcomes *HedgeOutcomes
}

type StatsEntry[V any] struct {
	Value      V
	LastUsedNs int64
}

type StatsShard[K comparable, V any] struct {
	Mu      sync.Mutex
	Entries map[K]*StatsEntry[V]
}

// Touch requires the shard lock. Only physical nodes (limit zero) can
// remain bound to an entry after unlocking, protected by inflight.
func (s *StatsShard[K, V]) Touch(key K, ns int64, limit int, ttl time.Duration) *V {
	if e := s.Entries[key]; e != nil {
		e.LastUsedNs = max(ns, e.LastUsedNs)
		return &e.Value
	}
	if s.Entries == nil {
		s.Entries = make(map[K]*StatsEntry[V])
	}
	if limit > 0 {
		EvictSampled(s.Entries, limit, ns, ttl, func(e *StatsEntry[V]) int64 { return e.LastUsedNs })
	}
	e := &StatsEntry[V]{LastUsedNs: ns}
	s.Entries[key] = e
	return &e.Value
}

func (s *StatsShard[K, V]) Cleanup(before int64, idle func(*V) bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	for k, e := range s.Entries {
		if e.LastUsedNs < before && (idle == nil || idle(&e.Value)) {
			delete(s.Entries, k)
		}
	}
}

func IdleTTL(decay time.Duration) time.Duration { return max(3*time.Minute, 6*decay) }

func AttemptPenalty(ctx context.Context, start, now time.Time) time.Duration {
	penalty := time.Minute
	if deadline, ok := ctx.Deadline(); ok {
		penalty = deadline.Sub(start)
	}
	return min(max(penalty, now.Sub(start)), time.Hour)
}

// SampleShard keeps the percentile scratch space under the same lock as samples.
type SampleShard[K comparable] struct {
	StatsShard[K, sampleStats]
	scratch []time.Duration
}

func (s *SampleShard[K]) AddSample(id K, now time.Time, elapsed, decay time.Duration, limit int) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.Touch(id, Offset(now), limit, IdleTTL(decay)).samples.Add(now, elapsed)
}

func (s *SampleShard[K]) P99(id K, now time.Time) (time.Duration, bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if e := s.Entries[id]; e != nil {
		return e.Value.samples.P99(now, &s.scratch)
	}
	return 0, false
}

func (s *SampleShard[K]) RecordHedge(id K, now time.Time, won bool, decay time.Duration, limit int) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	entry := s.Touch(id, Offset(now), limit, IdleTTL(decay))
	if entry.Outcomes == nil {
		entry.Outcomes = &HedgeOutcomes{}
	}
	entry.Outcomes.Add(now, won)
}

func (s *SampleShard[K]) AllowHedge(id K, now time.Time, draw float64) bool {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	e := s.Entries[id]
	return e == nil || e.Value.Outcomes == nil || e.Value.Outcomes.Allow(now, draw)
}

const shardCount = 64

type nodeStats struct {
	latency  DecayedLatency
	inflight int
}

type NodeEstimate struct {
	Mean, Penalty time.Duration
	Known         bool
	Inflight      int
}

// Store owns one routing domain. Node entries stay pinned during a call.
// Fine-grained observations and hedge samples have independent key spaces.
type Store[F, K comparable] struct {
	nodes                  [shardCount]StatsShard[int64, nodeStats]
	fine                   [shardCount]StatsShard[F, DecayedLatency]
	samples                [shardCount]SampleShard[K]
	fineHash               func(F) uint64
	sampleHash             func(K) uint64
	fineLimit, sampleLimit int
	cleanupMu              sync.Mutex
	nextCleanup            atomic.Int64
}

// NewStore divides each table's total capacity evenly across its shards.
func NewStore[F, K comparable](fineCapacity, sampleCapacity int, fineHash func(F) uint64, sampleHash func(K) uint64) *Store[F, K] {
	return &Store[F, K]{fineHash: fineHash, sampleHash: sampleHash, fineLimit: fineCapacity / shardCount, sampleLimit: sampleCapacity / shardCount}
}

func (s *Store[F, K]) MaybeCleanup(now time.Time, decay time.Duration) {
	ns := Offset(now)
	if ns < s.nextCleanup.Load() || !s.cleanupMu.TryLock() {
		return
	}
	defer s.cleanupMu.Unlock()
	if ns < s.nextCleanup.Load() {
		return
	}
	s.nextCleanup.Store(ns + int64(time.Minute))
	before := ns - int64(IdleTTL(decay))
	for i := range shardCount {
		s.nodes[i].Cleanup(before, func(n *nodeStats) bool { return n.inflight == 0 })
		s.fine[i].Cleanup(before, nil)
		s.samples[i].Cleanup(before, nil)
	}
}

func (s *Store[F, K]) BeginNode(id int64, now time.Time, decay time.Duration) func() {
	s.MaybeCleanup(now, decay)
	shard := &s.nodes[id&(shardCount-1)]
	shard.Mu.Lock()
	n := shard.Touch(id, Offset(now), 0, 0)
	n.inflight++
	shard.Mu.Unlock()
	return func() {
		shard.Mu.Lock()
		n.inflight--
		shard.Mu.Unlock()
	}
}

func (l *DecayedLatency) estimate(now time.Time, decay time.Duration) NodeEstimate {
	mean, known := l.Mean(now, decay)
	return NodeEstimate{Mean: mean, Known: known, Penalty: l.CurrentPenalty(now, decay)}
}

// ReadNode returns a snapshot and whether the node exists, even if its mean expired.
func (s *Store[F, K]) ReadNode(id int64, now time.Time, decay time.Duration) (NodeEstimate, bool) {
	shard := &s.nodes[id&(shardCount-1)]
	shard.Mu.Lock()
	defer shard.Mu.Unlock()
	e := shard.Entries[id]
	if e == nil {
		return NodeEstimate{}, false
	}
	est := e.Value.latency.estimate(now, decay)
	est.Inflight = e.Value.inflight
	return est, true
}

// Update callbacks run under one shard lock and must not retain the entry.
func (s *Store[F, K]) UpdateNode(id int64, now time.Time, update func(*DecayedLatency)) {
	shard := &s.nodes[id&(shardCount-1)]
	shard.Mu.Lock()
	defer shard.Mu.Unlock()
	update(&shard.Touch(id, Offset(now), 0, 0).latency)
}

func (s *Store[F, K]) fineShard(key F) *StatsShard[F, DecayedLatency] {
	return &s.fine[s.fineHash(key)%shardCount]
}

func (s *Store[F, K]) ReadFine(key F, now time.Time, decay time.Duration) (NodeEstimate, bool) {
	shard := s.fineShard(key)
	shard.Mu.Lock()
	defer shard.Mu.Unlock()
	if e := shard.Entries[key]; e != nil {
		return e.Value.estimate(now, decay), true
	}
	return NodeEstimate{}, false
}

func (s *Store[F, K]) UpdateFine(key F, now time.Time, decay time.Duration, update func(*DecayedLatency)) {
	shard := s.fineShard(key)
	shard.Mu.Lock()
	defer shard.Mu.Unlock()
	update(shard.Touch(key, Offset(now), s.fineLimit, IdleTTL(decay)))
}

// DeleteFineIfOlder includes equal timestamps and preserves later observations.
func (s *Store[F, K]) DeleteFineIfOlder(key F, now time.Time) {
	shard := s.fineShard(key)
	shard.Mu.Lock()
	defer shard.Mu.Unlock()
	if e := shard.Entries[key]; e != nil && e.LastUsedNs <= Offset(now) {
		delete(shard.Entries, key)
	}
}

func (s *Store[F, K]) sampleShard(key K) *SampleShard[K] {
	return &s.samples[s.sampleHash(key)%shardCount]
}

func (s *Store[F, K]) AddSample(key K, now time.Time, elapsed, decay time.Duration) {
	s.sampleShard(key).AddSample(key, now, elapsed, decay, s.sampleLimit)
}

func (s *Store[F, K]) P99(key K, now time.Time) (time.Duration, bool) {
	return s.sampleShard(key).P99(key, now)
}

func (s *Store[F, K]) RecordHedge(key K, now time.Time, won bool, decay time.Duration) {
	s.sampleShard(key).RecordHedge(key, now, won, decay, s.sampleLimit)
}

func (s *Store[F, K]) AllowHedge(key K, now time.Time, draw float64) bool {
	return s.sampleShard(key).AllowHedge(key, now, draw)
}
