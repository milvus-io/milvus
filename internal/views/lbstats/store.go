package lbstats

import (
	"context"
	"sync"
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
