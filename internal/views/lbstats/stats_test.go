package lbstats

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDecayedLatency(t *testing.T) {
	var s DecayedLatency
	now := time.Now()
	const d = 10 * time.Second
	if _, ok := s.Mean(now, d); ok {
		t.Fatal("cold mean")
	}
	s.RecordSuccess(now, 10*time.Millisecond, d)
	s.RecordSuccess(now.Add(d), 20*time.Millisecond, d)
	s.RecordSuccess(now, 30*time.Millisecond, d)
	want := time.Duration(float64(time.Millisecond) * (10/math.Exp(1) + 50) / (1/math.Exp(1) + 2))
	if got, ok := s.Mean(now.Add(7*d), d); !ok || got != want {
		t.Fatalf("got %v, want %v", got, want)
	}
	if _, ok := s.Mean(now.Add(7*d+1), d); ok {
		t.Fatal("stale mean")
	}
	now = now.Add(d)
	for range 2 {
		s.RecordFailure(now, time.Minute, d)
	}
	if s.CurrentPenalty(now, d) != 0 {
		t.Fatal("early penalty")
	}
	s.RecordOverload(now, 500*time.Millisecond, d)
	if s.failures != 2 {
		t.Fatal("overload altered hard failures")
	}
	s.RecordFailure(now, time.Minute, d)
	s.RecordOverload(now, time.Second, d)
	if s.CurrentPenalty(now, d) != time.Minute {
		t.Fatal("weakened penalty")
	}
	s.RecordSuccess(now, d, d)
	if s.failures != 0 || s.CurrentPenalty(now.Add(d), d) != time.Duration(float64(time.Minute)/math.Exp(1)) {
		t.Fatal("reset or decay")
	}
}

func TestSamplesAndOutcomes(t *testing.T) {
	now := time.Now()
	var s LatencySamples
	var scratch []time.Duration
	if _, ok := s.P99(now, &scratch); ok {
		t.Fatal("cold p99")
	}
	for i := range 300 {
		s.Add(now, time.Duration(i+1))
	}
	if p, ok := s.P99(now, &scratch); !ok || p != 298 || len(scratch) != 256 {
		t.Fatal(p, len(scratch))
	}
	for range 100 {
		s.Add(now.Add(time.Second), time.Millisecond)
	}
	if p, _ := s.P99(now, &scratch); p != 298 {
		t.Fatal("cache", p)
	}
	if p, _ := s.P99(now.Add(250*time.Millisecond), &scratch); p != time.Millisecond {
		t.Fatal("refresh", p)
	}
	s.P99(now.Add(12*time.Second), &scratch)
	if len(scratch) != 100 {
		t.Fatal("recent", len(scratch))
	}
	var h HedgeOutcomes
	for range 9 {
		h.Add(now, false)
	}
	if !h.Allow(now, 0.9) {
		t.Fatal("warmup")
	}
	h.Add(now, false)
	if h.Allow(now, 0.1) || !h.Allow(now, 0.09) {
		t.Fatal("probe")
	}
	for range 128 {
		h.Add(now, true)
	}
	if rate, ok := h.WinRate(now); !ok || rate != 1 || !h.Allow(now, 0.9) {
		t.Fatal("wrap", rate)
	}
	if !h.Allow(now.Add(11*time.Second), 0.9) {
		t.Fatal("expired")
	}
}

func TestRetryBudget(t *testing.T) {
	b := NewRetryBudget()
	now := time.Now()
	for range 100 {
		if !b.TryConsume(now) {
			t.Fatal("short burst")
		}
	}
	if b.TryConsume(now) || b.TryConsume(now.Add(-time.Minute)) {
		t.Fatal("burst or clock rollback")
	}
	for range 5 {
		b.Deposit(now)
	}
	if !b.TryConsume(now) || b.TryConsume(now) || !b.TryConsume(now.Add(100*time.Millisecond)) {
		t.Fatal("deposit or refill")
	}
	var wg sync.WaitGroup
	var used atomic.Int64
	for range 200 {
		wg.Go(func() {
			b.Deposit(now)
			if b.TryConsume(now) {
				used.Add(1)
			}
		})
	}
	wg.Wait()
	for b.TryConsume(now) {
		used.Add(1)
	}
	if used.Load() != 40 {
		t.Fatal(used.Load())
	}
}

func TestEvictSampled(t *testing.T) {
	m := map[int]int64{1: 1, 2: 5, 3: 4}
	used := func(n int64) int64 { return n }
	EvictSampled(m, 4, 10, 6, used)
	if len(m) != 3 {
		t.Fatal("under capacity")
	}
	EvictSampled(m, 3, 10, 6, used)
	if _, ok := m[1]; ok {
		t.Fatal("idle")
	}
	EvictSampled(m, 2, 10, 20, used)
	if len(m) != 1 || m[2] != 5 {
		t.Fatal("oldest", m)
	}
	for i := range 1000 {
		n := 0
		EvictSampled(m, 16, 10, 20, func(v int64) int64 { n++; return v })
		m[i] = 10
		if n > 8 || len(m) > 16 {
			t.Fatal(n, len(m))
		}
	}
}

func TestSampleShardIsolation(t *testing.T) {
	var sn, qn SampleShard[int64]
	now := time.Now()
	sn.AddSample(11, now, time.Millisecond, time.Minute, 4)
	qn.AddSample(11, now, time.Second, time.Minute, 4)
	for range hedgeWinRateMinSamples {
		sn.RecordHedge(11, now, false, time.Minute, 4)
	}
	if sn.AllowHedge(11, now, 0.5) || !qn.AllowHedge(11, now, 0.5) {
		t.Fatal("hedge outcomes must stay local to each store")
	}
	sn.Cleanup(Offset(now.Add(time.Hour)), nil)
	if _, ok := sn.P99(11, now); ok {
		t.Fatal("idle SN samples were retained")
	}
	if p99, ok := qn.P99(11, now); !ok || p99 != time.Second {
		t.Fatalf("unexpected QN latency after SN eviction %v, %v", p99, ok)
	}
}

func TestPickCostMinimumShare(t *testing.T) {
	pool := []float64{1, 3}
	cost := func(c float64) float64 { return c }
	// The first route gets 0.1 + 0.8 * 0.75 = 0.7 of the interval.
	if PickCost(pool, cost, 0.1, 0.69) != 0 || PickCost(pool, cost, 0.1, 0.71) != 1 {
		t.Fatal("incorrect inverse-cost distribution")
	}
	if PickCost(pool, cost, 0.8, 0.51) != 1 {
		t.Fatal("oversubscribed exploration must be uniform")
	}
}

func TestRaceHedgeCancellationDiscardsUnpublishedResult(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	discarded := -1
	_, winner, errs := RaceHedge(ctx, Hedge[int]{
		Delay: time.Hour,
		Prepare: func(context.Context, int) func() (int, error) {
			return func() (int, error) { cancel(); return 42, nil }
		},
		Discard: func(i int) { discarded = i },
	})
	if winner != -1 || discarded != 0 || len(errs) != 1 || errs[0] != context.Canceled {
		t.Fatalf("winner %d, discarded %d, errors %v", winner, discarded, errs)
	}
}
