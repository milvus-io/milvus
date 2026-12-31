package ha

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

func TestStoreLifetimeAndIsolation(t *testing.T) {
	hash := func(id int) uint64 { return uint64(id) }
	s := NewStore(64, 64, hash, hash)
	other := NewStore(64, 64, hash, hash)
	now := time.Now()
	const decay = time.Second
	end := s.BeginNode(1, now, decay)
	update := func(l *DecayedLatency) { l.RecordSuccess(now, time.Millisecond, decay) }
	s.UpdateNode(1, now, update)
	s.UpdateFine(1, now, decay, update)
	s.DeleteFineIfOlder(1, now.Add(-1))
	if est, ok := s.ReadFine(1, now, decay); !ok || !est.Known || est.Mean != time.Millisecond {
		t.Fatal(est)
	}
	s.DeleteFineIfOlder(1, now)
	if _, ok := s.ReadFine(1, now, decay); ok {
		t.Fatal("equal timestamp retained")
	}
	s.AddSample(1, now, time.Millisecond, decay)
	if s.sampleShard(1).Entries[1].Value.Outcomes != nil {
		t.Fatal("allocated hedge state before first hedge")
	}
	for range 10 {
		s.RecordHedge(1, now, false, decay)
	}
	if s.AllowHedge(1, now, 0.8) || !other.AllowHedge(1, now, 0.8) {
		t.Fatal("shared outcome")
	}
	if _, ok := other.ReadNode(1, now, decay); ok {
		t.Fatal("shared node")
	}
	if _, ok := other.P99(1, now); ok {
		t.Fatal("shared sample")
	}
	if value, ok := s.P99(1, now); !ok || value != time.Millisecond {
		t.Fatal(value)
	}
	s.UpdateFine(1, now, decay, update)
	s.MaybeCleanup(now.Add(4*time.Minute), decay)
	if est, ok := s.ReadNode(1, now, decay); !ok || est.Inflight != 1 || !est.Known {
		t.Fatal(est)
	}
	if _, ok := s.ReadFine(1, now, decay); ok {
		t.Fatal("idle fine entry")
	}
	if _, ok := s.P99(1, now); ok {
		t.Fatal("idle sample")
	}
	end()
	s.MaybeCleanup(now.Add(5*time.Minute), decay)
	if _, ok := s.ReadNode(1, now, decay); ok {
		t.Fatal("unreferenced node")
	}
}

func TestStoreConcurrentCleanup(t *testing.T) {
	hash := func(id int) uint64 { return uint64(id) }
	s := NewStore(128, 128, hash, hash)
	now := time.Now()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := range 100 {
				key := 1 + 64*i
				at := now.Add(time.Duration(j) * time.Minute)
				end := s.BeginNode(1, at, time.Second)
				s.UpdateFine(key, at, time.Second, func(l *DecayedLatency) { l.RecordOverload(at, time.Second, time.Second) })
				s.AddSample(key, at, time.Second, time.Second)
				s.RecordHedge(key, at, true, time.Second)
				s.MaybeCleanup(at.Add(4*time.Minute), time.Second)
				if est, ok := s.ReadNode(1, at, time.Second); !ok || est.Inflight < 1 {
					t.Error("lost live node")
				}
				s.ReadFine(key, at, time.Second)
				s.P99(key, at)
				s.AllowHedge(key, at, 0.5)
				s.DeleteFineIfOlder(key, at)
				end()
			}
		})
	}
	wg.Wait()
}

func TestNodeCost(t *testing.T) {
	for _, tc := range []struct {
		est  NodeEstimate
		want float64
	}{
		{NodeEstimate{Mean: 20, Inflight: 2}, 15},
		{NodeEstimate{Known: true, Mean: 1}, 2},
		{NodeEstimate{Known: true, Mean: 7, Inflight: 1}, 14},
		{NodeEstimate{Penalty: 9, Inflight: 2}, 27},
	} {
		if got := NodeCost(tc.est, 5, 2); got != tc.want {
			t.Fatalf("%+v cost %v, want %v", tc.est, got, tc.want)
		}
	}
}

func TestSelectionConfigNormalize(t *testing.T) {
	defaults := SelectionConfig{Decay: 10 * time.Second, MinShare: 0.001, HedgeMinDelay: 200 * time.Millisecond}
	if got := Snapshot(nil); got != defaults {
		t.Fatalf("nil provider got %+v", got)
	}
	for _, share := range []float64{math.NaN(), -1, 0, 1, 2} {
		cfg := SelectionConfig{Decay: -1, MinShare: share, HedgeMinDelay: -1}
		if got := cfg.Normalize(); got != defaults {
			t.Fatalf("got %+v for %+v", got, cfg)
		}
	}
	cfg := SelectionConfig{LatencyWeighted: true, Decay: time.Minute, MinShare: .1, HedgeEnabled: true, HedgeMinDelay: time.Second}
	if got := Snapshot(func() SelectionConfig { return cfg }); got != cfg {
		t.Fatalf("got %+v for %+v", got, cfg)
	}
}
