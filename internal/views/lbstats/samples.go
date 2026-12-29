package lbstats

import (
	"math"
	"slices"
	"time"
)

const (
	hedgeWindow                  = 10 * time.Second
	hedgeRecentSamples           = 100
	hedgeQuantileRefreshInterval = 250 * time.Millisecond
	hedgeWinRateMinSamples       = 10
	hedgeMinWinRate              = 0.3
	hedgeProbeRate               = 0.1
)

type latencySample struct {
	atNs    int64
	latency time.Duration
}

// LatencySamples retains one observation per successful logical request.
type LatencySamples struct {
	ring        [256]latencySample
	next, count int
	cachedP99   time.Duration
	cachedAtNs  int64
	cachedValid bool
}

func (s *LatencySamples) Add(now time.Time, latency time.Duration) {
	if s.count <= hedgeRecentSamples {
		s.cachedValid = false
	}
	s.ring[s.next] = latencySample{Offset(now), latency}
	s.next = (s.next + 1) % len(s.ring)
	s.count = min(s.count+1, len(s.ring))
}

// P99 includes at least the latest 100 observations during low traffic.
func (s *LatencySamples) P99(now time.Time, scratch *[]time.Duration) (time.Duration, bool) {
	if s.count == 0 {
		return 0, false
	}
	ns := Offset(now)
	if s.cachedValid && ns-s.cachedAtNs < int64(hedgeQuantileRefreshInterval) {
		return s.cachedP99, true
	}
	picked := (*scratch)[:0]
	for i := range s.count {
		sample := s.ring[(s.next-1-i+len(s.ring))%len(s.ring)]
		if i < hedgeRecentSamples || ns-sample.atNs <= int64(hedgeWindow) {
			picked = append(picked, sample.latency)
		}
	}
	*scratch = picked
	slices.Sort(picked)
	s.cachedP99 = picked[int(math.Ceil(0.99*float64(len(picked))))-1]
	s.cachedAtNs, s.cachedValid = ns, true
	return s.cachedP99, true
}

type hedgeOutcome struct {
	atNs int64
	won  bool
}

type HedgeOutcomes struct {
	ring        [128]hedgeOutcome
	count, next int
}

func (h *HedgeOutcomes) Add(now time.Time, won bool) {
	h.ring[h.next] = hedgeOutcome{Offset(now), won}
	h.next = (h.next + 1) % len(h.ring)
	h.count = min(h.count+1, len(h.ring))
}

func (h *HedgeOutcomes) WinRate(now time.Time) (float64, bool) {
	ns := Offset(now)
	n, won := 0, 0
	for _, o := range h.ring[:h.count] {
		if ns-o.atNs > int64(hedgeWindow) {
			continue
		}
		n++
		if o.won {
			won++
		}
	}
	if n < hedgeWinRateMinSamples {
		return 0, false
	}
	return float64(won) / float64(n), true
}

// Allow uses a uniform draw in [0,1) for recovery probes.
func (h *HedgeOutcomes) Allow(now time.Time, draw float64) bool {
	rate, known := h.WinRate(now)
	return !known || rate >= hedgeMinWinRate || draw < hedgeProbeRate
}
