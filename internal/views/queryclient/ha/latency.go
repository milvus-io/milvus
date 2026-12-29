// Package ha provides selection, latency tracking, retry budgets and hedging
// shared by WAL and QueryNode routing. Each caller owns its statistics and budget.
package ha

import (
	"math"
	"time"
)

var epoch = time.Now()

// Offset keeps timestamps in large tables and sample rings pointer-free.
func Offset(now time.Time) int64 { return now.Sub(epoch).Nanoseconds() }

const failuresBeforePenalty = 3

// DecayedLatency tracks successful latency independently of failure penalties.
type DecayedLatency struct {
	sum, count  float64
	sumAtNs     int64
	penalty     time.Duration
	penaltyAtNs int64
	failures    int
}

func decayFactor(elapsed int64, decay time.Duration) float64 {
	if elapsed <= 0 || decay <= 0 {
		return 1
	}
	return math.Exp(-float64(elapsed) / float64(decay))
}

func (s *DecayedLatency) RecordSuccess(now time.Time, latency, decay time.Duration) {
	ns := Offset(now)
	if s.count != 0 && ns < s.sumAtNs {
		ns = s.sumAtNs
	}
	f := decayFactor(ns-s.sumAtNs, decay)
	s.sum, s.count = s.sum*f+float64(latency), s.count*f+1
	s.sumAtNs, s.failures = ns, 0
}

func (s *DecayedLatency) Mean(now time.Time, decay time.Duration) (time.Duration, bool) {
	if s.count == 0 || Offset(now)-s.sumAtNs > int64(6*decay) {
		return 0, false
	}
	return time.Duration(s.sum / s.count), true
}

func (s *DecayedLatency) CurrentPenalty(now time.Time, decay time.Duration) time.Duration {
	if s.penalty == 0 {
		return 0
	}
	return time.Duration(float64(s.penalty) * decayFactor(Offset(now)-s.penaltyAtNs, decay))
}

func (s *DecayedLatency) RecordFailure(now time.Time, penalty, decay time.Duration) {
	s.failures++
	if s.failures >= failuresBeforePenalty {
		s.applyPenalty(now, penalty, decay)
	}
}

// RecordOverload leaves the consecutive hard failure count unchanged.
func (s *DecayedLatency) RecordOverload(now time.Time, penalty, decay time.Duration) {
	s.applyPenalty(now, penalty, decay)
}

func (s *DecayedLatency) applyPenalty(now time.Time, penalty, decay time.Duration) {
	if penalty > s.CurrentPenalty(now, decay) {
		ns := Offset(now)
		if s.penalty > 0 {
			ns = max(ns, s.penaltyAtNs)
		}
		s.penalty, s.penaltyAtNs = penalty, ns
	}
}
