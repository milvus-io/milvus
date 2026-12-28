package lbstats

import (
	"sync"
	"time"
)

// RetryBudget limits logical dispatches, independently of fan-out width.
type RetryBudget struct {
	mu                              sync.Mutex
	lastNs                          int64
	ratio, perSecond, burst, tokens float64
}

func NewRetryBudget() *RetryBudget {
	return NewRetryBudgetWithParams(time.Now(), 0.2, 10, 100)
}

// NewRetryBudgetWithParams starts full. A zero refill rate disables time credit.
func NewRetryBudgetWithParams(now time.Time, ratio, perSecond, burst float64) *RetryBudget {
	return &RetryBudget{lastNs: Offset(now), ratio: ratio, perSecond: perSecond, burst: burst, tokens: burst}
}

func (b *RetryBudget) refill(now time.Time, credit float64) {
	ns := max(Offset(now), b.lastNs)
	b.tokens = min(b.burst, b.tokens+credit+float64(ns-b.lastNs)/float64(time.Second)*b.perSecond)
	b.lastNs = ns
}

func (b *RetryBudget) Deposit(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill(now, b.ratio)
}

func (b *RetryBudget) TryConsume(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill(now, 0)
	// Fractional credits can land a few ulps below a whole token.
	if b.tokens < 1-1e-9 {
		return false
	}
	b.tokens--
	return true
}
