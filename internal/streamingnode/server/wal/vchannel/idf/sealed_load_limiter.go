package idf

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

// A resize to one can disable background reads mid-flight. This private
// signal discards a partial aggregate and never escapes the oracle.
var errNoWarmCapacity = merr.WrapErrServiceNotReadyMsg("no background BM25 read capacity")

// warmReadDemand belongs to one prewarm-initiated materialization. Its fields
// are protected by the process-wide limiter. A nil demand is foreground work.
type warmReadDemand struct {
	queries int
	active  int
}

// Check both budgets under one lock. A warm waiting for its smaller budget
// must never hold a permit needed by a query, or vice versa.
type sealedStatsLoadLimiter struct {
	mu         sync.Mutex
	cond       *syncutil.ContextCond
	capacity   int
	active     int
	background int
}

func newSealedStatsLoadLimiter(capacity int) *sealedStatsLoadLimiter {
	l := &sealedStatsLoadLimiter{capacity: capacity}
	l.cond = syncutil.NewContextCond(&l.mu)
	return l
}

func (l *sealedStatsLoadLimiter) SetCapacity(capacity int) {
	l.cond.LockAndBroadcast()
	l.capacity = capacity
	l.mu.Unlock()
}

func (l *sealedStatsLoadLimiter) Cap() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.capacity
}

func (l *sealedStatsLoadLimiter) Current() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.active
}

// Called under oracle.mu. The limiter never calls back into an oracle.
// A joining query can unblock a queued warm. When the last query leaves,
// charge any outstanding reads back to the background budget without revoking them.
func (l *sealedStatsLoadLimiter) changeQueries(warm *warmReadDemand, delta int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	warm.queries += delta
	if warm.queries == 1 && delta > 0 {
		l.background -= warm.active
		l.cond.UnsafeBroadcast()
	} else if warm.queries == 0 {
		l.background += warm.active
		if l.capacity == 1 {
			// A queued read is now ineligible even if no holder releases.
			l.cond.UnsafeBroadcast()
		}
	}
}

func (l *sealedStatsLoadLimiter) acquire(ctx context.Context, warm *warmReadDemand) error {
	l.mu.Lock()
	for {
		if err := ctx.Err(); err != nil {
			l.mu.Unlock()
			return err
		}
		background := warm != nil && warm.queries == 0
		if background && l.capacity == 1 {
			l.mu.Unlock()
			return errNoWarmCapacity
		}
		if l.active < l.capacity && (!background || l.background < l.capacity/2) {
			l.active++
			if warm != nil {
				warm.active++
			}
			if background {
				l.background++
			}
			l.mu.Unlock()
			return nil
		}
		if err := l.cond.Wait(ctx); err != nil {
			return err // Wait leaves the mutex unlocked on cancellation.
		}
	}
}

func (l *sealedStatsLoadLimiter) release(warm *warmReadDemand) {
	l.cond.LockAndBroadcast()
	defer l.mu.Unlock()
	l.active--
	if warm != nil {
		warm.active--
		if warm.queries == 0 {
			l.background--
		}
	}
}
