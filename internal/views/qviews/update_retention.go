package qviews

import (
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/conc"
)

var updateGCPool = sync.OnceValue(func() *conc.Pool[struct{}] {
	return conc.NewPool[struct{}](1, conc.WithNonBlocking(true))
})

// UpdateGCScheduler is shared by all reads and writes to a physical segment.
// Scheduling alone does not authorize reclamation. The worker must pin the
// owner and reserve a safe cutoff under its read admission protocol.
type UpdateGCScheduler struct {
	mu           sync.Mutex
	nextEligible time.Time
	inFlight     bool
}

// TryScheduleGC never waits for another caller or an available worker.
func (s *UpdateGCScheduler) TryScheduleGC(now time.Time, run func()) bool {
	return s.trySchedule(now, run, func(task func()) bool {
		f := updateGCPool().Submit(func() (struct{}, error) {
			task()
			return struct{}{}, nil
		})
		return !f.Done() || f.Err() == nil
	})
}

func (s *UpdateGCScheduler) trySchedule(now time.Time, run func(), submit func(func()) bool) bool {
	if !s.mu.TryLock() {
		return false
	}
	defer s.mu.Unlock()
	if s.inFlight || now.Before(s.nextEligible) {
		return false
	}
	s.inFlight = true
	if !submit(func() {
		defer func() {
			s.mu.Lock()
			s.inFlight = false
			s.mu.Unlock()
		}()
		run()
	}) {
		s.inFlight = false
		s.nextEligible = now.Add(time.Second)
		return false
	}
	s.nextEligible = now.Add(300 * time.Second)
	return true
}
