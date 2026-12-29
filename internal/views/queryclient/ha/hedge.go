package ha

import (
	"context"
	"time"
)

// Hedge starts the primary (0) and at most one alternate (1). Prepare runs on
// the coordinator before the returned work starts. Discard may race that work.
// Streams that outlive setup need their own lifetime and transfer on success.
type Hedge[T any] struct {
	Delay         time.Duration
	Prepare       func(context.Context, int) func() (T, error)
	Admit         func(finished func() bool) bool
	Discard       func(int)
	Overtaken     func(time.Time)
	RecordOutcome func(time.Time, bool)
	CountFailures func([2]error) bool
}

// RaceHedge returns a winner, or failures in dispatch order. A fast failure
// before admission belongs to the ordinary retry policy. A late loser can
// always deliver its result without waiting for the caller.
func RaceHedge[T any](ctx context.Context, h Hedge[T]) (value T, winner int, failures []error) {
	winner = -1
	type result struct {
		index int
		value T
		err   error
	}
	done := make(chan result, 2)
	raceCtx, cancel := context.WithCancel(ctx)
	var errs [2]error
	launched := 0
	launch := func(i int) {
		launched++
		run := h.Prepare(raceCtx, i)
		go func() { v, err := run(); done <- result{i, v, err} }()
	}
	defer func() {
		cancel()
		for i := 0; i < launched; i++ {
			if i != winner && h.Discard != nil {
				h.Discard(i)
			}
		}
	}()
	timer := time.NewTimer(h.Delay)
	defer timer.Stop()
	launch(0)
	finished := func() bool { return len(done) > 0 }
	for pending := 1; pending > 0; {
		select {
		case <-ctx.Done():
			return value, -1, []error{ctx.Err()}
		case <-timer.C:
			if !finished() && h.Admit(finished) {
				launch(1)
				pending++
			}
		case res := <-done:
			timer.Stop()
			if ctx.Err() != nil {
				return value, -1, []error{ctx.Err()}
			}
			if res.err != nil {
				errs[res.index] = res.err
				pending--
				continue
			}
			if launched == 2 {
				now := time.Now()
				if res.index == 1 {
					h.Overtaken(now)
				}
				h.RecordOutcome(now, res.index == 1)
			}
			return res.value, res.index, nil
		}
	}
	if launched == 2 && h.CountFailures(errs) {
		h.RecordOutcome(time.Now(), false)
	}
	return value, -1, errs[:launched]
}

// HedgeSlot coordinates admission across successive planning attempts.
type HedgeSlot interface {
	Available() bool
	TryClaim() bool
}
