// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pkindex

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	// warnFailures is the number of failed handovers in a row after which a failed
	// handover logs at warn level.
	warnFailures = 5

	// scheduleState values for handoverSchedule.running. Handover and periodic
	// manifest refresh claim the same atomic state via CAS so they never run
	// concurrently on the same Index, while reapHandover only reaps handover
	// tasks and cannot clobber an active refresh.
	scheduleIdle     int32 = 0
	scheduleHandover int32 = 1
	scheduleRefresh  int32 = 2
)

// handoverSchedule is what the driver keeps about the handovers of one Index:
// whether a handover or refresh runs, whether handovers stopped, the highest
// requested flush time tick, and when the next handover may start. The driver
// step reads and changes the non-atomic fields only while running is not
// scheduleHandover, and the handover task only while running is
// scheduleHandover. The atomics are the exception: the observe raises
// requestedFlushTT and reads the others from its own goroutine.
type handoverSchedule struct {
	// running holds scheduleIdle, scheduleHandover, or scheduleRefresh.
	running atomic.Int32
	// stopped is set after a fatal handover error. The Index keeps serving
	// writes, but it does not hand over again.
	stopped atomic.Bool
	// requestedFlushTT is the highest time tick requested via RequestFlush /
	// RequestFlushAll. It is never reset: a request is served once
	// LastCommittedTimeTick reaches it.
	requestedFlushTT atomic.Uint64
	// retryAt is the instant of the next attempt after a failure, in unix
	// nanoseconds, 0 when the Index is not in backoff. The task sets it from
	// backoff, so that the observe can read it without the backoff.
	retryAt atomic.Int64
	// backoff and failures are reset on a success with the current params.
	backoff  *typeutil.BackoffWithInstant
	failures int
	handle   nodescheduler.TaskHandle
}

func (s *handoverSchedule) isRunning() bool {
	return s.running.Load() != scheduleIdle
}

// nextAttempt returns the instant of the next attempt after a failure, the
// zero time when the Index is not in backoff.
func (s *handoverSchedule) nextAttempt() time.Time {
	at := s.retryAt.Load()
	if at == 0 {
		return time.Time{}
	}
	return time.Unix(0, at)
}

// startDriver starts the driver goroutine. It sleeps until ObserveTimeTick
// signals a trigger, the backoff of a failed handover ends, or the periodic
// manifest refresh interval elapses.
func (c *PChannelIndexManager) startDriver(done chan struct{}) {
	go func() {
		defer close(done)
		timer := time.NewTimer(time.Hour)
		if !timer.Stop() {
			<-timer.C
		}
		defer timer.Stop()
		if next := c.initRefreshSchedule(time.Now()); !next.IsZero() {
			timer.Reset(max(time.Duration(0), time.Until(next)))
		}
		for {
			select {
			case <-c.ctx.Done():
				return
			case <-c.wake:
			case <-timer.C:
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			if next := c.step(time.Now()); !next.IsZero() {
				timer.Reset(max(time.Duration(0), time.Until(next)))
			}
		}
	}()
}

// step picks the indexes that hand over now, submits their handovers, and
// triggers a periodic manifest refresh pass when due. It returns the earliest
// instant at which the driver must wake again (for handover backoff or the
// next manifest refresh), or zero when neither is scheduled.
func (c *PChannelIndexManager) step(now time.Time) time.Time {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return time.Time{}
	}
	defer c.lifetime.Done()
	c.steps.Add(1)
	for _, idx := range c.dirtyIndexes() {
		c.reapHandover(&idx.schedule)
	}
	picks, preempt, walUrgent, next := c.evaluate(now)
	for _, idx := range preempt {
		idx.cancelRefresh()
	}
	c.submitHandoverPicks(picks, walUrgent)
	refreshNext := c.maybeScheduleRefresh(now)
	return earliestTime(next, refreshNext)
}

func (c *PChannelIndexManager) submitHandoverPicks(picks []flushPick, walUrgent *Index) {
	stalled := false
	for _, p := range picks {
		if c.submitHandover(p) {
			if p.trigger == flushTriggerStall {
				stalled = true
			}
		} else if isUrgentHandoverTrigger(p.trigger) || p.idx == walUrgent {
			// An urgent handover lost the CAS to a concurrent periodic refresh;
			// cancel the refresh so it yields and wakes the driver promptly.
			p.idx.cancelRefresh()
		}
	}
	if stalled {
		// the next stall pick comes a stall timeout later, not at the next
		// TimeTick while this handover runs
		c.stallSince.Store(0)
	}
}

// pickHandovers returns the indexes that hand over now (each labeled with its
// trigger) and the earliest instant at which a dirty Index in backoff may
// retry (zero when none is). Only the driver step calls it: it reaps the
// finished tasks first.
func (c *PChannelIndexManager) pickHandovers(now time.Time) ([]flushPick, time.Time) {
	for _, idx := range c.dirtyIndexes() {
		c.reapHandover(&idx.schedule)
	}
	picks, _, _, next := c.evaluate(now)
	return picks, next
}

// stalledFor returns how long, by observed time, the index has held the
// checkpoint back: the physical time between stallSince and lastObserved.
func (c *PChannelIndexManager) stalledFor() time.Duration {
	since := c.stallSince.Load()
	if since == 0 {
		return 0
	}
	d := tsoutil.PhysicalTime(c.lastObserved.Load()).Sub(tsoutil.PhysicalTime(since))
	if d < 0 {
		return 0
	}
	return d
}

// wantsHandover is the check of the observe: it reports whether the driver
// would hand an Index over now. It evaluates the same conditions as the
// driver, so an Index in backoff does not wake the driver: the backoff timer
// of the driver does. It only reads.
func (c *PChannelIndexManager) wantsHandover() bool {
	picks, preempt, _, _ := c.evaluate(time.Now())
	return len(picks) > 0 || len(preempt) > 0
}

// submitHandover submits one handover of p.idx to the node scheduler. Only the
// driver step and the tests call it. It claims s.running via CAS to remain
// mutually exclusive with periodic manifest refresh on the same Index, and
// returns whether a handover task was submitted.
func (c *PChannelIndexManager) submitHandover(p flushPick) bool {
	s := &p.idx.schedule
	if !s.running.CompareAndSwap(scheduleIdle, scheduleHandover) {
		return false
	}
	s.handle = c.m.cfg.Sched.Submit(&handoverTask{c: c, idx: p.idx, trigger: p.trigger})
	return true
}

// reapHandover clears running when the scheduler finished a handover task
// without running it, for example after the scheduler closed. Only the driver
// step calls it, and it only touches scheduleHandover so a stale completed
// handle can never clear an active periodic manifest refresh.
func (c *PChannelIndexManager) reapHandover(s *handoverSchedule) {
	if s.handle == nil || s.running.Load() != scheduleHandover {
		return
	}
	done, cancel := context.WithCancel(context.Background())
	cancel()
	// Wait returns nil only when the task is finished. Use CAS so a handover
	// that just finished and was immediately followed by a refresh cannot have
	// the refresh's scheduleRefresh state clobbered.
	if s.handle.Wait(done) == nil {
		s.handle = nil
		s.running.CompareAndSwap(scheduleHandover, scheduleIdle)
	}
}

// handoverTask runs one handover of an Index on the node scheduler.
type handoverTask struct {
	c       *PChannelIndexManager
	idx     *Index
	trigger flushTrigger
}

// Execute runs the handover. It always returns nil: the driver retries a
// failed handover with backoff.
func (t *handoverTask) Execute(ctx context.Context) error {
	t.c.runHandover(ctx, t.idx, t.trigger)
	return nil
}

// runHandover runs one handover step of idx and records its outcome in the
// schedule: a success resets the backoff, a retryable failure advances it, a
// fatal error stops the handovers of the Index and marks the WAL unavailable.
func (c *PChannelIndexManager) runHandover(ctx context.Context, idx *Index, trigger flushTrigger) {
	s := &idx.schedule
	retry := false
	defer func() {
		s.running.Store(scheduleIdle)
		if !c.holdsCheckpointBack(*c.tail.Load()) {
			c.stallSince.Store(0)
		}
		c.updateMetrics()
		if retry {
			// the driver sets its timer from the backoff at its next step;
			// it must see running false, so signal after the store
			c.signal()
		}
	}()
	nodeID := paramtable.GetStringNodeID()
	committed, err := idx.Handover(ctx)
	switch {
	case err == nil:
		if committed {
			if s.failures > 0 {
				s.backoff, s.failures = c.newBackoff(), 0
				s.retryAt.Store(0)
			}
			metrics.StreamingNodePKIndexHandoverTotal.WithLabelValues(nodeID, string(trigger)).Inc()
			if c.completePostActivateFloor(idx) {
				retry = true
			}
		}
	case errors.Is(err, context.Canceled):
		// the Index or the scheduler is closing, this is not a failure
	case errors.Is(err, ErrFenced):
		// A higher writer term was persisted (e.g., cooperative WAL transfer
		// awaiting Seal). Stop manifest publication and keep the checkpoint
		// constraint without marking the WAL unavailable, matching
		// RecoveryStorage / replica_views / snview on ErrRecoveryWriterFenced.
		s.stopped.Store(true)
		metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, string(stageOf(err)), "fenced").Inc()
		idx.logger.Info(ctx, "primary key index handover fenced, stopping manifest publication", mlog.Err(err))
	case IsFatal(err):
		s.stopped.Store(true)
		metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, string(stageOf(err)), "fatal").Inc()
		idx.logger.Error(ctx, "primary key index handover failed, the WAL becomes unavailable", mlog.Err(err))
		c.fatal(err)
	default:
		s.failures++
		s.backoff.UpdateInstantWithNextBackOff()
		s.retryAt.Store(s.backoff.NextInstant().UnixNano())
		retry = true
		reason := "retryable"
		if errors.Is(err, ErrSSTReclaimed) {
			reason = "reclaimed"
		}
		metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, string(stageOf(err)), reason).Inc()
		fields := []mlog.Field{mlog.Int("failures", s.failures), mlog.Bool("pending", idx.hasPending()), mlog.Err(err)}
		if s.failures > warnFailures {
			idx.logger.Warn(ctx, "primary key index handover failed, retry later", fields...)
		} else {
			idx.logger.Info(ctx, "primary key index handover failed, retry later", fields...)
		}
	}
}

// evaluate snapshots the dirty indexes and pchannel state, then delegates
// trigger selection to pickFlushes.
//
// The candidates come from the dirty heap, which holds every dirty Index of a
// node with a Committer: an Index with nothing to publish is never a
// candidate, and a pending request counts as dirty. So an evaluation costs
// the number of dirty Indexes, and an idle pchannel allocates nothing.
//
// The observe calls it from its goroutine and the driver step from its own,
// so it only reads: the dirty set, the stats of the engines, and atomics.
func (c *PChannelIndexManager) evaluate(now time.Time) ([]flushPick, []*Index, *Index, time.Time) {
	dirty := c.dirtyIndexes()
	if len(dirty) == 0 {
		return nil, nil, nil, time.Time{}
	}
	state := c.snapshotFlushState(dirty)
	params := c.m.cfg.Params()
	picks, next := pickFlushes(state, params, now)
	preempt, walUrgent := pickPreemptedRefreshes(state, params, now)
	return picks, preempt, walUrgent, next
}

// snapshotFlushState collects the read-only state evaluated by pickFlushes.
func (c *PChannelIndexManager) snapshotFlushState(dirty []*Index) flushPolicyState {
	tail := *c.tail.Load()
	candidates := make([]flushCandidate, len(dirty))
	for i, idx := range dirty {
		s := &idx.schedule
		running := s.running.Load()
		ready := !s.stopped.Load() && idx.Ready()
		stats := idx.eng.Stats()
		candidates[i] = flushCandidate{
			idx:              idx,
			runnable:         running == scheduleIdle && ready,
			refreshing:       running == scheduleRefresh && ready,
			retryAt:          s.nextAttempt(),
			dirty:            idx.dirty(),
			hasPending:       idx.hasPending(),
			lastCommitted:    idx.LastCommittedTimeTick(),
			requestedFlushTT: s.requestedFlushTT.Load(),
			activeBytes:      stats.ActiveBytes,
			activeL0Files:    stats.ActiveL0Files,
		}
	}
	return flushPolicyState{
		lastObserved:        c.lastObserved.Load(),
		tail:                tail,
		holdsCheckpointBack: c.holdsCheckpointBack(tail),
		stalledFor:          c.stalledFor(),
		candidates:          candidates,
	}
}

// newBackoff returns the handover backoff of an Index with the current
// params.
func (c *PChannelIndexManager) newBackoff() *typeutil.BackoffWithInstant {
	params := c.m.cfg.Params()
	return typeutil.NewBackoffWithInstant(typeutil.BackoffTimerConfig{
		Backoff: typeutil.BackoffConfig{
			InitialInterval: params.BackoffBase,
			Multiplier:      2,
			MaxInterval:     params.MaxBackoff,
		},
	})
}
