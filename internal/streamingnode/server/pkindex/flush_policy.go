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
	"slices"
	"time"
)

// This file holds the pure flush-trigger policy for primary key index
// handovers. "Flush" here means rotating a vchannel's active generation into
// L0 SSTs, uploading them to object storage, and committing the flush to the
// manifest (as distinct from Pebble's internal memtable flush and the WAL's
// ManualFlush message).
//
// The policy operates on a read-only snapshot collected by the handover driver
// and never acquires locks or touches engine state.

// flushTrigger names the policy rule that selected an Index for handover.
type flushTrigger string

const (
	flushTriggerPending  flushTrigger = "pending"
	flushTriggerExplicit flushTrigger = "explicit"
	flushTriggerSize     flushTrigger = "size"
	flushTriggerActiveL0 flushTrigger = "active_l0"
	flushTriggerTail     flushTrigger = "tail"
	flushTriggerStall    flushTrigger = "stall"
)

// flushPick is one Index selected by pickFlushes together with the trigger
// rule that selected it.
type flushPick struct {
	idx     *Index
	trigger flushTrigger
}

// flushCandidate is the point-in-time state of one dirty vchannel Index used
// to evaluate flush triggers.
type flushCandidate struct {
	idx              *Index
	runnable         bool      // not running, not stopped, and Ready()
	refreshing       bool      // running periodic manifest refresh, not stopped, and Ready()
	retryAt          time.Time // zero when not in backoff
	dirty            bool
	hasPending       bool
	lastCommitted    uint64
	requestedFlushTT uint64
	activeBytes      uint64
	activeL0Files    int
}

// flushPolicyState is the point-in-time pchannel state evaluated by
// pickFlushes.
type flushPolicyState struct {
	lastObserved        uint64
	tail                WALTailSnapshot
	holdsCheckpointBack bool
	stalledFor          time.Duration
	candidates          []flushCandidate
}

// pickFlushes evaluates all flush triggers at now against state. It returns
// the indexes to hand over now (each labeled with its trigger) and the
// earliest instant at which a dirty Index in backoff may retry (zero when none
// is).
//
// Per-index triggers (pending retry, explicit flush, active generation size,
// active generation L0 file count) run independently for each runnable
// candidate. PChannel WAL-bound triggers
// (tail size, soft pressure, checkpoint stall) hand over only the dirty Index
// with the oldest commit—the one holding LastAcked back. When that oldest
// Index cannot run now, WAL-bound triggers pick nothing because handing over a
// younger Index would not move LastAcked.
func pickFlushes(state flushPolicyState, params Params, now time.Time) (out []flushPick, next time.Time) {
	var oldest *flushCandidate
	oldestRunnable := false
	for i := range state.candidates {
		c := &state.candidates[i]
		runnable := c.runnable
		if (runnable || c.refreshing) && now.Before(c.retryAt) {
			if next.IsZero() || c.retryAt.Before(next) {
				next = c.retryAt
			}
			runnable = false
		}
		if c.dirty && (oldest == nil || c.lastCommitted < oldest.lastCommitted) {
			oldest, oldestRunnable = c, runnable
		}
		if !runnable {
			continue
		}
		switch {
		case shouldFlushPending(*c):
			out = append(out, flushPick{idx: c.idx, trigger: flushTriggerPending})
		case shouldFlushExplicit(*c, state.lastObserved):
			out = append(out, flushPick{idx: c.idx, trigger: flushTriggerExplicit})
		case shouldFlushBySize(*c, params.ActiveBytes):
			out = append(out, flushPick{idx: c.idx, trigger: flushTriggerSize})
		case shouldFlushByActiveL0(*c, params.MaxActiveL0Files):
			out = append(out, flushPick{idx: c.idx, trigger: flushTriggerActiveL0})
		}
	}
	// WAL-bound triggers fire only when the index holds the WAL checkpoint
	// back. Otherwise another component holds the tail, and a handover only
	// produces a small table.
	if oldest == nil || !oldestRunnable || !state.holdsCheckpointBack ||
		slices.ContainsFunc(out, func(p flushPick) bool { return p.idx == oldest.idx }) {
		return out, next
	}
	if shouldFlushForWALTail(state.tail, params) {
		return append(out, flushPick{idx: oldest.idx, trigger: flushTriggerTail}), next
	}
	if shouldFlushForStall(state.stalledFor, params) {
		return append(out, flushPick{idx: oldest.idx, trigger: flushTriggerStall}), next
	}
	return out, next
}

// shouldFlushPending reports whether a prepared handover is waiting to retry
// its upload or commit. Pending requests are retried regardless of size or tail.
func shouldFlushPending(c flushCandidate) bool {
	return c.hasPending
}

// shouldFlushExplicit reports whether a requested flush (from ManualFlush /
// FlushAll) at c.requestedFlushTT is covered by lastObserved and not yet
// committed (trigger 5).
func shouldFlushExplicit(c flushCandidate, lastObserved uint64) bool {
	return c.dirty && c.lastCommitted < c.requestedFlushTT && lastObserved >= c.requestedFlushTT
}

// shouldFlushBySize reports whether the active generation reached the size
// threshold (trigger 1).
func shouldFlushBySize(c flushCandidate, activeBytes uint64) bool {
	return c.dirty && c.activeBytes >= activeBytes
}

// shouldFlushByActiveL0 reports whether the active generation accumulated at
// least maxActiveL0Files L0 SST files. Non-positive values disable the trigger.
func shouldFlushByActiveL0(c flushCandidate, maxActiveL0Files int) bool {
	return c.dirty && maxActiveL0Files > 0 && c.activeL0Files >= maxActiveL0Files
}

// shouldFlushForWALTail reports whether the unpublished WAL tail reached the
// early tail threshold (trigger 2) or the soft-pressure fallback (trigger 3).
func shouldFlushForWALTail(tail WALTailSnapshot, params Params) bool {
	return tail.Bytes >= params.TailBytes || tail.Bytes >= params.SoftWatermark
}

// shouldFlushForStall reports whether the index has held the WAL checkpoint
// back for at least StallTimeout in observed time (trigger 4).
func shouldFlushForStall(stalledFor time.Duration, params Params) bool {
	return params.StallTimeout > 0 && stalledFor >= params.StallTimeout
}

// isUrgentHandoverTrigger reports whether a handover trigger should preempt an
// in-flight periodic manifest refresh. Per-index size and active-L0 triggers
// yield to periodic refresh unless a WAL-bound urgent trigger also applies.
func isUrgentHandoverTrigger(trigger flushTrigger) bool {
	return trigger != flushTriggerSize && trigger != flushTriggerActiveL0
}

// pickPreemptedRefreshes returns indexes currently running a periodic manifest
// refresh that block an urgent handover (explicit flush, or WAL-bound tail /
// stall trigger on the oldest dirty index) and are not in retry backoff.
// It also returns the oldest dirty index when a WAL-bound urgent trigger
// applies (even if it is currently idle), so submitHandoverPicks can still
// preempt a concurrent refresh if a size-triggered pick for that index loses
// the schedule CAS.
func pickPreemptedRefreshes(state flushPolicyState, params Params, now time.Time) (preempt []*Index, walUrgent *Index) {
	var oldest *flushCandidate
	for i := range state.candidates {
		c := &state.candidates[i]
		if c.dirty && (oldest == nil || c.lastCommitted < oldest.lastCommitted) {
			oldest = c
		}
		if c.refreshing && !now.Before(c.retryAt) && shouldFlushExplicit(*c, state.lastObserved) {
			preempt = append(preempt, c.idx)
		}
	}
	if oldest != nil && !now.Before(oldest.retryAt) &&
		state.holdsCheckpointBack &&
		(shouldFlushForWALTail(state.tail, params) || shouldFlushForStall(state.stalledFor, params)) {
		walUrgent = oldest.idx
		if oldest.refreshing && !slices.Contains(preempt, oldest.idx) {
			preempt = append(preempt, oldest.idx)
		}
	}
	return preempt, walUrgent
}
