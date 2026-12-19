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

package task

import (
	"container/heap"
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

type metricsKind uint8

const (
	metricsKindNone metricsKind = iota
	metricsKindPending
	metricsKindRunning
)

// taskMetricsEntry tracks a single task's metrics state and its intrusive
// position inside either a pending or running min-heap.
type taskMetricsEntry struct {
	taskID       int64
	taskType     taskcommon.Type
	trackedState taskcommon.State
	hasState     bool

	kind      metricsKind
	queueTime time.Time
	startTime time.Time

	heapIdx int
}

// taskTimeHeap is an intrusive min-heap ordered by queueTime (pending) or
// startTime (running), with taskID as deterministic tie-breaker.
type taskTimeHeap struct {
	items   []*taskMetricsEntry
	running bool
}

func (h *taskTimeHeap) entryTime(e *taskMetricsEntry) time.Time {
	if h.running {
		return e.startTime
	}
	return e.queueTime
}

func (h *taskTimeHeap) Len() int { return len(h.items) }

func (h *taskTimeHeap) Less(i, j int) bool {
	ti := h.entryTime(h.items[i])
	tj := h.entryTime(h.items[j])
	if !ti.Equal(tj) {
		return ti.Before(tj)
	}
	return h.items[i].taskID < h.items[j].taskID
}

func (h *taskTimeHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.items[i].heapIdx = i
	h.items[j].heapIdx = j
}

func (h *taskTimeHeap) Push(x any) {
	e := x.(*taskMetricsEntry)
	e.heapIdx = len(h.items)
	h.items = append(h.items, e)
}

func (h *taskTimeHeap) Pop() any {
	old := h.items
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.heapIdx = -1
	h.items = old[:n-1]
	return e
}

type oldestTaskSummary struct {
	taskType     taskcommon.Type
	oldestTaskID int64
	oldestTime   time.Time
	count        int
}

type stateCountSummary struct {
	taskType taskcommon.Type
	state    taskcommon.State
	count    int64
}

// taskMetricsTracker maintains O(1) incremental task state counts and per-type
// oldest pending/running timestamps via intrusive min-heaps.
//
// Locking invariant: mu is a strict leaf lock. No external locks or Task
// interface callbacks may be invoked while mu is held.
type taskMetricsTracker struct {
	mu           sync.Mutex
	entries      map[int64]*taskMetricsEntry
	stateCounts  map[taskcommon.Type]map[taskcommon.State]int64
	pendingHeaps map[taskcommon.Type]*taskTimeHeap
	runningHeaps map[taskcommon.Type]*taskTimeHeap
}

func newTaskMetricsTracker() *taskMetricsTracker {
	return &taskMetricsTracker{
		entries:      make(map[int64]*taskMetricsEntry),
		stateCounts:  make(map[taskcommon.Type]map[taskcommon.State]int64),
		pendingHeaps: make(map[taskcommon.Type]*taskTimeHeap),
		runningHeaps: make(map[taskcommon.Type]*taskTimeHeap),
	}
}

func (m *taskMetricsTracker) getOrCreatePendingHeap(taskType taskcommon.Type) *taskTimeHeap {
	h, ok := m.pendingHeaps[taskType]
	if !ok {
		h = &taskTimeHeap{running: false}
		m.pendingHeaps[taskType] = h
	}
	return h
}

func (m *taskMetricsTracker) getOrCreateRunningHeap(taskType taskcommon.Type) *taskTimeHeap {
	h, ok := m.runningHeaps[taskType]
	if !ok {
		h = &taskTimeHeap{running: true}
		m.runningHeaps[taskType] = h
	}
	return h
}

func (m *taskMetricsTracker) incStateCount(taskType taskcommon.Type, state taskcommon.State) {
	byState, ok := m.stateCounts[taskType]
	if !ok {
		byState = make(map[taskcommon.State]int64)
		m.stateCounts[taskType] = byState
	}
	byState[state]++
}

func (m *taskMetricsTracker) decStateCount(taskType taskcommon.Type, state taskcommon.State) {
	byState, ok := m.stateCounts[taskType]
	if !ok {
		return
	}
	if c := byState[state] - 1; c <= 0 {
		delete(byState, state)
		if len(byState) == 0 {
			delete(m.stateCounts, taskType)
		}
	} else {
		byState[state] = c
	}
}

func (m *taskMetricsTracker) setTrackedState(e *taskMetricsEntry, state taskcommon.State) {
	if e.hasState && e.trackedState == state {
		return
	}
	if e.hasState {
		m.decStateCount(e.taskType, e.trackedState)
	}
	m.incStateCount(e.taskType, state)
	e.trackedState = state
	e.hasState = true
}

func (m *taskMetricsTracker) clearTrackedState(e *taskMetricsEntry) {
	if !e.hasState {
		return
	}
	m.decStateCount(e.taskType, e.trackedState)
	e.hasState = false
}

func (m *taskMetricsTracker) detachHeap(e *taskMetricsEntry) {
	if e.heapIdx < 0 {
		e.kind = metricsKindNone
		return
	}
	switch e.kind {
	case metricsKindPending:
		if h, ok := m.pendingHeaps[e.taskType]; ok {
			heap.Remove(h, e.heapIdx)
		}
	case metricsKindRunning:
		if h, ok := m.runningHeaps[e.taskType]; ok {
			heap.Remove(h, e.heapIdx)
		}
	}
	e.heapIdx = -1
	e.kind = metricsKindNone
}

// trackPending records or updates a task in the pending metrics set.
// If queueTime is non-zero it updates the task's queue timestamp and fixes the
// min-heap ordering if already pending; if zero, the existing queueTime is
// preserved (falling back to time.Now() if unset).
func (m *taskMetricsTracker) trackPending(taskID int64, taskType taskcommon.Type, state taskcommon.State, queueTime time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	e := m.entries[taskID]
	if e == nil {
		e = &taskMetricsEntry{
			taskID:   taskID,
			taskType: taskType,
			heapIdx:  -1,
		}
		m.entries[taskID] = e
	} else if e.taskType != taskType {
		m.detachHeap(e)
		m.clearTrackedState(e)
		e.taskType = taskType
	}

	prevTime := e.queueTime
	if !queueTime.IsZero() {
		e.queueTime = queueTime
	} else if e.queueTime.IsZero() {
		e.queueTime = time.Now()
	}

	if e.kind == metricsKindPending {
		if !prevTime.Equal(e.queueTime) && e.heapIdx >= 0 {
			if h, ok := m.pendingHeaps[taskType]; ok {
				heap.Fix(h, e.heapIdx)
			}
		}
	} else {
		if e.kind != metricsKindNone {
			m.detachHeap(e)
		}
		e.kind = metricsKindPending
		heap.Push(m.getOrCreatePendingHeap(taskType), e)
	}
	m.setTrackedState(e, state)
}

// trackRunning records or updates a task in the running metrics set.
// If startTime is non-zero it updates the task's start timestamp and fixes the
// min-heap ordering if already running; if zero, the existing startTime is
// preserved (falling back to time.Now() if unset).
func (m *taskMetricsTracker) trackRunning(taskID int64, taskType taskcommon.Type, state taskcommon.State, startTime time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	e := m.entries[taskID]
	if e == nil {
		e = &taskMetricsEntry{
			taskID:   taskID,
			taskType: taskType,
			heapIdx:  -1,
		}
		m.entries[taskID] = e
	} else if e.taskType != taskType {
		m.detachHeap(e)
		m.clearTrackedState(e)
		e.taskType = taskType
	}

	prevTime := e.startTime
	if !startTime.IsZero() {
		e.startTime = startTime
	} else if e.startTime.IsZero() {
		e.startTime = time.Now()
	}

	if e.kind == metricsKindRunning {
		if !prevTime.Equal(e.startTime) && e.heapIdx >= 0 {
			if h, ok := m.runningHeaps[taskType]; ok {
				heap.Fix(h, e.heapIdx)
			}
		}
	} else {
		if e.kind != metricsKindNone {
			m.detachHeap(e)
		}
		e.kind = metricsKindRunning
		heap.Push(m.getOrCreateRunningHeap(taskType), e)
	}
	m.setTrackedState(e, state)
}

// updateState idempotently updates the tracked state of an active pending or
// running task without changing its heap membership.
func (m *taskMetricsTracker) updateState(taskID int64, state taskcommon.State) {
	m.mu.Lock()
	defer m.mu.Unlock()

	e, ok := m.entries[taskID]
	if !ok || e.kind == metricsKindNone {
		return
	}
	m.setTrackedState(e, state)
}

// suspend removes a task from active pending/running heaps and state counts
// while retaining its queueTime for potential re-queueing (e.g. during
// dispatch, backoff delay, or local completion).
func (m *taskMetricsTracker) suspend(taskID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	e, ok := m.entries[taskID]
	if !ok {
		return
	}
	m.detachHeap(e)
	m.clearTrackedState(e)
}

// remove completely untracks a task and frees its entry.
func (m *taskMetricsTracker) remove(taskID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	e, ok := m.entries[taskID]
	if !ok {
		return
	}
	m.detachHeap(e)
	m.clearTrackedState(e)
	delete(m.entries, taskID)
}

// snapshot reads O(1) oldest pending/running entries and incremental state
// counts into caller-supplied slices to avoid heap allocations.
func (m *taskMetricsTracker) snapshot(
	pendingOut []oldestTaskSummary,
	runningOut []oldestTaskSummary,
	countsOut []stateCountSummary,
) ([]oldestTaskSummary, []oldestTaskSummary, []stateCountSummary) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for taskType, h := range m.pendingHeaps {
		if h.Len() > 0 {
			oldest := h.items[0]
			pendingOut = append(pendingOut, oldestTaskSummary{
				taskType:     taskType,
				oldestTaskID: oldest.taskID,
				oldestTime:   oldest.queueTime,
				count:        h.Len(),
			})
		}
	}
	for taskType, h := range m.runningHeaps {
		if h.Len() > 0 {
			oldest := h.items[0]
			runningOut = append(runningOut, oldestTaskSummary{
				taskType:     taskType,
				oldestTaskID: oldest.taskID,
				oldestTime:   oldest.startTime,
				count:        h.Len(),
			})
		}
	}
	for taskType, byState := range m.stateCounts {
		for state, count := range byState {
			if count > 0 {
				countsOut = append(countsOut, stateCountSummary{
					taskType: taskType,
					state:    state,
					count:    count,
				})
			}
		}
	}
	return pendingOut, runningOut, countsOut
}
