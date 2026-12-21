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

	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

// PriorityQueue is the policy of scheduler.
type PriorityQueue interface {
	Push(task Task)
	// Pop get the task next ready to run.
	Pop() Task
	PopNonIndex() Task
	Counts() (total, indexes int)
	Get(taskID int64) Task
	Remove(taskID int64)
	TaskCount() int
	TaskCountBy(filter func(Task) bool) int
	TaskCountByType(taskType taskcommon.Type) int
	// RangeFrom snapshots up to budget queued tasks starting at cursor and
	// invokes fn for each task after releasing the queue lock, returning the
	// next cursor (wrapping to 0 at the end).
	RangeFrom(cursor int, budget int, fn func(Task) bool) int
	// RangeIndexesFrom snapshots up to budget queued index tasks starting at
	// cursor and invokes fn for each task after releasing the queue lock,
	// returning the next cursor (wrapping to 0 at the end).
	RangeIndexesFrom(cursor int, budget int, fn func(Task) bool) int
	TaskIDs() []int64
}

var _ PriorityQueue = &priorityQueuePolicy{}

// priorityQueuePolicy implements a dual-heap priority queue sorted by taskID
// (smaller taskID has higher priority). Normally Pop merges the heads of both
// heaps by task ID; when index dispatch is capped, the non-index heap remains
// directly accessible via PopNonIndex regardless of index backlog depth.
// Heap positions and per-type counts are maintained under lock (a strict leaf
// lock; callers of TaskCountBy must not acquire external locks or invoke RPC
// callbacks).
type priorityQueuePolicy struct {
	lock           sync.RWMutex
	tasks          map[int64]*pendingTask
	countsByType   map[taskcommon.Type]int
	other, indexes taskHeap
}

type pendingTask struct {
	id       int64
	taskType taskcommon.Type
	task     Task
	pos      int
}

// taskHeap implements an intrusive min-heap for pendingTask objects sorted by taskID.
type taskHeap []*pendingTask

func (h taskHeap) Len() int           { return len(h) }
func (h taskHeap) Less(i, j int) bool { return h[i].id < h[j].id }

func (h taskHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].pos, h[j].pos = i, j
}

func (h *taskHeap) Push(x any) {
	item := x.(*pendingTask)
	item.pos = len(*h)
	*h = append(*h, item)
}

func (h *taskHeap) Pop() any {
	old := *h
	n := len(old) - 1
	item := old[n]
	old[n] = nil
	item.pos = -1
	*h = old[:n]
	return item
}

// NewPriorityQueuePolicy creates a new priority queue policy.
func NewPriorityQueuePolicy() *priorityQueuePolicy {
	return &priorityQueuePolicy{
		tasks:        make(map[int64]*pendingTask),
		countsByType: make(map[taskcommon.Type]int),
	}
}

func (pqp *priorityQueuePolicy) queueForType(taskType taskcommon.Type) *taskHeap {
	if taskType == taskcommon.Index {
		return &pqp.indexes
	}
	return &pqp.other
}

func (pqp *priorityQueuePolicy) decrementTypeCount(taskType taskcommon.Type) {
	if c := pqp.countsByType[taskType] - 1; c <= 0 {
		delete(pqp.countsByType, taskType)
	} else {
		pqp.countsByType[taskType] = c
	}
}

func (pqp *priorityQueuePolicy) Push(task Task) {
	taskID := task.GetTaskID()
	taskType := task.GetTaskType()

	pqp.lock.Lock()
	defer pqp.lock.Unlock()

	if _, exists := pqp.tasks[taskID]; !exists {
		item := &pendingTask{
			id:       taskID,
			taskType: taskType,
			task:     task,
		}
		pqp.tasks[taskID] = item
		pqp.countsByType[taskType]++
		heap.Push(pqp.queueForType(taskType), item)
	}
}

func (pqp *priorityQueuePolicy) Pop() Task {
	pqp.lock.Lock()
	defer pqp.lock.Unlock()

	if len(pqp.indexes) > 0 && (len(pqp.other) == 0 || pqp.indexes[0].id < pqp.other[0].id) {
		return pqp.pop(&pqp.indexes)
	}
	return pqp.pop(&pqp.other)
}

func (pqp *priorityQueuePolicy) PopNonIndex() Task {
	pqp.lock.Lock()
	defer pqp.lock.Unlock()

	return pqp.pop(&pqp.other)
}

func (pqp *priorityQueuePolicy) pop(h *taskHeap) Task {
	if h.Len() == 0 {
		return nil
	}

	item := heap.Pop(h).(*pendingTask)
	delete(pqp.tasks, item.id)
	pqp.decrementTypeCount(item.taskType)
	return item.task
}

func (pqp *priorityQueuePolicy) Get(taskID int64) Task {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	if item := pqp.tasks[taskID]; item != nil {
		return item.task
	}
	return nil
}

func (pqp *priorityQueuePolicy) TaskCount() int {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	return len(pqp.tasks)
}

func (pqp *priorityQueuePolicy) Counts() (total, indexes int) {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	return len(pqp.tasks), len(pqp.indexes)
}

func (pqp *priorityQueuePolicy) TaskCountBy(filter func(Task) bool) int {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	count := 0
	for _, item := range pqp.tasks {
		if filter(item.task) {
			count++
		}
	}
	return count
}

func (pqp *priorityQueuePolicy) TaskCountByType(taskType taskcommon.Type) int {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	return pqp.countsByType[taskType]
}

// rangeFromStackCap sizes the stack buffer used by RangeFrom and RangeIndexesFrom
// so normal budgeted scans (<= 512) snapshot under RLock with zero heap allocations.
const rangeFromStackCap = 512

func (pqp *priorityQueuePolicy) snapshotRange(cursor int, budget int, indexesOnly bool, buf []Task) (snapshot []Task, start int, end int, total int) {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	indexLen := len(pqp.indexes)
	if indexesOnly {
		total = indexLen
	} else {
		total = indexLen + len(pqp.other)
	}
	if total == 0 {
		return nil, 0, 0, 0
	}
	if cursor < 0 || cursor >= total {
		cursor = 0
	}
	// Compute count before adding to cursor to prevent signed int overflow when
	// cursor > 0 and budget is near math.MaxInt.
	count := min(budget, total-cursor)
	start = cursor
	end = start + count
	if count <= len(buf) {
		snapshot = buf[:count]
	} else {
		snapshot = make([]Task, count)
	}
	for i := 0; i < count; i++ {
		idx := start + i
		if idx < indexLen {
			snapshot[i] = pqp.indexes[idx].task
		} else {
			snapshot[i] = pqp.other[idx-indexLen].task
		}
	}
	return snapshot, start, end, total
}

func (pqp *priorityQueuePolicy) rangeFrom(cursor int, budget int, indexesOnly bool, fn func(Task) bool) int {
	if budget <= 0 {
		return 0
	}

	var stackBuf [rangeFromStackCap]Task
	snapshot, start, end, n := pqp.snapshotRange(cursor, budget, indexesOnly, stackBuf[:])
	if len(snapshot) == 0 {
		return 0
	}

	// Invoke fn after releasing pqp.lock so callbacks cannot invert lock order
	// with external task/meta locks or re-entrant queue operations.
	for i, task := range snapshot {
		if !fn(task) {
			next := start + i + 1
			if next >= n {
				return 0
			}
			return next
		}
	}
	if end >= n {
		return 0
	}
	return end
}

func (pqp *priorityQueuePolicy) RangeFrom(cursor int, budget int, fn func(Task) bool) int {
	return pqp.rangeFrom(cursor, budget, false, fn)
}

func (pqp *priorityQueuePolicy) RangeIndexesFrom(cursor int, budget int, fn func(Task) bool) int {
	return pqp.rangeFrom(cursor, budget, true, fn)
}

func (pqp *priorityQueuePolicy) TaskIDs() []int64 {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	ids := make([]int64, 0, len(pqp.indexes)+len(pqp.other))
	for _, item := range pqp.indexes {
		ids = append(ids, item.id)
	}
	for _, item := range pqp.other {
		ids = append(ids, item.id)
	}
	return ids
}

func (pqp *priorityQueuePolicy) Remove(taskID int64) {
	pqp.lock.Lock()
	defer pqp.lock.Unlock()

	item := pqp.tasks[taskID]
	if item == nil {
		return
	}

	delete(pqp.tasks, taskID)
	pqp.decrementTypeCount(item.taskType)
	heap.Remove(pqp.queueForType(item.taskType), item.pos)
}
