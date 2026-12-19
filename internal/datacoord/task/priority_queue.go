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
	Get(taskID int64) Task
	Remove(taskID int64)
	TaskCount() int
	TaskCountBy(filter func(Task) bool) int
	TaskCountByType(taskType taskcommon.Type) int
	// RangeFrom snapshots up to budget queued tasks starting at cursor and
	// invokes fn for each task after releasing the queue lock, returning the
	// next cursor (wrapping to 0 at the end).
	RangeFrom(cursor int, budget int, fn func(Task) bool) int
	TaskIDs() []int64
}

var _ PriorityQueue = &priorityQueuePolicy{}

// priorityQueuePolicy implements a priority queue that sorts tasks by taskID (smaller taskID has higher priority).
// Heap indices and per-type counts are maintained under lock (a strict leaf lock;
// callers of TaskCountBy must not acquire external locks or invoke RPC callbacks).
type priorityQueuePolicy struct {
	lock         sync.RWMutex
	tasks        map[int64]Task
	countsByType map[taskcommon.Type]int
	heap         *taskHeap
}

type pqItem struct {
	id       int64
	taskType taskcommon.Type
	task     Task
}

// taskHeap implements a min-heap for Task objects, sorted by taskID,
// maintaining an O(1) index map from taskID to heap slice position.
type taskHeap struct {
	items []pqItem
	index map[int64]int
}

func (h *taskHeap) Len() int           { return len(h.items) }
func (h *taskHeap) Less(i, j int) bool { return h.items[i].id < h.items[j].id }

func (h *taskHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.index[h.items[i].id] = i
	h.index[h.items[j].id] = j
}

func (h *taskHeap) Push(x any) {
	item := x.(pqItem)
	h.index[item.id] = len(h.items)
	h.items = append(h.items, item)
}

func (h *taskHeap) Pop() any {
	old := h.items
	n := len(old)
	item := old[n-1]
	old[n-1] = pqItem{}
	h.items = old[:n-1]
	delete(h.index, item.id)
	return item
}

// NewPriorityQueuePolicy creates a new priority queue policy.
func NewPriorityQueuePolicy() *priorityQueuePolicy {
	h := &taskHeap{
		index: make(map[int64]int),
	}
	heap.Init(h)
	return &priorityQueuePolicy{
		tasks:        make(map[int64]Task),
		countsByType: make(map[taskcommon.Type]int),
		heap:         h,
		lock:         sync.RWMutex{},
	}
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
		pqp.tasks[taskID] = task
		pqp.countsByType[taskType]++
		heap.Push(pqp.heap, pqItem{
			id:       taskID,
			taskType: taskType,
			task:     task,
		})
	}
}

func (pqp *priorityQueuePolicy) Pop() Task {
	pqp.lock.Lock()
	defer pqp.lock.Unlock()

	if pqp.heap.Len() == 0 {
		return nil
	}

	item := heap.Pop(pqp.heap).(pqItem)
	delete(pqp.tasks, item.id)
	pqp.decrementTypeCount(item.taskType)
	return item.task
}

func (pqp *priorityQueuePolicy) Get(taskID int64) Task {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	return pqp.tasks[taskID]
}

func (pqp *priorityQueuePolicy) TaskCount() int {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	return len(pqp.tasks)
}

func (pqp *priorityQueuePolicy) TaskCountBy(filter func(Task) bool) int {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	count := 0
	for _, task := range pqp.tasks {
		if filter(task) {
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

// rangeFromStackCap sizes the stack buffer used by RangeFrom so normal
// budgeted scans (<= 512) snapshot under RLock with zero heap allocations.
const rangeFromStackCap = 512

func (pqp *priorityQueuePolicy) snapshotRange(cursor int, budget int, buf []Task) (snapshot []Task, start int, end int, total int) {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	total = len(pqp.heap.items)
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
		snapshot[i] = pqp.heap.items[start+i].task
	}
	return snapshot, start, end, total
}

func (pqp *priorityQueuePolicy) RangeFrom(cursor int, budget int, fn func(Task) bool) int {
	if budget <= 0 {
		return 0
	}

	var stackBuf [rangeFromStackCap]Task
	snapshot, start, end, n := pqp.snapshotRange(cursor, budget, stackBuf[:])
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

func (pqp *priorityQueuePolicy) TaskIDs() []int64 {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	taskIDs := make([]int64, 0, len(pqp.heap.items))
	for _, item := range pqp.heap.items {
		taskIDs = append(taskIDs, item.id)
	}
	return taskIDs
}

func (pqp *priorityQueuePolicy) Remove(taskID int64) {
	pqp.lock.Lock()
	defer pqp.lock.Unlock()

	idx, exists := pqp.heap.index[taskID]
	if !exists {
		return
	}

	item := pqp.heap.items[idx]
	heap.Remove(pqp.heap, idx)
	delete(pqp.tasks, taskID)
	pqp.decrementTypeCount(item.taskType)
}
