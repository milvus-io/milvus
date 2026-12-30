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
	LocalCandidates(indexBlocked, workerBlocked bool) []int64
	Get(taskID int64) Task
	Remove(taskID int64)
	TaskCount() int
	TaskCountByType(kind taskcommon.Type) int
	TaskCountBy(filter func(Task) bool) int
	TaskIDs() []int64
}

var _ PriorityQueue = &priorityQueuePolicy{}

// Merge the heads by task ID normally. When index dispatch is capped, the
// other heap remains directly accessible regardless of the index backlog.
type priorityQueuePolicy struct {
	lock           sync.RWMutex
	tasks          map[int64]*pendingTask
	other, indexes taskHeap
	indexCursor    int
}

type pendingTask struct {
	Task
	pos int
}

type taskHeap []*pendingTask

func taskPriority(t Task) int {
	if pt, ok := unwrapScheduledTask(t).(PrioritizedTask); ok {
		return pt.TaskPriority()
	}
	return 0
}

func pendingTaskLess(a, b *pendingTask) bool {
	pa, pb := taskPriority(a.Task), taskPriority(b.Task)
	if pa != pb {
		return pa < pb
	}
	return a.GetTaskID() < b.GetTaskID()
}

func (h taskHeap) Len() int           { return len(h) }
func (h taskHeap) Less(i, j int) bool { return pendingTaskLess(h[i], h[j]) }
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
	*h = old[:n]
	return item
}

func NewPriorityQueuePolicy() *priorityQueuePolicy {
	return &priorityQueuePolicy{tasks: make(map[int64]*pendingTask)}
}

func (q *priorityQueuePolicy) queueFor(task Task) *taskHeap {
	if task.GetTaskType() == taskcommon.Index {
		return &q.indexes
	}
	return &q.other
}

func (q *priorityQueuePolicy) Push(task Task) {
	q.lock.Lock()
	defer q.lock.Unlock()
	id := task.GetTaskID()
	if _, exists := q.tasks[id]; !exists {
		item := &pendingTask{Task: task}
		q.tasks[id] = item
		heap.Push(q.queueFor(task), item)
	}
}

func (q *priorityQueuePolicy) Pop() Task {
	q.lock.Lock()
	defer q.lock.Unlock()
	if len(q.indexes) > 0 && (len(q.other) == 0 || pendingTaskLess(q.indexes[0], q.other[0])) {
		return q.pop(&q.indexes)
	}
	return q.pop(&q.other)
}

func (q *priorityQueuePolicy) PopNonIndex() Task {
	q.lock.Lock()
	defer q.lock.Unlock()
	return q.pop(&q.other)
}

func (q *priorityQueuePolicy) pop(h *taskHeap) Task {
	if h.Len() == 0 {
		return nil
	}
	task := heap.Pop(h).(*pendingTask).Task
	delete(q.tasks, task.GetTaskID())
	return task
}

func (q *priorityQueuePolicy) Get(id int64) Task {
	q.lock.RLock()
	defer q.lock.RUnlock()
	if item := q.tasks[id]; item != nil {
		return item.Task
	}
	return nil
}

func (q *priorityQueuePolicy) TaskCount() int {
	q.lock.RLock()
	defer q.lock.RUnlock()
	return len(q.tasks)
}

func (q *priorityQueuePolicy) Counts() (total, indexes int) {
	q.lock.RLock()
	defer q.lock.RUnlock()
	return len(q.tasks), len(q.indexes)
}

func (q *priorityQueuePolicy) TaskCountBy(filter func(Task) bool) int {
	q.lock.RLock()
	defer q.lock.RUnlock()
	count := 0
	for _, item := range q.tasks {
		if filter(item.Task) {
			count++
		}
	}
	return count
}

func (q *priorityQueuePolicy) TaskCountByType(kind taskcommon.Type) int {
	q.lock.RLock()
	defer q.lock.RUnlock()
	if kind == taskcommon.Index {
		return len(q.indexes)
	}
	// A stats admission check must not walk the capped index backlog.
	count := 0
	for _, item := range q.other {
		if item.GetTaskType() == kind {
			count++
		}
	}
	return count
}

func (q *priorityQueuePolicy) TaskIDs() []int64 {
	q.lock.RLock()
	defer q.lock.RUnlock()
	return taskIDs(q.other, q.indexes)
}

func taskIDs(heaps ...taskHeap) []int64 {
	size := 0
	for _, h := range heaps {
		size += len(h)
	}
	ids := make([]int64, 0, size)
	for _, h := range heaps {
		for _, item := range h {
			ids = append(ids, item.GetTaskID())
		}
	}
	return ids
}

// LocalCandidates keeps coordinator-only index completions moving even
// while worker dispatch is capped. Rotate through a bounded window instead
// of walking and repricing the entire backlog on every scheduler tick.
func (q *priorityQueuePolicy) LocalCandidates(indexBlocked, workerBlocked bool) []int64 {
	if !indexBlocked {
		return q.TaskIDs()
	}
	q.lock.Lock()
	defer q.lock.Unlock()
	const batchSize = 128
	if q.indexCursor >= len(q.indexes) {
		q.indexCursor = 0
	}
	start := q.indexCursor
	q.indexCursor = min(start+batchSize, len(q.indexes))
	window := q.indexes[start:q.indexCursor]
	if workerBlocked {
		return taskIDs(q.other, window)
	}
	return taskIDs(window)
}

func (q *priorityQueuePolicy) Remove(id int64) {
	q.lock.Lock()
	defer q.lock.Unlock()
	if item := q.tasks[id]; item != nil {
		delete(q.tasks, id)
		heap.Remove(q.queueFor(item.Task), item.pos)
	}
}
