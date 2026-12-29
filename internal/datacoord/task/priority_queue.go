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
	PopFiltered(skipIndex, skipStats bool) Task
	Counts() (total, indexes, stats int)
	LocalCandidates(indexBlocked, statsBlocked, workerBlocked bool) []int64
	Get(taskID int64) Task
	Remove(taskID int64)
	TaskCount() int
	TaskCountByType(kind taskcommon.Type) int
	TaskCountBy(filter func(Task) bool) int
	TaskIDs() []int64
}

var _ PriorityQueue = &priorityQueuePolicy{}

// Merge the heads by task ID normally. When index or stats dispatch is capped,
// the unblocked heaps remain directly accessible regardless of the capped backlog.
type priorityQueuePolicy struct {
	lock                  sync.RWMutex
	tasks                 map[int64]*pendingTask
	other, indexes, stats taskHeap
	indexCursor           int
	statsCursor           int
}

type pendingTask struct {
	Task
	pos int
}

type taskHeap []*pendingTask

func (h taskHeap) Len() int           { return len(h) }
func (h taskHeap) Less(i, j int) bool { return h[i].GetTaskID() < h[j].GetTaskID() }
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
	switch task.GetTaskType() {
	case taskcommon.Index:
		return &q.indexes
	case taskcommon.Stats:
		return &q.stats
	default:
		return &q.other
	}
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
	return q.PopFiltered(false, false)
}

func (q *priorityQueuePolicy) PopFiltered(skipIndex, skipStats bool) Task {
	q.lock.Lock()
	defer q.lock.Unlock()
	var best *taskHeap
	consider := func(h *taskHeap) {
		if len(*h) == 0 {
			return
		}
		if best == nil || (*h)[0].GetTaskID() < (*best)[0].GetTaskID() {
			best = h
		}
	}
	consider(&q.other)
	if !skipIndex {
		consider(&q.indexes)
	}
	if !skipStats {
		consider(&q.stats)
	}
	if best == nil {
		return nil
	}
	return q.pop(best)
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

func (q *priorityQueuePolicy) Counts() (total, indexes, stats int) {
	q.lock.RLock()
	defer q.lock.RUnlock()
	return len(q.tasks), len(q.indexes), len(q.stats)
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
	switch kind {
	case taskcommon.Index:
		return len(q.indexes)
	case taskcommon.Stats:
		return len(q.stats)
	}
	// Uncapped admission checks must not walk capped index or stats backlogs.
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
	return taskIDs(q.other, q.indexes, q.stats)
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

func nextHeapWindow(h taskHeap, cursor *int) taskHeap {
	const batchSize = 128
	if len(h) == 0 {
		*cursor = 0
		return nil
	}
	if *cursor >= len(h) {
		*cursor = 0
	}
	start := *cursor
	*cursor = min(start+batchSize, len(h))
	return h[start:*cursor]
}

// LocalCandidates keeps coordinator-only completions moving even while worker
// dispatch is capped. Rotate through a bounded window for each capped heap
// instead of walking and repricing the entire backlog on every scheduler tick.
func (q *priorityQueuePolicy) LocalCandidates(indexBlocked, statsBlocked, workerBlocked bool) []int64 {
	if !indexBlocked && !statsBlocked {
		return q.TaskIDs()
	}
	q.lock.Lock()
	defer q.lock.Unlock()
	var heaps [3]taskHeap
	n := 0
	if workerBlocked {
		heaps[n] = q.other
		n++
	}
	if indexBlocked {
		heaps[n] = nextHeapWindow(q.indexes, &q.indexCursor)
		n++
	} else if workerBlocked {
		heaps[n] = q.indexes
		n++
	}
	if statsBlocked {
		heaps[n] = nextHeapWindow(q.stats, &q.statsCursor)
		n++
	} else if workerBlocked {
		heaps[n] = q.stats
		n++
	}
	return taskIDs(heaps[:n]...)
}

func (q *priorityQueuePolicy) Remove(id int64) {
	q.lock.Lock()
	defer q.lock.Unlock()
	if item := q.tasks[id]; item != nil {
		delete(q.tasks, id)
		heap.Remove(q.queueFor(item.Task), item.pos)
	}
}
