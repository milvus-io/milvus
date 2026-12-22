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
	TaskIDs() []int64
}

var _ PriorityQueue = &priorityQueuePolicy{}

// priorityQueuePolicy implements a priority queue that sorts tasks by taskID (smaller taskID has higher priority)
type priorityQueuePolicy struct {
	lock  sync.RWMutex
	tasks map[int64]*taskHeapItem
	heap  *taskHeap
}

type taskHeapItem struct {
	task     Task
	cachedID int64
	index    int
}

type cachedTaskID interface {
	cachedID() int64
}

func heapTaskID(t Task) int64 {
	if c, ok := t.(cachedTaskID); ok {
		return c.cachedID()
	}
	return t.GetTaskID()
}

// taskHeap implements a min-heap for Task objects, sorted by taskID
type taskHeap []*taskHeapItem

func (h taskHeap) Len() int           { return len(h) }
func (h taskHeap) Less(i, j int) bool { return h[i].cachedID < h[j].cachedID }
func (h taskHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *taskHeap) Push(x interface{}) {
	item := x.(*taskHeapItem)
	item.index = len(*h)
	*h = append(*h, item)
}

func (h *taskHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil  // avoid retaining reference in backing array
	item.index = -1 // mark removed
	*h = old[0 : n-1]
	return item
}

// NewPriorityQueuePolicy creates a new priority queue policy
func NewPriorityQueuePolicy() *priorityQueuePolicy {
	h := &taskHeap{}
	heap.Init(h)
	return &priorityQueuePolicy{
		tasks: make(map[int64]*taskHeapItem),
		heap:  h,
		lock:  sync.RWMutex{},
	}
}

func (pqp *priorityQueuePolicy) Push(task Task) {
	taskID := heapTaskID(task)
	pqp.lock.Lock()
	defer pqp.lock.Unlock()

	if _, exists := pqp.tasks[taskID]; !exists {
		item := &taskHeapItem{task: task, cachedID: taskID}
		pqp.tasks[taskID] = item
		heap.Push(pqp.heap, item)
	}
}

func (pqp *priorityQueuePolicy) Pop() Task {
	pqp.lock.Lock()
	defer pqp.lock.Unlock()

	if pqp.heap.Len() == 0 {
		return nil
	}

	item := heap.Pop(pqp.heap).(*taskHeapItem)
	delete(pqp.tasks, item.cachedID)
	return item.task
}

func (pqp *priorityQueuePolicy) Get(taskID int64) Task {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	if item, exists := pqp.tasks[taskID]; exists {
		return item.task
	}
	return nil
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
	for _, item := range pqp.tasks {
		if filter(item.task) {
			count++
		}
	}
	return count
}

func (pqp *priorityQueuePolicy) TaskIDs() []int64 {
	pqp.lock.RLock()
	defer pqp.lock.RUnlock()

	taskIDs := make([]int64, 0, len(pqp.tasks))
	for _, item := range *pqp.heap {
		taskIDs = append(taskIDs, item.cachedID)
	}
	return taskIDs
}

func (pqp *priorityQueuePolicy) Remove(taskID int64) {
	pqp.lock.Lock()
	defer pqp.lock.Unlock()

	item, exists := pqp.tasks[taskID]
	if !exists {
		return
	}

	delete(pqp.tasks, taskID)
	heap.Remove(pqp.heap, item.index)
}
