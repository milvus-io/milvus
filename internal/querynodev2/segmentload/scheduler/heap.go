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

package scheduler

import "github.com/milvus-io/milvus/pkg/v3/util/typeutil"

// Ready tasks have two independent orders. A retry gets its sequence on
// refusal and can become ready after tasks with newer sequences.
type readyQueue struct {
	taskHeap
	oldest typeutil.IndexedHeap[*task]
}

func (q *readyQueue) Push(value any) {
	if q.oldest == nil {
		q.oldest = typeutil.NewIndexedHeap(
			func(a, b *task) bool { return a.sequence < b.sequence },
			func(t *task, i int) { t.ageIndex = i },
		)
	}
	q.taskHeap.Push(value)
	q.oldest.Push(value.(*task))
}

func (q *readyQueue) Pop() any {
	t := q.taskHeap.Pop().(*task)
	q.oldest.Remove(t.ageIndex)
	return t
}

type taskHeap struct {
	tasks   []*task
	delayed bool
}

func (h taskHeap) Len() int { return len(h.tasks) }
func (h taskHeap) Less(i, j int) bool {
	a, b := h.tasks[i], h.tasks[j]
	if h.delayed {
		if !a.retry.at.Equal(b.retry.at) {
			return a.retry.at.Before(b.retry.at)
		}
	} else if a.priority != b.priority {
		return a.priority > b.priority
	}
	return a.sequence < b.sequence
}

func (h taskHeap) Swap(i, j int) {
	h.tasks[i], h.tasks[j] = h.tasks[j], h.tasks[i]
	h.tasks[i].index = i
	h.tasks[j].index = j
}

func (h *taskHeap) Push(value any) {
	t := value.(*task)
	t.index = len(h.tasks)
	h.tasks = append(h.tasks, t)
}

func (h *taskHeap) Pop() any {
	last := len(h.tasks) - 1
	t := h.tasks[last]
	h.tasks[last] = nil
	h.tasks = h.tasks[:last]
	t.index = -1
	return t
}
