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

package compaction

import (
	"container/heap"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
)

type Item[T any] struct {
	value    T
	priority int // The priority of the item in the queue.
	// The index is needed by update and is maintained by the heap.Interface methods.
	index int // The index of the item in the heap.
}

// A PriorityQueue implements heap.Interface and holds Items.
type PriorityQueue[T any] []*Item[T]

var _ heap.Interface = (*PriorityQueue[any])(nil)

func (pq PriorityQueue[T]) Len() int { return len(pq) }

func (pq PriorityQueue[T]) Less(i, j int) bool {
	return pq[i].priority < pq[j].priority
}

func (pq PriorityQueue[T]) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index = i
	pq[j].index = j
}

func (pq *PriorityQueue[T]) Push(x any) {
	n := len(*pq)
	item := x.(*Item[T])
	item.index = n
	*pq = append(*pq, item)
}

func (pq *PriorityQueue[T]) Pop() any {
	old := *pq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil  // don't stop the GC from reclaiming the item eventually
	item.index = -1 // for safety
	*pq = old[0 : n-1]
	return item
}

// update modifies the priority and value of an Item in the queue.
func (pq *PriorityQueue[T]) Update(item *Item[T], value T, priority int) {
	item.value = value
	item.priority = priority
	heap.Fix(pq, item.index)
}

// errFull / errNoSuchElement are INTERNAL sentinels: caught by errors.Is
// inside the compaction inspector / scheduler loop and never serialized
// across any gRPC boundary. See docs/dev/error_sentinel_convention.md.
var (
	errFull          = errors.New("compaction queue is full")
	errNoSuchElement = errors.New("compaction queue has no element")
)

type Prioritizer func(t ctask.CompactionTask) int

type CompactionQueue struct {
	pq   PriorityQueue[ctask.CompactionTask]
	lock lock.RWMutex
	// prioritizer and prioritizerName are guarded by lock.
	// Prioritizer is a func value and therefore cannot be compared with ==,
	// so the configuration name is kept alongside it as its identity.
	//
	// prioritizerName is nil while prioritizer has not been resolved from the
	// configuration -- the constructor and UpdatePrioritizer both take a func
	// directly. It is a pointer rather than a string because "" is itself a
	// settable configuration value (the RESTful alterConfig contract treats a
	// present value, including the empty string, as a set and only null as a
	// reset, and dataCoord.compaction.taskPrioritizer has no Formatter), so a
	// string zero value cannot stand in for "unset" without colliding with it.
	prioritizer     Prioritizer
	prioritizerName *string
	capacity        int
	queuedProducers int
	queuedL0        map[string]int
	reservedL0      map[string]bool
	reserved        int // producer admissions persisting their task before entering the heap
}

func NewCompactionQueue(capacity int, prioritizer Prioritizer) *CompactionQueue {
	return &CompactionQueue{
		pq:          make(PriorityQueue[ctask.CompactionTask], 0),
		lock:        lock.RWMutex{},
		prioritizer: prioritizer,
		capacity:    capacity,
		queuedL0:    make(map[string]int),
		reservedL0:  make(map[string]bool),
	}
}

func (q *CompactionQueue) Enqueue(t ctask.CompactionTask) error {
	return q.enqueue(t, false)
}

func (q *CompactionQueue) reserveSlot() bool {
	q.lock.Lock()
	defer q.lock.Unlock()
	if q.capacity > 0 && len(q.pq)+q.reserved >= q.capacity {
		return false
	}
	q.reserved++
	return true
}

// During saturation, one delete plan per contended channel may acquire a
// queue turn. Hold the reservation through catalog persistence so concurrent
// manual and automatic triggers cannot both take the extra slot.
func (q *CompactionQueue) reserveL0Turn(channel string) bool {
	q.lock.Lock()
	defer q.lock.Unlock()
	if q.reservedL0[channel] || q.queuedL0[channel] != 0 {
		return false
	}
	q.reservedL0[channel] = true
	return true
}

func (q *CompactionQueue) releaseL0Turn(channel string) {
	q.lock.Lock()
	defer q.lock.Unlock()
	delete(q.reservedL0, channel)
}

func (q *CompactionQueue) releaseSlot() {
	q.lock.Lock()
	defer q.lock.Unlock()
	q.reserved--
}

// Required dependencies and tasks restored to their queue slot must still fit
// when unrelated producers have filled the admission budget.
func (q *CompactionQueue) enqueue(t ctask.CompactionTask, required bool) error {
	q.lock.Lock()
	defer q.lock.Unlock()
	if !required && q.capacity > 0 && len(q.pq)+q.reserved >= q.capacity {
		return errFull
	}

	if clusterProducer(t.GetTaskProto()) {
		q.queuedProducers++
	} else if ctask.IsL0Compaction(t.GetTaskProto().GetType()) {
		q.queuedL0[t.GetTaskProto().GetChannel()]++
	}
	heap.Push(&q.pq, &Item[ctask.CompactionTask]{value: t, priority: q.prioritizer(t)})
	return nil
}

func (q *CompactionQueue) Dequeue() (ctask.CompactionTask, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	if len(q.pq) == 0 {
		return nil, errNoSuchElement
	}

	return q.removeAt(0), nil
}

// q.lock is held for writing. Heap indices stay valid across concurrent pushes
// and channel removals while a scheduler pass holds references to older items.
func (q *CompactionQueue) removeAt(index int) ctask.CompactionTask {
	item := heap.Remove(&q.pq, index).(*Item[ctask.CompactionTask])
	q.removed(item.value.GetTaskProto())
	return item.value
}

func (q *CompactionQueue) removed(p *datapb.CompactionTask) {
	if clusterProducer(p) {
		q.queuedProducers--
	} else if ctask.IsL0Compaction(p.GetType()) {
		channel := p.GetChannel()
		q.queuedL0[channel]--
		if q.queuedL0[channel] == 0 {
			delete(q.queuedL0, channel)
		}
	}
}

// UpdatePrioritizer sets the prioritizer out of band, so the queue no longer
// knows which configuration value it corresponds to; the next SyncPrioritizer
// re-adopts from the configuration whatever name it is given.
func (q *CompactionQueue) UpdatePrioritizer(prioritizer Prioritizer) {
	q.lock.Lock()
	defer q.lock.Unlock()
	q.prioritizerName = nil
	q.updatePrioritizerLocked(prioritizer)
}

// SyncPrioritizer re-prioritizes the queue only when the configured prioritizer
// actually changed. It is safe to call on every scheduling tick.
func (q *CompactionQueue) SyncPrioritizer(name string) {
	q.lock.Lock()
	defer q.lock.Unlock()
	if q.prioritizerName != nil && *q.prioritizerName == name {
		return
	}
	q.prioritizerName = &name
	q.updatePrioritizerLocked(getPrioritizerByName(name))
}

func (q *CompactionQueue) updatePrioritizerLocked(prioritizer Prioritizer) {
	q.prioritizer = prioritizer
	for i := range q.pq {
		q.pq[i].priority = q.prioritizer(q.pq[i].value)
	}
	heap.Init(&q.pq)
}

func (q *CompactionQueue) RemoveAll(predicate func(ctask.CompactionTask) bool) {
	q.lock.Lock()
	defer q.lock.Unlock()
	f := lo.Filter[*Item[ctask.CompactionTask]](q.pq, func(i1 *Item[ctask.CompactionTask], _ int) bool {
		remove := predicate(i1.value)
		if remove {
			i1.index = -1
			q.removed(i1.value.GetTaskProto())
		}
		return !remove
	})
	q.pq = f
	for index, item := range q.pq {
		item.index = index
	}
	heap.Init(&q.pq)
}

// ForEach calls f on each item in the queue.
func (q *CompactionQueue) ForEach(f func(ctask.CompactionTask)) {
	q.lock.RLock()
	defer q.lock.RUnlock()
	lo.ForEach[*Item[ctask.CompactionTask]](q.pq, func(i *Item[ctask.CompactionTask], _ int) {
		f(i.value)
	})
}

func (q *CompactionQueue) Len() int {
	q.lock.RLock()
	defer q.lock.RUnlock()
	return len(q.pq)
}

var (
	DefaultPrioritizer Prioritizer = func(task ctask.CompactionTask) int {
		return int(task.GetTaskProto().GetPlanID())
	}

	LevelPrioritizer Prioritizer = func(task ctask.CompactionTask) int {
		switch task.GetTaskProto().GetType() {
		case datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_RestoreLevel0DeleteCompaction:
			return 1
		case datapb.CompactionType_MixCompaction:
			return 10
		case datapb.CompactionType_BumpSchemaVersionCompaction:
			return 10
		case datapb.CompactionType_ClusterMaintenanceCompaction:
			return 50
		case datapb.CompactionType_ClusteringCompaction:
			return 100
		default:
			return 1000
		}
	}

	MixFirstPrioritizer Prioritizer = func(task ctask.CompactionTask) int {
		switch task.GetTaskProto().GetType() {
		case datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_RestoreLevel0DeleteCompaction:
			return 10
		case datapb.CompactionType_MixCompaction:
			return 1
		case datapb.CompactionType_BumpSchemaVersionCompaction:
			return 1
		case datapb.CompactionType_ClusterMaintenanceCompaction:
			return 50
		case datapb.CompactionType_ClusteringCompaction:
			return 100
		default:
			return 1000
		}
	}
)

func getPrioritizerName() string {
	return Params.DataCoordCfg.CompactionTaskPrioritizer.GetValue()
}

func getPrioritizerByName(name string) Prioritizer {
	switch name {
	case "level":
		return LevelPrioritizer
	case "mix":
		return MixFirstPrioritizer
	default:
		return DefaultPrioritizer
	}
}

func getPrioritizer() Prioritizer {
	return getPrioritizerByName(getPrioritizerName())
}
