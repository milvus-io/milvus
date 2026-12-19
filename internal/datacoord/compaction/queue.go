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
	itemsByChannel  map[string]map[*Item[ctask.CompactionTask]]struct{}
}

func NewCompactionQueue(capacity int, prioritizer Prioritizer) *CompactionQueue {
	return &CompactionQueue{
		pq:             make(PriorityQueue[ctask.CompactionTask], 0),
		lock:           lock.RWMutex{},
		prioritizer:    prioritizer,
		capacity:       capacity,
		itemsByChannel: make(map[string]map[*Item[ctask.CompactionTask]]struct{}),
	}
}

func (q *CompactionQueue) addToChannelIndexLocked(item *Item[ctask.CompactionTask]) {
	ch := item.value.GetTaskProto().GetChannel()
	items, ok := q.itemsByChannel[ch]
	if !ok {
		items = make(map[*Item[ctask.CompactionTask]]struct{})
		q.itemsByChannel[ch] = items
	}
	items[item] = struct{}{}
}

func (q *CompactionQueue) removeFromChannelIndexLocked(item *Item[ctask.CompactionTask]) {
	if q.itemsByChannel == nil {
		return
	}
	ch := item.value.GetTaskProto().GetChannel()
	if items, ok := q.itemsByChannel[ch]; ok {
		delete(items, item)
		if len(items) == 0 {
			delete(q.itemsByChannel, ch)
		}
	}
}

func (q *CompactionQueue) rebuildChannelIndexLocked() {
	q.itemsByChannel = make(map[string]map[*Item[ctask.CompactionTask]]struct{})
	for i, item := range q.pq {
		item.index = i
		q.addToChannelIndexLocked(item)
	}
}

func (q *CompactionQueue) Enqueue(t ctask.CompactionTask) error {
	q.lock.Lock()
	defer q.lock.Unlock()
	if q.capacity > 0 && len(q.pq) >= q.capacity {
		return errFull
	}
	if q.itemsByChannel == nil {
		q.rebuildChannelIndexLocked()
	}

	item := &Item[ctask.CompactionTask]{value: t, priority: q.prioritizer(t)}
	heap.Push(&q.pq, item)
	q.addToChannelIndexLocked(item)
	return nil
}

func (q *CompactionQueue) Dequeue() (ctask.CompactionTask, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	if len(q.pq) == 0 {
		return nil, errNoSuchElement
	}

	item := heap.Pop(&q.pq).(*Item[ctask.CompactionTask])
	q.removeFromChannelIndexLocked(item)
	return item.value, nil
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
	if len(q.pq) == 0 {
		return
	}
	writeIdx := 0
	for i, item := range q.pq {
		if predicate(item.value) {
			q.removeFromChannelIndexLocked(item)
			item.index = -1
			continue
		}
		if writeIdx != i {
			q.pq[writeIdx] = item
			item.index = writeIdx
		}
		writeIdx++
	}
	if writeIdx == len(q.pq) {
		return
	}
	for i := writeIdx; i < len(q.pq); i++ {
		q.pq[i] = nil
	}
	q.pq = q.pq[:writeIdx]
	heap.Init(&q.pq)
}

func (q *CompactionQueue) removeByChannel(channel string) []ctask.CompactionTask {
	q.lock.RLock()
	needWriteLock := (q.itemsByChannel == nil && len(q.pq) > 0) ||
		len(q.itemsByChannel[channel]) > 0
	q.lock.RUnlock()
	if !needWriteLock {
		return nil
	}

	q.lock.Lock()
	defer q.lock.Unlock()
	if q.itemsByChannel == nil {
		if len(q.pq) == 0 {
			return nil
		}
		q.rebuildChannelIndexLocked()
	}
	items, ok := q.itemsByChannel[channel]
	if !ok || len(items) == 0 {
		return nil
	}
	delete(q.itemsByChannel, channel)

	removed := make([]ctask.CompactionTask, 0, len(items))
	if len(items)*4 >= len(q.pq) {
		// Bulk removal: compact in-place and re-heapify once in O(N).
		writeIdx := 0
		for i, item := range q.pq {
			if _, drop := items[item]; drop {
				removed = append(removed, item.value)
				item.index = -1
				continue
			}
			if writeIdx != i {
				q.pq[writeIdx] = item
				item.index = writeIdx
			}
			writeIdx++
		}
		for i := writeIdx; i < len(q.pq); i++ {
			q.pq[i] = nil
		}
		q.pq = q.pq[:writeIdx]
		heap.Init(&q.pq)
		return removed
	}

	// Sparse removal: remove each matched item directly in O(k log N).
	for item := range items {
		removed = append(removed, item.value)
		heap.Remove(&q.pq, item.index)
	}
	return removed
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
