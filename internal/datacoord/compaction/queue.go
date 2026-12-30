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
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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
	if pq[i].priority != pq[j].priority {
		return pq[i].priority < pq[j].priority
	}
	ti, okI := any(pq[i].value).(ctask.CompactionTask)
	tj, okJ := any(pq[j].value).(ctask.CompactionTask)
	if okI && okJ && ti != nil && tj != nil &&
		ti.GetTaskProto().GetType() == datapb.CompactionType_ClusterShuffleCompaction &&
		tj.GetTaskProto().GetType() == datapb.CompactionType_ClusterShuffleCompaction {
		return ti.GetTaskProto().GetPlanID() < tj.GetTaskProto().GetPlanID()
	}
	return false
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
	ch := item.value.GetTaskProto().GetChannel()
	if items, ok := q.itemsByChannel[ch]; ok {
		delete(items, item)
		if len(items) == 0 {
			delete(q.itemsByChannel, ch)
		}
	}
}

func (q *CompactionQueue) Enqueue(t ctask.CompactionTask) error {
	return q.enqueue(t, false)
}

// EnqueueRequired enqueues a task that must not be rejected by soft queue capacity
// (e.g. recovered tasks and required private SortCompaction tasks of staged SegmentChangeGroups).
func (q *CompactionQueue) EnqueueRequired(t ctask.CompactionTask) error {
	return q.enqueue(t, true)
}

func (q *CompactionQueue) enqueue(t ctask.CompactionTask, bypassCapacity bool) error {
	q.lock.Lock()
	defer q.lock.Unlock()
	if !bypassCapacity && q.capacity > 0 && len(q.pq) >= q.capacity {
		return errFull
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

// peekByChannels returns items currently queued on any channel in channels
// matching predicate under a read lock, without removing them or releasing
// queue capacity.
func (q *CompactionQueue) peekByChannels(
	channels typeutil.Set[string],
	predicate func(ctask.CompactionTask) bool,
) []*Item[ctask.CompactionTask] {
	if channels.Len() == 0 {
		return nil
	}
	q.lock.RLock()
	defer q.lock.RUnlock()

	var matched []*Item[ctask.CompactionTask]
	for ch := range channels {
		for item := range q.itemsByChannel[ch] {
			if predicate == nil || predicate(item.value) {
				matched = append(matched, item)
			}
		}
	}
	return matched
}

func (q *CompactionQueue) containsItem(target *Item[ctask.CompactionTask]) bool {
	if target == nil {
		return false
	}
	q.lock.RLock()
	defer q.lock.RUnlock()
	return target.index >= 0 && target.index < len(q.pq) && q.pq[target.index] == target
}

func (q *CompactionQueue) removeItem(target *Item[ctask.CompactionTask]) bool {
	if target == nil {
		return false
	}
	q.lock.Lock()
	defer q.lock.Unlock()
	if target.index < 0 || target.index >= len(q.pq) || q.pq[target.index] != target {
		return false
	}
	heap.Remove(&q.pq, target.index)
	q.removeFromChannelIndexLocked(target)
	return true
}

// selectForSchedule scans the queue once in priority order under a single lock.
// Selected items are removed from the queue and channel index, and onSelected
// (if non-nil) runs before q.lock is released so callers can publish popped
// candidates into an active schedulePass with zero visibility gap.
// Kept items stay in place so excluded tasks do not churn itemsByChannel.
func (q *CompactionQueue) selectForSchedule(
	shouldSelect func(ctask.CompactionTask) bool,
	onSelected func([]ctask.CompactionTask),
) []ctask.CompactionTask {
	q.lock.Lock()
	defer q.lock.Unlock()

	if len(q.pq) == 0 {
		return nil
	}

	var selected []ctask.CompactionTask
	kept := make([]*Item[ctask.CompactionTask], 0, len(q.pq))
	for len(q.pq) > 0 {
		item := heap.Pop(&q.pq).(*Item[ctask.CompactionTask])
		if shouldSelect(item.value) {
			q.removeFromChannelIndexLocked(item)
			selected = append(selected, item.value)
		} else {
			kept = append(kept, item)
		}
	}

	if len(kept) > 0 {
		q.pq = append(q.pq[:0], kept...)
		for i, item := range q.pq {
			item.index = i
		}
		heap.Init(&q.pq)
	}
	if onSelected != nil && len(selected) > 0 {
		onSelected(selected)
	}
	return selected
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

func (q *CompactionQueue) compactLocked(
	shouldDrop func(*Item[ctask.CompactionTask]) bool,
	onDrop func(*Item[ctask.CompactionTask]),
) {
	writeIdx := 0
	for i, item := range q.pq {
		if shouldDrop(item) {
			onDrop(item)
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

func (q *CompactionQueue) RemoveAll(predicate func(ctask.CompactionTask) bool) {
	q.lock.Lock()
	defer q.lock.Unlock()
	if len(q.pq) == 0 {
		return
	}
	q.compactLocked(
		func(item *Item[ctask.CompactionTask]) bool {
			return predicate(item.value)
		},
		q.removeFromChannelIndexLocked,
	)
}

func (q *CompactionQueue) removeByChannel(channel string) []ctask.CompactionTask {
	q.lock.RLock()
	needWriteLock := len(q.itemsByChannel[channel]) > 0
	q.lock.RUnlock()
	if !needWriteLock {
		return nil
	}

	q.lock.Lock()
	defer q.lock.Unlock()
	items, ok := q.itemsByChannel[channel]
	if !ok || len(items) == 0 {
		return nil
	}
	delete(q.itemsByChannel, channel)

	removed := make([]ctask.CompactionTask, 0, len(items))
	if len(items)*4 >= len(q.pq) {
		// Bulk removal: compact in-place and re-heapify once in O(N).
		q.compactLocked(
			func(item *Item[ctask.CompactionTask]) bool {
				_, drop := items[item]
				return drop
			},
			func(item *Item[ctask.CompactionTask]) {
				removed = append(removed, item.value)
			},
		)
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

// forEachUntil calls f on each item in the queue until f returns false.
func (q *CompactionQueue) forEachUntil(f func(ctask.CompactionTask) bool) {
	q.lock.RLock()
	defer q.lock.RUnlock()
	for _, item := range q.pq {
		if !f(item.value) {
			return
		}
	}
}

func (q *CompactionQueue) Len() int {
	q.lock.RLock()
	defer q.lock.RUnlock()
	return len(q.pq)
}

const (
	clusterL1ShufflePriority = 50
	clusterL2ShufflePriority = 51
)

func clusterShufflePriority(tp *datapb.CompactionTask) int {
	if len(tp.GetTargetClusterGroupIds()) > 0 {
		return clusterL2ShufflePriority
	}
	return clusterL1ShufflePriority
}

var (
	DefaultPrioritizer Prioritizer = func(task ctask.CompactionTask) int {
		return int(task.GetTaskProto().GetPlanID())
	}

	LevelPrioritizer Prioritizer = func(task ctask.CompactionTask) int {
		tp := task.GetTaskProto()
		switch tp.GetType() {
		case datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_RestoreLevel0DeleteCompaction:
			return 1
		case datapb.CompactionType_SortCompaction:
			return 5
		case datapb.CompactionType_MixCompaction:
			return 10
		case datapb.CompactionType_BumpSchemaVersionCompaction:
			return 10
		case datapb.CompactionType_ClusterShuffleCompaction:
			return clusterShufflePriority(tp)
		case datapb.CompactionType_ClusteringCompaction:
			return 100
		default:
			return 1000
		}
	}

	MixFirstPrioritizer Prioritizer = func(task ctask.CompactionTask) int {
		tp := task.GetTaskProto()
		switch tp.GetType() {
		case datapb.CompactionType_MixCompaction:
			return 1
		case datapb.CompactionType_BumpSchemaVersionCompaction:
			return 1
		case datapb.CompactionType_SortCompaction:
			return 5
		case datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_RestoreLevel0DeleteCompaction:
			return 10
		case datapb.CompactionType_ClusterShuffleCompaction:
			return clusterShufflePriority(tp)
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
