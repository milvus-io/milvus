package sqscheduler

import (
	"container/list"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// A stageTask is one logical queue entry, such as a segment scan or a local
// reduction. Each member of a batched Search retains its own entry. Only
// compatible scans may share the same physical task.
type stageTask struct {
	request *stageRequest
	index   int
	started time.Time
	queued  bool
	running *physicalTask
}

// One heap entry per handle with unclaimed work of this resource class.
// The rank is immutable. Removing the front stage never changes its priority.
type handleLane struct {
	stages list.List
	index  int
	owner  *SQHandle
}

func (l *handleLane) head() *stageTask {
	r := l.stages.Front().Value.(*stageRequest)
	return r.entries[r.first]
}

// The worker already owns this handle. Its unclaimed work remains visible to
// the dispatcher until either path removes it under scheduler.mu.
func (h *SQHandle) pendingLocked() *stageTask {
	if h.cpu.stages.Len() > 0 && h.scheduler.slots.available(false) {
		return h.cpu.head()
	}
	if h.gpu.stages.Len() > 0 && h.scheduler.slots.available(true) {
		return h.gpu.head()
	}
	return nil
}

type queuePosition struct {
	first   int
	element *list.Element
}

type pendingQueue interface {
	push(*stageRequest)
	peek(gpuAvailable bool) *stageTask
	peekBackground(gpuAvailable bool) *stageTask
	remove(*stageTask) bool
	visitMatches(*stageTask, int, func(*stageTask) bool) int
	len() int
}

type classLanes struct {
	cpu, gpu typeutil.IndexedHeap[*handleLane]
}

type handlePendingQueue struct {
	classLanes // foreground
	background classLanes
	nqMergeIndex
	depth int
}

func newClassLanes() classLanes {
	less := func(a, b *handleLane) bool { return a.owner.rank < b.owner.rank }
	setIndex := func(l *handleLane, i int) { l.index = i }
	return classLanes{cpu: typeutil.NewIndexedHeap(less, setIndex), gpu: typeutil.NewIndexedHeap(less, setIndex)}
}

func newHandlePendingQueue() *handlePendingQueue {
	return &handlePendingQueue{
		classLanes:   newClassLanes(),
		background:   newClassLanes(),
		nqMergeIndex: make(nqMergeIndex),
	}
}

func (q *handlePendingQueue) lane(r *stageRequest) (*handleLane, typeutil.IndexedHeap[*handleLane]) {
	lanes := &q.classLanes
	if r.owner.background {
		lanes = &q.background
	}
	if r.gpu {
		return &r.owner.gpu, lanes.gpu
	}
	return &r.owner.cpu, lanes.cpu
}

func (q *handlePendingQueue) len() int { return q.depth }

func (q *handlePendingQueue) push(r *stageRequest) {
	if r.first == len(r.entries) {
		return
	}
	l, heap := q.lane(r)
	l.owner = r.owner
	r.element = l.stages.PushBack(r)
	if l.stages.Len() == 1 {
		heap.Push(l)
	}
	q.depth += len(r.entries) - r.first
	q.add(r)
}

func (q *handlePendingQueue) peek(gpuAvailable bool) *stageTask {
	if head := q.classLanes.peek(gpuAvailable); head != nil {
		return head
	}
	return q.peekBackground(gpuAvailable)
}

func (q *handlePendingQueue) peekBackground(gpuAvailable bool) *stageTask {
	return q.background.peek(gpuAvailable)
}

func (q *classLanes) peek(gpuAvailable bool) *stageTask {
	var lane *handleLane
	if q.cpu.Len() > 0 {
		lane = q.cpu.Peek()
	}
	if gpuAvailable && q.gpu.Len() > 0 {
		if gpu := q.gpu.Peek(); lane == nil || gpu.owner.rank < lane.owner.rank {
			lane = gpu
		}
	}
	if lane == nil {
		return nil
	}
	return lane.head()
}

func (q *handlePendingQueue) remove(task *stageTask) bool {
	if !task.queued {
		return false
	}
	task.queued = false
	q.depth--
	r := task.request
	if r.first == task.index {
		for r.first < len(r.entries) && !r.entries[r.first].queued {
			r.first++
		}
		if r.first == len(r.entries) {
			l, heap := q.lane(r)
			l.stages.Remove(r.element)
			r.element = nil
			if l.stages.Len() == 0 {
				heap.Remove(l.index)
			}
		}
	}
	if s := r.search; s != nil && s.bucket != nil && s.reads.Segments[task.index].ReadIdentity != nil {
		s.pendingReads--
		if s.pendingReads == 0 {
			q.nqMergeIndex.remove(r)
		}
	}
	return true
}
