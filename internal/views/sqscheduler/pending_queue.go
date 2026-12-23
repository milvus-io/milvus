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
// The owner's submission rank and width class are immutable.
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
	peek(gpuAvailable, allowNarrowYield bool) *stageTask
	remove(*stageTask) bool
	visitMatches(*stageTask, int, func(*stageTask) bool) int
	len() int
}

type handlePendingQueue struct {
	narrowCPU, narrowGPU typeutil.IndexedHeap[*handleLane]
	wideCPU, wideGPU     typeutil.IndexedHeap[*handleLane]
	nqMergeIndex
	depth int
}

func newHandlePendingQueue() *handlePendingQueue {
	less := func(a, b *handleLane) bool { return a.owner.rank < b.owner.rank }
	setIndex := func(l *handleLane, i int) { l.index = i }
	return &handlePendingQueue{
		narrowCPU:    typeutil.NewIndexedHeap(less, setIndex),
		narrowGPU:    typeutil.NewIndexedHeap(less, setIndex),
		wideCPU:      typeutil.NewIndexedHeap(less, setIndex),
		wideGPU:      typeutil.NewIndexedHeap(less, setIndex),
		nqMergeIndex: make(nqMergeIndex),
	}
}

func (q *handlePendingQueue) lane(r *stageRequest) (*handleLane, typeutil.IndexedHeap[*handleLane]) {
	cpu, gpu := q.wideCPU, q.wideGPU
	if r.owner.narrow {
		cpu, gpu = q.narrowCPU, q.narrowGPU
	}
	if r.gpu {
		return &r.owner.gpu, gpu
	}
	return &r.owner.cpu, cpu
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

// Each class preserves submission order across eligible lanes. CPU wins a tie.
func peekClass(cpu, gpu typeutil.IndexedHeap[*handleLane], gpuAvailable bool) *handleLane {
	var lane *handleLane
	if cpu.Len() > 0 {
		lane = cpu.Peek()
	}
	if gpuAvailable && gpu.Len() > 0 {
		if next := gpu.Peek(); lane == nil || next.owner.rank < lane.owner.rank {
			lane = next
		}
	}
	return lane
}

func (q *handlePendingQueue) peek(gpuAvailable, allowNarrowYield bool) *stageTask {
	narrow := peekClass(q.narrowCPU, q.narrowGPU, gpuAvailable)
	wide := peekClass(q.wideCPU, q.wideGPU, gpuAvailable)
	switch {
	case narrow == nil && wide == nil:
		return nil
	case narrow == nil:
		return wide.head()
	case wide == nil || narrow.owner.rank < wide.owner.rank:
		return narrow.head()
	case wide.owner.started && allowNarrowYield:
		return narrow.head()
	default:
		return wide.head()
	}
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
