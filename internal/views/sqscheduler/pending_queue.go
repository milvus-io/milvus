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
	peek(gpuAvailable, allowCPUNarrowYield, allowGPUNarrowYield bool) *stageTask
	passedStartedWide(gpu bool, rank uint64) bool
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

func firstLane(heap typeutil.IndexedHeap[*handleLane]) *handleLane {
	if heap.Len() == 0 {
		return nil
	}
	return heap.Peek()
}

// A later narrow handle can pass only a started wide head of this resource.
func peekResource(narrow, wide *handleLane, allowYield bool) *handleLane {
	if narrow == nil {
		return wide
	}
	if wide == nil || narrow.owner.rank < wide.owner.rank || (allowYield && wide.owner.started) {
		return narrow
	}
	return wide
}

// Compare the two resource candidates by submission rank. CPU wins a tie.
func olderTask(cpu, gpu *handleLane) *stageTask {
	if gpu != nil && (cpu == nil || gpu.owner.rank < cpu.owner.rank) {
		return gpu.head()
	}
	if cpu != nil {
		return cpu.head()
	}
	return nil
}

func (q *handlePendingQueue) peek(gpuAvailable, allowCPUNarrowYield, allowGPUNarrowYield bool) *stageTask {
	cpu := peekResource(firstLane(q.narrowCPU), firstLane(q.wideCPU), allowCPUNarrowYield)
	var gpu *handleLane
	if gpuAvailable {
		gpu = peekResource(firstLane(q.narrowGPU), firstLane(q.wideGPU), allowGPUNarrowYield)
	}
	return olderTask(cpu, gpu)
}

func (q *handlePendingQueue) passedStartedWide(gpu bool, rank uint64) bool {
	wide := q.wideCPU
	if gpu {
		wide = q.wideGPU
	}
	w := firstLane(wide)
	return w != nil && w.owner.started && w.owner.rank < rank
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
