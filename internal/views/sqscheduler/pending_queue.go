package sqscheduler

import (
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

// Each stage is admitted atomically. Its entries share a rank and resource
// class, so the ready heap only needs its first pending entry.
type queuePosition struct {
	rank, sequence   uint64
	first, heapIndex int
}

func earlierStage(a, b *stageRequest) bool {
	return a.rank < b.rank || (a.rank == b.rank && a.sequence < b.sequence)
}

type pendingQueue interface {
	push(*stageRequest)
	refresh(*stageRequest)
	peek(gpuAvailable bool) *stageTask
	remove(*stageTask) bool
	visitMatches(*stageTask, int, func(*stageTask) bool) int
	len() int
}

type handlePendingQueue struct {
	cpu, gpu typeutil.IndexedHeap[*stageRequest]
	nqMergeIndex
	depth int // logical tasks still waiting for dispatch
}

func newHandlePendingQueue() *handlePendingQueue {
	setIndex := func(r *stageRequest, i int) { r.heapIndex = i }
	return &handlePendingQueue{
		cpu:          typeutil.NewIndexedHeap(earlierStage, setIndex),
		gpu:          typeutil.NewIndexedHeap(earlierStage, setIndex),
		nqMergeIndex: make(nqMergeIndex),
	}
}

func (q *handlePendingQueue) heap(r *stageRequest) typeutil.IndexedHeap[*stageRequest] {
	if r.gpu {
		return q.gpu
	}
	return q.cpu
}

func (q *handlePendingQueue) len() int { return q.depth }

func (q *handlePendingQueue) push(r *stageRequest) {
	r.heapIndex = -1
	q.depth += len(r.entries)
	for _, task := range r.entries {
		task.queued = true
	}
	q.add(r)
	q.refresh(r)
}

// Reconcile one stage after admission, a priority change or drain.
func (q *handlePendingQueue) refresh(r *stageRequest) {
	h := q.heap(r)
	ready := r.first < len(r.entries)
	switch {
	case ready && r.heapIndex < 0:
		h.Push(r)
	case ready:
		h.Fix(r.heapIndex)
	case r.heapIndex >= 0:
		h.Remove(r.heapIndex)
	}
}

func (q *handlePendingQueue) peek(gpuAvailable bool) *stageTask {
	var r *stageRequest
	if q.cpu.Len() > 0 {
		r = q.cpu.Peek()
	}
	if gpuAvailable && q.gpu.Len() > 0 {
		if gpu := q.gpu.Peek(); r == nil || earlierStage(gpu, r) {
			r = gpu
		}
	}
	if r == nil {
		return nil
	}
	return r.entries[r.first]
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
			q.refresh(r)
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
