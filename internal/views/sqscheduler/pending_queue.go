package sqscheduler

import (
	"container/list"

	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// A stageTask is one logical queue entry, such as a segment scan or a local
// reduction. Each member of a batched Search retains its own entry. Only
// batchable scans have a non-nil pinned read identity.
type stageTask struct {
	request  *stageRequest
	index    int
	timing   taskTiming
	identity any
	queued   bool
	bucket   *list.Element
}

// Each stage is admitted atomically. Its entries share a rank, resource class
// and preparation barrier, so the ready heap only needs its first pending entry.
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
	candidates(*stageTask, int) []*stageTask
	len() int
}

type handlePendingQueue struct {
	cpu, gpu  typeutil.IndexedHeap[*stageRequest]
	bySegment map[any]*list.List
	depth     int // logical tasks, including stages waiting for merged-vector preparation
}

func newHandlePendingQueue() *handlePendingQueue {
	setIndex := func(r *stageRequest, i int) { r.heapIndex = i }
	return &handlePendingQueue{
		cpu:       typeutil.NewIndexedHeap(earlierStage, setIndex),
		gpu:       typeutil.NewIndexedHeap(earlierStage, setIndex),
		bySegment: make(map[any]*list.List),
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
		if task.identity == nil {
			continue
		}
		bucket := q.bySegment[task.identity]
		if bucket == nil {
			bucket = list.New()
			q.bySegment[task.identity] = bucket
		}
		task.bucket = bucket.PushBack(task)
	}
	q.refresh(r)
}

// Reconcile one stage after admission, preparation, a priority change or drain.
func (q *handlePendingQueue) refresh(r *stageRequest) {
	h := q.heap(r)
	ready := r.first < len(r.entries) && (r.group == nil || r.group.prepare == nil)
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
	if task.bucket != nil {
		bucket := q.bySegment[task.identity]
		bucket.Remove(task.bucket)
		task.bucket = nil
		if bucket.Len() == 0 {
			delete(q.bySegment, task.identity)
		}
	}
	return true
}

// A higher-ranked primary may have arrived after a compatible follower. Visit
// unfrozen candidates in bucket order, independently of the dispatch heap.
func (q *handlePendingQueue) candidates(head *stageTask, limit int) []*stageTask {
	if head.bucket == nil {
		return nil
	}
	var matches []*stageTask
	for next := q.bySegment[head.identity].Front(); next != nil && len(matches) < limit; next = next.Next() {
		task := next.Value.(*stageTask)
		if task.request.group == nil && task.request != head.request && task.index == head.index {
			matches = append(matches, task)
		}
	}
	return matches
}
