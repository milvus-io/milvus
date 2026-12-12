package sqscheduler

import (
	"container/list"
	"math"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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
	rank, sequence uint64
	first          int
	element        *list.Element
}

func earlierStage(a, b *stageRequest) bool {
	return a.rank < b.rank || (a.rank == b.rank && a.sequence < b.sequence)
}

// A lane contains one handle's runnable stages of one resource class, in
// submission order. A wide scan and a narrow scan each occupy one list entry.
type handleLane struct {
	stages list.List
	index  int
	owner  *SQHandle
}

func (l *handleLane) head() *stageRequest { return l.stages.Front().Value.(*stageRequest) }

type pendingQueue interface {
	push(*stageRequest)
	peek(gpuAvailable bool) (*stageTask, string)
	ready(class int) (waiting, started int)
	charge(*stageTask)
	service(*SQHandle, bool)
	release(*SQHandle)
	remove(*stageTask) bool
	batch(*stageTask, int, func(*stageRequest)) ([]*stageTask, int, int64)
	len() int
}

type resourceQueue struct {
	waiting, started typeutil.IndexedHeap[*handleLane]
	bypasses         int
	startedNext      bool // A waiting primary passed over ready started work in this class.
}

func earlierLane(a, b *handleLane) bool {
	if a.owner.primarySlots != b.owner.primarySlots {
		return a.owner.primarySlots < b.owner.primarySlots
	}
	if a.owner.lastService != b.owner.lastService {
		return a.owner.lastService < b.owner.lastService
	}
	return earlierStage(a.head(), b.head())
}

func newResourceQueue() resourceQueue {
	setIndex := func(l *handleLane, i int) { l.index = i }
	return resourceQueue{
		waiting: typeutil.NewIndexedHeap(func(a, b *handleLane) bool { return earlierStage(a.head(), b.head()) }, setIndex),
		started: typeutil.NewIndexedHeap(earlierLane, setIndex),
	}
}

type handlePendingQueue struct {
	resources [2]resourceQueue
	turn      uint64
	nqMergeIndex
	depth int
}

func newHandlePendingQueue() *handlePendingQueue {
	return &handlePendingQueue{resources: [2]resourceQueue{newResourceQueue(), newResourceQueue()}, nqMergeIndex: make(nqMergeIndex)}
}

func resourceClass(gpu bool) int {
	if gpu {
		return 1
	}
	return 0
}

func (q *resourceQueue) heap(started bool) typeutil.IndexedHeap[*handleLane] {
	if started {
		return q.started
	}
	return q.waiting
}

func (q *handlePendingQueue) len() int { return q.depth }

func (q *handlePendingQueue) push(r *stageRequest) {
	if len(r.entries) == 0 {
		return
	}
	class := resourceClass(r.gpu)
	lane := &r.owner.lanes[class]
	lane.owner = r.owner
	r.element = lane.stages.PushBack(r)
	if lane.stages.Len() == 1 {
		q.resources[class].heap(r.owner.started).Push(lane)
	}
	q.depth += len(r.entries)
	q.add(r)
}

func (q *handlePendingQueue) ready(class int) (waiting, started int) {
	res := &q.resources[class]
	return res.waiting.Len(), res.started.Len()
}

func (q *handlePendingQueue) peek(gpuAvailable bool) (*stageTask, string) {
	startedBurst := paramtable.Get().QueryViewCfg.SchedulerStartedBurst.GetAsInt()
	var waiting, due *stageRequest
	var started *handleLane
	for i := 0; i <= resourceClass(gpuAvailable); i++ {
		res := &q.resources[i]
		if res.waiting.Len() > 0 {
			w := res.waiting.Peek().head()
			if waiting == nil || earlierStage(w, waiting) {
				waiting = w
			}
			if res.bypasses >= startedBurst && (due == nil || earlierStage(w, due)) {
				due = w
			}
		}
		if res.started.Len() > 0 {
			l := res.started.Peek()
			if started == nil || earlierLane(l, started) {
				started = l
			}
		}
	}
	var r *stageRequest
	reason := "waiting_only"
	switch {
	case started != nil && due != nil:
		// Other classes can make a waiter due again before its next slot.
		// Give that slot to started work first and keep the waiter's credit.
		res := &q.resources[resourceClass(due.gpu)]
		if res.startedNext {
			r, reason = res.started.Peek().head(), "started"
		} else {
			r, reason = due, "waiting_forced"
		}
	case started != nil:
		r, reason = started.head(), "started"
	case waiting != nil:
		r = waiting
	default:
		return nil, ""
	}
	return r.entries[r.first], reason
}

// Count physical reservations independently of the current burst threshold.
// CPU dispatch while the GPU is full earns GPU waiting credit without spending it.
func (q *handlePendingQueue) charge(head *stageTask) {
	q.turn++
	class := resourceClass(head.request.gpu)
	wasWaiting := !head.request.owner.started
	for i := range q.resources {
		res := &q.resources[i]
		if i == class {
			res.startedNext = wasWaiting && res.started.Len() > 0
		}
		if res.waiting.Len() == 0 || (i == class && wasWaiting) {
			res.bypasses = 0
		} else if res.bypasses < math.MaxInt {
			res.bypasses++
		}
	}
}

func (q *handlePendingQueue) service(owner *SQHandle, primary bool) {
	if owner.started && !primary {
		return
	}
	// Only primaries consume a turn. A newly started follower enters rotation
	// behind handles that have not yet received a physical slot.
	if primary {
		owner.primarySlots++
	}
	owner.lastService = q.turn
	for i := range owner.lanes {
		l := &owner.lanes[i]
		if l.stages.Len() == 0 {
			continue
		}
		res := &q.resources[i]
		if owner.started {
			res.started.Fix(l.index)
		} else {
			res.waiting.Remove(l.index)
			if res.waiting.Len() == 0 {
				res.bypasses = 0
			}
			res.started.Push(l)
		}
	}
	owner.started = true
}

// A canceled representative still owns its physical slot until the batch
// returns. Only resident lanes need reordering on release.
func (q *handlePendingQueue) release(h *SQHandle) {
	h.primarySlots--
	for i := range h.lanes {
		lane := &h.lanes[i]
		if lane.stages.Len() > 0 {
			q.resources[i].started.Fix(lane.index)
		}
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
			class := resourceClass(r.gpu)
			lane := &r.owner.lanes[class]
			lane.stages.Remove(r.element)
			r.element = nil
			res := &q.resources[class]
			heap := res.heap(r.owner.started)
			if lane.stages.Len() == 0 {
				heap.Remove(lane.index)
			} else {
				heap.Fix(lane.index)
			}
			if res.waiting.Len() == 0 {
				res.bypasses = 0
			}
			if res.started.Len() == 0 {
				res.startedNext = false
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
