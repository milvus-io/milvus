package segmentscheduler

import "container/list"

// SegmentSQTask represents one occurrence of a pinned segment in a request.
// Distinct callers can therefore cancel their entries independently. A zero
// read identity denotes work that cannot participate in search batching.
type SegmentSQTask struct {
	request  *sqRequest
	index    int
	timing   stageTiming
	identity any
	fifo     *list.Element
	bucket   *list.Element
}

func (t *SegmentSQTask) ready() bool {
	g := t.request.group
	return g == nil || g.prepare == nil
}

// pendingQueue defines the policy boundary. Implementations choose the next
// ready primary and maintain a separate lookup for compatible search followers.
type pendingQueue interface {
	push([]*SegmentSQTask)
	peek() *SegmentSQTask
	remove(*SegmentSQTask) bool
	candidates(*SegmentSQTask, int) []*SegmentSQTask
	len() int
}

// fifoPendingQueue is owned by the scheduler. Admission, cancellation and
// dispatch hold the same scheduler lock while updating it and request state.
type fifoPendingQueue struct {
	order     list.List
	bySegment map[any]*list.List
}

func (q *fifoPendingQueue) len() int { return q.order.Len() }

func (q *fifoPendingQueue) push(batch []*SegmentSQTask) {
	for _, task := range batch {
		task.fifo = q.order.PushBack(task)
		if task.identity == nil {
			continue
		}
		if q.bySegment == nil {
			q.bySegment = make(map[any]*list.List)
		}
		bucket := q.bySegment[task.identity]
		if bucket == nil {
			bucket = list.New()
			q.bySegment[task.identity] = bucket
		}
		task.bucket = bucket.PushBack(task)
	}
}

func (q *fifoPendingQueue) peek() *SegmentSQTask {
	for e := q.order.Front(); e != nil; e = e.Next() {
		task := e.Value.(*SegmentSQTask)
		if task.ready() {
			return task
		}
	}
	return nil
}

func (q *fifoPendingQueue) remove(task *SegmentSQTask) bool {
	if task.fifo == nil {
		return false
	}
	q.order.Remove(task.fifo)
	task.fifo = nil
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

// candidates visits later entries in the same read-state bucket. The caller
// still has to validate the plans, MVCC and the complete pinned selection.
func (q *fifoPendingQueue) candidates(head *SegmentSQTask, limit int) []*SegmentSQTask {
	if head.bucket == nil {
		return nil
	}
	var matches []*SegmentSQTask
	for next := head.bucket.Next(); next != nil && len(matches) < limit; next = next.Next() {
		matches = append(matches, next.Value.(*SegmentSQTask))
	}
	return matches
}
