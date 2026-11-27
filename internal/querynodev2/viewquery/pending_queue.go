package viewquery

import (
	"container/list"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// SegmentSQTask represents one occurrence of a pinned segment in a request.
// Distinct callers can therefore cancel their entries independently. A zero
// read identity denotes work that cannot participate in search batching.
type SegmentSQTask struct {
	request *sqRequest
	index   int
	readID  qnview.SegmentReadIdentity
	fifo    *list.Element
	bucket  *list.Element
}

// pendingQueue defines the policy boundary. Implementations choose the next
// primary and maintain a separate lookup for compatible search followers.
type pendingQueue interface {
	pushBatch([]*SegmentSQTask) error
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
	bySegment map[qnview.SegmentReadIdentity]*list.List
}

func (q *fifoPendingQueue) pushBatch(batch []*SegmentSQTask) error {
	limit := paramtable.Get().QueryNodeCfg.MaxUnsolvedQueueSize.GetAsInt()
	// Match legacy unlimited mode. A batch entering below the watermark can
	// cross it, so even a single wide request can make progress.
	if len(batch) != 0 && limit > 0 && q.order.Len() >= limit {
		return merr.WrapErrTooManyRequests(int32(limit), "limit by queryNode.scheduler.unsolvedQueueSize")
	}
	q.push(batch)
	return nil
}

func (q *fifoPendingQueue) len() int { return q.order.Len() }

func (q *fifoPendingQueue) push(batch []*SegmentSQTask) {
	for _, task := range batch {
		task.fifo = q.order.PushBack(task)
		if task.readID == (qnview.SegmentReadIdentity{}) {
			continue
		}
		if q.bySegment == nil {
			q.bySegment = make(map[qnview.SegmentReadIdentity]*list.List)
		}
		bucket := q.bySegment[task.readID]
		if bucket == nil {
			bucket = list.New()
			q.bySegment[task.readID] = bucket
		}
		task.bucket = bucket.PushBack(task)
	}
}

func (q *fifoPendingQueue) peek() *SegmentSQTask {
	if first := q.order.Front(); first != nil {
		return first.Value.(*SegmentSQTask)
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
		bucket := q.bySegment[task.readID]
		bucket.Remove(task.bucket)
		task.bucket = nil
		if bucket.Len() == 0 {
			delete(q.bySegment, task.readID)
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
