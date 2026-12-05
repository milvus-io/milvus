package qnview

import (
	"sync"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

var (
	_ viewquery.SearchSegmentTask  = (*QNSearchSegmentTask)(nil)
	_ viewquery.SearchSegmentTasks = (*QNSearchSegmentTasks)(nil)
)

type QNSearchSegmentTask struct {
	Options *viewpb.SearchExecutionOptions
	Handle  SealedSegmentHandle
	Request *internalpb.SearchRequest
	MVCC    *viewpb.QueryPlanMVCC
}

type QNSearchSegmentTasks struct {
	partitions     []*viewpb.QueryViewOfPartition
	localSelection *viewpb.SegmentSelection
	tasks          []QNSearchSegmentTask
	once           sync.Once
}

func NewQNSearchSegmentTasks(tasks []QNSearchSegmentTask) *QNSearchSegmentTasks {
	return &QNSearchSegmentTasks{
		tasks: append([]QNSearchSegmentTask(nil), tasks...),
	}
}

func (t *QNSearchSegmentTasks) Tasks() []viewquery.SearchSegmentTask {
	out := make([]viewquery.SearchSegmentTask, 0, len(t.tasks))
	for i := range t.tasks {
		out = append(out, &t.tasks[i])
	}
	return out
}

// PrunedSegmentIDs reports only local exclusions within the partition- and plan-scoped view.
func (t *QNSearchSegmentTasks) PrunedSegmentIDs() []int64 {
	switch t.localSelection.GetMode() {
	case viewpb.SegmentSelection_All:
		return nil
	case viewpb.SegmentSelection_Exclude:
		return t.localSelection.GetSegmentIds()
	}
	keep := qviews.SegmentSelector(t.localSelection)
	var pruned []int64
	for _, partition := range t.partitions {
		for _, id := range partition.GetSegmentIds() {
			if !keep(id) {
				pruned = append(pruned, id)
			}
		}
	}
	return pruned
}

func (t *QNSearchSegmentTasks) Release() {
	t.once.Do(func() {
		for i := range t.tasks {
			t.tasks[i].Handle.Release()
		}
	})
}
