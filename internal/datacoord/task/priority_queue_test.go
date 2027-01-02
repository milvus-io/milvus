package task

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

func TestFIFOQueue_Push(t *testing.T) {
	queue := NewPriorityQueuePolicy()

	// Test adding tasks
	task1 := NewMockTask(t)
	task1.EXPECT().GetTaskType().Return("test").Maybe()
	task1.EXPECT().GetTaskID().Return(int64(1))
	task2 := NewMockTask(t)
	task2.EXPECT().GetTaskType().Return("test").Maybe()
	task2.EXPECT().GetTaskID().Return(int64(2))

	queue.Push(task1)
	queue.Push(task2)
	assert.Equal(t, 2, queue.TaskCount())

	// Verify task ID list
	taskIDs := queue.TaskIDs()
	assert.Equal(t, 2, len(taskIDs))
	assert.Equal(t, int64(1), taskIDs[0])
	assert.Equal(t, int64(2), taskIDs[1])

	// Test adding task with duplicate ID
	queue.Push(task1)
	taskIDs = queue.TaskIDs()
	assert.Equal(t, 2, len(taskIDs))
	assert.Equal(t, 2, queue.TaskCount())
	assert.Equal(t, 1, queue.TaskCountBy(func(task Task) bool {
		return task.GetTaskID() == 2
	}))
}

func TestFIFOQueue_Pop(t *testing.T) {
	queue := NewPriorityQueuePolicy()

	// Test empty queue
	assert.Nil(t, queue.Pop())

	// Test normal pop operation
	task1 := NewMockTask(t)
	task1.EXPECT().GetTaskType().Return("test").Maybe()
	task1.EXPECT().GetTaskID().Return(int64(1))
	task2 := NewMockTask(t)
	task2.EXPECT().GetTaskType().Return("test").Maybe()
	task2.EXPECT().GetTaskID().Return(int64(2))
	queue.Push(task1)
	queue.Push(task2)

	poppedTask := queue.Pop()
	assert.Equal(t, int64(1), poppedTask.GetTaskID())
	assert.Equal(t, 1, len(queue.TaskIDs()))
	assert.Equal(t, 1, queue.TaskCount())

	poppedTask = queue.Pop()
	assert.Equal(t, int64(2), poppedTask.GetTaskID())
	assert.Equal(t, 0, len(queue.TaskIDs()))
	assert.Equal(t, 0, queue.TaskCount())
}

func TestFIFOQueue_Get(t *testing.T) {
	queue := NewPriorityQueuePolicy()

	// Test getting non-existent task
	assert.Nil(t, queue.Get(1))

	// Test getting existing task
	task := NewMockTask(t)
	task.EXPECT().GetTaskType().Return("test").Maybe()
	task.EXPECT().GetTaskID().Return(int64(1))
	queue.Push(task)

	retrievedTask := queue.Get(1)
	assert.Equal(t, int64(1), retrievedTask.GetTaskID())
}

func TestFIFOQueue_Remove(t *testing.T) {
	queue := NewPriorityQueuePolicy()

	// Test removing non-existent task
	queue.Remove(1)
	assert.Equal(t, 0, len(queue.TaskIDs()))

	// Test removing existing task
	task1 := NewMockTask(t)
	task1.EXPECT().GetTaskType().Return("test").Maybe()
	task1.EXPECT().GetTaskID().Return(int64(1))
	task2 := NewMockTask(t)
	task2.EXPECT().GetTaskType().Return("test").Maybe()
	task2.EXPECT().GetTaskID().Return(int64(2))
	task3 := NewMockTask(t)
	task3.EXPECT().GetTaskType().Return("test").Maybe()
	task3.EXPECT().GetTaskID().Return(int64(3))

	queue.Push(task1)
	queue.Push(task2)
	queue.Push(task3)

	queue.Remove(2)
	taskIDs := queue.TaskIDs()
	assert.Equal(t, 2, len(taskIDs))
	assert.Equal(t, 2, queue.TaskCount())
	assert.Equal(t, int64(1), taskIDs[0])
	assert.Equal(t, int64(3), taskIDs[1])

	// Verify task is actually removed
	assert.Nil(t, queue.Get(2))
}

func TestFIFOQueue_TaskIDs(t *testing.T) {
	queue := NewPriorityQueuePolicy()

	// Test empty queue
	assert.Equal(t, 0, len(queue.TaskIDs()))

	// Test queue with tasks
	task1 := NewMockTask(t)
	task1.EXPECT().GetTaskType().Return("test").Maybe()
	task1.EXPECT().GetTaskID().Return(int64(1))
	task2 := NewMockTask(t)
	task2.EXPECT().GetTaskType().Return("test").Maybe()
	task2.EXPECT().GetTaskID().Return(int64(2))

	queue.Push(task1)
	queue.Push(task2)

	taskIDs := queue.TaskIDs()
	assert.Equal(t, 2, len(taskIDs))
	assert.Equal(t, int64(1), taskIDs[0])
	assert.Equal(t, int64(2), taskIDs[1])
}

func TestPriorityQueueMixedOrder(t *testing.T) {
	q := NewPriorityQueuePolicy()
	for _, id := range []int64{7, 3, 1, 6, 4, 5, 2} {
		task := newBuild(id)
		if id%2 == 0 {
			task.kind = "other"
		}
		q.Push(task)
	}
	q.Remove(5)
	q.Remove(4)
	assert.EqualValues(t, 1, q.Pop().GetTaskID())
	assert.EqualValues(t, 2, q.PopFiltered(true, false).GetTaskID())
	assert.EqualValues(t, 6, q.PopFiltered(true, false).GetTaskID())
	assert.Nil(t, q.PopFiltered(true, false))
	assert.EqualValues(t, 3, q.Pop().GetTaskID())
	assert.EqualValues(t, 7, q.Pop().GetTaskID())
	assert.Nil(t, q.Pop())
}

func TestPriorityQueueThreeHeapsAndLocalCandidates(t *testing.T) {
	q := NewPriorityQueuePolicy()
	mk := func(id int64, kind taskcommon.Type) *admissionTask {
		t := newBuild(id)
		t.kind = kind
		return t
	}
	q.Push(mk(10, taskcommon.Index))
	q.Push(mk(2, taskcommon.Stats))
	q.Push(mk(5, taskcommon.Compaction))
	q.Push(mk(1, taskcommon.Index))
	q.Push(mk(8, taskcommon.Stats))
	q.Push(mk(3, taskcommon.Import))

	total, indexes, stats := q.Counts()
	assert.Equal(t, 6, total)
	assert.Equal(t, 2, indexes)
	assert.Equal(t, 2, stats)
	assert.Equal(t, 2, q.TaskCountByType(taskcommon.Index))
	assert.Equal(t, 2, q.TaskCountByType(taskcommon.Stats))
	assert.Equal(t, 1, q.TaskCountByType(taskcommon.Compaction))
	assert.Equal(t, 1, q.TaskCountByType(taskcommon.Import))

	// Skip both Index and Stats: only other heap tasks come out in ID order.
	assert.EqualValues(t, 3, q.PopFiltered(true, true).GetTaskID())
	// Skip only Stats: Index(1) beats Compaction(5).
	assert.EqualValues(t, 1, q.PopFiltered(false, true).GetTaskID())
	// Skip only Index: Stats(2) beats Compaction(5).
	assert.EqualValues(t, 2, q.PopFiltered(true, false).GetTaskID())
	// Unfiltered: Compaction(5), then Stats(8), then Index(10).
	assert.EqualValues(t, 5, q.Pop().GetTaskID())
	assert.EqualValues(t, 8, q.Pop().GetTaskID())
	assert.EqualValues(t, 10, q.Pop().GetTaskID())
	assert.Nil(t, q.Pop())

	// LocalCandidates rotates through stats heap in bounded 128-task windows.
	for id := int64(1); id <= 300; id++ {
		q.Push(mk(id, taskcommon.Stats))
	}
	q.Push(mk(1000, taskcommon.Compaction))
	firstWindow := q.LocalCandidates(false, true, false)
	assert.Len(t, firstWindow, 128)
	secondWindow := q.LocalCandidates(false, true, false)
	assert.Len(t, secondWindow, 128)
	thirdWindow := q.LocalCandidates(false, true, false)
	assert.Len(t, thirdWindow, 44)
	// When workerBlocked is also set, other heap is included alongside the stats window.
	withWorker := q.LocalCandidates(false, true, true)
	assert.Len(t, withWorker, 129)
}
