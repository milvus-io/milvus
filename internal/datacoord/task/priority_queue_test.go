package task

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

func newPriorityQueueTestTask(t *testing.T, id int64, taskType taskcommon.Type) *MockTask {
	t.Helper()
	task := NewMockTask(t)
	task.EXPECT().GetTaskID().Return(id).Maybe()
	task.EXPECT().GetTaskType().Return(taskType).Maybe()
	return task
}

func TestFIFOQueue_Push(t *testing.T) {
	queue := NewPriorityQueuePolicy()

	// Test adding tasks
	task1 := newPriorityQueueTestTask(t, 1, taskcommon.Index)
	task2 := newPriorityQueueTestTask(t, 2, taskcommon.Compaction)

	queue.Push(task1)
	queue.Push(task2)
	assert.Equal(t, 2, queue.TaskCount())
	assert.Equal(t, 1, queue.TaskCountByType(taskcommon.Index))
	assert.Equal(t, 1, queue.TaskCountByType(taskcommon.Compaction))
	assert.Equal(t, 0, queue.TaskCountByType(taskcommon.Stats))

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
	assert.Equal(t, 1, queue.TaskCountByType(taskcommon.Index))
	assert.Equal(t, 1, queue.TaskCountBy(func(task Task) bool {
		return task.GetTaskID() == 2
	}))
}

func TestFIFOQueue_Pop(t *testing.T) {
	queue := NewPriorityQueuePolicy()

	// Test empty queue
	assert.Nil(t, queue.Pop())

	// Test normal pop operation
	task1 := newPriorityQueueTestTask(t, 1, taskcommon.Index)
	task2 := newPriorityQueueTestTask(t, 2, taskcommon.Index)
	queue.Push(task1)
	queue.Push(task2)

	poppedTask := queue.Pop()
	assert.Equal(t, int64(1), poppedTask.GetTaskID())
	assert.Equal(t, 1, len(queue.TaskIDs()))
	assert.Equal(t, 1, queue.TaskCount())
	assert.Equal(t, 1, queue.TaskCountByType(taskcommon.Index))

	poppedTask = queue.Pop()
	assert.Equal(t, int64(2), poppedTask.GetTaskID())
	assert.Equal(t, 0, len(queue.TaskIDs()))
	assert.Equal(t, 0, queue.TaskCount())
	assert.Equal(t, 0, queue.TaskCountByType(taskcommon.Index))
}

func TestFIFOQueue_Get(t *testing.T) {
	queue := NewPriorityQueuePolicy()

	// Test getting non-existent task
	assert.Nil(t, queue.Get(1))

	// Test getting existing task
	task := newPriorityQueueTestTask(t, 1, taskcommon.Index)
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
	task1 := newPriorityQueueTestTask(t, 1, taskcommon.Index)
	task2 := newPriorityQueueTestTask(t, 2, taskcommon.Compaction)
	task3 := newPriorityQueueTestTask(t, 3, taskcommon.Index)

	queue.Push(task1)
	queue.Push(task2)
	queue.Push(task3)

	queue.Remove(2)
	taskIDs := queue.TaskIDs()
	assert.Equal(t, 2, len(taskIDs))
	assert.Equal(t, 2, queue.TaskCount())
	assert.Equal(t, 2, queue.TaskCountByType(taskcommon.Index))
	assert.Equal(t, 0, queue.TaskCountByType(taskcommon.Compaction))
	assert.Equal(t, int64(1), taskIDs[0])
	assert.Equal(t, int64(3), taskIDs[1])

	// Verify task is actually removed
	assert.Nil(t, queue.Get(2))
	// Removing again is a no-op
	queue.Remove(2)
	assert.Equal(t, 2, queue.TaskCount())
}

func TestFIFOQueue_RemoveMaintainsHeapOrderAndIndex(t *testing.T) {
	queue := NewPriorityQueuePolicy()
	// Insert in reverse order to trigger many heap swaps.
	for id := int64(50); id >= 1; id-- {
		taskType := taskcommon.Index
		if id%2 == 0 {
			taskType = taskcommon.Compaction
		}
		queue.Push(newPriorityQueueTestTask(t, id, taskType))
	}
	assert.Equal(t, 25, queue.TaskCountByType(taskcommon.Index))
	assert.Equal(t, 25, queue.TaskCountByType(taskcommon.Compaction))

	// Remove all even IDs (middle, leaf, and root positions).
	for id := int64(2); id <= 50; id += 2 {
		queue.Remove(id)
	}
	assert.Equal(t, 25, queue.TaskCount())
	assert.Equal(t, 25, queue.TaskCountByType(taskcommon.Index))
	assert.Equal(t, 0, queue.TaskCountByType(taskcommon.Compaction))

	// Pop must still yield remaining odd IDs in strictly ascending order.
	for expected := int64(1); expected <= 49; expected += 2 {
		popped := queue.Pop()
		assert.NotNil(t, popped)
		assert.Equal(t, expected, popped.GetTaskID())
	}
	assert.Nil(t, queue.Pop())
	assert.Equal(t, 0, queue.TaskCountByType(taskcommon.Index))
}

func TestFIFOQueue_RangeFrom(t *testing.T) {
	queue := NewPriorityQueuePolicy()
	assert.Equal(t, 0, queue.RangeFrom(0, 10, func(Task) bool {
		t.Fatal("empty queue should not invoke callback")
		return true
	}))

	for id := int64(1); id <= 10; id++ {
		taskType := taskcommon.Index
		if id > 5 {
			taskType = taskcommon.Compaction
		}
		queue.Push(newPriorityQueueTestTask(t, id, taskType))
	}

	// Budgeted scan across both heaps visits every element without duplicates.
	seen := make(map[int64]int)
	cursor := 0
	for round := 0; round < 4; round++ {
		cursor = queue.RangeFrom(cursor, 3, func(tk Task) bool {
			seen[tk.GetTaskID()]++
			return true
		})
		if cursor == 0 {
			break
		}
	}
	assert.Equal(t, 0, cursor)
	assert.Len(t, seen, 10)
	for id := int64(1); id <= 10; id++ {
		assert.Equal(t, 1, seen[id])
	}

	// RangeIndexesFrom visits only queued index tasks.
	indexSeen := make(map[int64]int)
	indexCursor := 0
	for round := 0; round < 3; round++ {
		indexCursor = queue.RangeIndexesFrom(indexCursor, 2, func(tk Task) bool {
			indexSeen[tk.GetTaskID()]++
			return true
		})
		if indexCursor == 0 {
			break
		}
	}
	assert.Equal(t, 0, indexCursor)
	assert.Len(t, indexSeen, 5)
	for id := int64(1); id <= 5; id++ {
		assert.Equal(t, 1, indexSeen[id])
	}

	// Early stop returns next index after stopping point.
	var stoppedCount int
	next := queue.RangeFrom(2, 5, func(Task) bool {
		stoppedCount++
		return stoppedCount < 2
	})
	assert.Equal(t, 2, stoppedCount)
	assert.Equal(t, 4, next)

	// Out-of-range cursor wraps safely to 0.
	var wrappedCount int
	next = queue.RangeFrom(999, 4, func(Task) bool {
		wrappedCount++
		return true
	})
	assert.Equal(t, 4, wrappedCount)
	assert.Equal(t, 4, next)

	// Callback runs after releasing pqp.lock, so re-entrant queue mutations must not deadlock.
	reentrantVisited := 0
	next = queue.RangeFrom(0, 3, func(tk Task) bool {
		reentrantVisited++
		queue.Remove(tk.GetTaskID())
		return true
	})
	assert.Equal(t, 3, reentrantVisited)
	assert.Equal(t, 3, next)
	assert.Equal(t, 7, queue.TaskCount())

	// Budget exceeding rangeFromStackCap falls back to slice allocation without losing items.
	largeQueue := NewPriorityQueuePolicy()
	const largeCount = rangeFromStackCap + 64
	for id := int64(1); id <= largeCount; id++ {
		largeQueue.Push(newPriorityQueueTestTask(t, id, taskcommon.Index))
	}
	largeSeen := make(map[int64]int, largeCount)
	next = largeQueue.RangeFrom(0, largeCount, func(tk Task) bool {
		largeSeen[tk.GetTaskID()]++
		return true
	})
	assert.Equal(t, 0, next)
	assert.Len(t, largeSeen, largeCount)
}

func TestFIFOQueue_RangeFromMaxIntBudgetNoOverflowOrLockLeak(t *testing.T) {
	queue := NewPriorityQueuePolicy()
	queue.Push(newPriorityQueueTestTask(t, 1, taskcommon.Index))
	queue.Push(newPriorityQueueTestTask(t, 2, taskcommon.Index))

	var visited []int64
	next := queue.RangeFrom(1, math.MaxInt, func(tk Task) bool {
		visited = append(visited, tk.GetTaskID())
		return true
	})
	assert.Equal(t, []int64{2}, visited)
	assert.Equal(t, 0, next)

	// Immediate write operations must succeed without deadlocking (no leaked RLock).
	queue.Push(newPriorityQueueTestTask(t, 3, taskcommon.Index))
	queue.Remove(2)
	popped := queue.Pop()
	assert.NotNil(t, popped)
	assert.Equal(t, int64(1), popped.GetTaskID())
	assert.Equal(t, 1, queue.TaskCount())
}

func TestFIFOQueue_PopDoesNotCallGetTaskID(t *testing.T) {
	queue := NewPriorityQueuePolicy()
	strictTask := NewMockTask(t)
	strictTask.EXPECT().GetTaskID().Return(int64(42)).Once()
	strictTask.EXPECT().GetTaskType().Return(taskcommon.Index).Once()

	queue.Push(strictTask)
	popped := queue.Pop()
	assert.Same(t, strictTask, popped)
}

func TestFIFOQueue_TaskIDs(t *testing.T) {
	queue := NewPriorityQueuePolicy()

	// Test empty queue
	assert.Equal(t, 0, len(queue.TaskIDs()))

	// Test queue with tasks
	task1 := newPriorityQueueTestTask(t, 1, taskcommon.Index)
	task2 := newPriorityQueueTestTask(t, 2, taskcommon.Index)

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
	assert.EqualValues(t, 2, q.PopNonIndex().GetTaskID())
	assert.EqualValues(t, 6, q.PopNonIndex().GetTaskID())
	assert.Nil(t, q.PopNonIndex())
	assert.EqualValues(t, 3, q.Pop().GetTaskID())
	assert.EqualValues(t, 7, q.Pop().GetTaskID())
	assert.Nil(t, q.Pop())
}

func BenchmarkPriorityQueueRangeFrom(b *testing.B) {
	queue := NewPriorityQueuePolicy()
	for id := int64(1); id <= 2048; id++ {
		queue.Push(&stressSyncTask{id: id, taskType: taskcommon.Index})
	}
	cursor := 0
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cursor = queue.RangeFrom(cursor, localFallbackScanBudget, func(Task) bool {
			return true
		})
	}
}
