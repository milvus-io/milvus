package task

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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

func assertPriorityQueueInvariants(t *testing.T, queue *priorityQueuePolicy) {
	t.Helper()
	queue.lock.RLock()
	defer queue.lock.RUnlock()

	require.Equal(t, len(queue.other)+len(queue.indexes), len(queue.tasks))
	checkHeap := func(h taskHeap) {
		for i, item := range h {
			require.NotNil(t, item)
			require.Equal(t, i, item.pos)
			require.Equal(t, item.GetTaskID(), item.cachedID)
			mapped, ok := queue.tasks[item.cachedID]
			require.True(t, ok)
			require.Same(t, item, mapped)
			if i > 0 {
				parent := (i - 1) / 2
				require.LessOrEqual(t, h[parent].cachedID, item.cachedID)
			}
		}
	}
	checkHeap(queue.other)
	checkHeap(queue.indexes)
}

func TestPriorityQueuePolicy_RemoveHeapInvariantsAndPopClearsTail(t *testing.T) {
	queue := NewPriorityQueuePolicy()
	const total = 64

	// Push in scrambled order mixing Index and Compaction tasks so both heaps exercise Swap pos updates.
	for i := int64(total); i >= 1; i-- {
		id := (i*37)%total + 1
		tk := NewMockTask(t)
		tk.EXPECT().GetTaskID().Return(id).Maybe()
		if id%2 == 0 {
			tk.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
		} else {
			tk.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
		}
		queue.Push(tk)
	}
	assertPriorityQueueInvariants(t, queue)
	require.Equal(t, total, queue.TaskCount())

	// Remove root, middle, last, duplicate, and non-existent IDs across both heaps.
	removedSet := map[int64]struct{}{1: {}, 17: {}, 32: {}, 48: {}, 64: {}}
	for id := range removedSet {
		queue.Remove(id)
		assertPriorityQueueInvariants(t, queue)
		require.Nil(t, queue.Get(id))
	}
	queue.Remove(1)    // already removed
	queue.Remove(9999) // non-existent
	assertPriorityQueueInvariants(t, queue)

	// Pop remaining tasks and verify strictly ascending TaskID order.
	var prev int64
	popped := 0
	for {
		tk := queue.Pop()
		if tk == nil {
			break
		}
		id := tk.GetTaskID()
		_, wasRemoved := removedSet[id]
		require.False(t, wasRemoved)
		require.Greater(t, id, prev)
		prev = id
		popped++
		assertPriorityQueueInvariants(t, queue)
	}
	require.Equal(t, total-len(removedSet), popped)

	// Verify backing array tail slots are nil after Pop (no GC retention).
	for _, h := range []taskHeap{queue.other, queue.indexes} {
		fullSlice := h[:cap(h)]
		for i := len(h); i < len(fullSlice); i++ {
			require.Nil(t, fullSlice[i], "popped backing array slot %d must be nil", i)
		}
	}
}

func TestPriorityQueuePolicy_ConcurrentRace(t *testing.T) {
	queue := NewPriorityQueuePolicy()
	tasks := make([]Task, 128)
	for i := range tasks {
		tk := NewMockTask(t)
		tk.EXPECT().GetTaskID().Return(int64(i + 1)).Maybe()
		if i%2 == 0 {
			tk.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
		} else {
			tk.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
		}
		tasks[i] = tk
	}

	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		for _, tk := range tasks {
			queue.Push(tk)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 1; i <= len(tasks); i += 2 {
			queue.Remove(int64(i))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < len(tasks); i++ {
			_ = queue.Pop()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 1; i <= len(tasks); i++ {
			_ = queue.Get(int64(i))
			_ = queue.TaskCount()
			_ = queue.TaskIDs()
			_ = queue.TaskCountBy(func(tk Task) bool { return tk.GetTaskID()%2 == 0 })
		}
	}()
	wg.Wait()
	assertPriorityQueueInvariants(t, queue)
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
