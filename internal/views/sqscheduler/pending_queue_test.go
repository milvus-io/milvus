package sqscheduler

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSQSchedulerGroupedPendingQueue(t *testing.T) {
	q := newHandlePendingQueue()
	stage := func(rank uint64, n int, gpu bool) *stageRequest {
		r := newStageRequest(t.Context(), "search", n)
		r.owner, r.gpu = &SQHandle{rank: rank}, gpu
		q.push(r)
		return r
	}

	require.Nil(t, q.peek(true))
	stage(1, 0, false)
	b := stage(3, 1, false)
	bulk := stage(1, 3000, true)
	a := stage(2, 1, false)
	require.Equal(t, 3002, q.len())
	require.Equal(t, 1, q.gpu.Len())
	require.Equal(t, 2, q.cpu.Len())
	require.Same(t, a.entries[0], q.peek(false))
	head := q.peek(true)
	require.Same(t, bulk.entries[0], head)
	// Cancel a pending occurrence out of order, then drain the stage.
	require.True(t, q.remove(bulk.entries[1]))
	require.False(t, q.remove(bulk.entries[1]))
	for i, task := range bulk.entries {
		if i == 1 {
			continue
		}
		require.Same(t, task, q.peek(true))
		require.True(t, q.remove(task))
	}
	require.Same(t, a.entries[0], q.peek(true))
	q.remove(a.entries[0])
	require.Same(t, b.entries[0], q.peek(true))
	q.remove(b.entries[0])
	require.Empty(t, q.nqMergeIndex)
	require.Zero(t, q.len())
	require.Nil(t, q.peek(true))
}

// Compare every dispatch to a flat queue of logical tasks. Its stable scan
// uses only handle priority and eligibility, independently of heap positions.
func TestSQSchedulerGroupedQueueMatchesIndividualTasks(t *testing.T) {
	q := newHandlePendingQueue()
	owners := map[uint64]*SQHandle{}
	var flat []*stageTask
	var stages []*stageRequest
	for i, rank := range []uint64{3, 1, 2, 1, 4, 3, 2, 1} {
		r := newStageRequest(t.Context(), "stage", 1+i)
		if owners[rank] == nil {
			owners[rank] = &SQHandle{rank: rank}
		}
		r.gpu, r.owner = i%2 == 0, owners[rank]
		q.push(r)
		stages = append(stages, r)
		flat = append(flat, r.entries...)
	}

	for step := 0; len(flat) > 0; step++ {
		if step == 3 { // Remove a pending segment out of order.
			task := stages[4].entries[3]
			require.True(t, q.remove(task))
			flat = slices.DeleteFunc(flat, func(x *stageTask) bool { return x == task })
		}
		gpuAvailable := step%3 == 0
		best := -1
		for i, task := range flat {
			r := task.request
			if r.gpu && !gpuAvailable {
				continue
			}
			if best == -1 || r.owner.rank < flat[best].request.owner.rank || (r.owner == flat[best].request.owner && !r.gpu && flat[best].request.gpu) {
				best = i
			}
		}
		require.Equal(t, len(flat), q.len())
		task := q.peek(gpuAvailable)
		if best == -1 {
			require.Nil(t, task)
			continue
		}
		require.Same(t, flat[best], task, "dispatch at step %d", step)
		require.True(t, q.remove(task))
		flat = slices.Delete(flat, best, best+1)
	}
	require.Zero(t, q.len())
}
