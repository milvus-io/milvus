package sqscheduler

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSQSchedulerGroupedPendingQueue(t *testing.T) {
	q := newHandlePendingQueue()
	peek := func(gpu bool) *stageTask {
		task, _ := q.peek(gpu)
		return task
	}
	stage := func(rank, order uint64, n int, gpu bool) *stageRequest {
		r := newStageRequest(t.Context(), "search", n)
		r.rank, r.sequence, r.gpu = rank, order, gpu
		r.owner = &SQHandle{}
		q.push(r)
		return r
	}

	require.Nil(t, peek(true))
	stage(1, 1, 0, false)
	b := stage(2, 2, 1, false)
	bulk := stage(1, 3, 3000, true)
	a := stage(1, 4, 1, false)
	require.Equal(t, 3002, q.len())
	require.Equal(t, 1, q.resources[1].waiting.Len())
	require.Equal(t, 2, q.resources[0].waiting.Len())
	require.Same(t, a.entries[0], peek(false))
	head := peek(true)
	require.Same(t, bulk.entries[0], head)
	// Cancel a pending occurrence out of order, then drain the stage.
	require.True(t, q.remove(bulk.entries[1]))
	require.False(t, q.remove(bulk.entries[1]))
	for i, task := range bulk.entries {
		if i == 1 {
			continue
		}
		require.Same(t, task, peek(true))
		require.True(t, q.remove(task))
	}
	require.Same(t, a.entries[0], peek(true))
	b.rank = 1
	q.resources[0].waiting.Fix(b.owner.lanes[0].index)
	require.Same(t, b.entries[0], peek(true))
	q.remove(b.entries[0])
	q.remove(a.entries[0])
	require.Empty(t, q.nqMergeIndex)
	require.Zero(t, q.len())
	require.Nil(t, peek(true))
}

func TestDispatchReasonRequiresEligibleStartedWork(t *testing.T) {
	q := newHandlePendingQueue()
	gpu := newStageRequest(t.Context(), "search", 1)
	gpu.owner, gpu.gpu = &SQHandle{started: true}, true
	q.push(gpu)
	cpu := newStageRequest(t.Context(), "query", 1)
	cpu.owner = &SQHandle{}
	q.push(cpu)
	q.resources[0].bypasses = paramtable.Get().QueryViewCfg.SchedulerStartedBurst.GetAsInt()

	head, reason := q.peek(false)
	require.Same(t, cpu.entries[0], head)
	require.Equal(t, "waiting_only", reason)
	head, reason = q.peek(true)
	require.Same(t, cpu.entries[0], head)
	require.Equal(t, "waiting_forced", reason)
}

// Compare every dispatch to a flat queue of logical tasks. Its stable scan
// uses only handle priority and eligibility, independently of heap positions.
func TestSQSchedulerGroupedQueueMatchesIndividualTasks(t *testing.T) {
	q := newHandlePendingQueue()
	var flat []*stageTask
	var stages []*stageRequest
	for i, rank := range []uint64{3, 1, 2, 1, 4, 3, 2, 1} {
		r := newStageRequest(t.Context(), "stage", 1+i)
		r.gpu, r.rank, r.sequence = i%2 == 0, rank, uint64(i+1)
		r.owner = &SQHandle{}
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
			if best == -1 || r.rank < flat[best].request.rank {
				best = i
			}
		}
		require.Equal(t, len(flat), q.len())
		task, _ := q.peek(gpuAvailable)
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
