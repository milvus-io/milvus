package sqscheduler

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSQSchedulerGroupedPendingQueue(t *testing.T) {
	q := newHandlePendingQueue()
	stage := func(rank, order uint64, n int, gpu bool) *stageRequest {
		r := newStageRequest(t.Context(), "search", n)
		r.rank, r.sequence, r.gpu = rank, order, gpu
		for i, entry := range r.entries {
			entry.identity = i
		}
		q.push(r)
		return r
	}

	require.Nil(t, q.peek(true))
	stage(1, 1, 0, false)
	b := stage(2, 2, 1, false)
	bulk := stage(1, 3, 3000, true)
	a := stage(1, 4, 1, false)
	require.Equal(t, 3002, q.len())
	require.Equal(t, 1, q.gpu.Len())
	require.Equal(t, 2, q.cpu.Len())
	require.Same(t, a.entries[0], q.peek(false))
	head := q.peek(true)
	require.Same(t, bulk.entries[0], head)
	// The primary can arrive later than a compatible follower.
	require.Equal(t, []*stageTask{b.entries[0], a.entries[0]}, q.candidates(head, 2))
	require.Equal(t, []*stageTask{b.entries[0]}, q.candidates(head, 1))
	require.Empty(t, q.candidates(&stageTask{}, 4))
	// A previously frozen search in the bucket cannot consume the probe limit.
	b.group = &executionGroup{}
	require.Equal(t, []*stageTask{a.entries[0]}, q.candidates(head, 1))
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
	b.rank = 1
	q.refresh(b)
	require.Same(t, b.entries[0], q.peek(true))
	q.remove(b.entries[0])
	q.remove(a.entries[0])
	require.Empty(t, q.bySegment)
	require.Zero(t, q.len())
	require.Nil(t, q.peek(true))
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
		q.push(r)
		stages = append(stages, r)
		flat = append(flat, r.entries...)
	}

	for step := 0; len(flat) > 0; step++ {
		switch step {
		case 1: // A merged batch prepares while other work can use its slots.
			stages[3].group = &executionGroup{physicalStage: physicalStage{prepare: func(context.Context) error { return nil }}}
			q.refresh(stages[3])
		case 3: // Remove a pending segment out of order.
			task := stages[4].entries[3]
			require.True(t, q.remove(task))
			flat = slices.DeleteFunc(flat, func(x *stageTask) bool { return x == task })
		case 5:
			stages[3].group.prepare = nil
			q.refresh(stages[3])
		}
		gpuAvailable := step%3 == 0
		best := -1
		for i, task := range flat {
			r := task.request
			if (r.gpu && !gpuAvailable) || (r.group != nil && r.group.prepare != nil) {
				continue
			}
			if best == -1 || r.rank < flat[best].request.rank {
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
