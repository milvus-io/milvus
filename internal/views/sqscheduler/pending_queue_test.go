package sqscheduler

import (
	"math/rand"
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

	require.Nil(t, q.peek(true, true))
	stage(1, 0, false)
	b := stage(3, 1, false)
	bulk := stage(1, 3000, true)
	a := stage(2, 1, false)
	require.Equal(t, 3002, q.len())
	require.Equal(t, 1, q.wideGPU.Len())
	require.Equal(t, 2, q.wideCPU.Len())
	require.Same(t, a.entries[0], q.peek(false, true))
	head := q.peek(true, true)
	require.Same(t, bulk.entries[0], head)
	// Cancel a pending occurrence out of order, then drain the stage.
	require.True(t, q.remove(bulk.entries[1]))
	require.False(t, q.remove(bulk.entries[1]))
	for i, task := range bulk.entries {
		if i == 1 {
			continue
		}
		require.Same(t, task, q.peek(true, true))
		require.True(t, q.remove(task))
	}
	require.Same(t, a.entries[0], q.peek(true, true))
	q.remove(a.entries[0])
	require.Same(t, b.entries[0], q.peek(true, true))
	q.remove(b.entries[0])
	require.Empty(t, q.nqMergeIndex)
	require.Zero(t, q.len())
	require.Nil(t, q.peek(true, true))
}

// Compare every dispatch to a flat queue of logical tasks. Its stable scan
// uses only handle priority and eligibility, independently of heap positions.
func TestSQSchedulerGroupedQueueMatchesIndividualTasks(t *testing.T) {
	q := newHandlePendingQueue()
	rng := rand.New(rand.NewSource(57356))
	var flat []*stageTask
	for _, rank := range rng.Perm(24) {
		h := &SQHandle{rank: uint64(rank), narrow: rank%2 == 0}
		for _, gpu := range []bool{true, false, true, false} {
			r := newStageRequest(t.Context(), "stage", 1+rng.Intn(10))
			r.gpu, r.owner = gpu, h
			q.push(r)
			flat = append(flat, r.entries...)
		}
	}

	// Find the FIFO head across all eligible tasks, then allow a single
	// exception for the oldest narrow request when the policy permits it.
	before := func(a, b *stageRequest) bool {
		if a.owner == b.owner {
			return !a.gpu && b.gpu
		}
		return a.owner.rank < b.owner.rank
	}
	for step := 0; len(flat) > 0; step++ {
		if len(flat) > 1 && step%4 == 0 {
			i := 1 + rng.Intn(len(flat)-1)
			require.True(t, q.remove(flat[i]))
			flat = slices.Delete(flat, i, i+1)
		}
		gpuAvailable := step%3 == 0
		best, narrow := -1, -1
		for i, task := range flat {
			r := task.request
			if r.gpu && !gpuAvailable {
				continue
			}
			if best == -1 || before(r, flat[best].request) {
				best = i
			}
			if r.owner.narrow && (narrow == -1 || before(r, flat[narrow].request)) {
				narrow = i
			}
		}
		allowYield := step%2 == 0
		if narrow >= 0 && allowYield && flat[best].request.owner.started {
			best = narrow
		}
		require.Equal(t, len(flat), q.len())
		task := q.peek(gpuAvailable, allowYield)
		if best == -1 {
			require.Nil(t, task)
			continue
		}
		require.Same(t, flat[best], task, "dispatch at step %d", step)
		require.True(t, q.remove(task))
		flat = slices.Delete(flat, best, best+1)
		task.request.owner.started = true
	}
	require.Zero(t, q.len())
	require.Zero(t, q.wideCPU.Len())
	require.Zero(t, q.wideGPU.Len())
	require.Zero(t, q.narrowCPU.Len())
	require.Zero(t, q.narrowGPU.Len())
}
