package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v2/metrics"
	"github.com/milvus-io/milvus/pkg/v2/util/conc"
	"github.com/milvus-io/milvus/pkg/v2/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

func setQueueWait(t *testing.T, ratio, limit string) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	paramtable.Get().Save(cfg.MaxQueueWaitRatio.Key, ratio)
	paramtable.Get().Save(cfg.MaxQueueWait.Key, limit)
	t.Cleanup(func() {
		paramtable.Get().Reset(cfg.MaxQueueWaitRatio.Key)
		paramtable.Get().Reset(cfg.MaxQueueWait.Key)
	})
}

func taskWithTimeout(t *testing.T, now time.Time, timeout time.Duration) Task {
	ctx := context.Background()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, now.Add(timeout))
		t.Cleanup(cancel)
	}
	return newMockTask(mockTaskConfig{ctx: ctx, executeCost: time.Millisecond})
}

func TestMaxQueueWait(t *testing.T) {
	now := time.Now()

	// By default, a task may spend 15% of its remaining time in the queue.
	paramtable.Init()
	assert.Equal(t, 300*time.Millisecond, maxQueueWait(taskWithTimeout(t, now, 2*time.Second), now))

	setQueueWait(t, "0", "1s")
	assert.Zero(t, maxQueueWait(taskWithTimeout(t, now, 2*time.Second), now))

	setQueueWait(t, "0.1", "1s")
	// A tenth of the time the task has left ...
	assert.Equal(t, 200*time.Millisecond, maxQueueWait(taskWithTimeout(t, now, 2*time.Second), now))
	// ... at most maxQueueWait ...
	assert.Equal(t, time.Second, maxQueueWait(taskWithTimeout(t, now, time.Minute), now))
	// ... which is also what a task without a deadline gets.
	assert.Equal(t, time.Second, maxQueueWait(taskWithTimeout(t, now, 0), now))
	// A task that is already late keeps a limit, zero would lift it.
	assert.Positive(t, maxQueueWait(taskWithTimeout(t, now, time.Second), now.Add(2*time.Second)))
}

// An admitted task is dropped when it leaves the queue only once it has waited
// admittedWaitFactor times its limit; one that waited past its limit but not
// that long still runs.
func TestSchedulerFailsTaskThatWaitedPastBackstop(t *testing.T) {
	setQueueWait(t, "0.1", "1s")
	now := time.Now()
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s.Stop()

	add := func(task Task, at time.Time) {
		errCh := make(chan error, 1)
		s.handleAddRegularTaskRequest(addTaskReq{task: task, err: errCh}, 0, at)
		require.NoError(t, <-errCh)
	}
	// May wait 200ms, is dropped after 800ms and has waited 900ms.
	late := taskWithTimeout(t, now.Add(-900*time.Millisecond), 2*time.Second)
	add(late, now.Add(-900*time.Millisecond))
	// May wait 200ms and has waited 300ms: past its limit, but it was let in.
	inTime := taskWithTimeout(t, now.Add(-300*time.Millisecond), 2*time.Second)
	add(inTime, now.Add(-300*time.Millisecond))
	require.EqualValues(t, 2, s.GetWaitingTaskTotal())

	next, _, execChan := s.setupExecListener(nil, now, s.policy, &s.regularCounter, &s.head, s.execChan)

	require.True(t, next.valid())
	assert.Same(t, inTime, next.Task)
	assert.NotNil(t, execChan)
	assert.ErrorIs(t, late.Wait(), merr.ErrServiceTooManyRequests)
	// The failed task no longer counts as waiting, the next one does until
	// it is handed to a worker.
	assert.EqualValues(t, 1, s.GetWaitingTaskTotal())
}

func TestSchedulerKeepsWaitingTaskWithoutLimit(t *testing.T) {
	setQueueWait(t, "0", "1s")
	now := time.Now()
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s.Stop()

	task := taskWithTimeout(t, now.Add(-time.Minute), time.Hour)
	errCh := make(chan error, 1)
	s.handleAddRegularTaskRequest(addTaskReq{task: task, err: errCh}, 0, now.Add(-time.Minute))
	require.NoError(t, <-errCh)

	next, _, _ := s.setupExecListener(nil, now, s.policy, &s.regularCounter, &s.head, s.execChan)
	require.True(t, next.valid())
	assert.Same(t, task, next.Task)
}

// add queues task at the time at, as the schedule loop does.
func addAt(s *scheduler, task Task, at time.Time) error {
	errCh := make(chan error, 1)
	s.handleAddRegularTaskRequest(addTaskReq{task: task, err: errCh}, 0, at)
	return <-errCh
}

// A task is refused when it is queued if the task that leaves the queue next
// has already waited for more than half of what the new task may wait.
func TestSchedulerRefusesTaskBehindHeadThatWaitedLong(t *testing.T) {
	setQueueWait(t, "0.1", "1s")
	now := time.Now()
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s.Stop()

	// Nothing waits: let in.
	require.NoError(t, addAt(s, taskWithTimeout(t, now, 2*time.Second), now))
	// The schedule loop takes it from the policy and holds it for a worker.
	head, _, _ := s.setupExecListener(nil, now, s.policy, &s.regularCounter, &s.head, s.execChan)
	require.True(t, head.valid())

	// The head has waited 80ms; a task with 2s left may wait 200ms: let in.
	at := now.Add(80 * time.Millisecond)
	require.NoError(t, addAt(s, taskWithTimeout(t, at, 2*time.Second), at))
	// The head has waited 120ms, more than half of 200ms: refused.
	at = now.Add(120 * time.Millisecond)
	assert.ErrorIs(t, addAt(s, taskWithTimeout(t, at, 2*time.Second), at), merr.ErrServiceTooManyRequests)
	// A request with more time may wait longer, 1s at most.
	assert.NoError(t, addAt(s, taskWithTimeout(t, at, time.Minute), at))
	at = now.Add(600 * time.Millisecond)
	assert.ErrorIs(t, addAt(s, taskWithTimeout(t, at, time.Minute), at), merr.ErrServiceTooManyRequests)

	// The head and the task let in at 80ms left for workers: an admitted
	// task is not dropped for having waited past its limit. The task queued
	// at 120ms is next, has waited 480ms, and a task with 1s may queue
	// behind it: let in again. Nothing has to be learned back, the judgment
	// is on the task that waits now.
	head, _, _ = s.setupExecListener(nil, at, s.policy, &s.regularCounter, &s.head, s.execChan)
	require.True(t, head.valid())
	head, _, _ = s.setupExecListener(nil, at, s.policy, &s.regularCounter, &s.head, s.execChan)
	require.True(t, head.valid())
	assert.NoError(t, addAt(s, taskWithTimeout(t, at, time.Minute), at))
}

// With the limit off, nothing is refused for the wait of the head.
func TestSchedulerLetsTaskInWithoutLimit(t *testing.T) {
	setQueueWait(t, "0", "1s")
	now := time.Now()
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s.Stop()
	require.NoError(t, addAt(s, taskWithTimeout(t, now, time.Hour), now))
	head, _, _ := s.setupExecListener(nil, now, s.policy, &s.regularCounter, &s.head, s.execChan)
	require.True(t, head.valid())
	at := now.Add(10 * time.Minute)
	assert.NoError(t, addAt(s, taskWithTimeout(t, at, time.Hour), at))
}

// A task whose deadline passed is out of time, not refused for the load on
// the node, also when its context does not say so yet.
func TestSchedulerFailsTaskOutOfTimeAsExpired(t *testing.T) {
	setQueueWait(t, "0.1", "1s")
	now := time.Now()
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s.Stop()

	// When it is queued: behind a head that waited for long, where it would
	// be refused.
	require.NoError(t, addAt(s, taskWithTimeout(t, now, time.Hour), now))
	head, _, _ := s.setupExecListener(nil, now, s.policy, &s.regularCounter, &s.head, s.execChan)
	require.True(t, head.valid())
	err := addAt(s, taskWithTimeout(t, now, time.Minute), now.Add(2*time.Minute))
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NotErrorIs(t, err, merr.ErrServiceTooManyRequests)

	// When it leaves the queue, where it has also waited for longer than it
	// may.
	s2 := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s2.Stop()
	late := taskWithTimeout(t, now, 10*time.Minute)
	errCh := make(chan error, 1)
	s2.handleAddRegularTaskRequest(addTaskReq{task: late, err: errCh}, 0, now)
	require.NoError(t, <-errCh)
	next, _, _ := s2.setupExecListener(nil, now.Add(30*time.Minute), s2.policy, &s2.regularCounter, &s2.head, s2.execChan)
	assert.False(t, next.valid())
	assert.Zero(t, s2.GetWaitingTaskTotal())
	err = late.Wait()
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NotErrorIs(t, err, merr.ErrServiceTooManyRequests)
}

// A task that arrives after the node was idle has not waited: the time the
// schedule loop spent blocked before the task came in is not queue time.
func TestSchedulerRunsTaskThatArrivesAfterIdleTime(t *testing.T) {
	setQueueWait(t, "0.1", "20ms")
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	s.Start()
	defer s.Stop()

	for i := 0; i < 3; i++ {
		// idle for several times what a task may wait
		time.Sleep(100 * time.Millisecond)
		task := taskWithTimeout(t, time.Now(), 10*time.Second)
		require.NoError(t, s.Add(task))
		assert.NoError(t, task.Wait())
	}
}

// runAfterWorkerWait queues a task with a 20ms queue wait limit behind a
// worker that stays busy for hold, and reports whether the task ran and how it
// finished. The worker becomes available after the task passed its dequeue
// check, so this exercises the check made when a worker picks the task up.
func runAfterWorkerWait(t *testing.T, hold time.Duration) (bool, error) {
	setQueueWait(t, "0.1", "20ms")
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	s.pool.Release()
	s.pool = conc.NewPool[any](1)
	occupied := make(chan struct{})
	release := make(chan struct{})
	blocker := s.pool.Submit(func() (any, error) {
		close(occupied)
		<-release
		return nil, nil
	})
	<-occupied
	s.wg.Add(1)
	go s.exec()
	executed := false
	task := newMockTask(mockTaskConfig{executeCost: time.Millisecond, execution: func(context.Context) error {
		executed = true
		return nil
	}})
	queued := newQueuedTask(task, time.Now())
	require.False(t, queued.overloaded(time.Now()))
	s.execChan <- queued
	time.Sleep(hold)
	close(release)
	_, err := blocker.Await()
	require.NoError(t, err)
	err = task.Wait()
	close(s.execChan)
	s.wg.Wait()
	s.pool.Release()
	s.gpuPool.Release()
	return executed, err
}

// An admitted task that waited past its limit still runs: load is shed when
// tasks are queued, and dropping one that was let in would throw away its
// wait and the work of the other shards of its request.
func TestAdmittedTaskRunsAfterWaitingPastLimit(t *testing.T) {
	executed, err := runAfterWorkerWait(t, 30*time.Millisecond)
	require.NoError(t, err)
	require.True(t, executed)
}

// An admitted task is still dropped once it has waited admittedWaitFactor
// times its limit, which bounds the queue when the node becomes much slower.
func TestAdmittedTaskDroppedPastBackstop(t *testing.T) {
	executed, err := runAfterWorkerWait(t, admittedWaitLimit(20*time.Millisecond)+50*time.Millisecond)
	require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
	require.False(t, executed)
}

func TestMergeAllowsDifferentQueueBudgets(t *testing.T) {
	setQueueWait(t, "0.1", "1s")
	now := time.Now()
	for _, budgets := range []struct {
		owner, incoming time.Duration
		merge           bool
	}{
		{100 * time.Millisecond, 30 * time.Millisecond, true},
		{100 * time.Millisecond, 20 * time.Millisecond, true},
		{0, 20 * time.Millisecond, true},
		{0, 0, true},
	} {
		q := newMergeTaskQueue("")
		owner := &queuedTask{Task: newMockTask(mockTaskConfig{mergeAble: true}), enqueueTime: now, maxWait: budgets.owner}
		incoming := &queuedTask{Task: newMockTask(mockTaskConfig{mergeAble: true}), enqueueTime: now.Add(80 * time.Millisecond), maxWait: budgets.incoming}
		q.push(owner)
		require.Equal(t, budgets.merge, q.tryMerge(incoming, 100, 10, -1))
		if budgets.merge && budgets.owner > 0 {
			limit := admittedWaitLimit(budgets.owner)
			require.False(t, owner.overloaded(now.Add(limit-time.Millisecond)))
			require.True(t, owner.overloaded(now.Add(limit+time.Millisecond)))
		}
	}
}

type queueBudgetTestTask struct {
	Task
	budget      QueueBudget
	pruneQueued func(time.Time) (Task, int, error)
}

func (t *queueBudgetTestTask) SetQueueBudget(b QueueBudget) { t.budget = b }
func (t *queueBudgetTestTask) QueueBudget() QueueBudget     { return t.budget }
func (t *queueBudgetTestTask) PruneQueued(now time.Time) (Task, int, error) {
	if t.pruneQueued != nil {
		return t.pruneQueued(now)
	}
	return t, 0, nil
}

func TestQueueBudgetAfterCanceledOwnerPromotion(t *testing.T) {
	setQueueWait(t, "0.1", "1s")
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s.Stop()
	now := time.Now()
	survivor := &queueBudgetTestTask{Task: newMockTask(mockTaskConfig{nq: 2, executeCost: time.Millisecond})}
	// Capture the survivor's own enqueue budget before it joins a group.
	newQueuedTask(survivor, now.Add(200*time.Millisecond))
	require.Equal(t, QueueBudget{EnqueueTime: now.Add(200 * time.Millisecond), MaxWait: time.Second}, survivor.QueueBudget())
	owner := &queueBudgetTestTask{Task: newMockTask(mockTaskConfig{nq: 5}), pruneQueued: func(time.Time) (Task, int, error) { return survivor, 1, context.Canceled }}
	require.NoError(t, addAt(s, owner, now))
	next, nq, _ := s.setupExecListener(nil, now.Add(500*time.Millisecond), s.policy, &s.regularCounter, &s.head, s.execChan)
	require.Same(t, survivor, next.Task)
	require.EqualValues(t, 5, nq)
	require.Equal(t, survivor.QueueBudget().EnqueueTime, next.enqueueTime)
	s.regularCounter.updateWaitingTaskCounter(-1, -nq)
	require.Zero(t, s.GetWaitingTaskTotalNQ())
	// The owner, queued at now, would be dropped after admittedWaitLimit(1s);
	// the survivor, queued 200ms later, only 200ms after that.
	ownerDrop := now.Add(admittedWaitLimit(time.Second))
	require.False(t, next.overloaded(ownerDrop.Add(100*time.Millisecond)), "owner expiry must not shorten survivor budget")
	require.True(t, next.overloaded(ownerDrop.Add(300*time.Millisecond)), "promotion must not restart survivor wait")
}

func TestDeleteQueryQueueWaitExemption(t *testing.T) {
	setQueueWait(t, "0.15", "1s")
	now := time.Now()
	newDelete := func(ctx context.Context) Task {
		return newMockTask(mockTaskConfig{ctx: contextutil.WithQueryLabel(ctx, metrics.DeleteQueryLabel)})
	}
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s.Stop()
	deleteTask := newDelete(t.Context())
	require.Zero(t, maxQueueWait(deleteTask, now))
	// An old head rejects ordinary reads but admits delete queries.
	s.head = newQueuedTask(taskWithTimeout(t, now, time.Hour), now.Add(-time.Minute))
	require.ErrorIs(t, addAt(s, taskWithTimeout(t, now, time.Hour), now), merr.ErrServiceTooManyRequests)
	require.NoError(t, addAt(s, deleteTask, now))
	next, _, _ := s.setupExecListener(nil, now.Add(time.Minute), s.policy, &s.regularCounter, &s.head, s.execChan)
	require.True(t, next.valid())
	require.Same(t, deleteTask, next.Task)
	require.False(t, next.overloaded(now.Add(time.Hour)))

	// Exemption does not lift capacity, cancellation, or deadlines.
	require.ErrorIs(t, func() error {
		errCh := make(chan error, 1)
		s.handleAddRegularTaskRequest(addTaskReq{task: newDelete(t.Context()), err: errCh}, 1, now)
		return <-errCh
	}(), merr.ErrServiceTooManyRequests)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, addAt(s, newDelete(canceled), now), context.Canceled)
	deadline, cancelDeadline := context.WithDeadline(t.Context(), now.Add(time.Minute))
	defer cancelDeadline()
	require.ErrorIs(t, addAt(s, newDelete(deadline), now.Add(2*time.Minute)), context.DeadlineExceeded)
}

func TestDeleteQueryRunsAfterWorkerWait(t *testing.T) {
	setQueueWait(t, "0.15", "1ms")
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	s.wg.Add(1)
	go s.exec()
	executed := false
	task := newMockTask(mockTaskConfig{
		ctx:       contextutil.WithQueryLabel(t.Context(), metrics.DeleteQueryLabel),
		execution: func(context.Context) error { executed = true; return nil },
	})
	// The worker receives a task whose ordinary queue budget would be expired.
	s.execChan <- newQueuedTask(task, time.Now().Add(-time.Minute))
	require.NoError(t, task.Wait())
	require.True(t, executed)
	close(s.execChan)
	s.wg.Wait()
	s.pool.Release()
	s.gpuPool.Release()
}
