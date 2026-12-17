package scheduler

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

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

	// By default, a task may spend 20% of its remaining time in the queue
	// (10% effective enqueue admission ratio with the 0.5 share).
	paramtable.Init()
	assert.Equal(t, 400*time.Millisecond, maxQueueWait(taskWithTimeout(t, now, 2*time.Second), now))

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

func TestReQueryQueueWaitExemption(t *testing.T) {
	setQueueWait(t, "0.15", "1s")
	now := time.Now()
	newReQuery := func(ctx context.Context) Task {
		return newMockTask(mockTaskConfig{ctx: contextutil.WithQueryLabel(ctx, metrics.ReQueryLabel)})
	}
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s.Stop()
	requeryTask := newReQuery(t.Context())
	require.Zero(t, maxQueueWait(requeryTask, now))
	// A stale head refuses ordinary reads but admits Stage-2 ReQuery tasks.
	s.head = newQueuedTask(taskWithTimeout(t, now, time.Hour), now.Add(-time.Minute))
	require.ErrorIs(t, addAt(s, taskWithTimeout(t, now, time.Hour), now), merr.ErrServiceTooManyRequests)
	require.NoError(t, addAt(s, requeryTask, now))
	next, _, _ := s.setupExecListener(nil, now.Add(time.Minute), s.policy, &s.regularCounter, &s.head, s.execChan)
	require.True(t, next.valid())
	require.Same(t, requeryTask, next.Task)
	require.False(t, next.overloaded(now.Add(time.Hour)))

	// Exemption does not lift capacity, cancellation, or deadlines.
	require.ErrorIs(t, func() error {
		errCh := make(chan error, 1)
		s.handleAddRegularTaskRequest(addTaskReq{task: newReQuery(t.Context()), err: errCh}, 1, now)
		return <-errCh
	}(), merr.ErrServiceTooManyRequests)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, addAt(s, newReQuery(canceled), now), context.Canceled)
	deadline, cancelDeadline := context.WithDeadline(t.Context(), now.Add(time.Minute))
	defer cancelDeadline()
	require.ErrorIs(t, addAt(s, newReQuery(deadline), now.Add(2*time.Minute)), context.DeadlineExceeded)
}

func TestReQueryRunsAfterWorkerWait(t *testing.T) {
	setQueueWait(t, "0.15", "1ms")
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	s.wg.Add(1)
	go s.exec()
	executed := false
	task := newMockTask(mockTaskConfig{
		ctx:         contextutil.WithQueryLabel(t.Context(), metrics.ReQueryLabel),
		executeCost: time.Nanosecond,
		execution:   func(context.Context) error { executed = true; return nil },
	})
	s.execChan <- newQueuedTask(task, time.Now().Add(-time.Minute))
	require.NoError(t, task.Wait())
	require.True(t, executed)
	close(s.execChan)
	s.wg.Wait()
	s.pool.Release()
	s.gpuPool.Release()
}

func TestQueueWaitWindow(t *testing.T) {
	paramtable.Init()
	require.Equal(t, 100*time.Millisecond, queueWaitSustainWindow())
	var w queueWaitWindow
	t0 := time.Now()

	// Empty window falls back to headWait (e.g. stalled worker).
	assert.Equal(t, 120*time.Millisecond, w.sustainedWait(t0, 120*time.Millisecond))
	assert.Zero(t, w.sustainedWait(t0, -5*time.Millisecond))

	// Dam-burst draining: tasks leave every 10ms with wait == t.
	w.record(t0, 0)
	for ms := 10; ms <= 110; ms += 10 {
		w.record(t0.Add(time.Duration(ms)*time.Millisecond), time.Duration(ms)*time.Millisecond)
	}
	// At t=118ms, window is (18ms, 118ms]: earliest sample is (20ms, 20ms).
	assert.Equal(t, 20*time.Millisecond, w.sustainedWait(t0.Add(118*time.Millisecond), 118*time.Millisecond))

	// Continue draining into sustained overload (>91ms across the whole window).
	for ms := 120; ms <= 210; ms += 10 {
		w.record(t0.Add(time.Duration(ms)*time.Millisecond), time.Duration(ms)*time.Millisecond)
	}
	// At t=218ms, window is (118ms, 218ms]: minimum sample is (120ms, 120ms).
	assert.Equal(t, 120*time.Millisecond, w.sustainedWait(t0.Add(218*time.Millisecond), 218*time.Millisecond))

	// Instant recovery when current head is young, even while older samples remain.
	assert.Equal(t, 15*time.Millisecond, w.sustainedWait(t0.Add(218*time.Millisecond), 15*time.Millisecond))

	// Instant recovery when queue empties (records 0).
	w.record(t0.Add(220*time.Millisecond), 0)
	assert.Zero(t, w.sustainedWait(t0.Add(225*time.Millisecond), 150*time.Millisecond))

	// Hung worker: once (220ms, 0) ages out at 320ms, sustainedWait returns headWait.
	assert.Equal(t, 100*time.Millisecond, w.sustainedWait(t0.Add(320*time.Millisecond), 100*time.Millisecond))

	// Compaction: monotonic increasing records across many windows stay bounded.
	for i := 1; i <= 500; i++ {
		ts := t0.Add(time.Second + time.Duration(i)*2*time.Millisecond)
		w.record(ts, time.Duration(i)*time.Millisecond)
	}
	assert.LessOrEqual(t, len(w.samples), 128)
}

func TestSchedulerSustainedOverloadAndRecovery(t *testing.T) {
	setQueueWait(t, "0.15", "1s")
	t0 := time.Now()
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s.Stop()

	// Seed a burst at t=0 and drain tasks every 20ms.
	require.NoError(t, addAt(s, taskWithTimeout(t, t0, 2*time.Second), t0))
	head, _, _ := s.setupExecListener(nil, t0, s.policy, &s.regularCounter, &s.head, s.execChan)
	require.True(t, head.valid())

	for ms := 20; ms <= 100; ms += 20 {
		at := t0.Add(time.Duration(ms) * time.Millisecond)
		s.waitWindow.record(at, time.Duration(ms)*time.Millisecond)
	}
	// At t=118ms (head_age=118ms > 91ms cutoff for 1213ms remaining), (20ms, 20ms)
	// is still inside (18ms, 118ms] so admission stays open.
	at118 := t0.Add(118 * time.Millisecond)
	require.NoError(t, addAt(s, taskWithTimeout(t, at118, 1213*time.Millisecond), at118))

	// Once every dispatch in the last 100ms waited >=100ms, sustainedWait exceeds
	// the 91ms cutoff and incoming reads are refused.
	for ms := 120; ms <= 200; ms += 20 {
		at := t0.Add(time.Duration(ms) * time.Millisecond)
		s.waitWindow.record(at, time.Duration(ms)*time.Millisecond)
	}
	at200 := t0.Add(200 * time.Millisecond)
	require.ErrorIs(t, addAt(s, taskWithTimeout(t, at200, 1213*time.Millisecond), at200), merr.ErrServiceTooManyRequests)

	// Draining to empty immediately clears overload state.
	empty, _, _ := s.setupExecListener(nil, at200, s.policy, &s.regularCounter, &s.head, s.execChan)
	require.True(t, empty.valid()) // pops the task added at 118ms
	empty, _, _ = s.setupExecListener(nil, at200, s.policy, &s.regularCounter, &s.head, s.execChan)
	require.False(t, empty.valid())
	require.NoError(t, addAt(s, taskWithTimeout(t, at200, 1213*time.Millisecond), at200))
}

// Reproduces #56721: a transient dam-burst drains in ~120ms; near the end of
// the drain, the oldest remaining burst task at head has aged past 0.5*maxWait
// (e.g. 91ms for a task with 1.2s left), yet earlier tasks in the trailing
// 100ms window waited far less, so the queue is draining rather than stuck in
// sustained overload and must admit the incoming task.
func TestSchedulerAdmitsTaskDuringTransientDamBurst(t *testing.T) {
	setQueueWait(t, "0.15", "1s")
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	s.pool.Release()
	s.pool = conc.NewPool[any](1)
	s.Start()
	defer s.Stop()

	// Occupy the single worker so a burst of tasks queues up together at t=0.
	workerBusy := make(chan struct{})
	releaseFirst := make(chan struct{})
	first := newMockTask(mockTaskConfig{
		ctx:         t.Context(),
		executeCost: time.Nanosecond,
		execution: func(context.Context) error {
			close(workerBusy)
			<-releaseFirst
			return nil
		},
	})
	require.NoError(t, s.Add(first))
	<-workerBusy

	// Enqueue a transient burst of 7 tasks: tasks 0..3 drain every 20ms, task 4
	// holds the single worker, task 5 blocks in exec() waiting for the pool, so
	// task 6 is guaranteed to sit at s.head while its age exceeds 91ms (and
	// tasks 2..4 remain inside the trailing 100ms window).
	const burstSize = 7
	const stepCost = 20 * time.Millisecond
	fifthStarted := make(chan struct{})
	releaseFifth := make(chan struct{})
	burstStart := time.Now()
	burstTasks := make([]Task, burstSize)
	for i := 0; i < burstSize; i++ {
		idx := i
		burstTasks[i] = newMockTask(mockTaskConfig{
			ctx:         t.Context(),
			executeCost: time.Nanosecond,
			execution: func(context.Context) error {
				if idx == 4 {
					close(fifthStarted)
					<-releaseFifth
					return nil
				}
				time.Sleep(stepCost)
				return nil
			},
		})
		require.NoError(t, s.Add(burstTasks[i]))
	}
	// Release the worker so the burst starts draining (task 0 at ~0ms, task 1
	// at ~20ms, task 2 at ~40ms, task 3 at ~60ms, task 4 at ~80ms).
	close(releaseFirst)
	<-fifthStarted
	// Wait until burstTasks[6] at s.head has waited >=115ms (>91ms) while
	// tasks 2..4 (wait ~40-80ms) are still inside the trailing 100ms window.
	if rem := 115*time.Millisecond - time.Since(burstStart); rem > 0 {
		time.Sleep(rem)
	}

	// Incoming task with 1213ms remaining -> maxWait=182ms -> 0.5*maxWait=91ms.
	// Head age is >=115ms (>91ms), but wait has not been >91ms for 100ms.
	incoming := taskWithTimeout(t, time.Now(), 1213*time.Millisecond)
	addErr := s.Add(incoming)
	close(releaseFifth)
	require.NoError(t, addErr)
	require.NoError(t, incoming.Wait())
	for _, bt := range burstTasks {
		require.NoError(t, bt.Wait())
	}
	require.NoError(t, first.Wait())
}

func TestQueueWaitSustainWindowConfig(t *testing.T) {
	setQueueWait(t, "0.15", "1s")
	cfg := &paramtable.Get().QueryNodeCfg
	assert.Equal(t, 100*time.Millisecond, queueWaitSustainWindow())
	t.Cleanup(func() { paramtable.Get().Reset(cfg.QueueWaitSustainWindow.Key) })

	t0 := time.Now()
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s.Stop()
	require.NoError(t, addAt(s, taskWithTimeout(t, t0, 2*time.Second), t0))
	head, _, _ := s.setupExecListener(nil, t0, s.policy, &s.regularCounter, &s.head, s.execChan)
	require.True(t, head.valid())
	// A dispatch 30ms ago waited only 10ms; the head has waited 118ms.
	s.waitWindow.record(t0.Add(88*time.Millisecond), 10*time.Millisecond)
	at := t0.Add(118 * time.Millisecond)

	// Default window: the short recent wait keeps admission open.
	require.NoError(t, addAt(s, taskWithTimeout(t, at, 1213*time.Millisecond), at))

	// A longer window, changed at runtime, still sees that short wait.
	paramtable.Get().Save(cfg.QueueWaitSustainWindow.Key, "150")
	assert.Equal(t, 150*time.Millisecond, queueWaitSustainWindow())
	require.NoError(t, addAt(s, taskWithTimeout(t, at, 1213*time.Millisecond), at))

	// A window shorter than the time since that dispatch leaves only the head
	// wait, which is above the 91ms admission share. The refusal reports both.
	paramtable.Get().Save(cfg.QueueWaitSustainWindow.Key, "20ms")
	err := addAt(s, taskWithTimeout(t, at, 1213*time.Millisecond), at)
	require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
	assert.Contains(t, err.Error(), "at least 118ms in the queue over the last 20ms (head task waited 118ms)")

	// 0 judges by the head wait alone, as before the window was introduced.
	paramtable.Get().Save(cfg.QueueWaitSustainWindow.Key, "0")
	assert.Zero(t, queueWaitSustainWindow())
	s.waitWindow.record(at, 10*time.Millisecond)
	require.ErrorIs(t, addAt(s, taskWithTimeout(t, at, 1213*time.Millisecond), at), merr.ErrServiceTooManyRequests)
}

func singleReplicaTaskWithTimeout(t *testing.T, now time.Time, timeout time.Duration) Task {
	ctx := contextutil.WithSingleReplica(context.Background(), true)
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, now.Add(timeout))
		t.Cleanup(cancel)
	}
	return newMockTask(mockTaskConfig{ctx: ctx, executeCost: time.Millisecond})
}

func TestSingleReplicaMaxQueueWait(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	t.Cleanup(func() {
		paramtable.Get().Reset(cfg.MaxQueueWaitRatio.Key)
		paramtable.Get().Reset(cfg.MaxQueueWait.Key)
		paramtable.Get().Reset(cfg.SingleReplicaMaxQueueWait.Key)
	})
	now := time.Now()

	// Default maxQueueWaitRatio=0.2 (10% admission) and singleReplicaMaxQueueWait=15s:
	// No deadline uses the 15s single-replica cap directly.
	assert.Equal(t, 15*time.Second, maxQueueWait(singleReplicaTaskWithTimeout(t, now, 0), now))
	// Short deadline: 2s * 0.2 = 400ms (same as multi-replica; enqueue 200ms, dequeue 1.6s).
	assert.Equal(t, 400*time.Millisecond, maxQueueWait(singleReplicaTaskWithTimeout(t, now, 2*time.Second), now))
	assert.Equal(t, 400*time.Millisecond, maxQueueWait(taskWithTimeout(t, now, 2*time.Second), now))
	// Medium deadline: 30s * 0.2 = 6s (enqueue 3s); multi-replica stays capped at 1s (enqueue 500ms).
	assert.Equal(t, 6*time.Second, maxQueueWait(singleReplicaTaskWithTimeout(t, now, 30*time.Second), now))
	assert.Equal(t, time.Second, maxQueueWait(taskWithTimeout(t, now, 30*time.Second), now))
	// Large deadline: capped at singleReplicaMaxQueueWait (15s).
	assert.Equal(t, 15*time.Second, maxQueueWait(singleReplicaTaskWithTimeout(t, now, 10*time.Minute), now))
	// Past deadline still keeps a positive limit (zero would disable shedding).
	assert.Equal(t, time.Nanosecond, maxQueueWait(singleReplicaTaskWithTimeout(t, now, time.Second), now.Add(2*time.Second)))

	// Incoming gRPC metadata triggers the same single-replica calculation.
	mdCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("milvus-single-replica", "1"))
	assert.Equal(t, 15*time.Second, maxQueueWait(newMockTask(mockTaskConfig{ctx: mdCtx}), now))

	// Explicit false overrides spoofed incoming metadata and keeps multi-replica 1s cap.
	multiCtx := contextutil.WithSingleReplica(mdCtx, false)
	assert.Equal(t, time.Second, maxQueueWait(newMockTask(mockTaskConfig{ctx: multiCtx}), now))

	// Runtime update of singleReplicaMaxQueueWait takes effect immediately without affecting multi-replica.
	paramtable.Get().Save(cfg.SingleReplicaMaxQueueWait.Key, "30s")
	assert.Equal(t, 30*time.Second, maxQueueWait(singleReplicaTaskWithTimeout(t, now, 0), now))
	assert.Equal(t, 20*time.Second, maxQueueWait(singleReplicaTaskWithTimeout(t, now, 100*time.Second), now))
	assert.Equal(t, time.Second, maxQueueWait(taskWithTimeout(t, now, 0), now))

	// Setting singleReplicaMaxQueueWait=0 lifts the single-replica cap (matching maxQueueWait=0):
	// no-deadline single-replica tasks are unlimited, while deadline-bearing ones still use maxQueueWaitRatio.
	paramtable.Get().Save(cfg.SingleReplicaMaxQueueWait.Key, "0")
	assert.Zero(t, maxQueueWait(singleReplicaTaskWithTimeout(t, now, 0), now))
	assert.Equal(t, 6*time.Second, maxQueueWait(singleReplicaTaskWithTimeout(t, now, 30*time.Second), now))
	assert.Equal(t, time.Second, maxQueueWait(taskWithTimeout(t, now, 0), now))
	paramtable.Get().Reset(cfg.SingleReplicaMaxQueueWait.Key)

	// DeleteQuery and ReQuery exemptions still apply on single-replica.
	for _, label := range []string{metrics.DeleteQueryLabel, metrics.ReQueryLabel} {
		exemptCtx := contextutil.WithQueryLabel(contextutil.WithSingleReplica(context.Background(), true), label)
		assert.Zero(t, maxQueueWait(newMockTask(mockTaskConfig{ctx: exemptCtx}), now))
	}

	// Global kill switch maxQueueWaitRatio=0 disables single-replica shedding too.
	setQueueWait(t, "0", "1s")
	assert.Zero(t, maxQueueWait(singleReplicaTaskWithTimeout(t, now, 30*time.Second), now))
}

func TestSingleReplicaSchedulerAdmissionAndBackstop(t *testing.T) {
	setQueueWait(t, "0.2", "1s")
	cfg := &paramtable.Get().QueryNodeCfg
	now := time.Now()
	s := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s.Stop()

	// Seed a head task that has waited 5.4s (past multi-replica 500ms cutoff,
	// within single-replica no-deadline 7.5s cutoff).
	s.head = newQueuedTask(singleReplicaTaskWithTimeout(t, now.Add(-5400*time.Millisecond), 0), now.Add(-5400*time.Millisecond))

	// Multi-replica request without deadline is refused (>500ms) without claiming queue is full.
	multiRefused := addAt(s, taskWithTimeout(t, now, 0), now)
	require.ErrorIs(t, multiRefused, merr.ErrServiceTooManyRequests)
	assert.Contains(t, multiRefused.Error(), cfg.MaxQueueWaitRatio.Key)
	assert.Contains(t, multiRefused.Error(), cfg.MaxQueueWait.Key)
	assert.NotContains(t, multiRefused.Error(), cfg.SingleReplicaMaxQueueWait.Key)
	assert.NotContains(t, multiRefused.Error(), "queue is full")

	// Single-replica request without deadline is admitted (5.4s <= 7.5s).
	require.NoError(t, addAt(s, singleReplicaTaskWithTimeout(t, now, 0), now))
	// Single-replica request with 2s deadline (cutoff 200ms) is refused and points to single-replica config.
	shortRefused := addAt(s, singleReplicaTaskWithTimeout(t, now, 2*time.Second), now)
	require.ErrorIs(t, shortRefused, merr.ErrServiceTooManyRequests)
	assert.Contains(t, shortRefused.Error(), fmt.Sprintf("limit by %s, %s and %s", cfg.MaxQueueWaitRatio.Key, cfg.SingleReplicaMaxQueueWait.Key, cfg.QueueWaitSustainWindow.Key))
	assert.NotContains(t, shortRefused.Error(), "queue is full")

	// Once head has waited 8s (>7.5s), single-replica without deadline is also refused.
	s.head = newQueuedTask(singleReplicaTaskWithTimeout(t, now.Add(-8*time.Second), 0), now.Add(-8*time.Second))
	singleRefused := addAt(s, singleReplicaTaskWithTimeout(t, now, 0), now)
	require.ErrorIs(t, singleRefused, merr.ErrServiceTooManyRequests)
	assert.Contains(t, singleRefused.Error(), "single-replica queue wait limit")
	assert.Contains(t, singleRefused.Error(), cfg.MaxQueueWaitRatio.Key)
	assert.Contains(t, singleRefused.Error(), cfg.SingleReplicaMaxQueueWait.Key)
	assert.NotContains(t, singleRefused.Error(), "queue is full")

	// Admitted backstop uses the same 4x admittedWaitFactor (no deadline: 4 * 15s = 60s).
	admitted := newQueuedTask(singleReplicaTaskWithTimeout(t, now, 0), now)
	assert.False(t, admitted.overloaded(now.Add(59*time.Second)))
	assert.True(t, admitted.overloaded(now.Add(61*time.Second)))

	// Verify dequeue drop after 4x maxWait reports single-replica config without "queue is full".
	s2 := newScheduler(newFIFOPolicy()).(*scheduler)
	defer s2.Stop()
	dropped := singleReplicaTaskWithTimeout(t, now, 0)
	require.NoError(t, addAt(s2, dropped, now))
	next, _, _ := s2.setupExecListener(nil, now.Add(61*time.Second), s2.policy, &s2.regularCounter, &s2.head, s2.execChan)
	assert.False(t, next.valid())
	dropErr := dropped.Wait()
	require.ErrorIs(t, dropErr, merr.ErrServiceTooManyRequests)
	assert.Contains(t, dropErr.Error(), fmt.Sprintf("limit by %s and %s", cfg.MaxQueueWaitRatio.Key, cfg.SingleReplicaMaxQueueWait.Key))
	assert.NotContains(t, dropErr.Error(), "queue is full")

	// Merged QueueBudget.ExpiryError uses the same 4x limit and single-replica error format.
	budget := QueueBudget{EnqueueTime: now, MaxWait: 15 * time.Second}
	assert.NoError(t, budget.ExpiryError(dropped.Context(), now.Add(59*time.Second)))
	expiryErr := budget.ExpiryError(dropped.Context(), now.Add(61*time.Second))
	require.ErrorIs(t, expiryErr, merr.ErrServiceTooManyRequests)
	assert.Contains(t, expiryErr.Error(), fmt.Sprintf("limit by %s and %s", cfg.MaxQueueWaitRatio.Key, cfg.SingleReplicaMaxQueueWait.Key))
	assert.NotContains(t, expiryErr.Error(), "queue is full")
}
