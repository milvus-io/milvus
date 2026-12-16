package scheduler

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus/internal/querynodev2/collector"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	maxReceiveChanBatchConsumeNum = 100

	readTaskQueueOutcomeScheduled = "scheduled"
	readTaskQueueOutcomeExpired   = "expired"
	readTaskQueueOutcomeCleared   = "cleared"
	// the task would wait, or has waited, in the queue for longer than it
	// may, see maxQueueWait
	readTaskQueueOutcomeOverloaded = "overloaded"
)

// newScheduler create a scheduler with given schedule policy.
func newScheduler(policy schedulePolicy) Scheduler {
	maxReadConcurrency := paramtable.Get().QueryNodeCfg.MaxReadConcurrency.GetAsInt()
	mlog.Info(context.TODO(), "query node use concurrent safe scheduler", mlog.Int("max_concurrency", maxReadConcurrency))
	return &scheduler{
		policy:           policy,
		receiveChan:      make(chan addTaskReq),
		clearChan:        make(chan clearQueuedReq),
		execChan:         make(chan *queuedTask),
		pool:             conc.NewPool[any](maxReadConcurrency, conc.WithPreAlloc(true)),
		gpuPool:          conc.NewPool[any](paramtable.Get().QueryNodeCfg.MaxGpuReadConcurrency.GetAsInt(), conc.WithPreAlloc(true)),
		schedulerCounter: schedulerCounter{},
		lifetime:         lifetime.NewLifetime(lifetime.Initializing),
	}
}

type addTaskReq struct {
	task Task
	err  chan<- error
}

type clearQueuedReq struct {
	filter TaskFilter
	reason string
	resp   chan<- clearQueuedResp
}

type clearQueuedResp struct {
	result ClearResult
	err    error
}

// scheduler is a general concurrent safe scheduler implementation by wrapping a schedule policy.
type scheduler struct {
	policy      schedulePolicy
	receiveChan chan addTaskReq
	clearChan   chan clearQueuedReq
	execChan    chan *queuedTask
	pool        *conc.Pool[any]
	gpuPool     *conc.Pool[any]

	// wg is the waitgroup for internal worker goroutine
	wg sync.WaitGroup
	// lifetime controls scheduler State & make sure all requests accepted will be processed
	lifetime lifetime.Lifetime[lifetime.State]

	// head is the task that leaves the queue next: taken from the policy and
	// waiting for a worker. Nil when no task waits. Owned by the schedule
	// goroutine.
	head *queuedTask

	// waitWindow tracks the trailing minimum queue wait so admission sheds
	// sustained queues without rejecting healthy traffic during transient
	// burst drains. Owned by the schedule goroutine.
	waitWindow queueWaitWindow

	schedulerCounter
}

// Add a new task into scheduler,
// error will be returned if scheduler reaches some limit.
func (s *scheduler) Add(task Task) (err error) {
	if err := s.lifetime.Add(lifetime.IsWorking); err != nil {
		return err
	}
	defer s.lifetime.Done()

	errCh := make(chan error, 1)

	req := addTaskReq{
		task: task,
		err:  errCh,
	}

	// start a new in queue span and send task to add chan
	ctx := task.Context()
	select {
	case s.receiveChan <- req:
		err = <-errCh
	case <-ctx.Done():
		err = ctx.Err()
	}

	return err
}

func (s *scheduler) ClearQueued(ctx context.Context, filter TaskFilter, reason string) (ClearResult, error) {
	if err := s.lifetime.Add(lifetime.IsWorking); err != nil {
		return ClearResult{}, err
	}
	defer s.lifetime.Done()

	respCh := make(chan clearQueuedResp, 1)
	select {
	case s.clearChan <- clearQueuedReq{filter: filter, reason: reason, resp: respCh}:
		resp := <-respCh
		return resp.result, resp.err
	case <-ctx.Done():
		return ClearResult{}, ctx.Err()
	}
}

// Start schedule the owned task asynchronously and continuously.
// Start should be only call once.
func (s *scheduler) Start() {
	s.wg.Add(2)

	// Start a background task executing loop.
	go s.exec()

	// Begin to schedule tasks.
	go s.schedule()

	s.lifetime.SetState(lifetime.Working)
}

func (s *scheduler) Stop() {
	s.lifetime.SetState(lifetime.Stopped)
	// wait all accepted Add done
	s.lifetime.Wait()
	// close receiveChan start stopping process for `schedule`
	close(s.receiveChan)
	// wait workers quit
	s.wg.Wait()
	if s.pool != nil {
		s.pool.Release()
	}
	if s.gpuPool != nil {
		s.gpuPool.Release()
	}
}

// schedule the owned task asynchronously and continuously.
func (s *scheduler) schedule() {
	defer s.wg.Done()
	var task *queuedTask
	for {
		s.setupReadyLenMetric()

		var execChan chan *queuedTask
		var execTask *queuedTask
		var execEnqueueTime time.Time
		nq := int64(0)
		now := time.Now()
		task, nq, execChan = s.setupExecListener(task, now)
		if task.valid() {
			execTask = task
			execEnqueueTime = task.enqueueTime
		}

		select {
		case req, ok := <-s.receiveChan:
			// The select may have blocked for long, on an idle node until
			// this request came in: take the time again, it is the time the
			// task is queued at.
			now = time.Now()
			if !ok {
				mlog.Info(context.TODO(), "receiveChan closed, processing remaining request")
				// drain policy maintained task
				for task.valid() {
					execChan <- task
					s.updateWaitingTaskCounter(-1, -nq)
					task = s.produceExecChan()
				}
				mlog.Info(context.TODO(), "all task put into exeChan, schedule worker exit")
				close(s.execChan)
				return
			}
			// Receive add operation request and return the process result.
			// And consume recv chan as much as possible.
			s.consumeRecvChan(req, maxReceiveChanBatchConsumeNum, now)
		case req := <-s.clearChan:
			var result ClearResult
			result, task = s.clearQueuedTasks(req.filter, req.reason, task, now)
			req.resp <- clearQueuedResp{result: result}
		case execChan <- execTask:
			// Task sent, drop ownership before touching anything else: exec()
			// may now mutate execTask concurrently. Use the enqueueTime
			// captured before send to record how long it waited in the queue.
			s.head = nil
			dispatchNow := time.Now()
			s.waitWindow.record(dispatchNow, queueDurationSince(execEnqueueTime, dispatchNow))
			// Update waiting task counter.
			s.updateWaitingTaskCounter(-1, -nq)
			// And produce new task into execChan as much as possible.
			task = s.produceExecChan()
		}
	}
}

// consumeRecvChan consume the recv chan as much as possible.
func (s *scheduler) consumeRecvChan(req addTaskReq, limit int, now time.Time) {
	// Check the dynamic wait task limit.
	maxWaitTaskNum := paramtable.Get().QueryNodeCfg.MaxUnsolvedQueueSize.GetAsInt64()
	if !s.handleAddTaskRequest(req, maxWaitTaskNum, now) {
		return
	}

	// consume the add chan until reaching the batch operation limit
	for i := 1; i < limit; i++ {
		select {
		case req, ok := <-s.receiveChan:
			if !ok {
				return
			}
			if !s.handleAddTaskRequest(req, maxWaitTaskNum, now) {
				return
			}
		default:
			return
		}
	}
}

// HandleAddTaskRequest handle a add task request.
// Return true if the process can be continued.
func (s *scheduler) handleAddTaskRequest(req addTaskReq, maxWaitTaskNum int64, now time.Time) bool {
	if maxWaitTaskNum > 0 && s.GetWaitingTaskTotal() >= maxWaitTaskNum {
		s.cleanupExpiredTasks(now)
	}

	if err := req.task.Context().Err(); err != nil {
		mlog.Warn(context.TODO(), "task canceled before enqueue", mlog.Err(err))
		req.err <- err
	} else if maxWaitTaskNum > 0 && s.GetWaitingTaskTotal() >= maxWaitTaskNum {
		err := merr.WrapErrTooManyRequests(
			int32(maxWaitTaskNum),
			fmt.Sprintf("limit by %s", paramtable.Get().QueryNodeCfg.MaxUnsolvedQueueSize.Key),
		)
		req.err <- err
	} else if queued := newQueuedTask(req.task, now); queued.cleanupReady(now) {
		// Its deadline passed, though its context does not say so yet: it is
		// out of time, not refused for the load on this node.
		s.recordReadTaskQueueDuration(queued, now, readTaskQueueOutcomeExpired)
		req.err <- cleanupTaskError(queued)
	} else if sustained, window := s.sustainedQueueWait(now); queued.mustWaitTooLong(sustained) {
		// Queue wait has stayed above this task's admission share across the
		// trailing observation window. Refuse it now, while the request still
		// has its time left, rather than when it has waited for nothing.
		s.recordReadTaskQueueDuration(queued, now, readTaskQueueOutcomeOverloaded)
		req.err <- refusedError(queued, sustained, window, s.head.queueDuration(now))
	} else {
		if !s.head.valid() {
			s.waitWindow.record(now, 0)
		}
		// Push the task into the policy to schedule and update the counter of the ready queue.
		nq := queued.NQ()
		newTaskAdded, err := s.policy.Push(queued)
		if err == nil {
			s.updateWaitingTaskCounter(int64(newTaskAdded), nq)
		}
		req.err <- err
	}

	// Continue processing if the queue isn't reach the max limit.
	return maxWaitTaskNum <= 0 || s.GetWaitingTaskTotal() < maxWaitTaskNum
}

// produceExecChan produce task from scheduler into exec chan as much as possible
func (s *scheduler) produceExecChan() *queuedTask {
	var task *queuedTask
	for {
		var execChan chan *queuedTask
		var execTask *queuedTask
		var execEnqueueTime time.Time
		nq := int64(0)
		now := time.Now()
		task, nq, execChan = s.setupExecListener(task, now)
		if task.valid() {
			execTask = task
			execEnqueueTime = task.enqueueTime
		}

		select {
		case execChan <- execTask:
			// Task sent, drop ownership before recording: exec() now owns
			// execTask and may mutate it concurrently.
			s.head = nil
			dispatchNow := time.Now()
			s.waitWindow.record(dispatchNow, queueDurationSince(execEnqueueTime, dispatchNow))
			// Update waiting task counter.
			s.updateWaitingTaskCounter(-1, -nq)
			task = nil
		default:
			return task
		}
	}
}

// exec exec the ready task in background continuously.
func (s *scheduler) exec() {
	defer s.wg.Done()
	mlog.Info(context.TODO(), "start execute loop")
	for {
		queued, ok := <-s.execChan
		if !ok {
			mlog.Info(context.TODO(), "scheduler execChan closed, worker exit")
			return
		}

		s.getPool(queued.Task).Submit(func() (any, error) {
			// Drop members canceled or past their individual deadline/queue budget
			// between dequeue and execution. Members that
			// are dropped here have already been completed with their own
			// context error; the survivors keep running. The cause is logged
			// because it is what tells a client that went away from a request
			// that ran out of time.
			now := time.Now()
			survivor, dropped, cause := queued.prune(now)
			if dropped > 0 {
				if survivor == nil {
					mlog.Warn(context.TODO(), "task discarded before executing", mlog.Err(cause))
					s.recordReadTaskQueueDuration(queued, time.Now(), prunedQueueOutcome(cause))
					return nil, cause
				}
				mlog.Warn(context.TODO(), "requests dropped from a search group before executing",
					mlog.Int("dropped", dropped), mlog.Err(cause))
			}
			queued.Task = survivor
			t := survivor
			if queued.cleanupReady(now) {
				s.recordReadTaskQueueDuration(queued, now, readTaskQueueOutcomeExpired)
				finishExpiredTask(queued)
				return nil, nil
			}
			if queued.overloaded(now) {
				s.recordReadTaskQueueDuration(queued, now, readTaskQueueOutcomeOverloaded)
				finishUnrunTask(queued, droppedError(queued, now))
				return nil, nil
			}
			s.recordReadTaskQueueDuration(queued, now, readTaskQueueOutcomeScheduled)
			if err := t.PreExecute(); err != nil {
				mlog.Warn(context.TODO(), "failed to pre-execute task", mlog.Err(err))
				t.Done(err)
				return nil, err
			}

			// Update concurrency metric and notify task done.
			metrics.QueryNodeReadTaskConcurrency.WithLabelValues(paramtable.GetStringNodeID()).Inc()
			collector.Counter.Inc(metricsinfo.ExecuteQueueType)

			executeStart := time.Now()
			err := t.Execute()
			metrics.QueryNodeReadTaskExecuteDuration.WithLabelValues(
				paramtable.GetStringNodeID(),
				readTaskExecuteOutcome(err),
			).Observe(float64(time.Since(executeStart).Microseconds()) / 1000.0)

			// Update all metric after task finished.
			metrics.QueryNodeReadTaskConcurrency.WithLabelValues(paramtable.GetStringNodeID()).Dec()
			collector.Counter.Dec(metricsinfo.ExecuteQueueType)

			// Notify task done.
			t.Done(err)
			return nil, err
		})
	}
}

func (s *scheduler) getPool(t Task) *conc.Pool[any] {
	if t.IsGpuIndex() {
		return s.gpuPool
	}

	return s.pool
}

func readTaskExecuteOutcome(err error) string {
	if err == nil {
		return metrics.SuccessLabel
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return metrics.CancelLabel
	}
	return metrics.FailLabel
}

// setupExecListener setup the execChan and next task to run.
func (s *scheduler) setupExecListener(lastWaitingTask *queuedTask, now time.Time) (*queuedTask, int64, chan *queuedTask) {
	var execChan chan *queuedTask
	nq := int64(0)
	if !lastWaitingTask.valid() {
		// No task is waiting to send to execChan, schedule a new one from queue.
		for {
			lastWaitingTask = s.policy.Pop(now)
			if !lastWaitingTask.valid() {
				break
			}
			// Remember the NQ the counters were credited with before any
			// member is pruned away.
			lastWaitingTask.accountedNQ = lastWaitingTask.NQ()
			// A merged group loses only members canceled or past their individual
			// deadline/queue budget. Dropped members receive their own error.
			survivor, dropped, cause := lastWaitingTask.prune(now)
			if dropped > 0 {
				// Said here as well as before execution, so that a request
				// whose client sees a cancellation can be found in the log
				// whichever of the two points dropped it.
				if survivor == nil {
					mlog.Warn(context.TODO(), "task discarded before it left the queue", mlog.Err(cause))
				} else {
					mlog.Warn(context.TODO(), "requests dropped from a search group as it left the queue",
						mlog.Int("dropped", dropped), mlog.Err(cause))
				}
			}
			if survivor == nil {
				s.updateWaitingTaskCounter(-1, -lastWaitingTask.countedNQ())
				s.recordReadTaskQueueDuration(lastWaitingTask, now, prunedQueueOutcome(cause))
				lastWaitingTask = nil
				continue
			}
			lastWaitingTask.Task = survivor
			if lastWaitingTask.cleanupReady(now) {
				// Out of time even when its context does not say so yet, so
				// that it does not count as refused for the load on this node.
				s.updateWaitingTaskCounter(-1, -lastWaitingTask.countedNQ())
				s.recordReadTaskQueueDuration(lastWaitingTask, now, readTaskQueueOutcomeExpired)
				finishExpiredTask(lastWaitingTask)
				lastWaitingTask = nil
				continue
			}
			if lastWaitingTask.overloaded(now) {
				// Backstop only: the task was let in, but it has waited for
				// several times its limit, so the node has become much slower
				// than when it was admitted. Fail it now rather than make the
				// tasks behind it wait as long.
				s.updateWaitingTaskCounter(-1, -lastWaitingTask.countedNQ())
				s.recordReadTaskQueueDuration(lastWaitingTask, now, readTaskQueueOutcomeOverloaded)
				finishUnrunTask(lastWaitingTask, droppedError(lastWaitingTask, now))
				lastWaitingTask = nil
				continue
			}
			break
		}
	}
	s.head = nil
	if lastWaitingTask.valid() {
		// Try to sent task to execChan if there is a task ready to run.
		execChan = s.execChan
		nq = lastWaitingTask.countedNQ()
		s.head = lastWaitingTask
	} else {
		s.waitWindow.record(now, 0)
	}

	return lastWaitingTask, nq, execChan
}

func (s *scheduler) sustainedQueueWait(now time.Time) (sustained, window time.Duration) {
	if !s.head.valid() {
		return 0, 0
	}
	window = queueWaitSustainWindow()
	return s.waitWindow.sustainedWaitFor(now, s.head.queueDuration(now), window), window
}

func prunedQueueOutcome(cause error) string {
	if errors.Is(cause, merr.ErrServiceTooManyRequests) {
		return readTaskQueueOutcomeOverloaded
	}
	return readTaskQueueOutcomeExpired
}

func finishExpiredTask(task *queuedTask) {
	if g, ok := task.Task.(ExpirableGroup); ok {
		g.FinishExpired()
		return
	}
	task.Done(cleanupTaskError(task))
}

func finishUnrunTask(task *queuedTask, err error) {
	if u, ok := task.Task.(UnrunTask); ok {
		u.FinishUnrun(err)
		return
	}
	task.Done(err)
}

// refusedError is what a task fails with that is refused when it is queued.
// It reports sustained, the queue wait admission judged by over window (see
// queueWaitSustainWindow), together with headWait, how long the task it would
// queue behind has waited, so that a refusal can be explained from the log
// when the two differ.
func refusedError(task *queuedTask, sustained, window, headWait time.Duration) error {
	cfg := &paramtable.Get().QueryNodeCfg
	if contextutil.IsSingleReplica(task.Context()) {
		return merr.WrapErrTooManyRequestsMsg(
			"read tasks have waited at least %s in the queue over the last %s (head task waited %s), more than %g of the %s single-replica queue wait limit, limit by %s and %s",
			sustained,
			window,
			headWait,
			queueWaitAdmitShare,
			task.maxWait,
			cfg.SingleReplicaMaxQueueWaitRatio.Key,
			cfg.QueueWaitSustainWindow.Key,
		)
	}
	return merr.WrapErrTooManyRequestsMsg(
		"read tasks have waited at least %s in the queue over the last %s (head task waited %s), more than %g of the %s queue wait limit, limit by %s, %s and %s",
		sustained,
		window,
		headWait,
		queueWaitAdmitShare,
		task.maxWait,
		cfg.MaxQueueWaitRatio.Key,
		cfg.MaxQueueWait.Key,
		cfg.QueueWaitSustainWindow.Key,
	)
}

// droppedError is what an admitted task fails with that has waited in the
// queue for longer than an admitted task may, see admittedWaitFactor.
func droppedError(task *queuedTask, now time.Time) error {
	return queueOverloadedError(task.queueDuration(now), contextutil.IsSingleReplica(task.Context()))
}

func queueOverloadedError(waited time.Duration, singleReplica bool) error {
	cfg := &paramtable.Get().QueryNodeCfg
	if singleReplica {
		return merr.WrapErrTooManyRequestsMsg(
			"read tasks wait %s in the queue, limit by %s",
			waited,
			cfg.SingleReplicaMaxQueueWaitRatio.Key,
		)
	}
	return merr.WrapErrTooManyRequestsMsg(
		"read tasks wait %s in the queue, limit by %s and %s",
		waited,
		cfg.MaxQueueWaitRatio.Key,
		cfg.MaxQueueWait.Key,
	)
}

func (s *scheduler) cleanupExpiredTasks(now time.Time) {
	deadlineAdvance := paramtable.Get().QueryNodeCfg.SchedulePolicyTaskDeadlineAdvance.GetAsDurationByParse()
	cleanupTime := now.Add(deadlineAdvance)
	tasks := s.policy.Cleanup(cleanupTime)
	for _, task := range tasks {
		s.updateWaitingTaskCounter(-1, -task.NQ())
		s.recordReadTaskQueueDuration(task, now, readTaskQueueOutcomeExpired)
		// A group is only taken out once every request in it is done, and
		// each is told its own reason rather than the owner's.
		if g, ok := task.Task.(ExpirableGroup); ok {
			g.FinishExpired()
			continue
		}
		task.Done(cleanupTaskError(task))
	}
}

func (s *scheduler) clearQueuedTasks(filter TaskFilter, reason string, task *queuedTask, now time.Time) (ClearResult, *queuedTask) {
	removed := s.policy.Remove(filter, now)
	if task.valid() && (filter == nil || filter(task.Task)) {
		removed = append(removed, task)
		task = nil
	}

	clearErr := clearTaskQueueError(reason)
	var result ClearResult
	for _, removedTask := range removed {
		if !removedTask.valid() {
			continue
		}
		nq := removedTask.countedNQ()
		result.QueuedCleared++
		result.QueuedNQCleared += nq
		s.updateWaitingTaskCounter(-1, -nq)
		s.recordReadTaskQueueDuration(removedTask, now, readTaskQueueOutcomeCleared)
		// A cleared task never ran, so it is finished without the executor's
		// bookkeeping, and each request it stands for is told its own reason.
		if u, ok := removedTask.Task.(UnrunTask); ok {
			u.FinishUnrun(clearErr)
			continue
		}
		removedTask.Done(clearErr)
	}
	return result, task
}

func clearTaskQueueError(reason string) error {
	if reason == "" {
		return errors.Wrap(context.Canceled, "read task queue cleared by admin")
	}
	return errors.Wrap(context.Canceled, fmt.Sprintf("read task queue cleared by admin: %s", reason))
}

// setupReadyLenMetric update the read task ready len metric.
func (s *scheduler) setupReadyLenMetric() {
	waitingTaskCount := s.GetWaitingTaskTotal()

	// Update the ReadyQueue counter for quota.
	collector.Counter.Set(metricsinfo.ReadyQueueType, waitingTaskCount)
	// Record the waiting task length of policy as ready task metric.
	metrics.QueryNodeReadTaskReadyLen.WithLabelValues(paramtable.GetStringNodeID()).Set(float64(waitingTaskCount))
	metrics.QueryNodeReadTaskReadyNQ.WithLabelValues(paramtable.GetStringNodeID()).Set(float64(s.GetWaitingTaskTotalNQ()))
}

func (s *scheduler) recordReadTaskQueueDuration(task *queuedTask, now time.Time, outcome string) {
	if !task.valid() {
		return
	}
	metrics.QueryNodeReadTaskQueueDuration.WithLabelValues(
		paramtable.GetStringNodeID(),
		outcome,
	).Observe(float64(task.queueDuration(now).Microseconds()) / 1000.0)
}

// scheduler counter implement, concurrent safe.
type schedulerCounter struct {
	waitingTaskTotal   atomic.Int64
	waitingTaskTotalNQ atomic.Int64
}

// GetWaitingTaskTotal get ready task counts.
func (s *schedulerCounter) GetWaitingTaskTotal() int64 {
	return s.waitingTaskTotal.Load()
}

// GetWaitingTaskTotalNQ get ready task NQ.
func (s *schedulerCounter) GetWaitingTaskTotalNQ() int64 {
	return s.waitingTaskTotalNQ.Load()
}

// updateWaitingTaskCounter update the waiting task counter for observing.
func (s *schedulerCounter) updateWaitingTaskCounter(num int64, nq int64) {
	s.waitingTaskTotal.Add(num)
	s.waitingTaskTotalNQ.Add(nq)
}
