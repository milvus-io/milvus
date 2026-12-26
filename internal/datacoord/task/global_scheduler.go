// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package task

import (
	"context"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	taskcommon "github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	NullNodeID = -1
	// blockedRoundLogInterval bounds logs for tasks that cannot fit a worker.
	blockedRoundLogInterval = 30 * time.Second
	// taskQueryPollInterval throttles repeated QueryTaskOnWorker polls for tasks
	// that remain InProgress, while newly dispatched tasks are still checked on
	// the first scheduler tick.
	taskQueryPollInterval = time.Second
	// schedulerConcurrency bounds execPool workers, checkPool workers, and
	// concurrent async publications (publishSlots). Each bound is enforced
	// independently; manifest I/O still has its own shared executor limit.
	schedulerConcurrency = 128
)

type GlobalScheduler interface {
	Enqueue(task Task)
	// RemoveTask drains local callbacks without issuing a worker RPC.
	RemoveTask(taskID int64)
	AbortAndRemoveTask(taskID int64)
	// Finalize releases scheduler ownership and runs cleanup after in-flight
	// callbacks finish. Cleanup must leave the task terminal before removing its
	// metadata, so a previously submitted Create callback cannot dispatch it.
	Finalize(taskID int64, cleanup func())
	// GetPendingTaskCount returns the number of queued tasks of the given type.
	// The queue is shared by every task type, so callers that gate admission for
	// one kind of work must scope the count to that kind, otherwise an unrelated
	// backlog starves them. Tasks waiting on a retry backoff deadline ARE counted:
	// they still occupy queue depth, and excluding them would let a worker-side
	// failure storm silently disable the caller's admission gate.
	GetPendingTaskCount(taskType taskcommon.Type) int

	Start()
	Stop()
}

// PendingTaskRemover allows callers to non-blockingly remove a task that has
// not yet been dispatched to a worker, query whether a tracked task (including
// any in-flight scheduler callback) has completely exited, and enqueue already
// terminal DropConfirmable tasks directly for confirmed worker Drop.
type PendingTaskRemover interface {
	TryRemovePendingTask(taskID int64) bool
	HasTask(taskID int64) bool
	EnqueuePendingDrop(task Task)
	CancelTask(taskID int64)
	ClearPendingCancel(taskID int64)
}

// IndexRecoveryGate lets the index inspector pause capped dispatch until it
// has restored all running builds. BeginIndexRecovery returns the release function.
type IndexRecoveryGate interface {
	BeginIndexRecovery() func()
}

var (
	_ GlobalScheduler    = (*globalTaskScheduler)(nil)
	_ PendingTaskRemover = (*globalTaskScheduler)(nil)
	_ IndexRecoveryGate  = (*globalTaskScheduler)(nil)
)

type globalTaskScheduler struct {
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	stopMu  sync.RWMutex
	stopped bool
	checkWG sync.WaitGroup

	mu *lock.KeyLock[int64]
	// stateMu is a short leaf mutex serializing transitions across tasks,
	// pendingTasks, runningTasks, localTasks, backoffs, and nextChecks.
	// Lock order when nested: mu -> stateMu. stateMu MUST NEVER be held across
	// worker RPCs, s.mu acquisitions, or arbitrary Task interface methods.
	stateMu      sync.Mutex
	pendingTasks PriorityQueue
	indexSlots   indexSlots
	// Registration outlives Pop, fencing callbacks during the queue-to-pool handoff.
	tasks        *typeutil.ConcurrentMap[int64, Task]
	runningTasks *typeutil.ConcurrentMap[int64, Task]
	localTasks   *typeutil.ConcurrentMap[int64, Task]
	localWG      sync.WaitGroup
	execPool     *conc.Pool[struct{}]
	checkPool    *conc.Pool[struct{}]
	cluster      session.Cluster

	publishSlots chan struct{}
	publishWG    sync.WaitGroup
	// Only the check loop reads and advances this cursor.
	resumeCheckID int64

	// backoffs delays re-dispatch of tasks that failed on a worker. Without
	// it a task that keeps failing (e.g. its object-storage reads are being
	// throttled) is re-sent every TaskScheduleInterval (~100ms), which turns
	// one bad task into a dispatch storm that keeps the store throttled.
	backoffs *typeutil.ConcurrentMap[int64, *taskBackoff]
	// nextChecks throttles repeated QueryTaskOnWorker polls while a task remains
	// InProgress so the 100ms scheduler tick does not hammer DataNodes at ~10 QPS
	// per running task. Entries are cleared whenever the task leaves runningTasks.
	nextChecks        *typeutil.ConcurrentMap[int64, time.Time]
	queryPollInterval time.Duration
	// pendingCancels records CancelTask calls that arrive before a task is
	// enqueued (e.g. compactionInspector.LoadMeta runs before analyzeInspector.Start
	// on DataCoord restart). Protected by stateMu.
	pendingCancels map[int64]struct{}
}

// indexSlots counts reservations and accepted builds together. IDs are owned
// by the current registration under the per-task lock. Never take that lock
// or call a worker while holding mu.
type indexSlots struct {
	mu         sync.Mutex
	active     map[int64]struct{}
	recovering bool
}

// BeginIndexRecovery fences only new capped index dispatches while the
// inspector restores running builds in arbitrary order.
func (s *globalTaskScheduler) BeginIndexRecovery() func() {
	s.indexSlots.mu.Lock()
	s.indexSlots.recovering = true
	s.indexSlots.mu.Unlock()
	return func() {
		s.indexSlots.mu.Lock()
		s.indexSlots.recovering = false
		s.indexSlots.mu.Unlock()
	}
}

func (slots *indexSlots) fullLocked(limit int) bool {
	return limit > 0 && (slots.recovering || len(slots.active) >= limit)
}

func (slots *indexSlots) blocked() bool {
	limit := paramtable.Get().DataCoordCfg.MaxInProgressIndexTasks.GetAsInt()
	slots.mu.Lock()
	defer slots.mu.Unlock()
	return slots.fullLocked(limit)
}

// reserve admits recovered builds unconditionally. Even with no limit, track
// every build so enabling the limit takes effect without a running-task scan.
func (slots *indexSlots) reserve(id int64, recovered bool) (reserved, full bool) {
	slots.mu.Lock()
	defer slots.mu.Unlock()
	limit := paramtable.Get().DataCoordCfg.MaxInProgressIndexTasks.GetAsInt()
	if !recovered && slots.fullLocked(limit) {
		return false, true
	}
	slots.active[id] = struct{}{}
	return true, slots.fullLocked(limit)
}

func (slots *indexSlots) release(task Task) {
	if task.GetTaskType() != taskcommon.Index {
		return
	}
	id := task.GetTaskID()
	slots.mu.Lock()
	delete(slots.active, id)
	slots.mu.Unlock()
}

// taskBackoff records how often a task failed on a worker and when it may be
// dispatched again. Entries are replaced wholesale (copy-on-write) so readers
// never observe a partially updated value.
type taskBackoff struct {
	failures  int
	notBefore time.Time
}

// recordTaskFailureLocked schedules the next dispatch of a failed task with
// exponential backoff: interval * 2^(failures-1), capped at maxInterval.
// Caller must hold s.stateMu. Invokes ZERO methods on Task while holding stateMu.
func (s *globalTaskScheduler) recordTaskFailureLocked(taskID int64) (int, time.Duration, bool) {
	interval := paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.GetAsDuration(time.Second)
	if interval <= 0 {
		return 0, 0, false
	}
	maxInterval := paramtable.Get().DataCoordCfg.TaskRetryBackoffMaxInterval.GetAsDuration(time.Second)

	failures := 1
	if old, ok := s.backoffs.Get(taskID); ok {
		failures = old.failures + 1
	}
	// cap the shift to keep the doubling far away from overflow
	if shift := failures - 1; shift < 30 {
		interval <<= shift
	} else {
		interval = maxInterval
	}
	if maxInterval > 0 && interval > maxInterval {
		interval = maxInterval
	}
	s.backoffs.Insert(taskID, &taskBackoff{
		failures:  failures,
		notBefore: time.Now().Add(interval),
	})
	return failures, interval, true
}

func (s *globalTaskScheduler) logTaskFailure(task Task, failures int, backoff time.Duration) {
	mlog.Info(s.ctx, "task failed on worker, backing off before retry",
		WrapTaskLog(task, mlog.Int("failures", failures), mlog.Duration("backoff", backoff))...)
}

// recordTaskFailure schedules the next dispatch of a failed task with
// exponential backoff: interval * 2^(failures-1), capped at maxInterval.
func (s *globalTaskScheduler) recordTaskFailure(task Task) {
	taskID := heapTaskID(task)
	s.stateMu.Lock()
	failures, backoff, recorded := s.recordTaskFailureLocked(taskID)
	s.stateMu.Unlock()
	if recorded {
		s.logTaskFailure(task, failures, backoff)
	}
}

// taskInBackoffLocked reports whether the task's next dispatch is still delayed.
// Caller must hold s.stateMu. Invokes ZERO methods on Task while holding stateMu.
func (s *globalTaskScheduler) taskInBackoffLocked(taskID int64) bool {
	bo, ok := s.backoffs.Get(taskID)
	return ok && time.Now().Before(bo.notBefore)
}

// taskInBackoff reports whether the task's next dispatch is still delayed.
func (s *globalTaskScheduler) taskInBackoff(task Task) bool {
	taskID := heapTaskID(task)
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.taskInBackoffLocked(taskID)
}

// Each enqueue gets a distinct identity, even if a caller reuses its Task object.
// taskID and taskType are cached at construction so stateMu critical sections
// never invoke arbitrary Task interface methods.
type scheduledTask struct {
	Task
	taskID   int64
	taskType taskcommon.Type
}

func (st *scheduledTask) cachedID() int64 {
	return st.taskID
}

func (st *scheduledTask) GetTaskID() int64 {
	return st.taskID
}

func (st *scheduledTask) GetTaskType() taskcommon.Type {
	return st.taskType
}

func unwrapScheduledTask(t Task) Task {
	if wrapper, ok := t.(*scheduledTask); ok {
		return wrapper.Task
	}
	return t
}

func isTaskCanceled(t Task) bool {
	if c, ok := unwrapScheduledTask(t).(Cancelable); ok {
		return c.IsCanceled()
	}
	return false
}

func hasPendingWorkerDrop(t Task) bool {
	if checker, ok := unwrapScheduledTask(t).(PendingWorkerDropChecker); ok {
		return checker.HasPendingWorkerDrop()
	}
	return false
}

func (s *globalTaskScheduler) isActiveLocked(taskID int64, task Task) bool {
	current, ok := s.tasks.Get(taskID)
	return ok && current == task
}

func (s *globalTaskScheduler) Enqueue(task Task) {
	taskID := task.GetTaskID()
	// Repeated inspection must not wait behind an already registered task's RPC.
	s.stateMu.Lock()
	exists := s.tasks.Contain(taskID)
	s.stateMu.Unlock()
	if exists {
		return
	}
	s.mu.Lock(taskID)
	defer s.mu.Unlock(taskID)
	s.stateMu.Lock()
	if s.tasks.Contain(taskID) {
		s.stateMu.Unlock()
		return
	}
	_, preCanceled := s.pendingCancels[taskID]
	if preCanceled {
		delete(s.pendingCancels, taskID)
	}
	s.stateMu.Unlock()
	if preCanceled {
		if c, ok := unwrapScheduledTask(task).(Cancelable); ok {
			c.Cancel()
		}
	}
	state := task.GetTaskState()
	taskType := task.GetTaskType()
	now := time.Now()
	wrapped := &scheduledTask{
		Task:     task,
		taskID:   taskID,
		taskType: taskType,
	}
	switch state {
	case taskcommon.Init:
		wrapped.SetTaskTime(taskcommon.TimeQueue, now)
	case taskcommon.InProgress, taskcommon.Retry:
		if state == taskcommon.InProgress && taskType == taskcommon.Index {
			s.indexSlots.reserve(taskID, true)
		}
		wrapped.SetTaskTime(taskcommon.TimeStart, now)
	}
	s.stateMu.Lock()
	_, lateCanceled := s.pendingCancels[taskID]
	if lateCanceled {
		delete(s.pendingCancels, taskID)
	}
	switch state {
	case taskcommon.Init:
		s.tasks.Insert(taskID, wrapped)
		s.pendingTasks.Push(wrapped)
	case taskcommon.InProgress, taskcommon.Retry:
		// Retry tasks (including restart-recovered canceled JobStateRetry +
		// NodeID > 0 tasks with pending worker drop) enter runningTasks directly
		// so check() executes QueryTaskOnWorker -> idempotent Drop without
		// consuming worker slots or re-dispatching CreateTaskOnWorker.
		s.tasks.Insert(taskID, wrapped)
		s.runningTasks.Insert(taskID, wrapped)
	}
	s.stateMu.Unlock()
	if lateCanceled {
		if c, ok := unwrapScheduledTask(task).(Cancelable); ok {
			c.Cancel()
		}
	}
	mlog.Info(s.ctx, "task enqueued", WrapTaskLog(wrapped)...)
}

func (s *globalTaskScheduler) GetPendingTaskCount(taskType taskcommon.Type) int {
	return s.pendingTasks.TaskCountByType(taskType)
}

func (s *globalTaskScheduler) registeredByID(taskID int64, task Task) bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.isActiveLocked(taskID, task)
}

// removeTaskLocked clears all scheduler state for taskID.
// Caller must hold s.stateMu.
func (s *globalTaskScheduler) removeTaskLocked(taskID int64) {
	if task, ok := s.tasks.GetAndRemove(taskID); ok {
		s.indexSlots.release(task)
	}
	s.localTasks.Remove(taskID)
	s.pendingTasks.Remove(taskID)
	s.runningTasks.Remove(taskID)
	s.backoffs.Remove(taskID)
	s.nextChecks.Remove(taskID)
}

func (s *globalTaskScheduler) removeIfActiveLocked(taskID int64, task Task) {
	if s.isActiveLocked(taskID, task) {
		s.removeTaskLocked(taskID)
	}
}

func (s *globalTaskScheduler) removeTask(taskID int64) {
	s.stateMu.Lock()
	s.removeTaskLocked(taskID)
	s.stateMu.Unlock()
}

func (s *globalTaskScheduler) RemoveTask(taskID int64) {
	s.mu.Lock(taskID)
	defer s.mu.Unlock(taskID)
	s.removeTask(taskID)
}

// TryRemovePendingTask non-blockingly removes taskID if and only if no
// scheduler callback holds s.mu for taskID and the task is not in runningTasks
// or localTasks. Returns true if the task was removed before dispatch or had
// already exited the scheduler; returns false if a callback is in flight or
// the task is already dispatched/running.
func (s *globalTaskScheduler) TryRemovePendingTask(taskID int64) bool {
	if !s.mu.TryLock(taskID) {
		return false
	}
	defer s.mu.Unlock(taskID)

	s.stateMu.Lock()
	if s.runningTasks.Contain(taskID) || s.localTasks.Contain(taskID) {
		s.stateMu.Unlock()
		return false
	}
	task, exists := s.tasks.Get(taskID)
	s.stateMu.Unlock()
	if !exists {
		return true
	}
	// Never silently remove a task that still retains an unconfirmed worker
	// assignment (e.g., AnalyzeTask whose CreateAnalyze/InProgress save failed
	// and compensatory DropAnalyze timed out).
	if hasPendingWorkerDrop(task) {
		return false
	}

	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.runningTasks.Contain(taskID) || s.localTasks.Contain(taskID) {
		return false
	}
	if !s.isActiveLocked(taskID, task) {
		return !s.tasks.Contain(taskID)
	}
	s.removeTaskLocked(taskID)
	return true
}

// HasTask reports whether taskID is still registered in the scheduler or has
// an in-flight callback that has not yet released s.mu. When HasTask returns
// false, no scheduler callback is accessing the task.
// EnqueuePendingDrop registers a DropConfirmable task that has already reached
// a post-result / terminal state (Finished or Failed) directly into runningTasks
// so check() skips QueryTaskOnWorker and retries DropTaskOnWorkerWithError until
// the worker confirms removal.
func (s *globalTaskScheduler) EnqueuePendingDrop(task Task) {
	taskID := task.GetTaskID()
	taskType := task.GetTaskType()
	s.stateMu.Lock()
	exists := s.tasks.Contain(taskID)
	s.stateMu.Unlock()
	if exists {
		return
	}
	s.mu.Lock(taskID)
	defer s.mu.Unlock(taskID)
	wrapped := &scheduledTask{
		Task:     task,
		taskID:   taskID,
		taskType: taskType,
	}
	s.stateMu.Lock()
	if s.tasks.Contain(taskID) {
		s.stateMu.Unlock()
		return
	}
	s.tasks.Insert(taskID, wrapped)
	s.runningTasks.Insert(taskID, wrapped)
	s.stateMu.Unlock()
	mlog.Info(s.ctx, "task enqueued for pending worker drop", WrapTaskLog(wrapped)...)
}

func (s *globalTaskScheduler) CancelTask(taskID int64) {
	s.stateMu.Lock()
	t, ok := s.tasks.Get(taskID)
	if !ok || t == nil {
		if s.pendingCancels == nil {
			s.pendingCancels = make(map[int64]struct{})
		}
		s.pendingCancels[taskID] = struct{}{}
		s.stateMu.Unlock()
		return
	}
	s.stateMu.Unlock()
	if c, ok := unwrapScheduledTask(t).(Cancelable); ok {
		c.Cancel()
	}
}

func (s *globalTaskScheduler) ClearPendingCancel(taskID int64) {
	s.stateMu.Lock()
	delete(s.pendingCancels, taskID)
	s.stateMu.Unlock()
}

func (s *globalTaskScheduler) HasTask(taskID int64) bool {
	s.stateMu.Lock()
	exists := s.tasks.Contain(taskID)
	s.stateMu.Unlock()
	if exists {
		return true
	}
	if !s.mu.TryLock(taskID) {
		return true
	}
	s.mu.Unlock(taskID)

	s.stateMu.Lock()
	exists = s.tasks.Contain(taskID)
	s.stateMu.Unlock()
	return exists
}

func (s *globalTaskScheduler) AbortAndRemoveTask(taskID int64) {
	s.mu.Lock(taskID)
	defer s.mu.Unlock(taskID)
	s.stateMu.Lock()
	task, ok := s.tasks.Get(taskID)
	inLocal := s.localTasks.Contain(taskID)
	s.stateMu.Unlock()
	if ok && (!inLocal || hasPendingWorkerDrop(task)) {
		task.DropTaskOnWorker(s.cluster)
	}
	s.removeTask(taskID)
}

func (s *globalTaskScheduler) Finalize(taskID int64, cleanup func()) {
	s.mu.Lock(taskID)
	defer s.mu.Unlock(taskID)

	s.removeTask(taskID)
	cleanup()
}

func (s *globalTaskScheduler) Start() {
	dur := paramtable.Get().DataCoordCfg.TaskScheduleInterval.GetAsDuration(time.Millisecond)
	s.wg.Add(3)
	go func() {
		defer s.wg.Done()
		t := time.NewTicker(dur)
		defer t.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-t.C:
				s.schedule()
			}
		}
	}()
	go func() {
		defer s.wg.Done()
		t := time.NewTicker(dur)
		defer t.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-t.C:
				s.check()
			}
		}
	}()
	go func() {
		defer s.wg.Done()
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-t.C:
				s.updateTaskTimeMetrics()
			}
		}
	}()
}

// Stop marks the scheduler stopped and cancels its context under stopMu so
// explicit shutdown is strictly ordered against check and publication
// admission. Callbacks admitted before Stop acquires stopMu may still run
// during shutdown (including terminal worker cleanup) and are drained before
// Stop returns.
func (s *globalTaskScheduler) Stop() {
	s.stopMu.Lock()
	s.stopped = true
	s.cancel()
	s.stopMu.Unlock()
	s.wg.Wait()
	s.checkWG.Wait()
	// All check callbacks have exited and stopped prevents new publications
	// from starting.
	s.publishWG.Wait()
	s.localWG.Wait()
}

func (s *globalTaskScheduler) isStopped() bool {
	s.stopMu.RLock()
	stopped := s.stopped || s.ctx.Err() != nil
	s.stopMu.RUnlock()
	return stopped
}

// enterCheck admits a check round under stopMu so Stop joins every admitted
// round via checkWG before waiting on publishWG.
func (s *globalTaskScheduler) enterCheck() bool {
	s.stopMu.RLock()
	defer s.stopMu.RUnlock()
	if s.stopped || s.ctx.Err() != nil {
		return false
	}
	s.checkWG.Add(1)
	return true
}

// startPublication admits an async publication under stopMu so explicit Stop
// cancellation cannot race ahead of admission. An already admitted callback may
// still execute during shutdown and is drained by publishWG.Wait() in Stop.
func (s *globalTaskScheduler) startPublication(task Task, publish func(), release func()) bool {
	s.stopMu.RLock()
	defer s.stopMu.RUnlock()
	if s.stopped || s.ctx.Err() != nil {
		return false
	}
	s.publishWG.Go(func() {
		defer release()
		publish()
		s.finishCheck(task)
	})
	return true
}

type nodeSlotEntry struct {
	nodeID int64
	slots  *session.WorkerSlots
}

// newNodeSlotHeap builds a max-heap of worker nodes ordered by their available
// slots, so the most-available (least-loaded) node always sits at the top.
func newNodeSlotHeap(workerSlots map[int64]*session.WorkerSlots) typeutil.Heap[*nodeSlotEntry] {
	slots := make([]*nodeSlotEntry, 0, len(workerSlots))
	for nodeID, ws := range workerSlots {
		slots = append(slots, &nodeSlotEntry{
			nodeID: nodeID,
			slots:  ws,
		})
	}
	return typeutil.NewObjectArrayBasedMaximumHeap(slots, func(entry *nodeSlotEntry) int64 {
		return entry.slots.AvailableSlots
	})
}

// pickNode selects the least-loaded node (the one with the most available slots)
// for a task requiring taskSlot slots, instead of the first node that happens to
// fit. Always assigning to the most-available node spreads tasks evenly across
// DataNodes (water-filling on available slots) rather than packing them onto
// whichever node is iterated first.
//
// It returns NullNodeID when no node has any available slot for a positive-slot
// task. Non-positive-slot tasks are scheduled on the most-available node without
// consuming slots. When even the most-available node cannot fully satisfy
// taskSlot, it falls back to that node on a best-effort basis and drains its
// slots, preserving the previous behavior.
//
// The picked node's slots are updated in place; the caller reuses the same heap
// across all tasks in a scheduling round so later picks observe the decremented
// slots.
//
// The method is kept for its callers and tests; the placement itself lives in
// pickNodeFromHeap so nodePicker can share it as its fallback tier.
func (s *globalTaskScheduler) pickNode(slotHeap typeutil.Heap[*nodeSlotEntry], taskSlot int64) int64 {
	return pickNodeFromHeap(slotHeap, taskSlot)
}

func pickNodeFromHeap(slotHeap typeutil.Heap[*nodeSlotEntry], taskSlot int64) int64 {
	if slotHeap.Len() == 0 {
		return NullNodeID
	}
	// Pop the most-available node, mutate its slots, then push it back. An element
	// must not be mutated while it stays in the heap, or the heap order breaks.
	entry := slotHeap.Pop()
	if taskSlot <= 0 {
		slotHeap.Push(entry)
		return entry.nodeID
	}
	if entry.slots.AvailableSlots <= 0 {
		// The most-available node has no slot, so neither does any other node.
		slotHeap.Push(entry)
		return NullNodeID
	}
	if entry.slots.AvailableSlots >= taskSlot {
		entry.slots.AvailableSlots -= taskSlot
	} else {
		// No node can fully satisfy the request; assign to the most-available
		// node on a best-effort basis and drain its slots.
		entry.slots.AvailableSlots = 0
	}
	slotHeap.Push(entry)
	return entry.nodeID
}

func (s *globalTaskScheduler) finishCreate(taskID int64, task Task) {
	state := task.GetTaskState()
	if state == taskcommon.InProgress {
		task.SetTaskTime(taskcommon.TimeStart, time.Now())
	}
	needsWorkerDrop := (state == taskcommon.Finished || state == taskcommon.Failed) && hasPendingWorkerDrop(task)
	canceledRetry := state == taskcommon.Retry && isTaskCanceled(task)
	retryWithPendingDrop := state == taskcommon.Retry && hasPendingWorkerDrop(task)
	var (
		failCount int
		backoff   time.Duration
		recorded  bool
	)
	s.stateMu.Lock()
	if !s.isActiveLocked(taskID, task) {
		s.stateMu.Unlock()
		return
	}
	switch state {
	case taskcommon.Init, taskcommon.Retry:
		if canceledRetry || retryWithPendingDrop {
			failCount, backoff, recorded = s.recordTaskFailureLocked(taskID)
			delay := s.queryPollInterval
			if recorded && backoff > delay {
				delay = backoff
			}
			if delay > 0 {
				s.nextChecks.Insert(taskID, time.Now().Add(delay))
			}
			s.runningTasks.Insert(taskID, task)
		} else {
			s.indexSlots.release(task)
			failCount, backoff, recorded = s.recordTaskFailureLocked(taskID)
			s.pendingTasks.Push(task)
		}
	case taskcommon.InProgress:
		// The task was accepted by the worker and is now in flight.
		// Any accumulated failure count is intentionally kept: reaching
		// InProgress only means a slot happened to be free, not that the
		// cause of earlier failures is gone. If the task fails again the
		// backoff must keep escalating rather than restart from scratch.
		// The entry is cleared only on a terminal state (here and in
		// check()).
		s.runningTasks.Insert(taskID, task)
	case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
		if needsWorkerDrop {
			// Safety valve: a task that reached terminal state while still
			// holding an un-dropped worker assignment MUST go through
			// runningTasks -> DropTaskOnWorkerWithError before unregistering.
			s.backoffs.Remove(taskID)
			s.nextChecks.Remove(taskID)
			s.runningTasks.Insert(taskID, task)
		} else {
			// CreateTaskOnWorker can drive a task straight to a terminal
			// state (e.g. missing meta, unhealthy segment, estimation
			// failure). Such a task leaves the scheduler without ever
			// entering runningTasks, so check()'s terminal-state cleanup
			// never runs. Drop the backoff entry here; otherwise it would
			// leak until datacoord restarts and grow without bound under
			// the very failure storms this backoff exists to relieve.
			s.removeTaskLocked(taskID)
		}
	}
	s.stateMu.Unlock()
	if recorded {
		s.logTaskFailure(task, failCount, backoff)
	}
}

func (s *globalTaskScheduler) schedule() {
	s.stateMu.Lock()
	pendingNum, indexes := s.pendingTasks.Counts()
	s.stateMu.Unlock()
	if pendingNum == 0 {
		return
	}
	indexBlocked := indexes > 0 && s.indexSlots.blocked()
	if indexBlocked {
		pendingNum -= indexes
		if pendingNum == 0 {
			s.completeLocalTasksBehind(0, true)
			return
		}
	}
	nodeSlots := s.cluster.QuerySlot()
	mlog.RatedInfo(s.ctx, rate.Every(blockedRoundLogInterval), "scheduling pending tasks...", mlog.Int("num", pendingNum), mlog.Any("nodeSlots", nodeSlots))

	// Build the picker once per round and reuse it across all picks, so each
	// task is placed on the currently least-loaded node.
	picker := newNodePicker(nodeSlots)
	futures := make([]*conc.Future[struct{}], 0)
	var delayed []Task
	var blockedHead int64
	// Bound the scan to the initial queue size; failure-backoff tasks give way.
	for remaining := pendingNum; remaining > 0; remaining-- {
		var task Task
		if indexBlocked {
			task = s.pendingTasks.PopNonIndex()
		} else {
			task = s.pendingTasks.Pop()
		}
		if task == nil {
			break
		}
		taskID := heapTaskID(task)
		s.mu.RLock(taskID)
		if !s.registeredByID(taskID, task) {
			s.mu.RUnlock(taskID)
			continue
		}
		// Finalize removes registration before metadata cleanup. Also discard
		// tasks that became terminal without an explicit scheduler removal.
		state := task.GetTaskState()
		switch state {
		case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
			needsDrop := (state == taskcommon.Finished || state == taskcommon.Failed) && hasPendingWorkerDrop(task)
			s.stateMu.Lock()
			if s.isActiveLocked(taskID, task) {
				if needsDrop {
					s.backoffs.Remove(taskID)
					s.nextChecks.Remove(taskID)
					s.runningTasks.Insert(taskID, task)
				} else {
					s.removeTaskLocked(taskID)
				}
			}
			s.stateMu.Unlock()
			s.mu.RUnlock(taskID)
			continue
		}
		// A canceled task in Retry (e.g., DataNode reported timeout while
		// Cancel raced with QueryTaskOnWorker) still holds a worker-side result
		// and MUST NOT be dropped without DropTaskOnWorker. Route it straight
		// into runningTasks without consuming worker slots so check() confirms
		// terminal state and calls DropTaskOnWorkerWithError.
		if isTaskCanceled(task) && state == taskcommon.Retry {
			s.stateMu.Lock()
			if s.isActiveLocked(taskID, task) {
				s.backoffs.Remove(taskID)
				s.nextChecks.Remove(taskID)
				s.runningTasks.Insert(taskID, task)
			}
			s.stateMu.Unlock()
			s.mu.RUnlock(taskID)
			continue
		}
		if s.taskInBackoff(task) {
			delayed = append(delayed, task)
			s.mu.RUnlock(taskID)
			continue
		}
		// Any Retry task still retaining a pending worker drop (canceled or not)
		// must bypass slot allocation and move straight into runningTasks so
		// check() confirms worker Drop without stalling on 0 slots or charging
		// nodePicker capacity.
		if state == taskcommon.Retry && hasPendingWorkerDrop(task) {
			s.stateMu.Lock()
			if s.isActiveLocked(taskID, task) {
				s.nextChecks.Remove(taskID)
				s.runningTasks.Insert(taskID, task)
			}
			s.stateMu.Unlock()
			s.mu.RUnlock(taskID)
			continue
		}
		// Canceled Init tasks must not stall behind full worker slots; let
		// CreateTaskOnWorker retire them (or restore runningTasks if a prior
		// worker attempt still needs Query + Drop) without booking worker capacity.
		if isTaskCanceled(task) && state == taskcommon.Init {
			s.mu.RUnlock(taskID)
			future := s.execPool.Submit(func() (struct{}, error) {
				s.mu.RLock(taskID)
				defer s.mu.RUnlock(taskID)
				if !s.registeredByID(taskID, task) {
					return struct{}{}, nil
				}
				switch st := task.GetTaskState(); st {
				case taskcommon.Init:
					task.CreateTaskOnWorker(NullNodeID, s.cluster, taskcommon.Resource{})
					s.finishCreate(taskID, task)
				case taskcommon.Retry:
					s.stateMu.Lock()
					if s.isActiveLocked(taskID, task) {
						s.backoffs.Remove(taskID)
						s.nextChecks.Remove(taskID)
						s.runningTasks.Insert(taskID, task)
					}
					s.stateMu.Unlock()
				default:
					needsDrop := (st == taskcommon.Finished || st == taskcommon.Failed) && hasPendingWorkerDrop(task)
					s.stateMu.Lock()
					if s.isActiveLocked(taskID, task) {
						if needsDrop {
							s.backoffs.Remove(taskID)
							s.nextChecks.Remove(taskID)
							s.runningTasks.Insert(taskID, task)
						} else {
							s.removeTaskLocked(taskID)
						}
					}
					s.stateMu.Unlock()
				}
				return struct{}{}, nil
			})
			futures = append(futures, future)
			continue
		}
		if verifier, ok := unwrapScheduledTask(task).(PrevWorkerVerifier); ok && state == taskcommon.Init && verifier.HasPrevWorkerToVerify() {
			// Verify/adopt any persisted prior worker assignment BEFORE
			// charging nodePicker slots. Running/completed plans are adopted
			// directly into runningTasks even under zero available slots.
			s.stateMu.Lock()
			launched := s.isActiveLocked(taskID, task)
			if launched {
				s.localTasks.Insert(taskID, task)
			}
			s.stateMu.Unlock()
			s.mu.RUnlock(taskID)
			if launched {
				future := s.execPool.Submit(func() (struct{}, error) {
					s.runPrevWorkerVerify(taskID, task, verifier)
					return struct{}{}, nil
				})
				futures = append(futures, future)
			}
			continue
		}
		if local, ok := unwrapScheduledTask(task).(CoordinatorTask); ok && task.GetTaskState() == taskcommon.Init && local.CanCompleteOnCoordinator() {
			// Keep ownership while completion runs, but do not await its metadata
			// writes in this scheduling round or charge worker resources for it.
			s.stateMu.Lock()
			launched := s.isActiveLocked(taskID, task)
			if launched {
				s.localTasks.Insert(taskID, task)
			}
			s.stateMu.Unlock()
			s.mu.RUnlock(taskID)
			if launched {
				s.completeOnCoordinator(task, local)
			}
			continue
		}
		// Reserve before pricing or charging the picker. A queued Create already
		// occupies a slot, even if its worker RPC has not started yet.
		isIndex := task.GetTaskType() == taskcommon.Index
		if isIndex {
			reserved, full := s.indexSlots.reserve(taskID, false)
			if full {
				// Skip the remaining index heap, including any tasks in backoff.
				indexBlocked = true
				total, queuedIndexes := s.pendingTasks.Counts()
				remaining = min(remaining, 1+total-queuedIndexes)
			}
			if !reserved {
				s.stateMu.Lock()
				if s.isActiveLocked(taskID, task) {
					s.pendingTasks.Push(task)
				}
				s.stateMu.Unlock()
				s.mu.RUnlock(taskID)
				continue
			}
		}
		taskSlot := task.GetTaskSlot()
		// Price once per round and reuse: the placement decision and the log
		// below must agree, and a family that walks meta on a cache miss would
		// otherwise pay for the walk twice.
		//
		// A family that cannot resolve its inputs yet answers with an upper
		// bound, not the floor, and is placed when capacity fits. Waiting for an
		// exact price instead would strand any task whose inputs are gone for
		// good. CoordinatorTask handles local completion before this point; other
		// families still retire obsolete work in CreateTaskOnWorker.
		resource := task.GetTaskResource()
		// A task the worker bounds to a share of its memory is charged that
		// bound on each node, not its estimate (NodeMemoryBounded).
		memoryShare := nodeMemoryShare(unwrapScheduledTask(task))
		nodeID, chargedResource := picker.PickBounded(taskSlot, resource, memoryShare)
		if nodeID == NullNodeID {
			// Preserve task-ID order when capacity is insufficient. Later small
			// tasks must not consume memory that this waiting task needs.
			s.stateMu.Lock()
			s.indexSlots.release(task)
			pendingBehind := s.pendingTasks.TaskCount()
			if s.isActiveLocked(taskID, task) {
				s.pendingTasks.Push(task)
			}
			s.stateMu.Unlock()
			mlog.RatedInfo(s.ctx, rate.Every(blockedRoundLogInterval),
				"task does not fit any worker now, worker dispatch paused for this round",
				WrapTaskLog(task,
					mlog.Int64("taskSlot", taskSlot),
					mlog.Stringer("resource", resource),
					mlog.Float64("nodeMemoryShare", memoryShare),
					mlog.Int("pendingBehind", pendingBehind),
					mlog.Any("resourceNodes", picker.remaining()))...)
			s.mu.RUnlock(taskID)
			blockedHead = taskID
			indexBlocked = s.indexSlots.blocked()
			break
		}
		s.mu.RUnlock(taskID)
		future := s.execPool.Submit(func() (struct{}, error) {
			s.mu.RLock(taskID)
			defer s.mu.RUnlock(taskID)
			if !s.registeredByID(taskID, task) {
				return struct{}{}, nil
			}
			mlog.Info(s.ctx, "processing task...",
				WrapTaskLog(task, mlog.Stringer("resource", chargedResource))...)
			// A recovered Retry may still be running on the previous worker.
			// Only a reset to Init authorizes a new assignment.
			switch st := task.GetTaskState(); st {
			case taskcommon.Init:
				task.CreateTaskOnWorker(nodeID, s.cluster, chargedResource)
				s.finishCreate(taskID, task)
			case taskcommon.Retry:
				_, isDropConfirmable := unwrapScheduledTask(task).(DropConfirmable)
				if isTaskCanceled(task) || isDropConfirmable {
					s.stateMu.Lock()
					if s.isActiveLocked(taskID, task) {
						s.backoffs.Remove(taskID)
						s.nextChecks.Remove(taskID)
						s.runningTasks.Insert(taskID, task)
					}
					s.stateMu.Unlock()
				} else {
					s.stateMu.Lock()
					s.removeIfActiveLocked(taskID, task)
					s.stateMu.Unlock()
				}
			default:
				needsDrop := (st == taskcommon.Finished || st == taskcommon.Failed) && hasPendingWorkerDrop(task)
				s.stateMu.Lock()
				if s.isActiveLocked(taskID, task) {
					if needsDrop {
						s.backoffs.Remove(taskID)
						s.nextChecks.Remove(taskID)
						s.runningTasks.Insert(taskID, task)
					} else {
						s.removeTaskLocked(taskID)
					}
				}
				s.stateMu.Unlock()
			}
			return struct{}{}, nil
		})
		if isIndex && future.Done() && !future.OK() {
			// A closed pool rejects submission without invoking the callback.
			s.mu.Lock(taskID)
			s.stateMu.Lock()
			if s.isActiveLocked(taskID, task) {
				s.indexSlots.release(task)
				s.pendingTasks.Push(task)
			}
			s.stateMu.Unlock()
			s.mu.Unlock(taskID)
			break
		}
		futures = append(futures, future)
	}
	if blockedHead != 0 || (indexBlocked && s.GetPendingTaskCount(taskcommon.Index) > 0) {
		s.completeLocalTasksBehind(blockedHead, indexBlocked)
	}
	for _, task := range delayed {
		taskID := heapTaskID(task)
		s.mu.RLock(taskID)
		if s.registeredByID(taskID, task) {
			state := task.GetTaskState()
			needsDrop := (state == taskcommon.Finished || state == taskcommon.Failed) && hasPendingWorkerDrop(task)
			s.stateMu.Lock()
			if s.isActiveLocked(taskID, task) {
				switch state {
				case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
					if needsDrop {
						s.backoffs.Remove(taskID)
						s.nextChecks.Remove(taskID)
						s.runningTasks.Insert(taskID, task)
					} else {
						s.removeTaskLocked(taskID)
					}
				default:
					s.pendingTasks.Push(task)
				}
			}
			s.stateMu.Unlock()
		}
		s.mu.RUnlock(taskID)
	}
	_ = conc.AwaitAll(futures...)
}

// Leave waiting worker tasks in the priority queue so cancellation, metrics and
// the next scheduling round still see them while local completions run.
func (s *globalTaskScheduler) completeLocalTasksBehind(headID int64, indexBlocked bool) {
	if indexBlocked {
		_, pendingIndexes := s.pendingTasks.Counts()
		mlog.RatedInfo(s.ctx, rate.Every(blockedRoundLogInterval), "index dispatch paused by admission control",
			mlog.Int("pendingIndexTasks", pendingIndexes),
			mlog.Int("maxInProgressIndexTasks", paramtable.Get().DataCoordCfg.MaxInProgressIndexTasks.GetAsInt()))
	}
	for _, id := range s.pendingTasks.LocalCandidates(indexBlocked, headID != 0) {
		if !indexBlocked && id <= headID {
			continue
		}
		// A capped build may be in the middle of an Abort RPC. This
		// opportunistic pass must not wait for it before the next round.
		if indexBlocked {
			if !s.mu.TryLock(id) {
				continue
			}
		} else {
			s.mu.Lock(id)
		}
		s.stateMu.Lock()
		task := s.pendingTasks.Get(id)
		active := task != nil && s.isActiveLocked(id, task)
		inBackoff := active && s.taskInBackoffLocked(id)
		s.stateMu.Unlock()
		if !active {
			s.mu.Unlock(id)
			continue
		}
		if indexBlocked && headID != 0 && task.GetTaskType() != taskcommon.Index && id <= headID {
			s.mu.Unlock(id)
			continue
		}
		state := task.GetTaskState()
		switch state {
		case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
			// Terminal tasks behind a slot-blocked head must never be starved:
			// route tasks with pending worker drops to runningTasks and
			// unregister tasks without worker state immediately.
			needsDrop := (state == taskcommon.Finished || state == taskcommon.Failed) && hasPendingWorkerDrop(task)
			s.stateMu.Lock()
			if s.isActiveLocked(id, task) {
				s.pendingTasks.Remove(id)
				if needsDrop {
					s.backoffs.Remove(id)
					s.nextChecks.Remove(id)
					s.runningTasks.Insert(id, task)
				} else {
					s.removeTaskLocked(id)
				}
			}
			s.stateMu.Unlock()
			s.mu.Unlock(id)
			continue
		}
		if isTaskCanceled(task) && state == taskcommon.Retry {
			s.stateMu.Lock()
			if s.isActiveLocked(id, task) {
				s.pendingTasks.Remove(id)
				s.backoffs.Remove(id)
				s.nextChecks.Remove(id)
				s.runningTasks.Insert(id, task)
			}
			s.stateMu.Unlock()
			s.mu.Unlock(id)
			continue
		}
		if inBackoff {
			s.mu.Unlock(id)
			continue
		}
		if state == taskcommon.Retry && hasPendingWorkerDrop(task) {
			s.stateMu.Lock()
			if s.isActiveLocked(id, task) {
				s.pendingTasks.Remove(id)
				s.nextChecks.Remove(id)
				s.runningTasks.Insert(id, task)
			}
			s.stateMu.Unlock()
			s.mu.Unlock(id)
			continue
		}
		if isTaskCanceled(task) && state == taskcommon.Init {
			s.stateMu.Lock()
			launched := s.isActiveLocked(id, task)
			if launched {
				s.pendingTasks.Remove(id)
			}
			s.stateMu.Unlock()
			s.mu.Unlock(id)
			if launched {
				s.retireCanceledPendingTask(id, task)
			}
			continue
		}
		if verifier, ok := unwrapScheduledTask(task).(PrevWorkerVerifier); ok && state == taskcommon.Init && verifier.HasPrevWorkerToVerify() {
			s.stateMu.Lock()
			launched := s.isActiveLocked(id, task)
			if launched {
				s.pendingTasks.Remove(id)
				s.localTasks.Insert(id, task)
			}
			s.stateMu.Unlock()
			s.mu.Unlock(id)
			if launched {
				s.localWG.Add(1)
				s.execPool.Submit(func() (struct{}, error) {
					defer s.localWG.Done()
					s.runPrevWorkerVerify(id, task, verifier)
					return struct{}{}, nil
				})
			}
			continue
		}
		local, ok := unwrapScheduledTask(task).(CoordinatorTask)
		if !ok || state != taskcommon.Init || !local.CanCompleteOnCoordinator() {
			s.mu.Unlock(id)
			continue
		}
		s.stateMu.Lock()
		launched := s.isActiveLocked(id, task)
		if launched {
			s.pendingTasks.Remove(id)
			s.localTasks.Insert(id, task)
		}
		s.stateMu.Unlock()
		s.mu.Unlock(id)
		if launched {
			s.completeOnCoordinator(task, local)
		}
	}
}

func (s *globalTaskScheduler) runPrevWorkerVerify(taskID int64, task Task, verifier PrevWorkerVerifier) {
	s.mu.RLock(taskID)
	defer s.mu.RUnlock(taskID)
	s.stateMu.Lock()
	curLocal, ok := s.localTasks.Get(taskID)
	valid := ok && curLocal == task && s.isActiveLocked(taskID, task)
	s.stateMu.Unlock()
	if !valid {
		return
	}

	var clearedReady bool
	if task.GetTaskState() == taskcommon.Init {
		if isTaskCanceled(task) {
			task.CreateTaskOnWorker(NullNodeID, s.cluster, taskcommon.Resource{})
		} else if verifier.HasPrevWorkerToVerify() {
			clearedReady = !verifier.VerifyPrevWorker(s.cluster)
		} else {
			clearedReady = true
		}
	}

	state := task.GetTaskState()
	if state == taskcommon.InProgress {
		task.SetTaskTime(taskcommon.TimeStart, time.Now())
	}
	needsWorkerDrop := (state == taskcommon.Finished || state == taskcommon.Failed) && hasPendingWorkerDrop(task)
	canceledRetry := state == taskcommon.Retry && isTaskCanceled(task)
	var (
		failCount int
		backoff   time.Duration
		recorded  bool
	)
	s.stateMu.Lock()
	if cur, exists := s.localTasks.Get(taskID); exists && cur == task {
		s.localTasks.Remove(taskID)
	}
	if !s.isActiveLocked(taskID, task) {
		s.stateMu.Unlock()
		return
	}
	switch state {
	case taskcommon.Init, taskcommon.Retry:
		if canceledRetry {
			s.backoffs.Remove(taskID)
			s.nextChecks.Remove(taskID)
			s.runningTasks.Insert(taskID, task)
		} else {
			if !clearedReady {
				failCount, backoff, recorded = s.recordTaskFailureLocked(taskID)
			}
			s.pendingTasks.Push(task)
		}
	case taskcommon.InProgress:
		s.runningTasks.Insert(taskID, task)
	case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
		if needsWorkerDrop {
			s.backoffs.Remove(taskID)
			s.nextChecks.Remove(taskID)
			s.runningTasks.Insert(taskID, task)
		} else {
			s.removeTaskLocked(taskID)
		}
	}
	s.stateMu.Unlock()
	if recorded {
		s.logTaskFailure(task, failCount, backoff)
	}
}

func (s *globalTaskScheduler) retireCanceledPendingTask(taskID int64, task Task) {
	s.localWG.Add(1)
	s.execPool.Submit(func() (struct{}, error) {
		defer s.localWG.Done()
		s.mu.RLock(taskID)
		defer s.mu.RUnlock(taskID)
		if !s.registeredByID(taskID, task) {
			return struct{}{}, nil
		}
		switch st := task.GetTaskState(); st {
		case taskcommon.Init:
			task.CreateTaskOnWorker(NullNodeID, s.cluster, taskcommon.Resource{})
			s.finishCreate(taskID, task)
		case taskcommon.Retry:
			s.stateMu.Lock()
			if s.isActiveLocked(taskID, task) {
				s.backoffs.Remove(taskID)
				s.nextChecks.Remove(taskID)
				s.runningTasks.Insert(taskID, task)
			}
			s.stateMu.Unlock()
		default:
			needsDrop := (st == taskcommon.Finished || st == taskcommon.Failed) && hasPendingWorkerDrop(task)
			s.stateMu.Lock()
			if s.isActiveLocked(taskID, task) {
				if needsDrop {
					s.backoffs.Remove(taskID)
					s.nextChecks.Remove(taskID)
					s.runningTasks.Insert(taskID, task)
				} else {
					s.removeTaskLocked(taskID)
				}
			}
			s.stateMu.Unlock()
		}
		return struct{}{}, nil
	})
}

// completeOnCoordinator owns the task until persistence finishes. Finalize and
// AbortAndRemoveTask serialize with this callback through the per-task lock.
func (s *globalTaskScheduler) completeOnCoordinator(task Task, local CoordinatorTask) {
	taskID := heapTaskID(task)
	s.localWG.Add(1)
	s.execPool.Submit(func() (struct{}, error) {
		defer s.localWG.Done()
		s.mu.Lock(taskID)
		defer s.mu.Unlock(taskID)
		s.stateMu.Lock()
		current, ok := s.localTasks.Get(taskID)
		valid := ok && current == task && s.isActiveLocked(taskID, task)
		s.stateMu.Unlock()
		if !valid {
			return struct{}{}, nil
		}
		ctx, cancel := context.WithTimeout(s.ctx, paramtable.Get().DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second))
		defer cancel()
		outcome := local.CompleteOnCoordinator(ctx, s.cluster)

		var (
			failCount int
			backoff   time.Duration
			recorded  bool
		)
		s.stateMu.Lock()
		if curLocal, exists := s.localTasks.Get(taskID); exists && curLocal == task {
			s.localTasks.Remove(taskID)
		}
		if !s.isActiveLocked(taskID, task) {
			s.stateMu.Unlock()
			return struct{}{}, nil
		}
		switch outcome {
		case LocalCompleted:
			s.removeTaskLocked(taskID)
		case LocalRetry:
			failCount, backoff, recorded = s.recordTaskFailureLocked(taskID)
			s.pendingTasks.Push(task)
		case LocalNeedsWorker:
			s.pendingTasks.Push(task)
		}
		s.stateMu.Unlock()
		if recorded {
			s.logTaskFailure(task, failCount, backoff)
		}
		return struct{}{}, nil
	})
}

func (s *globalTaskScheduler) check() {
	s.stateMu.Lock()
	if s.runningTasks.Len() <= 0 {
		s.stateMu.Unlock()
		return
	}
	tasks := s.runningTasks.Values()
	s.stateMu.Unlock()
	s.checkTasks(tasks)
}

func (s *globalTaskScheduler) checkTasks(tasks []Task) {
	if !s.enterCheck() {
		return
	}
	defer s.checkWG.Done()

	now := time.Now()
	start := 0
	due := tasks[:0]
	s.stateMu.Lock()
	for _, task := range tasks {
		id := heapTaskID(task)
		if id == s.resumeCheckID {
			start = len(due)
		}
		if next, ok := s.nextChecks.Get(id); ok && now.Before(next) {
			continue
		}
		due = append(due, task)
	}
	s.stateMu.Unlock()
	if len(due) == 0 {
		return
	}
	mlog.Info(s.ctx, "check running tasks", mlog.Int("num", len(due)), mlog.Int("total", len(tasks)))

	s.resumeCheckID = 0
	futures := make([]*conc.Future[struct{}], 0, min(len(due), cap(s.publishSlots)))
	for i := range due {
		task := due[(start+i)%len(due)]
		publisher, async := unwrapScheduledTask(task).(PublishingTask)
		if async {
			// Reserve before polling so a full publisher never blocks a check
			// worker or leaves a fetched result waiting in an unbounded queue.
			if s.resumeCheckID != 0 {
				continue
			}
			select {
			case s.publishSlots <- struct{}{}:
			default:
				// A stable snapshot can otherwise let the same failing tasks
				// monopolize every round. Still visit all other task families.
				s.resumeCheckID = heapTaskID(task)
				continue
			}
		}
		future := s.checkPool.Submit(func() (struct{}, error) {
			if async {
				s.checkPublishingTask(task, publisher)
				return struct{}{}, nil
			}
			taskID := heapTaskID(task)
			s.mu.RLock(taskID)
			defer s.mu.RUnlock(taskID)
			if s.registeredByID(taskID, task) && !s.isStopped() {
				state := task.GetTaskState()
				_, canConfirmDrop := unwrapScheduledTask(task).(DropConfirmable)
				// Terminal tasks retry worker cleanup without replaying result publication.
				if !canConfirmDrop || (state != taskcommon.None && state != taskcommon.Finished && state != taskcommon.Failed) {
					task.QueryTaskOnWorker(s.cluster)
				}
				// Stop waits for admitted queries to finish terminal cleanup.
				s.finishCheck(task)
			}
			return struct{}{}, nil
		})
		futures = append(futures, future)
	}
	_ = conc.BlockOnAll(futures...)
}

func (s *globalTaskScheduler) checkPublishingTask(task Task, publisher PublishingTask) {
	id := heapTaskID(task)
	// A previous round may still be publishing, even with a remover waiting
	// for the same key. Neither may hold up a shared check worker.
	if !s.mu.TryLock(id) {
		<-s.publishSlots
		return
	}
	release := func() {
		s.mu.Unlock(id)
		<-s.publishSlots
	}
	current, running := s.runningTasks.Get(id)
	next, _ := s.nextChecks.Get(id)
	if s.isStopped() || !running || current != task || !s.registeredByID(id, task) || time.Now().Before(next) {
		release()
		return
	}
	publish := publisher.QueryTaskForPublication(s.cluster)
	if publish == nil {
		defer release()
		// A nil callback means the poll handled any state transition
		// synchronously; finish terminal worker cleanup even if Stop canceled
		// the scheduler while the query was in flight.
		s.finishCheck(task)
		return
	}

	// Transfer the lock with the result. Removal and replacement must drain
	// publication and worker cleanup just as they drain an in-flight query.
	if !s.startPublication(task, publish, release) {
		release()
	}
}

func (s *globalTaskScheduler) finishCheck(task Task) {
	taskID := heapTaskID(task)
	state := task.GetTaskState()
	dropFailed := false
	if state == taskcommon.Finished || state == taskcommon.Failed {
		task.SetTaskTime(taskcommon.TimeEnd, time.Now())
		if dropConfirmable, ok := unwrapScheduledTask(task).(DropConfirmable); ok {
			if err := dropConfirmable.DropTaskOnWorkerWithError(s.cluster); err != nil {
				dropFailed = true
				mlog.Warn(s.ctx, "failed to drop task on worker, keeping tracked for retry",
					WrapTaskLog(task, mlog.Err(err))...)
			}
		} else {
			task.DropTaskOnWorker(s.cluster)
		}
	}

	retryInRunning := state == taskcommon.Retry && (isTaskCanceled(task) || hasPendingWorkerDrop(task))
	var (
		failCount int
		backoff   time.Duration
		recorded  bool
	)
	s.stateMu.Lock()
	if !s.isActiveLocked(taskID, task) {
		s.stateMu.Unlock()
		return
	}
	switch {
	case dropFailed || retryInRunning:
		failCount, backoff, recorded = s.recordTaskFailureLocked(taskID)
		delay := max(s.queryPollInterval, backoff)
		if delay > 0 {
			s.nextChecks.Insert(taskID, time.Now().Add(delay))
		}
	case state == taskcommon.None || state == taskcommon.Finished || state == taskcommon.Failed:
		s.removeTaskLocked(taskID)
	case (state == taskcommon.Init || state == taskcommon.Retry) && !s.isStopped():
		s.indexSlots.release(task)
		failCount, backoff, recorded = s.recordTaskFailureLocked(taskID)
		s.runningTasks.Remove(taskID)
		s.nextChecks.Remove(taskID)
		s.pendingTasks.Push(task)
	default:
		if state == taskcommon.InProgress && task.GetTaskType() == taskcommon.Index {
			// A recovered index can resume InProgress while publication retries.
			s.indexSlots.reserve(taskID, true)
		}
		if s.queryPollInterval > 0 {
			s.nextChecks.Insert(taskID, time.Now().Add(s.queryPollInterval))
		}
	}
	s.stateMu.Unlock()
	if recorded {
		s.logTaskFailure(task, failCount, backoff)
	}
}

func (s *globalTaskScheduler) updateTaskTimeMetrics() {
	type queueStats struct {
		maxWait   time.Duration
		oldestID  int64
		slowCount int
	}
	slowThreshold := paramtable.Get().DataCoordCfg.TaskSlowThreshold.GetAsDuration(time.Second)
	var (
		taskNumByTypeAndState = make(map[string]map[string]int64) // taskType => [taskState => taskNum]
		queues                = make(map[taskcommon.Type]*queueStats)
		maxTaskRunningTime    = make(map[string]int64)
	)

	for _, taskType := range taskcommon.TypeList {
		taskNumByTypeAndState[taskType] = make(map[string]int64)
	}

	collectPendingMetricsFunc := func(taskID int64) {
		s.stateMu.Lock()
		task := s.pendingTasks.Get(taskID)
		s.stateMu.Unlock()
		if task == nil {
			return
		}

		s.mu.Lock(taskID)
		defer s.mu.Unlock(taskID)
		if !s.registeredByID(taskID, task) {
			return
		}

		taskType := task.GetTaskType()

		queueingTime := time.Since(task.GetTaskTime(taskcommon.TimeQueue))
		stats := queues[taskType]
		if stats == nil {
			stats = &queueStats{}
			queues[taskType] = stats
		}
		if queueingTime > stats.maxWait {
			stats.maxWait = queueingTime
			stats.oldestID = taskID
		}
		if queueingTime > slowThreshold {
			stats.slowCount++
		}

		taskNumByTypeAndState[taskType][task.GetTaskState().String()]++
		metrics.TaskVersion.WithLabelValues(taskType).Observe(float64(task.GetTaskVersion()))
	}

	collectRunningMetricsFunc := func(task Task) {
		taskID := heapTaskID(task)
		s.mu.Lock(taskID)
		defer s.mu.Unlock(taskID)
		if !s.registeredByID(taskID, task) {
			return
		}

		taskType := task.GetTaskType()

		runningTime := time.Since(task.GetTaskTime(taskcommon.TimeStart))
		if runningTime > slowThreshold {
			mlog.Warn(s.ctx, "task running time is too long", mlog.FieldTaskID(taskID),
				mlog.Int64("running time(ms)", runningTime.Milliseconds()))
		}

		maxRunningTime, ok := maxTaskRunningTime[taskType]
		if !ok || maxRunningTime < runningTime.Milliseconds() {
			maxTaskRunningTime[taskType] = runningTime.Milliseconds()
		}

		taskNumByTypeAndState[taskType][task.GetTaskState().String()]++
	}

	s.stateMu.Lock()
	taskIDs := s.pendingTasks.TaskIDs()
	allRunningTasks := s.runningTasks.Values()
	s.stateMu.Unlock()

	for _, taskID := range taskIDs {
		collectPendingMetricsFunc(taskID)
	}

	for _, task := range allRunningTasks {
		collectRunningMetricsFunc(task)
	}

	for taskType, stats := range queues {
		metrics.DataCoordTaskExecuteLatency.
			WithLabelValues(taskType, metrics.Pending).Observe(float64(stats.maxWait.Milliseconds()))

		// A slot can be free briefly between check and schedule. Bound the
		// warning to one per type per metrics tick even in that window.
		if stats.slowCount == 0 || (taskType == taskcommon.Index && s.indexSlots.blocked()) {
			continue
		}
		mlog.Warn(s.ctx, "task queueing time is too long", mlog.String("taskType", taskType),
			mlog.Int("slowTaskCount", stats.slowCount), mlog.FieldTaskID(stats.oldestID),
			mlog.Int64("queueing time(ms)", stats.maxWait.Milliseconds()))
	}

	for taskType, runningTime := range maxTaskRunningTime {
		metrics.DataCoordTaskExecuteLatency.
			WithLabelValues(taskType, metrics.Executing).Observe(float64(runningTime))
	}

	metrics.TaskNumInGlobalScheduler.Reset()
	for taskType, taskNumByState := range taskNumByTypeAndState {
		for taskState, taskNum := range taskNumByState {
			metrics.TaskNumInGlobalScheduler.WithLabelValues(taskType, taskState).Set(float64(taskNum))
		}
	}
}

func NewGlobalTaskScheduler(ctx context.Context, cluster session.Cluster) GlobalScheduler {
	execPool := conc.NewPool[struct{}](schedulerConcurrency)
	checkPool := conc.NewPool[struct{}](schedulerConcurrency)
	ctx1, cancel := context.WithCancel(ctx)
	return &globalTaskScheduler{
		ctx:               ctx1,
		cancel:            cancel,
		wg:                sync.WaitGroup{},
		mu:                lock.NewKeyLock[int64](),
		pendingTasks:      NewPriorityQueuePolicy(),
		indexSlots:        indexSlots{active: make(map[int64]struct{})},
		tasks:             typeutil.NewConcurrentMap[int64, Task](),
		runningTasks:      typeutil.NewConcurrentMap[int64, Task](),
		localTasks:        typeutil.NewConcurrentMap[int64, Task](),
		execPool:          execPool,
		checkPool:         checkPool,
		publishSlots:      make(chan struct{}, schedulerConcurrency),
		cluster:           cluster,
		backoffs:          typeutil.NewConcurrentMap[int64, *taskBackoff](),
		nextChecks:        typeutil.NewConcurrentMap[int64, time.Time](),
		queryPollInterval: taskQueryPollInterval,
		pendingCancels:    make(map[int64]struct{}),
	}
}
