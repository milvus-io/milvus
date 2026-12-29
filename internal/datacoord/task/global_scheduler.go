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
	"sync/atomic"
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
	// GetPendingTaskCount returns the number of pending tasks of the given type.
	// Index builds remain pending across Pop, including dispatch and local
	// completion, until accepted by a worker or removed.
	// The queue is shared by every task type, so callers that gate admission for
	// one kind of work must scope the count to that kind, otherwise an unrelated
	// backlog starves them. Tasks waiting on a retry backoff deadline ARE counted:
	// they still occupy queue depth, and excluding them would let a worker-side
	// failure storm silently disable the caller's admission gate.
	GetPendingTaskCount(taskType taskcommon.Type) int

	Start()
	Stop()
}

// RecoveryGate lets an inspector pause capped dispatch for its task type until
// it has restored all running tasks. BeginRecovery returns the release function.
type RecoveryGate interface {
	BeginRecovery(taskType taskcommon.Type) func()
}

// ClusterProvider optionally exposes the scheduler's worker cluster so
// inspectors can execute rate-limited background reconciliation or idempotent
// worker drops outside the scheduler's execution admission budget.
type ClusterProvider interface {
	Cluster() session.Cluster
}

var (
	_ GlobalScheduler = (*globalTaskScheduler)(nil)
	_ RecoveryGate    = (*globalTaskScheduler)(nil)
	_ ClusterProvider = (*globalTaskScheduler)(nil)
)

type publishLane struct {
	slots chan struct{}
	// sem optionally caps concurrent async publication executions inside
	// publishWG (never checkPool) so one task family cannot monopolize shared
	// manifest commit capacity.
	sem chan struct{}
	// Only the check loop reads and advances this cursor.
	resumeCheckID int64
}

type globalTaskScheduler struct {
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	stopMu  sync.RWMutex
	stopped bool
	checkWG sync.WaitGroup

	mu           *lock.KeyLock[int64]
	pendingTasks PriorityQueue
	indexSlots   *taskSlotTracker
	statsSlots   *taskSlotTracker
	// Count registered index builds outside runningTasks. Heap membership is
	// transient: a scheduling round can pop the entire backoff backlog.
	pendingIndexes atomic.Int64
	// Registration outlives Pop, fencing callbacks during the queue-to-pool handoff.
	tasks        *typeutil.ConcurrentMap[int64, Task]
	runningTasks *typeutil.ConcurrentMap[int64, Task]
	localTasks   *typeutil.ConcurrentMap[int64, Task]
	localWG      sync.WaitGroup
	execPool     *conc.Pool[struct{}]
	checkPool    *conc.Pool[struct{}]
	cluster      session.Cluster

	indexPublish   publishLane
	statsPublish   publishLane
	defaultPublish publishLane
	publishWG      sync.WaitGroup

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
}

// taskSlotTracker counts reservations and accepted running tasks together for
// one task type. IDs are owned by the current registration under the per-task
// lock. Never take that lock or call a worker while holding mu.
type taskSlotTracker struct {
	mu         sync.Mutex
	active     map[int64]struct{}
	recovering int
	limit      func() int
}

func newTaskSlotTracker(limit func() int) *taskSlotTracker {
	return &taskSlotTracker{
		active: make(map[int64]struct{}),
		limit:  limit,
	}
}

func (s *globalTaskScheduler) slotTracker(taskType taskcommon.Type) *taskSlotTracker {
	switch taskType {
	case taskcommon.Index:
		return s.indexSlots
	case taskcommon.Stats:
		return s.statsSlots
	default:
		return nil
	}
}

func (s *globalTaskScheduler) publishLaneFor(taskType taskcommon.Type) *publishLane {
	switch taskType {
	case taskcommon.Index:
		return &s.indexPublish
	case taskcommon.Stats:
		return &s.statsPublish
	default:
		return &s.defaultPublish
	}
}

// BeginRecovery fences only new capped dispatches for taskType while its
// inspector restores running tasks in arbitrary order.
func (s *globalTaskScheduler) BeginRecovery(taskType taskcommon.Type) func() {
	tracker := s.slotTracker(taskType)
	if tracker == nil {
		return func() {}
	}
	return tracker.beginRecovery()
}

func (slots *taskSlotTracker) beginRecovery() func() {
	slots.mu.Lock()
	slots.recovering++
	slots.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			slots.mu.Lock()
			slots.recovering--
			slots.mu.Unlock()
		})
	}
}

func (slots *taskSlotTracker) fullLocked(limit int) bool {
	return limit > 0 && (slots.recovering > 0 || len(slots.active) >= limit)
}

func (slots *taskSlotTracker) blocked() bool {
	limit := slots.limit()
	slots.mu.Lock()
	defer slots.mu.Unlock()
	return slots.fullLocked(limit)
}

// reserve admits recovered tasks unconditionally. Even with no limit, track
// every task so enabling the limit takes effect without a running-task scan.
func (slots *taskSlotTracker) reserve(id int64, recovered bool) (reserved, full bool) {
	slots.mu.Lock()
	defer slots.mu.Unlock()
	limit := slots.limit()
	if !recovered && slots.fullLocked(limit) {
		return false, true
	}
	slots.active[id] = struct{}{}
	return true, slots.fullLocked(limit)
}

func (slots *taskSlotTracker) release(id int64) {
	slots.mu.Lock()
	delete(slots.active, id)
	slots.mu.Unlock()
}

func (s *globalTaskScheduler) reserveRecoveredSlot(task Task) {
	if tracker := s.slotTracker(task.GetTaskType()); tracker != nil {
		tracker.reserve(task.GetTaskID(), true)
	}
}

func (s *globalTaskScheduler) releaseSlot(task Task) {
	if tracker := s.slotTracker(task.GetTaskType()); tracker != nil {
		tracker.release(task.GetTaskID())
	}
}

func (s *globalTaskScheduler) isTypeBlocked(taskType taskcommon.Type) bool {
	if tracker := s.slotTracker(taskType); tracker != nil {
		return tracker.blocked()
	}
	return false
}

// taskBackoff records how often a task failed on a worker and when it may be
// dispatched again. Entries are replaced wholesale (copy-on-write) so readers
// never observe a partially updated value.
type taskBackoff struct {
	failures  int
	notBefore time.Time
}

// recordTaskFailure schedules the next dispatch of a failed task with
// exponential backoff: interval * 2^(failures-1), capped at maxInterval.
func (s *globalTaskScheduler) recordTaskFailure(task Task) {
	interval := paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.GetAsDuration(time.Second)
	if interval <= 0 {
		return
	}
	maxInterval := paramtable.Get().DataCoordCfg.TaskRetryBackoffMaxInterval.GetAsDuration(time.Second)

	failures := 1
	if old, ok := s.backoffs.Get(task.GetTaskID()); ok {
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
	s.backoffs.Insert(task.GetTaskID(), &taskBackoff{
		failures:  failures,
		notBefore: time.Now().Add(interval),
	})
	mlog.Info(s.ctx, "task failed on worker, backing off before retry",
		WrapTaskLog(task, mlog.Int("failures", failures), mlog.Duration("backoff", interval))...)
}

// taskInBackoff reports whether the task's next dispatch is still delayed.
func (s *globalTaskScheduler) taskInBackoff(task Task) bool {
	bo, ok := s.backoffs.Get(task.GetTaskID())
	return ok && time.Now().Before(bo.notBefore)
}

// Each enqueue gets a distinct identity, even if a caller reuses its Task object.
type scheduledTask struct{ Task }

func unwrapScheduledTask(t Task) Task {
	if wrapper, ok := t.(*scheduledTask); ok {
		return wrapper.Task
	}
	return t
}

func (s *globalTaskScheduler) Enqueue(task Task) {
	// Repeated inspection must not wait behind an already registered task's RPC.
	if s.tasks.Contain(task.GetTaskID()) {
		return
	}
	s.mu.Lock(task.GetTaskID())
	defer s.mu.Unlock(task.GetTaskID())
	if s.tasks.Contain(task.GetTaskID()) {
		return
	}
	task = &scheduledTask{Task: task}
	state := task.GetTaskState()
	switch state {
	case taskcommon.Init:
		task.SetTaskTime(taskcommon.TimeQueue, time.Now())
		s.adjustPendingIndexes(task, 1)
		s.tasks.Insert(task.GetTaskID(), task)
		s.pendingTasks.Push(task)
	case taskcommon.InProgress, taskcommon.Retry:
		if state == taskcommon.InProgress {
			s.reserveRecoveredSlot(task)
		}
		task.SetTaskTime(taskcommon.TimeStart, time.Now())
		s.tasks.Insert(task.GetTaskID(), task)
		s.runningTasks.Insert(task.GetTaskID(), task)
	}
	mlog.Info(s.ctx, "task enqueued", WrapTaskLog(task)...)
}

func (s *globalTaskScheduler) adjustPendingIndexes(task Task, delta int64) {
	if task.GetTaskType() == taskcommon.Index {
		s.pendingIndexes.Add(delta)
	}
}

func (s *globalTaskScheduler) Cluster() session.Cluster {
	return s.cluster
}

func (s *globalTaskScheduler) GetPendingTaskCount(taskType taskcommon.Type) int {
	if taskType == taskcommon.Index {
		return int(s.pendingIndexes.Load())
	}
	return s.pendingTasks.TaskCountByType(taskType)
}

func (s *globalTaskScheduler) registered(task Task) bool {
	current, ok := s.tasks.Get(task.GetTaskID())
	return ok && current == task
}

// External removal holds the per-task write lock. Scheduler callbacks may remove
// their own registration while holding the read lock.
func (s *globalTaskScheduler) removeTask(taskID int64) {
	if task, ok := s.tasks.GetAndRemove(taskID); ok {
		s.releaseSlot(task)
		if !s.runningTasks.Contain(taskID) {
			s.adjustPendingIndexes(task, -1)
		}
	}
	s.localTasks.Remove(taskID)
	s.pendingTasks.Remove(taskID)
	s.runningTasks.Remove(taskID)
	s.backoffs.Remove(taskID)
	s.nextChecks.Remove(taskID)
}

func (s *globalTaskScheduler) RemoveTask(taskID int64) {
	s.mu.Lock(taskID)
	defer s.mu.Unlock(taskID)
	s.removeTask(taskID)
}

func (s *globalTaskScheduler) AbortAndRemoveTask(taskID int64) {
	s.mu.Lock(taskID)
	defer s.mu.Unlock(taskID)
	if task, ok := s.tasks.Get(taskID); ok && !s.localTasks.Contain(taskID) {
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
func (s *globalTaskScheduler) startPublication(task Task, lane *publishLane, publish func(), release func()) bool {
	s.stopMu.RLock()
	defer s.stopMu.RUnlock()
	if s.stopped || s.ctx.Err() != nil {
		return false
	}
	s.publishWG.Go(func() {
		defer release()
		if lane != nil && lane.sem != nil {
			if s.ctx.Err() != nil {
				return
			}
			select {
			case lane.sem <- struct{}{}:
			case <-s.ctx.Done():
				return
			}
			if s.ctx.Err() != nil {
				<-lane.sem
				return
			}
			func() {
				defer func() { <-lane.sem }()
				publish()
			}()
		} else {
			publish()
		}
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

func (s *globalTaskScheduler) schedule() {
	pendingNum, indexes, stats := s.pendingTasks.Counts()
	if pendingNum == 0 {
		return
	}
	indexBlocked := indexes > 0 && s.indexSlots.blocked()
	statsBlocked := stats > 0 && s.statsSlots.blocked()
	eligibleNum := pendingNum
	if indexBlocked {
		eligibleNum -= indexes
	}
	if statsBlocked {
		eligibleNum -= stats
	}
	if eligibleNum == 0 {
		s.completeLocalTasksBehind(0, indexBlocked, statsBlocked)
		return
	}
	nodeSlots := s.cluster.QuerySlot()
	mlog.RatedInfo(s.ctx, rate.Every(blockedRoundLogInterval), "scheduling pending tasks...", mlog.Int("num", eligibleNum), mlog.Any("nodeSlots", nodeSlots))

	// Build the picker once per round and reuse it across all picks, so each
	// task is placed on the currently least-loaded node.
	picker := newNodePicker(nodeSlots)
	futures := make([]*conc.Future[struct{}], 0)
	var delayed []Task
	var blockedHead int64
	// Bound the scan to the initial eligible queue size; failure-backoff tasks give way.
	for remaining := eligibleNum; remaining > 0; remaining-- {
		var task Task
		if indexBlocked || statsBlocked {
			task = s.pendingTasks.PopFiltered(indexBlocked, statsBlocked)
		} else {
			task = s.pendingTasks.Pop()
		}
		if task == nil {
			break
		}
		taskID := task.GetTaskID()
		s.mu.RLock(taskID)
		if !s.registered(task) {
			s.mu.RUnlock(task.GetTaskID())
			continue
		}
		// Finalize removes registration before metadata cleanup. Also discard
		// tasks that became terminal without an explicit scheduler removal.
		switch task.GetTaskState() {
		case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
			s.removeTask(task.GetTaskID())
			s.mu.RUnlock(task.GetTaskID())
			continue
		}
		if s.taskInBackoff(task) {
			delayed = append(delayed, task)
			s.mu.RUnlock(task.GetTaskID())
			continue
		}
		if local, ok := unwrapScheduledTask(task).(CoordinatorTask); ok && task.GetTaskState() == taskcommon.Init && local.CanCompleteOnCoordinator() {
			// Keep ownership while completion runs, but do not await its metadata
			// writes in this scheduling round or charge worker resources for it.
			s.localTasks.Insert(taskID, task)
			s.mu.RUnlock(taskID)
			s.completeOnCoordinator(task, local)
			continue
		}
		// Reserve before pricing or charging the picker. A queued Create already
		// occupies a slot, even if its worker RPC has not started yet.
		tracker := s.slotTracker(task.GetTaskType())
		if tracker != nil {
			reserved, full := tracker.reserve(taskID, false)
			if full {
				// Skip the remaining capped heap for this type, including any tasks in backoff.
				switch task.GetTaskType() {
				case taskcommon.Index:
					indexBlocked = true
				case taskcommon.Stats:
					statsBlocked = true
				}
				total, queuedIndexes, queuedStats := s.pendingTasks.Counts()
				eligible := total
				if indexBlocked {
					eligible -= queuedIndexes
				}
				if statsBlocked {
					eligible -= queuedStats
				}
				remaining = min(remaining, 1+eligible)
			}
			if !reserved {
				s.pendingTasks.Push(task)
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
			mlog.RatedInfo(s.ctx, rate.Every(blockedRoundLogInterval),
				"task does not fit any worker now, worker dispatch paused for this round",
				WrapTaskLog(task,
					mlog.Int64("taskSlot", taskSlot),
					mlog.Stringer("resource", resource),
					mlog.Float64("nodeMemoryShare", memoryShare),
					mlog.Int("pendingBehind", s.pendingTasks.TaskCount()),
					mlog.Any("resourceNodes", picker.remaining()))...)
			s.releaseSlot(task)
			s.pendingTasks.Push(task)
			s.mu.RUnlock(taskID)
			blockedHead = taskID
			indexBlocked = s.indexSlots.blocked()
			statsBlocked = s.statsSlots.blocked()
			break
		}
		s.mu.RUnlock(task.GetTaskID())
		future := s.execPool.Submit(func() (struct{}, error) {
			s.mu.RLock(task.GetTaskID())
			defer s.mu.RUnlock(task.GetTaskID())
			if !s.registered(task) {
				return struct{}{}, nil
			}
			mlog.Info(s.ctx, "processing task...",
				WrapTaskLog(task, mlog.Stringer("resource", chargedResource))...)
			// A recovered Retry may still be running on the previous worker.
			// Only a reset to Init authorizes a new assignment.
			if task.GetTaskState() == taskcommon.Init {
				task.CreateTaskOnWorker(nodeID, s.cluster, chargedResource)
				switch task.GetTaskState() {
				case taskcommon.Init, taskcommon.Retry:
					s.releaseSlot(task)
					s.recordTaskFailure(task)
					s.pendingTasks.Push(task)
				case taskcommon.InProgress:
					// The task was accepted by the worker and is now in flight.
					// Any accumulated failure count is intentionally kept: reaching
					// InProgress only means a slot happened to be free, not that the
					// cause of earlier failures is gone. If the task fails again the
					// backoff must keep escalating rather than restart from scratch.
					// The entry is cleared only on a terminal state (here and in
					// check()).
					task.SetTaskTime(taskcommon.TimeStart, time.Now())
					s.adjustPendingIndexes(task, -1)
					s.runningTasks.Insert(task.GetTaskID(), task)
				case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
					// CreateTaskOnWorker can drive a task straight to a terminal
					// state (e.g. missing meta, unhealthy segment, estimation
					// failure). Such a task leaves the scheduler without ever
					// entering runningTasks, so check()'s terminal-state cleanup
					// never runs. Drop the backoff entry here; otherwise it would
					// leak until datacoord restarts and grow without bound under
					// the very failure storms this backoff exists to relieve.
					s.removeTask(task.GetTaskID())
				}
			} else {
				s.removeTask(task.GetTaskID())
			}
			return struct{}{}, nil
		})
		if tracker != nil && future.Done() && !future.OK() {
			// A closed pool rejects submission without invoking the callback.
			s.mu.Lock(taskID)
			if s.registered(task) {
				tracker.release(taskID)
				s.pendingTasks.Push(task)
			}
			s.mu.Unlock(taskID)
			break
		}
		futures = append(futures, future)
	}
	// Only queued builds can be completed here. Pending admissions also include in-flight creates.
	if blockedHead != 0 ||
		(indexBlocked && s.pendingTasks.TaskCountByType(taskcommon.Index) > 0) ||
		(statsBlocked && s.pendingTasks.TaskCountByType(taskcommon.Stats) > 0) {
		s.completeLocalTasksBehind(blockedHead, indexBlocked, statsBlocked)
	}
	for _, task := range delayed {
		s.mu.RLock(task.GetTaskID())
		if s.registered(task) {
			switch task.GetTaskState() {
			case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
				s.removeTask(task.GetTaskID())
			default:
				s.pendingTasks.Push(task)
			}
		}
		s.mu.RUnlock(task.GetTaskID())
	}
	_ = conc.AwaitAll(futures...)
}

// Leave waiting worker tasks in the priority queue so cancellation, metrics and
// the next scheduling round still see them while local completions run.
func (s *globalTaskScheduler) completeLocalTasksBehind(headID int64, indexBlocked, statsBlocked bool) {
	_, pendingIndexes, pendingStats := s.pendingTasks.Counts()
	if indexBlocked && pendingIndexes > 0 {
		mlog.RatedInfo(s.ctx, rate.Every(blockedRoundLogInterval), "index dispatch paused by admission control",
			mlog.Int("pendingIndexTasks", pendingIndexes),
			mlog.Int("maxInProgressIndexTasks", paramtable.Get().DataCoordCfg.MaxInProgressIndexTasks.GetAsInt()))
	}
	if statsBlocked && pendingStats > 0 {
		mlog.RatedInfo(s.ctx, rate.Every(blockedRoundLogInterval), "stats dispatch paused by admission control",
			mlog.Int("pendingStatsTasks", pendingStats),
			mlog.Int("maxInProgressStatsTasks", paramtable.Get().DataCoordCfg.MaxInProgressStatsTasks.GetAsInt()))
	}
	anyBlocked := indexBlocked || statsBlocked
	for _, id := range s.pendingTasks.LocalCandidates(indexBlocked, statsBlocked, headID != 0) {
		if !anyBlocked && id <= headID {
			continue
		}
		// A capped task may be in the middle of an Abort RPC. This
		// opportunistic pass must not wait for it before the next round.
		if anyBlocked {
			if !s.mu.TryLock(id) {
				continue
			}
		} else {
			s.mu.Lock(id)
		}
		task := s.pendingTasks.Get(id)
		if task == nil {
			s.mu.Unlock(id)
			continue
		}
		taskBlocked := (indexBlocked && task.GetTaskType() == taskcommon.Index) ||
			(statsBlocked && task.GetTaskType() == taskcommon.Stats)
		if !taskBlocked && id <= headID {
			s.mu.Unlock(id)
			continue
		}
		state := task.GetTaskState()
		if taskBlocked && (state == taskcommon.None || state == taskcommon.Finished || state == taskcommon.Failed) {
			s.removeTask(id)
			s.mu.Unlock(id)
			continue
		}
		local, ok := unwrapScheduledTask(task).(CoordinatorTask)
		if !ok || state != taskcommon.Init || s.taskInBackoff(task) || !local.CanCompleteOnCoordinator() {
			s.mu.Unlock(id)
			continue
		}
		s.pendingTasks.Remove(id)
		s.localTasks.Insert(id, task)
		s.mu.Unlock(id)
		s.completeOnCoordinator(task, local)
	}
}

// completeOnCoordinator owns the task until persistence finishes. Finalize and
// AbortAndRemoveTask serialize with this callback through the per-task lock.
func (s *globalTaskScheduler) completeOnCoordinator(task Task, local CoordinatorTask) {
	s.localWG.Add(1)
	s.execPool.Submit(func() (struct{}, error) {
		defer s.localWG.Done()
		taskID := task.GetTaskID()
		s.mu.Lock(taskID)
		defer s.mu.Unlock(taskID)
		if current, ok := s.localTasks.Get(taskID); !ok || current != task {
			return struct{}{}, nil
		}
		defer s.localTasks.Remove(taskID)
		ctx, cancel := context.WithTimeout(s.ctx, paramtable.Get().DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second))
		defer cancel()
		switch local.CompleteOnCoordinator(ctx, s.cluster) {
		case LocalCompleted:
			s.removeTask(taskID)
		case LocalRetry:
			s.recordTaskFailure(task)
			s.pendingTasks.Push(task)
		case LocalNeedsWorker:
			s.pendingTasks.Push(task)
		}
		return struct{}{}, nil
	})
}

func (s *globalTaskScheduler) check() {
	if s.runningTasks.Len() <= 0 {
		return
	}
	s.checkTasks(s.runningTasks.Values())
}

func isAsyncPublishingTask(t Task) bool {
	_, ok := unwrapScheduledTask(t).(PublishingTask)
	return ok
}

func (s *globalTaskScheduler) checkTasks(tasks []Task) {
	if !s.enterCheck() {
		return
	}
	defer s.checkWG.Done()

	now := time.Now()
	var (
		syncDue    []Task
		indexDue   []Task
		statsDue   []Task
		defaultDue []Task
		totalDue   int
	)
	for _, task := range tasks {
		if next, ok := s.nextChecks.Get(task.GetTaskID()); ok && now.Before(next) {
			continue
		}
		totalDue++
		if !isAsyncPublishingTask(task) {
			syncDue = append(syncDue, task)
			continue
		}
		switch task.GetTaskType() {
		case taskcommon.Index:
			indexDue = append(indexDue, task)
		case taskcommon.Stats:
			statsDue = append(statsDue, task)
		default:
			defaultDue = append(defaultDue, task)
		}
	}
	if totalDue == 0 {
		return
	}
	mlog.Info(s.ctx, "check running tasks", mlog.Int("num", totalDue), mlog.Int("total", len(tasks)))

	futures := make([]*conc.Future[struct{}], 0, min(totalDue, schedulerConcurrency))
	for _, task := range syncDue {
		task := task
		future := s.checkPool.Submit(func() (struct{}, error) {
			s.mu.RLock(task.GetTaskID())
			defer s.mu.RUnlock(task.GetTaskID())
			if s.registered(task) && !s.isStopped() {
				task.QueryTaskOnWorker(s.cluster)
				// Already-admitted synchronous queries may have persisted a
				// terminal state before Stop canceled the scheduler; finish
				// terminal worker cleanup before Stop returns.
				s.finishCheck(task)
			}
			return struct{}{}, nil
		})
		futures = append(futures, future)
	}
	submitLane := func(lane *publishLane, laneDue []Task) {
		if len(laneDue) == 0 {
			return
		}
		start := 0
		for i, task := range laneDue {
			if task.GetTaskID() == lane.resumeCheckID {
				start = i
				break
			}
		}
		lane.resumeCheckID = 0
		for i := range laneDue {
			task := laneDue[(start+i)%len(laneDue)]
			// Reserve before polling so a full publisher never blocks a check
			// worker or leaves a fetched result waiting in an unbounded queue.
			select {
			case lane.slots <- struct{}{}:
			default:
				// A stable snapshot can otherwise let the same failing tasks
				// monopolize every round. Still visit all other task families.
				lane.resumeCheckID = task.GetTaskID()
				return
			}
			future := s.checkPool.Submit(func() (struct{}, error) {
				s.checkPublishingTask(task, lane)
				return struct{}{}, nil
			})
			futures = append(futures, future)
		}
	}
	submitLane(&s.indexPublish, indexDue)
	submitLane(&s.statsPublish, statsDue)
	submitLane(&s.defaultPublish, defaultDue)
	_ = conc.BlockOnAll(futures...)
}

func (s *globalTaskScheduler) checkPublishingTask(task Task, lane *publishLane) {
	id := task.GetTaskID()
	// A previous round may still be publishing, even with a remover waiting
	// for the same key. Neither may hold up a shared check worker.
	if !s.mu.TryLock(id) {
		<-lane.slots
		return
	}
	release := func() {
		s.mu.Unlock(id)
		<-lane.slots
	}
	current, running := s.runningTasks.Get(id)
	next, _ := s.nextChecks.Get(id)
	if s.isStopped() || !running || current != task || !s.registered(task) || time.Now().Before(next) {
		release()
		return
	}
	var publish func()
	if publisher, ok := unwrapScheduledTask(task).(PublishingTask); ok {
		publish = publisher.QueryTaskForPublication(s.cluster)
	}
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
	if !s.startPublication(task, lane, publish, release) {
		release()
	}
}

func (s *globalTaskScheduler) finishCheck(task Task) {
	if dt, ok := unwrapScheduledTask(task).(DeferredReconcileTask); ok && dt.ShouldDeferReconcile() {
		// Worker execution finished and publication/drop reconciliation was
		// handed off to an independent rate-limited reconciler. Remove from
		// the scheduler and release the admission slot WITHOUT calling
		// DropTaskOnWorker so the reconciler owns the remaining lifecycle.
		s.removeTask(task.GetTaskID())
		dt.OnDeferredReconcileRemoved()
		return
	}
	switch state := task.GetTaskState(); state {
	case taskcommon.None:
		s.removeTask(task.GetTaskID())
	case taskcommon.Init, taskcommon.Retry:
		if s.isStopped() {
			return
		}
		s.recordTaskFailure(task)
		s.adjustPendingIndexes(task, 1)
		s.releaseSlot(task)
		s.runningTasks.Remove(task.GetTaskID())
		s.nextChecks.Remove(task.GetTaskID())
		s.pendingTasks.Push(task)
	case taskcommon.Finished, taskcommon.Failed:
		task.SetTaskTime(taskcommon.TimeEnd, time.Now())
		task.DropTaskOnWorker(s.cluster)
		s.removeTask(task.GetTaskID())
	default:
		if state == taskcommon.InProgress {
			// Align with the recovery cap policy: a recovered Retry task that
			// flips back to InProgress on a transient publication failure is
			// counted unconditionally, allowing temporary overcommit if a
			// concurrent schedule() already took the last slot; further
			// dispatches stay blocked until the tracked count falls below cap.
			s.reserveRecoveredSlot(task)
		}
		if s.queryPollInterval > 0 {
			s.nextChecks.Insert(task.GetTaskID(), time.Now().Add(s.queryPollInterval))
		}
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
		task := s.pendingTasks.Get(taskID)
		if task == nil {
			return
		}

		s.mu.Lock(taskID)
		defer s.mu.Unlock(taskID)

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
		s.mu.Lock(task.GetTaskID())
		defer s.mu.Unlock(task.GetTaskID())

		taskType := task.GetTaskType()

		runningTime := time.Since(task.GetTaskTime(taskcommon.TimeStart))
		if runningTime > slowThreshold {
			mlog.Warn(s.ctx, "task running time is too long", mlog.FieldTaskID(task.GetTaskID()),
				mlog.Int64("running time(ms)", runningTime.Milliseconds()))
		}

		maxRunningTime, ok := maxTaskRunningTime[taskType]
		if !ok || maxRunningTime < runningTime.Milliseconds() {
			maxTaskRunningTime[taskType] = runningTime.Milliseconds()
		}

		taskNumByTypeAndState[taskType][task.GetTaskState().String()]++
	}

	taskIDs := s.pendingTasks.TaskIDs()

	for _, taskID := range taskIDs {
		collectPendingMetricsFunc(taskID)
	}

	allRunningTasks := s.runningTasks.Values()
	for _, task := range allRunningTasks {
		collectRunningMetricsFunc(task)
	}

	for taskType, stats := range queues {
		metrics.DataCoordTaskExecuteLatency.
			WithLabelValues(taskType, metrics.Pending).Observe(float64(stats.maxWait.Milliseconds()))

		// A slot can be free briefly between check and schedule. Bound the
		// warning to one per type per metrics tick even in that window.
		if stats.slowCount == 0 || s.isTypeBlocked(taskType) {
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
	manifestCommitConcurrency := max(1, paramtable.Get().DataCoordCfg.ManifestCommitConcurrency.GetAsInt())
	statsPublishSlots := min(schedulerConcurrency, max(64, manifestCommitConcurrency*2))
	statsPublishConcurrency := max(1, manifestCommitConcurrency/2)
	ctx1, cancel := context.WithCancel(ctx)
	return &globalTaskScheduler{
		ctx:          ctx1,
		cancel:       cancel,
		wg:           sync.WaitGroup{},
		mu:           lock.NewKeyLock[int64](),
		pendingTasks: NewPriorityQueuePolicy(),
		indexSlots: newTaskSlotTracker(func() int {
			return paramtable.Get().DataCoordCfg.MaxInProgressIndexTasks.GetAsInt()
		}),
		statsSlots: newTaskSlotTracker(func() int {
			return paramtable.Get().DataCoordCfg.MaxInProgressStatsTasks.GetAsInt()
		}),
		tasks:        typeutil.NewConcurrentMap[int64, Task](),
		runningTasks: typeutil.NewConcurrentMap[int64, Task](),
		localTasks:   typeutil.NewConcurrentMap[int64, Task](),
		execPool:     execPool,
		checkPool:    checkPool,
		indexPublish: publishLane{
			slots: make(chan struct{}, schedulerConcurrency),
		},
		statsPublish: publishLane{
			slots: make(chan struct{}, statsPublishSlots),
			sem:   make(chan struct{}, statsPublishConcurrency),
		},
		defaultPublish: publishLane{
			slots: make(chan struct{}, schedulerConcurrency),
		},
		cluster:           cluster,
		backoffs:          typeutil.NewConcurrentMap[int64, *taskBackoff](),
		nextChecks:        typeutil.NewConcurrentMap[int64, time.Time](),
		queryPollInterval: taskQueryPollInterval,
	}
}
