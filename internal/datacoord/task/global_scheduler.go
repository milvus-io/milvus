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
	// per-round local completion dispatches.
	schedulerConcurrency = 128
	// localFallbackScanBudget bounds how many pending tasks the fallback cursor
	// inspects per blocked scheduling round to detect tasks whose metadata
	// changed after enqueue.
	localFallbackScanBudget = 512
	// localFallbackScanInterval bounds how often a full bounded fallback sweep
	// runs.
	localFallbackScanInterval = 15 * time.Second
	// localReadyScanCap bounds how many candidate IDs are snapshotted from
	// localReady in a single blocked round.
	localReadyScanCap = schedulerConcurrency * 4
	// indexCappedReapBudget bounds how many queued index tasks are checked for
	// external terminal state transitions per capped scheduling round.
	indexCappedReapBudget = 128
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

// IndexRecoveryGate lets the index inspector pause capped dispatch until it
// has restored all running builds. BeginIndexRecovery returns the release function.
type IndexRecoveryGate interface {
	BeginIndexRecovery() func()
}

var (
	_ GlobalScheduler   = (*globalTaskScheduler)(nil)
	_ IndexRecoveryGate = (*globalTaskScheduler)(nil)
)

type globalTaskScheduler struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu           *lock.KeyLock[int64]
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

	// localReady indexes pending CoordinatorTasks judged locally completable at
	// enqueue/retry time, avoiding O(N) pending-queue scans when worker dispatch
	// is blocked at the head. localReadyMu is a strict leaf lock.
	localReadyMu sync.Mutex
	localReady   map[int64]localReadyEntry

	// Bounded fallback cursor, scratch slice, and capped index reap state
	// protected by localScanMu (ordered above s.mu; never acquired under s.mu).
	localScanMu         sync.Mutex
	localScanBuf        []Task
	localScanCursor     int
	localScanInterval   time.Duration
	lastLocalScan       time.Time
	localScanInProgress bool
	localScanRemaining  int
	indexReapCursor     int

	// metrics maintains O(1) incremental state counts and per-type oldest
	// pending/running timestamps under its own leaf lock.
	metrics *taskMetricsTracker
}

type localReadyEntry struct {
	notBefore time.Time
}

type delayedTask struct {
	task       Task
	localReady bool
}

func (s *globalTaskScheduler) taskBackoffUntil(taskID int64) time.Time {
	if bo, ok := s.backoffs.Get(taskID); ok {
		return bo.notBefore
	}
	return time.Time{}
}

func (s *globalTaskScheduler) addLocalReady(taskID int64, notBefore time.Time) {
	s.localReadyMu.Lock()
	s.localReady[taskID] = localReadyEntry{
		notBefore: notBefore,
	}
	s.localReadyMu.Unlock()
}

func (s *globalTaskScheduler) removeLocalReady(taskID int64) bool {
	s.localReadyMu.Lock()
	_, exists := s.localReady[taskID]
	if exists {
		delete(s.localReady, taskID)
	}
	s.localReadyMu.Unlock()
	return exists
}

// observeTaskVersion records a task's version once per actual execution attempt
// (worker dispatch in schedule, or local completion/retry in completeOnCoordinator).
// LocalNeedsWorker only reclassifies a task for worker dispatch and is observed
// when the worker attempt runs, avoiding double-counting.
func observeTaskVersion(task Task) {
	metrics.TaskVersion.WithLabelValues(task.GetTaskType()).Observe(float64(task.GetTaskVersion()))
}

// pushPendingLocked synchronizes localReady and the incremental metrics tracker
// before publishing task into pendingTasks so concurrent readers/consumers
// never observe a task before its auxiliary indexes are up to date.
// Callers must hold the exclusive per-task lock s.mu.Lock(task.GetTaskID()).
func (s *globalTaskScheduler) pushPendingLocked(task Task, state taskcommon.State, queueTime time.Time, checkLocal bool) {
	taskID := task.GetTaskID()
	taskType := task.GetTaskType()
	isLocal := false
	if checkLocal && state == taskcommon.Init {
		if local, ok := unwrapScheduledTask(task).(CoordinatorTask); ok && local.CanCompleteOnCoordinator() {
			isLocal = true
		}
	}
	if isLocal {
		s.addLocalReady(taskID, s.taskBackoffUntil(taskID))
	} else {
		s.removeLocalReady(taskID)
	}
	s.metrics.trackPending(taskID, taskType, state, queueTime)
	s.pendingTasks.Push(task)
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
		now := time.Now()
		task.SetTaskTime(taskcommon.TimeQueue, now)
		s.tasks.Insert(task.GetTaskID(), task)
		s.pushPendingLocked(task, state, now, true)
	case taskcommon.InProgress, taskcommon.Retry:
		now := time.Now()
		if state == taskcommon.InProgress && task.GetTaskType() == taskcommon.Index {
			s.indexSlots.reserve(task.GetTaskID(), true)
		}
		task.SetTaskTime(taskcommon.TimeStart, now)
		s.tasks.Insert(task.GetTaskID(), task)
		s.metrics.trackRunning(task.GetTaskID(), task.GetTaskType(), state, now)
		s.runningTasks.Insert(task.GetTaskID(), task)
	}
	mlog.Info(s.ctx, "task enqueued", WrapTaskLog(task)...)
}

func (s *globalTaskScheduler) GetPendingTaskCount(taskType taskcommon.Type) int {
	return s.pendingTasks.TaskCountByType(taskType)
}

func (s *globalTaskScheduler) registered(task Task) bool {
	current, ok := s.tasks.Get(task.GetTaskID())
	return ok && current == task
}

// Callers must hold the exclusive per-task lock s.mu.Lock(taskID).
func (s *globalTaskScheduler) removeTask(taskID int64) {
	if task, ok := s.tasks.GetAndRemove(taskID); ok {
		s.indexSlots.release(task)
	}
	s.localTasks.Remove(taskID)
	s.removeLocalReady(taskID)
	s.pendingTasks.Remove(taskID)
	s.runningTasks.Remove(taskID)
	s.backoffs.Remove(taskID)
	s.nextChecks.Remove(taskID)
	s.metrics.remove(taskID)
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

func (s *globalTaskScheduler) Stop() {
	s.cancel()
	s.wg.Wait()
	s.localWG.Wait()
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
	pendingNum, indexes := s.pendingTasks.Counts()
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
	var delayed []delayedTask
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
		taskID := task.GetTaskID()
		s.mu.Lock(taskID)
		if !s.registered(task) {
			s.mu.Unlock(taskID)
			continue
		}
		// Finalize removes registration before metadata cleanup. Also discard
		// tasks that became terminal without an explicit scheduler removal.
		switch task.GetTaskState() {
		case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
			s.removeTask(taskID)
			s.mu.Unlock(taskID)
			continue
		}
		if s.taskInBackoff(task) {
			wasLocal := s.removeLocalReady(taskID)
			s.metrics.suspend(taskID)
			delayed = append(delayed, delayedTask{task: task, localReady: wasLocal})
			s.mu.Unlock(taskID)
			continue
		}
		if local, ok := unwrapScheduledTask(task).(CoordinatorTask); ok && task.GetTaskState() == taskcommon.Init && local.CanCompleteOnCoordinator() {
			// Keep ownership while completion runs, but do not await its metadata
			// writes in this scheduling round or charge worker resources for it.
			s.removeLocalReady(taskID)
			s.metrics.suspend(taskID)
			s.localTasks.Insert(taskID, task)
			s.mu.Unlock(taskID)
			s.completeOnCoordinator(task, local)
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
				s.removeLocalReady(taskID)
				s.pendingTasks.Push(task)
				s.mu.Unlock(taskID)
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
			s.indexSlots.release(task)
			s.removeLocalReady(taskID)
			s.pendingTasks.Push(task)
			s.mu.Unlock(taskID)
			blockedHead = taskID
			indexBlocked = s.indexSlots.blocked()
			break
		}
		s.removeLocalReady(taskID)
		s.metrics.suspend(taskID)
		s.mu.Unlock(taskID)
		future := s.execPool.Submit(func() (struct{}, error) {
			s.mu.Lock(task.GetTaskID())
			defer s.mu.Unlock(task.GetTaskID())
			if !s.registered(task) {
				return struct{}{}, nil
			}
			mlog.Info(s.ctx, "processing task...",
				WrapTaskLog(task, mlog.Stringer("resource", chargedResource))...)
			// A recovered Retry may still be running on the previous worker.
			// Only a reset to Init authorizes a new assignment.
			if task.GetTaskState() == taskcommon.Init {
				task.CreateTaskOnWorker(nodeID, s.cluster, chargedResource)
				state := task.GetTaskState()
				observeTaskVersion(task)
				switch state {
				case taskcommon.Init, taskcommon.Retry:
					s.indexSlots.release(task)
					s.recordTaskFailure(task)
					s.pushPendingLocked(task, state, time.Time{}, true)
				case taskcommon.InProgress:
					// The task was accepted by the worker and is now in flight.
					// Any accumulated failure count is intentionally kept: reaching
					// InProgress only means a slot happened to be free, not that the
					// cause of earlier failures is gone. If the task fails again the
					// backoff must keep escalating rather than restart from scratch.
					// The entry is cleared only on a terminal state (here and in
					// check()).
					now := time.Now()
					task.SetTaskTime(taskcommon.TimeStart, now)
					s.metrics.trackRunning(task.GetTaskID(), task.GetTaskType(), state, now)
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
		if isIndex && future.Done() && !future.OK() {
			// A closed pool rejects submission without invoking the callback.
			s.mu.Lock(taskID)
			if s.registered(task) {
				s.indexSlots.release(task)
				s.pushPendingLocked(task, task.GetTaskState(), time.Time{}, false)
			}
			s.mu.Unlock(taskID)
			break
		}
		futures = append(futures, future)
	}
	if blockedHead != 0 || (indexBlocked && s.GetPendingTaskCount(taskcommon.Index) > 0) {
		s.completeLocalTasksBehind(blockedHead, indexBlocked)
	}
	for _, delayedItem := range delayed {
		task := delayedItem.task
		taskID := task.GetTaskID()
		s.mu.Lock(taskID)
		if s.registered(task) {
			state := task.GetTaskState()
			switch state {
			case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
				s.removeTask(taskID)
			default:
				if delayedItem.localReady && state == taskcommon.Init {
					s.addLocalReady(taskID, s.taskBackoffUntil(taskID))
				}
				s.metrics.trackPending(taskID, task.GetTaskType(), state, time.Time{})
				s.pendingTasks.Push(task)
			}
		}
		s.mu.Unlock(taskID)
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
	dispatched := s.drainLocalReadyBehind(headID, indexBlocked)
	if indexBlocked {
		s.reapTerminalIndexesBehind()
	}
	s.scanLocalFallbackBehind(headID, indexBlocked, dispatched)
}

func (s *globalTaskScheduler) drainLocalReadyBehind(headID int64, indexBlocked bool) int {
	now := time.Now()
	var readyBuf [localReadyScanCap]int64
	readyIDs := readyBuf[:0]
	s.localReadyMu.Lock()
	for id, entry := range s.localReady {
		if !indexBlocked && id <= headID {
			continue
		}
		if !entry.notBefore.IsZero() && now.Before(entry.notBefore) {
			continue
		}
		readyIDs = append(readyIDs, id)
		if len(readyIDs) >= localReadyScanCap {
			break
		}
	}
	s.localReadyMu.Unlock()

	dispatched := 0
	for _, id := range readyIDs {
		if dispatched >= schedulerConcurrency {
			break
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
		task := s.pendingTasks.Get(id)
		if task == nil {
			s.removeLocalReady(id)
			s.mu.Unlock(id)
			continue
		}
		if indexBlocked && headID != 0 && task.GetTaskType() != taskcommon.Index && id <= headID {
			s.mu.Unlock(id)
			continue
		}
		state := task.GetTaskState()
		if indexBlocked && task.GetTaskType() == taskcommon.Index && (state == taskcommon.None || state == taskcommon.Finished || state == taskcommon.Failed) {
			s.removeTask(id)
			s.mu.Unlock(id)
			continue
		}
		local, ok := unwrapScheduledTask(task).(CoordinatorTask)
		if !ok || state != taskcommon.Init {
			s.removeLocalReady(id)
			s.mu.Unlock(id)
			continue
		}
		if s.taskInBackoff(task) {
			s.addLocalReady(id, s.taskBackoffUntil(id))
			s.mu.Unlock(id)
			continue
		}
		// Re-verify under s.mu.Lock(id): if metadata flipped from true -> false,
		// evict from localReady and leave in pendingTasks for worker dispatch.
		if !local.CanCompleteOnCoordinator() {
			s.removeLocalReady(id)
			s.mu.Unlock(id)
			continue
		}
		s.pendingTasks.Remove(id)
		s.removeLocalReady(id)
		s.metrics.suspend(id)
		s.localTasks.Insert(id, task)
		s.mu.Unlock(id)
		s.completeOnCoordinator(task, local)
		dispatched++
	}
	return dispatched
}

// reapTerminalIndexesBehind inspects a bounded rotating window of capped index
// tasks using TryLock to evict tasks that transitioned to a terminal state
// externally while index dispatch is paused.
func (s *globalTaskScheduler) reapTerminalIndexesBehind() {
	s.localScanMu.Lock()
	defer s.localScanMu.Unlock()

	s.localScanBuf = s.localScanBuf[:0]
	s.indexReapCursor = s.pendingTasks.RangeIndexesFrom(s.indexReapCursor, indexCappedReapBudget, func(t Task) bool {
		s.localScanBuf = append(s.localScanBuf, t)
		return true
	})

	for _, candidate := range s.localScanBuf {
		id := candidate.GetTaskID()
		if !s.mu.TryLock(id) {
			continue
		}
		task := s.pendingTasks.Get(id)
		if task != nil && task == candidate {
			switch task.GetTaskState() {
			case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
				s.removeTask(id)
			}
		}
		s.mu.Unlock(id)
	}
	clear(s.localScanBuf)
	s.localScanBuf = s.localScanBuf[:0]
}

// scanLocalFallbackBehind performs a bounded, best-effort sweep over the
// priority queue's heap arrays to catch CoordinatorTasks whose metadata flipped
// from non-local to locally completable after enqueue. Primary local execution
// is driven by localReady and head-of-queue evaluation.
//
// Each sweep is bounded by the queue size observed when the sweep starts (and
// clamped if the queue shrinks) and always wraps localScanCursor back to 0 on
// completion, ensuring the prefix is revisited even when the queue grows
// continuously during a sweep.
func (s *globalTaskScheduler) scanLocalFallbackBehind(headID int64, indexBlocked bool, dispatched int) {
	s.localScanMu.Lock()
	defer s.localScanMu.Unlock()

	now := time.Now()
	if !s.localScanInProgress && now.Sub(s.lastLocalScan) >= s.localScanInterval {
		s.localScanInProgress = true
		s.localScanCursor = 0
		s.localScanRemaining = s.pendingTasks.TaskCount()
	}
	if !s.localScanInProgress {
		return
	}

	currentCount := s.pendingTasks.TaskCount()
	remainingSuffix := currentCount - s.localScanCursor
	if remainingSuffix <= 0 {
		s.localScanCursor = 0
		s.localScanRemaining = 0
		s.localScanInProgress = false
		s.lastLocalScan = now
		return
	}
	if s.localScanRemaining > remainingSuffix {
		s.localScanRemaining = remainingSuffix
	}

	budget := localFallbackScanBudget
	if s.localScanRemaining < budget {
		budget = s.localScanRemaining
	}

	s.localScanBuf = s.localScanBuf[:0]
	visited := 0
	s.localScanCursor = s.pendingTasks.RangeFrom(s.localScanCursor, budget, func(t Task) bool {
		visited++
		if _, ok := unwrapScheduledTask(t).(CoordinatorTask); ok {
			s.localScanBuf = append(s.localScanBuf, t)
		}
		return true
	})
	if visited == 0 || s.localScanCursor == 0 || visited >= s.localScanRemaining {
		s.localScanCursor = 0
		s.localScanRemaining = 0
		s.localScanInProgress = false
		s.lastLocalScan = now
	} else {
		s.localScanRemaining -= visited
	}

	for _, candidate := range s.localScanBuf {
		id := candidate.GetTaskID()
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
		task := s.pendingTasks.Get(id)
		if task == nil || task != candidate {
			s.mu.Unlock(id)
			continue
		}
		if indexBlocked && headID != 0 && task.GetTaskType() != taskcommon.Index && id <= headID {
			s.mu.Unlock(id)
			continue
		}
		state := task.GetTaskState()
		if indexBlocked && task.GetTaskType() == taskcommon.Index && (state == taskcommon.None || state == taskcommon.Finished || state == taskcommon.Failed) {
			s.removeTask(id)
			s.mu.Unlock(id)
			continue
		}
		local, ok := unwrapScheduledTask(task).(CoordinatorTask)
		if !ok || state != taskcommon.Init || !local.CanCompleteOnCoordinator() {
			s.mu.Unlock(id)
			continue
		}
		if dispatched < schedulerConcurrency && !s.taskInBackoff(task) {
			s.pendingTasks.Remove(id)
			s.removeLocalReady(id)
			s.metrics.suspend(id)
			s.localTasks.Insert(id, task)
			s.mu.Unlock(id)
			s.completeOnCoordinator(task, local)
			dispatched++
			continue
		}
		s.addLocalReady(id, s.taskBackoffUntil(id))
		s.mu.Unlock(id)
	}
	clear(s.localScanBuf)
	s.localScanBuf = s.localScanBuf[:0]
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
			observeTaskVersion(task)
			s.removeTask(taskID)
		case LocalRetry:
			observeTaskVersion(task)
			s.recordTaskFailure(task)
			s.pushPendingLocked(task, task.GetTaskState(), time.Time{}, true)
		case LocalNeedsWorker:
			// Reclassified for worker dispatch without running an execution attempt;
			// observeTaskVersion runs when execPool dispatches the task to a worker.
			s.pushPendingLocked(task, task.GetTaskState(), time.Time{}, false)
		}
		return struct{}{}, nil
	})
}

func (s *globalTaskScheduler) check() {
	if s.runningTasks.Len() <= 0 {
		return
	}
	now := time.Now()
	tasks := s.runningTasks.Values()
	due := make([]Task, 0, len(tasks))
	for _, task := range tasks {
		if nextCheck, ok := s.nextChecks.Get(task.GetTaskID()); ok && now.Before(nextCheck) {
			continue
		}
		due = append(due, task)
	}
	if len(due) == 0 {
		return
	}
	mlog.Info(s.ctx, "check running tasks", mlog.Int("num", len(due)), mlog.Int("total", len(tasks)))

	futures := make([]*conc.Future[struct{}], 0, len(due))
	for _, task := range due {
		future := s.checkPool.Submit(func() (struct{}, error) {
			if !s.mu.TryLock(task.GetTaskID()) {
				return struct{}{}, nil
			}
			defer s.mu.Unlock(task.GetTaskID())
			if !s.registered(task) {
				return struct{}{}, nil
			}
			task.QueryTaskOnWorker(s.cluster)
			state := task.GetTaskState()
			switch state {
			case taskcommon.None:
				s.removeTask(task.GetTaskID())
			case taskcommon.Init, taskcommon.Retry:
				s.recordTaskFailure(task)
				s.indexSlots.release(task)
				s.runningTasks.Remove(task.GetTaskID())
				s.nextChecks.Remove(task.GetTaskID())
				s.pushPendingLocked(task, state, time.Time{}, true)
			case taskcommon.Finished, taskcommon.Failed:
				task.SetTaskTime(taskcommon.TimeEnd, time.Now())
				task.DropTaskOnWorker(s.cluster)
				s.removeTask(task.GetTaskID())
			default:
				s.metrics.updateState(task.GetTaskID(), state)
				if s.queryPollInterval > 0 {
					s.nextChecks.Insert(task.GetTaskID(), time.Now().Add(s.queryPollInterval))
				}
			}
			return struct{}{}, nil
		})
		futures = append(futures, future)
	}
	_ = conc.AwaitAll(futures...)
}

func (s *globalTaskScheduler) updateTaskTimeMetrics() {
	var (
		// 14 task types in taskcommon.TypeList (15 incl. TypeNone) and 6 states
		// (14 * 6 = 84 combinations); 16 and 96 leave headroom for zero heap allocs.
		pendingBuf [16]oldestTaskSummary
		runningBuf [16]oldestTaskSummary
		countsBuf  [96]stateCountSummary
	)
	pendingSummaries, runningSummaries, stateCounts := s.metrics.snapshot(
		pendingBuf[:0],
		runningBuf[:0],
		countsBuf[:0],
	)

	now := time.Now()
	slowThreshold := paramtable.Get().DataCoordCfg.TaskSlowThreshold.GetAsDuration(time.Second)

	for _, summary := range pendingSummaries {
		queueingTime := now.Sub(summary.oldestTime)
		queueingMs := queueingTime.Milliseconds()
		// A slot can be free briefly between check and schedule. Bound the
		// warning to one per type per metrics tick, and suppress slow-queue
		// warnings for index tasks while admission control caps index dispatch.
		if queueingTime > slowThreshold && (summary.taskType != taskcommon.Index || !s.indexSlots.blocked()) {
			mlog.Warn(s.ctx, "task queueing time is too long",
				mlog.String("taskType", summary.taskType),
				mlog.Int64("oldestTaskID", summary.oldestTaskID),
				mlog.Int64("maxQueueingMs", queueingMs),
				mlog.Int("queueLen", summary.count),
				mlog.Int64("thresholdMs", slowThreshold.Milliseconds()))
		}
		metrics.DataCoordTaskExecuteLatency.
			WithLabelValues(summary.taskType, metrics.Pending).Observe(float64(queueingMs))
	}

	for _, summary := range runningSummaries {
		runningTime := now.Sub(summary.oldestTime)
		runningMs := runningTime.Milliseconds()
		if runningTime > slowThreshold {
			mlog.Warn(s.ctx, "task running time is too long",
				mlog.String("taskType", summary.taskType),
				mlog.Int64("oldestTaskID", summary.oldestTaskID),
				mlog.Int64("maxRunningMs", runningMs),
				mlog.Int("runningLen", summary.count),
				mlog.Int64("thresholdMs", slowThreshold.Milliseconds()))
		}
		metrics.DataCoordTaskExecuteLatency.
			WithLabelValues(summary.taskType, metrics.Executing).Observe(float64(runningMs))
	}

	metrics.TaskNumInGlobalScheduler.Reset()
	for _, sc := range stateCounts {
		metrics.TaskNumInGlobalScheduler.WithLabelValues(sc.taskType, sc.state.String()).Set(float64(sc.count))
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
		cluster:           cluster,
		backoffs:          typeutil.NewConcurrentMap[int64, *taskBackoff](),
		nextChecks:        typeutil.NewConcurrentMap[int64, time.Time](),
		queryPollInterval: taskQueryPollInterval,
		localReady:        make(map[int64]localReadyEntry),
		localScanInterval: localFallbackScanInterval,
		lastLocalScan:     time.Now(),
		metrics:           newTaskMetricsTracker(),
	}
}
