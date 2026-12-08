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

	"go.uber.org/zap"

	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/pkg/v2/log"
	"github.com/milvus-io/milvus/pkg/v2/metrics"
	taskcommon "github.com/milvus-io/milvus/pkg/v2/taskcommon"
	"github.com/milvus-io/milvus/pkg/v2/util/conc"
	"github.com/milvus-io/milvus/pkg/v2/util/lock"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

const NullNodeID = -1

type GlobalScheduler interface {
	Enqueue(task Task)
	AbortAndRemoveTask(taskID int64)

	Start()
	Stop()
}

var _ GlobalScheduler = (*globalTaskScheduler)(nil)

type globalTaskScheduler struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu           *lock.KeyLock[int64]
	pendingTasks PriorityQueue
	runningTasks *typeutil.ConcurrentMap[int64, Task]
	execPool     *conc.Pool[struct{}]
	checkPool    *conc.Pool[struct{}]
	cluster      session.Cluster
	localTasks   sync.Map
	localSlots   chan struct{}
}

func (s *globalTaskScheduler) Enqueue(task Task) {
	if _, exists := s.localTasks.Load(task.GetTaskID()); exists {
		return
	}
	if s.pendingTasks.Get(task.GetTaskID()) != nil {
		return
	}
	if s.runningTasks.Contain(task.GetTaskID()) {
		return
	}
	switch task.GetTaskState() {
	case taskcommon.Init:
		task.SetTaskTime(taskcommon.TimeQueue, time.Now())
		s.pendingTasks.Push(task)
	case taskcommon.InProgress, taskcommon.Retry:
		task.SetTaskTime(taskcommon.TimeStart, time.Now())
		s.runningTasks.Insert(task.GetTaskID(), task)
	}
	log.Ctx(s.ctx).Info("task enqueued", WrapTaskLog(task)...)
}

func (s *globalTaskScheduler) AbortAndRemoveTask(taskID int64) {
	s.mu.Lock(taskID)
	defer s.mu.Unlock(taskID)
	if task, ok := s.runningTasks.GetAndRemove(taskID); ok {
		task.DropTaskOnWorker(s.cluster)
	}
	if task, ok := s.localTasks.LoadAndDelete(taskID); ok {
		task.(Task).DropTaskOnWorker(s.cluster)
	}
	if task := s.pendingTasks.Get(taskID); task != nil {
		task.DropTaskOnWorker(s.cluster)
		s.pendingTasks.Remove(taskID)
	}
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
func (s *globalTaskScheduler) pickNode(slotHeap typeutil.Heap[*nodeSlotEntry], taskSlot int64) int64 {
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
	pendingNum := len(s.pendingTasks.TaskIDs())
	if pendingNum == 0 {
		return
	}
	// Remove local work before querying capacity. A stalled cancellation must not
	// block dispatch of unrelated physical builds.
	localThisRound := make(map[int64]struct{})
	hasWorkerTasks := false
	var deferredLocal []Task
	defer func() {
		for _, task := range deferredLocal {
			s.pendingTasks.Push(task)
		}
	}()
	for _, taskID := range s.pendingTasks.TaskIDs() {
		task := s.pendingTasks.Get(taskID)
		local, ok := task.(CoordinatorTask)
		if task == nil {
			continue
		}
		if !ok || !local.CanCompleteOnCoordinator() {
			hasWorkerTasks = true
			continue
		}
		localThisRound[taskID] = struct{}{}
		s.completeOnCoordinator(task, local)
	}
	if !hasWorkerTasks {
		return
	}
	nodeSlots := s.cluster.QuerySlot()
	log.Ctx(s.ctx).Info("scheduling pending tasks...", zap.Int("num", pendingNum), zap.Any("nodeSlots", nodeSlots))

	// Build the node-slot max-heap once per round and reuse it across all picks,
	// so each task is placed on the currently least-loaded node.
	slotHeap := newNodeSlotHeap(nodeSlots)
	futures := make([]*conc.Future[struct{}], 0)
	for {
		task := s.pendingTasks.Pop()
		if task == nil {
			break
		}
		if _, handled := localThisRound[task.GetTaskID()]; handled {
			// A fast failed completion may already have requeued itself. Give it
			// the next scheduling round instead of reserving worker capacity.
			deferredLocal = append(deferredLocal, task)
			continue
		}
		if local, ok := task.(CoordinatorTask); ok && local.CanCompleteOnCoordinator() {
			localThisRound[task.GetTaskID()] = struct{}{}
			if !s.completeOnCoordinator(task, local) {
				deferredLocal = append(deferredLocal, task)
			}
			continue
		}
		taskSlot := task.GetTaskSlot()
		nodeID := s.pickNode(slotHeap, taskSlot)
		if nodeID == NullNodeID {
			s.pendingTasks.Push(task)
			break
		}
		future := s.execPool.Submit(func() (struct{}, error) {
			s.mu.RLock(task.GetTaskID())
			defer s.mu.RUnlock(task.GetTaskID())
			log.Ctx(s.ctx).Info("processing task...", WrapTaskLog(task)...)
			if task.GetTaskState() == taskcommon.Init {
				task.CreateTaskOnWorker(nodeID, s.cluster)
				switch task.GetTaskState() {
				case taskcommon.Init, taskcommon.Retry:
					s.pendingTasks.Push(task)
				case taskcommon.InProgress:
					task.SetTaskTime(taskcommon.TimeStart, time.Now())
					s.runningTasks.Insert(task.GetTaskID(), task)
				}
			}
			return struct{}{}, nil
		})
		futures = append(futures, future)
	}
	_ = conc.AwaitAll(futures...)
}

func (s *globalTaskScheduler) check() {
	if s.runningTasks.Len() <= 0 {
		return
	}
	log.Ctx(s.ctx).Info("check running tasks", zap.Int("num", s.runningTasks.Len()))

	tasks := s.runningTasks.Values()
	futures := make([]*conc.Future[struct{}], 0, len(tasks))
	for _, task := range tasks {
		future := s.checkPool.Submit(func() (struct{}, error) {
			s.mu.RLock(task.GetTaskID())
			defer s.mu.RUnlock(task.GetTaskID())
			task.QueryTaskOnWorker(s.cluster)
			switch task.GetTaskState() {
			case taskcommon.None:
				s.runningTasks.Remove(task.GetTaskID())
			case taskcommon.Init, taskcommon.Retry:
				s.runningTasks.Remove(task.GetTaskID())
				s.pendingTasks.Push(task)
			case taskcommon.Finished, taskcommon.Failed:
				task.SetTaskTime(taskcommon.TimeEnd, time.Now())
				task.DropTaskOnWorker(s.cluster)
				s.runningTasks.Remove(task.GetTaskID())
			}
			return struct{}{}, nil
		})
		futures = append(futures, future)
	}
	_ = conc.AwaitAll(futures...)
}

func (s *globalTaskScheduler) updateTaskTimeMetrics() {
	var (
		taskNumByTypeAndState = make(map[string]map[string]int64) // taskType => [taskState => taskNum]
		maxTaskQueueingTime   = make(map[string]int64)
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
		if queueingTime > paramtable.Get().DataCoordCfg.TaskSlowThreshold.GetAsDuration(time.Second) {
			log.Ctx(s.ctx).Warn("task queueing time is too long", zap.Int64("taskID", taskID),
				zap.Int64("queueing time(ms)", queueingTime.Milliseconds()))
		}

		maxQueueingTime, ok := maxTaskQueueingTime[taskType]
		if !ok || maxQueueingTime < queueingTime.Milliseconds() {
			maxTaskQueueingTime[taskType] = queueingTime.Milliseconds()
		}

		taskNumByTypeAndState[taskType][task.GetTaskState().String()]++
		metrics.TaskVersion.WithLabelValues(taskType).Observe(float64(task.GetTaskVersion()))
	}

	collectRunningMetricsFunc := func(task Task) {
		s.mu.Lock(task.GetTaskID())
		defer s.mu.Unlock(task.GetTaskID())

		taskType := task.GetTaskType()

		runningTime := time.Since(task.GetTaskTime(taskcommon.TimeStart))
		if runningTime > paramtable.Get().DataCoordCfg.TaskSlowThreshold.GetAsDuration(time.Second) {
			log.Ctx(s.ctx).Warn("task running time is too long", zap.Int64("taskID", task.GetTaskID()),
				zap.Int64("running time(ms)", runningTime.Milliseconds()))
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

	for taskType, queueingTime := range maxTaskQueueingTime {
		metrics.DataCoordTaskExecuteLatency.
			WithLabelValues(taskType, metrics.Pending).Observe(float64(queueingTime))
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
	execPool := conc.NewPool[struct{}](128)
	checkPool := conc.NewPool[struct{}](128)
	ctx1, cancel := context.WithCancel(ctx)
	return &globalTaskScheduler{
		ctx:          ctx1,
		cancel:       cancel,
		wg:           sync.WaitGroup{},
		mu:           lock.NewKeyLock[int64](),
		pendingTasks: NewPriorityQueuePolicy(),
		runningTasks: typeutil.NewConcurrentMap[int64, Task](),
		execPool:     execPool,
		checkPool:    checkPool,
		cluster:      cluster,
		localSlots:   make(chan struct{}, 128),
	}
}

func (s *globalTaskScheduler) completeOnCoordinator(task Task, local CoordinatorTask) bool {
	taskID := task.GetTaskID()
	select {
	case s.localSlots <- struct{}{}:
	default:
		return false
	}
	if _, exists := s.localTasks.LoadOrStore(taskID, task); exists {
		<-s.localSlots
		return false
	}
	s.pendingTasks.Remove(taskID)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer func() { <-s.localSlots }()
		defer s.localTasks.CompareAndDelete(taskID, task)
		s.mu.RLock(taskID)
		defer s.mu.RUnlock(taskID)
		if _, exists := s.localTasks.Load(taskID); !exists {
			return
		}
		ctx, cancel := context.WithTimeout(s.ctx, paramtable.Get().DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second))
		defer cancel()
		switch local.CompleteOnCoordinator(ctx, s.cluster) {
		case LocalRetry, LocalNeedsWorker:
			s.pendingTasks.Push(task)
		}
	}()
	return true
}
