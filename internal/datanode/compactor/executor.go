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

package compactor

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	maxTaskQueueNum = 1024
)

type Executor interface {
	Start(ctx context.Context)
	// Enqueue books resource — DataCoord's cpu/memory estimate for this plan,
	// carried in the CreateTask properties — for the whole run of the task.
	Enqueue(task Compactor, resource taskcommon.Resource) (bool, error)
	Slots() int64
	Resource() taskcommon.Resource
	RemoveTask(planID int64)                                // Deprecated in 2.6
	GetResults(planID int64) []*datapb.CompactionPlanResult // Deprecated in 2.6
}

// taskState represents the state of a compaction task
// State transitions:
//   - executing -> completed (success)
//   - executing -> failed (error)
//
// Once a task reaches completed/failed state, it stays there until removed
type taskState struct {
	queuedAt  time.Time
	compactor Compactor
	state     datapb.CompactionTaskState
	result    *datapb.CompactionPlanResult
	legacy    []legacyManifestOutput
	resource  taskcommon.Resource // booked at enqueue, released at completion
}

type executor struct {
	mu sync.RWMutex

	tasks map[int64]*taskState // planID -> task state

	// Task queue for pending work
	taskCh  chan Compactor
	stopped chan struct{}

	// Slot tracking for resource management
	usingSlots int64

	// Cpu/memory booked for accepted, unfinished compactions. Sits beside
	// usingSlots with the identical lifecycle; DataCoord estimates it.
	usingResource taskcommon.Resource

	// Slots(Slots Cap for DataCoord), ExecPool(MaxCompactionConcurrency) are all trying to control concurrency and resource usage,
	// which creates unnecessary complexity. We should use a single resource pool instead.
}

func NewExecutor() *executor {
	return &executor{
		tasks:      make(map[int64]*taskState),
		taskCh:     make(chan Compactor, maxTaskQueueNum),
		stopped:    make(chan struct{}),
		usingSlots: 0,
	}
}

func getTaskSlotUsage(task Compactor) int64 {
	// Calculate slot usage
	taskSlotUsage := task.GetSlotUsage()
	// compatible for old datacoord or unexpected request
	if taskSlotUsage <= 0 {
		switch task.GetCompactionType() {
		case datapb.CompactionType_ClusteringCompaction:
			taskSlotUsage = paramtable.Get().DataCoordCfg.ClusteringCompactionSlotUsage.GetAsInt64()
		case datapb.CompactionType_MixCompaction:
			taskSlotUsage = paramtable.Get().DataCoordCfg.MixCompactionSlotUsage.GetAsInt64()
		case datapb.CompactionType_Level0DeleteCompaction:
			taskSlotUsage = paramtable.Get().DataCoordCfg.L0DeleteCompactionSlotUsage.GetAsInt64()
		case datapb.CompactionType_BumpSchemaVersionCompaction:
			taskSlotUsage = paramtable.Get().DataCoordCfg.BumpSchemaVersionCompactionSlotUsage.GetAsInt64()
		}
		mlog.Warn(context.TODO(), "illegal task slot usage, change it to a default value",
			mlog.Int64("illegalSlotUsage", task.GetSlotUsage()),
			mlog.Int64("defaultSlotUsage", taskSlotUsage),
			mlog.String("type", task.GetCompactionType().String()))
	}

	return taskSlotUsage
}

func (e *executor) Enqueue(task Compactor, resource taskcommon.Resource) (bool, error) {
	e.mu.Lock()

	planID := task.GetPlanID()

	select {
	case <-e.stopped:
		e.mu.Unlock()
		return false, context.Canceled
	default:
	}

	// Check for duplicate task
	if _, exists := e.tasks[planID]; exists {
		e.mu.Unlock()
		mlog.Warn(context.TODO(), "duplicated compaction task",
			mlog.Int64("planID", planID),
			mlog.String("channel", task.GetChannelName()))
		return false, merr.WrapErrDuplicatedCompactionTask()
	}

	// Update slots and add task
	e.usingSlots += getTaskSlotUsage(task)
	e.usingResource = e.usingResource.Add(resource)
	e.tasks[planID] = &taskState{
		queuedAt:  time.Now(),
		compactor: task,
		state:     datapb.CompactionTaskState_executing,
		result:    nil,
		resource:  resource,
	}
	e.mu.Unlock()

	select {
	case e.taskCh <- task:
		return true, nil
	case <-e.stopped:
		return false, context.Canceled
	}
}

// Slots returns the used slots for compaction
func (e *executor) Slots() int64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.usingSlots
}

// Resource returns the cpu/memory booked by accepted, unfinished compactions.
func (e *executor) Resource() taskcommon.Resource {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.usingResource
}

// completeTask updates task state to completed and adjusts slot usage
func (e *executor) completeTask(planID int64, result *datapb.CompactionPlanResult) {
	// Prepare the immutable response before taking the executor-wide lock.
	if result != nil && result.GetState() == datapb.CompactionTaskState_unknown {
		result.State = datapb.CompactionTaskState_completed
	}
	legacy := compactManifestOutputs(result)

	e.mu.Lock()

	if task, exists := e.tasks[planID]; exists {
		// Update state based on result. A result may now carry a terminal
		// failed state with a typed FailStatus; take the state from the result
		// so the failure survives to the DataCoord query instead of collapsing
		// to a synthetic bare failure.
		if result != nil {
			task.state = result.GetState()
			task.result = result
			task.legacy = legacy
		} else {
			task.state = datapb.CompactionTaskState_failed
		}

		// Adjust slot usage
		e.usingSlots -= getTaskSlotUsage(task.compactor)
		if e.usingSlots < 0 {
			e.usingSlots = 0
		}
		// Release exactly what enqueue booked, never a re-derived value.
		e.usingResource.CPU -= task.resource.CPU
		e.usingResource.Memory -= task.resource.Memory
		e.mu.Unlock()

		task.compactor.Complete()
		return
	}

	e.mu.Unlock()
}

func (e *executor) RemoveTask(planID int64) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if task, exists := e.tasks[planID]; exists {
		// Only remove completed/failed tasks, not executing ones
		if task.state != datapb.CompactionTaskState_executing {
			mlog.Info(context.TODO(), "Compaction task removed",
				mlog.Int64("planID", planID),
				mlog.String("channel", task.compactor.GetChannelName()),
				mlog.String("state", task.state.String()))
			delete(e.tasks, planID)
		}
	}
}

// cancelQueued claims waiting tasks under the same lock as worker admission.
func (e *executor) cancelQueued() {
	e.mu.Lock()
	select {
	case <-e.stopped:
		e.mu.Unlock()
		return
	default:
		close(e.stopped)
	}
	now := time.Now()
	var pending []int64
	for id, t := range e.tasks {
		if !t.queuedAt.IsZero() {
			metrics.DataNodeCompactionLatencyInQueue.WithLabelValues(paramtable.GetStringNodeID(), t.compactor.GetCompactionType().String(), metrics.CancelLabel).Observe(float64(now.Sub(t.queuedAt)) / float64(time.Millisecond))
			t.queuedAt = time.Time{}
			pending = append(pending, id)
		}
	}
	e.mu.Unlock()
	for _, id := range pending {
		e.completeTask(id, nil)
	}
}

func (e *executor) Start(ctx context.Context) {
	// Pool submission may block while every worker is busy.
	stop := context.AfterFunc(ctx, e.cancelQueued)
	defer stop()

	for {
		select {
		case <-ctx.Done():
			e.cancelQueued()
			return
		case task := <-e.taskCh:
			GetExecPool().Submit(func() (any, error) {
				e.executeTask(task)
				return nil, nil
			})
		}
	}
}

func compactionOutcome(result *datapb.CompactionPlanResult, err error) string {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, merr.ErrSegcoreFollyCancel):
		return metrics.CancelLabel
	case errors.Is(err, context.DeadlineExceeded), result.GetState() == datapb.CompactionTaskState_timeout:
		return "timeout"
	case err != nil || result == nil:
		return metrics.FailLabel
	case result.GetState() == datapb.CompactionTaskState_completed || result.GetState() == datapb.CompactionTaskState_unknown:
		return metrics.SuccessLabel
	default:
		return metrics.FailLabel
	}
}

func (e *executor) executeTask(task Compactor) {
	planID := task.GetPlanID()
	e.mu.Lock()
	state := e.tasks[planID]
	if state == nil || state.queuedAt.IsZero() {
		e.mu.Unlock()
		return
	}
	wait := time.Since(state.queuedAt)
	state.queuedAt = time.Time{}
	e.mu.Unlock()
	nodeID, kind := paramtable.GetStringNodeID(), task.GetCompactionType().String()
	metrics.DataNodeCompactionLatencyInQueue.WithLabelValues(nodeID, kind, "started").Observe(float64(wait) / float64(time.Millisecond))
	log := mlog.With(
		mlog.Int64("planID", planID),
		mlog.Int64("collection", task.GetCollection()),
		mlog.String("channel", task.GetChannelName()),
		mlog.String("type", kind),
	)

	log.Info(context.TODO(), "start to execute compaction")

	started := time.Now()
	result, err := task.Compact()
	elapsed := time.Since(started)
	metrics.DataNodeCompactionLatency.WithLabelValues(nodeID, kind, compactionOutcome(result, err)).Observe(float64(elapsed) / float64(time.Millisecond))
	if err != nil {
		log.Warn(context.TODO(), "compaction task failed", mlog.Err(err))
		// Carry the typed error back to DataCoord instead of reducing it to a
		// bare failed state: the code/reason let DataCoord persist a diagnosable
		// fail_reason and decide retryability (e.g. requeue an OOM).
		e.completeTask(task.GetPlanID(), &datapb.CompactionPlanResult{
			PlanID:     task.GetPlanID(),
			State:      datapb.CompactionTaskState_failed,
			Channel:    task.GetChannelName(),
			Type:       task.GetCompactionType(),
			FailStatus: merr.Status(err),
		})
		return
	}

	// Update task with result
	e.completeTask(task.GetPlanID(), result)

	// Emit metrics
	getDataCount := func(binlogs []*datapb.FieldBinlog) int64 {
		count := int64(0)
		for _, binlog := range binlogs {
			for _, fbinlog := range binlog.GetBinlogs() {
				count += fbinlog.GetEntriesNum()
			}
		}
		return count
	}

	var entityCount int64
	var deleteCount int64
	lo.ForEach(result.GetSegments(), func(seg *datapb.CompactionSegment, _ int) {
		entityCount += seg.GetNumOfRows()
		deleteCount += getDataCount(seg.GetDeltalogs())
	})
	metrics.DataNodeWriteDataCount.WithLabelValues(
		paramtable.GetStringNodeID(),
		metrics.CompactionDataSourceLabel,
		metrics.InsertLabel,
		fmt.Sprint(task.GetCollection())).Add(float64(entityCount))
	metrics.DataNodeWriteDataCount.WithLabelValues(
		paramtable.GetStringNodeID(),
		metrics.CompactionDataSourceLabel,
		metrics.DeleteLabel,
		fmt.Sprint(task.GetCollection())).Add(float64(deleteCount))
	log.Info(context.TODO(), "end to execute compaction")
}

func (e *executor) GetResults(planID int64) []*datapb.CompactionPlanResult {
	return e.getResults(planID, false)
}

// ResultsForPoll keeps direct callers and older executors on the original
// contract. An upgraded poller can read the cached manifest result as-is.
func ResultsForPoll(e Executor, planID int64, omitManifestBinlogs bool) []*datapb.CompactionPlanResult {
	if worker, ok := e.(*executor); ok && omitManifestBinlogs {
		return worker.getResults(planID, true)
	}
	return e.GetResults(planID)
}

func (e *executor) getResults(planID int64, omitManifestBinlogs bool) []*datapb.CompactionPlanResult {
	if planID != 0 {
		result := e.getCompactionResult(planID, omitManifestBinlogs)
		return []*datapb.CompactionPlanResult{result}
	}
	return e.getAllCompactionResults(omitManifestBinlogs)
}

func (e *executor) getCompactionResult(planID int64, omitManifestBinlogs bool) *datapb.CompactionPlanResult {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if task, exists := e.tasks[planID]; exists {
		if task.result != nil {
			return task.resultForPoll(omitManifestBinlogs)
		}
		return &datapb.CompactionPlanResult{
			State:  task.state,
			PlanID: planID,
		}
	}

	// Task not found, return failed state
	return &datapb.CompactionPlanResult{
		PlanID: planID,
		State:  datapb.CompactionTaskState_failed,
	}
}

func (e *executor) getAllCompactionResults(omitManifestBinlogs bool) []*datapb.CompactionPlanResult {
	e.mu.Lock()
	defer e.mu.Unlock()

	var (
		executing          []int64
		completed          []int64
		completedLevelZero []int64
	)

	results := make([]*datapb.CompactionPlanResult, 0)

	// Collect results from all tasks
	for planID, task := range e.tasks {
		if task.state == datapb.CompactionTaskState_executing {
			executing = append(executing, planID)
			results = append(results, &datapb.CompactionPlanResult{
				State:  datapb.CompactionTaskState_executing,
				PlanID: planID,
			})
		} else if task.result != nil {
			completed = append(completed, planID)
			results = append(results, task.resultForPoll(omitManifestBinlogs))

			if task.result.GetType() == datapb.CompactionType_Level0DeleteCompaction {
				completedLevelZero = append(completedLevelZero, planID)
			}
		}
	}

	// Remove completed level zero compaction tasks
	for _, planID := range completedLevelZero {
		delete(e.tasks, planID)
	}

	if len(results) > 0 {
		mlog.Info(context.TODO(), "DataNode Compaction results",
			mlog.Int64s("executing", executing),
			mlog.Int64s("completed", completed),
			mlog.Int64s("completed levelzero", completedLevelZero),
		)
	}

	return results
}
