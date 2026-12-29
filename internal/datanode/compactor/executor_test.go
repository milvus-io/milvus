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
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestCompactionExecutor(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable())

	t.Run("Test_Enqueue_Success", func(t *testing.T) {
		ex := NewExecutor()
		mockC := NewMockCompactor(t)
		mockC.EXPECT().GetPlanID().Return(int64(1))
		mockC.EXPECT().GetSlotUsage().Return(int64(8))

		succeed, err := ex.Enqueue(mockC, taskcommon.Resource{})
		assert.True(t, succeed)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(ex.taskCh))
		assert.Equal(t, int64(8), ex.Slots())

		ex.mu.RLock()
		task, exists := ex.tasks[1]
		ex.mu.RUnlock()
		assert.True(t, exists)
		assert.Equal(t, datapb.CompactionTaskState_executing, task.state)
	})

	t.Run("Test_Enqueue_Duplicate", func(t *testing.T) {
		ex := NewExecutor()
		mockC := NewMockCompactor(t)
		mockC.EXPECT().GetPlanID().Return(int64(1)).Times(2)
		mockC.EXPECT().GetSlotUsage().Return(int64(8))
		mockC.EXPECT().GetChannelName().Return("ch1")

		succeed, err := ex.Enqueue(mockC, taskcommon.Resource{})
		assert.True(t, succeed)
		assert.NoError(t, err)

		succeed, err = ex.Enqueue(mockC, taskcommon.Resource{})
		assert.False(t, succeed)
		assert.Error(t, err)
		assert.True(t, errors.Is(err, merr.ErrDuplicatedCompactionTask))
		assert.Equal(t, 1, len(ex.taskCh))
	})

	t.Run("Test_Slots_NotBlocked_WhenEnqueueWaitsOnFullQueue", func(t *testing.T) {
		ex := NewExecutor()
		for i := 0; i < cap(ex.taskCh); i++ {
			ex.taskCh <- nil
		}

		enqueueHoldingLock := make(chan struct{})
		mockC := NewMockCompactor(t)
		mockC.EXPECT().GetPlanID().Return(int64(100))
		mockC.EXPECT().GetSlotUsage().Run(func() {
			close(enqueueHoldingLock)
		}).Return(int64(8))

		enqueueDone := make(chan struct{})
		go func() {
			defer close(enqueueDone)
			succeed, err := ex.Enqueue(mockC, taskcommon.Resource{})
			assert.True(t, succeed)
			assert.NoError(t, err)
		}()

		require.Eventually(t, func() bool {
			select {
			case <-enqueueHoldingLock:
				return true
			default:
				return false
			}
		}, time.Second, 10*time.Millisecond)

		slotsDone := make(chan int64, 1)
		go func() {
			slotsDone <- ex.Slots()
		}()

		var slotsBlocked bool
		select {
		case slots := <-slotsDone:
			assert.Equal(t, int64(8), slots)
		case <-time.After(100 * time.Millisecond):
			slotsBlocked = true
		}

		<-ex.taskCh
		require.Eventually(t, func() bool {
			select {
			case <-enqueueDone:
				return true
			default:
				return false
			}
		}, time.Second, 10*time.Millisecond)

		if slotsBlocked {
			require.Eventually(t, func() bool {
				select {
				case <-slotsDone:
					return true
				default:
					return false
				}
			}, time.Second, 10*time.Millisecond)
			require.Fail(t, "Slots blocked while Enqueue waited on a full task queue")
		}
	})

	t.Run("Test_Enqueue_DefaultSlotUsage", func(t *testing.T) {
		testCases := []struct {
			name              string
			compactionType    datapb.CompactionType
			expectedSlotUsage int64
		}{
			{
				name:              "MixCompaction",
				compactionType:    datapb.CompactionType_MixCompaction,
				expectedSlotUsage: paramtable.Get().DataCoordCfg.MixCompactionSlotUsage.GetAsInt64(),
			},
			{
				name:              "Level0DeleteCompaction",
				compactionType:    datapb.CompactionType_Level0DeleteCompaction,
				expectedSlotUsage: paramtable.Get().DataCoordCfg.L0DeleteCompactionSlotUsage.GetAsInt64(),
			},
			{
				name:              "ClusteringCompaction",
				compactionType:    datapb.CompactionType_ClusteringCompaction,
				expectedSlotUsage: paramtable.Get().DataCoordCfg.ClusteringCompactionSlotUsage.GetAsInt64(),
			},
			{
				name:              "BumpSchemaVersionCompaction",
				compactionType:    datapb.CompactionType_BumpSchemaVersionCompaction,
				expectedSlotUsage: paramtable.Get().DataCoordCfg.BumpSchemaVersionCompactionSlotUsage.GetAsInt64(),
			},
		}

		for i, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				ex := NewExecutor()
				mockC := NewMockCompactor(t)
				mockC.EXPECT().GetPlanID().Return(int64(i + 10))
				mockC.EXPECT().GetSlotUsage().Return(int64(0)).Times(2)
				mockC.EXPECT().GetCompactionType().Return(tc.compactionType)

				succeed, err := ex.Enqueue(mockC, taskcommon.Resource{})
				assert.True(t, succeed)
				assert.NoError(t, err)
				assert.Equal(t, tc.expectedSlotUsage, ex.Slots())
			})
		}
	})

	t.Run("Test_ExecuteTask_Success", func(t *testing.T) {
		ex := NewExecutor()
		mockC := NewMockCompactor(t)

		planID := int64(1)
		result := &datapb.CompactionPlanResult{
			PlanID: planID,
			State:  datapb.CompactionTaskState_completed,
			Segments: []*datapb.CompactionSegment{
				{
					SegmentID:  100,
					NumOfRows:  1000,
					InsertLogs: nil,
					Deltalogs:  nil,
				},
			},
		}

		mockC.EXPECT().GetCompactionType().Return(datapb.CompactionType_MixCompaction)
		mockC.EXPECT().GetPlanID().Return(planID).Times(3)
		mockC.EXPECT().GetCollection().Return(int64(1))
		mockC.EXPECT().GetChannelName().Return("ch1")
		mockC.EXPECT().GetSlotUsage().Return(int64(8)).Times(2)
		mockC.EXPECT().Compact().Return(result, nil)
		mockC.EXPECT().Complete().Return()

		succeed, err := ex.Enqueue(mockC, taskcommon.Resource{})
		assert.True(t, succeed)
		assert.NoError(t, err)

		ex.executeTask(mockC)

		ex.mu.RLock()
		task, exists := ex.tasks[planID]
		ex.mu.RUnlock()
		assert.True(t, exists)
		assert.Equal(t, datapb.CompactionTaskState_completed, task.state)
		assert.Equal(t, result, task.result)
		assert.Equal(t, int64(0), ex.Slots())
	})

	t.Run("Test_ExecuteTask_Failure", func(t *testing.T) {
		ex := NewExecutor()
		mockC := NewMockCompactor(t)

		planID := int64(2)
		mockC.EXPECT().GetCompactionType().Return(datapb.CompactionType_MixCompaction)
		mockC.EXPECT().GetPlanID().Return(planID)
		mockC.EXPECT().GetCollection().Return(int64(1))
		mockC.EXPECT().GetChannelName().Return("ch1")
		mockC.EXPECT().GetSlotUsage().Return(int64(8)).Times(2)
		mockC.EXPECT().Compact().Return(nil, merr.SegcoreError(2034, "mem allocate failed"))
		mockC.EXPECT().Complete().Return()

		succeed, err := ex.Enqueue(mockC, taskcommon.Resource{})
		assert.True(t, succeed)
		assert.NoError(t, err)

		ex.executeTask(mockC)

		ex.mu.RLock()
		task, exists := ex.tasks[planID]
		ex.mu.RUnlock()
		assert.True(t, exists)
		assert.Equal(t, datapb.CompactionTaskState_failed, task.state)
		// The typed failure must survive into the result so DataCoord can
		// persist the code/reason and decide retryability, instead of the old
		// bare failed state with a nil result.
		assert.NotNil(t, task.result)
		assert.Equal(t, datapb.CompactionTaskState_failed, task.result.GetState())
		failStatus := task.result.GetFailStatus()
		assert.NotNil(t, failStatus)
		assert.NotZero(t, failStatus.GetCode())
		assert.True(t, merr.IsRetryableErr(merr.Error(failStatus)),
			"an OOM failure must carry retriable=true across the wire")
		assert.Equal(t, int64(0), ex.Slots())
	})

	t.Run("Test_RemoveTask", func(t *testing.T) {
		ex := NewExecutor()

		completedTask := &taskState{
			compactor: NewMockCompactor(t),
			state:     datapb.CompactionTaskState_completed,
			result:    &datapb.CompactionPlanResult{PlanID: 1},
		}

		executingTask := &taskState{
			compactor: NewMockCompactor(t),
			state:     datapb.CompactionTaskState_executing,
			result:    nil,
		}

		failedTask := &taskState{
			compactor: NewMockCompactor(t),
			state:     datapb.CompactionTaskState_failed,
			result:    nil,
		}

		completedTask.compactor.(*MockCompactor).EXPECT().GetChannelName().Return("ch1").Maybe()
		executingTask.compactor.(*MockCompactor).EXPECT().GetChannelName().Return("ch2").Maybe()
		failedTask.compactor.(*MockCompactor).EXPECT().GetChannelName().Return("ch3").Maybe()

		ex.tasks[1] = completedTask
		ex.tasks[2] = executingTask
		ex.tasks[3] = failedTask

		ex.RemoveTask(1)
		assert.Equal(t, 2, len(ex.tasks))

		ex.RemoveTask(2)
		assert.Equal(t, 2, len(ex.tasks))

		ex.RemoveTask(3)
		assert.Equal(t, 1, len(ex.tasks))

		_, exists := ex.tasks[2]
		assert.True(t, exists)
	})

	t.Run("Test_GetResults_SinglePlan", func(t *testing.T) {
		ex := NewExecutor()

		result := &datapb.CompactionPlanResult{
			PlanID: 1,
			State:  datapb.CompactionTaskState_completed,
		}

		ex.tasks[1] = &taskState{
			compactor: NewMockCompactor(t),
			state:     datapb.CompactionTaskState_completed,
			result:    result,
		}

		results := ex.GetResults(1)
		assert.Equal(t, 1, len(results))
		assert.Equal(t, result, results[0])
	})

	t.Run("Test_GetResults_NonExistentPlan", func(t *testing.T) {
		ex := NewExecutor()

		results := ex.GetResults(999)
		assert.Equal(t, 1, len(results))
		assert.Equal(t, int64(999), results[0].PlanID)
		assert.Equal(t, datapb.CompactionTaskState_failed, results[0].State)
	})

	t.Run("Test_GetResults_All", func(t *testing.T) {
		ex := NewExecutor()

		mockC1 := NewMockCompactor(t)
		ex.tasks[1] = &taskState{
			compactor: mockC1,
			state:     datapb.CompactionTaskState_executing,
			result:    nil,
		}

		mockC2 := NewMockCompactor(t)
		ex.tasks[2] = &taskState{
			compactor: mockC2,
			state:     datapb.CompactionTaskState_completed,
			result: &datapb.CompactionPlanResult{
				PlanID: 2,
				State:  datapb.CompactionTaskState_completed,
				Type:   datapb.CompactionType_MixCompaction,
			},
		}

		mockC3 := NewMockCompactor(t)
		ex.tasks[3] = &taskState{
			compactor: mockC3,
			state:     datapb.CompactionTaskState_completed,
			result: &datapb.CompactionPlanResult{
				PlanID: 3,
				State:  datapb.CompactionTaskState_completed,
				Type:   datapb.CompactionType_Level0DeleteCompaction,
			},
		}

		results := ex.GetResults(0)
		assert.Equal(t, 3, len(results))

		planIDs := make(map[int64]bool)
		for _, r := range results {
			planIDs[r.PlanID] = true
		}
		assert.True(t, planIDs[1])
		assert.True(t, planIDs[2])
		assert.True(t, planIDs[3])

		assert.Equal(t, 2, len(ex.tasks))
		_, exists := ex.tasks[3]
		assert.False(t, exists)
	})

	t.Run("Test_Start_Context_Cancel", func(t *testing.T) {
		ex := NewExecutor()
		ctx, cancel := context.WithCancel(context.Background())

		done := make(chan bool)
		go func() {
			ex.Start(ctx)
			done <- true
		}()

		cancel()

		select {
		case <-done:
		case <-time.After(100 * time.Millisecond):
			t.Fatal("Start didn't return after context cancel")
		}
	})

	t.Run("Test_Concurrent_Operations", func(t *testing.T) {
		ex := NewExecutor()
		numTasks := 20
		var wg sync.WaitGroup

		for i := 0; i < numTasks; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				mockC := NewMockCompactor(t)
				mockC.EXPECT().GetPlanID().Return(int64(id))
				mockC.EXPECT().GetSlotUsage().Return(int64(1))
				mockC.EXPECT().GetChannelName().Return("ch1").Maybe()

				ex.Enqueue(mockC, taskcommon.Resource{})
			}(i)
		}

		wg.Wait()

		assert.Equal(t, numTasks, len(ex.tasks))
		assert.Equal(t, int64(numTasks), ex.Slots())
	})

	t.Run("Test_CompleteTask_SlotAdjustment", func(t *testing.T) {
		ex := NewExecutor()
		mockC := NewMockCompactor(t)

		planID := int64(1)
		slotUsage := int64(10)

		mockC.EXPECT().GetPlanID().Return(planID)
		mockC.EXPECT().GetSlotUsage().Return(slotUsage).Times(2)
		mockC.EXPECT().Complete().Return()

		ex.Enqueue(mockC, taskcommon.Resource{})
		assert.Equal(t, slotUsage, ex.Slots())

		result := &datapb.CompactionPlanResult{PlanID: planID}
		ex.completeTask(planID, result)

		assert.Equal(t, int64(0), ex.Slots())

		ex.mu.RLock()
		task := ex.tasks[planID]
		ex.mu.RUnlock()
		assert.Equal(t, datapb.CompactionTaskState_completed, task.state)
		assert.Equal(t, result, task.result)
	})

	t.Run("Test_CompleteTask_NegativeSlotProtection", func(t *testing.T) {
		ex := NewExecutor()

		ex.usingSlots = -5

		mockC := NewMockCompactor(t)
		mockC.EXPECT().GetSlotUsage().Return(int64(10))
		mockC.EXPECT().Complete().Return()

		ex.tasks[1] = &taskState{
			compactor: mockC,
			state:     datapb.CompactionTaskState_executing,
		}

		ex.completeTask(1, nil)

		assert.Equal(t, int64(0), ex.Slots())
	})

	t.Run("Test_CompleteTask_DoesNotHoldLockDuringCallbacks", func(t *testing.T) {
		ex := NewExecutor()
		mockC := NewMockCompactor(t)
		planID := int64(10)
		slotUsage := int64(8)

		ex.tasks[planID] = &taskState{
			compactor: mockC,
			state:     datapb.CompactionTaskState_executing,
		}
		ex.usingSlots = slotUsage

		callbackSlots := make(chan int64, 1)
		mockC.EXPECT().GetSlotUsage().Return(slotUsage)
		mockC.EXPECT().Complete().Run(func() {
			callbackSlots <- ex.Slots()
		}).Return()

		done := make(chan struct{})
		go func() {
			defer close(done)
			ex.completeTask(planID, &datapb.CompactionPlanResult{PlanID: planID})
		}()

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("completeTask blocked while invoking compactor callbacks")
		}

		require.Equal(t, int64(0), <-callbackSlots)
		assert.Equal(t, int64(0), ex.Slots())
	})

	t.Run("Test_Task_State_Transitions", func(t *testing.T) {
		ex := NewExecutor()
		mockC := NewMockCompactor(t)

		planID := int64(1)
		mockC.EXPECT().GetPlanID().Return(planID).Times(3)
		mockC.EXPECT().GetSlotUsage().Return(int64(5)).Times(2)
		mockC.EXPECT().GetCollection().Return(int64(1))
		mockC.EXPECT().GetChannelName().Return("ch1")
		mockC.EXPECT().Complete().Return()
		mockC.EXPECT().GetCompactionType().Return(datapb.CompactionType_MixCompaction)

		ex.Enqueue(mockC, taskcommon.Resource{})
		ex.mu.RLock()
		assert.Equal(t, datapb.CompactionTaskState_executing, ex.tasks[planID].state)
		ex.mu.RUnlock()

		mockC.EXPECT().Compact().Return(&datapb.CompactionPlanResult{
			PlanID: planID,
			State:  datapb.CompactionTaskState_completed,
		}, nil).Once()

		ex.executeTask(mockC)

		ex.mu.RLock()
		assert.Equal(t, datapb.CompactionTaskState_completed, ex.tasks[planID].state)
		ex.mu.RUnlock()
	})

	t.Run("Test_GetResults_ExecutingTask", func(t *testing.T) {
		ex := NewExecutor()

		ex.tasks[1] = &taskState{
			compactor: NewMockCompactor(t),
			state:     datapb.CompactionTaskState_executing,
			result:    nil,
		}

		results := ex.GetResults(1)
		assert.Equal(t, 1, len(results))
		assert.Equal(t, int64(1), results[0].PlanID)
		assert.Equal(t, datapb.CompactionTaskState_executing, results[0].State)
	})

	t.Run("Test_Multiple_ExecuteTask", func(t *testing.T) {
		ex := NewExecutor()

		planIDs := []int64{1, 2, 3}
		for _, planID := range planIDs {
			mockC := NewMockCompactor(t)
			mockC.EXPECT().GetCompactionType().Return(datapb.CompactionType_MixCompaction)
			mockC.EXPECT().GetPlanID().Return(planID).Times(3)
			mockC.EXPECT().GetCollection().Return(int64(100))
			mockC.EXPECT().GetChannelName().Return("ch1")
			mockC.EXPECT().GetSlotUsage().Return(int64(4)).Times(2)
			mockC.EXPECT().Complete().Return()

			result := &datapb.CompactionPlanResult{
				PlanID: planID,
				State:  datapb.CompactionTaskState_completed,
				Segments: []*datapb.CompactionSegment{
					{
						SegmentID: planID * 100,
						NumOfRows: planID * 1000,
						Deltalogs: []*datapb.FieldBinlog{
							{
								Binlogs: []*datapb.Binlog{
									{EntriesNum: 10},
								},
							},
						},
					},
				},
			}
			mockC.EXPECT().Compact().Return(result, nil)

			succeed, err := ex.Enqueue(mockC, taskcommon.Resource{})
			require.True(t, succeed)
			require.NoError(t, err)

			ex.executeTask(mockC)
		}

		results := ex.GetResults(0)
		assert.Equal(t, 3, len(results))
		for _, result := range results {
			assert.Equal(t, datapb.CompactionTaskState_completed, result.State)
		}
	})

	t.Run("Test_Resource_Bookkeeping", func(t *testing.T) {
		ex := NewExecutor()
		mockC := NewMockCompactor(t)
		mockC.EXPECT().GetPlanID().Return(int64(1))
		mockC.EXPECT().GetSlotUsage().Return(int64(8))
		mockC.EXPECT().Complete().Return()

		_, err := ex.Enqueue(mockC, taskcommon.Resource{CPU: 2, Memory: 1 << 30})
		assert.NoError(t, err)
		assert.Equal(t, taskcommon.Resource{CPU: 2, Memory: 1 << 30}, ex.Resource())

		// Completion releases exactly what enqueue booked, without asking the task again.
		ex.completeTask(1, &datapb.CompactionPlanResult{PlanID: 1})
		assert.Equal(t, taskcommon.Resource{}, ex.Resource())
	})

	t.Run("Test_Resource_Bookkeeping_OldCoordinator", func(t *testing.T) {
		ex := NewExecutor()
		mockC := NewMockCompactor(t)
		mockC.EXPECT().GetPlanID().Return(int64(2))
		mockC.EXPECT().GetSlotUsage().Return(int64(8))

		// A task from a coordinator that predates the properties books nothing.
		_, err := ex.Enqueue(mockC, taskcommon.Resource{})
		assert.NoError(t, err)
		assert.Equal(t, int64(8), ex.Slots())
		assert.True(t, ex.Resource().IsZero())
	})
}

func compactionHistogramCount(t *testing.T, h prometheus.Observer) uint64 {
	t.Helper()
	sample := &dto.Metric{}
	require.NoError(t, h.(prometheus.Metric).Write(sample))
	return sample.GetHistogram().GetSampleCount()
}

func TestCompactionAttemptLatency(t *testing.T) {
	paramtable.Init()
	q, run := metrics.DataNodeCompactionLatencyInQueue, metrics.DataNodeCompactionLatency
	q.Reset()
	run.Reset()
	t.Cleanup(q.Reset)
	t.Cleanup(run.Reset)
	node := paramtable.GetStringNodeID()
	for _, tc := range []struct {
		kind    datapb.CompactionType
		state   datapb.CompactionTaskState
		err     error
		outcome string
	}{
		{datapb.CompactionType_MixCompaction, datapb.CompactionTaskState_completed, nil, metrics.SuccessLabel},
		{datapb.CompactionType_SortCompaction, datapb.CompactionTaskState_failed, nil, metrics.FailLabel},
		{datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionTaskState_unknown, context.Canceled, metrics.CancelLabel},
		{datapb.CompactionType_ClusteringCompaction, datapb.CompactionTaskState_unknown, context.DeadlineExceeded, "timeout"},
		{datapb.CompactionType_BumpSchemaVersionCompaction, datapb.CompactionTaskState_unknown, errors.New("failed"), metrics.FailLabel},
	} {
		e := NewExecutor()
		task := NewMockCompactor(t)
		task.EXPECT().GetPlanID().Return(int64(7))
		task.EXPECT().GetSlotUsage().Return(int64(1))
		task.EXPECT().GetCollection().Return(int64(2))
		task.EXPECT().GetChannelName().Return("c")
		task.EXPECT().GetCompactionType().Return(tc.kind)
		task.EXPECT().Compact().Return(&datapb.CompactionPlanResult{State: tc.state}, tc.err).Once()
		task.EXPECT().Complete().Return().Once()
		ok, err := e.Enqueue(task, taskcommon.Resource{})
		require.NoError(t, err)
		require.True(t, ok)
		e.executeTask(<-e.taskCh)
		require.EqualValues(t, 1, compactionHistogramCount(t, q.WithLabelValues(node, tc.kind.String(), "started")))
		require.EqualValues(t, 1, compactionHistogramCount(t, run.WithLabelValues(node, tc.kind.String(), tc.outcome)))
	}
	e := NewExecutor()
	task := NewMockCompactor(t)
	kind := datapb.CompactionType_MixCompaction
	task.EXPECT().GetPlanID().Return(int64(9))
	task.EXPECT().GetSlotUsage().Return(int64(1))
	task.EXPECT().GetCompactionType().Return(kind)
	task.EXPECT().Complete().Return().Once()
	ok, err := e.Enqueue(task, taskcommon.Resource{})
	require.True(t, ok)
	require.NoError(t, err)
	e.cancelQueued()
	e.executeTask(<-e.taskCh)
	require.EqualValues(t, 1, compactionHistogramCount(t, q.WithLabelValues(node, kind.String(), metrics.CancelLabel)))
	require.Zero(t, compactionHistogramCount(t, run.WithLabelValues(node, kind.String(), metrics.CancelLabel)))
	require.Zero(t, e.Slots())
}

// Exercise an upgrade, rollback, retry, and another upgrade on one real output.
func checkManifestPolls(t *testing.T, result *datapb.CompactionPlanResult, plan *datapb.CompactionPlan) *datapb.CompactionPlanResult {
	t.Helper()
	original := proto.CloneOf(result)
	seen := make(map[int64]bool)
	for _, seg := range original.GetSegments() {
		require.NotEmpty(t, seg.GetInsertLogs())
		for _, group := range seg.GetInsertLogs() {
			require.Len(t, group.GetBinlogs(), 1)
			log := group.GetBinlogs()[0]
			require.Empty(t, log.GetLogPath())
			require.Positive(t, log.GetLogID())
			require.GreaterOrEqual(t, log.GetLogID(), plan.GetPreAllocatedLogIDs().GetBegin())
			require.Less(t, log.GetLogID(), plan.GetPreAllocatedLogIDs().GetEnd())
			require.False(t, seen[log.GetLogID()])
			seen[log.GetLogID()] = true
		}
	}
	e := NewExecutor()
	c := NewMockCompactor(t)
	c.EXPECT().GetSlotUsage().Return(1)
	c.EXPECT().Complete().Return()
	id := result.GetPlanID()
	e.tasks[id] = &taskState{compactor: c}
	e.completeTask(id, result)
	require.Len(t, e.tasks[id].legacy, len(result.GetSegments()))
	compact := ResultsForPoll(e, id, true)[0]
	for _, seg := range compact.GetSegments() {
		require.Empty(t, seg.GetInsertLogs())
		require.Empty(t, seg.GetField2StatslogPaths())
		require.Empty(t, seg.GetDeltalogs())
		require.Empty(t, seg.GetBm25Logs())
	}
	for _, queryID := range []int64{id, 0} {
		legacy := e.GetResults(queryID)[0]
		require.True(t, proto.Equal(original, legacy), "legacy poll lost writer measurements")
		require.Same(t, compact, ResultsForPoll(e, id, true)[0])
	}
	return compact
}

func TestManifestLogIDs(t *testing.T) {
	groups := []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "placeholder/19"}}}, {Binlogs: []*datapb.Binlog{{}}}}
	alloc := allocator.NewLocalAllocator(51, 53)
	require.NoError(t, assignManifestLogIDs(storage.StorageV2, groups, alloc))
	require.Zero(t, groups[0].Binlogs[0].LogID)
	require.Equal(t, "placeholder/19", groups[0].Binlogs[0].LogPath)
	require.NoError(t, assignManifestLogIDs(storage.StorageV3, groups, alloc))
	require.Empty(t, groups[0].Binlogs[0].LogPath)
	require.EqualValues(t, 51, groups[0].Binlogs[0].LogID)
	require.EqualValues(t, 52, groups[1].Binlogs[0].LogID)
	require.Error(t, assignManifestLogIDs(storage.StorageV3, groups, alloc))
	require.Error(t, assignManifestLogIDs(storage.StorageV3, groups, allocator.NewLocalAllocator(0, 10)))
}

func TestManifestResultFallback(t *testing.T) {
	groups := []*datapb.FieldBinlog{{FieldID: 100, ChildFields: []int64{100}, Binlogs: []*datapb.Binlog{{EntriesNum: 1, LogID: 15, TimestampFrom: 11, TimestampTo: 21}}}}
	seg := &datapb.CompactionSegment{
		SegmentID: 100, NumOfRows: 1, StorageVersion: storage.StorageV3,
		Manifest: `{"base_path":"segments/100","ver":4}`, InsertLogs: groups, Stats: storage.BuildStatsFromFieldBinlogs(groups, nil, nil, nil),
	}
	result := &datapb.CompactionPlanResult{Type: datapb.CompactionType_MixCompaction, State: datapb.CompactionTaskState_completed, Segments: []*datapb.CompactionSegment{seg}}
	for _, change := range []func(*datapb.CompactionPlanResult){
		func(r *datapb.CompactionPlanResult) { r.Type = datapb.CompactionType_Level0DeleteCompaction },
		func(r *datapb.CompactionPlanResult) { r.Type = datapb.CompactionType_HashSplitCompaction },
		func(r *datapb.CompactionPlanResult) { r.State = datapb.CompactionTaskState_failed },
		func(r *datapb.CompactionPlanResult) { r.Segments[0].Manifest = `{"base_path":"segments/100","ver":0}` },
		func(r *datapb.CompactionPlanResult) { r.Segments[0].Stats = nil },
		func(r *datapb.CompactionPlanResult) { r.Segments[0].Stats.LoadResource = nil },
		func(r *datapb.CompactionPlanResult) { r.Segments[0].BaseManifest = seg.Manifest },
		func(r *datapb.CompactionPlanResult) { r.Segments[0].Deltalogs = groups },
	} {
		r := proto.CloneOf(result)
		change(r)
		require.Empty(t, compactManifestOutputs(r))
		require.NotEmpty(t, r.Segments[0].InsertLogs)
	}
	v2 := proto.CloneOf(seg)
	v2.StorageVersion, v2.Manifest = storage.StorageV2, ""
	result.Segments = append(result.Segments, v2)
	require.Len(t, compactManifestOutputs(result), 1)
	require.Empty(t, seg.InsertLogs)
	require.NotEmpty(t, v2.InsertLogs)
}
