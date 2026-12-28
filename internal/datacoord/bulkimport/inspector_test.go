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

package bulkimport

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	task2 "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

func TestImportInspectorSkipsPendingTasksOfTerminalJobs(t *testing.T) {
	for _, state := range []internalpb.ImportJobState{
		internalpb.ImportJobState_Failed, internalpb.ImportJobState_Completed,
	} {
		t.Run(state.String(), func(t *testing.T) {
			importMeta := NewMockImportMeta(t)
			scheduler := task2.NewMockGlobalScheduler(t)
			inspector := NewImportInspector(context.Background(), nil, importMeta, scheduler, nil).(*Inspector)
			job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, State: state}}
			preImport := &PreImportTask{}
			preImport.Task.Store(&datapb.PreImportTask{JobID: 1, TaskID: 10, State: datapb.ImportTaskStateV2_Pending})
			importing := &Task{}
			importing.Task.Store(&datapb.ImportTaskV2{JobID: 1, TaskID: 20, State: datapb.ImportTaskStateV2_Pending})
			importMeta.EXPECT().GetJobBy(mock.Anything, mock.Anything).Return([]ImportJob{job}).Once()
			importMeta.EXPECT().GetJobBy(mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
			importMeta.EXPECT().GetTaskByJob(mock.Anything, int64(1)).Return([]ImportTask{preImport, importing}).Once()
			inspector.Inspect()
		})
	}
}

func TestImportInspectorSchedulesV3PendingTasksWithoutJobGate(t *testing.T) {
	ctx := context.Background()
	importMeta := NewMockImportMeta(t)
	scheduler := task2.NewMockGlobalScheduler(t)
	inspector := NewImportInspector(ctx, nil, importMeta, scheduler, nil).(*Inspector)
	tasks := []ImportTask{
		newReshardTask(&datapb.ReshardTask{JobId: 1, TaskId: 10, State: datapb.ImportTaskStateV2_Pending, NodeId: meta.NullNodeID}, importMeta, nil, nil),
		NewImportTaskV3(&datapb.ImportTaskV3{JobId: 2, TaskId: 20, State: datapb.ImportTaskStateV2_Pending, NodeId: meta.NullNodeID}, importMeta, nil, nil),
	}
	for _, task := range tasks {
		scheduler.EXPECT().Enqueue(task).Once()
		inspector.processPendingTask(task)
	}
}

// TestImportInspectorReshardDispatchGate pins that a Pending ReshardTask is
// enqueued only while the job can accept the dispatch (Pending/Resharding); in
// the early pre-reshard states the inspector skips it, because the task is
// persisted a moment before the job advances to Resharding.
func TestImportInspectorReshardDispatchGate(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		state    internalpb.ImportJobState
		dispatch bool
	}{
		{internalpb.ImportJobState_Resharding, true},
		{internalpb.ImportJobState_Pending, true},
		{internalpb.ImportJobState_PreImporting, false},
		{internalpb.ImportJobState_AssigningIDRange, false},
		{internalpb.ImportJobState_Planning, false},
	} {
		t.Run(tc.state.String(), func(t *testing.T) {
			importMeta := NewMockImportMeta(t)
			scheduler := task2.NewMockGlobalScheduler(t)
			inspector := NewImportInspector(ctx, nil, importMeta, scheduler, nil).(*Inspector)
			job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, State: tc.state}}
			task := newReshardTask(&datapb.ReshardTask{
				JobId: 1, TaskId: 10, State: datapb.ImportTaskStateV2_Pending, NodeId: meta.NullNodeID,
			}, importMeta, nil, nil)
			importMeta.EXPECT().GetJobBy(mock.Anything, mock.Anything).Return([]ImportJob{job}).Once()
			importMeta.EXPECT().GetJobBy(mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
			importMeta.EXPECT().GetTaskByJob(mock.Anything, int64(1)).Return([]ImportTask{task}).Once()
			if tc.dispatch {
				scheduler.EXPECT().Enqueue(task).Once()
			}

			inspector.Inspect()
		})
	}
}

func TestImportInspectorSkipsRetainedCompletedJobsWithRealMeta(t *testing.T) {
	ctx := context.Background()
	im := newTestImportMeta(t)

	// Add 20 retained Completed V3 jobs with completed tasks plus 1 active job with a Pending task.
	for i := int64(1); i <= 20; i++ {
		require.NoError(t, im.AddJob(ctx, &Job{ImportJob: &datapb.ImportJob{
			JobID: i, State: internalpb.ImportJobState_Completed, Version: internalpb.ImportVersion_ImportVersionV3,
		}}))
		require.NoError(t, im.AddTask(ctx, newPreImportTaskV3(&datapb.PreImportTaskV3{
			JobId: i, TaskId: i * 10, State: datapb.ImportTaskStateV2_Completed,
		}, im)))
	}
	require.NoError(t, im.AddJob(ctx, &Job{ImportJob: &datapb.ImportJob{
		JobID: 100, State: internalpb.ImportJobState_PreImporting, Version: internalpb.ImportVersion_ImportVersionV3,
	}}))
	pendingTask := newPreImportTaskV3(&datapb.PreImportTaskV3{
		JobId: 100, TaskId: 1000, State: datapb.ImportTaskStateV2_Pending,
	}, im)
	require.NoError(t, im.AddTask(ctx, pendingTask))

	scheduler := task2.NewMockGlobalScheduler(t)
	scheduler.EXPECT().Enqueue(pendingTask).Once()

	inspector := NewImportInspector(ctx, nil, im, scheduler, nil).(*Inspector)
	require.Len(t, im.GetJobBy(ctx, WithoutJobStates(internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed)), 1)
	inspector.Inspect()
}

func TestImportInspectorEventFilter(t *testing.T) {
	inspector := NewImportInspector(context.Background(), nil, nil, nil, nil).(*Inspector)
	drainDirty := func() []int64 {
		inspector.workMu.Lock()
		defer inspector.workMu.Unlock()
		ids := inspector.dirty.Collect()
		clear(inspector.dirty)
		return ids
	}

	// Per-task Pending AddTask / retry-Pending UpdateTask must NOT wake Inspector
	// (avoids O(N^2) rescans during batch task creation and premature dispatch before
	// Planning finishes UpdateRequestedDiskSize).
	planningJob := &Job{ImportJob: &datapb.ImportJob{JobID: 1, State: internalpb.ImportJobState_Planning, Version: internalpb.ImportVersion_ImportVersionV3}}
	itV3 := NewImportTaskV3(&datapb.ImportTaskV3{JobId: 1, TaskId: 10, State: datapb.ImportTaskStateV2_Pending}, nil, nil, nil)
	inspector.onImportEvent(TaskChangeEvent{Task: itV3, Job: planningJob})
	require.Empty(t, drainDirty())

	inspector.onImportEvent(TaskChangeEvent{Task: itV3, PrevState: datapb.ImportTaskStateV2_InProgress, Job: planningJob})
	require.Empty(t, drainDirty())

	// V3 Failed job / V3 Failed task must NOT wake Inspector (ProcessFailed is V2-only).
	v3Failed := &Job{ImportJob: &datapb.ImportJob{JobID: 1, State: internalpb.ImportJobState_Failed, Version: internalpb.ImportVersion_ImportVersionV3}}
	inspector.onImportEvent(JobChangeEvent{Before: planningJob, After: v3Failed})
	require.Empty(t, drainDirty())

	itV3Failed := NewImportTaskV3(&datapb.ImportTaskV3{JobId: 1, TaskId: 10, State: datapb.ImportTaskStateV2_Failed}, nil, nil, nil)
	inspector.onImportEvent(TaskChangeEvent{Task: itV3Failed, PrevState: datapb.ImportTaskStateV2_InProgress, Job: v3Failed})
	require.Empty(t, drainDirty())

	// Job transitions into PreImporting / Resharding / Importing wake Inspector in batch.
	for _, nextState := range []internalpb.ImportJobState{
		internalpb.ImportJobState_PreImporting,
		internalpb.ImportJobState_Resharding,
		internalpb.ImportJobState_Importing,
	} {
		after := &Job{ImportJob: &datapb.ImportJob{JobID: 1, State: nextState, Version: internalpb.ImportVersion_ImportVersionV3}}
		inspector.onImportEvent(JobChangeEvent{Before: planningJob, After: after})
		require.Equal(t, []int64{1}, drainDirty())
	}

	// Failed job/task events do not wake Inspector; V2 Failed cleanup is handled by inspect()
	// via the (V2, Failed) index bucket.
	v2Importing := &Job{ImportJob: &datapb.ImportJob{JobID: 2, State: internalpb.ImportJobState_Importing, Version: internalpb.ImportVersion_ImportVersionV2}}
	v2Failed := &Job{ImportJob: &datapb.ImportJob{JobID: 2, State: internalpb.ImportJobState_Failed, Version: internalpb.ImportVersion_ImportVersionV2}}
	inspector.onImportEvent(JobChangeEvent{Before: v2Importing, After: v2Failed})
	require.Empty(t, drainDirty())

	v2Task := &Task{}
	v2Task.Task.Store(&datapb.ImportTaskV2{JobID: 2, TaskID: 20, State: datapb.ImportTaskStateV2_Failed, SegmentIDs: []int64{100}})
	inspector.onImportEvent(TaskChangeEvent{Task: v2Task, PrevState: datapb.ImportTaskStateV2_InProgress, Job: v2Failed})
	require.Empty(t, drainDirty())
}

// inspectReadyMeta signals once Inspector.Start's initial inspect() pass has
// finished (after Subscribe and both initial GetJobBy queries), preventing
// event-driven tests from racing their mutations against the startup scan.
type inspectReadyMeta struct {
	ImportMeta
	initialCalls atomic.Int32
	initialDone  chan struct{}
}

func (m *inspectReadyMeta) GetJobBy(ctx context.Context, filters ...ImportJobFilter) []ImportJob {
	jobs := m.ImportMeta.GetJobBy(ctx, filters...)
	if m.initialCalls.Add(1) == 2 {
		close(m.initialDone)
	}
	return jobs
}

func TestImportInspectorEventDrivenWakeup(t *testing.T) {
	ctx := context.Background()
	im := &inspectReadyMeta{
		ImportMeta:  newTestImportMeta(t),
		initialDone: make(chan struct{}),
	}

	enqueuedCh := make(chan ImportTask, 8)
	scheduler := task2.NewMockGlobalScheduler(t)
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(task task2.Task) {
		enqueuedCh <- task.(ImportTask)
	}).Maybe()

	oldInterval := Params.DataCoordCfg.ImportScheduleInterval.SwapTempValue("60")
	defer Params.DataCoordCfg.ImportScheduleInterval.SwapTempValue(oldInterval)

	inspector := NewImportInspector(ctx, nil, im, scheduler, nil).(*Inspector)
	done := make(chan struct{})
	go func() {
		defer close(done)
		inspector.Start()
	}()
	defer func() {
		inspector.Close()
		<-done
	}()

	<-im.initialDone

	// Batch AddTask in AssigningIDRange / Planning followed by state transition wakes
	// Inspector once per stage and dispatches all tasks after requested disk size is persisted.
	require.NoError(t, im.AddJob(ctx, &Job{ImportJob: &datapb.ImportJob{
		JobID:   1,
		State:   internalpb.ImportJobState_AssigningIDRange,
		Version: internalpb.ImportVersion_ImportVersionV3,
	}}))
	rt := newReshardTask(&datapb.ReshardTask{
		JobId: 1, TaskId: 10, State: datapb.ImportTaskStateV2_Pending, NodeId: meta.NullNodeID,
	}, im, nil, nil)
	require.NoError(t, im.AddTask(ctx, rt))
	require.NoError(t, im.UpdateJob(ctx, 1, UpdateJobState(internalpb.ImportJobState_Resharding)))
	select {
	case got := <-enqueuedCh:
		require.Equal(t, int64(10), got.GetTaskID())
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event-driven ReshardTask dispatch after Resharding transition")
	}

	require.NoError(t, im.AddJob(ctx, &Job{ImportJob: &datapb.ImportJob{
		JobID:   2,
		State:   internalpb.ImportJobState_Planning,
		Version: internalpb.ImportVersion_ImportVersionV3,
	}}))
	for _, tid := range []int64{20, 21} {
		it := NewImportTaskV3(&datapb.ImportTaskV3{
			JobId: 2, TaskId: tid, State: datapb.ImportTaskStateV2_Pending, NodeId: meta.NullNodeID,
		}, im, nil, nil)
		require.NoError(t, im.AddTask(ctx, it))
	}
	require.NoError(t, im.UpdateJob(ctx, 2,
		UpdateJobState(internalpb.ImportJobState_Importing),
		UpdateRequestedDiskSize(4096),
	))
	var gotIDs []int64
	for range 2 {
		select {
		case got := <-enqueuedCh:
			require.Equal(t, int64(4096), im.GetJob(ctx, 2).GetRequestedDiskSize())
			gotIDs = append(gotIDs, got.GetTaskID())
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for batch ImportTaskV3 dispatch after Importing transition")
		}
	}
	require.ElementsMatch(t, []int64{20, 21}, gotIDs)
}
