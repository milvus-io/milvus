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

package compaction

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	taskcommon "github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRemoveTasksByChannel_LiliuRepro_DispatchedTasksTrackedUntilDrop(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)

	type reproCase struct {
		name        string
		compType    datapb.CompactionType
		workerFinal datapb.CompactionTaskState
	}
	cases := []reproCase{
		{name: "mix_completed", compType: datapb.CompactionType_MixCompaction, workerFinal: datapb.CompactionTaskState_completed},
		{name: "mix_timeout", compType: datapb.CompactionType_MixCompaction, workerFinal: datapb.CompactionTaskState_timeout},
		{name: "mix_failed", compType: datapb.CompactionType_MixCompaction, workerFinal: datapb.CompactionTaskState_failed},
		{name: "l0_completed", compType: datapb.CompactionType_Level0DeleteCompaction, workerFinal: datapb.CompactionTaskState_completed},
		{name: "bump_completed", compType: datapb.CompactionType_BumpSchemaVersionCompaction, workerFinal: datapb.CompactionTaskState_completed},
		{name: "clustering_completed", compType: datapb.CompactionType_ClusteringCompaction, workerFinal: datapb.CompactionTaskState_completed},
	}

	for idx, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			planID := int64(5000 + idx)
			nodeID := int64(7)
			channel := fmt.Sprintf("ch-repro-%d", idx)

			mockMeta := ctask.NewMockCompactionMeta(t)
			mockMeta.EXPECT().CompactionContext().Return(context.Background()).Maybe()
			mockMeta.EXPECT().AbortProducerChange(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mockMeta.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			mockMeta.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil).Maybe()
			mockMeta.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
			mockMeta.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			unlocked := make(chan struct{})
			mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1001, 1002}, false).
				Run(func(context.Context, []int64, bool) { close(unlocked) }).Once()

			kv := meta.NewMetaMemoryKV()
			taskMeta, err := ctask.NewCompactionTaskMeta(context.Background(), datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)

			var pollCount atomic.Int32
			var completedPolls atomic.Int32
			allowComplete := make(chan struct{})
			dropped := make(chan struct{})

			mockCluster := session.NewMockCluster(t)
			mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
			mockCluster.EXPECT().QueryCompaction(nodeID, &datapb.CompactionStateRequest{PlanID: planID}).
				RunAndReturn(func(int64, *datapb.CompactionStateRequest) (*datapb.CompactionPlanResult, error) {
					pollCount.Add(1)
					select {
					case <-allowComplete:
						completedPolls.Add(1)
						return &datapb.CompactionPlanResult{
							PlanID:   planID,
							State:    tc.workerFinal,
							Segments: []*datapb.CompactionSegment{{SegmentID: 8888, NumOfRows: 100}},
						}, nil
					default:
						return &datapb.CompactionPlanResult{
							PlanID: planID,
							State:  datapb.CompactionTaskState_executing,
						}, nil
					}
				})
			mockCluster.EXPECT().DropCompaction(nodeID, planID).
				RunAndReturn(func(int64, int64) error {
					close(dropped)
					return nil
				}).Once()

			sched := task.NewGlobalTaskScheduler(context.Background(), mockCluster)
			inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
			defer inspector.Stop()

			protoTask := &datapb.CompactionTask{
				PlanID:        planID,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       channel,
				Type:          tc.compType,
				State:         datapb.CompactionTaskState_executing,
				NodeID:        nodeID,
				InputSegments: []int64{1001, 1002},
			}
			var ct ctask.CompactionTask
			switch tc.compType {
			case datapb.CompactionType_MixCompaction:
				ct = ctask.NewMixCompactionTask(protoTask, nil, mockMeta, taskMeta, index.NewTestVersionManager())
			case datapb.CompactionType_Level0DeleteCompaction:
				ct = ctask.NewL0CompactionTask(protoTask, nil, mockMeta, taskMeta)
			case datapb.CompactionType_BumpSchemaVersionCompaction:
				ct = ctask.NewBumpSchemaVersionTask(protoTask, nil, mockMeta, taskMeta, index.NewTestVersionManager())
			case datapb.CompactionType_ClusteringCompaction:
				ct = ctask.NewClusteringCompactionTask(protoTask, nil, mockMeta, taskMeta, nil, nil, nil, nil, nil, sched, index.NewTestVersionManager())
			}

			execBefore := testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
				fmt.Sprintf("%d", nodeID), tc.compType.String(), metrics.Executing))
			inspector.restoreTask(ct)
			require.Equal(t, execBefore+1, testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
				fmt.Sprintf("%d", nodeID), tc.compType.String(), metrics.Executing)))

			sched.Start()
			defer sched.Stop()

			// Wait until at least one executing poll happens.
			require.Eventually(t, func() bool {
				return pollCount.Load() >= 1
			}, 5*time.Second, 5*time.Millisecond)

			// RemoveTasksByChannel must return immediately, detach from executingTasks,
			// decrement Executing metric, and keep the task tracked in globalTaskScheduler.
			inspector.RemoveTasksByChannel(channel)
			require.False(t, inspector.HasCompactionTask(planID))
			require.Equal(t, execBefore, testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
				fmt.Sprintf("%d", nodeID), tc.compType.String(), metrics.Executing)))

			remover := sched.(task.PendingTaskRemover)
			require.True(t, remover.HasTask(planID), "dispatched task must stay tracked in scheduler while worker is executing")

			// While worker is still executing, DropCompaction must NOT be called.
			select {
			case <-dropped:
				t.Fatal("DropCompaction must not be called while DataNode is still executing")
			case <-time.After(60 * time.Millisecond):
			}

			// Worker finishes -> scheduler collects terminal result, skips business commit,
			// persists failed (never timeout/Retry), calls DropCompaction, and removes from scheduler.
			close(allowComplete)
			select {
			case <-dropped:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for scheduler to call DropCompaction")
			}

			require.Eventually(t, func() bool {
				return !remover.HasTask(planID)
			}, 5*time.Second, 5*time.Millisecond)
			require.Equal(t, int32(1), completedPolls.Load(), "terminal poll must run exactly once before Drop")
			require.Equal(t, datapb.CompactionTaskState_failed, ct.GetTaskProto().GetState())
			require.Equal(t, datapb.CompactionTaskState_failed, ct.GetTaskProto().GetTerminalState())
			require.Equal(t, int64(meta.NullNodeID), ct.GetTaskProto().GetNodeID())

			// checkCanceledTasks + cleanFailedTasks drives the task to cleaned and releases locks.
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()

			select {
			case <-unlocked:
			case <-time.After(2 * time.Second):
				t.Fatal("segment compacting lock was not released by Clean()")
			}
			require.Equal(t, datapb.CompactionTaskState_cleaned, ct.GetTaskProto().GetState())
		})
	}
}

func TestRemoveTasksByChannel_ThreeBucketsAndInFlightCreate(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)

	channel := "ch-three-buckets"
	mockMeta := ctask.NewMockCompactionMeta(t)
	mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
	mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, false).Return().Times(4)
	mockMeta.EXPECT().GetHealthySegment(mock.Anything, int64(4004)).Return(meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            4004,
		CollectionID:  1,
		PartitionID:   10,
		InsertChannel: channel,
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		NumOfRows:     10,
		Binlogs:       []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(100, 1)},
	})).Maybe()

	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).Return(int64(9000), int64(9010), nil).Maybe()

	mockCatalog := mocks.NewGenericCatalog(t)
	mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)

	createEntered := make(chan struct{})
	createRelease := make(chan struct{})
	allowRunningComplete := make(chan struct{})
	drop3Done := make(chan struct{})
	drop4Done := make(chan struct{})

	mockCluster := session.NewMockCluster(t)
	// Node 1 has 1 slot so ONLY the in-flight task (6003) is dispatched while 6002 stays pending.
	var slotsGiven atomic.Bool
	mockCluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
		if slotsGiven.CompareAndSwap(false, true) {
			return map[int64]*session.WorkerSlots{1: {NodeID: 1, AvailableSlots: 1}}
		}
		return map[int64]*session.WorkerSlots{1: {NodeID: 1, AvailableSlots: 0}}
	}).Maybe()

	mockCluster.EXPECT().CreateCompaction(int64(1), mock.MatchedBy(func(p *datapb.CompactionPlan) bool {
		return p.GetPlanID() == 6003
	}), mock.Anything, mock.Anything).RunAndReturn(func(int64, *datapb.CompactionPlan, int64, taskcommon.Resource) error {
		close(createEntered)
		<-createRelease
		return nil
	}).Once()
	mockCluster.EXPECT().QueryCompaction(int64(1), &datapb.CompactionStateRequest{PlanID: 6003}).
		Return(&datapb.CompactionPlanResult{PlanID: 6003, State: datapb.CompactionTaskState_completed}, nil).Once()
	mockCluster.EXPECT().DropCompaction(int64(1), int64(6003)).
		RunAndReturn(func(int64, int64) error {
			close(drop3Done)
			return nil
		}).Once()

	var runningCompletedPolls atomic.Int32
	mockCluster.EXPECT().QueryCompaction(int64(2), &datapb.CompactionStateRequest{PlanID: 6004}).
		RunAndReturn(func(int64, *datapb.CompactionStateRequest) (*datapb.CompactionPlanResult, error) {
			select {
			case <-allowRunningComplete:
				runningCompletedPolls.Add(1)
				return &datapb.CompactionPlanResult{PlanID: 6004, State: datapb.CompactionTaskState_completed}, nil
			default:
				return &datapb.CompactionPlanResult{PlanID: 6004, State: datapb.CompactionTaskState_executing}, nil
			}
		})
	mockCluster.EXPECT().DropCompaction(int64(2), int64(6004)).
		RunAndReturn(func(int64, int64) error {
			close(drop4Done)
			return nil
		}).Once()

	sched := task.NewGlobalTaskScheduler(context.Background(), mockCluster)
	inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
	defer inspector.Stop()

	schema := &schemapb.CollectionSchema{Name: "c", Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}

	// Bucket 1: queued in CompactionQueue
	tQueued := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 6001, Type: datapb.CompactionType_MixCompaction, Channel: channel,
		State: datapb.CompactionTaskState_pipelining, NodeID: meta.NullNodeID, InputSegments: []int64{4001},
	}, alloc, mockMeta, taskMeta, index.NewTestVersionManager())
	require.NoError(t, inspector.submitTask(tQueued))

	// Bucket 3b: in-flight CreateTaskOnWorker (smaller PlanID so popped first by priority queue)
	tInFlightCreate := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 6003, Type: datapb.CompactionType_MixCompaction, Channel: channel,
		State: datapb.CompactionTaskState_pipelining, NodeID: meta.NullNodeID, InputSegments: []int64{4004}, Schema: schema,
	}, alloc, mockMeta, taskMeta, index.NewTestVersionManager())
	// Bucket 2: pending in globalTaskScheduler (larger PlanID so remains pending behind 6003)
	tPending := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 6005, Type: datapb.CompactionType_MixCompaction, Channel: channel,
		State: datapb.CompactionTaskState_pipelining, NodeID: meta.NullNodeID, InputSegments: []int64{4002},
	}, alloc, mockMeta, taskMeta, index.NewTestVersionManager())
	// Bucket 3a: already running on worker Node 2
	tRunning := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 6004, Type: datapb.CompactionType_MixCompaction, Channel: channel,
		State: datapb.CompactionTaskState_executing, NodeID: 2, InputSegments: []int64{4003},
	}, alloc, mockMeta, taskMeta, index.NewTestVersionManager())

	inspector.restoreTask(tInFlightCreate)
	inspector.restoreTask(tPending)
	inspector.restoreTask(tRunning)

	sched.Start()
	defer sched.Stop()

	select {
	case <-createEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for 6003 to enter CreateCompaction")
	}

	// RemoveTasksByChannel MUST return immediately without blocking on 6003's CreateCompaction!
	removeDone := make(chan struct{})
	go func() {
		defer close(removeDone)
		inspector.RemoveTasksByChannel(channel)
	}()
	select {
	case <-removeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("RemoveTasksByChannel blocked on in-flight CreateCompaction")
	}

	// Bucket 1 and Bucket 2 are removed immediately without any worker RPC.
	require.Equal(t, 0, inspector.queueTasks.Len())
	require.Equal(t, 0, sched.GetPendingTaskCount(taskcommon.Compaction))
	remover := sched.(task.PendingTaskRemover)
	require.False(t, remover.HasTask(6005), "pending task 6005 must be removed non-blockingly")
	require.True(t, remover.HasTask(6003), "in-flight CreateCompaction task 6003 must remain tracked")

	// Release 6003's CreateCompaction and 6004's execution -> polls completed -> DropCompaction.
	close(createRelease)
	close(allowRunningComplete)

	for _, ch := range []chan struct{}{drop3Done, drop4Done} {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for DropCompaction")
		}
	}

	require.Eventually(t, func() bool {
		return !remover.HasTask(6003) && !remover.HasTask(6004)
	}, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, int32(1), runningCompletedPolls.Load())

	inspector.checkCanceledTasks()
	inspector.cleanFailedTasks()

	for _, tk := range []ctask.CompactionTask{tQueued, tPending, tInFlightCreate, tRunning} {
		require.Equal(t, datapb.CompactionTaskState_cleaned, tk.GetTaskProto().GetState(),
			"planID %d did not converge to cleaned", tk.GetTaskProto().GetPlanID())
	}
}

type testAnalyzeSchedTask struct {
	id      int64
	state   atomic.Int32
	onQuery func()
	onDrop  func()
}

func (a *testAnalyzeSchedTask) GetTaskID() int64             { return a.id }
func (a *testAnalyzeSchedTask) GetTaskType() taskcommon.Type { return taskcommon.Analyze }
func (a *testAnalyzeSchedTask) GetTaskState() taskcommon.State {
	return taskcommon.State(a.state.Load())
}
func (a *testAnalyzeSchedTask) GetTaskSlot() int64                                             { return 1 }
func (a *testAnalyzeSchedTask) GetTaskResource() taskcommon.Resource                           { return taskcommon.Resource{} }
func (a *testAnalyzeSchedTask) GetTaskVersion() int64                                          { return 1 }
func (a *testAnalyzeSchedTask) SetTaskTime(taskcommon.TimeType, time.Time)                     {}
func (a *testAnalyzeSchedTask) GetTaskTime(taskcommon.TimeType) time.Time                      { return time.Time{} }
func (a *testAnalyzeSchedTask) CreateTaskOnWorker(int64, session.Cluster, taskcommon.Resource) {}
func (a *testAnalyzeSchedTask) QueryTaskOnWorker(session.Cluster) {
	if a.onQuery != nil {
		a.onQuery()
	}
}

func (a *testAnalyzeSchedTask) DropTaskOnWorker(session.Cluster) {
	if a.onDrop != nil {
		a.onDrop()
	}
}

func TestRemoveTasksByChannel_ClusteringAnalyzingPhase(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)

	t.Run("pending analyze task removed immediately then parent fails and cleans", func(t *testing.T) {
		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mockMeta.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil).Maybe()
		mockMeta.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{701}, false).Return().Once()

		mockCatalog := mocks.NewGenericCatalog(t)
		mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
		taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)

		mockCluster := session.NewMockCluster(t)
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		// DropCompaction must NEVER be called since NodeID == -1.

		compSched := task.NewGlobalTaskScheduler(context.Background(), mockCluster)
		analyzeSched := task.NewGlobalTaskScheduler(context.Background(), mockCluster)
		inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, compSched, analyzeSched, index.NewTestVersionManager())
		defer inspector.Stop()

		analyzeTk := &testAnalyzeSchedTask{id: 7701}
		analyzeTk.state.Store(int32(taskcommon.Init))
		analyzeSched.Enqueue(analyzeTk)

		parent := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        7001,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-analyze-pending",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_analyzing,
			NodeID:        meta.NullNodeID,
			AnalyzeTaskID: 7701,
			InputSegments: []int64{701},
		}, nil, mockMeta, taskMeta, nil, nil, nil, nil, nil, analyzeSched, index.NewTestVersionManager())
		inspector.restoreTask(parent)

		inspector.RemoveTasksByChannel("ch-analyze-pending")
		analyzeRemover := analyzeSched.(task.PendingTaskRemover)
		compRemover := compSched.(task.PendingTaskRemover)
		require.False(t, analyzeRemover.HasTask(7701), "pending analyze task must be removed immediately")

		compSched.Start()
		defer compSched.Stop()

		require.Eventually(t, func() bool {
			return !compRemover.HasTask(7001)
		}, 5*time.Second, 5*time.Millisecond)
		require.Equal(t, datapb.CompactionTaskState_failed, parent.GetTaskProto().GetState())

		inspector.checkCanceledTasks()
		inspector.cleanFailedTasks()
		require.Equal(t, datapb.CompactionTaskState_cleaned, parent.GetTaskProto().GetState())
	})

	t.Run("running analyze task waits for DropAnalyze before parent fails and cleans", func(t *testing.T) {
		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mockMeta.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil).Maybe()
		mockMeta.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{702}, false).Return().Once()

		mockCatalog := mocks.NewGenericCatalog(t)
		mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
		taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)

		mockCluster := session.NewMockCluster(t)
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()

		compSched := task.NewGlobalTaskScheduler(context.Background(), mockCluster)
		analyzeSched := task.NewGlobalTaskScheduler(context.Background(), mockCluster)
		inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, compSched, analyzeSched, index.NewTestVersionManager())
		defer inspector.Stop()

		allowAnalyzeFinish := make(chan struct{})
		analyzeDropped := make(chan struct{})
		analyzeTk := &testAnalyzeSchedTask{id: 7702}
		analyzeTk.state.Store(int32(taskcommon.InProgress))
		analyzeTk.onQuery = func() {
			select {
			case <-allowAnalyzeFinish:
				analyzeTk.state.Store(int32(taskcommon.Finished))
			default:
			}
		}
		analyzeTk.onDrop = func() {
			close(analyzeDropped)
		}
		analyzeSched.Enqueue(analyzeTk)

		parent := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        7002,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-analyze-running",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_analyzing,
			NodeID:        meta.NullNodeID,
			AnalyzeTaskID: 7702,
			InputSegments: []int64{702},
		}, nil, mockMeta, taskMeta, nil, nil, nil, nil, nil, analyzeSched, index.NewTestVersionManager())
		inspector.restoreTask(parent)

		compSched.Start()
		defer compSched.Stop()
		analyzeSched.Start()
		defer analyzeSched.Stop()

		inspector.RemoveTasksByChannel("ch-analyze-running")
		analyzeRemover := analyzeSched.(task.PendingTaskRemover)
		compRemover := compSched.(task.PendingTaskRemover)
		require.True(t, analyzeRemover.HasTask(7702), "running analyze task must remain tracked")
		require.True(t, compRemover.HasTask(7002), "parent clustering task must wait for analyze task")

		// While analyze is still running, parent remains analyzing and is NOT moved to cleaningTasks.
		time.Sleep(60 * time.Millisecond)
		inspector.checkCanceledTasks()
		require.Equal(t, datapb.CompactionTaskState_analyzing, parent.GetTaskProto().GetState())

		// Allow analyze task to finish and DropAnalyze -> parent fails -> exits compSched -> cleans.
		close(allowAnalyzeFinish)
		select {
		case <-analyzeDropped:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for DropAnalyze")
		}

		require.Eventually(t, func() bool {
			return !analyzeRemover.HasTask(7702) && !compRemover.HasTask(7002)
		}, 5*time.Second, 5*time.Millisecond)
		require.Equal(t, datapb.CompactionTaskState_failed, parent.GetTaskProto().GetState())

		inspector.checkCanceledTasks()
		inspector.cleanFailedTasks()
		require.Equal(t, datapb.CompactionTaskState_cleaned, parent.GetTaskProto().GetState())
	})
}

func TestRemoveTasksByChannel_PreservesAlreadyCompletedAndCommittedStates(t *testing.T) {
	paramtable.Init()

	t.Run("already completed task exited scheduler is never downgraded to failed", func(t *testing.T) {
		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{801}, false).Return().Once()
		mockCatalog := mocks.NewGenericCatalog(t)
		mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
		taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)

		sched := task.NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t))
		defer sched.Stop()
		inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
		defer inspector.Stop()

		tk := ctask.NewMixCompactionTask(&datapb.CompactionTask{
			PlanID:        8001,
			Type:          datapb.CompactionType_MixCompaction,
			Channel:       "ch-done",
			State:         datapb.CompactionTaskState_completed,
			NodeID:        meta.NullNodeID,
			InputSegments: []int64{801},
		}, nil, mockMeta, taskMeta, index.NewTestVersionManager())
		// Put directly into executingTasks (simulating scheduler already exited after completion,
		// before checkCompaction removed it).
		inspector.executingGuard.Lock()
		inspector.addExecutingTaskLocked(tk)
		inspector.executingGuard.Unlock()

		inspector.RemoveTasksByChannel("ch-done")
		inspector.checkCanceledTasks()
		// Must stay completed (NOT downgraded to failed) when entering cleaningTasks.
		require.Equal(t, datapb.CompactionTaskState_completed, tk.GetTaskProto().GetState())

		inspector.cleanFailedTasks()
		require.Equal(t, datapb.CompactionTaskState_cleaned, tk.GetTaskProto().GetState())
	})

	t.Run("meta_saved task without group and committed change group promote to completed", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)

		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().GetCompactionChangeGroup(mock.MatchedBy(func(ct *datapb.CompactionTask) bool {
			return ct.GetPlanID() == 8002
		})).Return(nil, nil).Maybe()
		mockMeta.EXPECT().GetCompactionChangeGroup(mock.MatchedBy(func(ct *datapb.CompactionTask) bool {
			return ct.GetPlanID() == 8003
		})).Return(&model.SegmentChangeGroup{
			GroupID: 8003,
			State:   model.SegmentChangeStateCommitted,
		}, nil).Maybe()
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, false).Return().Twice()

		sched := task.NewGlobalTaskScheduler(ctx, session.NewMockCluster(t))
		defer sched.Stop()
		inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
		defer inspector.Stop()

		tkMetaSaved := ctask.NewMixCompactionTask(&datapb.CompactionTask{
			PlanID: 8002, TriggerID: 80, Type: datapb.CompactionType_MixCompaction, Channel: "ch-committed",
			State: datapb.CompactionTaskState_meta_saved, FailReason: "stale meta_saved reason",
			NodeID: meta.NullNodeID, InputSegments: []int64{802},
		}, nil, mockMeta, taskMeta, index.NewTestVersionManager())
		tkCommitted := ctask.NewMixCompactionTask(&datapb.CompactionTask{
			PlanID: 8003, TriggerID: 80, Type: datapb.CompactionType_MixCompaction, Channel: "ch-committed",
			State: datapb.CompactionTaskState_failed, TerminalState: datapb.CompactionTaskState_failed,
			FailReason: "stale fail reason before commit check",
			NodeID:     1, InputSegments: []int64{803},
		}, nil, mockMeta, taskMeta, index.NewTestVersionManager())

		inspector.executingGuard.Lock()
		inspector.addExecutingTaskLocked(tkMetaSaved)
		inspector.addExecutingTaskLocked(tkCommitted)
		inspector.executingGuard.Unlock()

		inspector.RemoveTasksByChannel("ch-committed")
		inspector.checkCanceledTasks()
		for _, tk := range []ctask.CompactionTask{tkMetaSaved, tkCommitted} {
			require.Equal(t, datapb.CompactionTaskState_completed, tk.GetTaskProto().GetState())
			require.Equal(t, datapb.CompactionTaskState_completed, tk.GetTaskProto().GetTerminalState())
			require.Empty(t, tk.GetTaskProto().GetFailReason())
		}

		inspector.cleanFailedTasks()
		require.Equal(t, datapb.CompactionTaskState_cleaned, tkMetaSaved.GetTaskProto().GetState())
		require.Equal(t, datapb.CompactionTaskState_cleaned, tkCommitted.GetTaskProto().GetState())

		// Reload from KV and strictly assert persisted TerminalState=completed and FailReason="".
		reloadedMeta, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		reloaded := reloadedMeta.GetCompactionTasksByTriggerID(80)
		require.Len(t, reloaded, 2)
		for _, ct := range reloaded {
			require.Equal(t, datapb.CompactionTaskState_cleaned, ct.GetState())
			require.Equal(t, datapb.CompactionTaskState_completed, ct.GetTerminalState())
			require.Empty(t, ct.GetFailReason(), "committed/promoted task %d must persist empty FailReason", ct.GetPlanID())
		}
	})

	t.Run("published clustering task preserves partition stats and promotes to completed", func(t *testing.T) {
		ctx := context.Background()
		catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
		psMeta, err := partitionstats.NewPartitionStatsMeta(ctx, catalog)
		require.NoError(t, err)
		require.NoError(t, psMeta.SavePartitionStatsAndVersion(&datapb.PartitionStatsInfo{
			CollectionID: 1,
			PartitionID:  10,
			VChannel:     "ch-cluster-pub",
			Version:      8004,
		}, 8004))

		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mockMeta.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{804}, false).Return().Once()
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, catalog)
		require.NoError(t, err)
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, catalog)
		require.NoError(t, err)

		sched := task.NewGlobalTaskScheduler(ctx, session.NewMockCluster(t))
		defer sched.Stop()
		inspector := NewCompactionInspector(mockMeta, taskMeta, nil, analyzeMeta, psMeta, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
		defer inspector.Stop()

		tk := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        8004,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-cluster-pub",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_statistic,
			NodeID:        meta.NullNodeID,
			InputSegments: []int64{804},
		}, nil, mockMeta, taskMeta, nil, analyzeMeta, psMeta, nil, nil, sched, index.NewTestVersionManager())

		inspector.executingGuard.Lock()
		inspector.addExecutingTaskLocked(tk)
		inspector.executingGuard.Unlock()

		inspector.RemoveTasksByChannel("ch-cluster-pub")
		inspector.checkCanceledTasks()
		require.Equal(t, datapb.CompactionTaskState_completed, tk.GetTaskProto().GetState())
		require.Equal(t, datapb.CompactionTaskState_completed, tk.GetTaskProto().GetTerminalState())

		inspector.cleanFailedTasks()
		require.Equal(t, datapb.CompactionTaskState_cleaned, tk.GetTaskProto().GetState())
		require.NotNil(t, psMeta.GetPartitionStats(1, 10, "ch-cluster-pub", 8004),
			"published partition stats must NOT be deleted")
	})
}

func TestRemoveTasksByChannel_ScheduleAndAdmitHandoffRace(t *testing.T) {
	paramtable.Init()

	t.Run("deterministic schedule handoff fence drops popped candidate", func(t *testing.T) {
		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(typeutil.NewSet[string]()).Maybe()
		mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{901}, false).Return().Once()
		mockCatalog := mocks.NewGenericCatalog(t)
		mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
		taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)

		sched := task.NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t))
		defer sched.Stop()
		inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
		defer inspector.Stop()

		tk := ctask.NewMixCompactionTask(&datapb.CompactionTask{
			PlanID: 9001, Type: datapb.CompactionType_MixCompaction, Channel: "ch-handoff",
			State: datapb.CompactionTaskState_pipelining, NodeID: meta.NullNodeID, InputSegments: []int64{901},
		}, nil, mockMeta, taskMeta, index.NewTestVersionManager())
		require.NoError(t, inspector.submitTask(tk))

		// Hook selectForSchedule to fire RemoveTasksByChannel right after popping from queueTasks,
		// before schedule() acquires executingGuard.
		var fired atomic.Bool
		var origFn func(*CompactionQueue, func(ctask.CompactionTask) scheduleDecision) ([]ctask.CompactionTask, []*Item[ctask.CompactionTask])
		patch := mockey.Mock((*CompactionQueue).selectForSchedule).To(
			func(cq *CompactionQueue, decide func(ctask.CompactionTask) scheduleDecision) ([]ctask.CompactionTask, []*Item[ctask.CompactionTask]) {
				selected, deferred := origFn(cq, decide)
				if fired.CompareAndSwap(false, true) {
					inspector.RemoveTasksByChannel("ch-handoff")
				}
				return selected, deferred
			}).Origin(&origFn).Build()
		defer patch.UnPatch()

		scheduled := inspector.schedule()
		require.Empty(t, scheduled, "fenced candidate must not be scheduled into executingTasks")
		require.False(t, inspector.HasCompactionTask(9001))
		require.Equal(t, 0, sched.GetPendingTaskCount(taskcommon.Compaction))

		inspector.cleanFailedTasks()
		require.Equal(t, datapb.CompactionTaskState_cleaned, tk.GetTaskProto().GetState())
	})

	t.Run("deterministic admit handoff fence rejects enqueue after channel drop", func(t *testing.T) {
		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Once()
		mockMeta.EXPECT().ReserveGroupSort(mock.Anything).Return(false).Once()
		mockMeta.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, []int64{951}).Return(true, true).Once()
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{951}, false).Return().Once()

		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(1000<<18), nil).Once()

		sched := task.NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t))
		defer sched.Stop()

		mockCatalog := mocks.NewGenericCatalog(t)
		var inspector *Inspector
		var savedCount atomic.Int32
		mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).
			RunAndReturn(mocks.OnSaved(func(_ context.Context, ct *datapb.CompactionTask) error {
				if savedCount.Add(1) == 1 {
					// Simulate RemoveTasksByChannel firing right after etcd save,
					// before submitTaskWithFence pushes the task into queueTasks.
					inspector.RemoveTasksByChannel("ch-admit-fence")
				}
				return nil
			})).Maybe()
		taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)
		inspector = NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, alloc, nil, sched, sched, index.NewTestVersionManager())
		defer inspector.Stop()

		err := inspector.EnqueueCompactionWithContext(context.Background(), &datapb.CompactionTask{
			PlanID:        9501,
			Type:          datapb.CompactionType_MixCompaction,
			Channel:       "ch-admit-fence",
			State:         datapb.CompactionTaskState_pipelining,
			NodeID:        meta.NullNodeID,
			InputSegments: []int64{951},
			Pos:           &msgpb.MsgPosition{Timestamp: 10},
		})
		require.ErrorIs(t, err, merr.ErrChannelNotFound)
		require.Equal(t, 0, inspector.queueTasks.Len(), "fenced task must not enter queueTasks")
		require.False(t, inspector.HasCompactionTask(9501))

		inspector.cleanFailedTasks()
		tasks := taskMeta.GetCompactionTasksByTriggerID(0)
		require.Len(t, tasks, 1)
		require.Equal(t, datapb.CompactionTaskState_cleaned, tasks[0].GetState())
	})

	t.Run("concurrent admit, schedule, and RemoveTasksByChannel stress", func(t *testing.T) {
		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(typeutil.NewSet[string]()).Maybe()
		mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Maybe()
		mockMeta.EXPECT().ReserveGroupSort(mock.Anything).Return(false).Maybe()
		mockMeta.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, mock.Anything).Return(true, true).Maybe()
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, mock.Anything).Return().Maybe()

		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(1000<<18), nil).Maybe()

		mockCatalog := mocks.NewGenericCatalog(t)
		mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
		taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)

		sched := task.NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t))
		defer sched.Stop()
		inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, alloc, nil, sched, sched, index.NewTestVersionManager())
		defer inspector.Stop()

		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			for i := int64(1); i <= 200; i++ {
				_ = inspector.EnqueueCompactionWithContext(context.Background(), &datapb.CompactionTask{
					PlanID:        10000 + i,
					TriggerID:     i % 5,
					Type:          datapb.CompactionType_MixCompaction,
					Channel:       fmt.Sprintf("ch-race-%d", i%4),
					State:         datapb.CompactionTaskState_pipelining,
					NodeID:        meta.NullNodeID,
					InputSegments: []int64{i},
					Pos:           &msgpb.MsgPosition{Timestamp: 10},
				})
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				inspector.schedule()
				inspector.checkCanceledTasks()
				inspector.cleanFailedTasks()
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				inspector.RemoveTasksByChannel(fmt.Sprintf("ch-race-%d", i%4))
			}
		}()
		wg.Wait()

		// Final sweep removes all remaining channels; zero tasks may remain leaked anywhere.
		for i := 0; i < 4; i++ {
			inspector.RemoveTasksByChannel(fmt.Sprintf("ch-race-%d", i))
		}
		inspector.checkCanceledTasks()
		inspector.cleanFailedTasks()

		assertExecutingIndexConsistent(t, inspector)
		assertQueueInvariants(t, inspector.queueTasks)
		require.Equal(t, 0, inspector.queueTasks.Len())
		require.Empty(t, inspector.executingTasks)
		require.Empty(t, inspector.canceledTasks)
		require.Equal(t, 0, sched.GetPendingTaskCount(taskcommon.Compaction))
	})
}

func TestInspector_MetricsSingleOwnershipReconciliation(t *testing.T) {
	paramtable.Init()
	compType := datapb.CompactionType_MixCompaction
	nullNode := fmt.Sprintf("%d", meta.NullNodeID)
	nodeFive := "5"

	pendingGauge := func() float64 {
		return testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(nullNode, compType.String(), metrics.Pending))
	}
	execGauge := func(nodeLabel string) float64 {
		return testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(nodeLabel, compType.String(), metrics.Executing))
	}

	pendingBase := pendingGauge()
	execNullBase := execGauge(nullNode)
	execFiveBase := execGauge(nodeFive)

	mockMeta := ctask.NewMockCompactionMeta(t)
	mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(typeutil.NewSet[string]()).Maybe()
	mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
	mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, false).Return().Maybe()
	mockCatalog := mocks.NewGenericCatalog(t)
	mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)

	mockCluster := session.NewMockCluster(t)
	sched := task.NewGlobalTaskScheduler(context.Background(), mockCluster)
	defer sched.Stop()
	inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
	defer inspector.Stop()

	// 1. Queued task removed by channel: Pending +1 -> -1.
	t1 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 11001, Type: compType, Channel: "ch-m1", State: datapb.CompactionTaskState_pipelining, NodeID: meta.NullNodeID,
	}, nil, mockMeta, taskMeta, index.NewTestVersionManager())
	require.NoError(t, inspector.submitTask(t1))
	require.Equal(t, pendingBase+1, pendingGauge())

	inspector.RemoveTasksByChannel("ch-m1")
	require.Equal(t, pendingBase, pendingGauge())

	// 2. Queued -> scheduled -> CreateTaskOnWorker fails (must NOT touch metrics!) -> RemoveTasksByChannel.
	t2 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 11002, Type: compType, Channel: "ch-m2", State: datapb.CompactionTaskState_pipelining, NodeID: meta.NullNodeID,
	}, nil, mockMeta, taskMeta, index.NewTestVersionManager())
	require.NoError(t, inspector.submitTask(t2))
	require.Equal(t, pendingBase+1, pendingGauge())

	inspector.schedule()
	require.Equal(t, pendingBase, pendingGauge())
	require.Equal(t, execNullBase+1, execGauge(nullNode))

	// Even if task mutates NodeID in memory during CreateTaskOnWorker (e.g. to node 5)
	// before RemoveTasksByChannel, Executing gauge MUST decrement the exact label (nullNode) it incremented!
	t2.SetTask(t2.ShadowClone(ctask.SetNodeID(5)))
	inspector.RemoveTasksByChannel("ch-m2")
	require.Equal(t, execNullBase, execGauge(nullNode))
	require.Equal(t, execFiveBase, execGauge(nodeFive))

	// 3. Dispatched task restored with NodeID=5 -> RemoveTasksByChannel -> checkCanceledTasks -> cleanFailedTasks.
	// Executing must decrement once on detach and never double-decrement during cleanup.
	t3 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 11003, Type: compType, Channel: "ch-m3", State: datapb.CompactionTaskState_executing, NodeID: 5,
	}, nil, mockMeta, taskMeta, index.NewTestVersionManager())
	inspector.restoreTask(t3)
	require.Equal(t, execFiveBase+1, execGauge(nodeFive))

	inspector.RemoveTasksByChannel("ch-m3")
	require.Equal(t, execFiveBase, execGauge(nodeFive))

	sched.RemoveTask(11003)
	inspector.checkCanceledTasks()
	inspector.cleanFailedTasks()
	require.Equal(t, execFiveBase, execGauge(nodeFive))
	require.Equal(t, execNullBase, execGauge(nullNode))
	require.Equal(t, pendingBase, pendingGauge())
}

func TestRemoveTasksByChannel_DropTimeoutRetriesWithoutReQueryOrPrematureClean(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	paramtable.Get().Save(Params.DataCoordCfg.TaskRetryBackoffInterval.Key, "10ms")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskRetryBackoffInterval.Key)

	t.Run("first Drop timeout stays tracked then succeeds on retry without re-query", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)

		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1201}, false).Return().Once()

		drop1Done := make(chan struct{})
		allowDrop2 := make(chan struct{})
		drop2Done := make(chan struct{})
		var dropAttempts atomic.Int32

		mockCluster := session.NewMockCluster(t)
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		// QueryCompaction MUST be called exactly ONCE (never re-queried during Drop retry!).
		mockCluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: 12001}).
			Return(&datapb.CompactionPlanResult{PlanID: 12001, State: datapb.CompactionTaskState_completed}, nil).Once()
		mockCluster.EXPECT().DropCompaction(int64(9), int64(12001)).
			RunAndReturn(func(int64, int64) error {
				if dropAttempts.Add(1) == 1 {
					close(drop1Done)
					return context.DeadlineExceeded
				}
				<-allowDrop2
				close(drop2Done)
				return nil
			}).Twice()

		sched := task.NewGlobalTaskScheduler(context.Background(), mockCluster)
		inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
		defer inspector.Stop()

		tk := ctask.NewMixCompactionTask(&datapb.CompactionTask{
			PlanID:        12001,
			Type:          datapb.CompactionType_MixCompaction,
			Channel:       "ch-drop-retry",
			State:         datapb.CompactionTaskState_executing,
			NodeID:        9,
			InputSegments: []int64{1201},
		}, nil, mockMeta, taskMeta, index.NewTestVersionManager())
		inspector.restoreTask(tk)
		inspector.RemoveTasksByChannel("ch-drop-retry")

		sched.Start()
		defer sched.Stop()

		select {
		case <-drop1Done:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for first DropCompaction attempt")
		}

		// After first Drop timeout: task MUST remain tracked and MUST NOT be cleaned!
		remover := sched.(task.PendingTaskRemover)
		require.True(t, remover.HasTask(12001), "failed Drop must keep task tracked in scheduler")
		inspector.checkCanceledTasks()
		inspector.cleanFailedTasks()
		require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState(),
			"must NOT advance to cleaned before DropCompaction succeeds")

		// Release second Drop -> succeeds -> unregisters -> cleans to cleaned.
		close(allowDrop2)
		select {
		case <-drop2Done:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for second DropCompaction attempt")
		}
		require.Eventually(t, func() bool {
			return !remover.HasTask(12001)
		}, 5*time.Second, 5*time.Millisecond)

		inspector.checkCanceledTasks()
		inspector.cleanFailedTasks()
		require.Equal(t, datapb.CompactionTaskState_cleaned, tk.GetTaskProto().GetState())
		require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
	})

	t.Run("Drop returning ErrNodeNotFound converges immediately", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)

		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1202}, false).Return().Once()

		mockCluster := session.NewMockCluster(t)
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		mockCluster.EXPECT().QueryCompaction(int64(10), &datapb.CompactionStateRequest{PlanID: 12002}).
			Return(&datapb.CompactionPlanResult{PlanID: 12002, State: datapb.CompactionTaskState_completed}, nil).Once()
		mockCluster.EXPECT().DropCompaction(int64(10), int64(12002)).
			Return(merr.WrapErrNodeNotFound(10)).Once()

		sched := task.NewGlobalTaskScheduler(context.Background(), mockCluster)
		inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
		defer inspector.Stop()

		tk := ctask.NewMixCompactionTask(&datapb.CompactionTask{
			PlanID:        12002,
			Type:          datapb.CompactionType_MixCompaction,
			Channel:       "ch-drop-gone",
			State:         datapb.CompactionTaskState_executing,
			NodeID:        10,
			InputSegments: []int64{1202},
		}, nil, mockMeta, taskMeta, index.NewTestVersionManager())
		inspector.restoreTask(tk)
		inspector.RemoveTasksByChannel("ch-drop-gone")

		sched.Start()
		defer sched.Stop()

		remover := sched.(task.PendingTaskRemover)
		require.Eventually(t, func() bool {
			return !remover.HasTask(12002)
		}, 5*time.Second, 5*time.Millisecond)

		inspector.checkCanceledTasks()
		inspector.cleanFailedTasks()
		require.Equal(t, datapb.CompactionTaskState_cleaned, tk.GetTaskProto().GetState())
	})
}

func TestRemoveTasksByChannel_ClusteringSharedSchedulerRealAnalyzeMeta(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)

	t.Run("cancel in AddAnalyzeTask-to-Enqueue gap never enqueues or resurrects", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		catalog := datacoord.NewCatalog(kv, "")
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, catalog)
		require.NoError(t, err)
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, catalog)
		require.NoError(t, err)
		psMeta, err := partitionstats.NewPartitionStatsMeta(ctx, catalog)
		require.NoError(t, err)
		psCleaner := partitionstats.NewPartitionStatsCleaner(cm, catalog, analyzeMeta, psMeta)

		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1301}, false).Return().Once()

		// Shared scheduler for both compaction and analyze (matches server.go:1114-1115).
		sharedSched := task.NewGlobalTaskScheduler(ctx, session.NewMockCluster(t))
		defer sharedSched.Stop()
		inspector := NewCompactionInspector(mt, taskMeta, nil, analyzeMeta, psMeta, nil, psCleaner, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector.Stop()

		parent := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:             13001,
			CollectionID:       1,
			PartitionID:        10,
			Channel:            "ch-analyze-gap",
			Type:               datapb.CompactionType_ClusteringCompaction,
			State:              datapb.CompactionTaskState_pipelining,
			NodeID:             meta.NullNodeID,
			AnalyzeTaskID:      13701,
			InputSegments:      []int64{1301},
			ClusteringKeyField: &schemapb.FieldSchema{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
		}, nil, mt, taskMeta, nil, analyzeMeta, psMeta, psCleaner, nil, sharedSched, index.NewTestVersionManager())

		// Hook AddAnalyzeTask to cancel parent right after persisting AnalyzeTask, before Enqueue!
		var origAdd func(*analyze.AnalyzeMeta, *indexpb.AnalyzeTask) error
		patch := mockey.Mock((*analyze.AnalyzeMeta).AddAnalyzeTask).To(
			func(m *analyze.AnalyzeMeta, at *indexpb.AnalyzeTask) error {
				err := origAdd(m, at)
				parent.Cancel()
				return err
			}).Origin(&origAdd).Build()
		defer patch.UnPatch()

		parent.CreateTaskOnWorker(1, session.NewMockCluster(t), taskcommon.Resource{})
		remover := sharedSched.(task.PendingTaskRemover)
		require.False(t, remover.HasTask(13701), "canceled clustering task must NOT enqueue AnalyzeTask")
		require.Equal(t, datapb.CompactionTaskState_failed, parent.GetTaskProto().GetState())

		// Clean removes real AnalyzeTaskID via PartitionStatsCleaner.
		require.True(t, parent.Clean())
		require.Equal(t, datapb.CompactionTaskState_cleaned, parent.GetTaskProto().GetState())

		// Independent reload from the same KV confirms zero resurrectable AnalyzeTask!
		reloadedAnalyze, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Nil(t, reloadedAnalyze.GetTask(13701), "real AnalyzeTaskID must be dropped from etcd so AnalyzeInspector never resurrects it")
	})

	t.Run("analyze fallback to Init under zero slots is removed by checkCanceledTasks and dropped on Clean", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		catalog := datacoord.NewCatalog(kv, "")
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, catalog)
		require.NoError(t, err)
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, catalog)
		require.NoError(t, err)
		psMeta, err := partitionstats.NewPartitionStatsMeta(ctx, catalog)
		require.NoError(t, err)
		psCleaner := partitionstats.NewPartitionStatsCleaner(cm, catalog, analyzeMeta, psMeta)

		require.NoError(t, analyzeMeta.AddAnalyzeTask(&indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      101,
			SegmentIDs:   []int64{1302},
			TaskID:       13702,
			State:        indexpb.JobState_JobStateInProgress,
		}))

		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1302}, false).Return().Once()

		mockCluster := session.NewMockCluster(t)
		// Zero available slots in the entire cluster!
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 0},
		}).Maybe()

		sharedSched := task.NewGlobalTaskScheduler(ctx, mockCluster)
		inspector := NewCompactionInspector(mt, taskMeta, nil, analyzeMeta, psMeta, nil, psCleaner, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector.Stop()

		// Analyze task starts InProgress, then falls back to Init (pendingTasks) on error!
		analyzeTk := &testAnalyzeSchedTask{id: 13702}
		analyzeTk.state.Store(int32(taskcommon.InProgress))
		var fallBack atomic.Bool
		analyzeTk.onQuery = func() {
			if fallBack.Load() {
				analyzeTk.state.Store(int32(taskcommon.Init))
			}
		}
		sharedSched.Enqueue(analyzeTk)

		parent := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        13002,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-analyze-zero-slots",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_analyzing,
			NodeID:        meta.NullNodeID,
			AnalyzeTaskID: 13702,
			InputSegments: []int64{1302},
		}, nil, mt, taskMeta, nil, analyzeMeta, psMeta, psCleaner, nil, sharedSched, index.NewTestVersionManager())
		inspector.restoreTask(parent)

		sharedSched.Start()
		defer sharedSched.Stop()

		// Cancel while AnalyzeTask is still InProgress -> stays tracked.
		inspector.RemoveTasksByChannel("ch-analyze-zero-slots")
		remover := sharedSched.(task.PendingTaskRemover)
		require.True(t, remover.HasTask(13702))

		// AnalyzeTask fails and falls back to Init (pendingTasks) under 0 slots.
		fallBack.Store(true)

		// Periodic checkCanceledTasks() removes the pending AnalyzeTask even with 0 slots,
		// letting parent transition to failed, exit sharedSched, and Clean!
		require.Eventually(t, func() bool {
			inspector.checkCanceledTasks()
			return !remover.HasTask(13702) && !remover.HasTask(13002)
		}, 5*time.Second, 20*time.Millisecond)

		inspector.checkCanceledTasks()
		inspector.cleanFailedTasks()
		require.Equal(t, datapb.CompactionTaskState_cleaned, parent.GetTaskProto().GetState())

		// Reload AnalyzeMeta from same KV: AnalyzeTask 13702 must be completely gone!
		reloadedAnalyze, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Nil(t, reloadedAnalyze.GetTask(13702), "real AnalyzeTaskID must be dropped on Clean")
	})
}

func TestSchedule_DeferredL0_CancelAndFullQueueRequeue(t *testing.T) {
	paramtable.Init()
	l0Type := datapb.CompactionType_Level0DeleteCompaction
	nullNode := fmt.Sprintf("%d", meta.NullNodeID)
	pendingGauge := func() float64 {
		return testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(nullNode, l0Type.String(), metrics.Pending))
	}

	t.Run("channel drop during SaveCompactionTask failure never resurrects deferred L0", func(t *testing.T) {
		basePending := pendingGauge()
		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(typeutil.NewSet("ch-def-drop")).Maybe()
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1401}, false).Return().Once()

		sched := task.NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t))
		defer sched.Stop()

		var inspector *Inspector
		mockCatalog := mocks.NewGenericCatalog(t)
		var firstSave atomic.Bool
		mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).
			RunAndReturn(mocks.OnSaved(func(_ context.Context, ct *datapb.CompactionTask) error {
				if firstSave.CompareAndSwap(false, true) {
					inspector.RemoveTasksByChannel("ch-def-drop")
					return context.DeadlineExceeded
				}
				return nil
			})).Maybe()
		taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)
		inspector = NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
		defer inspector.Stop()

		l0Task := ctask.NewL0CompactionTask(&datapb.CompactionTask{
			PlanID:        14001,
			Type:          l0Type,
			Channel:       "ch-def-drop",
			State:         datapb.CompactionTaskState_pipelining,
			NodeID:        meta.NullNodeID,
			InputSegments: []int64{1401},
		}, nil, mockMeta, taskMeta)
		require.NoError(t, inspector.submitTask(l0Task))
		require.Equal(t, basePending+1, pendingGauge())

		inspector.schedule()
		require.Equal(t, 0, inspector.queueTasks.Len(), "dropped channel deferred L0 must NOT be requeued")
		require.Equal(t, basePending, pendingGauge())

		inspector.cleanFailedTasks()
		require.Equal(t, datapb.CompactionTaskState_cleaned, l0Task.GetTaskProto().GetState())
	})

	t.Run("SaveCompactionTask failure requeues deferred L0 even when queue is at capacity", func(t *testing.T) {
		basePending := pendingGauge()
		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(typeutil.NewSet("ch-def-full")).Maybe()

		sched := task.NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t))
		defer sched.Stop()

		var inspector *Inspector
		mockCatalog := mocks.NewGenericCatalog(t)
		filler := ctask.NewMixCompactionTask(&datapb.CompactionTask{
			PlanID:  14003,
			Type:    datapb.CompactionType_MixCompaction,
			Channel: "ch-other",
			State:   datapb.CompactionTaskState_pipelining,
			NodeID:  meta.NullNodeID,
		}, nil, mockMeta, nil, index.NewTestVersionManager())

		mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).
			RunAndReturn(mocks.OnSaved(func(_ context.Context, ct *datapb.CompactionTask) error {
				// Fill the queue to its capacity=1 while SaveCompactionTask is in flight!
				require.NoError(t, inspector.queueTasks.Enqueue(filler))
				return context.DeadlineExceeded
			})).Once()
		taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)
		inspector = NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
		inspector.queueTasks = NewCompactionQueue(1, getPrioritizer())
		defer inspector.Stop()

		l0Task := ctask.NewL0CompactionTask(&datapb.CompactionTask{
			PlanID:        14002,
			Type:          l0Type,
			Channel:       "ch-def-full",
			State:         datapb.CompactionTaskState_pipelining,
			NodeID:        meta.NullNodeID,
			InputSegments: []int64{1402},
		}, nil, mockMeta, taskMeta)
		require.NoError(t, inspector.submitTask(l0Task))
		require.Equal(t, basePending+1, pendingGauge())

		inspector.schedule()
		// Both filler and requeued l0Task must be in queueTasks, and Pending gauge remains +1 (not lost!).
		require.Equal(t, 2, inspector.queueTasks.Len())
		require.Equal(t, basePending+1, pendingGauge())

		// Clean up gauge for subsequent tests.
		inspector.RemoveTasksByChannel("ch-def-full")
		require.Equal(t, basePending, pendingGauge())
	})

	t.Run("removeByChannel right before requeueDeferredWithFence locks never resurrects deferred L0", func(t *testing.T) {
		basePending := pendingGauge()
		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(typeutil.NewSet("ch-def-fence")).Maybe()
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1403}, false).Return().Once()

		sched := task.NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t))
		defer sched.Stop()

		kv := meta.NewMetaMemoryKV()
		realCatalog := datacoord.NewCatalog(kv, "")
		mockCatalog := mocks.NewGenericCatalog(t)
		mockCatalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
			return ct.GetState() == datapb.CompactionTaskState_failed
		})).Return(context.DeadlineExceeded).Once()
		mockCatalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
			return ct.GetState() == datapb.CompactionTaskState_cleaned
		})).RunAndReturn(mocks.OnSaved(func(ctx context.Context, ct *datapb.CompactionTask) error {
			return realCatalog.Update(ctx, metastore.SaveCompactionTask(ct))
		})).Once()

		taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)
		inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
		defer inspector.Stop()

		l0Task := ctask.NewL0CompactionTask(&datapb.CompactionTask{
			PlanID:        14004,
			Type:          l0Type,
			Channel:       "ch-def-fence",
			State:         datapb.CompactionTaskState_pipelining,
			NodeID:        meta.NullNodeID,
			InputSegments: []int64{1403},
		}, nil, mockMeta, taskMeta)
		require.NoError(t, inspector.submitTask(l0Task))
		require.Equal(t, basePending+1, pendingGauge())

		// Pause right at the entry of requeueDeferredWithFence (AFTER SaveCompactionTask
		// failed and while queueTasks is empty) and invoke RemoveTasksByChannel("ch-def-fence").
		requeueEntered := make(chan struct{})
		requeueContinue := make(chan struct{})
		var patch *mockey.Mocker
		patch = mockey.Mock((*CompactionQueue).requeueDeferredWithFence).To(func(q *CompactionQueue, tk ctask.CompactionTask, isDropped func() bool) bool {
			close(requeueEntered)
			<-requeueContinue
			patch.UnPatch()
			return q.requeueDeferredWithFence(tk, isDropped)
		}).Build()
		defer patch.UnPatch()

		schedDone := make(chan struct{})
		go func() {
			defer close(schedDone)
			inspector.schedule()
		}()

		<-requeueEntered
		// Queue is already empty; RemoveTasksByChannel atomically fences activeSchedulePasses
		// inside queueTasks.lock before returning.
		require.Equal(t, 0, inspector.queueTasks.Len())
		inspector.RemoveTasksByChannel("ch-def-fence")
		close(requeueContinue)
		<-schedDone

		require.Equal(t, 0, inspector.queueTasks.Len(), "deferred L0 must NEVER resurrect after atomic fence")
		require.Equal(t, basePending, pendingGauge())

		inspector.cleanFailedTasks()
		require.Equal(t, datapb.CompactionTaskState_cleaned, l0Task.GetTaskProto().GetState())
	})
}

func TestRemoveTasksByChannel_ZeroBlockingBehindSlowProcessOnOtherChannel(t *testing.T) {
	paramtable.Init()
	mockMeta := ctask.NewMockCompactionMeta(t)
	mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
	mockMeta.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	mockCatalog := mocks.NewGenericCatalog(t)
	mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)

	processEntered := make(chan struct{})
	processRelease := make(chan struct{})
	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, int64(1)).RunAndReturn(func(context.Context, int64) (*meta.CollectionInfo, error) {
		close(processEntered)
		<-processRelease
		return &meta.CollectionInfo{}, nil
	}).Once()

	sched := task.NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t))
	defer sched.Stop()
	inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, handler, sched, sched, index.NewTestVersionManager())
	defer inspector.Stop()

	slowTask := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
		PlanID:             15001,
		CollectionID:       1,
		Channel:            "ch-slow-A",
		Type:               datapb.CompactionType_ClusteringCompaction,
		State:              datapb.CompactionTaskState_executing,
		NodeID:             1,
		ClusteringKeyField: &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Int64},
	}, nil, mockMeta, taskMeta, nil, nil, nil, nil, handler, sched, index.NewTestVersionManager())

	targetTask := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:  15002,
		Type:    datapb.CompactionType_MixCompaction,
		Channel: "ch-fast-B",
		State:   datapb.CompactionTaskState_pipelining,
		NodeID:  meta.NullNodeID,
	}, nil, mockMeta, taskMeta, index.NewTestVersionManager())

	inspector.restoreTask(slowTask)
	inspector.restoreTask(targetTask)

	checkDone := make(chan struct{})
	go func() {
		defer close(checkDone)
		_ = inspector.checkCompaction()
	}()

	select {
	case <-processEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for ch-slow-A Process() to start")
	}

	// RemoveTasksByChannel on ch-fast-B MUST return immediately while ch-slow-A Process() is blocked!
	start := time.Now()
	inspector.RemoveTasksByChannel("ch-fast-B")
	elapsed := time.Since(start)
	require.Less(t, elapsed, 500*time.Millisecond, "RemoveTasksByChannel blocked behind another channel's slow Process()")
	require.False(t, inspector.HasCompactionTask(15002))
	require.True(t, inspector.HasCompactionTask(15001))

	// Even RemoveTasksByChannel on ch-slow-A itself must return immediately without waiting for Process()!
	start = time.Now()
	inspector.RemoveTasksByChannel("ch-slow-A")
	require.Less(t, time.Since(start), 500*time.Millisecond, "RemoveTasksByChannel must not wait on in-flight Process()")

	// While Process() is still running, checkCanceledTasks() must NOT move 15001 to cleaningTasks.
	inspector.checkCanceledTasks()
	inspector.cleaningGuard.RLock()
	_, inCleanEarly := inspector.cleaningTasks[15001]
	inspector.cleaningGuard.RUnlock()
	require.False(t, inCleanEarly, "must not move task to cleaningTasks while Process() still holds processKeyLock")

	close(processRelease)
	<-checkDone
}

func TestRemoveTasksByChannel_TimeoutRaceCallsDropBeforeUnregister(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)

	mockMeta := ctask.NewMockCompactionMeta(t)
	mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
	mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1601}, false).Return().Once()
	mockCatalog := mocks.NewGenericCatalog(t)
	mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)

	dropped := make(chan struct{})
	mockCluster := session.NewMockCluster(t)
	// Zero worker slots available: canceled timeout/Retry task MUST still reach DropCompaction!
	mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 0},
	}).Maybe()
	mockCluster.EXPECT().QueryCompaction(int64(6), &datapb.CompactionStateRequest{PlanID: 16001}).
		Return(&datapb.CompactionPlanResult{PlanID: 16001, State: datapb.CompactionTaskState_timeout}, nil).Twice()
	mockCluster.EXPECT().DropCompaction(int64(6), int64(16001)).
		RunAndReturn(func(int64, int64) error {
			close(dropped)
			return nil
		}).Once()

	sched := task.NewGlobalTaskScheduler(context.Background(), mockCluster)
	inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
	defer inspector.Stop()

	tk := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:        16001,
		Type:          datapb.CompactionType_MixCompaction,
		Channel:       "ch-timeout-drop",
		State:         datapb.CompactionTaskState_executing,
		NodeID:        6,
		InputSegments: []int64{1601},
	}, nil, mockMeta, taskMeta, index.NewTestVersionManager())
	inspector.restoreTask(tk)

	// Start scheduler: first Query returns timeout (before Cancel); because
	// HasPendingWorkerDrop is true, P2-2 keeps the Retry task in runningTasks
	// with backoff instead of bouncing through pendingTasks or needing slots.
	sched.Start()
	defer sched.Stop()

	remover := sched.(task.PendingTaskRemover)
	require.Eventually(t, func() bool {
		return tk.GetTaskProto().GetState() == datapb.CompactionTaskState_timeout &&
			remover.HasTask(16001) &&
			sched.GetPendingTaskCount(taskcommon.Compaction) == 0
	}, 5*time.Second, 5*time.Millisecond)

	// Now Cancel arrives while task is tracked in runningTasks with State=timeout under 0 slots!
	inspector.RemoveTasksByChannel("ch-timeout-drop")

	select {
	case <-dropped:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for canceled timeout/Retry task to call DropCompaction")
	}

	require.Eventually(t, func() bool {
		return !remover.HasTask(16001)
	}, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())

	inspector.checkCanceledTasks()
	inspector.cleanFailedTasks()
	require.Equal(t, datapb.CompactionTaskState_cleaned, tk.GetTaskProto().GetState())
	require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetTerminalState())
}

func TestCheckCompaction_DetachedTimeoutTaskConfirmsDropAndSyncsTerminalState(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)

	ctx := context.Background()
	kv := meta.NewMetaMemoryKV()
	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
	require.NoError(t, err)

	mockMeta := ctask.NewMockCompactionMeta(t)
	mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
	mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1701}, false).Return().Once()

	var slots atomic.Int64
	dropConfirmed := make(chan struct{})
	mockCluster := session.NewMockCluster(t)
	mockCluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
		return map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: slots.Load()},
		}
	}).Maybe()
	// Poll 1 (before checkCompaction detaches): returns timeout -> scheduler moves task to pendingTasks (Retry).
	// Poll 2 (after checkCompaction detaches & marks canceled under 0 slots): returns timeout -> promoted to failed!
	mockCluster.EXPECT().QueryCompaction(int64(6), &datapb.CompactionStateRequest{PlanID: 17001}).
		Return(&datapb.CompactionPlanResult{PlanID: 17001, State: datapb.CompactionTaskState_timeout}, nil).Twice()
	// Drop 1 fails transiently -> scheduler keeps task and retries; Drop 2 succeeds!
	mockCluster.EXPECT().DropCompaction(int64(6), int64(17001)).Return(context.DeadlineExceeded).Once()
	mockCluster.EXPECT().DropCompaction(int64(6), int64(17001)).RunAndReturn(func(int64, int64) error {
		close(dropConfirmed)
		return nil
	}).Once()

	sched := task.NewGlobalTaskScheduler(ctx, mockCluster)
	inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
	defer inspector.Stop()

	tk := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:        17001,
		Type:          datapb.CompactionType_MixCompaction,
		Channel:       "ch-detached-timeout",
		State:         datapb.CompactionTaskState_executing,
		NodeID:        6,
		InputSegments: []int64{1701},
	}, nil, mockMeta, taskMeta, index.NewTestVersionManager())
	inspector.restoreTask(tk)

	sched.Start()
	defer sched.Stop()

	// Wait for non-canceled task to reach timeout; P2-2 keeps it in runningTasks
	// with backoff under 0 slots instead of bouncing through pendingTasks.
	remover := sched.(task.PendingTaskRemover)
	require.Eventually(t, func() bool {
		return tk.GetTaskProto().GetState() == datapb.CompactionTaskState_timeout &&
			remover.HasTask(17001) &&
			sched.GetPendingTaskCount(taskcommon.Compaction) == 0
	}, 5*time.Second, 5*time.Millisecond)

	// Normal checkCompaction() detaches the timeout task WITHOUT RemoveTasksByChannel.
	// It must mark the task canceled and stage it in canceledTasks so scheduler confirms Drop
	// even under 0 slots (and also when slots are restored).
	require.NoError(t, inspector.checkCompaction())
	require.False(t, inspector.HasCompactionTask(17001))
	require.True(t, tk.IsCanceled())

	// Also restore slots mid-flight to cover both zero-slot and restored-slot paths.
	slots.Store(4)

	select {
	case <-dropConfirmed:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for detached timeout task to confirm DropCompaction")
	}

	require.Eventually(t, func() bool {
		return !remover.HasTask(17001)
	}, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
	require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetTerminalState())

	inspector.checkCanceledTasks()
	inspector.cleanFailedTasks()
	require.Equal(t, datapb.CompactionTaskState_cleaned, tk.GetTaskProto().GetState())
	require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetTerminalState())
	require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
}

func TestCheckCompaction_FailedPendingTaskBehindZeroSlotHeadNeverStarves(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)

	ctx := context.Background()
	kv := meta.NewMetaMemoryKV()
	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
	require.NoError(t, err)

	mockMeta := ctask.NewMockCompactionMeta(t)
	mockMeta.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	mockMeta.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil).Maybe()
	mockMeta.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
	var unlockCount atomic.Int32
	mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1802}, false).
		Run(func(context.Context, []int64, bool) { unlockCount.Add(1) }).Once()

	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, int64(2)).Return(nil, merr.WrapErrCollectionNotFound(2)).Once()

	mockCluster := session.NewMockCluster(t)
	// Cluster has ZERO available worker slots so head task A (18001) stays blocked indefinitely!
	mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 0},
	}).Maybe()

	sched := task.NewGlobalTaskScheduler(ctx, mockCluster)
	inspector := NewCompactionInspector(mockMeta, taskMeta, nil, nil, nil, nil, nil, nil, handler, sched, sched, index.NewTestVersionManager())
	defer inspector.Stop()

	// Task A (smaller PlanID 18001) occupies pendingTasks head with 0 available slots.
	headTaskA := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:        18001,
		CollectionID:  1,
		Type:          datapb.CompactionType_MixCompaction,
		Channel:       "ch-head-blocked",
		State:         datapb.CompactionTaskState_pipelining,
		NodeID:        meta.NullNodeID,
		InputSegments: []int64{1801},
	}, nil, mockMeta, taskMeta, index.NewTestVersionManager())

	// Task B (larger PlanID 18002) is an undispatched Clustering task behind A that
	// fails in Process() because collection 2 was dropped (ErrCollectionNotFound).
	clusterTaskB := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
		PlanID:             18002,
		CollectionID:       2,
		PartitionID:        10,
		Type:               datapb.CompactionType_ClusteringCompaction,
		Channel:            "ch-behind-failed",
		State:              datapb.CompactionTaskState_pipelining,
		NodeID:             meta.NullNodeID,
		InputSegments:      []int64{1802},
		ClusteringKeyField: &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Int64},
	}, nil, mockMeta, taskMeta, nil, nil, nil, nil, handler, sched, index.NewTestVersionManager())

	inspector.restoreTask(headTaskA)
	inspector.restoreTask(clusterTaskB)

	remover := sched.(task.PendingTaskRemover)
	require.True(t, remover.HasTask(18001))
	require.True(t, remover.HasTask(18002))

	sched.Start()
	defer sched.Stop()

	// checkCompaction() drives clusterTaskB's Process() -> failed and detaches it to canceledTasks.
	require.NoError(t, inspector.checkCompaction())
	require.False(t, inspector.HasCompactionTask(18002))
	require.Equal(t, datapb.CompactionTaskState_failed, clusterTaskB.GetTaskProto().GetState())

	// Even while headTaskA stays permanently blocked on 0 slots, clusterTaskB must
	// immediately exit scheduler, pass checkCanceledTasks -> cleanFailedTasks,
	// reach cleaned, and release segment locks strictly once!
	require.Eventually(t, func() bool {
		inspector.checkCanceledTasks()
		inspector.cleanFailedTasks()
		return !remover.HasTask(18002) && clusterTaskB.GetTaskProto().GetState() == datapb.CompactionTaskState_cleaned
	}, 5*time.Second, 10*time.Millisecond)

	require.True(t, remover.HasTask(18001), "head task A must remain queued behind 0 slots")
	require.Equal(t, int32(1), unlockCount.Load(), "clusterTaskB segment locks must be released strictly once")
}

func TestRemoveTasksByChannel_ClusteringRealAnalyzeTaskDoubleNodeNotFoundAndTransientTimeout(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	paramtable.Get().Save(Params.DataCoordCfg.TaskRetryBackoffInterval.Key, "10ms")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskRetryBackoffInterval.Key)

	t.Run("online cancel with double ErrNodeNotFound terminates real AnalyzeTask and cleans parent", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		cat := datacoord.NewCatalog(kv, "")
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, cat)
		require.NoError(t, err)
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, cat)
		require.NoError(t, err)
		psMeta, err := partitionstats.NewPartitionStatsMeta(ctx, cat)
		require.NoError(t, err)
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		psCleaner := partitionstats.NewPartitionStatsCleaner(cm, cat, analyzeMeta, psMeta)

		const (
			planID    int64 = 19001
			analyzeID int64 = 19701
			nodeID    int64 = 77
		)
		analyzeProto := &indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			SegmentIDs:   []int64{1901},
			TaskID:       analyzeID,
			NodeID:       nodeID,
			State:        indexpb.JobState_JobStateInProgress,
		}
		require.NoError(t, analyzeMeta.AddAnalyzeTask(analyzeProto))

		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
		var unlockCount atomic.Int32
		mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1901}, false).
			Run(func(context.Context, []int64, bool) { unlockCount.Add(1) }).Once()

		allowNodeGone := make(chan struct{})
		mockCluster := session.NewMockCluster(t)
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		mockCluster.EXPECT().QueryAnalyze(nodeID, mock.Anything).RunAndReturn(func(int64, *workerpb.QueryJobsRequest) (*workerpb.AnalyzeResults, error) {
			select {
			case <-allowNodeGone:
				return nil, merr.WrapErrNodeNotFound(nodeID)
			default:
				return &workerpb.AnalyzeResults{
					Results: []*workerpb.AnalyzeResult{{TaskID: analyzeID, State: indexpb.JobState_JobStateInProgress}},
				}, nil
			}
		}).Maybe()
		mockCluster.EXPECT().DropAnalyze(nodeID, analyzeID).Return(merr.WrapErrNodeNotFound(nodeID)).Once()

		sharedSched := task.NewGlobalTaskScheduler(ctx, mockCluster)
		inspector := NewCompactionInspector(mt, taskMeta, nil, analyzeMeta, psMeta, nil, psCleaner, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector.Stop()

		realAnalyzeTask := analyze.NewAnalyzeTask(analyzeProto, mt, analyzeMeta)
		sharedSched.Enqueue(realAnalyzeTask)

		parent := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        planID,
			TriggerID:     19,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-analyze-node-gone",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_analyzing,
			NodeID:        meta.NullNodeID,
			AnalyzeTaskID: analyzeID,
			InputSegments: []int64{1901},
		}, nil, mt, taskMeta, nil, analyzeMeta, psMeta, psCleaner, nil, sharedSched, index.NewTestVersionManager())
		inspector.restoreTask(parent)

		sharedSched.Start()
		defer sharedSched.Stop()

		inspector.RemoveTasksByChannel("ch-analyze-node-gone")
		remover := sharedSched.(task.PendingTaskRemover)
		require.True(t, remover.HasTask(analyzeID))
		require.Equal(t, int32(0), unlockCount.Load(), "must not unlock while AnalyzeTask is still InProgress")

		// Worker node permanently deregisters -> QueryAnalyze and DropAnalyze both return ErrNodeNotFound.
		close(allowNodeGone)

		require.Eventually(t, func() bool {
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			return !remover.HasTask(analyzeID) && !remover.HasTask(planID) &&
				parent.GetTaskProto().GetState() == datapb.CompactionTaskState_cleaned
		}, 5*time.Second, 15*time.Millisecond)

		require.Equal(t, int32(1), unlockCount.Load(), "segment lock must unlock strictly once (0 -> 1)")

		// Reload KV to confirm cleaned parent and dropped/failed AnalyzeTask (zero resurrection).
		reloadedTM, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		tasks := reloadedTM.GetCompactionTasksByTriggerID(19)
		require.Len(t, tasks, 1)
		require.Equal(t, datapb.CompactionTaskState_cleaned, tasks[0].GetState())
		reloadedAM, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Nil(t, reloadedAM.GetTask(analyzeID))
	})

	t.Run("restart recovery with double ErrNodeNotFound cleans obsolete analyzing parent with zero unlock", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		cat1 := datacoord.NewCatalog(kv, "")
		am1, err := analyze.NewAnalyzeMeta(ctx, cat1)
		require.NoError(t, err)
		tm1, err := ctask.NewCompactionTaskMeta(ctx, cat1)
		require.NoError(t, err)

		const (
			planID    int64 = 19002
			analyzeID int64 = 19702
			nodeID    int64 = 78
		)
		require.NoError(t, am1.AddAnalyzeTask(&indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			SegmentIDs:   []int64{1902},
			TaskID:       analyzeID,
			NodeID:       nodeID,
			State:        indexpb.JobState_JobStateInProgress,
		}))
		require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
			PlanID:                 planID,
			TriggerID:              20,
			CollectionID:           1,
			PartitionID:            10,
			Channel:                "ch-analyze-restart-gone",
			Type:                   datapb.CompactionType_ClusteringCompaction,
			State:                  datapb.CompactionTaskState_analyzing,
			NodeID:                 meta.NullNodeID,
			AnalyzeTaskID:          analyzeID,
			InputSegments:          []int64{1902},
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19000, End: 19010},
		}))

		// Process 2: Independent reload.
		cat2 := datacoord.NewCatalog(kv, "")
		am2, err := analyze.NewAnalyzeMeta(ctx, cat2)
		require.NoError(t, err)
		tm2, err := ctask.NewCompactionTaskMeta(ctx, cat2)
		require.NoError(t, err)

		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
		mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).
			Return(merr.WrapErrSegmentNotFound(1902)).Once()
		// SetSegmentsCompacting MUST NOT be called (ownsSegmentLocks=false).

		mockCluster := session.NewMockCluster(t)
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		mockCluster.EXPECT().QueryAnalyze(nodeID, mock.Anything).Return(nil, merr.WrapErrNodeNotFound(nodeID)).Once()
		mockCluster.EXPECT().DropAnalyze(nodeID, analyzeID).Return(merr.WrapErrNodeNotFound(nodeID)).Once()

		sharedSched := task.NewGlobalTaskScheduler(ctx, mockCluster)
		inspector := NewCompactionInspector(mt, tm2, nil, am2, nil, nil, nil, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector.Stop()

		// Simulate AnalyzeInspector reloading the in-progress AnalyzeTask into sharedSched.
		sharedSched.Enqueue(analyze.NewAnalyzeTask(am2.GetTask(analyzeID), mt, am2))
		require.NoError(t, inspector.LoadMeta())

		sharedSched.Start()
		defer sharedSched.Stop()

		remover := sharedSched.(task.PendingTaskRemover)
		require.Eventually(t, func() bool {
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			return !remover.HasTask(analyzeID) && !remover.HasTask(planID)
		}, 5*time.Second, 15*time.Millisecond)

		reloadedTM, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		tasks := reloadedTM.GetCompactionTasksByTriggerID(20)
		require.Len(t, tasks, 1)
		require.Equal(t, datapb.CompactionTaskState_cleaned, tasks[0].GetState())
		reloadedAM, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Equal(t, indexpb.JobState_JobStateFailed, reloadedAM.GetTask(analyzeID).GetState())
		require.Equal(t, int64(0), reloadedAM.GetTask(analyzeID).GetNodeID(),
			"atomic persistence must clear AnalyzeTask NodeID=0 in KV alongside JobStateFailed")
	})

	t.Run("transient QueryAnalyze timeout keeps retrying without premature failure", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		cat := datacoord.NewCatalog(kv, "")
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, cat)
		require.NoError(t, err)
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, cat)
		require.NoError(t, err)

		const (
			planID    int64 = 19003
			analyzeID int64 = 19703
			nodeID    int64 = 79
		)
		analyzeProto := &indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			SegmentIDs:   []int64{1903},
			TaskID:       analyzeID,
			NodeID:       nodeID,
			State:        indexpb.JobState_JobStateInProgress,
		}
		require.NoError(t, analyzeMeta.AddAnalyzeTask(analyzeProto))

		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1903}, false).Return().Once()

		var timeoutPolls atomic.Int32
		allowFinish := make(chan struct{})
		mockCluster := session.NewMockCluster(t)
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		mockCluster.EXPECT().QueryAnalyze(nodeID, mock.Anything).RunAndReturn(func(int64, *workerpb.QueryJobsRequest) (*workerpb.AnalyzeResults, error) {
			select {
			case <-allowFinish:
				return &workerpb.AnalyzeResults{
					Results: []*workerpb.AnalyzeResult{{TaskID: analyzeID, State: indexpb.JobState_JobStateFinished}},
				}, nil
			default:
				timeoutPolls.Add(1)
				return nil, context.DeadlineExceeded
			}
		}).Maybe()
		// DropAnalyze MUST only be called once the live worker finishes (NOT during transient timeout)!
		mockCluster.EXPECT().DropAnalyze(nodeID, analyzeID).Return(nil).Once()

		sharedSched := task.NewGlobalTaskScheduler(ctx, mockCluster)
		inspector := NewCompactionInspector(mt, taskMeta, nil, analyzeMeta, nil, nil, nil, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector.Stop()

		sharedSched.Enqueue(analyze.NewAnalyzeTask(analyzeProto, mt, analyzeMeta))
		parent := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        planID,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-analyze-transient",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_analyzing,
			NodeID:        meta.NullNodeID,
			AnalyzeTaskID: analyzeID,
			InputSegments: []int64{1903},
		}, nil, mt, taskMeta, nil, analyzeMeta, nil, nil, nil, sharedSched, index.NewTestVersionManager())
		inspector.restoreTask(parent)

		inspector.RemoveTasksByChannel("ch-analyze-transient")
		sharedSched.Start()
		defer sharedSched.Stop()

		// Wait for at least 2 transient timeout polls: AnalyzeTask MUST stay tracked and InProgress!
		require.Eventually(t, func() bool {
			return timeoutPolls.Load() >= 2
		}, 5*time.Second, 10*time.Millisecond)
		remover := sharedSched.(task.PendingTaskRemover)
		require.True(t, remover.HasTask(analyzeID), "transient timeout must keep AnalyzeTask retrying without premature failure")
		require.Equal(t, indexpb.JobState_JobStateInProgress, analyzeMeta.GetTask(analyzeID).GetState())

		// Worker recovers and finishes -> DropAnalyze called -> parent converges to cleaned!
		close(allowFinish)
		require.Eventually(t, func() bool {
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			return !remover.HasTask(analyzeID) && !remover.HasTask(planID) &&
				parent.GetTaskProto().GetState() == datapb.CompactionTaskState_cleaned
		}, 5*time.Second, 15*time.Millisecond)
	})
}

type interceptCatalog struct {
	metastore.GenericCatalog
	onUpdate func(ops ...metastore.UpdateAction) error
}

func (ic *interceptCatalog) Update(ctx context.Context, ops ...metastore.UpdateAction) error {
	if ic.onUpdate != nil {
		if err := ic.onUpdate(ops...); err != nil {
			return err
		}
	}
	return ic.GenericCatalog.Update(ctx, ops...)
}

func TestRemoveTasksByChannel_AnalyzeRetryDropAndPendingCancel(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)
	paramtable.Get().Save(Params.DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskRetryBackoffInterval.Key)

	t.Run("P1-1a: JobStateRetry DropAnalyze deletes DN entry then times out -> retries idempotent Drop without ErrServiceInternal stall", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		cat := datacoord.NewCatalog(kv, "")
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, cat)
		require.NoError(t, err)
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, cat)
		require.NoError(t, err)

		const (
			planID    int64 = 19101
			analyzeID int64 = 19801
			nodeID    int64 = 81
		)
		analyzeProto := &indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			SegmentIDs:   []int64{1911},
			TaskID:       analyzeID,
			NodeID:       nodeID,
			State:        indexpb.JobState_JobStateInProgress,
		}
		require.NoError(t, analyzeMeta.AddAnalyzeTask(analyzeProto))

		var unlockCount atomic.Int32
		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1911}, false).Run(func(context.Context, []int64, bool) {
			unlockCount.Add(1)
		}).Once()

		var dropAttempts atomic.Int32
		allowDropSucceed := make(chan struct{})
		mockCluster := session.NewMockCluster(t)
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		// QueryAnalyze returns JobStateRetry ONCE; if retried after Drop deleted the DN entry,
		// QueryAnalyze would fail the strict .Once() expectation (simulating ErrServiceInternal stall).
		mockCluster.EXPECT().QueryAnalyze(nodeID, mock.Anything).Return(&workerpb.AnalyzeResults{
			Results: []*workerpb.AnalyzeResult{{
				TaskID:     analyzeID,
				State:      indexpb.JobState_JobStateRetry,
				FailReason: "worker retry",
			}},
		}, nil).Once()
		mockCluster.EXPECT().DropAnalyze(nodeID, analyzeID).RunAndReturn(func(int64, int64) error {
			dropAttempts.Add(1)
			select {
			case <-allowDropSucceed:
				return nil
			default:
				return context.DeadlineExceeded
			}
		}).Maybe()

		sharedSched := task.NewGlobalTaskScheduler(ctx, mockCluster)
		inspector := NewCompactionInspector(mt, taskMeta, nil, analyzeMeta, nil, nil, nil, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector.Stop()

		sharedSched.Enqueue(analyze.NewAnalyzeTask(analyzeProto, mt, analyzeMeta))
		parent := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        planID,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-analyze-retry-drop-timeout",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_analyzing,
			NodeID:        meta.NullNodeID,
			AnalyzeTaskID: analyzeID,
			InputSegments: []int64{1911},
		}, nil, mt, taskMeta, nil, analyzeMeta, nil, nil, nil, sharedSched, index.NewTestVersionManager())
		inspector.restoreTask(parent)

		inspector.RemoveTasksByChannel("ch-analyze-retry-drop-timeout")
		sharedSched.Start()
		defer sharedSched.Stop()

		// Wait until at least 2 DropAnalyze attempts happened while Drop times out.
		require.Eventually(t, func() bool {
			return dropAttempts.Load() >= 2
		}, 5*time.Second, 15*time.Millisecond)
		inspector.checkCanceledTasks()
		inspector.cleanFailedTasks()
		require.Zero(t, unlockCount.Load(), "parent must NOT unlock while DropAnalyze is still timing out")

		// Release DropAnalyze to succeed -> skips QueryAnalyze, atomically saves (Failed, NodeID=0), parent unlocks 0 -> 1.
		close(allowDropSucceed)
		remover := sharedSched.(task.PendingTaskRemover)
		require.Eventually(t, func() bool {
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			return !remover.HasTask(analyzeID) && !remover.HasTask(planID) &&
				parent.GetTaskProto().GetState() == datapb.CompactionTaskState_cleaned
		}, 5*time.Second, 15*time.Millisecond)

		require.Equal(t, int32(1), unlockCount.Load())
		reloadedAM, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Equal(t, indexpb.JobState_JobStateFailed, reloadedAM.GetTask(analyzeID).GetState())
		require.Equal(t, int64(0), reloadedAM.GetTask(analyzeID).GetNodeID())
	})

	t.Run("P1-1b: DropAnalyze succeeds then Failed KV save fails once -> retries KV save without re-querying or re-dropping", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		realCat := datacoord.NewCatalog(kv, "")

		var failedSaveAttempts atomic.Int32
		cat := &interceptCatalog{
			GenericCatalog: realCat,
			onUpdate: func(ops ...metastore.UpdateAction) error {
				for _, op := range ops {
					if at, ok := op.Entry.(*indexpb.AnalyzeTask); ok && at.GetState() == indexpb.JobState_JobStateFailed {
						if failedSaveAttempts.Add(1) == 1 {
							return merr.WrapErrServiceInternalMsg("transient kv failure on Failed save")
						}
					}
				}
				return nil
			},
		}
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, cat)
		require.NoError(t, err)
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, realCat)
		require.NoError(t, err)

		const (
			planID    int64 = 19102
			analyzeID int64 = 19802
			nodeID    int64 = 82
		)
		analyzeProto := &indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			SegmentIDs:   []int64{1912},
			TaskID:       analyzeID,
			NodeID:       nodeID,
			State:        indexpb.JobState_JobStateInProgress,
		}
		require.NoError(t, analyzeMeta.AddAnalyzeTask(analyzeProto))

		var unlockCount atomic.Int32
		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1912}, false).Run(func(context.Context, []int64, bool) {
			unlockCount.Add(1)
		}).Once()

		mockCluster := session.NewMockCluster(t)
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		// Both QueryAnalyze and DropAnalyze MUST be called strictly ONCE!
		mockCluster.EXPECT().QueryAnalyze(nodeID, mock.Anything).Return(&workerpb.AnalyzeResults{
			Results: []*workerpb.AnalyzeResult{{
				TaskID:     analyzeID,
				State:      indexpb.JobState_JobStateRetry,
				FailReason: "worker retry",
			}},
		}, nil).Once()
		mockCluster.EXPECT().DropAnalyze(nodeID, analyzeID).Return(nil).Once()

		sharedSched := task.NewGlobalTaskScheduler(ctx, mockCluster)
		inspector := NewCompactionInspector(mt, taskMeta, nil, analyzeMeta, nil, nil, nil, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector.Stop()

		sharedSched.Enqueue(analyze.NewAnalyzeTask(analyzeProto, mt, analyzeMeta))
		parent := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        planID,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-analyze-retry-save-fail",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_analyzing,
			NodeID:        meta.NullNodeID,
			AnalyzeTaskID: analyzeID,
			InputSegments: []int64{1912},
		}, nil, mt, taskMeta, nil, analyzeMeta, nil, nil, nil, sharedSched, index.NewTestVersionManager())
		inspector.restoreTask(parent)

		inspector.RemoveTasksByChannel("ch-analyze-retry-save-fail")
		sharedSched.Start()
		defer sharedSched.Stop()

		remover := sharedSched.(task.PendingTaskRemover)
		require.Eventually(t, func() bool {
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			return !remover.HasTask(analyzeID) && !remover.HasTask(planID) &&
				parent.GetTaskProto().GetState() == datapb.CompactionTaskState_cleaned
		}, 5*time.Second, 15*time.Millisecond)

		require.GreaterOrEqual(t, failedSaveAttempts.Load(), int32(2))
		require.Equal(t, int32(1), unlockCount.Load())
		reloadedAM, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Equal(t, indexpb.JobState_JobStateFailed, reloadedAM.GetTask(analyzeID).GetState())
		require.Equal(t, int64(0), reloadedAM.GetTask(analyzeID).GetNodeID())
	})

	t.Run("P1-1c: plain InProgress task receiving ErrServiceInternal keeps polling without premature failure", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		cat := datacoord.NewCatalog(kv, "")
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, cat)
		require.NoError(t, err)
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, cat)
		require.NoError(t, err)

		const (
			planID    int64 = 19103
			analyzeID int64 = 19803
			nodeID    int64 = 83
		)
		analyzeProto := &indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			SegmentIDs:   []int64{1913},
			TaskID:       analyzeID,
			NodeID:       nodeID,
			State:        indexpb.JobState_JobStateInProgress,
		}
		require.NoError(t, analyzeMeta.AddAnalyzeTask(analyzeProto))

		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1913}, false).Return().Once()

		var errPolls atomic.Int32
		allowFinish := make(chan struct{})
		mockCluster := session.NewMockCluster(t)
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		mockCluster.EXPECT().QueryAnalyze(nodeID, mock.Anything).RunAndReturn(func(int64, *workerpb.QueryJobsRequest) (*workerpb.AnalyzeResults, error) {
			select {
			case <-allowFinish:
				return &workerpb.AnalyzeResults{
					Results: []*workerpb.AnalyzeResult{{TaskID: analyzeID, State: indexpb.JobState_JobStateFinished}},
				}, nil
			default:
				errPolls.Add(1)
				return nil, merr.WrapErrServiceInternalMsg("temporary worker internal error")
			}
		}).Maybe()
		// DropAnalyze MUST only be called after the worker actually finishes.
		mockCluster.EXPECT().DropAnalyze(nodeID, analyzeID).Return(nil).Once()

		sharedSched := task.NewGlobalTaskScheduler(ctx, mockCluster)
		inspector := NewCompactionInspector(mt, taskMeta, nil, analyzeMeta, nil, nil, nil, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector.Stop()

		sharedSched.Enqueue(analyze.NewAnalyzeTask(analyzeProto, mt, analyzeMeta))
		parent := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        planID,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-analyze-inprogress-errinternal",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_analyzing,
			NodeID:        meta.NullNodeID,
			AnalyzeTaskID: analyzeID,
			InputSegments: []int64{1913},
		}, nil, mt, taskMeta, nil, analyzeMeta, nil, nil, nil, sharedSched, index.NewTestVersionManager())
		inspector.restoreTask(parent)

		inspector.RemoveTasksByChannel("ch-analyze-inprogress-errinternal")
		sharedSched.Start()
		defer sharedSched.Stop()

		require.Eventually(t, func() bool {
			return errPolls.Load() >= 2
		}, 5*time.Second, 15*time.Millisecond)
		remover := sharedSched.(task.PendingTaskRemover)
		require.True(t, remover.HasTask(analyzeID), "plain InProgress task must NOT treat ErrServiceInternal as not-found")
		require.Equal(t, indexpb.JobState_JobStateInProgress, analyzeMeta.GetTask(analyzeID).GetState())

		close(allowFinish)
		require.Eventually(t, func() bool {
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			return !remover.HasTask(analyzeID) && !remover.HasTask(planID) &&
				parent.GetTaskProto().GetState() == datapb.CompactionTaskState_cleaned
		}, 5*time.Second, 15*time.Millisecond)
	})

	t.Run("P1-2: strict production startup order (LoadMeta before Analyze Enqueue) with free slots dispatches 0 CreateAnalyze", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()

		// Process 1: Persisted obsolete Clustering task in analyzing + Init AnalyzeTask.
		cat1 := datacoord.NewCatalog(kv, "")
		am1, err := analyze.NewAnalyzeMeta(ctx, cat1)
		require.NoError(t, err)
		tm1, err := ctask.NewCompactionTaskMeta(ctx, cat1)
		require.NoError(t, err)

		const (
			planID    int64 = 19104
			analyzeID int64 = 19804
		)
		require.NoError(t, am1.AddAnalyzeTask(&indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			FieldName:    "vec",
			FieldType:    schemapb.DataType_FloatVector,
			Dim:          128,
			SegmentIDs:   []int64{1914},
			TaskID:       analyzeID,
			NodeID:       0,
			State:        indexpb.JobState_JobStateInit,
		}))
		require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
			PlanID:                 planID,
			TriggerID:              21,
			CollectionID:           1,
			PartitionID:            10,
			Channel:                "ch-prod-startup-order",
			Type:                   datapb.CompactionType_ClusteringCompaction,
			State:                  datapb.CompactionTaskState_analyzing,
			NodeID:                 meta.NullNodeID,
			AnalyzeTaskID:          analyzeID,
			InputSegments:          []int64{1914},
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19100, End: 19110},
		}))

		// Process 2: Independent reload following server.go order:
		// 1) compactionInspector.LoadMeta() FIRST (records pendingCancel for analyzeID)
		// 2) AnalyzeInspector enqueues Init AnalyzeTask into sharedSched
		// 3) sharedSched.Start() WITH AMPLE FREE SLOTS!
		cat2 := datacoord.NewCatalog(kv, "")
		am2, err := analyze.NewAnalyzeMeta(ctx, cat2)
		require.NoError(t, err)
		tm2, err := ctask.NewCompactionTaskMeta(ctx, cat2)
		require.NoError(t, err)

		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{
				FieldID:    102,
				Name:       "vec",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			}},
		}
		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{ID: 1, Schema: schema}).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, int64(1914)).Return(&meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{ID: 1914, CollectionID: 1, PartitionID: 10, State: commonpb.SegmentState_Flushed, NumOfRows: 100000},
		}).Maybe()
		mt.EXPECT().SelectSegments(mock.Anything, mock.Anything).Return([]*meta.SegmentInfo{{
			SegmentInfo: &datapb.SegmentInfo{ID: 1914, CollectionID: 1, PartitionID: 10, State: commonpb.SegmentState_Flushed, NumOfRows: 100000},
		}}).Maybe()
		mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).
			Return(merr.WrapErrSegmentNotFound(1914)).Once()

		// Strict mockCluster: ample free slots available, CreateAnalyze MUST NEVER be called (0 times)!
		mockCluster := session.NewMockCluster(t)
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			84: {NodeID: 84, AvailableSlots: 16},
		}).Maybe()

		sharedSched := task.NewGlobalTaskScheduler(ctx, mockCluster)
		inspector := NewCompactionInspector(mt, tm2, nil, am2, nil, nil, nil, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector.Stop()

		// Step 1: LoadMeta BEFORE AnalyzeTask is enqueued!
		require.NoError(t, inspector.LoadMeta())
		// Step 2: AnalyzeInspector.Start() enqueues Init AnalyzeTask into sharedSched.
		sharedSched.Enqueue(analyze.NewAnalyzeTask(am2.GetTask(analyzeID), mt, am2))
		// Step 3: Start globalScheduler BEFORE compactionInspector ticks.
		sharedSched.Start()
		defer sharedSched.Stop()

		remover := sharedSched.(task.PendingTaskRemover)
		require.Eventually(t, func() bool {
			return !remover.HasTask(analyzeID) && !remover.HasTask(planID)
		}, 5*time.Second, 15*time.Millisecond)

		inspector.checkCanceledTasks()
		inspector.cleanFailedTasks()

		reloadedTM, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		tasks := reloadedTM.GetCompactionTasksByTriggerID(21)
		require.Len(t, tasks, 1)
		require.Equal(t, datapb.CompactionTaskState_cleaned, tasks[0].GetState())

		reloadedAM, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Equal(t, indexpb.JobState_JobStateFailed, reloadedAM.GetTask(analyzeID).GetState())
		require.Equal(t, int64(0), reloadedAM.GetTask(analyzeID).GetNodeID())
	})

	for _, tc := range []struct {
		name               string
		failInProgressSave bool
	}{
		{name: "P1-3a: CreateAnalyze timeout + compensatory DropAnalyze timeout blocks TryRemovePendingTask and early parent unlock", failInProgressSave: false},
		{name: "P1-3b: InProgress KV save failure + compensatory DropAnalyze timeout blocks TryRemovePendingTask and early parent unlock", failInProgressSave: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origMin := Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue("1")
			defer Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue(origMin)

			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			realCat := datacoord.NewCatalog(kv, "")

			var failInProgressOnce atomic.Bool
			failInProgressOnce.Store(tc.failInProgressSave)
			cat := &interceptCatalog{
				GenericCatalog: realCat,
				onUpdate: func(ops ...metastore.UpdateAction) error {
					if failInProgressOnce.Load() {
						for _, op := range ops {
							if at, ok := op.Entry.(*indexpb.AnalyzeTask); ok && at.GetState() == indexpb.JobState_JobStateInProgress {
								if failInProgressOnce.CompareAndSwap(true, false) {
									return merr.WrapErrServiceInternalMsg("transient kv failure on InProgress save")
								}
							}
						}
					}
					return nil
				},
			}
			analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, cat)
			require.NoError(t, err)
			taskMeta, err := ctask.NewCompactionTaskMeta(ctx, realCat)
			require.NoError(t, err)

			const (
				planID    int64 = 19105
				analyzeID int64 = 19805
				nodeID    int64 = 85
			)
			analyzeProto := &indexpb.AnalyzeTask{
				CollectionID: 1,
				PartitionID:  10,
				FieldID:      102,
				FieldName:    "vec",
				FieldType:    schemapb.DataType_FloatVector,
				Dim:          128,
				SegmentIDs:   []int64{1915},
				TaskID:       analyzeID,
				NodeID:       0,
				State:        indexpb.JobState_JobStateInit,
			}
			require.NoError(t, analyzeMeta.AddAnalyzeTask(analyzeProto))

			schema := &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{{
					FieldID:    102,
					Name:       "vec",
					DataType:   schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
				}},
			}
			seg := &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:           1915,
					CollectionID: 1,
					PartitionID:  10,
					State:        commonpb.SegmentState_Flushed,
					NumOfRows:    100000,
					Binlogs:      []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogID: 1001}}}},
				},
			}
			var unlockCount atomic.Int32
			mt := ctask.NewMockCompactionMeta(t)
			mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{ID: 1, Schema: schema}).Maybe()
			mt.EXPECT().GetHealthySegment(mock.Anything, int64(1915)).Return(seg).Maybe()
			mt.EXPECT().SelectSegments(mock.Anything, mock.Anything).Return([]*meta.SegmentInfo{seg}).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			mt.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
			mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1915}, false).Run(func(context.Context, []int64, bool) {
				unlockCount.Add(1)
			}).Once()

			var dropAttempts atomic.Int32
			allowDropSucceed := make(chan struct{})
			mockCluster := session.NewMockCluster(t)
			mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
				nodeID: {NodeID: nodeID, AvailableSlots: 8},
			}).Maybe()
			if tc.failInProgressSave {
				mockCluster.EXPECT().CreateAnalyze(nodeID, mock.Anything, mock.Anything).Return(nil).Once()
			} else {
				mockCluster.EXPECT().CreateAnalyze(nodeID, mock.Anything, mock.Anything).Return(context.DeadlineExceeded).Once()
			}
			mockCluster.EXPECT().DropAnalyze(nodeID, analyzeID).RunAndReturn(func(int64, int64) error {
				dropAttempts.Add(1)
				select {
				case <-allowDropSucceed:
					return nil
				default:
					return context.DeadlineExceeded
				}
			}).Maybe()

			sharedSched := task.NewGlobalTaskScheduler(ctx, mockCluster)
			inspector := NewCompactionInspector(mt, taskMeta, nil, analyzeMeta, nil, nil, nil, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
			defer inspector.Stop()

			at := analyze.NewAnalyzeTask(analyzeProto, mt, analyzeMeta)
			// Drive the failed CreateTaskOnWorker (CreateAnalyze timeout or InProgress save failure)
			// where compensatory DropAnalyze ALSO times out, persisting (JobStateRetry, nodeID).
			at.CreateTaskOnWorker(nodeID, mockCluster, at.GetTaskResource())
			require.Equal(t, indexpb.JobState_JobStateRetry, at.GetState())
			require.True(t, at.HasPendingWorkerDrop(), "failed compensatory DropAnalyze must preserve HasPendingWorkerDrop")
			require.GreaterOrEqual(t, dropAttempts.Load(), int32(1))

			sharedSched.Enqueue(at)
			remover := sharedSched.(task.PendingTaskRemover)
			// Direct assertion: TryRemovePendingTask MUST refuse to drop pending AnalyzeTask with unconfirmed worker drop!
			require.False(t, remover.TryRemovePendingTask(analyzeID))
			require.True(t, remover.HasTask(analyzeID))

			parent := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
				PlanID:        planID,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-analyze-create-drop-timeout",
				Type:          datapb.CompactionType_ClusteringCompaction,
				State:         datapb.CompactionTaskState_analyzing,
				NodeID:        meta.NullNodeID,
				AnalyzeTaskID: analyzeID,
				InputSegments: []int64{1915},
			}, nil, mt, taskMeta, nil, analyzeMeta, nil, nil, nil, sharedSched, index.NewTestVersionManager())
			inspector.restoreTask(parent)

			// Cancel channel while compensatory DropAnalyze is still timing out!
			inspector.RemoveTasksByChannel("ch-analyze-create-drop-timeout")
			sharedSched.Start()
			defer sharedSched.Stop()

			// Wait for scheduler to retry DropAnalyze on the canceled AnalyzeTask at least once more.
			require.Eventually(t, func() bool {
				return dropAttempts.Load() >= 2
			}, 5*time.Second, 15*time.Millisecond)
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			require.True(t, remover.HasTask(analyzeID), "AnalyzeTask must stay tracked while DropAnalyze fails")
			require.Zero(t, unlockCount.Load(), "parent Clustering task must NOT unlock early while Analyze Drop is unconfirmed")

			// Release DropAnalyze to succeed -> atomically persists (JobStateFailed, NodeID=0), parent unlocks 0 -> 1!
			close(allowDropSucceed)
			require.Eventually(t, func() bool {
				inspector.checkCanceledTasks()
				inspector.cleanFailedTasks()
				return !remover.HasTask(analyzeID) && !remover.HasTask(planID) &&
					parent.GetTaskProto().GetState() == datapb.CompactionTaskState_cleaned
			}, 5*time.Second, 15*time.Millisecond)

			require.Equal(t, int32(1), unlockCount.Load())
			reloadedAM, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)
			require.Equal(t, indexpb.JobState_JobStateFailed, reloadedAM.GetTask(analyzeID).GetState())
			require.Equal(t, int64(0), reloadedAM.GetTask(analyzeID).GetNodeID())
		})
	}

	t.Run("P1-1_r8: uncanceled JobStateRetry DropAnalyze blocks -> concurrent Cancel -> Drop times out -> 0 QueryAnalyze on retry", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		cat := datacoord.NewCatalog(kv, "")
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, cat)
		require.NoError(t, err)
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, cat)
		require.NoError(t, err)

		const (
			planID    int64 = 19201
			analyzeID int64 = 19901
			nodeID    int64 = 86
		)
		analyzeProto := &indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			SegmentIDs:   []int64{1921},
			TaskID:       analyzeID,
			NodeID:       nodeID,
			State:        indexpb.JobState_JobStateInProgress,
		}
		require.NoError(t, analyzeMeta.AddAnalyzeTask(analyzeProto))

		var unlockCount atomic.Int32
		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1921}, false).Run(func(context.Context, []int64, bool) {
			unlockCount.Add(1)
		}).Once()

		firstDropStarted := make(chan struct{})
		releaseFirstDrop := make(chan struct{})
		var dropCalls atomic.Int32
		mockCluster := session.NewMockCluster(t)
		mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		// Strict .Once(): after first DropAnalyze (started while UNCANCELED) deletes DN entry
		// and times out after concurrent Cancel(), subsequent ticks MUST issue 0 QueryAnalyze calls!
		mockCluster.EXPECT().QueryAnalyze(nodeID, mock.Anything).Return(&workerpb.AnalyzeResults{
			Results: []*workerpb.AnalyzeResult{{
				TaskID:     analyzeID,
				State:      indexpb.JobState_JobStateRetry,
				FailReason: "worker retry before cancel",
			}},
		}, nil).Once()
		mockCluster.EXPECT().DropAnalyze(nodeID, analyzeID).RunAndReturn(func(int64, int64) error {
			if dropCalls.Add(1) == 1 {
				close(firstDropStarted)
				<-releaseFirstDrop
				return context.DeadlineExceeded
			}
			return nil
		}).Twice()

		sharedSched := task.NewGlobalTaskScheduler(ctx, mockCluster)
		inspector := NewCompactionInspector(mt, taskMeta, nil, analyzeMeta, nil, nil, nil, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector.Stop()

		sharedSched.Enqueue(analyze.NewAnalyzeTask(analyzeProto, mt, analyzeMeta))
		parent := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        planID,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-analyze-uncanceled-drop-race",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_analyzing,
			NodeID:        meta.NullNodeID,
			AnalyzeTaskID: analyzeID,
			InputSegments: []int64{1921},
		}, nil, mt, taskMeta, nil, analyzeMeta, nil, nil, nil, sharedSched, index.NewTestVersionManager())
		inspector.restoreTask(parent)

		// Start scheduler BEFORE RemoveTasksByChannel so first QueryAnalyze + DropAnalyze run uncanceled.
		sharedSched.Start()
		defer sharedSched.Stop()

		select {
		case <-firstDropStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for uncanceled DropAnalyze to start")
		}
		// Verify JobStateRetry was persisted BEFORE DropAnalyze was called!
		require.Equal(t, indexpb.JobState_JobStateRetry, analyzeMeta.GetTask(analyzeID).GetState())

		// Cancel while first DropAnalyze is in flight, then let first DropAnalyze time out.
		inspector.RemoveTasksByChannel("ch-analyze-uncanceled-drop-race")
		require.Zero(t, unlockCount.Load())
		close(releaseFirstDrop)

		remover := sharedSched.(task.PendingTaskRemover)
		require.Eventually(t, func() bool {
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			return !remover.HasTask(analyzeID) && !remover.HasTask(planID) &&
				parent.GetTaskProto().GetState() == datapb.CompactionTaskState_cleaned
		}, 5*time.Second, 15*time.Millisecond)

		require.Equal(t, int32(2), dropCalls.Load())
		require.Equal(t, int32(1), unlockCount.Load())
		reloadedAM, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Equal(t, indexpb.JobState_JobStateFailed, reloadedAM.GetTask(analyzeID).GetState())
		require.Equal(t, int64(0), reloadedAM.GetTask(analyzeID).GetNodeID())
	})

	for idx, tc := range []struct {
		name               string
		failInProgressSave bool
		failFailedSave     bool
	}{
		{name: "P1-3_r8: CreateAnalyze timeout + compensatory Drop timeout -> restart", failInProgressSave: false, failFailedSave: false},
		{name: "P1-3_r8: InProgress save failure + compensatory Drop timeout -> restart", failInProgressSave: true, failFailedSave: false},
		{name: "P1-3_r8: CreateAnalyze timeout + compensatory Drop succeeds + Failed save failure -> restart", failInProgressSave: false, failFailedSave: true},
		{name: "P1-3_r8: InProgress save failure + compensatory Drop succeeds + Failed save failure -> restart", failInProgressSave: true, failFailedSave: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origMin := Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue("1")
			defer Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue(origMin)

			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			realCat1 := datacoord.NewCatalog(kv, "")

			var failInProgressOnce atomic.Bool
			failInProgressOnce.Store(tc.failInProgressSave)
			var failFailedOnce atomic.Bool
			failFailedOnce.Store(tc.failFailedSave)

			cat1 := &interceptCatalog{
				GenericCatalog: realCat1,
				onUpdate: func(ops ...metastore.UpdateAction) error {
					for _, op := range ops {
						at, ok := op.Entry.(*indexpb.AnalyzeTask)
						if !ok {
							continue
						}
						if at.GetState() == indexpb.JobState_JobStateInProgress && failInProgressOnce.CompareAndSwap(true, false) {
							return merr.WrapErrServiceInternalMsg("transient kv error on InProgress save")
						}
						if at.GetState() == indexpb.JobState_JobStateFailed && failFailedOnce.CompareAndSwap(true, false) {
							return merr.WrapErrServiceInternalMsg("transient kv error on Failed save")
						}
					}
					return nil
				},
			}
			am1, err := analyze.NewAnalyzeMeta(ctx, cat1)
			require.NoError(t, err)
			tm1, err := ctask.NewCompactionTaskMeta(ctx, realCat1)
			require.NoError(t, err)

			planID := int64(19210 + idx)
			analyzeID := int64(19910 + idx)
			const nodeID int64 = 87
			segID := int64(1930 + idx)

			analyzeProto := &indexpb.AnalyzeTask{
				CollectionID: 1,
				PartitionID:  10,
				FieldID:      102,
				FieldName:    "vec",
				FieldType:    schemapb.DataType_FloatVector,
				Dim:          128,
				SegmentIDs:   []int64{segID},
				TaskID:       analyzeID,
				NodeID:       0,
				State:        indexpb.JobState_JobStateInit,
			}
			require.NoError(t, am1.AddAnalyzeTask(analyzeProto))
			require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
				PlanID:                 planID,
				TriggerID:              22,
				CollectionID:           1,
				PartitionID:            10,
				Channel:                "ch-p1-3-restart",
				Type:                   datapb.CompactionType_ClusteringCompaction,
				State:                  datapb.CompactionTaskState_analyzing,
				NodeID:                 meta.NullNodeID,
				AnalyzeTaskID:          analyzeID,
				InputSegments:          []int64{segID},
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19200, End: 19210},
			}))

			schema := &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{{
					FieldID:    102,
					Name:       "vec",
					DataType:   schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
				}},
			}
			seg := &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:           segID,
					CollectionID: 1,
					PartitionID:  10,
					State:        commonpb.SegmentState_Flushed,
					NumOfRows:    100000,
					Binlogs:      []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogID: 1001}}}},
				},
			}
			mt1 := ctask.NewMockCompactionMeta(t)
			mt1.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{ID: 1, Schema: schema}).Maybe()
			mt1.EXPECT().GetHealthySegment(mock.Anything, segID).Return(seg).Maybe()
			mt1.EXPECT().SelectSegments(mock.Anything, mock.Anything).Return([]*meta.SegmentInfo{seg}).Maybe()

			// Process 1: CreateTaskOnWorker fails and compensatory Drop either times out or
			// succeeds right before Failed KV save fails; then Process 1 crashes!
			at1 := analyze.NewAnalyzeTask(analyzeProto, mt1, am1)
			cluster1 := session.NewMockCluster(t)
			if tc.failInProgressSave {
				cluster1.EXPECT().CreateAnalyze(nodeID, mock.Anything, mock.Anything).Return(nil).Once()
			} else {
				cluster1.EXPECT().CreateAnalyze(nodeID, mock.Anything, mock.Anything).Return(context.DeadlineExceeded).Once()
			}
			if tc.failFailedSave {
				cluster1.EXPECT().DropAnalyze(nodeID, analyzeID).RunAndReturn(func(int64, int64) error {
					// Cancel arrives right before Failed save fails!
					at1.Cancel()
					return nil
				}).Once()
			} else {
				cluster1.EXPECT().DropAnalyze(nodeID, analyzeID).Return(context.DeadlineExceeded).Once()
			}

			at1.CreateTaskOnWorker(nodeID, cluster1, at1.GetTaskResource())

			// Process 2: Independent KV reload — KV MUST hold (JobStateRetry, nodeID), NEVER JobStateInProgress!
			cat2 := datacoord.NewCatalog(kv, "")
			am2, err := analyze.NewAnalyzeMeta(ctx, cat2)
			require.NoError(t, err)
			tm2, err := ctask.NewCompactionTaskMeta(ctx, cat2)
			require.NoError(t, err)
			reloadedBefore := am2.GetTask(analyzeID)
			require.NotNil(t, reloadedBefore)
			require.Equal(t, indexpb.JobState_JobStateRetry, reloadedBefore.GetState(),
				"persisted drop intent must be JobStateRetry (never JobStateInProgress) before crash")
			require.Equal(t, nodeID, reloadedBefore.GetNodeID())

			mt2 := ctask.NewMockCompactionMeta(t)
			mt2.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{ID: 1, Schema: schema}).Maybe()
			mt2.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt2.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			mt2.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).
				Return(merr.WrapErrSegmentNotFound(segID)).Once()
			// SetSegmentsCompacting MUST NOT be called (obsolete restart ownsSegmentLocks=false).

			// Strict cluster2: 0 QueryAnalyze calls, 0 CreateAnalyze calls, ONLY idempotent DropAnalyze!
			cluster2 := session.NewMockCluster(t)
			cluster2.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
				nodeID: {NodeID: nodeID, AvailableSlots: 8},
			}).Maybe()
			cluster2.EXPECT().DropAnalyze(nodeID, analyzeID).Return(nil).Once()

			sharedSched := task.NewGlobalTaskScheduler(ctx, cluster2)
			inspector2 := NewCompactionInspector(mt2, tm2, nil, am2, nil, nil, nil, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
			defer inspector2.Stop()

			// Production startup order: compactionInspector.LoadMeta() -> AnalyzeInspector Enqueue -> scheduler.Start().
			require.NoError(t, inspector2.LoadMeta())
			sharedSched.Enqueue(analyze.NewAnalyzeTask(am2.GetTask(analyzeID), mt2, am2))
			sharedSched.Start()
			defer sharedSched.Stop()

			remover := sharedSched.(task.PendingTaskRemover)
			require.Eventually(t, func() bool {
				inspector2.checkCanceledTasks()
				inspector2.cleanFailedTasks()
				return !remover.HasTask(analyzeID) && !remover.HasTask(planID)
			}, 5*time.Second, 15*time.Millisecond)

			reloadedTM, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)
			tasks := reloadedTM.GetCompactionTasksByTriggerID(22)
			require.Len(t, tasks, 1)
			require.Equal(t, datapb.CompactionTaskState_cleaned, tasks[0].GetState())

			reloadedAM, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)
			require.Equal(t, indexpb.JobState_JobStateFailed, reloadedAM.GetTask(analyzeID).GetState())
			require.Equal(t, int64(0), reloadedAM.GetTask(analyzeID).GetNodeID())
		})
	}
}

func TestLoadMeta_IndependentCatalogReload_TerminalAnalyzeTaskWithNodeIDEnqueuesPendingDrop(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)
	paramtable.Get().Save(Params.DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskRetryBackoffInterval.Key)

	for idx, terminalAnalyzeState := range []indexpb.JobState{
		indexpb.JobState_JobStateFinished,
		indexpb.JobState_JobStateFailed,
	} {
		t.Run(terminalAnalyzeState.String(), func(t *testing.T) {
			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()

			planID := int64(19300 + idx)
			analyzeID := int64(19950 + idx)
			const nodeID int64 = 88
			segID := int64(1950 + idx)

			// Process 1: Persist Clustering parent (failed, NodeID=-1, AnalyzeTaskID=analyzeID) and
			// terminal AnalyzeTask (Finished or Failed) that still holds positive NodeID (crash before Drop).
			cat1 := datacoord.NewCatalog(kv, "")
			am1, err := analyze.NewAnalyzeMeta(ctx, cat1)
			require.NoError(t, err)
			tm1, err := ctask.NewCompactionTaskMeta(ctx, cat1)
			require.NoError(t, err)
			require.NoError(t, am1.AddAnalyzeTask(&indexpb.AnalyzeTask{
				CollectionID: 1,
				PartitionID:  10,
				FieldID:      102,
				SegmentIDs:   []int64{segID},
				TaskID:       analyzeID,
				NodeID:       nodeID,
				State:        terminalAnalyzeState,
			}))
			require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
				PlanID:                 planID,
				TriggerID:              23,
				CollectionID:           1,
				PartitionID:            10,
				Channel:                "ch-p2-2-terminal-analyze",
				Type:                   datapb.CompactionType_ClusteringCompaction,
				State:                  datapb.CompactionTaskState_failed,
				NodeID:                 meta.NullNodeID,
				AnalyzeTaskID:          analyzeID,
				InputSegments:          []int64{segID},
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19300, End: 19310},
			}))

			// Process 2: Independent reload of AnalyzeMeta, CompactionTaskMeta, PartitionStatsMeta, and real PartitionStatsCleaner.
			cat2 := datacoord.NewCatalog(kv, "")
			am2, err := analyze.NewAnalyzeMeta(ctx, cat2)
			require.NoError(t, err)
			tm2, err := ctask.NewCompactionTaskMeta(ctx, cat2)
			require.NoError(t, err)
			psm2, err := partitionstats.NewPartitionStatsMeta(ctx, cat2)
			require.NoError(t, err)
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			psCleaner := partitionstats.NewPartitionStatsCleaner(cm, cat2, am2, psm2)

			var unlockCount atomic.Int32
			mt := ctask.NewMockCompactionMeta(t)
			mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Maybe()
			mt.EXPECT().ReserveGroupSort(mock.Anything).Return(false).Maybe()
			mt.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, []int64{segID}).Return(true, true).Maybe()
			mt.EXPECT().UpdateSegmentsInfo(mock.Anything).Return(nil).Maybe()
			mt.EXPECT().GetHealthySegment(mock.Anything, segID).Return(&meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{ID: segID, CollectionID: 1, PartitionID: 10, State: commonpb.SegmentState_Flushed},
			}).Maybe()
			mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{segID}, true).Return().Maybe()
			mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{segID}, false).Run(func(context.Context, []int64, bool) {
				unlockCount.Add(1)
			}).Once()

			firstDropReturned := make(chan struct{})
			releaseSecondDrop := make(chan struct{})
			// Strict cluster: 0 QueryAnalyze, 0 CreateAnalyze! Ordered .Once() expectations
			// prove first DropAnalyze times out and second DropAnalyze confirms cleanup.
			mockCluster := session.NewMockCluster(t)
			mockCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
				nodeID: {NodeID: nodeID, AvailableSlots: 8},
			}).Maybe()
			mockCluster.EXPECT().DropAnalyze(nodeID, analyzeID).RunAndReturn(func(int64, int64) error {
				close(firstDropReturned)
				return context.DeadlineExceeded
			}).Once()
			mockCluster.EXPECT().DropAnalyze(nodeID, analyzeID).RunAndReturn(func(int64, int64) error {
				<-releaseSecondDrop
				return nil
			}).Once()

			sharedSched := task.NewGlobalTaskScheduler(ctx, mockCluster)
			inspector := NewCompactionInspector(mt, tm2, nil, am2, psm2, nil, psCleaner, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
			defer inspector.Stop()

			// LoadMeta MUST register the terminal AnalyzeTask via EnqueuePendingDrop!
			require.NoError(t, inspector.LoadMeta())
			remover := sharedSched.(task.PendingTaskRemover)
			require.True(t, remover.HasTask(analyzeID), "LoadMeta must register terminal AnalyzeTask with NodeID>0 via EnqueuePendingDrop")
			require.Equal(t, 0, sharedSched.GetPendingTaskCount(taskcommon.Analyze), "EnqueuePendingDrop must place task directly in runningTasks")

			// Parent Process() finishes (state=failed) -> checkCompaction stages it in canceledTasks because analyzeID is tracked!
			require.NoError(t, inspector.checkCompaction())

			sharedSched.Start()
			defer sharedSched.Stop()

			// While first DropAnalyze times out, parent MUST NOT Clean or delete AnalyzeTask record!
			select {
			case <-firstDropReturned:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for first DropAnalyze attempt")
			}
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			require.True(t, remover.HasTask(analyzeID))
			require.Zero(t, unlockCount.Load(), "parent must not unlock before AnalyzeTask Drop confirms")
			require.NotNil(t, am2.GetTask(analyzeID), "AnalyzeTask record must not be deleted before Drop confirms")

			// Release second DropAnalyze to succeed -> scheduler confirms Drop and clears NodeID=0 WITHOUT altering terminal state!
			close(releaseSecondDrop)
			require.Eventually(t, func() bool {
				return !remover.HasTask(analyzeID)
			}, 5*time.Second, 15*time.Millisecond)

			// Verify BEFORE parent Clean() deletes the AnalyzeTask record: KV has NodeID==0 and exact original terminal state!
			reloadedBeforeClean, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)
			atBeforeClean := reloadedBeforeClean.GetTask(analyzeID)
			require.NotNil(t, atBeforeClean)
			require.Equal(t, terminalAnalyzeState, atBeforeClean.GetState(),
				"DropTaskOnWorkerWithError must preserve original %s state without overwriting", terminalAnalyzeState)
			require.Equal(t, int64(0), atBeforeClean.GetNodeID())

			// Now parent Clean() runs -> unlocks 0 -> 1 and PartitionStatsCleaner deletes the AnalyzeTask record from KV!
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			require.Equal(t, int32(1), unlockCount.Load())

			reloadedAfterClean, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)
			require.Nil(t, reloadedAfterClean.GetTask(analyzeID),
				"PartitionStatsCleaner must delete AnalyzeTask record once parent Clean runs after Drop confirmation")

			reloadedTM, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)
			tasks := reloadedTM.GetCompactionTasksByTriggerID(23)
			require.Len(t, tasks, 1)
			require.Equal(t, datapb.CompactionTaskState_cleaned, tasks[0].GetState())
		})
	}
}

func TestRound9_AnalyzeRetrySaveFailure_QueuedParentGuard_AndZeroSlotUncanceledRetry(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)
	paramtable.Get().Save(Params.DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskRetryBackoffInterval.Key)

	t.Run("P1-1_r9: InProgress committed to KV then timed out + JobStateRetry save fails -> 0 DropAnalyze -> restart converges", func(t *testing.T) {
		origMin := Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue("1")
		defer Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue(origMin)

		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		realCat1 := datacoord.NewCatalog(kv, "")

		const (
			planID    int64 = 19401
			analyzeID int64 = 19961
			nodeID    int64 = 89
			segID     int64 = 1961
		)
		// Intercept catalog:
		// 1) InProgress save ACTUALLY commits to KV, then returns DeadlineExceeded (reply timeout).
		// 2) Compensatory JobStateRetry save fails with KV error.
		cat1 := &interceptCatalog{
			GenericCatalog: realCat1,
			onUpdate: func(ops ...metastore.UpdateAction) error {
				for _, op := range ops {
					at, ok := op.Entry.(*indexpb.AnalyzeTask)
					if !ok {
						continue
					}
					if at.GetState() == indexpb.JobState_JobStateInProgress {
						// Commit to underlying KV first, then simulate reply timeout!
						_ = realCat1.Update(ctx, ops...)
						return context.DeadlineExceeded
					}
					if at.GetState() == indexpb.JobState_JobStateRetry {
						return merr.WrapErrServiceInternalMsg("kv unavailable during JobStateRetry save")
					}
				}
				return nil
			},
		}
		am1, err := analyze.NewAnalyzeMeta(ctx, cat1)
		require.NoError(t, err)
		tm1, err := ctask.NewCompactionTaskMeta(ctx, realCat1)
		require.NoError(t, err)

		analyzeProto := &indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			FieldName:    "vec",
			FieldType:    schemapb.DataType_FloatVector,
			Dim:          128,
			SegmentIDs:   []int64{segID},
			TaskID:       analyzeID,
			NodeID:       0,
			State:        indexpb.JobState_JobStateInit,
		}
		require.NoError(t, am1.AddAnalyzeTask(analyzeProto))
		require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
			PlanID:                 planID,
			TriggerID:              24,
			CollectionID:           1,
			PartitionID:            10,
			Channel:                "ch-p1-1-r9",
			Type:                   datapb.CompactionType_ClusteringCompaction,
			State:                  datapb.CompactionTaskState_analyzing,
			NodeID:                 meta.NullNodeID,
			AnalyzeTaskID:          analyzeID,
			InputSegments:          []int64{segID},
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19400, End: 19410},
		}))

		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{
				FieldID:    102,
				Name:       "vec",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			}},
		}
		seg := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           segID,
				CollectionID: 1,
				PartitionID:  10,
				State:        commonpb.SegmentState_Flushed,
				NumOfRows:    100000,
				Binlogs:      []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogID: 1001}}}},
			},
		}
		mt1 := ctask.NewMockCompactionMeta(t)
		mt1.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{ID: 1, Schema: schema}).Maybe()
		mt1.EXPECT().GetHealthySegment(mock.Anything, segID).Return(seg).Maybe()
		mt1.EXPECT().SelectSegments(mock.Anything, mock.Anything).Return([]*meta.SegmentInfo{seg}).Maybe()

		// Strict cluster1: CreateAnalyze succeeds, DropAnalyze MUST NOT be called (0 times)
		// because JobStateRetry persistence failed!
		cluster1 := session.NewMockCluster(t)
		cluster1.EXPECT().CreateAnalyze(nodeID, mock.Anything, mock.Anything).Return(nil).Once()

		at1 := analyze.NewAnalyzeTask(analyzeProto, mt1, am1)
		at1.CreateTaskOnWorker(nodeID, cluster1, at1.GetTaskResource())
		require.True(t, at1.HasPendingWorkerDrop())

		// Process 2: Independent KV reload verifies KV still holds (InProgress, nodeID)
		// and DataNode entry was NOT prematurely deleted.
		cat2 := datacoord.NewCatalog(kv, "")
		am2, err := analyze.NewAnalyzeMeta(ctx, cat2)
		require.NoError(t, err)
		tm2, err := ctask.NewCompactionTaskMeta(ctx, cat2)
		require.NoError(t, err)
		reloaded := am2.GetTask(analyzeID)
		require.NotNil(t, reloaded)
		require.Equal(t, indexpb.JobState_JobStateInProgress, reloaded.GetState())
		require.Equal(t, nodeID, reloaded.GetNodeID())

		mt2 := ctask.NewMockCompactionMeta(t)
		mt2.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{ID: 1, Schema: schema}).Maybe()
		mt2.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt2.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt2.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).
			Return(merr.WrapErrSegmentNotFound(segID)).Once()

		// Worker is STILL alive with the intact task; returns JobStateRetry -> Process 2
		// persists JobStateRetry first, then calls DropAnalyze -> atomically saves (Failed, 0).
		cluster2 := session.NewMockCluster(t)
		cluster2.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		cluster2.EXPECT().QueryAnalyze(nodeID, mock.Anything).Return(&workerpb.AnalyzeResults{
			Results: []*workerpb.AnalyzeResult{{TaskID: analyzeID, State: indexpb.JobState_JobStateRetry, FailReason: "retry"}},
		}, nil).Once()
		cluster2.EXPECT().DropAnalyze(nodeID, analyzeID).Return(nil).Once()

		sharedSched := task.NewGlobalTaskScheduler(ctx, cluster2)
		inspector2 := NewCompactionInspector(mt2, tm2, nil, am2, nil, nil, nil, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector2.Stop()

		require.NoError(t, inspector2.LoadMeta())
		sharedSched.Enqueue(analyze.NewAnalyzeTask(am2.GetTask(analyzeID), mt2, am2))
		sharedSched.Start()
		defer sharedSched.Stop()

		remover := sharedSched.(task.PendingTaskRemover)
		require.Eventually(t, func() bool {
			inspector2.checkCanceledTasks()
			inspector2.cleanFailedTasks()
			return !remover.HasTask(analyzeID) && !remover.HasTask(planID)
		}, 5*time.Second, 15*time.Millisecond)

		reloadedAM, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Equal(t, indexpb.JobState_JobStateFailed, reloadedAM.GetTask(analyzeID).GetState())
		require.Equal(t, int64(0), reloadedAM.GetTask(analyzeID).GetNodeID())
	})

	t.Run("P1-2_r9: queued Clustering parent canceled while terminal AnalyzeTask Drop pending survives double restart", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()

		const (
			planID    int64 = 19402
			analyzeID int64 = 19962
			nodeID    int64 = 90
			segID     int64 = 1962
		)
		// Process 1: Clustering parent already advanced past analyzing to pipelining + NodeID=-1,
		// while finished AnalyzeTask still holds NodeID=90 awaiting worker Drop!
		cat1 := datacoord.NewCatalog(kv, "")
		am1, err := analyze.NewAnalyzeMeta(ctx, cat1)
		require.NoError(t, err)
		tm1, err := ctask.NewCompactionTaskMeta(ctx, cat1)
		require.NoError(t, err)
		require.NoError(t, am1.AddAnalyzeTask(&indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			SegmentIDs:   []int64{segID},
			TaskID:       analyzeID,
			NodeID:       nodeID,
			State:        indexpb.JobState_JobStateFinished,
		}))
		require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
			PlanID:                 planID,
			TriggerID:              25,
			CollectionID:           1,
			PartitionID:            10,
			Channel:                "ch-p1-2-queued-parent",
			Type:                   datapb.CompactionType_ClusteringCompaction,
			State:                  datapb.CompactionTaskState_pipelining,
			NodeID:                 meta.NullNodeID,
			AnalyzeTaskID:          analyzeID,
			AnalyzeVersion:         1,
			InputSegments:          []int64{segID},
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19420, End: 19430},
		}))

		// Process 2 (First restart): LoadMeta puts parent in queueTasks AND registers AnalyzeTask via EnqueuePendingDrop.
		cat2 := datacoord.NewCatalog(kv, "")
		am2, err := analyze.NewAnalyzeMeta(ctx, cat2)
		require.NoError(t, err)
		tm2, err := ctask.NewCompactionTaskMeta(ctx, cat2)
		require.NoError(t, err)
		psm2, err := partitionstats.NewPartitionStatsMeta(ctx, cat2)
		require.NoError(t, err)
		psCleaner2 := partitionstats.NewPartitionStatsCleaner(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())), cat2, am2, psm2)

		var unlockCount2 atomic.Int32
		mt2 := ctask.NewMockCompactionMeta(t)
		mt2.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
		mt2.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt2.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt2.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Maybe()
		mt2.EXPECT().ReserveGroupSort(mock.Anything).Return(false).Maybe()
		mt2.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, []int64{segID}).Return(true, true).Maybe()
		mt2.EXPECT().UpdateSegmentsInfo(mock.Anything).Return(nil).Maybe()
		mt2.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{segID}, false).Run(func(context.Context, []int64, bool) {
			unlockCount2.Add(1)
		}).Maybe()

		firstDropTimedOut := make(chan struct{})
		cluster2 := session.NewMockCluster(t)
		cluster2.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		cluster2.EXPECT().DropAnalyze(nodeID, analyzeID).RunAndReturn(func(int64, int64) error {
			select {
			case <-firstDropTimedOut:
			default:
				close(firstDropTimedOut)
			}
			return context.DeadlineExceeded
		}).Maybe()

		sched2 := task.NewGlobalTaskScheduler(ctx, cluster2)
		inspector2 := NewCompactionInspector(mt2, tm2, nil, am2, psm2, nil, psCleaner2, nil, nil, sched2, sched2, index.NewTestVersionManager())
		require.NoError(t, inspector2.LoadMeta())

		remover2 := sched2.(task.PendingTaskRemover)
		require.True(t, remover2.HasTask(analyzeID))
		require.Equal(t, 1, inspector2.queueTasks.Len(), "parent Clustering task must be queued in queueTasks")

		// Cancel channel while parent is STILL in queueTasks (Bucket 1) and DropAnalyze is failing!
		inspector2.RemoveTasksByChannel("ch-p1-2-queued-parent")
		sched2.Start()
		select {
		case <-firstDropTimedOut:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for first DropAnalyze timeout in Process 2")
		}
		inspector2.checkCanceledTasks()
		inspector2.cleanFailedTasks()

		// Parent MUST NOT have cleaned, unlocked, or deleted the AnalyzeTask KV record!
		require.Zero(t, unlockCount2.Load(), "queued Clustering parent must NOT unlock while AnalyzeTask Drop is pending")
		require.NotNil(t, am2.GetTask(analyzeID), "AnalyzeTask record must survive in KV for second restart")
		sched2.Stop()
		inspector2.Stop()

		// Process 3 (Second restart): Independent KV reload recovers both parent and Finished+NodeID>0 AnalyzeTask!
		cat3 := datacoord.NewCatalog(kv, "")
		am3, err := analyze.NewAnalyzeMeta(ctx, cat3)
		require.NoError(t, err)
		tm3, err := ctask.NewCompactionTaskMeta(ctx, cat3)
		require.NoError(t, err)
		psm3, err := partitionstats.NewPartitionStatsMeta(ctx, cat3)
		require.NoError(t, err)
		psCleaner3 := partitionstats.NewPartitionStatsCleaner(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())), cat3, am3, psm3)

		require.NotNil(t, am3.GetTask(analyzeID))
		require.Equal(t, indexpb.JobState_JobStateFinished, am3.GetTask(analyzeID).GetState())
		require.Equal(t, nodeID, am3.GetTask(analyzeID).GetNodeID())

		var unlockCount3 atomic.Int32
		mt3 := ctask.NewMockCompactionMeta(t)
		mt3.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
		mt3.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt3.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt3.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Maybe()
		mt3.EXPECT().ReserveGroupSort(mock.Anything).Return(false).Maybe()
		mt3.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, []int64{segID}).Return(true, true).Maybe()
		mt3.EXPECT().GetHealthySegment(mock.Anything, segID).Return(&meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{ID: segID, CollectionID: 1, PartitionID: 10, State: commonpb.SegmentState_Flushed},
		}).Maybe()
		mt3.EXPECT().UpdateSegmentsInfo(mock.Anything).Return(nil).Maybe()
		mt3.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{segID}, false).Run(func(context.Context, []int64, bool) {
			unlockCount3.Add(1)
		}).Once()

		cluster3 := session.NewMockCluster(t)
		cluster3.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		cluster3.EXPECT().DropAnalyze(nodeID, analyzeID).Return(nil).Once()

		sched3 := task.NewGlobalTaskScheduler(ctx, cluster3)
		inspector3 := NewCompactionInspector(mt3, tm3, nil, am3, psm3, nil, psCleaner3, nil, nil, sched3, sched3, index.NewTestVersionManager())
		defer inspector3.Stop()

		require.NoError(t, inspector3.LoadMeta())
		remover3 := sched3.(task.PendingTaskRemover)
		require.True(t, remover3.HasTask(analyzeID))

		// Cancel parent again in Process 3; DropAnalyze now succeeds -> AnalyzeTask exits -> parent Cleans & deletes record!
		inspector3.RemoveTasksByChannel("ch-p1-2-queued-parent")
		sched3.Start()
		defer sched3.Stop()

		require.Eventually(t, func() bool {
			return !remover3.HasTask(analyzeID)
		}, 5*time.Second, 15*time.Millisecond)

		inspector3.checkCanceledTasks()
		inspector3.cleanFailedTasks()
		require.Equal(t, int32(1), unlockCount3.Load())

		reloadedAM3, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Nil(t, reloadedAM3.GetTask(analyzeID), "AnalyzeTask record deleted only AFTER Drop confirmed on second restart")
	})

	t.Run("P2-2_r9: uncanceled AnalyzeTask Retry+DropTimeout retries Drop in runningTasks under 0 slots then returns to pendingTasks", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		cat := datacoord.NewCatalog(kv, "")
		am, err := analyze.NewAnalyzeMeta(ctx, cat)
		require.NoError(t, err)

		const (
			analyzeID int64 = 19963
			nodeID    int64 = 91
		)
		analyzeProto := &indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			SegmentIDs:   []int64{1963},
			TaskID:       analyzeID,
			NodeID:       nodeID,
			State:        indexpb.JobState_JobStateInProgress,
		}
		require.NoError(t, am.AddAnalyzeTask(analyzeProto))

		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, int64(1963)).Return(&meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{ID: 1963, CollectionID: 1, PartitionID: 10, State: commonpb.SegmentState_Flushed},
		}).Maybe()

		firstDropFailed := make(chan struct{})
		releaseSecondDrop := make(chan struct{})
		// Zero worker slots available across the entire cluster!
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			nodeID: {NodeID: nodeID, AvailableSlots: 0},
		}).Maybe()
		cluster.EXPECT().QueryAnalyze(nodeID, mock.Anything).Return(&workerpb.AnalyzeResults{
			Results: []*workerpb.AnalyzeResult{{TaskID: analyzeID, State: indexpb.JobState_JobStateRetry, FailReason: "transient worker retry"}},
		}, nil).Once()
		cluster.EXPECT().DropAnalyze(nodeID, analyzeID).RunAndReturn(func(int64, int64) error {
			close(firstDropFailed)
			return context.DeadlineExceeded
		}).Once()
		cluster.EXPECT().DropAnalyze(nodeID, analyzeID).RunAndReturn(func(int64, int64) error {
			<-releaseSecondDrop
			return nil
		}).Once()

		sched := task.NewGlobalTaskScheduler(ctx, cluster)
		at := analyze.NewAnalyzeTask(analyzeProto, mt, am)
		sched.Enqueue(at)
		sched.Start()
		defer sched.Stop()

		select {
		case <-firstDropFailed:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for first uncanceled DropAnalyze timeout")
		}
		// While DropAnalyze is still pending under 0 slots, the task MUST remain in
		// runningTasks (0 pending count) — NOT bounced to pendingTasks!
		remover := sched.(task.PendingTaskRemover)
		require.True(t, remover.HasTask(analyzeID))
		require.Equal(t, 0, sched.GetPendingTaskCount(taskcommon.Analyze))
		require.Equal(t, indexpb.JobState_JobStateRetry, am.GetTask(analyzeID).GetState())

		// Release second DropAnalyze under 0 slots -> confirms Drop, resets to (Init, NodeID=0),
		// and moves cleanly back to pendingTasks waiting for a fresh slot!
		close(releaseSecondDrop)
		require.Eventually(t, func() bool {
			cur := am.GetTask(analyzeID)
			return cur != nil &&
				cur.GetState() == indexpb.JobState_JobStateInit &&
				cur.GetNodeID() == 0 &&
				sched.GetPendingTaskCount(taskcommon.Analyze) == 1
		}, 5*time.Second, 15*time.Millisecond)
	})

	t.Run("P1_r10: Analyze oldNode Drop resets atomically to (Init,0) so stale Retry never causes premature Drop on newNode", func(t *testing.T) {
		origMin := Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue("1")
		defer Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue(origMin)

		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		realCat := datacoord.NewCatalog(kv, "")

		const (
			analyzeID int64 = 19970
			oldNode   int64 = 92
			newNode   int64 = 93
			segID     int64 = 1970
		)

		var sawInitZeroAfterOldDrop atomic.Bool
		var newNodeRetrySaveAttempts atomic.Int32
		var failInProgressAfterCommit atomic.Bool
		failInProgressAfterCommit.Store(true)
		var allowNewNodeRetrySave atomic.Bool

		cat := &interceptCatalog{
			GenericCatalog: realCat,
			onUpdate: func(ops ...metastore.UpdateAction) error {
				for _, op := range ops {
					at, ok := op.Entry.(*indexpb.AnalyzeTask)
					if !ok || at.GetTaskID() != analyzeID {
						continue
					}
					if at.GetState() == indexpb.JobState_JobStateInit && at.GetNodeID() == 0 {
						sawInitZeroAfterOldDrop.Store(true)
					}
					if at.GetState() == indexpb.JobState_JobStateInProgress && at.GetNodeID() == newNode {
						if failInProgressAfterCommit.CompareAndSwap(true, false) {
							// Simulate KV commit succeeding while RPC reply times out!
							if err := realCat.Update(ctx, ops...); err != nil {
								return err
							}
							return context.DeadlineExceeded
						}
					}
					if at.GetState() == indexpb.JobState_JobStateRetry && at.GetNodeID() == newNode {
						newNodeRetrySaveAttempts.Add(1)
						if !allowNewNodeRetrySave.Load() {
							return merr.WrapErrServiceInternalMsg("transient kv failure on newNode Retry save")
						}
					}
				}
				return nil
			},
		}
		am, err := analyze.NewAnalyzeMeta(ctx, cat)
		require.NoError(t, err)

		// Recover from UpdateVersion crash: Init + oldNode in KV.
		analyzeProto := &indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			FieldName:    "vec",
			FieldType:    schemapb.DataType_FloatVector,
			Dim:          128,
			SegmentIDs:   []int64{segID},
			TaskID:       analyzeID,
			NodeID:       oldNode,
			State:        indexpb.JobState_JobStateInit,
		}
		require.NoError(t, am.AddAnalyzeTask(analyzeProto))

		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{
				FieldID:    102,
				Name:       "vec",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			}},
		}
		seg := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           segID,
				CollectionID: 1,
				PartitionID:  10,
				State:        commonpb.SegmentState_Flushed,
				NumOfRows:    100000,
				Binlogs:      []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogID: 1001}}}},
			},
		}
		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{ID: 1, Schema: schema}).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, segID).Return(seg).Maybe()
		mt.EXPECT().SelectSegments(mock.Anything, mock.Anything).Return([]*meta.SegmentInfo{seg}).Maybe()

		var newNodeDropCalls atomic.Int32
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().DropAnalyze(oldNode, analyzeID).Return(nil).Once()
		cluster.EXPECT().CreateAnalyze(newNode, mock.Anything, mock.Anything).Return(nil).Once()
		cluster.EXPECT().DropAnalyze(newNode, analyzeID).RunAndReturn(func(int64, int64) error {
			newNodeDropCalls.Add(1)
			return nil
		}).Once()

		at := analyze.NewAnalyzeTask(am.GetTask(analyzeID), mt, am)
		// Step 1: Non-canceled CreateTaskOnWorker(newNode):
		//   1) Persists (JobStateRetry, oldNode) -> confirms DropAnalyze(oldNode)
		//   2) Atomically resets KV to (JobStateInit, NodeID=0) (no stale JobStateRetry!)
		//   3) Dispatches CreateAnalyze(newNode)
		//   4) UpdateStateWithMeta(InProgress) commits KV then returns DeadlineExceeded
		//   5) Defer attempts (JobStateRetry, newNode) -> FAILS -> MUST NOT call DropAnalyze(newNode)!
		at.CreateTaskOnWorker(newNode, cluster, at.GetTaskResource())

		require.True(t, sawInitZeroAfterOldDrop.Load(), "prior worker drop must atomically reset KV to (JobStateInit, NodeID=0) before newNode dispatch")
		require.Equal(t, int32(1), newNodeRetrySaveAttempts.Load(), "defer must attempt persisting (JobStateRetry, newNode)")
		require.Zero(t, newNodeDropCalls.Load(), "DropAnalyze(newNode) MUST NOT be called when (JobStateRetry, newNode) save failed")
		require.True(t, at.HasPendingWorkerDrop())
		// Verify KV genuinely has (InProgress, newNode) while DN entry is untouched!
		reloadedKV, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Equal(t, indexpb.JobState_JobStateInProgress, reloadedKV.GetTask(analyzeID).GetState())
		require.Equal(t, newNode, reloadedKV.GetTask(analyzeID).GetNodeID())

		// Step 2: Subsequent QueryTaskOnWorker (e.g., after receiving JobStateRetry from DN)
		// while (JobStateRetry, newNode) STILL fails -> MUST STILL NOT call DropAnalyze(newNode)!
		cluster.EXPECT().QueryAnalyze(newNode, mock.Anything).Return(&workerpb.AnalyzeResults{
			Results: []*workerpb.AnalyzeResult{{TaskID: analyzeID, State: indexpb.JobState_JobStateRetry, FailReason: "retry"}},
		}, nil).Times(2)
		at.QueryTaskOnWorker(cluster)
		require.Equal(t, int32(2), newNodeRetrySaveAttempts.Load(), "QueryTaskOnWorker must attempt persisting (JobStateRetry, newNode) again instead of trusting stale Retry")
		require.Zero(t, newNodeDropCalls.Load(), "DropAnalyze(newNode) MUST remain 0 while (JobStateRetry, newNode) save fails")

		// Step 3: Allow (JobStateRetry, newNode) KV save to succeed -> THEN DropAnalyze(newNode)
		// runs once and task resets cleanly to (JobStateInit, NodeID=0)!
		allowNewNodeRetrySave.Store(true)
		at.QueryTaskOnWorker(cluster)
		require.Equal(t, int32(3), newNodeRetrySaveAttempts.Load())
		require.Equal(t, int32(1), newNodeDropCalls.Load(), "DropAnalyze(newNode) must execute once (JobStateRetry, newNode) persists")
		require.False(t, at.HasPendingWorkerDrop())

		finalKV, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Equal(t, indexpb.JobState_JobStateInit, finalKV.GetTask(analyzeID).GetState())
		require.Equal(t, int64(0), finalKV.GetTask(analyzeID).GetNodeID())
	})

	t.Run("P1_r11a: upgrade from HEAD InProgress+NodeID with live empty DN exact task-not-found ErrServiceInternal converges cleanly", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()

		const (
			planID    int64 = 19980
			analyzeID int64 = 19981
			nodeID    int64 = 11
			segID     int64 = 1980
		)

		// Process 1 (legacy HEAD crash after DropAnalyze before reset):
		// KV retains AnalyzeTask (InProgress, NodeID=11) + obsolete Clustering parent (analyzing).
		cat1 := datacoord.NewCatalog(kv, "")
		am1, err := analyze.NewAnalyzeMeta(ctx, cat1)
		require.NoError(t, err)
		tm1, err := ctask.NewCompactionTaskMeta(ctx, cat1)
		require.NoError(t, err)
		require.NoError(t, am1.AddAnalyzeTask(&indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			SegmentIDs:   []int64{segID},
			TaskID:       analyzeID,
			NodeID:       nodeID,
			State:        indexpb.JobState_JobStateInProgress,
		}))
		require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
			PlanID:                 planID,
			TriggerID:              31,
			CollectionID:           1,
			PartitionID:            10,
			Channel:                "ch-p1-r11-upgrade-not-found",
			Type:                   datapb.CompactionType_ClusteringCompaction,
			State:                  datapb.CompactionTaskState_analyzing,
			NodeID:                 meta.NullNodeID,
			AnalyzeTaskID:          analyzeID,
			InputSegments:          []int64{segID},
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19980, End: 19990},
		}))

		// Process 2 (upgraded binary): observe exact KV persistence order:
		// JobStateRetry MUST be persisted BEFORE DropAnalyze(11), followed by (JobStateFailed, NodeID=0).
		realCat2 := datacoord.NewCatalog(kv, "")
		var sawRetryBeforeDrop atomic.Bool
		var dropCalled atomic.Bool
		cat2 := &interceptCatalog{
			GenericCatalog: realCat2,
			onUpdate: func(ops ...metastore.UpdateAction) error {
				for _, op := range ops {
					if at, ok := op.Entry.(*indexpb.AnalyzeTask); ok && at.GetTaskID() == analyzeID {
						if at.GetState() == indexpb.JobState_JobStateRetry && at.GetNodeID() == nodeID && !dropCalled.Load() {
							sawRetryBeforeDrop.Store(true)
						}
					}
				}
				return nil
			},
		}
		am2, err := analyze.NewAnalyzeMeta(ctx, cat2)
		require.NoError(t, err)
		tm2, err := ctask.NewCompactionTaskMeta(ctx, realCat2)
		require.NoError(t, err)

		mt2 := ctask.NewMockCompactionMeta(t)
		mt2.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
		mt2.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt2.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt2.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).
			Return(merr.WrapErrSegmentNotFound(segID)).Once()

		// Exact error wire-projected from internal/datanode/index_services.go:296-299.
		exactDNNotFoundErr := merr.Error(merr.Status(
			merr.WrapErrServiceInternalMsg("tasks '%v' not found", []int64{analyzeID}),
		))
		var kvRetryStateAtDrop atomic.Int32
		var kvRetryNodeAtDrop atomic.Int64
		cluster2 := session.NewMockCluster(t)
		cluster2.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		cluster2.EXPECT().QueryAnalyze(nodeID, mock.Anything).Return(nil, exactDNNotFoundErr).Once()
		cluster2.EXPECT().DropAnalyze(nodeID, analyzeID).RunAndReturn(func(int64, int64) error {
			// Verify directly from underlying KV that (JobStateRetry, nodeID) is
			// ALREADY durably persisted before DropAnalyze executes!
			snapAM, snapErr := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
			if snapErr == nil {
				if snap := snapAM.GetTask(analyzeID); snap != nil {
					kvRetryStateAtDrop.Store(int32(snap.GetState()))
					kvRetryNodeAtDrop.Store(snap.GetNodeID())
				}
			}
			dropCalled.Store(true)
			return nil
		}).Once()

		sharedSched := task.NewGlobalTaskScheduler(ctx, cluster2)
		inspector2 := NewCompactionInspector(mt2, tm2, nil, am2, nil, nil, nil, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector2.Stop()

		// Strict production startup order: LoadMeta -> Enqueue -> Start.
		require.NoError(t, inspector2.LoadMeta())
		sharedSched.Enqueue(analyze.NewAnalyzeTask(am2.GetTask(analyzeID), mt2, am2))
		sharedSched.Start()
		defer sharedSched.Stop()

		remover := sharedSched.(task.PendingTaskRemover)
		require.Eventually(t, func() bool {
			inspector2.checkCanceledTasks()
			inspector2.cleanFailedTasks()
			return !remover.HasTask(analyzeID) && !remover.HasTask(planID)
		}, 5*time.Second, 15*time.Millisecond)

		require.True(t, sawRetryBeforeDrop.Load(), "JobStateRetry must persist before DropAnalyze")
		require.True(t, dropCalled.Load(), "idempotent DropAnalyze must be confirmed")
		require.Equal(t, indexpb.JobState_JobStateRetry, indexpb.JobState(kvRetryStateAtDrop.Load()),
			"underlying KV must durably hold JobStateRetry at the moment DropAnalyze is invoked")
		require.Equal(t, nodeID, kvRetryNodeAtDrop.Load(),
			"underlying KV must retain nodeID alongside JobStateRetry before DropAnalyze")

		reloadedAM, err := analyze.NewAnalyzeMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		require.Equal(t, indexpb.JobState_JobStateFailed, reloadedAM.GetTask(analyzeID).GetState())
		require.Equal(t, int64(0), reloadedAM.GetTask(analyzeID).GetNodeID())

		reloadedTM, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		tasks := reloadedTM.GetCompactionTasksByTriggerID(31)
		require.Len(t, tasks, 1)
		require.Equal(t, datapb.CompactionTaskState_cleaned, tasks[0].GetState())
	})

	t.Run("P1_r11b: generic ErrServiceInternal or wrong-taskID not-found keeps polling InProgress without DropAnalyze", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()

		const (
			planID    int64 = 19982
			analyzeID int64 = 19983
			nodeID    int64 = 11
			segID     int64 = 1982
		)
		cat := datacoord.NewCatalog(kv, "")
		am, err := analyze.NewAnalyzeMeta(ctx, cat)
		require.NoError(t, err)
		tm, err := ctask.NewCompactionTaskMeta(ctx, cat)
		require.NoError(t, err)
		require.NoError(t, am.AddAnalyzeTask(&indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      102,
			SegmentIDs:   []int64{segID},
			TaskID:       analyzeID,
			NodeID:       nodeID,
			State:        indexpb.JobState_JobStateInProgress,
		}))
		require.NoError(t, tm.SaveCompactionTask(ctx, &datapb.CompactionTask{
			PlanID:                 planID,
			TriggerID:              32,
			CollectionID:           1,
			PartitionID:            10,
			Channel:                "ch-p1-r11-negative-control",
			Type:                   datapb.CompactionType_ClusteringCompaction,
			State:                  datapb.CompactionTaskState_analyzing,
			NodeID:                 meta.NullNodeID,
			AnalyzeTaskID:          analyzeID,
			InputSegments:          []int64{segID},
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19982, End: 19992},
		}))

		mt := ctask.NewMockCompactionMeta(t)
		mt.EXPECT().GetCollection(int64(1)).Return(&meta.CollectionInfo{}).Maybe()
		mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).
			Return(merr.WrapErrSegmentNotFound(segID)).Once()

		genericInternalErr := merr.Error(merr.Status(merr.WrapErrServiceInternalMsg("worker internal error")))
		wrongTaskIDNotFoundErr := merr.Error(merr.Status(
			merr.WrapErrServiceInternalMsg("tasks '%v' not found", []int64{analyzeID + 999}),
		))
		var queryCount atomic.Int32
		allowFinish := make(chan struct{})
		// Strict cluster: DropAnalyze MUST NOT be called while generic / wrong-taskID errors occur!
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		cluster.EXPECT().QueryAnalyze(nodeID, mock.Anything).RunAndReturn(func(int64, *workerpb.QueryJobsRequest) (*workerpb.AnalyzeResults, error) {
			n := queryCount.Add(1)
			select {
			case <-allowFinish:
				return &workerpb.AnalyzeResults{
					Results: []*workerpb.AnalyzeResult{{TaskID: analyzeID, State: indexpb.JobState_JobStateFinished}},
				}, nil
			default:
				if n%2 == 1 {
					return nil, genericInternalErr
				}
				return nil, wrongTaskIDNotFoundErr
			}
		}).Maybe()
		var dropCalls atomic.Int32
		cluster.EXPECT().DropAnalyze(nodeID, analyzeID).RunAndReturn(func(int64, int64) error {
			dropCalls.Add(1)
			return nil
		}).Once()

		sharedSched := task.NewGlobalTaskScheduler(ctx, cluster)
		inspector := NewCompactionInspector(mt, tm, nil, am, nil, nil, nil, nil, nil, sharedSched, sharedSched, index.NewTestVersionManager())
		defer inspector.Stop()

		require.NoError(t, inspector.LoadMeta())
		sharedSched.Enqueue(analyze.NewAnalyzeTask(am.GetTask(analyzeID), mt, am))
		sharedSched.Start()
		defer sharedSched.Stop()

		// Wait for at least 3 polls covering both generic ErrServiceInternal and wrong-taskID not-found.
		require.Eventually(t, func() bool {
			return queryCount.Load() >= 3
		}, 5*time.Second, 15*time.Millisecond)

		remover := sharedSched.(task.PendingTaskRemover)
		require.Zero(t, dropCalls.Load(), "DropAnalyze must NOT be called before worker completes")
		require.True(t, remover.HasTask(analyzeID), "non-matching ErrServiceInternal must keep AnalyzeTask polling")
		require.Equal(t, indexpb.JobState_JobStateInProgress, am.GetTask(analyzeID).GetState())

		// Now worker finishes -> DropAnalyze called once -> parent converges cleanly!
		close(allowFinish)
		require.Eventually(t, func() bool {
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			return !remover.HasTask(analyzeID) && !remover.HasTask(planID)
		}, 5*time.Second, 15*time.Millisecond)
		require.Equal(t, int32(1), dropCalls.Load())
	})

	t.Run("P2-2_r11: public SummaryCompactionState, GetCompactionInfo, and TaskStatsJSON never expose internal markers", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		cat := datacoord.NewCatalog(kv, "")
		tm, err := ctask.NewCompactionTaskMeta(ctx, cat)
		require.NoError(t, err)

		const triggerID int64 = 33
		dispatchMarkerTask := &datapb.CompactionTask{
			PlanID:                 19991,
			TriggerID:              triggerID,
			CollectionID:           1,
			PartitionID:            10,
			Channel:                "ch-sanitize-1",
			Type:                   datapb.CompactionType_ClusteringCompaction,
			State:                  datapb.CompactionTaskState_pipelining,
			NodeID:                 9,
			FailReason:             "clustering compaction dispatch pending",
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19991, End: 19995},
		}
		retryMarkerTask := &datapb.CompactionTask{
			PlanID:                 19992,
			TriggerID:              triggerID,
			CollectionID:           1,
			PartitionID:            10,
			Channel:                "ch-sanitize-2",
			Type:                   datapb.CompactionType_ClusteringCompaction,
			State:                  datapb.CompactionTaskState_pipelining,
			NodeID:                 10,
			FailReason:             "clustering compaction worker failure retryable: pending worker drop",
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19996, End: 20000},
		}
		realFailTask := &datapb.CompactionTask{
			PlanID:                 19993,
			TriggerID:              triggerID,
			CollectionID:           1,
			PartitionID:            10,
			Channel:                "ch-sanitize-3",
			Type:                   datapb.CompactionType_ClusteringCompaction,
			State:                  datapb.CompactionTaskState_failed,
			NodeID:                 meta.NullNodeID,
			FailReason:             "real worker failure",
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 20001, End: 20005},
		}
		require.NoError(t, tm.SaveCompactionTask(ctx, dispatchMarkerTask))
		require.NoError(t, tm.SaveCompactionTask(ctx, retryMarkerTask))
		require.NoError(t, tm.SaveCompactionTask(ctx, realFailTask))

		// 1) policy.SummaryCompactionState (services.go:1466 path)
		summary := policy.SummaryCompactionState(triggerID, []*datapb.CompactionTask{dispatchMarkerTask, retryMarkerTask, realFailTask})
		require.Empty(t, summary.MergeInfos[19991].GetFailureReason(), "dispatch marker must not leak via SummaryCompactionState")
		require.Empty(t, summary.MergeInfos[19992].GetFailureReason(), "retry requeue marker must not leak via SummaryCompactionState")
		require.Equal(t, "real worker failure", summary.MergeInfos[19993].GetFailureReason(), "real failure reason must be preserved")

		// 2) Inspector.GetCompactionInfo (services.go:1468 path)
		inspector := NewCompactionInspector(nil, tm, nil, nil, nil, nil, nil, nil, nil, nil, nil, index.NewTestVersionManager())
		defer inspector.Stop()
		info := inspector.GetCompactionInfo(ctx, triggerID)
		require.Empty(t, info.MergeInfos[19991].GetFailureReason(), "dispatch marker must not leak via GetCompactionInfo")
		require.Empty(t, info.MergeInfos[19992].GetFailureReason(), "retry requeue marker must not leak via GetCompactionInfo")
		require.Equal(t, "real worker failure", info.MergeInfos[19993].GetFailureReason())

		// 3) CompactionTaskMeta.TaskStatsJSON metrics surface
		statsJSON := tm.TaskStatsJSON()
		require.NotContains(t, statsJSON, "clustering compaction dispatch pending")
		require.NotContains(t, statsJSON, "clustering compaction worker failure retryable: pending worker drop")
		require.Contains(t, statsJSON, "real worker failure")
	})
}

func matchCompactionSave(pred func(*datapb.CompactionTask) bool) any {
	return mock.MatchedBy(func(a metastore.UpdateAction) bool {
		if a.Type == metastore.ActionDelete {
			return false
		}
		ct, ok := a.Entry.(*datapb.CompactionTask)
		return ok && pred(ct)
	})
}
